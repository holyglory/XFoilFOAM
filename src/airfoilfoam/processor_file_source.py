"""Read-only, cold native processor-custody source for the authenticated hub.

The caller supplies independent provenance and digest pins, never a provider
locator. Nothing here registers evidence, changes eligibility, or grants removal
permission. All materialization and verification stays in one private scratch.
"""
from __future__ import annotations

import asyncio
import base64
from contextlib import ExitStack
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import struct
from tempfile import TemporaryDirectory
from threading import BoundedSemaphore, Event, Lock
import time

import anyio
from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
import google_crc32c

from . import evidence_store as native
from . import processor_file_restore as contract


DEADLINE_SECONDS = 20 * 60
MAX_REQUEST_BYTES = 4096
PROVIDER_TIMEOUT_SECONDS = 30
_UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
_UINT64 = re.compile(r"[1-9][0-9]{0,19}")
_COLD_READ = BoundedSemaphore(1)
# Cancelled HTTP requests may finish a bounded native verification in their
# original thread. Retain the cleanup tasks, and keep their slot until it exits.
_PENDING: set[asyncio.Task] = set()


class SourceError(RuntimeError):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


class _Guard:
    def __init__(self):
        self.deadline = time.monotonic() + DEADLINE_SECONDS
        self.cancelled = Event()

    def check(self):
        if self.cancelled.is_set():
            raise SourceError(499, "Processor source request disconnected")
        if time.monotonic() >= self.deadline:
            raise SourceError(504, "Processor source deadline elapsed")

    def timeout(self, configured=PROVIDER_TIMEOUT_SECONDS):
        self.check()
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise SourceError(504, "Processor source deadline elapsed")
        return min(configured, PROVIDER_TIMEOUT_SECONDS, remaining)


def _uint64(value):
    contract.require(type(value) is str and _UINT64.fullmatch(value)
                     and int(value) < 2**64, "invalid generation pin")


def _request(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            contract.require(key not in result, "duplicate request field")
            result[key] = value
        return result

    contract.require(type(raw) is bytes and 0 < len(raw) <= MAX_REQUEST_BYTES, "invalid request size")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=pairs)
    contract._keys(value, "source scopeSha256 receiptSha256 generation proofGeneration")
    source = contract._source(value["source"])
    for key in ("instanceId", "solverId", "engineJobId"):
        contract.require(_UUID.fullmatch(source[key]), "invalid source UUID")
    for key in ("scopeSha256", "receiptSha256"):
        contract._sha(value[key])
    for key in ("generation", "proofGeneration"):
        _uint64(value[key])
    return {**value, "source": source}


def _configured_store(settings, work, guard):
    bucket = settings.evidence_bucket
    contract.require(type(bucket) is str and re.fullmatch(r"[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]", bucket),
                     "processor storage unavailable")
    return native.EvidenceObjectStore(bucket, work / "store", object_prefix=contract.PREFIX,
                                     timeout_seconds=guard.timeout(settings.evidence_gcs_timeout_seconds))


def _json_metadata(digest, ref):
    return {"purpose": contract.PURPOSE, "scope-sha256": digest,
            "sha256": ref["sha256"], "byte-size": str(ref["byteSize"])}


def _check_json_metadata(store, blob, ref, digest, name):
    contract._json_ref(store.bucket_name, ref, digest, name)
    _uint64(ref["generation"])
    contract.require(str(blob.generation) == ref["generation"] and type(blob.size) is int
                     and blob.size == ref["byteSize"] and blob.crc32c == ref["crc32c"]
                     and blob.metadata == _json_metadata(digest, ref)
                     and blob.content_type == "application/json"
                     and not getattr(blob, "content_encoding", None), "immutable JSON metadata differs")


def _stat_json(store, blob, ref, digest, name, guard):
    contract._json_ref(store.bucket_name, ref, digest, name)
    _uint64(ref["generation"])
    guard.check()
    blob.reload(timeout=guard.timeout(store.timeout_seconds), retry=None)
    guard.check()
    _check_json_metadata(store, blob, ref, digest, name)


class _BoundedWriter:
    def __init__(self, file, size, guard):
        self.file, self.size, self.guard = file, size, guard
        self.count, self.sha, self.crc = 0, hashlib.sha256(), google_crc32c.Checksum()

    def write(self, block):
        self.guard.check()
        contract.require(self.count + len(block) <= self.size, "remote object exceeds pinned size")
        written = self.file.write(block)
        contract.require(written == len(block), "incomplete scratch write")
        self.count += written
        self.sha.update(block)
        self.crc.update(block)
        self.guard.check()
        return written

    def __getattr__(self, name):
        return getattr(self.file, name)


def _download(store, blob, ref, path, guard):
    """Use a cancellable bounded sink, with SDK retries and decompression off."""
    guard.check()
    if ref["byteSize"] > native._safe_extraction_capacity(path):
        raise SourceError(503, "Processor source restore capacity unavailable")
    with path.open("xb") as file:
        os.fchmod(file.fileno(), 0o600)
        sink = _BoundedWriter(file, ref["byteSize"], guard)
        blob.download_to_file(sink, if_generation_match=int(ref["generation"]), checksum="crc32c",
                              raw_download=True, retry=None, timeout=guard.timeout(store.timeout_seconds))
        guard.check()
        contract.require((sink.count, sink.sha.hexdigest(), base64.b64encode(sink.crc.digest()).decode("ascii"))
                         == (ref["byteSize"], ref["sha256"], ref["crc32c"]), "remote bytes differ from pin")


def _get_json(store, ref, digest, name, work, guard):
    contract._json_ref(store.bucket_name, ref, digest, name)
    blob = store.client.bucket(store.bucket_name).blob(ref["objectKey"])
    _stat_json(store, blob, ref, digest, name, guard)
    path = work / (name + ".readback")
    _download(store, blob, ref, path, guard)
    _stat_json(store, blob, ref, digest, name, guard)
    raw = path.read_bytes()
    contract._json_ref_bytes(raw, ref)
    return raw


def _remote_receipt(store, pins, work, guard):
    digest = pins["scopeSha256"]
    # This first locator is entirely server-owned apart from the validated
    # digest in a fixed association namespace. Even proof.json's generation
    # must match the independent pin before its bytes can be read.
    key = f"{contract.PREFIX}/associations/{digest}/proof.json"
    blob = store.client.bucket(store.bucket_name).blob(key)
    blob.reload(timeout=guard.timeout(store.timeout_seconds), retry=None)
    guard.check()
    metadata = blob.metadata
    contract.require(type(metadata) is dict and type(blob.size) is int
                     and 0 < blob.size <= contract.MAX_RECEIPT_BYTES, "invalid immutable proof metadata")
    ref = {"bucket": store.bucket_name, "objectKey": key, "generation": pins["proofGeneration"],
           "byteSize": blob.size, "sha256": metadata.get("sha256"), "crc32c": blob.crc32c}
    _check_json_metadata(store, blob, ref, digest, "proof.json")
    raw = _get_json(store, ref, digest, "proof.json", work, guard)
    proof = contract._json(raw, contract.MAX_RECEIPT_BYTES)
    contract.require(type(proof) is dict and "proofObject" not in proof, "invalid native cloud proof")
    receipt_raw = contract._json_bytes({**proof, "proofObject": ref})
    contract.require(len(receipt_raw) <= contract.MAX_RECEIPT_BYTES
                     and hashlib.sha256(receipt_raw).hexdigest() == pins["receiptSha256"],
                     "complete receipt differs from pin")
    scope_raw = contract._json_bytes(proof["scope"])
    scope = contract.validate_scope(scope_raw, digest, pins["source"])
    receipt, pointer = contract.validate_receipt(receipt_raw, pins["receiptSha256"], scope_raw, scope, pins["generation"])
    for name in ("manifest", "scopeObject", "proofObject"):
        _uint64(receipt[name]["generation"])
    store._require_own_bucket(pointer)
    contract.require(store.object_prefix == contract.PREFIX, "processor namespace differs")
    return receipt_raw, receipt, scope_raw, scope, pointer


def _stat_archive(store, blob, pointer, guard):
    guard.check()
    blob.reload(timeout=guard.timeout(store.timeout_seconds), retry=None)
    guard.check()
    store._verify_blob_against_pointer(blob, pointer)
    contract.require(not getattr(blob, "content_encoding", None), "encoded processor archive")


@dataclass
class _Prepared:
    lease: ExitStack
    handle: object
    identity: tuple
    components: tuple[bytes, ...]
    content_length: int
    guard: _Guard
    archive_size: int

    def __post_init__(self):
        self._close_lock = Lock()

    def close(self):
        with self._close_lock:
            self.lease.close()

    async def body(self):
        for raw in self.components:
            for offset in range(0, len(raw), contract.CHUNK):
                self.guard.check()
                yield raw[offset:offset + contract.CHUNK]
        remaining = self.archive_size
        while remaining:
            self.guard.check()
            block = await anyio.to_thread.run_sync(self.handle.read, min(contract.CHUNK, remaining))
            self.guard.check()
            contract.require(block and len(block) <= remaining, "scratch archive truncated during streaming")
            remaining -= len(block)
            yield block
        # Never share a byte beyond the authenticated frame, even if a local
        # file changes after verification. A changed/truncated stream has no EOF.
        extra = await anyio.to_thread.run_sync(self.handle.read, 1)
        self.guard.check()
        contract.require(not extra and contract._identity(os.fstat(self.handle.fileno())) == self.identity,
                         "scratch archive changed during streaming")


def _prepare(pins, settings, guard):
    """Transfer the cold slot and private scratch lease only after full proof."""
    with ExitStack() as lease:
        # The async caller acquires this before starting the thread. Even when
        # HTTP disconnects, this thread owns release until its IO/restore stops.
        lease.callback(_COLD_READ.release)
        guard.check()
        work = Path(lease.enter_context(TemporaryDirectory(prefix="processor-source-")))
        with contract._directory(work):
            pass
        contract._scratch_location(work, pins["source"])
        store = _configured_store(settings, work, guard)
        close = getattr(store.client, "close", None)
        if callable(close):
            lease.callback(close)
        contract.require(store.object_prefix == contract.PREFIX, "processor namespace differs")
        receipt_raw, receipt, embedded_scope_raw, scope, pointer = _remote_receipt(store, pins, work, guard)
        scope_raw = _get_json(store, receipt["scopeObject"], pins["scopeSha256"], "scope.json", work, guard)
        contract.require(scope_raw == embedded_scope_raw, "remote scope differs from receipt")
        contract.validate_scope(scope_raw, pins["scopeSha256"], pins["source"])
        manifest_raw = _get_json(store, receipt["manifest"], pins["scopeSha256"], contract.MANIFEST, work, guard)
        manifest = contract._manifest(manifest_raw, scope)
        guard.check()
        # Reserve the complete peak, not just compressed bytes: archive plus
        # the full restore, JSON and conservative per-entry filesystem overhead.
        peak = (pointer.stored_size + sum(row["byteSize"] for row in manifest["files"])
                + 2 * len(manifest_raw) + len(scope_raw) + len(receipt_raw)
                + (len(manifest["files"]) * 5 + 32) * 4096)
        if peak > native._safe_extraction_capacity(work / contract.ARCHIVE):
            raise SourceError(503, "Processor source restore capacity unavailable")
        archive = work / contract.ARCHIVE
        blob = store.client.bucket(store.bucket_name).blob(pointer.object_key)
        _stat_archive(store, blob, pointer, guard)
        ref = {"byteSize": pointer.stored_size, "sha256": pointer.stored_sha256,
               "crc32c": pointer.crc32c, "generation": pins["generation"]}
        _download(store, blob, ref, archive, guard)
        _stat_archive(store, blob, pointer, guard)
        before = archive.lstat()
        contract.verified_processor_archive(
            archive, manifest_raw, scope_raw, receipt_raw, source=pins["source"],
            scope_sha256=pins["scopeSha256"], receipt_sha256=pins["receiptSha256"],
            generation=pins["generation"], work=work / "verification")
        guard.check()
        # A provider change during the native restore also invalidates the cold
        # read. None of the four frame components is shared before these stats.
        for field, name in (("proofObject", "proof.json"), ("scopeObject", "scope.json"),
                            ("manifest", contract.MANIFEST)):
            item = receipt[field]
            _stat_json(store, store.client.bucket(store.bucket_name).blob(item["objectKey"]),
                       item, pins["scopeSha256"], name, guard)
        _stat_archive(store, blob, pointer, guard)
        descriptor = os.open(archive, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
        handle = lease.enter_context(os.fdopen(descriptor, "rb"))
        info = os.fstat(handle.fileno())
        contract.require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
                         and info.st_nlink == 1 and info.st_size == pointer.stored_size
                         and contract._identity(info) == contract._identity(before), "scratch archive identity changed")
        prefix = struct.pack(">4sIIIQ", b"XFP1", len(scope_raw), len(receipt_raw), len(manifest_raw), pointer.stored_size)
        components = (prefix, scope_raw, receipt_raw, manifest_raw)
        length = sum(map(len, components)) + pointer.stored_size
        guard.check()
        return _Prepared(lease.pop_all(), handle, contract._identity(info), components, length, guard, pointer.stored_size)


async def _disconnect(request, guard):
    while True:
        message = await request.receive()
        if message["type"] == "http.disconnect":
            guard.cancelled.set()
            return


async def _deadline(guard):
    await asyncio.sleep(max(0, guard.deadline - time.monotonic()))


async def _discard(worker):
    try:
        item = await worker
    except BaseException:
        return
    await anyio.to_thread.run_sync(item.close)


async def _prepare_connected(request, pins, settings, guard):
    if not _COLD_READ.acquire(blocking=False):
        raise SourceError(503, "Processor source restore is busy")
    worker = asyncio.create_task(asyncio.to_thread(_prepare, pins, settings, guard))
    disconnect = asyncio.create_task(_disconnect(request, guard))
    timer = asyncio.create_task(_deadline(guard))
    handed_off = False
    try:
        done, _ = await asyncio.wait((worker, disconnect, timer), return_when=asyncio.FIRST_COMPLETED)
        guard.check()
        if timer in done:
            raise SourceError(504, "Processor source deadline elapsed")
        item = worker.result()
        handed_off = True
        return item
    finally:
        # Register cleanup before any cancellable await. A server-side task
        # cancellation must not leave the provider thread or its slot orphaned.
        if not handed_off:
            guard.cancelled.set()
            cleanup = asyncio.create_task(_discard(worker))
            _PENDING.add(cleanup)
            cleanup.add_done_callback(_PENDING.discard)
        disconnect.cancel()
        timer.cancel()
        with anyio.CancelScope(shield=True):
            await asyncio.gather(disconnect, timer, return_exceptions=True)


class _SourceResponse(StreamingResponse):
    def __init__(self, prepared):
        self.prepared = prepared
        super().__init__(prepared.body(), media_type="application/octet-stream",
                         headers={"content-length": str(prepared.content_length), "cache-control": "private, no-store"})

    async def __call__(self, scope, receive, send):
        try:
            self.prepared.guard.check()
            with anyio.move_on_after(max(0, self.prepared.guard.deadline - time.monotonic())):
                await super().__call__(scope, receive, send)
        finally:
            self.prepared.guard.cancelled.set()
            with anyio.CancelScope(shield=True):
                await anyio.to_thread.run_sync(self.prepared.close)


def processor_source_router(settings, require_bearer):
    router = APIRouter()

    @router.post("/internal/processor-working-files/source")
    async def processor_source(request: Request, authorization: str | None = Header(default=None)):
        require_bearer(settings.control_plane_token, authorization)
        guard = _Guard()
        try:
            contract.require(request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
                             == "application/json" and not request.headers.get("content-encoding"), "unsupported request encoding")
            raw = bytearray()
            with anyio.fail_after(max(0, guard.deadline - time.monotonic())):
                async for block in request.stream():
                    guard.check()
                    contract.require(len(raw) + len(block) <= MAX_REQUEST_BYTES, "request too large")
                    raw.extend(block)
            pins = _request(bytes(raw))
        except SourceError as exc:
            raise HTTPException(exc.status, str(exc)) from None
        except TimeoutError:
            raise HTTPException(504, "Processor source deadline elapsed") from None
        except (ValueError, TypeError, RecursionError, OverflowError):
            raise HTTPException(400, "Invalid processor source request") from None
        try:
            prepared = await _prepare_connected(request, pins, settings, guard)
            return _SourceResponse(prepared)
        except SourceError as exc:
            raise HTTPException(exc.status, str(exc), headers={"Retry-After": "2"} if exc.status == 503 else None) from None
        except native.EvidenceCapacityError:
            raise HTTPException(503, "Processor source restore capacity unavailable") from None
        except (ValueError, TypeError, KeyError, native.EvidenceIntegrityError, native.EvidenceUploadError):
            raise HTTPException(409, "Processor source immutable proof differs") from None
        except Exception:
            # Provider failures, credentials and locators never cross this API.
            raise HTTPException(503, "Processor source storage unavailable") from None

    return router
