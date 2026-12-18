"""Read-only, fresh restoration proof for one previously copied held HZ pair.

Use the existing backup's scope, configured native GCS client and ADC. Read only
the independently pinned proof generation, then authenticate its complete local
receipt identity and exact scope/sidecar/archive generations. Cloud objects,
original files, lifecycle records and receipts are never written, even on hits.
Only the native full-member verifier uses disposable local download scratch.
This function grants neither scientific acceptance nor cleanup authority.
"""
from __future__ import annotations

import base64
from datetime import datetime, timezone
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import re
import tempfile

import google_crc32c

from airfoilfoam import evidence_store as native


_spec = importlib.util.spec_from_file_location(
    "_hz_held_restore_contract", Path(__file__).with_name("backup-held-hz-evidence.py")
)
_contract = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_contract)


class HeldRestorationRefused(ValueError):
    """An operator-safe refusal, without input, provider or local path details."""


def _generation(value):
    _contract.require(type(value) is str and re.fullmatch(r"[1-9][0-9]{0,19}", value)
                      and int(value) <= 18_446_744_073_709_551_615, "invalid generation pin")
    return int(value)


def _crc(value):
    _contract.require(type(value) is str and len(value) == 8, "invalid CRC32C pin")
    decoded = base64.b64decode(value, validate=True)
    _contract.require(len(decoded) == 4 and base64.b64encode(decoded).decode("ascii") == value,
                      "invalid CRC32C pin")


def _crc_bytes(raw):
    return base64.b64encode(google_crc32c.Checksum(raw).digest()).decode("ascii")


def _etag(blob):
    value = blob.etag
    _contract.require(type(value) is str and bool(value), "missing object ETag")
    return value


def _json_ref(store, ref, digest, name):
    _contract._keys(ref, "bucket objectKey generation sha256 byteSize crc32c")
    _contract.require(name in {"scope.json", _contract.MANIFEST, "proof.json"}
                      and ref["bucket"] == store.bucket_name
                      and ref["objectKey"] == f"{_contract.FORENSIC_PREFIX}/associations/{digest}/{name}",
                      "foreign association reference")
    _generation(ref["generation"])
    _contract._digest(ref["sha256"])
    _contract._integer(ref["byteSize"])
    limit = {"scope.json": _contract.MAX_SCOPE_BYTES,
             _contract.MANIFEST: native.MAX_EVIDENCE_MANIFEST_BYTES,
             "proof.json": _contract.MAX_SCOPE_BYTES * 2}[name]
    _contract.require(ref["byteSize"] <= limit, "association exceeds native limit")
    _crc(ref["crc32c"])


def _check_json(store, blob, ref, digest, name, etag=None):
    _json_ref(store, ref, digest, name)
    _contract.require(str(blob.generation) == ref["generation"]
                      and type(blob.size) is int and blob.size == ref["byteSize"]
                      and blob.crc32c == ref["crc32c"] and blob.content_type == "application/json"
                      and not getattr(blob, "content_encoding", None)
                      and blob.metadata == {"purpose": _contract.PURPOSE, "scope-sha256": digest,
                                            "sha256": ref["sha256"], "byte-size": str(ref["byteSize"])},
                      "immutable association metadata differs")
    current = _etag(blob)
    _contract.require(etag is None or current == etag, "association ETag changed")
    return current


class _BoundedBytes(io.BytesIO):
    def __init__(self, limit):
        super().__init__()
        self.limit = limit

    def write(self, block):
        _contract.require(self.tell() + len(block) <= self.limit, "association exceeds pinned size")
        return super().write(block)


def _read_json(store, blob, ref, digest, name, checks):
    etag = _check_json(store, blob, ref, digest, name)
    with _BoundedBytes(ref["byteSize"]) as sink:
        blob.download_to_file(sink, if_generation_match=_generation(ref["generation"]),
                              if_etag_match=etag, checksum="crc32c", raw_download=True,
                              retry=None, timeout=store.timeout_seconds)
        raw = sink.getvalue()
    _contract.require((len(raw), hashlib.sha256(raw).hexdigest(), _crc_bytes(raw))
                      == (ref["byteSize"], ref["sha256"], ref["crc32c"]), "association bytes differ")
    blob.reload(if_generation_match=_generation(ref["generation"]), if_etag_match=etag,
                timeout=store.timeout_seconds)
    _check_json(store, blob, ref, digest, name, etag)
    checks.append((blob, ref, name, etag))
    return raw


def _get_json(store, ref, digest, name, checks):
    _json_ref(store, ref, digest, name)
    blob = store.client.bucket(store.bucket_name).blob(ref["objectKey"], generation=_generation(ref["generation"]))
    blob.reload(if_generation_match=_generation(ref["generation"]), timeout=store.timeout_seconds)
    return _read_json(store, blob, ref, digest, name, checks)


def _pointer(store, archive, scope, generation):
    _contract._keys(archive, "schemaVersion format bucket objectKey generation storedSha256 storedSize "
                             "tarSha256 tarSize crc32c zstdLevel")
    _contract.require(type(archive["schemaVersion"]) is int and archive["schemaVersion"] == native.POINTER_SCHEMA_VERSION
                      and type(archive["zstdLevel"]) is int and archive["zstdLevel"] == 10
                      and archive["format"] == native.ARCHIVE_FORMAT and archive["generation"] == generation,
                      "archive pointer contract differs")
    _generation(archive["generation"])
    _crc(archive["crc32c"])
    for key in ("storedSha256", "tarSha256"):
        _contract._digest(archive[key])
    for key in ("storedSize", "tarSize"):
        _contract._integer(archive[key])
    pins = scope["archive"]
    _contract.require((archive["storedSha256"], archive["storedSize"], archive["tarSha256"], archive["tarSize"])
                      == (pins["sha256"], pins["byteSize"], pins["tarSha256"], pins["tarByteSize"]),
                      "archive pointer differs from scope")
    # createdAt was deliberately omitted by the backup: it is an observation,
    # not a signed content identity, and must never be supplied by cloud JSON.
    pointer = native.RemoteEvidencePointer.from_dict({
        **archive, "createdAt": datetime.now(timezone.utc).isoformat(),
    })
    native._require_remote_pointer_bounds(pointer)
    store._require_own_bucket(pointer)
    return pointer


def _stat_archive(store, blob, pointer, etag=None):
    kwargs = {"if_generation_match": pointer.generation, "timeout": store.timeout_seconds}
    if etag is not None:
        kwargs["if_etag_match"] = etag
    blob.reload(**kwargs)
    store._verify_blob_against_pointer(blob, pointer)
    expected = native._archive_metadata(native.ArchiveRecord(
        Path(_contract.ARCHIVE), pointer.stored_sha256, pointer.stored_size,
        pointer.tar_sha256, pointer.tar_size, pointer.zstd_level,
    ))
    _contract.require(blob.metadata == expected and not getattr(blob, "content_encoding", None),
                      "archive metadata differs")
    current = _etag(blob)
    _contract.require(etag is None or current == etag, "archive ETag changed")
    return current


def restore(scope_bytes: bytes, *, scope_sha256, expected_instance_id, expected_solver_id,
            expected_engine_job_id, generation: str, proof_generation: str, receipt_sha256: str) -> dict:
    """Return exactly HeldUnpackedRestorationReceipt after a fresh full read.

    receipt_sha256 pins the backup's ORIGINAL local proof bytes, including its
    proofObject. No bucket, prefix, credential, local source or output path is
    accepted. Refusals expose no provider exception, input payload or metadata.
    """
    try:
        _contract.require(type(scope_bytes) is bytes, "scope must be exact bytes")
        scope = _contract.validate_scope(scope_bytes, scope_sha256, expected_instance_id,
                                         expected_solver_id, expected_engine_job_id)
        _generation(generation)
        _generation(proof_generation)
        _contract._digest(receipt_sha256)
        with tempfile.TemporaryDirectory(prefix="held-hz-restoration-") as temporary:
            store = _contract._configured_store(Path(temporary))
            _contract.require(store.object_prefix == _contract.FORENSIC_PREFIX, "forensic store prefix differs")
            checks = []
            # The first read is addressed by the independent generation. Never
            # look up a latest proof or discover a generation from cloud data.
            key = f"{_contract.FORENSIC_PREFIX}/associations/{scope_sha256}/proof.json"
            blob = store.client.bucket(store.bucket_name).blob(key, generation=_generation(proof_generation))
            blob.reload(if_generation_match=_generation(proof_generation), timeout=store.timeout_seconds)
            _contract.require(type(blob.metadata) is dict, "missing proof metadata")
            proof_ref = {"bucket": store.bucket_name, "objectKey": key, "generation": proof_generation,
                         "sha256": blob.metadata.get("sha256"), "byteSize": blob.size, "crc32c": blob.crc32c}
            raw = _read_json(store, blob, proof_ref, scope_sha256, "proof.json", checks)
            proof = json.loads(raw, object_pairs_hook=_contract._unique_pairs)
            _contract._keys(proof, "schemaVersion purpose scopeSha256 scope archive manifest scopeObject "
                                   "verification authorizesRegistration authorizesCleanup")
            local_proof = _contract._json_bytes({**proof, "proofObject": proof_ref})
            _contract.require(hashlib.sha256(local_proof).hexdigest() == receipt_sha256,
                              "original local receipt digest differs")
            pointer = _pointer(store, proof["archive"], scope, generation)
            for name, ref in (("scope.json", proof["scopeObject"]), (_contract.MANIFEST, proof["manifest"])):
                _json_ref(store, ref, scope_sha256, name)
            archive_identity = pointer.to_dict()
            archive_identity.pop("createdAt")
            pins = scope["manifest"]
            expected = {"schemaVersion": 1, "purpose": _contract.PURPOSE, "scopeSha256": scope_sha256,
                        "scope": scope, "archive": archive_identity, "manifest": proof["manifest"],
                        "scopeObject": proof["scopeObject"],
                        "verification": {"freshGenerationPinnedDownload": True, "exactSidecarBytes": True,
                                         "closedMemberCount": pins["closedMemberCount"],
                                         "closedMemberSetSha256": pins["closedMemberSetSha256"]},
                        "authorizesRegistration": False, "authorizesCleanup": False}
            _contract.require(raw == _contract._json_bytes(expected), "proof differs from original backup contract")
            remote_scope = _get_json(store, proof["scopeObject"], scope_sha256, "scope.json", checks)
            _contract.require(remote_scope == scope_bytes, "remote scope bytes differ")
            manifest = _get_json(store, proof["manifest"], scope_sha256, _contract.MANIFEST, checks)
            _contract.require((len(manifest), hashlib.sha256(manifest).hexdigest())
                              == (pins["byteSize"], pins["sha256"]), "manifest differs from scope")
            count, digest = native.manifest_bundle_member_set_sha256(manifest)
            _contract.require((count, digest) == (pins["closedMemberCount"], pins["closedMemberSetSha256"]),
                              "closed manifest membership differs")
            archive_blob = store.client.bucket(store.bucket_name).blob(pointer.object_key, generation=pointer.generation)
            archive_etag = _stat_archive(store, archive_blob, pointer)
            verified = store.verify_all_manifest_members(pointer, expected_manifest=manifest, fresh_download=True)
            _contract.require(type(verified) is int and verified + 1 == count, "native closed member count differs")
            store.verify_remote_pointer(pointer)
            for association, ref, name, etag in checks:
                association.reload(if_generation_match=_generation(ref["generation"]), if_etag_match=etag,
                                   timeout=store.timeout_seconds)
                _check_json(store, association, ref, scope_sha256, name, etag)
            _stat_archive(store, archive_blob, pointer, archive_etag)
            return {"scopeSha256": scope_sha256, "archiveSha256": pointer.stored_sha256,
                    "archiveBytes": pointer.stored_size, "manifestSha256": pins["sha256"],
                    "manifestBytes": pins["byteSize"], "generation": generation,
                    "proofGeneration": proof_generation, "receiptSha256": receipt_sha256,
                    "restoredAt": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")}
    except Exception:
        # Native, ADC and provider exceptions may contain credentials, paths or
        # metadata. Suppress their text and traceback chain at this boundary.
        raise HeldRestorationRefused("held evidence restoration refused; source remains held") from None
