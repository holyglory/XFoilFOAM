"""Credential-free native peers for the registered processor probe journey.

Only the object-store SDK and the stopped ordinary service replay are wired by
this fixture. Packing, source HTTP/authentication, byte proof and extraction use
production code. Run only inside the parent's registered scratch wrapper.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "tests")]

import google_crc32c
from airfoilfoam import evidence_store as native
from airfoilfoam import processor_file_restore as custody


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def crc(raw):
    return base64.b64encode(google_crc32c.Checksum(raw).digest()).decode("ascii")


def ordinary(root):
    tree = root / "ordinary-tree"
    rows = []
    for field in ("U", "p"):
        name = f"time_directories/0.125/{field}"
        raw = f"retained original {field}\n".encode()
        path = tree / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        rows.append({"path": name, "byteSize": len(raw), "sha256": sha(raw), "role": "time_directory"})
    manifest_raw = custody._json_bytes({"schemaVersion": 2, "files": rows})
    (tree / custody.MANIFEST).write_bytes(manifest_raw)
    record = native.create_tar_zst(tree, root / "ordinary.tar.zst", level=10)
    raw = record.path.read_bytes()
    count, membership = native.manifest_bundle_member_set_sha256(manifest_raw)
    remote = {"bucket": "isolated-processor-ordinary", "objectKey": f"solver-evidence/v1/sha256/{record.stored_sha256[:2]}/{record.stored_sha256}.tar.zst",
              "generation": "18446744073709551614", "storedSha256": record.stored_sha256,
              "storedByteSize": record.stored_size, "tarSha256": record.tar_sha256,
              "tarByteSize": record.tar_size, "manifestSha256": sha(manifest_raw),
              "manifestByteSize": len(manifest_raw), "zstdLevel": 10,
              "bundledFileCount": count - 1, "crc32c": crc(raw)}
    result = {"remote": remote, "memberSetSha256": membership, "memberCount": count,
              "sample": {key: rows[0][key] for key in ("path", "sha256", "byteSize")},
              "files": len(rows), "bytes": sum(row["byteSize"] for row in rows)}
    (root / "ordinary.json").write_text(json.dumps(result))
    print(json.dumps(result), flush=True)


def restore(root, supplied):
    state = json.loads((root / "ordinary.json").read_text())
    remote = state["remote"]
    pointer = native.RemoteEvidencePointer(
        bucket=remote["bucket"], object_key=remote["objectKey"], generation=int(remote["generation"]),
        stored_sha256=remote["storedSha256"], stored_size=remote["storedByteSize"],
        tar_sha256=remote["tarSha256"], tar_size=remote["tarByteSize"], crc32c=remote["crc32c"],
        zstd_level=10, created_at="1970-01-01T00:00:00+00:00")
    from tempfile import TemporaryDirectory
    with TemporaryDirectory(dir=root, prefix="ordinary-readback-") as temporary:
        target = Path(temporary) / "restore"
        count = native.extract_verified_evidence_archive(Path(supplied), target, compression="zstd", pointer=pointer)
        raw = (target / custody.MANIFEST).read_bytes()
        assert sha(raw) == remote["manifestSha256"]
        assert count == state["memberCount"] - 1
        for row in json.loads(raw)["files"]:
            data = (target / row["path"]).read_bytes()
            assert len(data) == row["byteSize"] and sha(data) == row["sha256"]
    print(json.dumps({"manifestSha256": remote["manifestSha256"], "memberSetSha256": state["memberSetSha256"],
                      "memberCount": state["memberCount"], "sample": state["sample"]}), flush=True)


def serve(root, source):
    import test_evidence_store as provider
    from airfoilfoam import processor_file_source as source_module
    from airfoilfoam.config import Settings
    # The process runs in its private scratch, with a filtered environment, so
    # importing the existing API/auth helper cannot load checkout env files.
    from airfoilfoam.api import main as api
    from fastapi import FastAPI
    import uvicorn

    tree = root / "processor-tree"
    rows = []
    for rank in range(2):
        for field in ("U", "p"):
            name = f"{source['casePath']}/processor{rank}/0.125/{field}"
            raw = name.encode() + b"\x00\xff\n"
            path = tree / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(raw)
            path.chmod(0o640)
            os.utime(path, ns=(1_700_000_000_123456789, 1_700_000_000_123456789))
            info = path.stat()
            rows.append({"path": name, "byteSize": len(raw), "sha256": sha(raw), "mode": 0o640,
                         "uid": info.st_uid, "gid": info.st_gid, "mtimeNs": info.st_mtime_ns})
    manifest = {"schemaVersion": 1, "purpose": custody.PURPOSE, "source": source,
                "latestTime": "0.5", "rankCount": 2, "files": sorted(rows, key=lambda row: row["path"])}
    manifest_raw = custody._json_bytes(manifest)
    (tree / custody.MANIFEST).write_bytes(manifest_raw)
    record = native.create_tar_zst(tree, root / custody.ARCHIVE, level=10)
    archive_raw = record.path.read_bytes()
    count, membership = native.manifest_bundle_member_set_sha256(manifest_raw)
    scope = {"schemaVersion": 1, "purpose": custody.PURPOSE, "source": source,
             "latestTime": "0.5", "rankCount": 2,
             "archive": {"sha256": record.stored_sha256, "byteSize": record.stored_size,
                         "tarSha256": record.tar_sha256, "tarByteSize": record.tar_size},
             "manifest": {"sha256": sha(manifest_raw), "byteSize": len(manifest_raw),
                          "closedMemberCount": count, "closedMemberSetSha256": membership}}
    scope_raw = custody._json_bytes(scope)
    digest = sha(scope_raw)
    pointer = native.RemoteEvidencePointer(
        bucket="processor-journey-fixture", object_key=f"{custody.PREFIX}/sha256/{record.stored_sha256[:2]}/{record.stored_sha256}.tar.zst",
        generation=2**64 - 2, stored_sha256=record.stored_sha256, stored_size=record.stored_size,
        tar_sha256=record.tar_sha256, tar_size=record.tar_size, crc32c=crc(archive_raw), zstd_level=10,
        created_at="1970-01-01T00:00:00+00:00")

    def reference(name, raw, generation):
        return {"bucket": pointer.bucket, "objectKey": f"{custody.PREFIX}/associations/{digest}/{name}",
                "generation": str(generation), "sha256": sha(raw), "byteSize": len(raw), "crc32c": crc(raw)}

    proof = custody._proof(digest, scope, pointer, reference(custody.MANIFEST, manifest_raw, 2**53 + 7),
                           reference("scope.json", scope_raw, 2**53 + 9))
    proof_raw = custody._json_bytes(proof)
    proof_ref = reference("proof.json", proof_raw, 2**64 - 1)
    receipt_raw = custody._json_bytes({**proof, "proofObject": proof_ref})
    pins = {"source": source, "scopeSha256": digest, "receiptSha256": sha(receipt_raw),
            "generation": str(pointer.generation), "proofGeneration": proof_ref["generation"]}
    frame = struct.pack(">4sIIIQ", b"XFP1", len(scope_raw), len(receipt_raw), len(manifest_raw), len(archive_raw))
    (root / "expected.frame").write_bytes(frame + scope_raw + receipt_raw + manifest_raw + archive_raw)
    client = provider._FakeStorageClient()
    for ref, raw in ((proof_ref, proof_raw), (proof["scopeObject"], scope_raw), (proof["manifest"], manifest_raw)):
        client.objects[(pointer.bucket, ref["objectKey"])] = provider._StoredObject(
            raw, source_module._json_metadata(digest, ref), "application/json", ref["crc32c"], int(ref["generation"]))
    client.objects[(pointer.bucket, pointer.object_key)] = provider._StoredObject(
        archive_raw, native._archive_metadata(record), "application/zstd", pointer.crc32c, pointer.generation)
    original_blob = provider._FakeBlob
    reads = []

    class ReadOnlyBlob(original_blob):
        def reload(self, *, timeout, retry=None):
            assert retry is None and 0 < timeout <= source_module.PROVIDER_TIMEOUT_SECONDS
            return super().reload(timeout=timeout)

        def download_to_file(self, sink, *, if_generation_match, checksum, timeout, raw_download, retry):
            assert checksum == "crc32c" and raw_download is True and retry is None and timeout > 0
            item = client.objects[self._identity]
            assert item.generation == if_generation_match
            reads.append([self.name, str(if_generation_match)])
            for offset in range(0, len(item.data), 31):
                sink.write(item.data[offset:offset + 31])
            (root / "provider-reads.json").write_text(json.dumps(reads))

        def upload_from_filename(self, *args, **kwargs):
            raise AssertionError("A read-only journey must never upload")

    provider._FakeBlob = ReadOnlyBlob
    settings = Settings(_env_file=None, data_dir=root / "hub-data", evidence_bucket=pointer.bucket,
                        control_plane_token="isolated-processor-engine-control")
    source_module._configured_store = lambda settings, work, guard: native.EvidenceObjectStore(
        pointer.bucket, work / "store", client=client, object_prefix=custody.PREFIX, timeout_seconds=guard.timeout())
    app = FastAPI()
    app.include_router(source_module.processor_source_router(settings, api._require_control_plane_bearer))
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen(16)
    print(json.dumps({"port": sock.getsockname()[1], "pins": pins,
                      "manifestSha256": sha(manifest_raw), "archiveSha256": record.stored_sha256,
                      "memberSetSha256": membership}), flush=True)
    uvicorn.Server(uvicorn.Config(app, log_level="error", lifespan="off")).run(sockets=[sock])


if __name__ == "__main__":
    mode, location, *arguments = sys.argv[1:]
    root = Path(location).resolve(strict=True)
    assert root != ROOT and root.is_dir() and os.stat(root).st_uid == os.geteuid()
    if mode == "ordinary":
        ordinary(root)
    elif mode == "restore":
        restore(root, arguments[0])
    elif mode == "serve":
        serve(root, json.loads((root / "source.json").read_text()))
    else:
        raise ValueError("Unknown journey fixture mode")
