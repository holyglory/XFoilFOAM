"""Disposable integration transport; the product still verifies real zstd bytes."""
from __future__ import annotations

import base64
import fcntl
import hashlib
import json
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[3]
root = Path(sys.argv[1])
action = sys.argv[2]
fault = sys.argv[3] if len(sys.argv) > 3 else ""
if action == "preview" and fault != "current":
    # Only this disposable subprocess imports a historical HUB reader.
    reader = {"reader-drift": "drift", "852182f7": "mapped"}.get(fault, "legacy")
    sys.path.insert(0, str(root / reader))
    from airfoilfoam import retention
    assert hasattr(retention, "_full_strip_manifest_members") == (reader == "mapped")
sys.path.insert(0, str(ROOT / "tests"))
from test_evidence_migration import _FakeClient, _FakeBlob, _StoredObject
from airfoilfoam.config import Settings
from airfoilfoam.evidence_runtime import evidence_pointer_path
from airfoilfoam.evidence_store import EvidenceObjectStore, create_tar_zst

entry = ROOT / "scripts/deploy/preview-hub-progressive-time-duplicates.py"
native = runpy.run_path(str(entry))
JOB = native["JOB"]
settings = Settings(data_dir=root / "data", evidence_bucket="test-bucket")
job = settings.job_dir(JOB)
sha = lambda raw: hashlib.sha256(raw).hexdigest()


def prepare():
    # Both reviewed sets include config.py. A new gateway feature flag in the
    # checkout must not silently change which reader proves the second restore.
    for folder, revision in (
        ("legacy", "fa203eb3f6c4458c27a94c9965a0539ff2c026af"),
        ("mapped", "852182f7dda02c6a60677a247bae70cf181ff727"),
    ):
        package = root / folder / "airfoilfoam"
        package.mkdir(parents=True)
        for name in ("__init__", "config", "evidence_runtime", "evidence_store", "retention", "evidence_migration"):
            path = f"src/airfoilfoam/{name}.py"
            (package / f"{name}.py").write_bytes(subprocess.check_output(["git", "show", f"{revision}:{path}"], cwd=ROOT))
    # A still-importable but unreviewed archive reader must fail before I/O.
    drift = shutil.copytree(root / "legacy" / "airfoilfoam", root / "drift" / "airfoilfoam") / "evidence_store.py"
    drift.write_bytes(drift.read_bytes().replace(b"if fresh_download:", b"if fresh_download is True:", 1))
    job.mkdir(parents=True)
    (job / ".execute.lock").write_bytes(b"")
    for name in ("request", "status", "result"):
        (job / (name + ".json")).write_text(json.dumps({"state": "failed", "job_id": JOB,"execution_id":JOB}))
    client, archives = _FakeClient(), []
    with tempfile.TemporaryDirectory() as temporary:
        store = EvidenceObjectStore("test-bucket", Path(temporary), client=client)
        for i in range(8):
            evidence = job / "cases/c0p05_u166" / f"a{i}/evidence"
            post = job / "cases/c0p05_u166" / f"transient_a{i}"
            files, members = [], []
            for name in ("T", "U", "time"):
                cls = "volVectorField" if name == "U" else "volScalarField" if name == "T" else "dictionary"
                count=2*1024*1024 if i==0 and name=="T" else 4096
                raw = f"FoamFile {{ version 2.0; format ascii; class {cls}; object {name}; }}\n".encode() + bytes([65+i])*count
                member = "time_directories/0.00241547159105/" + name
                path = evidence / member
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(raw)
                local = post / "0.00241547159105" / name
                local.parent.mkdir(parents=True, exist_ok=True)
                local.write_bytes(raw)
                files.append({"path": member, "sha256": sha(raw), "byteSize": len(raw)})
                members.append({"path": member, "sha256": sha(raw), "byteSize": str(len(raw)), "kind": "field_data"})
            files.append({"path": "frames/retained.png", "sha256": sha(b"frame"), "byteSize": 5})
            (post / "frames").mkdir()
            (post / "frames/retained.png").write_bytes(b"frame")
            processor = post / "processor0/0.00241547159105/U"
            processor.parent.mkdir(parents=True)
            processor.write_bytes(b"uncovered processor evidence")
            raw = json.dumps({"casePath": f"/data/airfoilfoam/jobs/{JOB}/cases/c0p05_u166",
                "postPath": f"/data/airfoilfoam/jobs/{JOB}/cases/c0p05_u166/transient_a{i}",
                "files": files, "bundleExcludes": ["frames"]}, sort_keys=True).encode()
            (evidence / "evidence_manifest.json").write_bytes(raw)
            archive = create_tar_zst(evidence, root / f"source-{i}.tar.zst")
            pointer = store.upload_archive(archive, evidence_pointer_path(evidence))
            members.append({"path": "evidence_manifest.json", "sha256": sha(raw), "byteSize": str(len(raw)), "kind": "manifest"})
            archives.append({"token": str(uuid4()), "previousToken": str(uuid4()), "previousJob": str(uuid4()),
                "unitId": str(uuid4()), "resultAttemptId": str(uuid4()), "resultId": str(uuid4()),
                "archiveId": str(uuid4()), "blobId": str(uuid4()), "sourceArtifactId": str(uuid4()),
                "alpha": i, "manifestKey": f"jobs/{JOB}/" + str(evidence.relative_to(job)) + "/evidence_manifest.json",
                "remote": pointer.to_dict(), "members": members})
    payload = [{"bucket": bucket, "key": key, "data": base64.b64encode(obj.data).decode(),
        "metadata": obj.metadata, "contentType": obj.content_type, "crc32c": obj.crc32c, "generation": obj.generation}
        for (bucket,key),obj in client.objects.items()]
    (root / "objects.json").write_text(json.dumps(payload))
    print(json.dumps({"archives": archives}))


class _PreviewClient(_FakeClient):
    # The parent can stop the child as soon as it receives a refusal. Record
    # initialization and each successful download before any response is sent.
    @property
    def download_count(self):
        return self._download_count

    @download_count.setter
    def download_count(self, value):
        self._download_count = value
        (root / "last-download-count").write_text(str(value))


def preview():
    client = _PreviewClient()
    for obj in json.loads((root / "objects.json").read_text()):
        client.objects[obj["bucket"],obj["key"]] = _StoredObject(base64.b64decode(obj["data"]),
            obj["metadata"], obj["contentType"], obj["crc32c"], obj["generation"])
    assert entry.read_bytes() == sys.argv[4].encode()
    lock = None
    if fault:
        if fault == "private":
            def unavailable(self, *args, **kwargs):
                raise RuntimeError("fixture-private-value")
            _FakeBlob.download_to_filename=unavailable
        if fault == "wait":
            download=_FakeBlob.download_to_filename
            def slow(self, *args, **kwargs):
                (root / "cloud-entered").write_text("locked")
                time.sleep(30)
                return download(self,*args,**kwargs)
            _FakeBlob.download_to_filename=slow
        if fault == "lock":
            lock = (job / ".execute.lock").open("rb")
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        obj = next(iter(client.objects.values()))
        if fault == "generation":
            obj.generation += 1
        elif fault == "generation-race":
            # Metadata matches. Replace the object only after reload, before
            # the real reader's generation-conditional download reaches GCS.
            download = _FakeBlob.download_to_filename
            def replace_before_get(self, filename, **kwargs):
                current = self.client.objects[self.identity]
                if kwargs.get("if_generation_match") == current.generation:
                    (root / "conditional-get").touch()
                current.generation += 1
                return download(self, filename, **kwargs)
            _FakeBlob.download_to_filename = replace_before_get
        elif fault == "tail":
            obj.data += b"bad trailing bytes"
        elif fault == "local":
            (job / "cases/c0p05_u166/transient_a0/0.00241547159105/T").write_bytes(b"changed")
        elif fault == "symlink":
            path = job / "cases/c0p05_u166/transient_a0/0.00241547159105/T"
            path.unlink()
            path.symlink_to(root / "source-0.tar.zst")
    with tempfile.TemporaryDirectory() as temporary:
        store = EvidenceObjectStore("test-bucket", Path(temporary), client=client)
        try:
            code = native["serve"](sys.argv[5], settings=settings, store=store)
        finally:
            if lock:
                lock.close()
        return code


def missing_member():
    """Consistent outer pins cannot substitute for complete member custody."""
    client = _FakeClient()
    objects=json.loads((root / "objects.json").read_text())
    evidence=job / "cases/c0p05_u166/a0/evidence"
    with tempfile.TemporaryDirectory() as temporary:
        copied=Path(temporary) / "source"
        shutil.copytree(evidence,copied)
        # Omit an unselected bookkeeping member, preserving the original
        # complete manifest and therefore the database member set.
        (copied / "time_directories/0.00241547159105/time").unlink()
        pointer_name=evidence_pointer_path(copied)
        if pointer_name.exists():
            pointer_name.unlink()
        record=create_tar_zst(copied,Path(temporary)/"missing.tar.zst")
        store=EvidenceObjectStore("test-bucket",Path(temporary)/"cache",client=client)
        pointer=store.upload_archive(record,evidence_pointer_path(evidence))
        for (bucket,key),obj in client.objects.items():
            objects.append({"bucket":bucket,"key":key,"data":base64.b64encode(obj.data).decode(),
                "metadata":obj.metadata,"contentType":obj.content_type,"crc32c":obj.crc32c,"generation":obj.generation})
    (root / "objects.json").write_text(json.dumps(objects))
    print(json.dumps(pointer.to_dict()))


if action == "prepare":
    prepare()
elif action == "preview":
    sys.exit(preview())
elif action == "missing-member":
    missing_member()
else:
    raise ValueError("Unknown disposable fixture operation")
