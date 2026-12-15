"""Independent hub IO/roundtrip contract; source selection stays in test_retention.

Existing test_evidence_store covers native transport and held-pair copies, but
cannot express this exact MPI manifest, pinned verify-existing mode and full
private scratch restore. Reuse its fake transport and physical-space fixture,
while exercising real native creation, extraction and every member's bytes.
No database, solver fixtures, credentials, live cloud or source cleanup.
"""
from __future__ import annotations

from copy import deepcopy
import hashlib
import importlib
import io
import json
import os
from pathlib import Path
import shutil
import stat
import tarfile
from types import SimpleNamespace

import pytest
import zstandard

from airfoilfoam import evidence_store as native
from test_evidence_store import _FakeBlob, _FakeStorageClient, _toy_archive_volume  # noqa: F401


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _write_private(path, raw):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.exists():
        path.chmod(0o600)
    path.write_bytes(raw)
    path.chmod(0o400)


def _pin_scope(pilot, scope=None, raw=None):
    pilot.scope = deepcopy(scope if scope is not None else pilot.scope)
    pilot.scope_raw = raw if raw is not None else pilot.hub._json_bytes(pilot.scope)
    pilot.digest = _sha(pilot.scope_raw)
    pilot.scope_path = pilot.root / "scopes" / (pilot.digest + ".json")
    _write_private(pilot.scope_path, pilot.scope_raw)


def _stage(pilot, manifest_raw=None, archive_bytes=None, record=None):
    if manifest_raw is not None:
        pilot.manifest_raw = manifest_raw
        count, digest = native.manifest_bundle_member_set_sha256(manifest_raw)
        pilot.scope["manifest"] = {"sha256": _sha(manifest_raw), "byteSize": len(manifest_raw),
                                   "closedMemberCount": count, "closedMemberSetSha256": digest}
    if archive_bytes is not None:
        pilot.archive_bytes = archive_bytes
        if record is None:
            path = pilot.root / "test-replacement.tar.zst"
            path.write_bytes(archive_bytes)
            record = native.inspect_tar_zst(path, level=10)
        pilot.scope["archive"] = {"sha256": record.stored_sha256, "byteSize": record.stored_size,
                                  "tarSha256": record.tar_sha256, "tarByteSize": record.tar_size}
    pilot.stage = pilot.root / "staging" / pilot.scope["manifest"]["sha256"]
    pilot.stage.mkdir(mode=0o700, exist_ok=True)
    _write_private(pilot.stage / pilot.hub.ARCHIVE, pilot.archive_bytes)
    _write_private(pilot.stage / pilot.hub.MANIFEST, pilot.manifest_raw)
    _pin_scope(pilot)


@pytest.fixture
def pilot(tmp_path, monkeypatch):
    deploy = Path(__file__).resolve().parents[1] / "scripts/deploy"
    monkeypatch.syspath_prepend(str(deploy))
    hub = importlib.import_module("hz_processor_custody")
    root = tmp_path / "private"
    root.mkdir(mode=0o700)
    for name in ("scopes", "staging", "work", "proofs"):
        (root / name).mkdir(mode=0o700)
    monkeypatch.setattr(hub, "OPERATOR_ROOT", root)
    source = {"instanceId": "hz-solver2", "solverId": "00000002-1111-4111-8111-111111111111",
              "engineJobId": "00000003-1111-4111-8111-111111111111", "planSha256": "a" * 64,
              "readbackSha256": "b" * 64, "scientificSha256": "c" * 64,
              "casePath": "cases/c23_u17/transient_a0"}
    tree = tmp_path / "original"
    members, rows = {}, []
    fields = ("rho", "p", "alphat", "omega", "T", "U", "k", "phi", "nut", "uniform/time",
              "uniform/cumulativeContErr", "uniform/functionObjects/functionObjectProperties")
    for rank in range(2):
        for time in ("0.125", "0.25"):
            for field in fields:
                name = f"{source['casePath']}/processor{rank}/{time}/{field}"
                raw = name.encode() + b"\n\x00\xff\n"
                path = tree / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(raw)
                path.chmod(0o640)
                os.utime(path, ns=(1_700_000_000_123456789, 1_700_000_000_123456789))
                st = path.stat()
                rows.append({"path": name, "byteSize": len(raw), "sha256": _sha(raw), "mode": 0o640,
                             "uid": st.st_uid, "gid": st.st_gid, "mtimeNs": st.st_mtime_ns})
                members[name] = raw
    manifest = {"schemaVersion": 1, "purpose": hub.PURPOSE, "source": source,
                "latestTime": "0.5", "rankCount": 2, "files": sorted(rows, key=lambda row: row["path"])}
    manifest_raw = hub._json_bytes(manifest)
    (tree / hub.MANIFEST).write_bytes(manifest_raw)
    record = native.create_tar_zst(tree, tmp_path / "original.tar.zst", level=10)
    client = _FakeStorageClient()
    configure_store = hub._configured_store
    monkeypatch.setattr(hub, "_configured_store", lambda work: native.EvidenceObjectStore(
        "test-bucket", work / "cache", client=client, object_prefix=hub.PREFIX))
    state = SimpleNamespace(hub=hub, root=root, source=source, tree=tree, members=members,
                            manifest=manifest, manifest_raw=manifest_raw, archive_bytes=record.path.read_bytes(),
                            archive_original=record.path, client=client, configure_store=configure_store,
                            scope={"schemaVersion": 1, "purpose": hub.PURPOSE, "source": source,
                                   "latestTime": "0.5", "rankCount": 2})
    _stage(state, manifest_raw, state.archive_bytes, record)
    originals = [*tree.rglob("*"), record.path]
    state.originals = {path: (path.read_bytes(), hub._identity(path.stat())) for path in originals if path.is_file()}
    return state


def _backup(pilot, backup=True):
    return pilot.hub.backup_processor_times(pilot.digest, pilot.source, backup=backup)


def _verify(pilot, result, **pins):
    return pilot.hub.verify_existing(pilot.digest, pilot.source,
                                     pins.get("receipt", result["receiptSha256"]), pins.get("generation", result["generation"]))


def _originals_unchanged(pilot):
    for path, (raw, identity) in pilot.originals.items():
        assert path.read_bytes() == raw
        assert pilot.hub._identity(path.stat()) == identity
    assert not list((pilot.root / "work").iterdir())


def _argv(pilot):
    return ["--scope-sha256", pilot.digest, "--instance-id", pilot.source["instanceId"],
            "--solver-id", pilot.source["solverId"], "--engine-job-id", pilot.source["engineJobId"],
            "--plan-sha256", pilot.source["planSha256"], "--readback-sha256", pilot.source["readbackSha256"],
            "--scientific-sha256", pilot.source["scientificSha256"], "--case-path", pilot.source["casePath"]]


def test_default_cli_validates_all_members_without_config_network_or_writes(pilot, monkeypatch, capsys):
    def forbidden(*args, **kwargs):
        pytest.fail("default mode must not initialize storage or restore scratch")

    monkeypatch.setattr(pilot.hub, "_configured_store", forbidden)
    monkeypatch.setattr(pilot.hub.tempfile, "TemporaryDirectory", forbidden)
    assert pilot.hub.main(_argv(pilot)) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["state"] == "verified-local-only"
    assert result["closedMemberCount"] == len(pilot.members) + 1
    assert not result["authorizesCleanup"]
    assert not pilot.client.objects and not list((pilot.root / "proofs").iterdir())
    _originals_unchanged(pilot)


def test_backup_and_pinned_verify_fresh_restore_every_byte_in_private_scratch(pilot, monkeypatch):
    restores = []
    extract = native.extract_verified_evidence_archive

    def checked_extract(path, destination, **kwargs):
        assert Path(path).resolve().is_relative_to((pilot.root / "work").resolve())
        assert destination.resolve().is_relative_to((pilot.root / "work").resolve())
        assert not kwargs.get("include_prefixes")
        result = extract(path, destination, **kwargs)
        files = {p.relative_to(destination).as_posix(): p for p in destination.rglob("*") if p.is_file()}
        assert set(files) == set(pilot.members) | {pilot.hub.MANIFEST}
        for name, raw in {**pilot.members, pilot.hub.MANIFEST: pilot.manifest_raw}.items():
            assert files[name].read_bytes() == raw
            assert stat.S_IMODE(files[name].stat().st_mode) == 0o600
        restores.append(kwargs["pointer"].generation)
        return result

    monkeypatch.setattr(native, "extract_verified_evidence_archive", checked_extract)
    first = _backup(pilot)
    assert first["state"] == "verified-processor-copy"
    receipt_path = Path(first["localProof"])
    receipt_raw, inode = receipt_path.read_bytes(), receipt_path.stat().st_ino
    receipt = json.loads(receipt_raw)
    assert first["receiptSha256"] == _sha(receipt_raw)
    assert receipt["scope"] == pilot.scope
    assert receipt["verification"] == {
        "freshGenerationPinnedDownload": True, "exactSidecarBytes": True, "fullScratchRestore": True,
        "closedMemberCount": len(pilot.members) + 1,
        "closedMemberSetSha256": pilot.scope["manifest"]["closedMemberSetSha256"],
    }
    assert receipt["authorizesCleanup"] is False and receipt["authorizesRegistration"] is False
    archive = receipt["archive"]
    assert pilot.client.objects[(archive["bucket"], archive["objectKey"])].data == pilot.archive_bytes
    for key, raw in (("manifest", pilot.manifest_raw), ("scopeObject", pilot.scope_raw),
                     ("proofObject", pilot.hub._json_bytes({k: v for k, v in receipt.items() if k != "proofObject"}))):
        ref = receipt[key]
        obj = pilot.client.objects[(ref["bucket"], ref["objectKey"])]
        assert obj.data == raw and str(obj.generation) == ref["generation"]
        assert obj.crc32c == ref["crc32c"] and len(raw) == ref["byteSize"] and _sha(raw) == ref["sha256"]
    assert len(pilot.client.objects) == 4 and pilot.client.downloads == 4
    assert all(key.startswith(pilot.hub.PREFIX + "/") for bucket, key in pilot.client.objects)
    generations = {key: obj.generation for key, obj in pilot.client.objects.items()}
    replay = _backup(pilot)
    assert replay["receiptSha256"] == first["receiptSha256"] and replay["generation"] == first["generation"]
    assert receipt_path.read_bytes() == receipt_raw and receipt_path.stat().st_ino == inode
    assert {key: obj.generation for key, obj in pilot.client.objects.items()} == generations
    uploads = pilot.client.upload_attempts
    # Existing custody can be checked without any source/staging archive.
    shutil.rmtree(pilot.stage)
    verified = _verify(pilot, first)
    assert verified["state"] == "verified-existing-processor-copy"
    assert verified["receiptSha256"] == first["receiptSha256"]
    assert pilot.client.upload_attempts == uploads and pilot.client.downloads == 12
    assert restores == [int(first["generation"])] * 3
    assert receipt_path.read_bytes() == receipt_raw and receipt_path.stat().st_ino == inode
    canonical = native.EvidenceObjectStore("test-bucket", pilot.root / "work/canonical", client=pilot.client)
    with pytest.raises(native.EvidenceHydrationError, match="prefix"):
        canonical.verify_remote_pointer(native.RemoteEvidencePointer.from_dict({**archive, "createdAt": "unused"}))
    shutil.rmtree(pilot.root / "work/canonical")
    _originals_unchanged(pilot)


def test_only_existing_bucket_and_fixed_separate_namespace_are_configured(pilot, monkeypatch):
    calls = []
    monkeypatch.setattr(native, "EvidenceObjectStore", lambda *a, **kw: calls.append((a, kw)))
    monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_BUCKET", "existing-hub-bucket")
    monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_OBJECT_PREFIX", "solver-evidence/v1")
    monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_GCS_TIMEOUT_SECONDS", "900")
    pilot.configure_store(pilot.root / "work")
    assert calls == [(("existing-hub-bucket", pilot.root / "work/cache"), {
        "object_prefix": "solver-working-hz-processor-times/v1", "timeout_seconds": 900})]
    for value in ("", "gs://other", "bucket/path", "https://other.invalid"):
        monkeypatch.setenv("AIRFOILFOAM_EVIDENCE_BUCKET", value)
        with pytest.raises(ValueError):
            pilot.configure_store(pilot.root / "work")
    assert len(calls) == 1


@pytest.mark.parametrize("field", ["instanceId", "solverId", "engineJobId", "planSha256", "readbackSha256", "scientificSha256", "casePath"])
def test_every_provenance_pin_is_independent_of_staging(pilot, field):
    scope = deepcopy(pilot.scope)
    scope["source"][field] = "different"
    _pin_scope(pilot, scope)
    with pytest.raises(ValueError):
        _backup(pilot)
    assert not pilot.client.objects
    _originals_unchanged(pilot)


@pytest.mark.parametrize("fault", ["duplicate", "extra", "noncanonical", "no-newline", "bom", "utf16", "nan", "scope-size", "schema-bool", "rank-bool", "tar-bool"])
def test_scope_is_bounded_canonical_and_strict_before_any_cloud_copy(pilot, fault):
    raw = pilot.scope_raw
    scope = deepcopy(pilot.scope)
    if fault == "duplicate":
        raw = raw.replace(b'"schemaVersion":1', b'"schemaVersion":1,"schemaVersion":1')
    elif fault == "extra":
        scope["extra"] = "forbidden"
    elif fault == "noncanonical":
        raw = json.dumps(scope, indent=2).encode() + b"\n"
    elif fault == "no-newline":
        raw = raw.rstrip(b"\n")
    elif fault == "bom":
        raw = b"\xef\xbb\xbf" + raw
    elif fault == "utf16":
        raw = raw.decode().encode("utf-16")
    elif fault == "nan":
        raw = raw.replace(b'"rankCount":2', b'"rankCount":NaN')
    elif fault == "scope-size":
        raw = b" " * (pilot.hub.MAX_SCOPE_BYTES + 1)
    elif fault == "schema-bool":
        scope["schemaVersion"] = True
    elif fault == "rank-bool":
        scope["rankCount"] = True
    else:
        scope["archive"]["tarByteSize"] = True
    if scope != pilot.scope:
        raw = pilot.hub._json_bytes(scope)
    _pin_scope(pilot, scope, raw)
    with pytest.raises(ValueError):
        _backup(pilot)
    assert not pilot.client.objects and not list((pilot.root / "proofs").iterdir())
    _originals_unchanged(pilot)


@pytest.mark.parametrize("field,value", [
    ("byteSize", 0), ("byteSize", -1), ("byteSize", "12"),
    ("tarByteSize", 0), ("tarByteSize", 2**64), ("sha256", "A" * 64),
])
def test_archive_pins_are_strict_before_archive_io(pilot, monkeypatch, field, value):
    scope = deepcopy(pilot.scope)
    scope["archive"][field] = value
    _pin_scope(pilot, scope)

    def forbidden(*args, **kwargs):
        pytest.fail("invalid pins must fail before archive IO")

    monkeypatch.setattr(pilot.hub, "_file_digests", forbidden)
    with pytest.raises(ValueError):
        _backup(pilot)
    assert not pilot.client.objects


@pytest.mark.parametrize("fault", ["missing-U", "missing-p", "missing-rank", "unequal-times", "latest", "zero-time", "time-alias", "field", "alias", "other-case", "extra-metadata", "size-cap", "file-count", "unsorted"])
def test_shared_manifest_validator_rejects_unsafe_or_incomplete_partition_before_upload(pilot, monkeypatch, fault):
    manifest = deepcopy(pilot.manifest)
    rows = manifest["files"]
    prefix = pilot.source["casePath"]
    if fault in {"missing-U", "missing-p"}:
        field = fault.removeprefix("missing-")
        rows[:] = [row for row in rows if row["path"] != f"{prefix}/processor1/0.125/{field}"]
    elif fault == "missing-rank":
        rows[:] = [row for row in rows if "/processor1/" not in row["path"]]
    elif fault == "unequal-times":
        rows[:] = [row for row in rows if "/processor1/0.25/" not in row["path"]]
    elif fault in {"latest", "zero-time", "time-alias"}:
        new = {"latest": "0.5", "zero-time": "0", "time-alias": "0.1250"}[fault]
        rows[0]["path"] = rows[0]["path"].replace("/0.125/", f"/{new}/")
    elif fault == "field":
        rows[0]["path"] += "/unknown"
    elif fault == "alias":
        rows[0]["path"] = rows[0]["path"].replace("/processor0/", "//processor0/")
    elif fault == "other-case":
        rows[0]["path"] = rows[0]["path"].replace("transient_a0", "transient_a1")
    elif fault == "extra-metadata":
        manifest["cleanup"] = True
    elif fault == "size-cap":
        rows[0]["byteSize"] = 12 * 1024**3 + 1
    elif fault == "file-count":
        manifest["files"] = [rows[0]] * 50_001
    if fault == "unsorted":
        rows.reverse()
    elif fault != "file-count":
        rows.sort(key=lambda row: row["path"])
    raw = pilot.hub._json_bytes(manifest)
    # Pin even invalid input independently, so failure must come from the
    # shared validator rather than merely from a stale manifest digest.
    scope = deepcopy(pilot.scope)
    scope["manifest"].update(sha256=_sha(raw), byteSize=len(raw))
    if fault != "file-count":
        count, digest = native.manifest_bundle_member_set_sha256(raw)
        scope["manifest"].update(closedMemberCount=count, closedMemberSetSha256=digest)
    stage = pilot.root / "staging" / _sha(raw)
    stage.mkdir(mode=0o700)
    _write_private(stage / pilot.hub.ARCHIVE, pilot.archive_bytes)
    _write_private(stage / pilot.hub.MANIFEST, raw)
    _pin_scope(pilot, scope)
    calls = []
    validator = pilot.hub.hz_processor_times.validate_manifest

    def validate(payload, source):
        calls.append((payload, source))
        return validator(payload, source)

    monkeypatch.setattr(pilot.hub.hz_processor_times, "validate_manifest", validate)
    with pytest.raises(ValueError):
        _backup(pilot)
    assert calls == [(raw, pilot.source)]
    assert not pilot.client.objects and not list((pilot.root / "proofs").iterdir())
    _originals_unchanged(pilot)


@pytest.mark.parametrize("fault", ["extra-file", "extra-directory", "symlink", "hardlink", "fifo", "writable", "scope-link", "stage-link", "work-link", "directory-mode"])
def test_unsafe_staging_is_refused_without_cloud_mutation(pilot, fault):
    archive = pilot.stage / pilot.hub.ARCHIVE
    if fault == "extra-file":
        (pilot.stage / "extra").write_bytes(b"not approved")
    elif fault == "extra-directory":
        (pilot.stage / "payload").mkdir()
    elif fault == "symlink":
        archive.unlink()
        archive.symlink_to(pilot.archive_original)
    elif fault == "hardlink":
        os.link(archive, pilot.root / "extra-staged-link")
    elif fault == "fifo":
        archive.unlink()
        os.mkfifo(archive, 0o400)
    elif fault == "writable":
        archive.chmod(0o600)
    elif fault == "scope-link":
        other = pilot.root / "scope-copy.json"
        other.write_bytes(pilot.scope_raw)
        pilot.scope_path.unlink()
        pilot.scope_path.symlink_to(other)
    elif fault in {"stage-link", "work-link"}:
        path = pilot.stage if fault == "stage-link" else pilot.root / "work"
        moved = path.with_name(path.name + "-moved")
        path.rename(moved)
        path.symlink_to(moved, target_is_directory=True)
    else:
        pilot.stage.chmod(0o750)
    with pytest.raises((ValueError, OSError)):
        _backup(pilot)
    assert not pilot.client.objects and not list((pilot.root / "proofs").iterdir())
    _originals_unchanged(pilot)


def _rewrite_archive(pilot, fault):
    # Only small test-owned bytes are repacked; production never repacks.
    with zstandard.ZstdDecompressor().stream_reader(io.BytesIO(pilot.archive_bytes)) as reader:
        original_tar = reader.read()
    members = []
    with tarfile.open(fileobj=io.BytesIO(original_tar), mode="r:") as source:
        for member in source:
            data = source.extractfile(member).read() if member.isfile() else None
            members.append((member, data))
    target = next(member for member, _ in members if member.name.endswith("/U"))
    if fault == "wrong-data":
        members = [(member, b"x" * len(data) if member is target else data) for member, data in members]
    elif fault == "missing":
        members = [(member, data) for member, data in members if member is not target]
    elif fault == "duplicate":
        members.append(next((member, data) for member, data in members if member is target))
    elif fault in {"unlisted", "foreign-directory"}:
        extra = tarfile.TarInfo("outside" if fault == "unlisted" else "cases/foreign")
        if fault == "foreign-directory":
            extra.type = tarfile.DIRTYPE
        members.append((extra, b"" if fault == "unlisted" else None))
    elif fault in {"symlink", "hardlink", "fifo"}:
        target.type = {"symlink": tarfile.SYMTYPE, "hardlink": tarfile.LNKTYPE, "fifo": tarfile.FIFOTYPE}[fault]
        target.linkname = "../outside"
        target.size = 0
        members = [(member, None if member is target else data) for member, data in members]
    elif fault in {"alias", "traversal"}:
        target.name = ("./" if fault == "alias" else "../") + target.name
    elif fault in {"mode", "uid", "gid"}:
        setattr(target, fault, getattr(target, fault) + 1)
    elif fault == "mtime":
        target.mtime = 123
        target.pax_headers.pop("mtime", None)
    elif fault == "sidecar":
        members = [(member, data + b"\n" if member.name == pilot.hub.MANIFEST else data) for member, data in members]
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w", format=tarfile.PAX_FORMAT) as destination:
        for member, data in members:
            if data is not None:
                member.size = len(data)
            destination.addfile(member, io.BytesIO(data) if data is not None else None)
    return zstandard.ZstdCompressor(level=10).compress(output.getvalue())


@pytest.mark.parametrize("fault", ["wrong-data", "missing", "duplicate", "unlisted", "foreign-directory", "symlink", "hardlink", "fifo", "alias", "traversal", "mode", "uid", "gid", "mtime", "sidecar"])
def test_native_membership_and_exact_tar_names_bytes_metadata_are_all_required(pilot, fault):
    _stage(pilot, archive_bytes=_rewrite_archive(pilot, fault))
    with pytest.raises((ValueError, native.EvidenceStoreError)):
        _backup(pilot)
    assert not pilot.client.objects and not list((pilot.root / "proofs").iterdir())
    _originals_unchanged(pilot)


@pytest.mark.parametrize("part", ["archive", "manifest", "tar-pin", "count-pin", "member-set-pin", "time-pin", "rank-pin", "scope-pin"])
def test_stored_tar_sidecar_membership_and_time_pins_are_not_recomputed_from_stage(pilot, part):
    scope = deepcopy(pilot.scope)
    if part in {"archive", "manifest"}:
        name = pilot.hub.ARCHIVE if part == "archive" else pilot.hub.MANIFEST
        path = pilot.stage / name
        raw = path.read_bytes()
        _write_private(path, raw[:-1] + (b"X" if raw[-1:] != b"X" else b"Y"))
    elif part == "tar-pin":
        scope["archive"]["tarSha256"] = "0" * 64
    elif part == "count-pin":
        scope["manifest"]["closedMemberCount"] += 1
    elif part == "member-set-pin":
        scope["manifest"]["closedMemberSetSha256"] = "0" * 64
    elif part == "time-pin":
        scope["latestTime"] = "0.75"
    elif part == "rank-pin":
        scope["rankCount"] = 3
    else:
        pilot.digest = "0" * 64
        _write_private(pilot.root / "scopes" / (pilot.digest + ".json"), pilot.scope_raw)
    if part != "scope-pin":
        _pin_scope(pilot, scope)
    with pytest.raises((ValueError, native.EvidenceStoreError)):
        _backup(pilot)
    assert not pilot.client.objects
    _originals_unchanged(pilot)


@pytest.mark.parametrize("object_name,fault", [
    ("archive", "bytes"), ("archive", "crc"), ("archive", "generation"), ("archive", "metadata"),
    ("manifest", "bytes"), ("manifest", "generation"), ("manifest", "metadata"),
    ("scopeObject", "bytes"), ("scopeObject", "generation"),
    ("proofObject", "bytes"), ("proofObject", "generation"), ("proofObject", "metadata"),
])
def test_verify_existing_rejects_remote_corruption_and_same_bytes_in_new_generation(pilot, object_name, fault):
    first = _backup(pilot)
    path = Path(first["localProof"])
    before, inode = path.read_bytes(), path.stat().st_ino
    receipt = json.loads(before)
    ref = receipt[object_name]
    obj = pilot.client.objects[(ref["bucket"], ref["objectKey"])]
    if fault == "bytes":
        obj.data = obj.data[:-1] + (b"X" if obj.data[-1:] != b"X" else b"Y")
    elif fault == "crc":
        obj.crc32c = "AAAAAA==" if obj.crc32c != "AAAAAA==" else "AQAAAA=="
    elif fault == "generation":
        obj.generation += 1
    else:
        obj.metadata["purpose" if object_name != "archive" else "tar-sha256"] = "changed"
    uploads = pilot.client.upload_attempts
    with pytest.raises((ValueError, native.EvidenceStoreError)):
        _verify(pilot, first)
    assert pilot.client.upload_attempts == uploads
    assert path.read_bytes() == before and path.stat().st_ino == inode
    assert len(pilot.client.objects) == 4
    _originals_unchanged(pilot)


@pytest.mark.parametrize("pin,value", [("receipt", "0" * 64), ("generation", "999"),
                                        ("generation", "01"), ("generation", 1), ("generation", True)])
def test_verify_existing_requires_separate_exact_receipt_and_generation_pins(pilot, monkeypatch, pin, value):
    first = _backup(pilot)

    def forbidden(*args, **kwargs):
        pytest.fail("bad receipt/generation pins must fail before configuring storage")

    monkeypatch.setattr(pilot.hub, "_configured_store", forbidden)
    with pytest.raises(ValueError):
        _verify(pilot, first, **{pin: value})
    _originals_unchanged(pilot)


@pytest.mark.parametrize("fault", ["namespace", "bucket", "generation", "crc", "cleanup", "manifest-generation", "proof-generation"])
def test_rehashed_untrusted_receipt_cannot_redirect_reads_or_grant_authority(pilot, fault):
    first = _backup(pilot)
    path = Path(first["localProof"])
    receipt = json.loads(path.read_bytes())
    if fault == "namespace":
        receipt["archive"]["objectKey"] = receipt["archive"]["objectKey"].replace(pilot.hub.PREFIX, "solver-evidence/v1")
    elif fault == "bucket":
        receipt["archive"]["bucket"] = "other-bucket"
    elif fault == "generation":
        receipt["archive"]["generation"] = "999"
    elif fault == "crc":
        receipt["manifest"]["crc32c"] = "!!!!!!!!"
    elif fault == "cleanup":
        receipt["authorizesCleanup"] = True
    else:
        receipt["manifest" if fault == "manifest-generation" else "proofObject"]["generation"] = "999"
    raw = pilot.hub._json_bytes(receipt)
    _write_private(path, raw)
    uploads = pilot.client.upload_attempts
    with pytest.raises((ValueError, native.EvidenceStoreError)):
        _verify(pilot, first, receipt=_sha(raw))
    assert pilot.client.upload_attempts == uploads
    assert path.read_bytes() == raw
    _originals_unchanged(pilot)


def test_generation_race_during_fresh_archive_download_cannot_publish_proof(pilot, monkeypatch):
    download = _FakeBlob.download_to_filename

    def race(blob, filename, **kwargs):
        if blob.name.endswith(".tar.zst"):
            blob.client.objects[blob._identity].generation += 1
        return download(blob, filename, **kwargs)

    monkeypatch.setattr(_FakeBlob, "download_to_filename", race)
    with pytest.raises(native.EvidenceStoreError):
        _backup(pilot)
    assert len(pilot.client.objects) == 1
    assert not list((pilot.root / "proofs").iterdir())
    _originals_unchanged(pilot)


def test_generation_race_after_json_download_invalidates_existing_verification(pilot, monkeypatch):
    first = _backup(pilot)
    before = Path(first["localProof"]).read_bytes()
    download = _FakeBlob.download_to_filename

    def race(blob, filename, **kwargs):
        result = download(blob, filename, **kwargs)
        if blob.name.endswith("/proof.json"):
            blob.client.objects[blob._identity].generation += 1
        return result

    monkeypatch.setattr(_FakeBlob, "download_to_filename", race)
    with pytest.raises(ValueError):
        _verify(pilot, first)
    assert Path(first["localProof"]).read_bytes() == before
    _originals_unchanged(pilot)


def test_full_restore_rechecks_every_actual_disk_file_after_native_verification(pilot, monkeypatch):
    extract = native.extract_verified_evidence_archive
    inspected = []

    def damage_last(path, destination, **kwargs):
        result = extract(path, destination, **kwargs)
        # A non-U/p file late in the last rank/time, not a sampled anchor.
        name = f"{pilot.source['casePath']}/processor1/0.25/uniform/functionObjects/functionObjectProperties"
        target = destination / name
        before = target.read_bytes()
        target.write_bytes(before[:-1] + b"X")
        inspected.append(name)
        return result

    monkeypatch.setattr(native, "extract_verified_evidence_archive", damage_last)
    with pytest.raises(ValueError, match="scratch restored bytes"):
        _backup(pilot)
    assert len(inspected) == 1 and len(pilot.client.objects) == 1
    assert not list((pilot.root / "proofs").iterdir())
    _originals_unchanged(pilot)


@pytest.mark.parametrize("fault", ["stage-bytes", "stage-replaced", "scope-replaced", "new-stage-entry"])
def test_staged_changes_during_fresh_verification_prevent_success_proof(pilot, monkeypatch, fault):
    restore = pilot.hub._fresh_restore

    def change(*args, **kwargs):
        restore(*args, **kwargs)
        if fault == "stage-bytes":
            _write_private(pilot.stage / pilot.hub.ARCHIVE, pilot.archive_bytes[:-1] + b"X")
        elif fault in {"stage-replaced", "scope-replaced"}:
            path = pilot.stage if fault == "stage-replaced" else pilot.root / "scopes"
            path.rename(path.with_name(path.name + "-old"))
            path.mkdir(mode=0o700)
        else:
            (pilot.stage / "new").write_bytes(b"not approved")

    monkeypatch.setattr(pilot.hub, "_fresh_restore", change)
    with pytest.raises((ValueError, OSError)):
        _backup(pilot)
    assert len(pilot.client.objects) == 1 and not list((pilot.root / "proofs").iterdir())
    _originals_unchanged(pilot)


def test_interrupted_proof_upload_recovers_only_after_a_new_complete_readback(pilot, monkeypatch):
    put = pilot.hub._put_json

    def interrupt(store, digest, name, raw, work):
        if name == "proof.json":
            raise native.EvidenceUploadError("test-only interruption")
        return put(store, digest, name, raw, work)

    monkeypatch.setattr(pilot.hub, "_put_json", interrupt)
    with pytest.raises(native.EvidenceUploadError):
        _backup(pilot)
    assert len(pilot.client.objects) == 3 and pilot.client.downloads == 3
    assert not list((pilot.root / "proofs").iterdir())
    monkeypatch.setattr(pilot.hub, "_put_json", put)
    result = _backup(pilot)
    assert result["state"] == "verified-processor-copy"
    assert len(pilot.client.objects) == 4 and pilot.client.downloads == 7
    _originals_unchanged(pilot)


def test_existing_local_receipt_is_never_overwritten_and_provider_details_are_hidden(pilot, monkeypatch, capsys):
    receipt = pilot.root / "proofs" / (pilot.digest + ".json")
    _write_private(receipt, b"earlier receipt\n")
    inode = receipt.stat().st_ino
    with pytest.raises(ValueError):
        _backup(pilot)
    assert receipt.read_bytes() == b"earlier receipt\n" and receipt.stat().st_ino == inode

    def fail(work):
        raise RuntimeError("credential payload must not appear in output")

    monkeypatch.setattr(pilot.hub, "_configured_store", fail)
    assert pilot.hub.main([*_argv(pilot), "--backup"]) == 1
    output = capsys.readouterr()
    assert not output.out
    assert "credential payload" not in output.err and "originals remain unchanged" in output.err
    _originals_unchanged(pilot)


@pytest.mark.parametrize("options", [["--receipt-sha256", "0" * 64], ["--generation", "1"],
                                      ["--verify-existing"], ["--verify-existing", "--generation", "1"],
                                      ["--backup", "--receipt-sha256", "0" * 64, "--generation", "1"]])
def test_cli_rejects_partial_or_mixed_readback_pins_before_network(pilot, monkeypatch, capsys, options):
    def forbidden(*args, **kwargs):
        pytest.fail("invalid CLI mode must not initialize storage")

    monkeypatch.setattr(pilot.hub, "_configured_store", forbidden)
    assert pilot.hub.main([*_argv(pilot), *options]) == 1
    assert not capsys.readouterr().out
    assert not pilot.client.objects


def test_verify_existing_cli_uses_only_read_operations(pilot, capsys):
    first = _backup(pilot)
    uploads = pilot.client.upload_attempts
    assert pilot.hub.main([*_argv(pilot), "--verify-existing", "--receipt-sha256", first["receiptSha256"],
                           "--generation", first["generation"]]) == 0
    assert json.loads(capsys.readouterr().out)["state"] == "verified-existing-processor-copy"
    assert pilot.client.upload_attempts == uploads and pilot.client.downloads == 8
    _originals_unchanged(pilot)
