"""Independent hub IO/roundtrip contract; source selection stays in test_retention.

Existing test_evidence_store covers native transport and held-pair copies, but
cannot express this exact MPI manifest, pinned verify-existing mode and full
private scratch restore. Reuse its fake transport and physical-space fixture,
while exercising real native creation, extraction and every member's bytes.
No database, solver fixtures, credentials, live cloud or source cleanup.
"""
from __future__ import annotations

import base64
from copy import deepcopy
import fcntl
import hashlib
import importlib
import importlib.util
import io
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import struct
import sys
import tarfile
from types import SimpleNamespace

import google_crc32c
import pytest
import zstandard

from airfoilfoam import evidence_store as native
from airfoilfoam.processor_file_restore import verified_processor_archive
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


def _processor_pilot(tmp_path, monkeypatch, *, source_overrides=None, ranks=2,
                     times=("0.125", "0.25"), latest="0.5", fields=None):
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
    source.update(source_overrides or {})
    tree = tmp_path / "original"
    members, rows = {}, []
    if fields is None:
        fields = ("rho", "p", "alphat", "omega", "T", "U", "k", "phi", "nut", "uniform/time",
                  "uniform/cumulativeContErr", "uniform/functionObjects/functionObjectProperties")
    for rank in range(ranks):
        for time in times:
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
                "latestTime": latest, "rankCount": ranks, "files": sorted(rows, key=lambda row: row["path"])}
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
                                   "latestTime": latest, "rankCount": ranks})
    _stage(state, manifest_raw, state.archive_bytes, record)
    originals = [*tree.rglob("*"), record.path]
    state.originals = {path: (path.read_bytes(), hub._identity(path.stat())) for path in originals if path.is_file()}
    return state


@pytest.fixture
def pilot(tmp_path, monkeypatch):
    return _processor_pilot(tmp_path, monkeypatch)


def _backup(pilot, backup=True):
    return pilot.hub.backup_processor_times(pilot.digest, pilot.source, backup=backup)


def _verify(pilot, result, **pins):
    return pilot.hub.verify_existing(pilot.digest, pilot.source,
                                     pins.get("receipt", result["receiptSha256"]), pins.get("generation", result["generation"]))


def _supplied_objects(pilot, backup, folder):
    """Supply the exact pinned archive, JSON objects and full local receipt."""
    receipt_raw = Path(backup["localProof"]).read_bytes()
    receipt = json.loads(receipt_raw)

    def read(key):
        ref = receipt[key]
        obj = pilot.client.objects[(ref["bucket"], ref["objectKey"])]
        assert str(obj.generation) == ref["generation"]
        return obj.data

    assert read("proofObject") == pilot.hub._json_bytes({k: v for k, v in receipt.items() if k != "proofObject"})
    archive_path = folder / "download" / pilot.hub.ARCHIVE
    _write_private(archive_path, read("archive"))
    return dict(archive_path=archive_path, manifest_raw=read("manifest"), scope_raw=read("scopeObject"),
                receipt_raw=receipt_raw, source=dict(pilot.source), scope_sha256=pilot.digest,
                receipt_sha256=backup["receiptSha256"], generation=backup["generation"], work=folder / "scratch")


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


@pytest.mark.parametrize("fault", ["duplicate", "extra", "noncanonical", "no-newline", "bom", "utf16", "nan", "scope-size",
                                  "schema-bool", "schema-float", "rank-bool", "rank-float", "tar-bool", "tar-float"])
def test_scope_is_bounded_canonical_and_strict_before_any_cloud_copy(pilot, monkeypatch, fault):
    raw = None
    scope = deepcopy(pilot.scope)
    if fault == "duplicate":
        raw = pilot.scope_raw.replace(b'"schemaVersion":1', b'"schemaVersion":1,"schemaVersion":1')
    elif fault == "extra":
        scope["extra"] = "forbidden"
    elif fault == "noncanonical":
        raw = json.dumps(scope, indent=2).encode() + b"\n"
    elif fault == "no-newline":
        raw = pilot.scope_raw.rstrip(b"\n")
    elif fault == "bom":
        raw = b"\xef\xbb\xbf" + pilot.scope_raw
    elif fault == "utf16":
        raw = pilot.scope_raw.decode().encode("utf-16")
    elif fault == "nan":
        raw = pilot.scope_raw.replace(b'"rankCount":2', b'"rankCount":NaN')
    elif fault == "scope-size":
        raw = b" " * (pilot.hub.MAX_SCOPE_BYTES + 1)
    elif fault in {"schema-bool", "schema-float"}:
        scope["schemaVersion"] = True if fault == "schema-bool" else 1.0
    elif fault in {"rank-bool", "rank-float"}:
        scope["rankCount"] = True if fault == "rank-bool" else float(scope["rankCount"])
    else:
        scope["archive"]["tarByteSize"] = True if fault == "tar-bool" else float(scope["archive"]["tarByteSize"])
    # Let _pin_scope serialize every object mutation: Python equality treats
    # True and 1, and integral floats and integers, as the same value.
    _pin_scope(pilot, scope, raw)

    def forbidden(*args, **kwargs):
        pytest.fail("invalid scope must fail before archive IO or storage initialization")

    monkeypatch.setattr(pilot.hub, "_file_digests", forbidden)
    monkeypatch.setattr(pilot.hub, "_configured_store", forbidden)
    with pytest.raises(pilot.hub.CustodyRefused):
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
    elif fault in {"pax", "oversized-pax"}:
        target.pax_headers["comment"] = "x" * (16_385 if fault == "oversized-pax" else 1)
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


def _closed_source(pilot, tmp_path, monkeypatch):
    """Native-shaped closed files plus real on-disk fields; no shared fixtures."""
    entry = importlib.import_module("hz_processor_stage")
    jobs = tmp_path / "hz-data/jobs"
    root = jobs / pilot.source["engineJobId"]
    root.mkdir(parents=True)
    stage_root = tmp_path / "hz-private-stage"
    stage_root.mkdir(mode=0o700)
    monkeypatch.setattr(entry, "JOBS_ROOT", jobs)
    monkeypatch.setattr(entry, "STAGING_ROOT", stage_root)
    # Share the existing physically checked toy-volume view with native IO;
    # keep the actual reserve, byte caps and write errors intact.
    monkeypatch.setattr(entry.processor, "shutil", native.shutil)
    source = dict(pilot.source)
    case = root / source["casePath"]
    for row in pilot.manifest["files"]:
        path = root / row["path"]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(pilot.members[row["path"]])
        path.chmod(row["mode"])
        os.utime(path, ns=(row["mtimeNs"], row["mtimeNs"]))
    # Completed ordinary removal kept the old reconstructed directories, and
    # excluded processor partitions. The latest restart fields stay live.
    old_times = sorted({Path(row["path"]).relative_to(source["casePath"]).parts[1]
                        for row in pilot.manifest["files"]})
    for time in old_times:
        (case / time).mkdir()
    prefixes = [case, *(case / f"processor{rank}" for rank in range(pilot.manifest["rankCount"]))]
    for prefix in prefixes:
        for time in ("0", pilot.manifest["latestTime"]):
            for field in ("U", "p"):
                path = prefix / time / field
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(f"untouched {prefix.name} {time} {field}\n".encode())
    rows = [[f"{source['casePath']}/{old_times[0]}/U", _sha(b"retired canonical copy\n"), 23]]
    records = {
        entry.INTENT: {"job_id": source["engineJobId"], "plan": source["planSha256"],
                       "files": rows, "allocationBaseline": {}},
        entry.COMPLETE: {"job_id": source["engineJobId"], "plan": source["planSha256"], "files": 1, "bytes": 23},
        "request.json": {"execution_id": source["engineJobId"]},
        "status.json": {"job_id": source["engineJobId"], "state": "cancelled", "phase": "cancelled",
                        "active_pids": [], "cpu_tokens_held": 4},
        "runtime.json": {"job_id": source["engineJobId"], "process_count": 0, "processes": [],
                         "phase": "cancelled", "cpu_tokens_held": 4},
        "result.json": {"job_id": source["engineJobId"], "state": "cancelled", "polars": []},
    }
    for name in (".execute.lock", ".publication.lock", "cancelled"):
        (root / name).write_bytes(b"existing native marker\n")
    for name, value in records.items():
        (root / name).write_bytes(json.dumps(value, indent=2).encode())
    pins = {name: _sha((root / name).read_bytes()) for name in entry.MARKERS}
    return SimpleNamespace(entry=entry, root=root, source=source, records=records, pins=pins,
                           staging=stage_root / ("1" * 32), case=case)


def _source_snapshot(state):
    return {path.relative_to(state.root).as_posix(): (
        state.entry.processor._identity(path.lstat()),
        path.read_bytes() if path.is_file() else os.readlink(path) if path.is_symlink() else None,
    ) for path in [state.root, *sorted(state.root.rglob("*"))]}


def _rewrite_marker(state, name, value, *, repin=False):
    (state.root / name).write_bytes(json.dumps(value, indent=2).encode())
    if repin and name in state.pins:
        state.pins[name] = _sha((state.root / name).read_bytes())


def _stage_argv(state):
    return ["--instance-id", state.source["instanceId"], "--solver-id", state.source["solverId"],
            "--engine-job-id", state.source["engineJobId"], "--plan-sha256", state.source["planSha256"],
            "--readback-sha256", state.source["readbackSha256"],
            "--scientific-sha256", state.source["scientificSha256"], "--case-path", state.source["casePath"],
            "--nonce", state.staging.name, "--intent-sha256", state.pins[state.entry.INTENT],
            "--complete-sha256", state.pins[state.entry.COMPLETE],
            "--status-sha256", state.pins["status.json"], "--request-sha256", state.pins["request.json"]]


def test_hz_stage_real_prepare_to_hub_backup_scratch_and_pinned_verify(pilot, tmp_path, monkeypatch, capsys):
    state = _closed_source(pilot, tmp_path, monkeypatch)
    before = _source_snapshot(state)
    prepare = state.entry.processor.prepare
    held_during_prepare = []

    def checked_prepare(*args):
        for name in (".execute.lock", ".publication.lock"):
            with (state.root / name).open("rb") as check:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(check, fcntl.LOCK_EX | fcntl.LOCK_NB)
                held_during_prepare.append(name)
        return prepare(*args)

    monkeypatch.setattr(state.entry.processor, "prepare", checked_prepare)
    assert state.entry.main(_stage_argv(state)) == 0
    assert held_during_prepare == [".execute.lock", ".publication.lock"]
    for name in held_during_prepare:
        with (state.root / name).open("rb") as check:
            fcntl.flock(check, fcntl.LOCK_EX | fcntl.LOCK_NB)
    output = capsys.readouterr()
    result = json.loads(output.out)
    assert not output.err and output.out.encode() == state.entry.processor._canonical(result)
    scope = result["scope"]
    scope_raw = state.entry.processor._canonical(scope)
    assert result["scopeSha256"] == _sha(scope_raw) and result["scopeByteSize"] == len(scope_raw)
    assert pilot.hub.validate_scope(scope_raw, result["scopeSha256"], state.source) == scope
    assert not result["authorizesCleanup"] and not result["authorizesRegistration"]
    assert set(p.name for p in state.staging.iterdir()) == {"payload", "processor.tar.zst", "evidence_manifest.json"}
    raw = (state.staging / pilot.hub.MANIFEST).read_bytes()
    manifest = state.entry.processor.validate_manifest(raw, state.source)
    assert manifest["files"] == pilot.manifest["files"]
    assert manifest["latestTime"] == "0.5" and manifest["rankCount"] == 2
    for row in manifest["files"]:
        original, mirror = state.root / row["path"], state.staging / "payload" / row["path"]
        assert original.read_bytes() == mirror.read_bytes() == pilot.members[row["path"]]
        info = mirror.stat()
        assert (stat.S_IMODE(info.st_mode), info.st_uid, info.st_gid, info.st_mtime_ns) == (
            row["mode"], row["uid"], row["gid"], row["mtimeNs"])
    # Transport independent immutable copies to the hub. No test fabricates or
    # repacks the HZ archive/manifest or recomputes scope pins from those copies.
    pilot.scope = scope
    record = native.inspect_tar_zst(state.staging / pilot.hub.ARCHIVE, level=10)
    _stage(pilot, raw, record.path.read_bytes(), record)
    assert pilot.scope_raw == scope_raw and pilot.digest == result["scopeSha256"]
    restores = []
    extract = native.extract_verified_evidence_archive

    def checked_extract(path, destination, **kwargs):
        assert destination.resolve().is_relative_to((pilot.root / "work").resolve())
        assert not kwargs.get("include_prefixes")
        count = extract(path, destination, **kwargs)
        actual = {p.relative_to(destination).as_posix(): p for p in destination.rglob("*") if p.is_file()}
        assert set(actual) == set(pilot.members) | {pilot.hub.MANIFEST}
        for name, expected in {**pilot.members, pilot.hub.MANIFEST: raw}.items():
            assert actual[name].read_bytes() == expected
            assert stat.S_IMODE(actual[name].stat().st_mode) == 0o600
        restores.append(kwargs["pointer"].generation)
        return count

    monkeypatch.setattr(native, "extract_verified_evidence_archive", checked_extract)
    local = _backup(pilot, backup=False)
    assert local["state"] == "verified-local-only" and not pilot.client.objects
    first = _backup(pilot)
    uploads = pilot.client.upload_attempts
    verified = _verify(pilot, first)
    assert first["state"] == "verified-processor-copy" and verified["state"] == "verified-existing-processor-copy"
    assert verified["receiptSha256"] == first["receiptSha256"]
    assert pilot.client.upload_attempts == uploads and pilot.client.downloads == 8
    assert restores == [int(first["generation"])] * 2
    receipt = json.loads(Path(first["localProof"]).read_bytes())
    assert receipt["scope"] == scope and receipt["verification"]["fullScratchRestore"]
    assert receipt["verification"]["closedMemberCount"] == len(pilot.members) + 1
    # The runtime consumes only the independently supplied bytes. Keep the
    # actual prepared case, staged pair and receipt available for comparison.
    supplied = _supplied_objects(pilot, first, tmp_path)
    assert supplied["scope_raw"] == scope_raw and supplied["manifest_raw"] == raw
    assert supplied["archive_path"].read_bytes() == record.path.read_bytes()
    retained = [record.path, state.staging / pilot.hub.MANIFEST, Path(first["localProof"]),
                pilot.scope_path, supplied["archive_path"], pilot.stage / pilot.hub.ARCHIVE, pilot.stage / pilot.hub.MANIFEST]
    identities = {path: (path.read_bytes(), pilot.hub._identity(path.stat())) for path in retained}
    destination = supplied["work"] / "restore"

    def offline_extract(path, target, **kwargs):
        assert Path(path).samefile(supplied["archive_path"])
        assert target.resolve() == destination and not target.exists()
        assert kwargs["compression"] == "zstd" and kwargs["expected_manifest"] == raw
        assert not kwargs.get("include_prefixes") and kwargs.get("verify_stored_pointer", True)
        assert kwargs["pointer"].generation == int(first["generation"])
        restores.append(kwargs["pointer"].generation)
        return extract(path, target, **kwargs)

    def forbidden(*args, **kwargs):
        pytest.fail("the runtime must not contact a store or discover cloud configuration")

    monkeypatch.setattr(native, "extract_verified_evidence_archive", offline_extract)
    monkeypatch.setattr(native, "EvidenceObjectStore", forbidden)
    monkeypatch.setattr(pilot.client, "bucket", forbidden)
    monkeypatch.setattr(pilot.hub, "_configured_store", forbidden)
    recovered = verified_processor_archive(**supplied)
    assert recovered == manifest and restores == [int(first["generation"])] * 3
    assert not ({"authorizesCleanup", "authorizesRegistration"} & recovered.keys())
    files = {path.relative_to(destination).as_posix(): path for path in destination.rglob("*") if path.is_file()}
    assert set(files) == set(pilot.members) | {pilot.hub.MANIFEST}
    for name, expected in {**pilot.members, pilot.hub.MANIFEST: raw}.items():
        assert files[name].read_bytes() == expected
        assert stat.S_IMODE(files[name].stat().st_mode) == 0o600
        assert files[name].stat().st_nlink == 1 and not files[name].is_symlink()
    with pytest.raises(ValueError, match="empty"):
        verified_processor_archive(**supplied)
    with pytest.raises(ValueError, match="outside"):
        verified_processor_archive(**{**supplied, "work": state.case / "scratch"})
    assert not (state.case / "scratch").exists()
    assert pilot.client.upload_attempts == uploads and pilot.client.downloads == 8
    for path, identity in identities.items():
        assert (path.read_bytes(), pilot.hub._identity(path.stat())) == identity
    assert _source_snapshot(state) == before
    _originals_unchanged(pilot)


@pytest.mark.parametrize("fault", ["scope-digest", "receipt-digest", "source", "generation", "manifest",
                                   "archive", "archive-link", "scratch-link", "receipt-size", "duplicate-key",
                                   "proof-only", "proof-crc"])
def test_processor_restore_refuses_untrusted_inputs_without_touching_originals(pilot, tmp_path, fault):
    supplied = _supplied_objects(pilot, _backup(pilot), tmp_path)
    if fault == "source":
        supplied["source"]["casePath"] = "cases/c23_u17/transient_a1"
    elif fault == "generation":
        supplied["generation"] = str(int(supplied["generation"]) + 1)
    elif fault in {"scope-digest", "receipt-digest"}:
        supplied[fault.split("-")[0] + "_sha256"] = "0" * 64
    elif fault == "manifest":
        supplied["manifest_raw"] = supplied["manifest_raw"][:-1] + b" "
    elif fault == "archive":
        supplied["archive_path"] = tmp_path / "corrupt.tar.zst"
        _write_private(supplied["archive_path"], bytes([pilot.archive_bytes[0] ^ 1]) + pilot.archive_bytes[1:])
    elif fault == "archive-link":
        link = tmp_path / "linked.tar.zst"
        link.symlink_to(supplied["archive_path"])
        supplied["archive_path"] = link
    elif fault == "scratch-link":
        supplied["work"].symlink_to(pilot.tree, target_is_directory=True)
    elif fault in {"proof-only", "proof-crc"}:
        receipt = json.loads(supplied["receipt_raw"])
        if fault == "proof-only":
            ref = receipt["proofObject"]
            raw = pilot.client.objects[(ref["bucket"], ref["objectKey"])].data
        else:
            ref = receipt["proofObject"]
            ref["crc32c"] = "AAAAAA==" if ref["crc32c"] != "AAAAAA==" else "AQAAAA=="
            raw = pilot.hub._json_bytes(receipt)
        supplied.update(receipt_raw=raw, receipt_sha256=_sha(raw))
    else:
        raw = (b" " * (pilot.hub.MAX_RECEIPT_BYTES + 1) if fault == "receipt-size" else
               supplied["receipt_raw"].replace(b'"schemaVersion":1', b'"schemaVersion":1,"schemaVersion":1', 1))
        supplied.update(receipt_raw=raw, receipt_sha256=_sha(raw))
    with pytest.raises((ValueError, OSError)):
        verified_processor_archive(**supplied)
    assert not (supplied["work"] / "restore").exists()
    _originals_unchanged(pilot)


def _crc32c(raw):
    return base64.b64encode(google_crc32c.Checksum(raw).digest()).decode("ascii")


def _repin_receipt(pilot, supplied, receipt):
    # Recompute the test proof over the modified body, so rejection cannot
    # come merely from a stale outer checksum. Never change the stored objects.
    body = pilot.hub._json_bytes({k: v for k, v in receipt.items() if k != "proofObject"})
    receipt["proofObject"].update(byteSize=len(body), sha256=_sha(body), crc32c=_crc32c(body))
    raw = pilot.hub._json_bytes(receipt)
    supplied.update(receipt_raw=raw, receipt_sha256=_sha(raw))


@pytest.mark.parametrize("part,field,value,reason", [
    ("archive", "crc32c", "AAAAAA==", "archive identity or CRC32C"),
    ("archive", "schemaVersion", True, "integer"),
    ("archive", "objectKey", "solver-evidence/v1/foreign.tar.zst", "namespace"),
    ("manifest", "crc32c", "AAAAAA==", "JSON bytes"),
    ("manifest", "generation", "01", "generation"),
    ("scopeObject", "sha256", "0" * 64, "JSON bytes"),
    ("scopeObject", "bucket", "foreign-bucket", "foreign JSON"),
    ("proofObject", "unexpected", True, "fields differ"),
    ("proofObject", "generation", "1" * 41, "generation"),
    ("verification", "fullScratchRestore", 1, "receipt binding"),
    ("verification", "closedMemberCount", 5, "receipt binding"),
    (None, "authorizesRegistration", True, "receipt binding"),
    (None, "authorizesCleanup", True, "receipt binding"),
])
def test_processor_restore_rejects_rehashed_receipt_and_pointer_changes(pilot, tmp_path, part, field, value, reason):
    supplied = _supplied_objects(pilot, _backup(pilot), tmp_path)
    receipt = json.loads(supplied["receipt_raw"])
    target = receipt[part] if part else receipt
    assert target.get(field) != value or type(target.get(field)) is not type(value)
    target[field] = value
    _repin_receipt(pilot, supplied, receipt)
    with pytest.raises(ValueError, match=reason):
        verified_processor_archive(**supplied)
    assert not (supplied["work"] / "restore").exists()
    _originals_unchanged(pilot)


def _repin_scope(pilot, supplied, scope, receipt):
    raw = pilot.hub._json_bytes(scope)
    digest = _sha(raw)
    supplied.update(scope_raw=raw, scope_sha256=digest)
    receipt.update(scope=scope, scopeSha256=digest)
    receipt["scopeObject"].update(byteSize=len(raw), sha256=digest, crc32c=_crc32c(raw))
    for key in ("scopeObject", "manifest", "proofObject"):
        ref = receipt[key]
        ref["objectKey"] = ref["objectKey"].replace(pilot.digest, digest)
    receipt["verification"].update({key: scope["manifest"][key]
                                    for key in ("closedMemberCount", "closedMemberSetSha256")})
    _repin_receipt(pilot, supplied, receipt)


@pytest.mark.parametrize("fault,reason", [
    ("closedMemberCount", "closed membership"), ("closedMemberSetSha256", "closed membership"),
    ("rankCount", "time/rank pins"), ("latestTime", "time/rank pins"),
    ("missing", "tar members missing"), ("duplicate", "duplicate tar name"),
    ("alias", "aliased"), ("foreign-directory", "tar directory"), ("symlink", "tar"),
    ("mode", "metadata"), ("mtime", "metadata"), ("wrong-data", "failed manifest verification"),
    ("sidecar", "manifest does not match"), ("after-end", "after tar terminator"),
    ("pax", "unsupported native tar metadata"), ("oversized-pax", "invalid native tar extension"),
])
def test_processor_restore_checks_members_and_headers_even_with_matching_outer_pins(pilot, tmp_path, fault, reason):
    supplied = _supplied_objects(pilot, _backup(pilot), tmp_path)
    scope, receipt = json.loads(supplied["scope_raw"]), json.loads(supplied["receipt_raw"])
    if fault == "closedMemberCount":
        scope["manifest"][fault] += 1
    elif fault == "closedMemberSetSha256":
        scope["manifest"][fault] = "0" * 64
    elif fault in {"rankCount", "latestTime"}:
        scope[fault] = 3 if fault == "rankCount" else "0.75"
    else:
        if fault == "after-end":
            with zstandard.ZstdDecompressor().stream_reader(io.BytesIO(pilot.archive_bytes)) as reader:
                archive = zstandard.ZstdCompressor(level=10).compress(reader.read() + tarfile.TarInfo("hidden").tobuf())
        else:
            archive = _rewrite_archive(pilot, fault)
        path = tmp_path / "rebound.tar.zst"
        _write_private(path, archive)
        supplied["archive_path"] = path
        record = native.inspect_tar_zst(path, level=10)
        digest = record.stored_sha256
        scope["archive"].update(sha256=digest, byteSize=record.stored_size,
                                tarSha256=record.tar_sha256, tarByteSize=record.tar_size)
        receipt["archive"].update(storedSha256=digest, storedSize=record.stored_size, crc32c=_crc32c(archive),
                                  tarSha256=record.tar_sha256, tarSize=record.tar_size,
                                  objectKey=f"{pilot.hub.PREFIX}/sha256/{digest[:2]}/{digest}.tar.zst")
    _repin_scope(pilot, supplied, scope, receipt)
    with pytest.raises((ValueError, native.EvidenceIntegrityError), match=reason):
        verified_processor_archive(**supplied)
    _originals_unchanged(pilot)


def test_processor_restore_checks_late_disk_damage_after_native_extraction(pilot, tmp_path, monkeypatch):
    supplied = _supplied_objects(pilot, _backup(pilot), tmp_path)
    supplied["work"].mkdir(mode=0o700)
    extract = native.extract_verified_evidence_archive
    name = f"{pilot.source['casePath']}/processor1/0.25/uniform/functionObjects/functionObjectProperties"

    def damage(path, destination, **kwargs):
        count = extract(path, destination, **kwargs)
        recovered = destination / name
        assert recovered.read_bytes() == pilot.members[name]
        recovered.write_bytes(pilot.members[name][:-1] + b"X")
        return count

    monkeypatch.setattr(native, "extract_verified_evidence_archive", damage)
    with pytest.raises(ValueError, match="scratch restored bytes"):
        verified_processor_archive(**supplied)
    assert supplied["archive_path"].read_bytes() == pilot.archive_bytes
    _originals_unchanged(pilot)


def test_native_standalone_scripts_use_the_supplied_sibling_contract(pilot, tmp_path, monkeypatch):
    # A native operator stage can have the evidence store installed without
    # the new runtime module. Exercise exactly the reviewed flat source inputs.
    root = Path(__file__).resolve().parents[1]
    stage = tmp_path / "standalone"
    stage.mkdir(mode=0o700)
    for name in ("hz_processor_times", "hz_processor_stage", "hz_processor_custody", "processor_file_restore"):
        parent = root / ("src/airfoilfoam" if name == "processor_file_restore" else "scripts/deploy")
        shutil.copyfile(parent / f"{name}.py", stage / f"{name}.py")
    monkeypatch.syspath_prepend(str(stage))
    monkeypatch.setattr(sys, "dont_write_bytecode", True)

    def load(name):
        spec = importlib.util.spec_from_file_location(name, stage / f"{name}.py")
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, module)
        spec.loader.exec_module(module)
        return module

    shared = load("processor_file_restore")
    companion = load("hz_processor_times")
    entry = load("hz_processor_stage")
    hub = load("hz_processor_custody")
    assert entry.processor is hub.hz_processor_times is companion
    assert companion.validate_manifest is shared.validate_manifest
    assert hub.validate_scope is shared.validate_scope
    assert hub.validate_scope(pilot.scope_raw, pilot.digest, pilot.source) == pilot.scope
    assert hub._manifest(pilot.manifest_raw, pilot.scope) == pilot.manifest
    _originals_unchanged(pilot)


@pytest.mark.parametrize("name", ["closed_progressive_duplicate_files.intent.json",
                                 "closed_progressive_duplicate_files.complete.json", "status.json", "request.json"])
def test_hz_stage_rejects_each_changed_operator_marker(pilot, tmp_path, monkeypatch, name):
    state = _closed_source(pilot, tmp_path, monkeypatch)
    (state.root / name).write_bytes((state.root / name).read_bytes() + b"\n")
    before = _source_snapshot(state)
    with pytest.raises(state.entry.StageRefused, match="\\[markers\\]"):
        state.entry.stage(state.source, state.staging, state.pins)
    assert not state.staging.exists() and not pilot.client.objects
    assert _source_snapshot(state) == before


def test_hz_stage_does_not_interpret_an_opaque_case_slug_as_a_writer_marker(pilot, tmp_path, monkeypatch):
    state = _closed_source(pilot, tmp_path, monkeypatch)
    old_case = state.source["casePath"]
    target = state.case.parent.with_name("archive-partial-stale")
    state.case.parent.rename(target)
    state.case = target / state.case.name
    state.source["casePath"] = "cases/" + target.name + "/" + state.case.name
    intent = deepcopy(state.records[state.entry.INTENT])
    intent["files"][0][0] = intent["files"][0][0].replace(old_case + "/", state.source["casePath"] + "/", 1)
    _rewrite_marker(state, state.entry.INTENT, intent, repin=True)
    before = _source_snapshot(state)
    result = state.entry.stage(state.source, state.staging, state.pins)
    assert result["scope"]["source"]["casePath"] == state.source["casePath"]
    assert _source_snapshot(state) == before and not pilot.client.objects


@pytest.mark.parametrize("fault", ["wrong-plan", "wrong-request", "wrong-status", "wrong-runtime", "wrong-result",
                                  "running", "wrong-phase", "runtime-phase", "process", "boolean-process", "partial",
                                  "wrong-count", "wrong-bytes", "foreign-case", "processor-plan", "duplicate-row"])
def test_hz_stage_rejects_ineligible_source_even_with_matching_byte_pins(pilot, tmp_path, monkeypatch, fault):
    state = _closed_source(pilot, tmp_path, monkeypatch)
    records = deepcopy(state.records)
    if fault == "wrong-plan":
        state.source["planSha256"] = "d" * 64
    elif fault == "wrong-request":
        records["request.json"]["execution_id"] = pilot.source["solverId"]
    elif fault.startswith("wrong-") and fault[6:] in {"status", "runtime", "result"}:
        records[fault[6:] + ".json"]["job_id"] = pilot.source["solverId"]
    elif fault == "running":
        records["status.json"]["state"] = "running"
    elif fault == "wrong-phase":
        records["status.json"]["phase"] = "running"
    elif fault == "runtime-phase":
        records["runtime.json"]["phase"] = "running"
    elif fault in {"process", "boolean-process"}:
        records["runtime.json"]["process_count"] = 1 if fault == "process" else False
    elif fault == "partial":
        records["result.json"]["partial"] = True
    elif fault == "wrong-count":
        records[state.entry.COMPLETE]["files"] = 2
    elif fault == "wrong-bytes":
        records[state.entry.COMPLETE]["bytes"] = 24
    elif fault in {"foreign-case", "processor-plan"}:
        records[state.entry.INTENT]["files"][0][0] = (
            "cases/another/transient_a0/0.125/U" if fault == "foreign-case"
            else state.source["casePath"] + "/processor0/0.125/U")
    elif fault == "duplicate-row":
        records[state.entry.INTENT]["files"] *= 2
        records[state.entry.COMPLETE].update(files=2, bytes=46)
    for name, record in records.items():
        _rewrite_marker(state, name, record, repin=True)
    before = _source_snapshot(state)
    with pytest.raises(state.entry.StageRefused):
        state.entry.stage(state.source, state.staging, state.pins)
    assert not state.staging.exists() and _source_snapshot(state) == before
    assert not pilot.client.objects


@pytest.mark.parametrize("name", [".execute.lock", ".publication.lock"])
@pytest.mark.parametrize("fault", ["held", "missing", "symlink"])
def test_hz_stage_requires_both_original_exclusive_nonblocking_locks(pilot, tmp_path, monkeypatch, name, fault):
    state = _closed_source(pilot, tmp_path, monkeypatch)
    lock = state.root / name
    held = None
    if fault == "held":
        held = lock.open("rb")
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
    else:
        lock.rename(tmp_path / "displaced-lock")
        if fault == "symlink":
            lock.symlink_to(tmp_path / "displaced-lock")
    before = _source_snapshot(state)
    try:
        with pytest.raises(state.entry.StageRefused, match="\\[locks\\]"):
            state.entry.stage(state.source, state.staging, state.pins)
        assert not state.staging.exists() and _source_snapshot(state) == before
        # Refusal while acquiring publication must release execution too.
        if name != ".execute.lock":
            with (state.root / ".execute.lock").open("rb") as check:
                fcntl.flock(check, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        if held is not None:
            held.close()


@pytest.mark.parametrize("fault", ["latest-alias", "latest-missing", "old-missing-p", "partial-marker", "stale-marker",
                                  "reused-nonce", "outside-root", "linked-case", "linked-stage-root"])
def test_hz_stage_preserves_originals_on_partition_and_staging_refusal(pilot, tmp_path, monkeypatch, fault):
    state = _closed_source(pilot, tmp_path, monkeypatch)
    if fault == "latest-alias":
        (state.case / "0.50").mkdir()
    elif fault in {"latest-missing", "old-missing-p"}:
        field = state.case / ("processor0/0.5/U" if fault == "latest-missing" else "processor0/0.125/p")
        field.rename(tmp_path / "displaced-field")
    elif fault in {"partial-marker", "stale-marker"}:
        (state.case / ("result.partial.json" if fault == "partial-marker" else ".stale")).write_bytes(b"hold\n")
    elif fault == "reused-nonce":
        state.staging.mkdir(mode=0o700)
    elif fault == "outside-root":
        state.staging = tmp_path / ("2" * 32)
    elif fault == "linked-case":
        state.case.rename(tmp_path / "displaced-case")
        state.case.symlink_to(tmp_path / "displaced-case", target_is_directory=True)
    elif fault == "linked-stage-root":
        parent = state.staging.parent
        parent.rename(tmp_path / "displaced-stage")
        parent.symlink_to(tmp_path / "displaced-stage", target_is_directory=True)
    before = _source_snapshot(state)
    with pytest.raises(state.entry.StageRefused):
        state.entry.stage(state.source, state.staging, state.pins)
    assert _source_snapshot(state) == before and not pilot.client.objects
    if state.staging.exists():
        assert not list(state.staging.iterdir())


def test_hz_stage_rechecks_markers_after_genuine_prepare_and_retains_partial_stage(pilot, tmp_path, monkeypatch):
    state = _closed_source(pilot, tmp_path, monkeypatch)
    before = _source_snapshot(state)
    prepare = state.entry.processor.prepare
    changed = {}

    def drift(*args):
        result = prepare(*args)
        _rewrite_marker(state, "status.json", {**state.records["status.json"], "message": "changed"})
        changed.update(_source_snapshot(state))
        return result

    monkeypatch.setattr(state.entry.processor, "prepare", drift)
    with pytest.raises(state.entry.StageRefused, match="\\[markers\\]"):
        state.entry.stage(state.source, state.staging, state.pins)
    assert changed and _source_snapshot(state) == changed
    assert {name: value for name, value in changed.items() if name != "status.json"} == {
        name: value for name, value in before.items() if name != "status.json"}
    assert (state.staging / "processor.tar.zst").is_file()
    assert not pilot.client.objects


@pytest.mark.parametrize("fault", ["source", "unknown-argument", "native-error"])
def test_hz_stage_cli_refusals_never_echo_untrusted_contents(pilot, tmp_path, monkeypatch, capsys, fault):
    state = _closed_source(pilot, tmp_path, monkeypatch)
    secret = "untrusted-private-value\nINJECTED"
    argv = _stage_argv(state)
    if fault == "source":
        argv[1] = secret
    elif fault == "unknown-argument":
        argv += ["--unknown", secret]
    else:
        def fail(*args):
            raise RuntimeError(secret)
        monkeypatch.setattr(state.entry.processor, "prepare", fail)
    before = _source_snapshot(state)
    assert state.entry.main(argv) == 1
    output = capsys.readouterr()
    assert not output.out and secret not in output.err and "INJECTED" not in output.err
    assert output.err.startswith("Processor staging refused [") and len(output.err) < 256
    assert _source_snapshot(state) == before and not pilot.client.objects


@pytest.fixture
def processor_source_pilot(pilot, tmp_path, monkeypatch):
    """Use the genuine pilot upload, with UUID source identity and large pins.

    This is a new copy of the test-owned tree; neither the original pilot nor
    its fixture files are changed. Only the provider transport is substituted.
    Native packing, custody, extraction, filesystem IO and FastAPI stay real.
    """
    from fastapi.testclient import TestClient
    from airfoilfoam import processor_file_source as source
    from airfoilfoam.api import main as api
    from airfoilfoam.config import Settings

    state = SimpleNamespace(**vars(pilot))
    state.source = {**pilot.source, "instanceId": "00000001-1111-4111-8111-111111111111"}
    state.scope = {**deepcopy(pilot.scope), "source": state.source}
    state.manifest = {**deepcopy(pilot.manifest), "source": state.source}
    tree = tmp_path / "processor-source-copy"
    shutil.copytree(pilot.tree, tree)
    manifest_raw = pilot.hub._json_bytes(state.manifest)
    (tree / pilot.hub.MANIFEST).write_bytes(manifest_raw)
    record = native.create_tar_zst(tree, tmp_path / "source-copy.tar.zst", level=10)
    _stage(state, manifest_raw, record.path.read_bytes(), record)
    # Native JSON must preserve these strings and nanoseconds above JS's safe
    # integer range through the opaque TypeScript gateways.
    state.client.next_generation = 2**53 + 101
    backup = _backup(state)
    state.receipt_raw = Path(backup["localProof"]).read_bytes()
    state.receipt = json.loads(state.receipt_raw)
    state.request = {"source": state.source, "scopeSha256": state.digest,
                     "receiptSha256": backup["receiptSha256"], "generation": backup["generation"],
                     "proofGeneration": state.receipt["proofObject"]["generation"]}
    state.settings = Settings(_env_file=None, data_dir=tmp_path / "api-data", evidence_bucket="test-bucket",
                              control_plane_token="processor-source-test-control-token-00000000")
    state.auth = {"authorization": "Bearer " + state.settings.control_plane_token}
    state.route = "/internal/processor-working-files/source"
    state.source_module = source
    state.workspace = tmp_path / "native-source-scratch"
    state.workspace.mkdir(mode=0o700)
    state.reads = []
    state.upload_attempts = state.client.upload_attempts
    real_temporary = source.TemporaryDirectory
    monkeypatch.setattr(source, "TemporaryDirectory", lambda **kw: real_temporary(dir=state.workspace, **kw))

    def configured(settings, work, guard):
        assert settings is state.settings and work.parent == state.workspace
        assert stat.S_IMODE(work.stat().st_mode) == 0o700
        return native.EvidenceObjectStore("test-bucket", work / "store", client=state.client,
                                         object_prefix=source.contract.PREFIX, timeout_seconds=guard.timeout())

    monkeypatch.setattr(source, "_configured_store", configured)
    reload_blob = _FakeBlob.reload

    def reload_with_no_retry(blob, *, timeout, retry=None):
        assert retry is None and 0 < timeout <= source.PROVIDER_TIMEOUT_SECONDS
        reload_blob(blob, timeout=timeout)

    def download_to_file(blob, file_obj, *, if_generation_match, checksum, timeout, raw_download, retry):
        assert checksum == "crc32c" and raw_download is True and retry is None
        assert 0 < timeout <= source.PROVIDER_TIMEOUT_SECONDS
        obj = blob.client.objects[blob._identity]
        if obj.generation != if_generation_match:
            raise RuntimeError("provider generation precondition failed")
        state.reads.append((blob.name, str(if_generation_match)))
        blob.client.downloads += 1
        for offset in range(0, len(obj.data), 31):
            file_obj.write(obj.data[offset:offset + 31])

    monkeypatch.setattr(_FakeBlob, "reload", reload_with_no_retry)
    monkeypatch.setattr(_FakeBlob, "download_to_file", download_to_file, raising=False)
    monkeypatch.setattr(api, "get_settings", lambda: state.settings)
    state.app = api.create_app()
    state.client_http = TestClient(state.app)
    yield state
    state.client_http.close()
    assert state.client.upload_attempts == state.upload_attempts
    assert not list(state.workspace.iterdir())
    _originals_unchanged(pilot)


def _source_post(state, payload=None, **kwargs):
    return state.client_http.post(state.route, json=state.request if payload is None else payload,
                                  headers=state.auth, **kwargs)


def test_processor_source_cold_fastapi_read_reconstructs_exact_receipt_and_frame(processor_source_pilot, tmp_path, monkeypatch):
    import struct
    state = processor_source_pilot
    # No receipt, staged scope or staged archive is available at its old path.
    for name in ("proofs", "scopes", "staging"):
        (state.root / name).rename(state.root / (name + ".unavailable"))
    extracted = []
    extract = native.extract_verified_evidence_archive

    def real_restore(path, destination, **kwargs):
        assert Path(path).read_bytes() == state.archive_bytes
        assert destination.resolve().is_relative_to(state.workspace)
        assert not kwargs.get("include_prefixes")
        count = extract(path, destination, **kwargs)
        assert count == len(state.members)
        assert {p.relative_to(destination).as_posix() for p in destination.rglob("*") if p.is_file()} == set(state.members) | {state.hub.MANIFEST}
        for name, raw in state.members.items():
            assert (destination / name).read_bytes() == raw
        extracted.append(count)
        return count

    monkeypatch.setattr(native, "extract_verified_evidence_archive", real_restore)
    response = _source_post(state)
    assert response.status_code == 200 and extracted == [len(state.members)]
    assert response.headers["content-type"] == "application/octet-stream"
    assert response.headers["cache-control"].replace(" ", "") == "private,no-store"
    assert "content-encoding" not in response.headers
    assert response.headers["content-length"] == str(len(response.content))
    prefix = struct.unpack(">4sIIIQ", response.content[:24])
    assert prefix == (b"XFP1", len(state.scope_raw), len(state.receipt_raw), len(state.manifest_raw), len(state.archive_bytes))
    position, components = 24, []
    for size in prefix[1:]:
        components.append(response.content[position:position + size])
        position += size
    assert position == len(response.content)
    assert components == [state.scope_raw, state.receipt_raw, state.manifest_raw, state.archive_bytes]
    assert json.loads(components[1])["proofObject"]["generation"] == state.request["proofGeneration"]
    assert int(state.request["generation"]) > 2**53
    assert json.loads(components[2])["files"][0]["mtimeNs"] == state.manifest["files"][0]["mtimeNs"]
    assert len(state.reads) == 4 and len(state.client.objects) == 4
    assert not list(state.workspace.iterdir())


@pytest.mark.parametrize("authorization", [None, "Bearer invalid", "Basic invalid"])
def test_processor_source_uses_existing_fastapi_auth_before_storage(processor_source_pilot, monkeypatch, authorization):
    state = processor_source_pilot

    def forbidden(*args):
        pytest.fail("unauthenticated source request reached storage")

    monkeypatch.setattr(state.source_module, "_configured_store", forbidden)
    headers = {} if authorization is None else {"authorization": authorization}
    response = state.client_http.post(state.route, json=state.request, headers=headers)
    assert response.status_code == 401 and response.headers["www-authenticate"] == "Bearer"
    assert not state.reads
    state.settings.control_plane_token = None
    response = state.client_http.post(state.route, json=state.request, headers=state.auth)
    assert response.status_code == 401 and not state.reads


@pytest.mark.parametrize("fault", ["missing", "extra", "source-extra", "source-type", "instance", "uppercase",
    "hash", "integer", "boolean", "zero", "leading-zero", "uint64-overflow", "proof-uint64-overflow", "negative",
    "case-traversal", "duplicate", "encoding", "content-type", "oversized"])
def test_processor_source_strict_request_refuses_before_storage(processor_source_pilot, monkeypatch, fault):
    state = processor_source_pilot
    value = deepcopy(state.request)
    if fault == "missing":
        value.pop("proofGeneration")
    elif fault == "extra":
        value["providerUrl"] = "https://untrusted.invalid/private-value"
    elif fault == "source-extra":
        value["source"]["bucket"] = "untrusted-private-bucket"
    elif fault == "source-type":
        value["source"] = []
    elif fault == "instance":
        value["source"]["instanceId"] = "hz-solver2"
    elif fault == "uppercase":
        value["source"]["instanceId"] = "AAAAAAAA-1111-4111-8111-111111111111"
    elif fault == "hash":
        value["source"]["readbackSha256"] = "B" * 64
    elif fault == "integer":
        value["generation"] = 1
    elif fault == "boolean":
        value["proofGeneration"] = True
    elif fault in {"zero", "leading-zero", "uint64-overflow", "negative"}:
        value["generation"] = {"zero": "0", "leading-zero": "01", "uint64-overflow": str(2**64), "negative": "-1"}[fault]
    elif fault == "proof-uint64-overflow":
        value["proofGeneration"] = str(2**64)
    elif fault == "case-traversal":
        value["source"]["casePath"] = "cases/../transient_a0"
    raw = json.dumps(value).encode()
    if fault == "duplicate":
        raw = raw[:-1] + b',"generation":"1"}'
    if fault == "oversized":
        raw += b" " * state.source_module.MAX_REQUEST_BYTES
    headers = {**state.auth, "content-type": "text/plain" if fault == "content-type" else "application/json"}
    if fault == "encoding":
        headers["content-encoding"] = "gzip"

    def forbidden(*args):
        pytest.fail("invalid request reached native storage")

    monkeypatch.setattr(state.source_module, "_configured_store", forbidden)
    response = state.client_http.post(state.route, content=raw, headers=headers)
    assert response.status_code == 400 and response.json() == {"detail": "Invalid processor source request"}
    assert not state.reads


@pytest.mark.parametrize("field", ["planSha256", "readbackSha256", "scientificSha256", "instanceId", "solverId", "engineJobId", "casePath",
                                   "scopeSha256", "receiptSha256", "generation", "proofGeneration"])
def test_processor_source_independent_pins_cannot_be_substituted(processor_source_pilot, field):
    state = processor_source_pilot
    value = deepcopy(state.request)
    if field in {"generation", "proofGeneration"}:
        value[field] = str(int(value[field]) + 1)
    elif field in {"scopeSha256", "receiptSha256"}:
        value[field] = "0" * 64
    elif field == "casePath":
        value["source"][field] = "cases/foreign/transient_a0"
    elif field.endswith("Id"):
        value["source"][field] = "99999999-1111-4111-8111-111111111111"
    else:
        value["source"][field] = "0" * 64
    response = _source_post(state, value)
    assert response.status_code == 409
    assert response.json() == {"detail": "Processor source immutable proof differs"}
    assert not any(name.endswith(".tar.zst") for name, _ in state.reads)


def _replace_source_proof(state, proof):
    """Re-sign test-owned outer pins so tests reach the inner contract checks."""
    ref = deepcopy(state.receipt["proofObject"])
    obj = state.client.objects[(ref["bucket"], ref["objectKey"])]
    raw = state.hub._json_bytes(proof)
    obj.data, obj.crc32c = raw, _crc32c(raw)
    obj.metadata = {"purpose": state.hub.PURPOSE, "scope-sha256": state.digest,
                    "sha256": _sha(raw), "byte-size": str(len(raw))}
    ref.update(sha256=_sha(raw), byteSize=len(raw), crc32c=obj.crc32c)
    state.request["receiptSha256"] = _sha(state.hub._json_bytes({**proof, "proofObject": ref}))


@pytest.mark.parametrize("part,field,value", [
    (None, "authorizesRegistration", True), (None, "authorizesCleanup", True),
    (None, "proofObject", {}), ("verification", "fullScratchRestore", 1),
    ("archive", "objectKey", "solver-evidence/v1/sha256/foreign.tar.zst"),
    ("archive", "bucket", "foreign-bucket"), ("archive", "generation", "01"),
    ("manifest", "bucket", "foreign-bucket"), ("manifest", "generation", str(2**64)),
    ("scopeObject", "objectKey", "private/foreign.json"), ("scopeObject", "sha256", "0" * 64),
])
def test_processor_source_rehashed_proof_cannot_redirect_reads_or_grant_authority(processor_source_pilot, part, field, value):
    state = processor_source_pilot
    proof = {k: deepcopy(v) for k, v in state.receipt.items() if k != "proofObject"}
    (proof[part] if part else proof)[field] = value
    _replace_source_proof(state, proof)
    response = _source_post(state)
    assert response.status_code == 409
    assert state.reads == [(state.receipt["proofObject"]["objectKey"], state.request["proofGeneration"])]
    assert "foreign" not in response.text


@pytest.mark.parametrize("object_name", ["proofObject", "scopeObject", "manifest", "archive"])
@pytest.mark.parametrize("fault", ["bytes", "crc", "metadata", "content-type", "encoding", "generation"])
def test_processor_source_authenticates_all_remote_objects_before_sharing(processor_source_pilot, monkeypatch, object_name, fault):
    state = processor_source_pilot
    ref = state.receipt[object_name]
    obj = state.client.objects[(ref["bucket"], ref["objectKey"])]
    if fault == "bytes":
        obj.data = obj.data[:-1] + (b"X" if obj.data[-1:] != b"X" else b"Y")
    elif fault == "crc":
        obj.crc32c = "AQAAAA==" if obj.crc32c != "AQAAAA==" else "AAAAAA=="
    elif fault == "metadata":
        obj.metadata["purpose" if object_name != "archive" else "tar-sha256"] = "private-provider-diagnostic"
    elif fault == "content-type":
        obj.content_type = "application/json" if object_name == "archive" else "application/octet-stream"
    elif fault == "encoding":
        # The fake's persisted model lacks content_encoding; reflect it on each
        # metadata read, as the real provider does.
        pass
    else:
        obj.generation += 1
    if fault == "encoding":
        original = _FakeBlob.reload

        def encoded(blob, **kwargs):
            original(blob, **kwargs)
            if blob.name == ref["objectKey"]:
                blob.content_encoding = "gzip"

        monkeypatch.setattr(_FakeBlob, "reload", encoded)
    response = _source_post(state)
    assert response.status_code == 409
    assert response.json() == {"detail": "Processor source immutable proof differs"}
    assert "private-provider" not in response.text and "test-bucket" not in response.text
    assert response.headers["content-type"] == "application/json"


@pytest.mark.parametrize("object_name", ["proofObject", "scopeObject", "manifest", "archive"])
@pytest.mark.parametrize("fault", ["truncated", "extra-byte"])
def test_processor_source_caps_actual_provider_bytes_not_only_metadata(processor_source_pilot, monkeypatch, object_name, fault):
    state = processor_source_pilot
    name = state.receipt[object_name]["objectKey"]
    download = _FakeBlob.download_to_file

    def corrupt_wire(blob, sink, **kwargs):
        if blob.name != name:
            return download(blob, sink, **kwargs)
        obj = blob.client.objects[blob._identity]
        assert kwargs["if_generation_match"] == obj.generation
        if fault == "truncated":
            sink.write(obj.data[:-1])
        else:
            download(blob, sink, **kwargs)
            sink.write(b"X")

    monkeypatch.setattr(_FakeBlob, "download_to_file", corrupt_wire)
    response = _source_post(state)
    assert response.status_code == 409
    assert response.json() == {"detail": "Processor source immutable proof differs"}
    assert not response.content.startswith(b"XFP1")


@pytest.mark.parametrize("object_name", ["proofObject", "scopeObject", "manifest", "archive"])
@pytest.mark.parametrize("when", ["before-download", "after-download", "during-restore"])
def test_processor_source_generation_races_never_share_a_frame(processor_source_pilot, monkeypatch, object_name, when):
    state = processor_source_pilot
    ref = state.receipt[object_name]
    obj = state.client.objects[(ref["bucket"], ref["objectKey"])]
    if when == "during-restore":
        extract = native.extract_verified_evidence_archive

        def race(*args, **kwargs):
            count = extract(*args, **kwargs)
            obj.generation += 1
            return count

        monkeypatch.setattr(native, "extract_verified_evidence_archive", race)
    else:
        download = _FakeBlob.download_to_file

        def race(blob, *args, **kwargs):
            selected = blob.name == ref["objectKey"]
            if selected and when == "before-download":
                obj.generation += 1
            result = download(blob, *args, **kwargs)
            if selected and when == "after-download":
                obj.generation += 1
            return result

        monkeypatch.setattr(_FakeBlob, "download_to_file", race)
    response = _source_post(state)
    assert response.status_code == (503 if when == "before-download" else 409)
    assert not response.content.startswith(b"XFP1")
    assert "provider" not in response.text and "test-bucket" not in response.text


def test_processor_source_checks_full_restored_disk_bytes_before_response(processor_source_pilot, monkeypatch):
    state = processor_source_pilot
    extract = native.extract_verified_evidence_archive

    def damage(path, destination, **kwargs):
        count = extract(path, destination, **kwargs)
        name = next(iter(state.members))
        file = destination / name
        file.write_bytes(b"X" + file.read_bytes()[1:])
        return count

    monkeypatch.setattr(native, "extract_verified_evidence_archive", damage)
    response = _source_post(state)
    assert response.status_code == 409 and not response.content.startswith(b"XFP1")


def test_processor_source_reserves_peak_restore_space_before_archive_download(processor_source_pilot, monkeypatch):
    state = processor_source_pilot
    capacity = max(map(len, (state.archive_bytes, state.manifest_raw, state.receipt_raw))) + 1
    monkeypatch.setattr(native, "_safe_extraction_capacity", lambda _: capacity)
    response = _source_post(state)
    assert response.status_code == 503
    assert response.json() == {"detail": "Processor source restore capacity unavailable"}
    assert not any(name.endswith(".tar.zst") for name, _ in state.reads)


def test_processor_source_one_cold_transfer_is_reserved_before_storage(processor_source_pilot, monkeypatch):
    state = processor_source_pilot

    def forbidden(*args):
        pytest.fail("busy gateway started another native cloud transfer")

    monkeypatch.setattr(state.source_module, "_configured_store", forbidden)
    assert state.source_module._COLD_READ.acquire(blocking=False)
    try:
        response = _source_post(state)
        assert response.status_code == 503 and response.headers["retry-after"] == "2"
        assert not state.reads
    finally:
        state.source_module._COLD_READ.release()


def _source_asgi_scope(state):
    raw = json.dumps(state.request).encode()
    scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"},
             "http_version": "1.1", "method": "POST", "scheme": "http", "path": state.route,
             "raw_path": state.route.encode(), "root_path": "", "query_string": b"",
             "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(raw)).encode()),
                         (b"authorization", state.auth["authorization"].encode())],
             "client": ("testclient", 50000), "server": ("testserver", 80)}
    return scope, raw


@pytest.mark.parametrize("stop", ["disconnect", "deadline", "task-cancel"])
def test_processor_source_aborts_cold_io_and_keeps_slot_until_thread_cleanup(processor_source_pilot, monkeypatch, stop):
    import asyncio
    from threading import Event
    state = processor_source_pilot
    entered, release = Event(), Event()
    download = _FakeBlob.download_to_file

    def held(blob, *args, **kwargs):
        if blob.name.endswith(".tar.zst"):
            entered.set()
            assert release.wait(15), "test did not release its own provider call"
        return download(blob, *args, **kwargs)

    monkeypatch.setattr(_FakeBlob, "download_to_file", held)

    async def scenario():
        scope, raw = _source_asgi_scope(state)
        incoming = asyncio.Queue()
        await incoming.put({"type": "http.request", "body": raw, "more_body": False})
        sent = []

        async def send(message):
            sent.append(message)

        expiry = asyncio.Event()
        if stop == "deadline":
            async def deadline(guard):
                await expiry.wait()
                guard.deadline = state.source_module.time.monotonic() - 1

            monkeypatch.setattr(state.source_module, "_deadline", deadline)
        task = asyncio.create_task(state.app(scope, incoming.get, send))
        try:
            assert await asyncio.to_thread(entered.wait, 15), "native download did not start"
            if stop == "disconnect":
                await incoming.put({"type": "http.disconnect"})
            elif stop == "deadline":
                # Wake the deadline task while real provider IO is held. The
                # production stream-deadline test below uses its real timer.
                expiry.set()
            else:
                task.cancel()
            if stop == "task-cancel":
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 5)
                assert not sent
            else:
                await asyncio.wait_for(task, 5)
                assert sent[0]["status"] == (499 if stop == "disconnect" else 504)
            assert not state.source_module._COLD_READ.acquire(blocking=False)
            assert list(state.workspace.iterdir())
        finally:
            release.set()
            await asyncio.wait_for(asyncio.gather(*tuple(state.source_module._PENDING)), 15)
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        assert not list(state.workspace.iterdir())
        assert state.source_module._COLD_READ.acquire(blocking=False)
        state.source_module._COLD_READ.release()

    asyncio.run(scenario())


@pytest.mark.parametrize("stop", ["disconnect", "deadline"])
def test_processor_source_stream_stop_closes_private_lease(processor_source_pilot, monkeypatch, stop):
    import asyncio
    state = processor_source_pilot
    prepare = state.source_module._prepare

    def short_stream_deadline(*args):
        item = prepare(*args)
        if stop == "deadline":
            item.guard.deadline = state.source_module.time.monotonic() + 1.0
        return item

    monkeypatch.setattr(state.source_module, "_prepare", short_stream_deadline)

    async def scenario():
        scope, raw = _source_asgi_scope(state)
        incoming = asyncio.Queue()
        await incoming.put({"type": "http.request", "body": raw, "more_body": False})
        sent = []

        async def send(message):
            sent.append(message)
            if message["type"] == "http.response.body" and message.get("body"):
                if stop == "disconnect":
                    await incoming.put({"type": "http.disconnect"})
                await asyncio.Event().wait()  # Backpressure until cancel/deadline.

        await asyncio.wait_for(state.app(scope, incoming.get, send), 15)
        assert sent[0]["status"] == 200
        assert sum(len(m.get("body", b"")) for m in sent) == 24
        assert not any(m["type"] == "http.response.body" and not m.get("more_body", False) for m in sent)
        assert not list(state.workspace.iterdir())
        assert state.source_module._COLD_READ.acquire(blocking=False)
        state.source_module._COLD_READ.release()

    asyncio.run(scenario())


def _inventory_snapshot(root):
    """Record bytes and full identities without following fixture links/FIFOs.

    Atime is deliberately absent: ordinary observation is not a content or
    identity change. Unlike is_file()/rglob(), this never reads a link target.
    """
    snapshot = {}

    def visit(path):
        info = path.lstat()
        identity = (info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid,
                    info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        content = None
        if stat.S_ISLNK(info.st_mode):
            content = os.readlink(path)
        elif stat.S_ISREG(info.st_mode):
            content = path.read_bytes()
        snapshot[path.relative_to(root).as_posix()] = identity, content
        if stat.S_ISDIR(info.st_mode):
            with os.scandir(path) as entries:
                names = sorted(entry.name for entry in entries)
            for name in names:
                visit(path / name)

    visit(root)
    return snapshot


@pytest.fixture
def processor_inventory_pilot(request, tmp_path, monkeypatch):
    """Real closed source -> native preparation -> custody -> leased restore.

    Existing custody/retention integration fixtures are the nearest acceptance
    path. Extend them instead of inventing a manifest, a frame or solver data.
    Only the existing fake object-store transport and checked toy volume are
    substituted. The outer caller holds the real retention lock throughout.
    """
    from airfoilfoam import processor_file_probe as probe
    from airfoilfoam.retention import _job_retention_guard

    pilot = _processor_pilot(
        tmp_path, monkeypatch,
        source_overrides={"instanceId": "00000001-1111-4111-8111-111111111111",
                          "engineJobId": "d572971e-26c7-45b8-8671-6e4f44f71ccf",
                          "casePath": "cases/c2_u90/transient_a2"},
        **getattr(request, "param", {}),
    )
    state = _closed_source(pilot, tmp_path, monkeypatch)
    state.pilot = pilot
    state.latest = pilot.manifest["latestTime"]
    state.old_times = sorted({Path(row["path"]).relative_to(state.source["casePath"]).parts[1]
                              for row in pilot.manifest["files"]})
    # These are restart/mesh/configuration witnesses, never cleanup candidates.
    for prefix in [state.case, *(state.case / f"processor{rank}" for rank in range(pilot.manifest["rankCount"]))]:
        for name in ("constant/polyMesh/points", "system/controlDict", "log.solver"):
            path = prefix / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(f"preserved fixture {prefix.name}/{name}\n".encode())
    before = _inventory_snapshot(state.root)
    with _job_retention_guard(state.root), (state.root / ".publication.lock").open("rb") as publication:
        fcntl.flock(publication, fcntl.LOCK_EX | fcntl.LOCK_NB)
        prepared = state.entry.processor.prepare(state.root, state.source, state.staging)
        manifest_raw = (state.staging / pilot.hub.MANIFEST).read_bytes()
        assert json.loads(manifest_raw) == pilot.manifest
        assert prepared["fileCount"] == len(pilot.members)
        record = native.inspect_tar_zst(state.staging / pilot.hub.ARCHIVE, level=10)
        _stage(pilot, manifest_raw, record.path.read_bytes(), record)
        backup = _backup(pilot)
        supplied = _supplied_objects(pilot, backup, tmp_path / "inventory-supplied")
        receipt = json.loads(supplied["receipt_raw"])
        state.pins = {"source": state.source, "scopeSha256": pilot.digest,
                      "receiptSha256": backup["receiptSha256"], "generation": backup["generation"],
                      "proofGeneration": receipt["proofObject"]["generation"]}
        parts = [supplied["scope_raw"], supplied["receipt_raw"], supplied["manifest_raw"],
                 supplied["archive_path"].read_bytes()]
        stream = io.BytesIO(probe.HEADER.pack(b"XFP1", *(len(part) for part in parts)) + b"".join(parts))
        state.frame_bytes = stream.getvalue()
        state.scratch = tmp_path / "inventory-probe-scratch"
        state.scratch.mkdir(mode=0o700)
        uploads, downloads = pilot.client.upload_attempts, pilot.client.downloads
        with probe.restored_processor_frame(stream, state.pins, data_root=state.root.parent.parent,
                                             scratch_parent=state.scratch) as frame:
            assert isinstance(frame, probe.RestoredProcessorFrame)
            assert frame.proof["verified"] is True and frame.manifest == pilot.manifest
            assert frame.directory.is_relative_to(state.scratch) and stream.read() == b""
            assert _inventory_snapshot(state.root) == before
            from airfoilfoam import processor_file_inventory as inventory

            state.inventory = inventory
            state.frame = frame
            state.local = state.root / pilot.manifest["files"][0]["path"]
            state.remote = frame.directory / pilot.manifest["files"][0]["path"]
            state.verify = lambda: inventory.verify_local_processor_inventory(state.root, frame)
            yield state
        assert not list(state.scratch.iterdir())
        assert (pilot.client.upload_attempts, pilot.client.downloads) == (uploads, downloads)
    _originals_unchanged(pilot)


def _inventory_refused(state, *, job_root=None):
    local_before = _inventory_snapshot(state.root)
    remote_before = _inventory_snapshot(state.frame.directory)
    with pytest.raises((ValueError, OSError)):
        state.inventory.verify_local_processor_inventory(
            state.root if job_root is None else job_root, state.frame,
        )
    assert _inventory_snapshot(state.root) == local_before
    assert _inventory_snapshot(state.frame.directory) == remote_before


@pytest.mark.parametrize("processor_inventory_pilot,expected_files", [
    pytest.param({"ranks": 4, "times": tuple(f"0.{index:02d}" for index in range(1, 25)),
                  "latest": "0.370370914799"}, 1152, id="four-ranks-24-times-12-fields"),
    pytest.param({"ranks": 2, "fields": ("U", "p")}, 8, id="minimum-ranks-and-required-fields"),
    pytest.param({"ranks": 16, "times": ("1e-1",), "fields": ("U", "p")}, 32,
                 id="maximum-ranks-canonical-exponent-time"),
], indirect=["processor_inventory_pilot"])
def test_local_processor_inventory_real_restore_pins_exact_read_only_scope(processor_inventory_pilot, expected_files):
    state = processor_inventory_pilot
    before = _inventory_snapshot(state.root)
    restored_before = _inventory_snapshot(state.frame.directory)
    result = state.verify()
    assert type(result) is dict
    assert result == {
        "version": 1, "casePath": state.source["casePath"],
        "scopeSha256": state.pins["scopeSha256"], "receiptSha256": state.pins["receiptSha256"],
        "fileCount": expected_files, "byteSize": sum(row["byteSize"] for row in state.frame.manifest["files"]),
        "latestTime": state.latest, "rankCount": state.frame.manifest["rankCount"],
        "inventorySha256": result["inventorySha256"], "authorizesCleanup": False,
    }
    assert all(type(result[key]) is int for key in ("version", "fileCount", "byteSize", "rankCount"))
    assert result["authorizesCleanup"] is False
    digest = result["inventorySha256"]
    assert type(digest) is str and len(digest) == 64 and set(digest) <= set("0123456789abcdef")
    assert state.verify() == result
    assert _inventory_snapshot(state.root) == before
    assert _inventory_snapshot(state.frame.directory) == restored_before
    # The inventory is used inside the existing lock, not a second lock owner.
    with (state.root / ".execute.lock").open("rb") as other:
        with pytest.raises(BlockingIOError):
            fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)


@pytest.mark.parametrize("fault", ["bytes", "size", "missing", "mode", "mtime", "symlink", "hardlink",
                                   "fifo", "directory", "extra-field", "extra-nested-field", "missing-optional"])
def test_local_processor_inventory_refuses_local_tampering_without_writes(processor_inventory_pilot, tmp_path, fault):
    state = processor_inventory_pilot
    path = state.local
    if fault == "bytes":
        stamp = path.stat().st_mtime_ns
        raw = path.read_bytes()
        path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
        os.utime(path, ns=(stamp, stamp))
    elif fault == "size":
        path.write_bytes(path.read_bytes() + b"extra")
    elif fault in {"missing", "symlink", "hardlink", "fifo", "directory"}:
        raw = path.read_bytes()
        path.unlink()
        if fault in {"symlink", "hardlink"}:
            outside = tmp_path / "untrusted-field"
            outside.write_bytes(raw)
            if fault == "symlink":
                path.symlink_to(outside)
            else:
                os.link(outside, path)
        elif fault == "fifo":
            os.mkfifo(path)
        elif fault == "directory":
            path.mkdir()
    elif fault == "mode":
        path.chmod(0o600)
    elif fault == "mtime":
        info = path.stat()
        os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns + 1))
    elif fault == "extra-field":
        (path.parent / "unapprovedField").write_bytes(b"not in the authenticated manifest\n")
    elif fault == "extra-nested-field":
        (path.parent / "uniform/functionObjects/unapproved").write_bytes(b"extra nested member\n")
    elif fault == "missing-optional":
        (path.parent / "nut").unlink()
    _inventory_refused(state)


@pytest.mark.parametrize("fault", ["bytes", "size", "missing", "extra-file", "extra-directory", "symlink", "hardlink", "fifo",
                                   "manifest-bytes", "manifest-missing", "scratch-mode", "directory-link"])
def test_local_processor_inventory_rechecks_actual_restored_bytes(processor_inventory_pilot, tmp_path, fault):
    state = processor_inventory_pilot
    path = state.remote
    if fault == "bytes":
        raw = path.read_bytes()
        path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
    elif fault == "size":
        path.write_bytes(path.read_bytes()[:-1])
    elif fault == "extra-file":
        (path.parent / "not-in-remote-manifest").write_bytes(b"unlisted\n")
    elif fault == "extra-directory":
        (state.frame.directory / "unexpected-empty-directory").mkdir()
    elif fault == "manifest-bytes":
        (state.frame.directory / state.pilot.hub.MANIFEST).write_bytes(b"{}\n")
    elif fault == "manifest-missing":
        (state.frame.directory / state.pilot.hub.MANIFEST).unlink()
    elif fault == "scratch-mode":
        path.chmod(0o644)
    elif fault == "directory-link":
        outside = tmp_path / "substituted-remote-time"
        path.parent.rename(outside)
        path.parent.symlink_to(outside, target_is_directory=True)
    else:
        raw = path.read_bytes()
        path.unlink()
        if fault in {"symlink", "hardlink"}:
            outside = tmp_path / "restored-field-substitute"
            outside.write_bytes(raw)
            if fault == "symlink":
                path.symlink_to(outside)
            else:
                os.link(outside, path)
        elif fault == "fifo":
            os.mkfifo(path)
    _inventory_refused(state)


@pytest.mark.parametrize("fault", ["wrong-job", "wrong-parent", "relative", "dotdot", "job-link", "ancestor-link"])
def test_local_processor_inventory_requires_exact_unaliased_job_root(processor_inventory_pilot, tmp_path, fault):
    state = processor_inventory_pilot
    if fault == "wrong-job":
        candidate = state.root.with_name("00000009-1111-4111-8111-111111111111")
        shutil.copytree(state.root, candidate)
    elif fault == "wrong-parent":
        candidate = tmp_path / "not-jobs" / state.root.name
        shutil.copytree(state.root, candidate)
    elif fault == "relative":
        candidate = Path(os.path.relpath(state.root))
    elif fault == "dotdot":
        candidate = state.root / ".." / state.root.name
    elif fault == "job-link":
        candidate = tmp_path / "aliased-jobs" / "jobs" / state.root.name
        candidate.parent.mkdir(parents=True)
        candidate.symlink_to(state.root, target_is_directory=True)
    else:
        alias = tmp_path / "solver-volume-alias"
        alias.symlink_to(state.root.parent.parent, target_is_directory=True)
        candidate = alias / "jobs" / state.root.name
    candidate_before = _inventory_snapshot(candidate) if fault in {"wrong-job", "wrong-parent", "job-link"} else None
    _inventory_refused(state, job_root=candidate)
    if candidate_before is not None:
        assert _inventory_snapshot(candidate) == candidate_before


@pytest.mark.parametrize("relative", ["cases", "cases/c2_u90", "cases/c2_u90/transient_a2",
    "cases/c2_u90/transient_a2/processor0", "cases/c2_u90/transient_a2/processor0/0.125",
    "cases/c2_u90/transient_a2/processor0/0.125/uniform",
    "cases/c2_u90/transient_a2/processor0/0.125/uniform/functionObjects",
    "cases/c2_u90/transient_a2/0.125", "cases/c2_u90/transient_a2/0.5",
    "cases/c2_u90/transient_a2/constant",
])
def test_local_processor_inventory_refuses_symlinked_directory_components(processor_inventory_pilot, tmp_path, relative):
    state = processor_inventory_pilot
    path = state.root / relative
    outside = tmp_path / "moved-inventory-directory"
    path.rename(outside)
    path.symlink_to(outside, target_is_directory=True)
    outside_before = _inventory_snapshot(outside)
    _inventory_refused(state)
    assert _inventory_snapshot(outside) == outside_before


@pytest.mark.parametrize("rank", ["processor2", "processor16", "processor01", "processor00", "processor-1", "processor1.bak"])
def test_local_processor_inventory_refuses_extra_or_aliased_ranks(processor_inventory_pilot, rank):
    state = processor_inventory_pilot
    (state.case / rank).mkdir()
    _inventory_refused(state)


@pytest.mark.parametrize("where", ["case", "rank"])
@pytest.mark.parametrize("alias", ["0.250", "2.5e-1", "00.25", "+0.25", "0.500", "5e-1", "0.0", "0e0", "NaN", "Infinity", "-0.1"])
def test_local_processor_inventory_refuses_numeric_aliases_and_invalid_times(processor_inventory_pilot, where, alias):
    state = processor_inventory_pilot
    parent = state.case if where == "case" else state.case / "processor0"
    (parent / alias).mkdir()
    _inventory_refused(state)


@pytest.mark.parametrize("fault", ["missing-rank", "missing-case-time", "missing-rank-time", "extra-case-time",
                                   "extra-rank-time", "extra-common-time", "changed-common-latest", "time-is-file"])
def test_local_processor_inventory_requires_exact_rank_time_and_latest_agreement(processor_inventory_pilot, fault):
    state = processor_inventory_pilot
    if fault == "missing-rank":
        shutil.rmtree(state.case / "processor1")
    elif fault == "missing-case-time":
        (state.case / state.old_times[0]).rmdir()
    elif fault == "missing-rank-time":
        shutil.rmtree(state.case / "processor0" / state.old_times[0])
    elif fault in {"extra-case-time", "extra-rank-time", "extra-common-time"}:
        prefixes = [state.case] if fault == "extra-case-time" else [state.case / "processor0"]
        if fault == "extra-common-time":
            prefixes = [state.case, *(state.case / f"processor{rank}" for rank in range(2))]
        for prefix in prefixes:
            (prefix / "0.375").mkdir()
            for field in ("U", "p"):
                (prefix / "0.375" / field).write_bytes(b"not part of the authenticated old-time scope\n")
    elif fault == "changed-common-latest":
        for prefix in (state.case, state.case / "processor0", state.case / "processor1"):
            (prefix / state.latest).rename(prefix / "0.75")
    else:
        path = state.case / state.old_times[0]
        path.rmdir()
        path.write_bytes(b"a numeric time must be a directory\n")
    _inventory_refused(state)


@pytest.mark.parametrize("prefix", ["", "processor0", "processor1"])
@pytest.mark.parametrize("field", ["U", "p"])
@pytest.mark.parametrize("fault", ["missing", "symlink", "hardlink", "fifo"])
def test_local_processor_inventory_requires_complete_plain_latest_witnesses(processor_inventory_pilot, tmp_path, prefix, field, fault):
    state = processor_inventory_pilot
    path = state.case / prefix / state.latest / field
    raw = path.read_bytes()
    path.unlink()
    if fault in {"symlink", "hardlink"}:
        outside = tmp_path / "latest-witness-substitute"
        outside.write_bytes(raw)
        if fault == "symlink":
            path.symlink_to(outside)
        else:
            os.link(outside, path)
    elif fault == "fifo":
        os.mkfifo(path)
    _inventory_refused(state)


@pytest.mark.parametrize("part,key,value", [
    ("proof", "version", 2), ("proof", "version", True), ("proof", "version", 1.0),
    ("proof", "verified", False), ("proof", "preview", False),
    ("proof", "authorizesCleanup", True), ("proof", "authorizesRegistration", True),
    ("proof", "scopeSha256", "not-a-digest"), ("proof", "receiptSha256", "F" * 64),
    ("proof", "sourceSha256", "0" * 64), ("proof", "manifestSha256", "0" * 64),
    ("proof", "memberSetSha256", "0" * 64), ("proof", "unrecognized", True),
    ("manifest", "schemaVersion", 2), ("manifest", "schemaVersion", True), ("manifest", "schemaVersion", 1.0),
    ("manifest", "rankCount", 1), ("manifest", "rankCount", 17), ("manifest", "rankCount", True),
    ("manifest", "latestTime", "0.500"), ("manifest", "latestTime", "0.75"),
    ("manifest", "unrecognized", True),
])
def test_local_processor_inventory_revalidates_strict_frame_and_manifest(processor_inventory_pilot, part, key, value):
    state = processor_inventory_pilot
    getattr(state.frame, part)[key] = value
    _inventory_refused(state)


@pytest.mark.parametrize("field", ["uid", "gid", "dev"])
def test_local_processor_inventory_refuses_owner_group_or_device_mismatch(processor_inventory_pilot, monkeypatch, field):
    state = processor_inventory_pilot
    before = _inventory_snapshot(state.root)
    remote_before = _inventory_snapshot(state.frame.directory)
    target = state.local.stat()
    original_fstat = os.fstat
    observed = []

    def wrong_owner(descriptor):
        info = original_fstat(descriptor)
        if (info.st_dev, info.st_ino) == (target.st_dev, target.st_ino):
            observed.append(descriptor)
            values = {name: getattr(info, name) for name in dir(info) if name.startswith("st_")}
            values["st_" + field] += 1
            return SimpleNamespace(**values)
        return info

    with monkeypatch.context() as patch:
        patch.setattr(os, "fstat", wrong_owner)
        with pytest.raises(ValueError):
            state.verify()
    assert observed, "the ownership fault must reach the inspected local file"
    assert _inventory_snapshot(state.root) == before
    assert _inventory_snapshot(state.frame.directory) == remote_before


def _replace_inventory_file(path, replacement):
    info = path.stat()
    replacement.write_bytes(path.read_bytes())
    replacement.chmod(stat.S_IMODE(info.st_mode))
    os.utime(replacement, ns=(info.st_atime_ns, info.st_mtime_ns))
    os.replace(replacement, path)
    assert path.stat().st_ino != info.st_ino


@pytest.mark.parametrize("kind", ["old-file-inode", "latest-file-inode", "latest-file-mtime", "old-time-directory",
    "nested-directory", "rank-directory", "case-directory", "reconstructed-directory", "initial-directory",
    "scaffolding-directory", "scaffolding-file",
])
def test_local_processor_inventory_pins_full_local_identity_and_preserved_witnesses(processor_inventory_pilot, tmp_path, kind):
    state = processor_inventory_pilot
    original = state.verify()
    latest = state.case / "processor0" / state.latest / "U"
    if kind in {"old-file-inode", "latest-file-inode"}:
        path = state.local if kind == "old-file-inode" else latest
        _replace_inventory_file(path, tmp_path / "same-content-new-inode")
    elif kind in {"latest-file-mtime", "scaffolding-file"}:
        path = latest if kind == "latest-file-mtime" else state.case / "log.solver"
        info = path.stat()
        os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns + 1))
    else:
        path = {
            "old-time-directory": state.local.parent,
            "nested-directory": state.local.parent / "uniform/functionObjects",
            "rank-directory": state.case / "processor0",
            "case-directory": state.case,
            "reconstructed-directory": state.case / state.old_times[0],
            "initial-directory": state.case / "processor0/0",
            "scaffolding-directory": state.case / "constant",
        }[kind]
        path.chmod(stat.S_IMODE(path.stat().st_mode) ^ 0o020)
    before = _inventory_snapshot(state.root)
    result = state.verify()
    assert {key: value for key, value in result.items() if key != "inventorySha256"} == {
        key: value for key, value in original.items() if key != "inventorySha256"
    }
    assert result["inventorySha256"] != original["inventorySha256"]
    assert state.verify() == result
    assert _inventory_snapshot(state.root) == before


def test_local_processor_inventory_pin_ignores_atime_and_json_key_order(processor_inventory_pilot):
    state = processor_inventory_pilot
    # Force the next ordinary read to advance atime, before the baseline pin.
    info = state.local.stat()
    os.utime(state.local, ns=(1, info.st_mtime_ns))
    original = state.verify()
    before = _inventory_snapshot(state.root)
    assert state.local.read_bytes()
    assert state.local.stat().st_atime_ns != 1
    assert _inventory_snapshot(state.root) == before
    # Key order is not metadata; the native manifest's sorted file order stays.
    manifest = state.frame.manifest
    reordered = {key: manifest[key] for key in reversed(manifest)}
    reordered["source"] = dict(reversed(list(manifest["source"].items())))
    reordered["files"] = [dict(reversed(list(row.items()))) for row in manifest["files"]]
    manifest.clear()
    manifest.update(reordered)
    assert state.verify() == original


def test_local_processor_inventory_pin_survives_a_fresh_authenticated_restore(processor_inventory_pilot):
    from airfoilfoam import processor_file_probe as probe

    state = processor_inventory_pilot
    original = state.verify()
    before = _inventory_snapshot(state.root)
    stream = io.BytesIO(state.frame_bytes)
    with probe.restored_processor_frame(stream, state.pins, data_root=state.root.parent.parent,
                                        scratch_parent=state.scratch) as fresh:
        assert fresh.directory != state.frame.directory
        assert fresh.directory.stat().st_ino != state.frame.directory.stat().st_ino
        assert state.inventory.verify_local_processor_inventory(state.root, fresh) == original
    assert _inventory_snapshot(state.root) == before


@pytest.mark.parametrize("where", ["local", "remote"])
@pytest.mark.parametrize("fault", ["same-size", "replace", "truncate", "unlink", "mode", "mtime", "proof", "manifest"])
def test_local_processor_inventory_refuses_changes_during_actual_file_reads(processor_inventory_pilot, tmp_path, monkeypatch, where, fault):
    state = processor_inventory_pilot
    target = getattr(state, where)
    target_info = target.stat()
    read, fstat = os.read, os.fstat
    changed = {}

    def race(descriptor, size):
        info = fstat(descriptor)
        block = read(descriptor, size)
        if block and not changed and (info.st_dev, info.st_ino) == (target_info.st_dev, target_info.st_ino):
            changed["fired"] = True
            if fault == "same-size":
                raw = target.read_bytes()
                target.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
                os.utime(target, ns=(target_info.st_atime_ns, target_info.st_mtime_ns))
            elif fault == "replace":
                _replace_inventory_file(target, tmp_path / "racing-file-replacement")
            elif fault == "truncate":
                target.write_bytes(target.read_bytes()[:-1])
            elif fault == "unlink":
                target.unlink()
            elif fault == "mode":
                target.chmod(0o400)
            elif fault == "mtime":
                os.utime(target, ns=(target_info.st_atime_ns, target_info.st_mtime_ns + 1))
            elif fault == "proof":
                state.frame.proof["receiptSha256"] = "0" * 64
            else:
                state.frame.manifest["latestTime"] = "0.75"
            changed["local"] = _inventory_snapshot(state.root)
            changed["remote"] = _inventory_snapshot(state.frame.directory)
        return block

    with monkeypatch.context() as patch:
        patch.setattr(os, "read", race)
        with pytest.raises((ValueError, OSError)):
            state.verify()
    assert changed.get("fired"), "the fault must run after reading actual selected bytes"
    assert _inventory_snapshot(state.root) == changed["local"]
    assert _inventory_snapshot(state.frame.directory) == changed["remote"]


@pytest.mark.parametrize("where,kind", [
    ("local", "case-substitution"), ("local", "rank-substitution"), ("local", "time-substitution"),
    ("local", "directory-mode"), ("local", "directory-entry"), ("local", "preserved-scaffolding"),
    ("local", "latest-witness"), ("remote", "root-substitution"), ("remote", "case-substitution"),
    ("remote", "rank-substitution"), ("remote", "time-substitution"), ("remote", "directory-mode"),
    ("remote", "directory-entry"),
])
def test_local_processor_inventory_refuses_directory_and_witness_races(processor_inventory_pilot, tmp_path, monkeypatch, where, kind):
    state = processor_inventory_pilot
    case = state.case if where == "local" else state.frame.directory / state.source["casePath"]
    target = {
        "root-substitution": state.frame.directory,
        "case-substitution": case,
        "rank-substitution": case / "processor0",
        "time-substitution": case / "processor0" / state.old_times[0],
        "directory-mode": case / "processor0" / state.old_times[0] / "uniform",
        "directory-entry": case / "processor0" / state.old_times[0],
        "preserved-scaffolding": case / "log.solver",
        "latest-witness": case / "processor0" / state.latest / "U",
    }[kind]
    target_info = target.stat()
    fstat = os.fstat
    changed = {}

    def race(descriptor):
        info = fstat(descriptor)
        if not changed and (info.st_dev, info.st_ino) == (target_info.st_dev, target_info.st_ino):
            changed["fired"] = True
            if kind.endswith("substitution"):
                moved = tmp_path / "original-racing-directory"
                target.rename(moved)
                shutil.copytree(moved, target)
                changed["moved_path"] = moved
                changed["moved"] = _inventory_snapshot(moved)
            elif kind == "directory-mode":
                target.chmod(stat.S_IMODE(info.st_mode) ^ 0o020)
            elif kind == "directory-entry":
                (target / "racing-unlisted-entry").write_bytes(b"not in the inspected tree\n")
            else:
                _replace_inventory_file(target, tmp_path / "racing-witness-replacement")
            changed["local"] = _inventory_snapshot(state.root)
            changed["remote"] = _inventory_snapshot(state.frame.directory)
        return info

    with monkeypatch.context() as patch:
        patch.setattr(os, "fstat", race)
        with pytest.raises((ValueError, OSError)):
            state.verify()
    assert changed.get("fired"), "the directory/witness fault must reach an inspected inode"
    assert _inventory_snapshot(state.root) == changed["local"]
    assert _inventory_snapshot(state.frame.directory) == changed["remote"]
    if "moved" in changed:
        assert _inventory_snapshot(changed["moved_path"]) == changed["moved"]


def test_local_processor_inventory_installed_runtime_never_imports_scripts_or_writes(processor_inventory_pilot, monkeypatch):
    import builtins

    state = processor_inventory_pilot
    before = _inventory_snapshot(state.root)
    remote_before = _inventory_snapshot(state.frame.directory)
    original_import, original_import_module = builtins.__import__, importlib.import_module
    original_open, original_io_open, original_os_open = builtins.open, io.open, os.open

    def runtime_import(name, *args, **kwargs):
        assert not name.startswith(("hz_processor_", "scripts")), "installed inventory must not import deployment scripts"
        return original_import(name, *args, **kwargs)

    def runtime_import_module(name, *args, **kwargs):
        assert not name.startswith(("hz_processor_", "scripts")), "installed inventory must not load deployment scripts"
        return original_import_module(name, *args, **kwargs)

    def readonly_open(path, flags, *args, **kwargs):
        assert not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
        return original_os_open(path, flags, *args, **kwargs)

    def read_mode(open_file):
        def guarded(path, mode="r", *args, **kwargs):
            assert not set(mode) & set("wax+")
            return open_file(path, mode, *args, **kwargs)
        return guarded

    def forbidden(*args, **kwargs):
        pytest.fail("processor inventory may only inspect existing bytes and metadata")

    with monkeypatch.context() as patch:
        patch.setattr(builtins, "__import__", runtime_import)
        patch.setattr(importlib, "import_module", runtime_import_module)
        importlib.reload(state.inventory)
        patch.setattr(os, "open", readonly_open)
        patch.setattr(builtins, "open", read_mode(original_open))
        patch.setattr(io, "open", read_mode(original_io_open))
        for operation in ("write", "chmod", "fchmod", "chown", "fchown", "utime", "mkdir", "makedirs",
                          "unlink", "remove", "rmdir", "rename", "replace", "truncate", "ftruncate"):
            patch.setattr(os, operation, forbidden)
        patch.setattr(shutil, "rmtree", forbidden)
        patch.setattr(native, "EvidenceObjectStore", forbidden)
        result = state.verify()
    assert result["authorizesCleanup"] is False
    assert _inventory_snapshot(state.root) == before
    assert _inventory_snapshot(state.frame.directory) == remote_before


def _recover_processors(state, *, apply=False, job_root=None, frame=None):
    from airfoilfoam.processor_file_recovery import restore_processor_files

    return restore_processor_files(state.root if job_root is None else job_root,
                                   state.frame if frame is None else frame, apply=apply)


def _recovery_refused_unchanged(state, **kwargs):
    from airfoilfoam.processor_file_restore import CustodyRefused

    before, remote = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
    with pytest.raises(CustodyRefused):
        _recover_processors(state, **kwargs)
    assert _inventory_snapshot(state.root) == before
    assert _inventory_snapshot(state.frame.directory) == remote


def _assert_recovery_additions(state, before, added):
    """Only exact covered leaves and their immediate directory metadata change."""
    after = _inventory_snapshot(state.root)
    parents = {str(PurePosixPath(name).parent) for name in added}
    assert set(after) - set(before) == set(added)
    assert set(before) <= set(after)
    for name in before.keys() - parents:
        assert after[name] == before[name], name
    for row in state.frame.manifest["files"]:
        path = state.root / row["path"]
        info = path.stat()
        assert path.read_bytes() == state.pilot.members[row["path"]]
        assert (stat.S_IMODE(info.st_mode), info.st_uid, info.st_gid, info.st_mtime_ns) == (
            row["mode"], row["uid"], row["gid"], row["mtimeNs"],
        )
        assert info.st_nlink == 1
        restored = (state.frame.directory / row["path"]).stat()
        assert (info.st_dev, info.st_ino) != (restored.st_dev, restored.st_ino)


@pytest.mark.parametrize("processor_inventory_pilot,missing_kind", [
    pytest.param({}, "none", id="unchanged-complete-native-inventory"),
    pytest.param({}, "some", id="mixed-covered-files-and-nested-fields"),
    pytest.param({"ranks": 4, "times": tuple(f"0.{index:02d}" for index in range(1, 25)),
                  "latest": "0.370370914799"}, "all", id="real-pilot-shape-1152-files"),
    pytest.param({"ranks": 16, "times": ("1e-1",), "fields": ("U", "p")}, "all",
                 id="maximum-ranks-minimum-fields"),
], indirect=["processor_inventory_pilot"])
def test_processor_recovery_real_custody_restore_is_additive_durable_and_replayable(processor_inventory_pilot, missing_kind):
    state = processor_inventory_pilot
    rows = state.frame.manifest["files"]
    missing = [] if missing_kind == "none" else rows if missing_kind == "all" else rows[::3]
    for row in missing:
        (state.root / row["path"]).unlink()
    before, remote = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
    preview = _recover_processors(state)
    expected = {
        "version": 1, "verified": True, "applied": False,
        "casePath": state.source["casePath"], "scopeSha256": state.pins["scopeSha256"],
        "receiptSha256": state.pins["receiptSha256"], "fileCount": len(rows),
        "byteSize": sum(row["byteSize"] for row in rows),
        "missingCount": len(missing), "missingBytes": sum(row["byteSize"] for row in missing),
        "restoredCount": 0, "restoredBytes": 0,
        "latestTime": state.latest, "rankCount": state.frame.manifest["rankCount"],
        "authorizesCleanup": False,
    }
    assert preview == expected and _recover_processors(state) == expected
    assert _inventory_snapshot(state.root) == before
    assert _inventory_snapshot(state.frame.directory) == remote
    applied = _recover_processors(state, apply=True)
    assert applied == {**expected, "applied": True, "restoredCount": len(missing),
                       "restoredBytes": expected["missingBytes"]}
    _assert_recovery_additions(state, before, [row["path"] for row in missing])
    # The unchanged strict verifier accepts every restored byte/metadata and
    # retains its old result shape and lack of cleanup authority.
    verified = state.verify()
    assert verified["fileCount"] == len(rows) and verified["byteSize"] == expected["byteSize"]
    assert verified["authorizesCleanup"] is False
    complete = _inventory_snapshot(state.root)
    replay = _recover_processors(state, apply=True)
    assert replay == {**expected, "applied": True, "missingCount": 0, "missingBytes": 0}
    assert _inventory_snapshot(state.root) == complete
    assert _inventory_snapshot(state.frame.directory) == remote
    assert state.verify() == verified


@pytest.mark.parametrize("apply", [False, True])
@pytest.mark.parametrize("where,fault", [
    ("local", "bytes"), ("local", "size"), ("local", "mode"), ("local", "mtime"),
    ("local", "symlink"), ("local", "hardlink"), ("local", "fifo"), ("local", "directory"),
    ("local", "xattr"), ("local", "extra-file"), ("local", "extra-nested-file"),
    ("remote", "bytes"), ("remote", "size"), ("remote", "missing"), ("remote", "mode"),
    ("remote", "symlink"), ("remote", "hardlink"), ("remote", "fifo"), ("remote", "xattr"),
    ("remote", "extra-file"), ("remote", "extra-directory"), ("remote", "manifest"),
])
def test_processor_recovery_preflights_every_source_and_existing_byte_before_writing(
        processor_inventory_pilot, tmp_path, where, fault, apply):
    state = processor_inventory_pilot
    rows = state.frame.manifest["files"]
    # The first member is available but absent locally. A fault at the LAST
    # member must still prevent even that first restoration.
    (state.root / rows[0]["path"]).unlink()
    base = state.root if where == "local" else state.frame.directory
    path = base / rows[-1]["path"]
    info, raw = path.stat(), path.read_bytes()
    if fault == "bytes":
        path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
        os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns))
    elif fault == "size":
        path.write_bytes(raw[:-1])
    elif fault == "mode":
        path.chmod(stat.S_IMODE(info.st_mode) ^ 0o040)
    elif fault == "mtime":
        os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns + 1))
    elif fault == "xattr":
        os.setxattr(path, "user.processor-recovery-test", b"not represented by the manifest")
    elif fault == "extra-file":
        (path.parent / "unlisted").write_bytes(b"not covered\n")
    elif fault == "extra-nested-file":
        time = base.joinpath(*PurePosixPath(rows[-1]["path"]).parts[:5])
        (time / "uniform/functionObjects/unlisted").write_bytes(b"not covered\n")
    elif fault == "extra-directory":
        (base / "unexpected-empty-directory").mkdir()
    elif fault == "manifest":
        (base / "evidence_manifest.json").write_bytes(b"{}\n")
    else:
        path.unlink()
        if fault in {"symlink", "hardlink"}:
            other = tmp_path / "substitute-member"
            other.write_bytes(raw)
            if fault == "symlink":
                path.symlink_to(other)
            else:
                os.link(other, path)
        elif fault == "fifo":
            os.mkfifo(path)
        elif fault == "directory":
            path.mkdir()
    _recovery_refused_unchanged(state, apply=apply)


@pytest.mark.parametrize("fault", ["missing-rank", "missing-case-time", "missing-rank-time", "missing-field-directory",
                                   "extra-rank", "rank-alias", "time-alias", "extra-time", "symlink-parent",
                                   "latest-missing", "latest-symlink", "latest-hardlink", "preserved-symlink"])
def test_processor_recovery_requires_intact_exact_shape_and_preserved_witnesses(processor_inventory_pilot, tmp_path, fault):
    state = processor_inventory_pilot
    state.local.unlink()
    if fault in {"missing-rank", "missing-rank-time", "missing-field-directory"}:
        path = state.case / "processor1"
        if fault != "missing-rank":
            path /= state.old_times[0]
        if fault == "missing-field-directory":
            path /= "uniform"
        shutil.rmtree(path)
    elif fault == "missing-case-time":
        (state.case / state.old_times[0]).rmdir()
    elif fault in {"extra-rank", "rank-alias"}:
        (state.case / ("processor2" if fault == "extra-rank" else "processor01")).mkdir()
    elif fault in {"time-alias", "extra-time"}:
        (state.case / "processor1" / ("0.250" if fault == "time-alias" else "0.375")).mkdir()
    elif fault == "symlink-parent":
        parent = state.local.parent
        parent.rename(tmp_path / "moved-source-time")
        parent.symlink_to(tmp_path / "moved-source-time", target_is_directory=True)
    else:
        path = state.case / "processor1" / state.latest / "U"
        if fault == "preserved-symlink":
            path = state.case / "log.solver"
        raw = path.read_bytes()
        path.unlink()
        if fault in {"latest-symlink", "latest-hardlink", "preserved-symlink"}:
            other = tmp_path / "substitute-witness"
            other.write_bytes(raw)
            if fault == "latest-hardlink":
                os.link(other, path)
            else:
                path.symlink_to(other)
    _recovery_refused_unchanged(state, apply=True)


@pytest.mark.parametrize("name,field,value", [
    ("request.json", "execution_id", "00000009-1111-4111-8111-111111111111"),
    ("status.json", "state", "running"), ("status.json", "phase", "running"),
    ("status.json", "state", []),
    ("status.json", "active_pids", [123]), ("status.json", "partial", True),
    ("runtime.json", "process_count", 1), ("runtime.json", "process_count", False),
    ("runtime.json", "processes", [{"pid": 123}]), ("runtime.json", "phase", "running"),
    ("result.json", "state", "completed"), ("result.json", "is_partial", True),
    ("closed_progressive_duplicate_files.intent.json", "plan", "0" * 64),
    ("closed_progressive_duplicate_files.complete.json", "bytes", 0),
    ("closed_progressive_duplicate_files.complete.json", "files", True),
])
def test_processor_recovery_refuses_changed_closed_job_bindings(processor_inventory_pilot, name, field, value):
    state = processor_inventory_pilot
    state.local.unlink()
    path = state.root / name
    record = json.loads(path.read_bytes())
    record[field] = value
    path.write_bytes(json.dumps(record).encode())
    _recovery_refused_unchanged(state, apply=True)


@pytest.mark.parametrize("name", [".execute.lock", ".publication.lock", "request.json", "status.json", "runtime.json",
                                  "closed_progressive_duplicate_files.intent.json", "closed_progressive_duplicate_files.complete.json"])
def test_processor_recovery_requires_existing_native_bindings(processor_inventory_pilot, name):
    state = processor_inventory_pilot
    state.local.unlink()
    (state.root / name).unlink()
    _recovery_refused_unchanged(state, apply=True)


@pytest.mark.parametrize("apply", [0, 1, None, "true"])
def test_processor_recovery_requires_explicit_boolean_apply(processor_inventory_pilot, apply):
    _recovery_refused_unchanged(processor_inventory_pilot, apply=apply)


@pytest.mark.parametrize("fault", ["wrong-job", "wrong-parent", "relative", "dotdot", "job-link", "ancestor-link",
                                   "untyped-frame", "scratch-in-data", "proof", "manifest"])
def test_processor_recovery_reuses_typed_frame_and_unaliased_root_contract(processor_inventory_pilot, tmp_path, fault):
    from dataclasses import replace

    state = processor_inventory_pilot
    state.local.unlink()
    candidate, frame = state.root, state.frame
    if fault in {"wrong-job", "wrong-parent"}:
        candidate = (state.root.with_name("00000009-1111-4111-8111-111111111111") if fault == "wrong-job"
                     else tmp_path / "not-jobs" / state.root.name)
        shutil.copytree(state.root, candidate)
    elif fault == "relative":
        candidate = Path(os.path.relpath(state.root))
    elif fault == "dotdot":
        candidate = state.root / ".." / state.root.name
    elif fault == "job-link":
        candidate = tmp_path / "alias/jobs" / state.root.name
        candidate.parent.mkdir(parents=True)
        candidate.symlink_to(state.root, target_is_directory=True)
    elif fault == "ancestor-link":
        alias = tmp_path / "aliased-data"
        alias.symlink_to(state.root.parent.parent, target_is_directory=True)
        candidate = alias / "jobs" / state.root.name
    elif fault == "untyped-frame":
        frame = SimpleNamespace(proof=frame.proof, manifest=frame.manifest, directory=frame.directory)
    elif fault == "scratch-in-data":
        frame = replace(frame, directory=state.root)
    elif fault == "proof":
        frame.proof["authorizesCleanup"] = True
    else:
        frame.manifest["rankCount"] = 1
    _recovery_refused_unchanged(state, apply=True, job_root=candidate, frame=frame)


@pytest.mark.parametrize("fault", ["short-write", "write-error", "metadata-error", "file-fsync", "readback-corruption"])
def test_processor_recovery_never_publishes_partial_or_unflushed_files(processor_inventory_pilot, monkeypatch, fault):
    from airfoilfoam import processor_file_recovery as recovery

    state = processor_inventory_pilot
    state.local.unlink()
    write, fchmod, fsync = os.write, os.fchmod, os.fsync
    fired, descriptors = [], []

    def broken_write(descriptor, block):
        descriptors.append(descriptor)
        if fault == "short-write":
            fired.append(True)
            return write(descriptor, block[:-1])
        if fault == "write-error":
            fired.append(True)
            raise OSError("private diagnostic must not become a success receipt")
        return write(descriptor, block)

    def broken_mode(descriptor, mode):
        if fault == "metadata-error":
            fired.append(True)
            raise OSError("metadata write failed")
        fchmod(descriptor, mode)

    def broken_flush(descriptor):
        if stat.S_ISREG(os.fstat(descriptor).st_mode) and os.fstat(descriptor).st_nlink == 0:
            if fault == "file-fsync":
                fired.append(True)
                raise OSError("file fsync failed")
            if fault == "readback-corruption":
                fired.append(True)
                os.lseek(descriptor, 0, os.SEEK_SET)
                write(descriptor, b"!")
        fsync(descriptor)

    with monkeypatch.context() as patch:
        patch.setattr(recovery.os, "write", broken_write)
        patch.setattr(recovery.os, "fchmod", broken_mode)
        patch.setattr(recovery.os, "fsync", broken_flush)
        _recovery_refused_unchanged(state, apply=True)
    assert fired and descriptors
    for descriptor in set(descriptors):
        with pytest.raises(OSError):
            os.fstat(descriptor)
    assert _recover_processors(state)["missingCount"] == 1


@pytest.mark.parametrize("when", ["copy-second", "after-link", "directory-fsync"])
def test_processor_recovery_interrupted_replay_keeps_exact_published_prefix(processor_inventory_pilot, monkeypatch, when):
    from airfoilfoam import processor_file_recovery as recovery
    from airfoilfoam.processor_file_restore import CustodyRefused

    state = processor_inventory_pilot
    rows = state.frame.manifest["files"][:2]
    for row in rows:
        (state.root / row["path"]).unlink()
    before, remote = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
    write, link, fsync = os.write, os.link, os.fsync
    copied, published, fired = [], [], []

    def interrupted_write(descriptor, block):
        if when == "copy-second" and len(copied) == 1:
            fired.append(True)
            raise KeyboardInterrupt
        result = write(descriptor, block)
        copied.append(descriptor)
        return result

    def interrupted_link(*args, **kwargs):
        link(*args, **kwargs)
        published.append(True)
        if when == "after-link":
            fired.append(True)
            raise KeyboardInterrupt

    def interrupted_fsync(descriptor):
        if when == "directory-fsync" and stat.S_ISDIR(os.fstat(descriptor).st_mode):
            fired.append(True)
            raise OSError("directory durability could not be established")
        fsync(descriptor)

    with monkeypatch.context() as patch:
        patch.setattr(recovery.os, "write", interrupted_write)
        patch.setattr(recovery.os, "link", interrupted_link)
        patch.setattr(recovery.os, "fsync", interrupted_fsync)
        with pytest.raises(CustodyRefused if when == "directory-fsync" else KeyboardInterrupt):
            _recover_processors(state, apply=True)
    assert fired and len(published) == 1
    assert (state.root / rows[0]["path"]).read_bytes() == state.pilot.members[rows[0]["path"]]
    assert not (state.root / rows[1]["path"]).exists()
    preview = _recover_processors(state)
    assert preview["missingCount"] == 1 and preview["missingBytes"] == rows[1]["byteSize"]
    replay = _recover_processors(state, apply=True)
    assert replay["restoredCount"] == 1 and replay["authorizesCleanup"] is False
    _assert_recovery_additions(state, before, [row["path"] for row in rows])
    assert _inventory_snapshot(state.frame.directory) == remote
    assert state.verify()["fileCount"] == len(state.frame.manifest["files"])


def test_processor_recovery_never_replaces_a_target_created_at_publication(processor_inventory_pilot, monkeypatch):
    from airfoilfoam import processor_file_recovery as recovery
    from airfoilfoam.processor_file_restore import CustodyRefused

    state = processor_inventory_pilot
    state.local.unlink()
    link, raced = os.link, {}

    def occupied(*args, **kwargs):
        state.local.write_bytes(b"concurrent original must remain unchanged\n")
        raced["snapshot"] = _inventory_snapshot(state.root)
        return link(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(recovery.os, "link", occupied)
        with pytest.raises(CustodyRefused):
            _recover_processors(state, apply=True)
    assert raced and _inventory_snapshot(state.root) == raced["snapshot"]
    _recovery_refused_unchanged(state, apply=True)


@pytest.mark.parametrize("phase", ["preflight", "copy"])
@pytest.mark.parametrize("fault", ["latest", "source", "parent", "proof"])
def test_processor_recovery_refuses_drift_during_actual_reads(processor_inventory_pilot, tmp_path, monkeypatch, phase, fault):
    from airfoilfoam import processor_file_recovery as recovery
    from airfoilfoam.processor_file_restore import CustodyRefused

    state = processor_inventory_pilot
    state.local.unlink()
    target = state.remote.stat()
    read, fstat = os.read, os.fstat
    visits, changed = [], {}

    def drifting_read(descriptor, size):
        info = fstat(descriptor)
        block = read(descriptor, size)
        if block and (info.st_dev, info.st_ino) == (target.st_dev, target.st_ino):
            visits.append(True)
            if len(visits) == (1 if phase == "preflight" else 2):
                if fault in {"latest", "source"}:
                    path = state.case / "processor1" / state.latest / "U" if fault == "latest" else state.remote
                    old, raw = path.stat(), path.read_bytes()
                    path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
                    os.utime(path, ns=(old.st_atime_ns, old.st_mtime_ns))
                elif fault == "parent":
                    moved = tmp_path / "moved-recovery-parent"
                    state.local.parent.rename(moved)
                    changed["moved"] = moved, _inventory_snapshot(moved)
                else:
                    state.frame.proof["receiptSha256"] = "0" * 64
                changed["local"] = _inventory_snapshot(state.root)
                changed["remote"] = _inventory_snapshot(state.frame.directory)
        return block

    with monkeypatch.context() as patch:
        patch.setattr(recovery.os, "read", drifting_read)
        with pytest.raises(CustodyRefused):
            _recover_processors(state, apply=True)
    assert changed, "the fault must run while reading an actual restored member"
    if phase == "copy" and fault == "latest":
        # A late witness change invalidates success even if a complete additive
        # member has already been published. No original is repaired or removed.
        _assert_recovery_additions(state, changed["local"], [state.frame.manifest["files"][0]["path"]])
    else:
        assert _inventory_snapshot(state.root) == changed["local"]
    assert _inventory_snapshot(state.frame.directory) == changed["remote"]
    if "moved" in changed:
        moved, before = changed["moved"]
        assert _inventory_snapshot(moved) == before


@pytest.mark.parametrize("field", ["uid", "gid", "dev"])
def test_processor_recovery_rejects_existing_ownership_and_device_drift(processor_inventory_pilot, monkeypatch, field):
    state = processor_inventory_pilot
    rows = state.frame.manifest["files"]
    (state.root / rows[0]["path"]).unlink()
    target = (state.root / rows[-1]["path"]).stat()
    fstat, seen = os.fstat, []

    def changed_identity(descriptor):
        info = fstat(descriptor)
        if (info.st_dev, info.st_ino) == (target.st_dev, target.st_ino):
            seen.append(True)
            values = {name: getattr(info, name) for name in dir(info) if name.startswith("st_")}
            values["st_" + field] += 1
            return SimpleNamespace(**values)
        return info

    with monkeypatch.context() as patch:
        patch.setattr(os, "fstat", changed_identity)
        _recovery_refused_unchanged(state, apply=True)
    assert seen


def test_processor_recovery_refuses_unsupported_atomic_publication_without_named_fallback(processor_inventory_pilot, monkeypatch):
    from airfoilfoam import processor_file_recovery as recovery

    state = processor_inventory_pilot
    state.local.unlink()
    open_file, tried = os.open, []

    def no_anonymous_file(path, flags, *args, **kwargs):
        if flags & os.O_TMPFILE == os.O_TMPFILE:
            tried.append(True)
            raise OSError("O_TMPFILE unavailable on this filesystem")
        assert not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
        return open_file(path, flags, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(recovery.os, "open", no_anonymous_file)
        assert _recover_processors(state)["missingCount"] == 1
        _recovery_refused_unchanged(state, apply=True)
    assert tried


@pytest.mark.parametrize("apply", [False, True])
def test_processor_recovery_runtime_has_only_additive_file_authority(processor_inventory_pilot, monkeypatch, apply):
    import builtins
    from airfoilfoam import processor_file_recovery as recovery

    state = processor_inventory_pilot
    state.local.unlink()
    before, remote = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
    allowed_parents = {(info.st_dev, info.st_ino) for row in state.frame.manifest["files"]
                       for info in [(state.root / row["path"]).parent.stat()]}
    original_import, original_import_module = builtins.__import__, importlib.import_module
    open_file, link, write = os.open, os.link, os.write
    observed = []

    def runtime_import(name, *args, **kwargs):
        assert not name.startswith(("hz_processor_", "scripts"))
        return original_import(name, *args, **kwargs)

    def runtime_import_module(name, *args, **kwargs):
        assert not name.startswith(("hz_processor_", "scripts"))
        return original_import_module(name, *args, **kwargs)

    def additive_open(path, flags, *args, **kwargs):
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            assert apply and flags & os.O_TMPFILE == os.O_TMPFILE and path == "."
            assert not flags & (os.O_CREAT | os.O_TRUNC | os.O_APPEND)
            parent = os.fstat(kwargs["dir_fd"])
            assert (parent.st_dev, parent.st_ino) in allowed_parents
            observed.append("anonymous-file")
        return open_file(path, flags, *args, **kwargs)

    def additive_link(source, destination, **kwargs):
        assert apply and source.startswith("/proc/self/fd/") and "/" not in destination
        assert kwargs["follow_symlinks"] is True
        info = os.fstat(int(source.rsplit("/", 1)[1]))
        assert stat.S_ISREG(info.st_mode) and info.st_nlink == 0
        parent = os.fstat(kwargs["dst_dir_fd"])
        assert (parent.st_dev, parent.st_ino) in allowed_parents
        observed.append("no-replace-link")
        return link(source, destination, **kwargs)

    def anonymous_write(descriptor, block):
        assert apply and os.fstat(descriptor).st_nlink == 0
        return write(descriptor, block)

    def forbidden(*args, **kwargs):
        pytest.fail("processor recovery cannot create directories, alter originals, clean up or access storage")

    with monkeypatch.context() as patch:
        patch.setattr(builtins, "__import__", runtime_import)
        patch.setattr(importlib, "import_module", runtime_import_module)
        importlib.reload(recovery)
        patch.setattr(os, "open", additive_open)
        patch.setattr(os, "link", additive_link)
        patch.setattr(os, "write", anonymous_write)
        for operation in ("mkdir", "makedirs", "unlink", "remove", "rmdir", "rename", "replace", "truncate", "ftruncate",
                          "chmod", "chown", "symlink", "setxattr", "removexattr"):
            patch.setattr(os, operation, forbidden)
        patch.setattr(shutil, "rmtree", forbidden)
        patch.setattr(native, "EvidenceObjectStore", forbidden)
        result = _recover_processors(state, apply=apply)
    assert result["authorizesCleanup"] is False
    assert observed == (["anonymous-file", "no-replace-link"] if apply else [])
    if apply:
        _assert_recovery_additions(state, before, [state.frame.manifest["files"][0]["path"]])
    else:
        assert _inventory_snapshot(state.root) == before
    assert _inventory_snapshot(state.frame.directory) == remote


def test_processor_recovery_rechecks_streamed_chunks_and_original_file_modes(processor_inventory_pilot, monkeypatch):
    from airfoilfoam import processor_file_restore as custody

    state = processor_inventory_pilot
    state.local.unlink()
    before = _inventory_snapshot(state.root)
    write, sizes = os.write, []

    def small_write(descriptor, block):
        sizes.append(len(block))
        return write(descriptor, block)

    with monkeypatch.context() as patch:
        patch.setattr(custody, "CHUNK", 7)
        patch.setattr(os, "write", small_write)
        result = _recover_processors(state, apply=True)
    assert len(sizes) > 1 and all(0 < size <= 7 for size in sizes)
    assert result["restoredCount"] == 1
    _assert_recovery_additions(state, before, [state.frame.manifest["files"][0]["path"]])
    assert state.verify()["fileCount"] == len(state.frame.manifest["files"])


@pytest.mark.parametrize("processor_inventory_pilot", [{"fields": ("U", "p")}], indirect=True)
def test_processor_recovery_refuses_even_allowed_but_undeclared_field_directories(processor_inventory_pilot):
    state = processor_inventory_pilot
    state.local.unlink()
    (state.local.parent / "uniform").mkdir()
    _recovery_refused_unchanged(state, apply=True)


@pytest.fixture
def terminal_rank_pilot(request, tmp_path, monkeypatch):
    """Signed ordinary sibling cleanup, real canonical archives and fresh reads.

    Extend the signed closed-progressive acceptance path from test_retention.
    Only object transport is fake; archive packing, complete-member readback,
    signed engine requests, native guards, locks and all disk IO remain real.
    These are rejected attempts, never accepted coefficients or solved points.
    """
    from datetime import datetime, timezone
    import runpy
    from airfoilfoam.config import Settings

    deploy = Path(__file__).resolve().parents[1] / "scripts/deploy"
    monkeypatch.syspath_prepend(str(deploy))
    peer = runpy.run_path(str(deploy / "hz-closed-job-engine.py"))
    source = (deploy.parents[1] / "src/airfoilfoam/closed_progressive_retention.py").read_text()
    options = getattr(request, "param", {})
    post_close = options.get("post_close", False)
    job = "97c21d82-2d59-42be-a381-e806a310b501"
    root = tmp_path / "data/jobs" / job
    case = root / "cases/foil"
    preserve = None if post_close else "cases/foil/transient_a2"
    settings = Settings(_env_file=None, data_dir=tmp_path / "data", control_plane_token="synthetic-test-only-isolated-rank-custody-token-0123456789")
    ranks = options.get("ranks", 2)
    client = _FakeStorageClient()
    store = native.EvidenceObjectStore("test-bucket", tmp_path / "canonical-cache", client=client)

    def write(path, raw):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        return path

    def record(path, value):
        return write(path, json.dumps(value, sort_keys=True, separators=(",", ":")).encode())

    lock = write(root / ".execute.lock", b"original terminal lock\n")
    write(root / ".publication.lock", b"original publication lock\n")
    write(root / "failed", b"native terminal marker\n")
    record(root / "request.json", {"execution_id": job})
    terminal_state = "cancelled" if post_close else "failed"
    record(root / "status.json", {"job_id": job, "state": terminal_state, "phase": terminal_state, "active_pids": []})
    record(root / "runtime.json", {"job_id": job, "phase": terminal_state, "process_count": 0, "processes": []})
    proofs, attempts, archives, selected = [], [], [], {}
    fields = ("U", "p", "k")
    for angle in range(2):
        solver = case / f"transient_a{angle}"
        folder = case / f"a{angle}/evidence"
        members = {}
        for time in ("1", "2", "3"):
            for field in fields:
                raw = f"original reconstructed a{angle} t{time} {field}\n".encode()
                write(solver / time / field, raw)
                members[f"time_directories/{time}/{field}"] = raw
        history = b"# Time Cl Cd Cm\n1 0.1 0.02 0\n2 0.2 0.03 0\n"
        write(solver / "postProcessing/forceCoeffs/0/coefficient.dat", history)
        members["openfoam/postProcessing/forceCoeffs/0/coefficient.dat"] = history
        for rank in range(ranks):
            prefix = solver / f"processor{rank}"
            for time in ("0", "1", "1.5", "2", "3"):
                for field in fields:
                    path = write(prefix / time / field,
                                 f"decomposed a{angle} rank{rank} t{time} {field}\n".encode())
                    if time in {"1", "2"}:
                        selected[path.relative_to(root).as_posix()] = path.read_bytes()
            # Unclaimed rank-only t=1.5, zero and latest remain useful state.
            for name in ("constant/polyMesh/points", "constant/polyMesh/faceProcAddressing",
                         "system/controlDict", "postProcessing/forces/0/force.dat",
                         "1/uniform/time", "1/uniform/cumulativeContErr", "1/controlDict",
                         "1/cellProcAddressing", "RESTART/U", "RESTART/p", "-1/U", "-1/p"):
                write(prefix / name, f"preserve a{angle} rank{rank} {name}\n".encode())
        for name in ("0/U", "0/p", "constant/polyMesh/points", "system/controlDict", "log.pimpleFoam"):
            write(solver / name, f"preserve reconstructed a{angle} {name}\n".encode())
        image = write(case / f"a{angle}/images/pressure.png", b"stored contour fixture\n" + bytes([angle]))
        manifest = {"casePath": str(case), "postPath": str(solver), "methodKey": "openfoam.urans",
                    "unsteady": True, "files": [
                        {"path": name, "byteSize": len(raw), "sha256": _sha(raw)}
                        for name, raw in sorted(members.items())],
                    "media": {"instantaneous": {"pressure": f"a{angle}/images/pressure.png"}}}
        if angle == 1:
            # A native excluded-root archive truthfully leaves the claimed
            # global fields local. Each is still authenticated by the manifest.
            manifest["bundleExcludes"] = ["time_directories"]
        manifest_path = record(folder / "evidence_manifest.json", manifest)
        manifest_raw = manifest_path.read_bytes()
        payload = tmp_path / "canonical-payloads" / f"a{angle}"
        write(payload / "evidence_manifest.json", manifest_raw)
        bundled = {name: raw for name, raw in members.items()
                   if angle == 0 or not name.startswith("time_directories/")}
        for name, raw in bundled.items():
            write(payload / name, raw)
        archive = native.create_tar_zst(payload, tmp_path / f"canonical-a{angle}.tar.zst", level=10)
        pointer = store.upload_archive(archive, tmp_path / f"canonical-a{angle}.pointer.json")
        upload = f"terminal-upload-{angle}"
        proof = {"directory": folder.relative_to(root).as_posix(), "manifestSha256": _sha(manifest_raw),
                 "manifestByteSize": len(manifest_raw), "brokeredUploadId": upload,
                 "generation": str(pointer.generation), "receiptHmac": "f" * 64, "regime": "urans",
                 "keepMedia": [{"path": image.relative_to(root).as_posix(), "byteSize": image.stat().st_size,
                                "sha256": _sha(image.read_bytes()), "field": "pressure"}]}
        base = f"a{angle}/evidence"
        artifacts = [{"path": base + "/evidence_manifest.json", "kind": "manifest",
                      "sha256": proof["manifestSha256"], "byte_size": len(manifest_raw)},
                     {"path": base + "/engine_evidence.tar.zst", "kind": "engine_bundle",
                      "sha256": pointer.stored_sha256, "byte_size": pointer.stored_size}]
        proof["catalogSha256"] = _sha("\n".join(sorted(
            f"{item['kind']}\tjobs/{job}/cases/foil/{item['path']}\t{item['byte_size']}\t{item['sha256']}"
            for item in artifacts)).encode())
        authorization = {"jobId": job, "caseSlug": "foil", "evidenceBase": base,
                         "receiptHmac": proof["receiptHmac"], "receipt": {
                             "brokeredUploadId": upload, "remote": {"generation": proof["generation"],
                                 "manifestSha256": proof["manifestSha256"],
                                 "storedSha256": pointer.stored_sha256, "storedByteSize": pointer.stored_size}}}
        record(folder / "brokered_hub_binding.database.json",
               {"schemaVersion": 1, "state": "hub_progressive_custody", "authorization": authorization})
        intent = {"schemaVersion": 1, "kind": "brokered-local-evidence-reclaim-intent", "authorization": authorization,
                  "paths": [], "plannedPathCount": 0, "plannedBytes": 0}
        record(folder / "brokered_local_reclaim.intent.json", intent)
        record(folder / "brokered_local_reclaim.json",
               {"schemaVersion": 1, "state": "complete", "authorization": authorization,
                "bytesDeleted": 0, "deletedPaths": [],
                "intentSha256": _sha(json.dumps(intent, sort_keys=True, separators=(",", ":")).encode())})
        attempts.append({"case_slug": "foil", "aoa_deg": angle, "method_key": "openfoam.urans",
                         "fidelity": "urans_full", "converged": False, "failure_disposition": "hard_solver",
                         "error": "isolated rejected attempt", "images": {
                             "pressure": f"/jobs/{job}/files/{image.relative_to(root).as_posix()}"},
                         "evidence_artifacts": artifacts})
        proofs.append(proof)
        archives.append((proof, pointer, manifest_raw, len(bundled), archive.path))
    record(root / "result.json", {"job_id": job, "state": terminal_state, "polars": [{"points": [], "attempts": attempts}]})
    if not post_close:
        next_solver = root / preserve
        for name in ("1/U", "1/p", "processor0/1/U", "processor0/1/p", "processor1/1/U", "processor1/1/p",
                     "constant/polyMesh/points", "system/controlDict", "postProcessing/forceCoeffs/0/coefficient.dat"):
            write(next_solver / name, f"unique unfinished next solver {name}\n".encode())
    scope = {"keepMedia": True, "preserveSolver": preserve, "nonce": "terminal-signed-fixture", "id": job,
             "helper": _sha(source.encode()), "jobsInode": peer["inode"](root.parent),
             "jobInode": peer["inode"](root), "lockInode": peer["inode"](lock)}

    def readbacks():
        values = []
        for proof, pointer, manifest_raw, count, _ in archives:
            downloads = client.downloads
            assert store.verify_all_manifest_members(pointer, expected_manifest=manifest_raw, fresh_download=True) == count
            assert client.downloads == downloads + 1
            values.append({"brokeredUploadId": proof["brokeredUploadId"], "generation": str(pointer.generation),
                           "storedSha256": pointer.stored_sha256, "storedByteSize": pointer.stored_size,
                           "verifiedAt": datetime.now(timezone.utc).isoformat()})
        return values

    def signed(expected=None, restored=()):
        mode = "proof" if expected is None else "reclaim"
        body = json.dumps({"keepMedia": True, "preserveSolver": preserve, "id": job,
                           "step": 1 if expected is None else 2, "helper": scope["helper"], "mode": mode,
                           "expectedPlan": expected, "manifests": proofs, "readbacks": list(restored)})
        packet = {"body": body, "mac": peer["signature"](settings.control_plane_token, "request", scope["nonce"], body)}
        response = peer["run_engine"]({**scope, "mode": mode, "plan": expected}, packet, source, settings)
        assert response["mac"] == peer["signature"](settings.control_plane_token, "response", scope["nonce"], response["body"])
        return json.loads(response["body"])["result"]

    plan = signed()
    done = signed(plan["plan"], readbacks())
    assert done["state"] == "reclaimed" and signed()["replayed"] is True
    assert all((root / name).read_bytes() == raw for name, raw in selected.items())
    module = importlib.import_module("hz_terminal_rank_scratch")
    return SimpleNamespace(root=root, case=case, preserve=preserve, ordinary_plan=done["plan"],
                           post_close=post_close, lock_identity=scope["lockInode"],
                           proofs=proofs, selected=selected, readbacks=readbacks, module=module, write=write,
                           record=record, signed=signed, archives=archives, client=client, ranks=ranks)


def _terminal_rank_call(state, expected=None, *, readbacks=None, proofs=None, preserve=None, lock_identity=None):
    # The standalone caller owns admission and the same original engine lock.
    # Do not recreate a missing lock or substitute a helper's local authority.
    descriptor = os.open(state.root / ".execute.lock", os.O_RDONLY | os.O_NOFOLLOW)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return state.module.terminal_rank_scratch(
            state.root, state.proofs if proofs is None else proofs,
            state.preserve if preserve is None else preserve, expected,
            lock_identity=state.lock_identity if lock_identity is None else lock_identity,
            readbacks=readbacks,
        )
    finally:
        os.close(descriptor)


def _terminal_rank_refused(state, expected=None, **kwargs):
    from airfoilfoam.retention import JobRetentionRefused

    before = _inventory_snapshot(state.root)
    objects = deepcopy(state.client.objects)
    with pytest.raises((ValueError, OSError, JobRetentionRefused)):
        _terminal_rank_call(state, expected, **kwargs)
    assert _inventory_snapshot(state.root) == before
    assert state.client.objects == objects


def _post_close_call(state, expected=None, *, readbacks=None, proofs=None, ordinary_plan=None,
                     lock_identity=None):
    descriptor = os.open(state.root / ".execute.lock", os.O_RDONLY | os.O_NOFOLLOW)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return state.module.post_close_rank_scratch(
            state.root, state.proofs if proofs is None else proofs,
            ordinary_plan=state.ordinary_plan if ordinary_plan is None else ordinary_plan,
            expected_plan=expected, lock_identity=state.lock_identity if lock_identity is None else lock_identity,
            readbacks=readbacks,
        )
    finally:
        os.close(descriptor)


def _post_close_refused(state, expected=None, **kwargs):
    from airfoilfoam.retention import JobRetentionRefused

    before = _inventory_snapshot(state.root)
    objects = deepcopy(state.client.objects)
    with pytest.raises((ValueError, OSError, JobRetentionRefused)):
        _post_close_call(state, expected, **kwargs)
    assert _inventory_snapshot(state.root) == before
    assert state.client.objects == objects


def _rank_scratch_call(state, expected=None, **kwargs):
    call = _post_close_call if state.post_close else _terminal_rank_call
    return call(state, expected, **kwargs)


def _rank_scratch_refused(state, expected=None, **kwargs):
    refused = _post_close_refused if state.post_close else _terminal_rank_refused
    return refused(state, expected, **kwargs)


def _assert_terminal_rank_effect(state, before, removed):
    after = _inventory_snapshot(state.root)
    assert set(before) - set(after) == set(removed)
    parents = {PurePosixPath(name).parent.as_posix() for name in removed} | {"."}
    for name in set(before) & set(after):
        original, original_bytes = before[name]
        current, current_bytes = after[name]
        assert current_bytes == original_bytes, name
        if stat.S_ISDIR(original[2]) and name in parents:
            assert current[:6] == original[:6], name
        else:
            assert current == original, name
    added = set(after) - set(before)
    assert added == (state.module._POST_MARKERS if state.post_close else state.module._MARKERS)
    assert all(stat.S_ISREG(after[name][0][2]) for name in added)


def test_terminal_rank_scratch_signed_custody_releases_exact_old_fields_and_replays(terminal_rank_pilot):
    state = terminal_rank_pilot
    before = _inventory_snapshot(state.root)
    objects = deepcopy(state.client.objects)
    transfers = state.client.upload_attempts, state.client.downloads
    allocated = sum((state.root / name).stat().st_blocks * 512 for name in state.selected)
    first = _terminal_rank_call(state)
    assert first["status"] == first["state"] == "planned" and first["replayed"] is False
    assert first["files"] == first["remainingFiles"] == len(state.selected)
    assert first["bytes"] == sum(map(len, state.selected.values()))
    assert first["plannedAllocatedBytes"] == allocated
    assert len(first["plan"]) == 64 and set(first["plan"]) <= set("0123456789abcdef")
    assert first["workingPaths"] == sorted(state.selected)
    assert first["workingPathsSha256"] == _sha(json.dumps(sorted(state.selected), separators=(",", ":")).encode())
    assert first["rankScratchPaths"] == sorted({
        PurePosixPath(name).parent.parent.as_posix() + "/" for name in state.selected})
    assert _terminal_rank_call(state) == first
    assert _inventory_snapshot(state.root) == before
    assert (state.client.upload_attempts, state.client.downloads) == transfers
    assert len(json.dumps(first).encode()) < 2 * 1024**2
    assert len(state.selected) == 24
    # One family is authenticated by the original archive; a1 instead retains
    # a complete global reconstruction. Rank-only t=1.5 has neither proof.
    assert not (state.case / "transient_a0/1/U").exists()
    assert (state.case / "transient_a1/2/U").is_file()
    restored = state.readbacks()
    result = _terminal_rank_call(state, first["plan"], readbacks=restored)
    assert result["plan"] == first["plan"]
    assert result["status"] == result["state"] == "reclaimed" and result["remainingFiles"] == 0
    assert result["files"] == first["files"] and result["bytes"] == first["bytes"]
    assert result["plannedAllocatedBytes"] == result["unlinkedAllocatedBytesThisRun"] == allocated
    _assert_terminal_rank_effect(state, before, state.selected)
    assert state.client.objects == objects
    after = _inventory_snapshot(state.root)
    assert _terminal_rank_call(state)["plan"] == first["plan"]
    replay = _terminal_rank_call(state, first["plan"], readbacks=state.readbacks())
    assert replay["plan"] == first["plan"] and replay["replayed"] is True and replay["remainingFiles"] == 0
    assert _inventory_snapshot(state.root) == after
    # New markers must remain compatible with existing recovery/retention readers.
    assert state.signed()["replayed"] is True


@pytest.mark.parametrize("terminal_rank_pilot", [{"post_close": True}], indirect=True)
def test_post_close_rank_scratch_releases_old_fields_after_ordinary_plan_and_replays(terminal_rank_pilot):
    state = terminal_rank_pilot
    before = _inventory_snapshot(state.root)
    ordinary_markers = {
        name: (state.root / name).read_bytes()
        for name in ("closed_progressive_duplicate_files.intent.json",
                     "closed_progressive_duplicate_files.complete.json")
    }
    preview = _post_close_call(state)
    assert preview["status"] == preview["state"] == "planned"
    assert preview["ordinaryPlanSha256"] == state.ordinary_plan
    assert "preservedSolver" not in preview
    assert preview["files"] == preview["remainingFiles"] == len(state.selected)
    assert preview["workingPaths"] == sorted(state.selected)
    assert preview["version"] == 2
    assert not (state.root / state.module._POST_INTENT).exists()
    assert all((state.root / name).is_file() for name in state.selected)
    for name, raw in ordinary_markers.items():
        assert (state.root / name).read_bytes() == raw

    result = _post_close_call(state, preview["plan"], readbacks=state.readbacks())
    assert result["status"] == result["state"] == "reclaimed"
    assert result["ordinaryPlanSha256"] == state.ordinary_plan
    assert "preservedSolver" not in result
    assert result["remainingFiles"] == 0
    assert not any((state.root / name).exists() for name in state.selected)
    assert all((state.root / name).read_bytes() == raw for name, raw in ordinary_markers.items())
    assert (state.root / state.module._POST_INTENT).is_file()
    assert (state.root / state.module._POST_DONE).is_file()
    assert (state.root / state.module._POST_JOURNAL).is_file()
    journal = (state.root / state.module._POST_JOURNAL).read_bytes()
    assert journal[:36] == state.module._POST_JOURNAL_TAG + bytes.fromhex(preview["plan"])
    assert not (state.root / state.module._INTENT).exists()
    assert not (state.root / state.module._DONE).exists()
    assert not (state.root / state.module._JOURNAL).exists()
    _assert_terminal_rank_effect(state, before, state.selected)

    after = _inventory_snapshot(state.root)
    replay = _post_close_call(state, preview["plan"], readbacks=state.readbacks())
    assert replay["replayed"] is True and replay["remainingFiles"] == 0
    assert replay["ordinaryPlanSha256"] == state.ordinary_plan
    assert _inventory_snapshot(state.root) == after
    assert set(before) - set(after) == set(state.selected)
    assert state.signed()["replayed"] is True


@pytest.mark.parametrize("terminal_rank_pilot", [{"post_close": True}], indirect=True)
def test_post_close_rank_scratch_keeps_an_only_latest_rank_scratch(terminal_rank_pilot):
    state = terminal_rank_pilot
    for angle in range(2):
        for rank in range(state.ranks):
            for time in ("1", "1.5", "2"):
                shutil.rmtree(state.case / f"transient_a{angle}/processor{rank}/{time}")
    before = _inventory_snapshot(state.root)
    preview = _post_close_call(state)
    assert preview["files"] == preview["bytes"] == 0
    assert preview["remainingFiles"] == 0
    assert preview["workingPaths"] == []
    assert (state.case / "transient_a0/3/U").is_file()
    assert (state.case / "transient_a0/processor0/3/U").is_file()
    result = _post_close_call(state, preview["plan"], readbacks=state.readbacks())
    assert result["state"] == "reclaimed" and result["remainingFiles"] == 0
    _assert_terminal_rank_effect(state, before, ())
    assert (state.root / state.module._POST_JOURNAL).read_bytes() == (
        state.module._POST_JOURNAL_TAG + bytes.fromhex(preview["plan"]))
    assert (state.case / "transient_a0/3/U").is_file()
    assert (state.case / "transient_a0/processor0/3/U").is_file()
    after = _inventory_snapshot(state.root)
    replay = _post_close_call(state, preview["plan"], readbacks=state.readbacks())
    assert replay["replayed"] is True and replay["files"] == replay["remainingFiles"] == 0
    assert _inventory_snapshot(state.root) == after


@pytest.mark.parametrize("terminal_rank_pilot", [{"post_close": True}], indirect=True)
@pytest.mark.parametrize("field", ["plan", "files"])
def test_post_close_rank_scratch_refuses_an_altered_completed_ordinary_marker(terminal_rank_pilot, field):
    state = terminal_rank_pilot
    # This fixture has already completed the ordinary no-preserved-solver plan.
    # Altering either authenticated marker field must leave rank scratch intact.
    path = state.root / "closed_progressive_duplicate_files.complete.json"
    value = json.loads(path.read_bytes())
    value[field] = "0" * 64 if field == "plan" else value[field] + 1
    state.record(path, value)
    _post_close_refused(state)


@pytest.mark.parametrize("terminal_rank_pilot", [{}, {"post_close": True}], indirect=True,
                         ids=["sibling", "post-close"])
def test_terminal_rank_scratch_requires_the_exact_preview_plan(terminal_rank_pilot):
    state = terminal_rank_pilot
    preview = _rank_scratch_call(state)
    restored = state.readbacks()
    for expected in (True, 1, "", "0" * 64, preview["plan"].upper(), "../" + preview["plan"]):
        _rank_scratch_refused(state, expected, readbacks=restored)
    assert _rank_scratch_call(state)["plan"] == preview["plan"]


@pytest.mark.parametrize("terminal_rank_pilot", [{"ranks": 16}], indirect=True)
def test_terminal_rank_scratch_large_selection_keeps_exact_sql_projection_in_bounded_frame(terminal_rank_pilot):
    state = terminal_rank_pilot
    before = _inventory_snapshot(state.root)
    preview = _terminal_rank_call(state)
    assert len(state.selected) == 192
    assert "workingPaths" not in preview
    assert preview["workingPathsSha256"] == _sha(json.dumps(sorted(state.selected), separators=(",", ":")).encode())
    assert preview["rankScratchPaths"] == sorted({
        PurePosixPath(name).parent.parent.as_posix() + "/" for name in state.selected})
    assert len(json.dumps(preview).encode()) < 2 * 1024**2
    result = _terminal_rank_call(state, preview["plan"], readbacks=state.readbacks())
    assert result["plan"] == preview["plan"] and "workingPaths" not in result
    assert result["rankScratchPaths"] == preview["rankScratchPaths"]
    assert result["workingPathsSha256"] == preview["workingPathsSha256"]
    assert len(json.dumps(result).encode()) < 2 * 1024**2
    _assert_terminal_rank_effect(state, before, state.selected)


@pytest.mark.parametrize("terminal_rank_pilot", [{}, {"post_close": True}], indirect=True,
                         ids=["sibling", "post-close"])
@pytest.mark.parametrize("fault", ["missing", "empty", "last-missing", "duplicate", "foreign-upload",
                                  "generation", "hash", "size", "boolean-size", "stale", "future", "timestamp"])
def test_terminal_rank_scratch_requires_exhaustive_fresh_exact_canonical_readback(terminal_rank_pilot, fault):
    from datetime import datetime, timedelta, timezone

    state = terminal_rank_pilot
    plan = _rank_scratch_call(state)
    restored = state.readbacks()
    if fault == "missing":
        restored = None
    elif fault == "empty":
        restored = []
    elif fault == "last-missing":
        restored.pop()
    elif fault == "duplicate":
        restored[-1] = deepcopy(restored[0])
    elif fault == "foreign-upload":
        restored[-1]["brokeredUploadId"] = "foreign-upload"
    elif fault == "generation":
        restored[-1]["generation"] = str(int(restored[-1]["generation"]) + 1)
    elif fault == "hash":
        restored[-1]["storedSha256"] = "0" * 64
    elif fault == "size":
        restored[-1]["storedByteSize"] += 1
    elif fault == "boolean-size":
        restored[-1]["storedByteSize"] = True
    elif fault in {"stale", "future"}:
        delta = timedelta(hours=-1 if fault == "stale" else 1)
        restored[-1]["verifiedAt"] = (datetime.now(timezone.utc) + delta).isoformat()
    else:
        restored[-1]["verifiedAt"] = "untrusted timestamp"
    _rank_scratch_refused(state, plan["plan"], readbacks=restored)


@pytest.mark.parametrize("fault", ["missing-intent", "missing-complete", "wrong-plan", "wrong-count",
                                  "running", "active-process", "partial-result", "lock-inode",
                                  "missing-manifest", "changed-manifest", "foreign-custody", "missing-custody"])
def test_terminal_rank_scratch_requires_original_complete_native_owner(terminal_rank_pilot, fault):
    state = terminal_rank_pilot
    kwargs = {}
    if fault in {"missing-intent", "missing-complete"}:
        suffix = fault.removeprefix("missing-")
        (state.root / f"closed_progressive_sibling_files.{suffix}.json").unlink()
    elif fault in {"wrong-plan", "wrong-count"}:
        path = state.root / "closed_progressive_sibling_files.complete.json"
        value = json.loads(path.read_bytes())
        value["plan" if fault == "wrong-plan" else "files"] = "0" * 64 if fault == "wrong-plan" else value["files"] + 1
        state.record(path, value)
    elif fault in {"running", "active-process", "partial-result"}:
        name = {"running": "status.json", "active-process": "runtime.json", "partial-result": "result.json"}[fault]
        path = state.root / name
        value = json.loads(path.read_bytes())
        value.update({"state": "running", "phase": "running"} if fault == "running" else
                     {"process_count": 1, "processes": [12345]} if fault == "active-process" else {"partial": True})
        state.record(path, value)
    elif fault == "lock-inode":
        kwargs["lock_identity"] = [state.lock_identity[0], state.lock_identity[1] + 1]
    else:
        folder = state.root / state.proofs[-1]["directory"]
        path = folder / ("evidence_manifest.json" if "manifest" in fault else "brokered_hub_binding.database.json")
        if fault.startswith("missing-"):
            path.unlink()
        elif fault == "changed-manifest":
            value = json.loads(path.read_bytes())
            value["postPath"] = str(state.root / state.preserve)
            state.record(path, value)
        else:
            value = json.loads(path.read_bytes())
            value["authorization"]["receipt"]["remote"]["generation"] = "999999"
            state.record(path, value)
    _terminal_rank_refused(state, **kwargs)


@pytest.mark.parametrize("name", ["request.json", "status.json", "runtime.json", "result.json"])
def test_terminal_rank_scratch_plan_pins_even_still_terminal_native_guard_changes(terminal_rank_pilot, name):
    state = terminal_rank_pilot
    preview = _terminal_rank_call(state)
    path = state.root / name
    value = json.loads(path.read_bytes())
    # This leaves all terminal/owner/physical facts valid. Only an exact guard
    # pin, rather than a second eligibility check, can reject the stale plan.
    value["fixture_note"] = "native record changed after the signed preview"
    state.record(path, value)
    _terminal_rank_refused(state, preview["plan"], readbacks=state.readbacks())


@pytest.mark.parametrize("fault", ["rans", "historical", "duplicate", "missing", "reordered-foreign", "preserved-source"])
def test_terminal_rank_scratch_cannot_widen_signed_ordinary_urans_family(terminal_rank_pilot, fault):
    state = terminal_rank_pilot
    proofs = deepcopy(state.proofs)
    if fault == "rans":
        proofs[-1]["regime"] = "rans"
    elif fault == "historical":
        proofs[-1]["historicalRaw"] = {"generation": proofs[-1]["generation"]}
    elif fault == "duplicate":
        proofs[-1] = deepcopy(proofs[0])
    elif fault == "missing":
        proofs.pop()
    elif fault == "reordered-foreign":
        proofs.reverse()
        proofs[-1]["directory"] = "cases/foreign/a0/evidence"
    else:
        proofs[-1]["directory"] = "cases/foil/a2/evidence"
    _terminal_rank_refused(state, proofs=proofs)


@pytest.mark.parametrize("fault", ["accepted", "rans", "mean_images", "video", "images", "processorRegistered", "closedProcessorFileRead"])
def test_terminal_rank_scratch_refuses_mixed_native_point_and_registered_reader_families(terminal_rank_pilot, fault):
    state = terminal_rank_pilot
    result_path = state.root / "result.json"
    result = json.loads(result_path.read_bytes())
    last = result["polars"][0]["attempts"][-1]
    if fault == "accepted":
        last["converged"] = True
    elif fault == "rans":
        last["method_key"] = "openfoam.rans"
    elif fault in ("mean_images", "video"):
        last[fault] = dict(last["images"])
    elif fault == "images":
        last["images"] = {}
    else:
        last["metadata"] = {fault: {"source": "registered-fixture"}}
    state.record(result_path, result)
    _terminal_rank_refused(state)


def test_terminal_rank_scratch_never_opens_the_preserved_next_solver(terminal_rank_pilot, monkeypatch):
    state = terminal_rank_pilot
    next_solver = state.root / state.preserve
    before = _inventory_snapshot(state.root)
    restored = state.readbacks()
    opened = os.open

    def exclude_next(name, flags, *args, **kwargs):
        path = Path(os.fsdecode(name))
        if not path.is_absolute():
            parent = (Path(os.readlink(f"/proc/self/fd/{kwargs['dir_fd']}"))
                      if kwargs.get("dir_fd") is not None else Path.cwd())
            path = parent / path
        assert not path.is_relative_to(next_solver), "preserved solver is outside even read-only scratch scope"
        return opened(name, flags, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", exclude_next)
        plan = _terminal_rank_call(state)
        result = _terminal_rank_call(state, plan["plan"], readbacks=restored)
    assert result["plan"] == plan["plan"]
    _assert_terminal_rank_effect(state, before, state.selected)


@pytest.mark.parametrize("fault", ["target-missing", "target-symlink", "target-hardlink", "rank-symlink",
                                  "solver-symlink", "manifest-symlink", "manifest-hardlink", "intent-symlink",
                                  "complete-hardlink", "rank-alias", "time-alias", "global-time-alias",
                                  "latest-rank-U", "latest-global-p", "global-proof-U", "global-proof-p"])
def test_terminal_rank_scratch_refuses_missing_or_aliased_testimony_before_removal(terminal_rank_pilot, tmp_path, fault):
    state = terminal_rank_pilot
    plan = _terminal_rank_call(state)
    last_solver = state.case / "transient_a1"
    last = state.root / sorted(state.selected)[-1]
    if fault == "target-missing":
        last.unlink()
    elif fault in {"target-symlink", "manifest-symlink", "intent-symlink"}:
        path = (last if fault == "target-symlink" else
                state.root / state.proofs[-1]["directory"] / "evidence_manifest.json" if fault == "manifest-symlink" else
                state.root / "closed_progressive_sibling_files.intent.json")
        other = state.write(tmp_path / "outside-testimony", path.read_bytes())
        path.unlink()
        path.symlink_to(other)
    elif fault in {"target-hardlink", "manifest-hardlink", "complete-hardlink"}:
        path = (last if fault == "target-hardlink" else
                state.root / state.proofs[-1]["directory"] / "evidence_manifest.json" if fault == "manifest-hardlink" else
                state.root / "closed_progressive_sibling_files.complete.json")
        os.link(path, tmp_path / "outside-alias")
    elif fault in {"rank-symlink", "solver-symlink"}:
        path = last_solver / "processor1" if fault == "rank-symlink" else last_solver
        other = tmp_path / "outside-tree"
        path.rename(other)
        path.symlink_to(other, target_is_directory=True)
    elif fault == "rank-alias":
        shutil.copytree(last_solver / "processor1", last_solver / "processor01")
    elif fault in {"time-alias", "global-time-alias"}:
        prefix = last_solver / "processor1" if fault == "time-alias" else last_solver
        shutil.copytree(prefix / "2", prefix / "2.0")
    else:
        path = {"latest-rank-U": last_solver / "processor1/3/U",
                "latest-global-p": last_solver / "3/p", "global-proof-U": last_solver / "2/U",
                "global-proof-p": last_solver / "2/p"}[fault]
        path.unlink()
    outside = _inventory_snapshot(tmp_path / "outside-tree") if fault in {"rank-symlink", "solver-symlink"} else None
    _terminal_rank_refused(state, plan["plan"], readbacks=state.readbacks())
    if outside is not None:
        assert _inventory_snapshot(tmp_path / "outside-tree") == outside


@pytest.mark.parametrize("where", ["last-target", "last-manifest", "ordinary-complete", "latest-rank-U",
                                  "latest-global-p", "global-reconstruction"])
@pytest.mark.parametrize("fault", ["changed-bytes", "same-bytes-new-inode"])
def test_terminal_rank_scratch_catches_races_during_real_testimony_reads(terminal_rank_pilot, monkeypatch, tmp_path, where, fault):
    from airfoilfoam.retention import JobRetentionRefused

    state = terminal_rank_pilot
    plan = _terminal_rank_call(state)
    restored = state.readbacks()
    solver = state.case / "transient_a1"
    path = {"last-target": state.root / sorted(state.selected)[-1],
            "last-manifest": state.root / state.proofs[-1]["directory"] / "evidence_manifest.json",
            "ordinary-complete": state.root / "closed_progressive_sibling_files.complete.json",
            "latest-rank-U": solver / "processor1/3/U", "latest-global-p": solver / "3/p",
            "global-reconstruction": solver / "2/U"}[where]
    original = path.read_bytes()
    identity = path.stat().st_dev, path.stat().st_ino
    read, injected = os.read, []

    def race(descriptor, size):
        raw = read(descriptor, size)
        info = os.fstat(descriptor)
        if raw and not injected and (info.st_dev, info.st_ino) == identity:
            injected.append(path)
            if fault == "changed-bytes":
                path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
            else:
                replacement = state.write(tmp_path / "replacement-testimony", original)
                os.replace(replacement, path)
        return raw

    with monkeypatch.context() as patch:
        patch.setattr(os, "read", race)
        with pytest.raises((ValueError, OSError, JobRetentionRefused)):
            _terminal_rank_call(state, plan["plan"], readbacks=restored)
    assert injected == [path], "exercise an actual testimony read, not an earlier unrelated refusal"
    assert all((state.root / name).is_file() for name in state.selected)
    for name, raw in state.selected.items():
        if state.root / name != path:
            assert (state.root / name).read_bytes() == raw
    assert not any(name.name.endswith(".complete.json")
                   for name in state.root.glob("*rank*.json"))


@pytest.mark.parametrize("where", ["manifest", "ordinary-complete", "latest-rank-U", "registered-reader"])
@pytest.mark.parametrize("when", ["leaf-read", "write-ahead-fsync"])
def test_terminal_rank_scratch_rechecks_protected_testimony_after_final_leaf_read(terminal_rank_pilot, monkeypatch, where, when):
    from airfoilfoam.retention import JobRetentionRefused

    state = terminal_rank_pilot
    preview = _terminal_rank_call(state)
    restored = state.readbacks()
    first = state.root / sorted(state.selected)[0]
    identity = first.stat().st_dev, first.stat().st_ino
    guard = {"manifest": state.root / state.proofs[-1]["directory"] / "evidence_manifest.json",
             "ordinary-complete": state.root / "closed_progressive_sibling_files.complete.json",
             "latest-rank-U": state.case / "transient_a1/processor1/3/U",
             "registered-reader": state.root / "status.json"}[where]
    read, fsync, visits, injected = os.read, os.fsync, [], []

    def change_guard():
        assert not injected
        injected.append(guard)
        if where == "registered-reader":
            value = json.loads(guard.read_bytes())
            value["processorRegistered"] = True
            state.record(guard, value)
        else:
            original = guard.read_bytes()
            guard.write_bytes(bytes([original[0] ^ 1]) + original[1:])

    def final_read(descriptor, size):
        raw = read(descriptor, size)
        info = os.fstat(descriptor)
        if raw and (info.st_dev, info.st_ino) == identity:
            visits.append(descriptor)
            # First read: complete whole-job preflight. Second: the actual
            # leaf's final hash, after the before-remove guard check.
            if when == "leaf-read" and len(visits) == 2:
                change_guard()
        return raw

    def flushed(descriptor):
        result = fsync(descriptor)
        if when == "write-ahead-fsync" and not injected:
            path = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
            if path == state.root / state.module._JOURNAL and os.fstat(descriptor).st_size > state.module._HEADER:
                change_guard()
        return result

    with monkeypatch.context() as patch:
        patch.setattr(os, "read", final_read)
        patch.setattr(os, "fsync", flushed)
        with pytest.raises((ValueError, OSError, JobRetentionRefused)):
            _terminal_rank_call(state, preview["plan"], readbacks=restored)
    assert len(visits) >= 2 and injected == [guard], "reach the real final target read or durable write-ahead"
    assert all((state.root / name).is_file() and (state.root / name).read_bytes() == raw
               for name, raw in state.selected.items()), "a changed protected proof must stop the first unlink"
    assert not (state.root / state.module._DONE).exists()


def _interrupted_terminal_rank(state, monkeypatch, when):
    from airfoilfoam.retention import JobRetentionRefused

    plan = _rank_scratch_call(state)
    restored = state.readbacks()
    before = _inventory_snapshot(state.root)
    real_unlink, attempted, removed = os.unlink, [], []
    real_publish, publications = state.module._publish, []
    journal_name = state.module._POST_JOURNAL if state.post_close else state.module._JOURNAL
    done_name = state.module._POST_DONE if state.post_close else state.module._DONE

    def interrupt_publication(descriptor, name, *args, **kwargs):
        created = real_publish(descriptor, name, *args, **kwargs)
        if created and ((when == "after-journal" and name == journal_name)
                        or (when == "after-completion" and name == done_name)):
            publications.append(name)
            raise OSError("isolated lost worker after durable scratch publication")
        return created

    def interrupt(name, *args, **kwargs):
        path = Path(os.fsdecode(name))
        if kwargs.get("dir_fd") is not None:
            path = Path(os.readlink(f"/proc/self/fd/{kwargs['dir_fd']}")) / path
        relative = path.relative_to(state.root).as_posix() if path.is_relative_to(state.root) else None
        if relative not in state.selected:
            return real_unlink(name, *args, **kwargs)
        attempted.append(relative)
        # A durable intent must precede the very first real leaf removal.
        added = set(_inventory_snapshot(state.root)) - set(before)
        assert any(item.endswith(".intent.json") for item in added)
        assert not any(item.endswith(".complete.json") for item in added)
        if when == "before-first" or when == "before-second" and len(attempted) == 2:
            raise OSError("isolated interrupted terminal scratch release")
        result = real_unlink(name, *args, **kwargs)
        removed.append(relative)
        if when == "after-first":
            raise OSError("isolated lost worker after real unlink")
        return result

    with monkeypatch.context() as patch:
        patch.setattr(os, "unlink", interrupt)
        patch.setattr(state.module, "_publish", interrupt_publication)
        with pytest.raises((ValueError, OSError, JobRetentionRefused)):
            _rank_scratch_call(state, plan["plan"], readbacks=restored)
    assert len(attempted) == {"before-first": 1, "before-second": 2, "after-first": 1,
                              "after-journal": 0, "after-completion": len(state.selected)}[when]
    assert len(removed) == {"before-first": 0, "before-second": 1, "after-first": 1,
                            "after-journal": 0, "after-completion": len(state.selected)}[when]
    assert publications == ([journal_name] if when == "after-journal" else
                            [done_name] if when == "after-completion" else [])
    partial = _inventory_snapshot(state.root)
    assert set(before) - set(partial) == set(removed)
    for name in set(before) & set(partial):
        if stat.S_ISREG(before[name][0][2]):
            assert before[name] == partial[name], name
    return plan, before, removed


@pytest.mark.parametrize("terminal_rank_pilot", [{}, {"post_close": True}], indirect=True,
                         ids=["sibling", "post-close"])
@pytest.mark.parametrize("when", ["before-first", "before-second", "after-first", "after-journal", "after-completion"])
def test_terminal_rank_scratch_interruption_requires_original_intent_and_fresh_replay(terminal_rank_pilot, monkeypatch, when):
    state = terminal_rank_pilot
    plan, before, _ = _interrupted_terminal_rank(state, monkeypatch, when)
    _rank_scratch_refused(state, plan["plan"], readbacks=None)
    _rank_scratch_refused(state, "0" * 64, readbacks=state.readbacks())
    result = _rank_scratch_call(state, plan["plan"], readbacks=state.readbacks())
    assert result["plan"] == plan["plan"]
    assert result["state"] == "reclaimed" and result["replayed"] is True
    assert result["remainingFiles"] == 0 and result["files"] == len(state.selected)
    _assert_terminal_rank_effect(state, before, state.selected)
    after = _inventory_snapshot(state.root)
    assert _rank_scratch_call(state, plan["plan"], readbacks=state.readbacks())["plan"] == plan["plan"]
    assert _inventory_snapshot(state.root) == after


@pytest.mark.parametrize("terminal_rank_pilot", [{}, {"post_close": True}], indirect=True,
                         ids=["sibling", "post-close"])
@pytest.mark.parametrize("fault", ["rehashed-intent", "noncanonical-intent", "torn-journal", "reappeared",
                                  "remaining-bytes", "manifest", "missing-journal", "crossed-journal",
                                  "journal-suffix", "journal-name-bound", "journal-tag"])
def test_terminal_rank_scratch_interrupted_replay_cannot_absorb_changed_or_unowned_state(terminal_rank_pilot, monkeypatch, fault):
    state = terminal_rank_pilot
    preview, before, removed = _interrupted_terminal_rank(state, monkeypatch, "before-second")
    expected = preview["plan"]
    intent_name = state.module._POST_INTENT if state.post_close else state.module._INTENT
    journal_name = state.module._POST_JOURNAL if state.post_close else state.module._JOURNAL
    done_name = state.module._POST_DONE if state.post_close else state.module._DONE
    if fault == "rehashed-intent":
        path = state.root / intent_name
        value = json.loads(path.read_bytes())
        value["payload"]["files"][-1]["sha256"] = "0" * 64
        expected = value["plan"] = _sha(json.dumps(value["payload"], sort_keys=True, separators=(",", ":")).encode())
        state.record(path, value)
    elif fault == "noncanonical-intent":
        path = state.root / intent_name
        path.write_bytes(path.read_bytes() + b"\n")
    elif fault == "torn-journal":
        path = state.root / journal_name
        path.write_bytes(path.read_bytes()[:-1])
    elif fault == "missing-journal":
        (state.root / journal_name).unlink()
    elif fault in {"crossed-journal", "journal-suffix", "journal-name-bound"}:
        if fault == "crossed-journal":
            destination = state.module._JOURNAL if state.post_close else state.module._POST_JOURNAL
        elif fault == "journal-suffix":
            destination = journal_name.removesuffix(".bin") + ".json"
        else:
            destination = journal_name.removesuffix(".bin") + "." + "x" * (254 - len(journal_name)) + ".bin"
            assert len(destination) == 255
        (state.root / journal_name).rename(state.root / destination)
    elif fault == "journal-tag":
        path = state.root / journal_name
        other_tag = b"HTS1" if state.post_close else state.module._POST_JOURNAL_TAG
        path.write_bytes(other_tag + path.read_bytes()[4:])
    elif fault == "reappeared":
        state.write(state.root / removed[0], state.selected[removed[0]])
    else:
        path = (state.root / sorted(state.selected)[-1] if fault == "remaining-bytes" else
                state.root / state.proofs[-1]["directory"] / "evidence_manifest.json")
        raw = path.read_bytes()
        path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
    _rank_scratch_refused(state, expected, readbacks=state.readbacks())
    assert not (state.root / done_name).exists()
    assert set(before) - set(_inventory_snapshot(state.root)) == (set() if fault == "reappeared" else set(removed))


@pytest.fixture
def processor_release_pilot(processor_inventory_pilot):
    """Extend the real native custody journey; authority belongs to its caller.

    The in-memory intent owner below stands in for the later sweeper transaction,
    never a production grant. Record each beforeRemove before allowing unlink so
    replay can distinguish interrupted owned absence from unexplained loss.
    Existing native fixtures hold both original locks throughout this test.
    """
    from airfoilfoam import processor_file_release as release

    state = processor_inventory_pilot
    state.release = release
    state.intent = release.prepare_processor_file_release(
        state.root, state.frame, pins=state.pins, authority_sha256="d" * 64, reader_sha256="e" * 64,
    )
    state.intent_sha256 = release.processor_release_intent_sha256(release.processor_release_intent_bytes(state.intent))
    state.owns_release = True
    state.owned_absence = set()
    state.release_checks = []

    def authorize(check):
        state.release_checks.append(check)
        assert type(check) is release.ProcessorReleaseCheck
        assert check.phase in {"preflight", "beforeRemove", "afterRemove", "complete"}
        assert check.intent_sha256 == state.intent_sha256
        assert check.authority_sha256 == "d" * 64 and check.reader_sha256 == "e" * 64
        if not state.owns_release or not set(check.missing_paths) <= state.owned_absence:
            return False
        if check.phase == "beforeRemove":
            assert check.path in state.pilot.members
            state.owned_absence.add(check.path)
        return True

    state.authorize_release = authorize
    return state


def _release_processors(state, *, apply=True, **kwargs):
    arguments = dict(intent=state.intent, intent_sha256=state.intent_sha256,
                     authorize=state.authorize_release, apply=apply)
    arguments.update(kwargs)
    if type(arguments["intent"]) is dict:
        arguments["intent"] = state.release.processor_release_intent_bytes(arguments["intent"])
    return state.release.release_processor_files(state.root, state.frame, **arguments)


def _release_refused_unchanged(state, **kwargs):
    from airfoilfoam.processor_file_restore import CustodyRefused

    before, remote = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
    with pytest.raises(CustodyRefused):
        _release_processors(state, **kwargs)
    assert _inventory_snapshot(state.root) == before
    assert _inventory_snapshot(state.frame.directory) == remote


def _assert_processor_release_leaves(state, before, removed):
    after = _inventory_snapshot(state.root)
    parents = {str(PurePosixPath(name).parent) for name in removed}
    assert set(before) - set(after) == set(removed)
    assert not set(after) - set(before)
    for name in after:
        if name in parents:
            assert stat.S_ISDIR(after[name][0][2])
            assert after[name][0][:6] == before[name][0][:6]
        else:
            assert after[name] == before[name], name


@pytest.mark.parametrize("processor_inventory_pilot", [
    {},
    {"ranks": 4, "times": tuple(f"0.{index:02d}" for index in range(1, 25)), "latest": "0.370370914799"},
    {"ranks": 16, "times": ("1e-1",), "fields": ("U", "p")},
], indirect=True)
def test_processor_release_real_native_journey_preserves_results_and_restores_every_member(processor_release_pilot):
    state = processor_release_pilot
    before, remote = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
    manifest = state.frame.manifest
    rows = manifest["files"]
    assert state.intent["inventorySha256"] == state.verify()["inventorySha256"]
    # Exact compact request survives JSONB/canonical ordering, including BOTH
    # generation pins. Preparation and dry-run never remove or register a file.
    from airfoilfoam.processor_file_probe import _compact

    assert state.intent["pinsJson"] == _compact(state.pins).decode()
    assert json.loads(state.intent["pinsJson"])["proofGeneration"] == state.pins["proofGeneration"]
    assert state.intent["proof"]["authorizesRegistration"] is False
    assert state.intent["proof"]["authorizesCleanup"] is False
    assert state.intent["manifest"] == manifest
    canonical = state.release.processor_release_intent_bytes(json.loads(json.dumps(state.intent, sort_keys=True)))
    assert state.release.processor_release_intent_sha256(canonical) == state.intent_sha256
    preview = _release_processors(state, apply=False)
    assert preview["verified"] is True and preview["applied"] is False
    assert preview["removedCount"] == preview["removedBytes"] == preview["removedAllocatedBytes"] == 0
    assert [check.phase for check in state.release_checks] == ["preflight", "complete"]
    assert _inventory_snapshot(state.root) == before
    assert _inventory_snapshot(state.frame.directory) == remote

    released = _release_processors(state)
    assert released == {
        "version": 1, "verified": True, "applied": True, "intentSha256": state.intent_sha256,
        "casePath": state.source["casePath"], "scopeSha256": state.pins["scopeSha256"],
        "receiptSha256": state.pins["receiptSha256"], "fileCount": len(rows),
        "byteSize": sum(row["byteSize"] for row in rows), "missingCount": 0,
        "removedCount": len(rows), "removedBytes": sum(row["byteSize"] for row in rows),
        "removedAllocatedBytes": sum(pair[1] for pair in state.intent["allocation"]),
        "latestTime": state.latest, "rankCount": manifest["rankCount"], "authorizesCleanup": False,
    }
    _assert_processor_release_leaves(state, before, state.pilot.members)
    assert _inventory_snapshot(state.frame.directory) == remote
    # The original strict verifier remains strict. Missing originals become
    # available through authenticated scratch/recovery, not fabricated evidence.
    _inventory_refused(state)
    available = _recover_processors(state, apply=False)
    assert available["verified"] is True and available["missingCount"] == len(rows)
    empty = _inventory_snapshot(state.root)
    replay = _release_processors(state)
    assert replay["missingCount"] == len(rows)
    assert replay["removedCount"] == replay["removedBytes"] == replay["removedAllocatedBytes"] == 0
    assert _inventory_snapshot(state.root) == empty
    assert any(check.missing_paths == tuple(row["path"] for row in rows) for check in state.release_checks)
    restored = _recover_processors(state, apply=True)
    assert restored["restoredCount"] == len(rows)
    _assert_recovery_additions(state, empty, [row["path"] for row in rows])
    assert state.verify()["fileCount"] == len(rows)
    # Restoring identical bytes/metadata creates new inodes. Old authority can
    # never silently absorb them into an earlier release generation.
    _release_refused_unchanged(state)
    fresh = state.release.prepare_processor_file_release(
        state.root, state.frame, pins=state.pins, authority_sha256="d" * 64, reader_sha256="e" * 64,
    )
    assert fresh["inventorySha256"] != state.intent["inventorySha256"]
    assert _inventory_snapshot(state.frame.directory) == remote


@pytest.mark.parametrize("answer", [False, None, 1, "true", {"authorized": True}])
@pytest.mark.parametrize("phase", ["preflight", "beforeRemove"])
def test_processor_release_needs_positive_separate_authority_at_each_boundary(processor_release_pilot, answer, phase):
    state = processor_release_pilot

    def refuse(check):
        return answer if check.phase == phase else state.authorize_release(check)

    _release_refused_unchanged(state, authorize=refuse)


@pytest.mark.parametrize("apply", [0, 1, None, "true"])
def test_processor_release_needs_explicit_boolean_apply(processor_release_pilot, apply):
    _release_refused_unchanged(processor_release_pilot, apply=apply)


def test_processor_release_registration_proof_is_never_cleanup_authority(processor_release_pilot):
    state = processor_release_pilot
    _release_refused_unchanged(state, authorize=None)
    state.owns_release = False
    _release_refused_unchanged(state)
    state.owns_release = True
    # An unowned missing file remains loss even with the same registered bundle.
    state.local.unlink()
    _release_refused_unchanged(state)
    with pytest.raises(ValueError):
        state.release.prepare_processor_file_release(
            state.root, state.frame, pins=state.pins, authority_sha256="d" * 64, reader_sha256="e" * 64,
        )


def test_processor_release_preparation_is_read_only_without_granting_authority(processor_inventory_pilot, monkeypatch):
    from airfoilfoam import processor_file_release as release

    state = processor_inventory_pilot
    before, remote = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
    opened = os.open

    def read_only_open(path, flags, *args, **kwargs):
        assert not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
        return opened(path, flags, *args, **kwargs)

    def forbidden(*args, **kwargs):
        raise AssertionError("preparation has no mutation or cleanup authority")

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", read_only_open)
        for name in ("unlink", "mkdir", "rmdir", "rename", "replace", "link", "symlink", "write", "fsync"):
            patch.setattr(os, name, forbidden)
        first = release.prepare_processor_file_release(
            state.root, state.frame, pins=state.pins, authority_sha256="d" * 64, reader_sha256="e" * 64,
        )
        second = release.prepare_processor_file_release(
            state.root, state.frame, pins=state.pins, authority_sha256="d" * 64, reader_sha256="e" * 64,
        )
    assert first == second
    assert first["inventorySha256"] == state.verify()["inventorySha256"]
    assert _inventory_snapshot(state.root) == before
    assert _inventory_snapshot(state.frame.directory) == remote


def test_processor_release_authority_exception_is_a_fixed_refusal(processor_release_pilot):
    state = processor_release_pilot

    def unavailable(check):
        raise RuntimeError("untrusted provider diagnostic")

    before = _inventory_snapshot(state.root)
    with pytest.raises(ValueError, match="^processor release authority or intent ownership unavailable$"):
        _release_processors(state, authorize=unavailable)
    assert _inventory_snapshot(state.root) == before


@pytest.mark.parametrize("fault", ["mapping", "mutable-bytes", "whitespace", "duplicate-key"])
def test_processor_release_requires_immutable_canonical_intent_bytes(processor_release_pilot, fault):
    state = processor_release_pilot
    raw = state.release.processor_release_intent_bytes(state.intent)
    if fault == "mapping":
        supplied = state.intent
    elif fault == "mutable-bytes":
        supplied = bytearray(raw)
    elif fault == "whitespace":
        supplied = raw + b"\n"
    else:
        supplied = b'{"version":1,' + raw[1:]
    digest = (_sha(supplied) if type(supplied) is bytes else state.intent_sha256)
    before, remote = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
    with pytest.raises(ValueError):
        state.release.release_processor_files(
            state.root, state.frame, intent=supplied, intent_sha256=digest,
            authorize=state.authorize_release, apply=True,
        )
    assert _inventory_snapshot(state.root) == before
    assert _inventory_snapshot(state.frame.directory) == remote


def test_processor_release_snapshots_caller_mappings_without_per_leaf_rehash(processor_release_pilot, monkeypatch):
    state = processor_release_pilot
    raw = state.release.processor_release_intent_bytes(state.intent)
    original_digest = state.release.processor_release_intent_sha256
    digested = []

    def counted_digest(value):
        digested.append(value)
        return original_digest(value)

    def mutate_caller_mapping(check):
        accepted = state.authorize_release(check)
        if check.phase == "beforeRemove":
            state.intent["manifest"]["files"] = []
        return accepted

    with monkeypatch.context() as patch:
        patch.setattr(state.release, "processor_release_intent_sha256", counted_digest)
        result = _release_processors(state, intent=raw, authorize=mutate_caller_mapping)
    assert result["removedCount"] == len(state.pilot.members)
    assert result["intentSha256"] == state.intent_sha256
    assert digested == [raw]


@pytest.mark.parametrize("name", [".execute.lock", ".publication.lock", "runtime.json",
                                  "closed_progressive_duplicate_files.complete.json"])
def test_processor_release_requires_original_native_lock_and_custody_bindings(processor_release_pilot, name):
    state = processor_release_pilot
    (state.root / name).unlink()
    _release_refused_unchanged(state)


@pytest.mark.parametrize("fault", ["digest", "inventory", "allocation", "member", "proof", "generation",
                                   "proof-generation", "extra-key", "identity", "listing"])
def test_processor_release_refuses_changed_or_rehashed_intent(processor_release_pilot, fault):
    state = processor_release_pilot
    intent, digest = deepcopy(state.intent), state.intent_sha256
    if fault == "digest":
        digest = "0" * 64
    elif fault == "inventory":
        intent["inventorySha256"] = "0" * 64
    elif fault == "allocation":
        intent["allocation"][-1][1] += 512
    elif fault == "member":
        intent["manifest"]["files"][-1]["path"] = "../newer/U"
    elif fault == "proof":
        intent["proof"]["authorizesCleanup"] = True
    elif fault in {"generation", "proof-generation"}:
        pins = json.loads(intent["pinsJson"])
        key = "generation" if fault == "generation" else "proofGeneration"
        pins[key] = str(int(pins[key]) + 1)
        from airfoilfoam.processor_file_probe import _compact

        intent["pinsJson"] = _compact(pins).decode()
    elif fault == "extra-key":
        intent["authorizesCleanup"] = True
    elif fault == "identity":
        intent["local"]["entries"][-1][1][1] += 1
    else:
        intent["local"]["directories"][-1][1].append("newer")
    if fault != "digest":
        digest = state.release.processor_release_intent_sha256(state.release.processor_release_intent_bytes(intent))
    # Even a permissive external stub cannot bypass native proof/shape checks.
    _release_refused_unchanged(state, intent=intent, intent_sha256=digest, authorize=lambda check: True)


@pytest.mark.parametrize("where,fault", [
    ("local", "bytes"), ("local", "mode"), ("local", "mtime"), ("local", "replace"),
    ("local", "symlink"), ("local", "hardlink"), ("local", "fifo"), ("local", "xattr"),
    ("remote", "bytes"), ("remote", "missing"), ("remote", "mode"), ("remote", "manifest"),
])
def test_processor_release_checks_last_member_before_first_removal(processor_release_pilot, tmp_path, where, fault):
    state = processor_release_pilot
    row = state.frame.manifest["files"][-1]
    base = state.root if where == "local" else state.frame.directory
    path = base / row["path"]
    info, raw = path.stat(), path.read_bytes()
    if fault == "bytes":
        path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
        os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns))
    elif fault == "mode":
        path.chmod(stat.S_IMODE(info.st_mode) ^ 0o040)
    elif fault == "mtime":
        os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns + 1))
    elif fault == "replace":
        _replace_inventory_file(path, tmp_path / "same-bytes-new-inode")
    elif fault == "xattr":
        os.setxattr(path, "user.processor-release-test", b"undeclared metadata")
    elif fault == "manifest":
        (base / "evidence_manifest.json").write_bytes(b"{}\n")
    else:
        path.unlink()
        if fault == "symlink":
            path.symlink_to(state.local)
        elif fault == "hardlink":
            os.link(state.local, path)
        elif fault == "fifo":
            os.mkfifo(path)
    _release_refused_unchanged(state)
    assert state.local.is_file()


@pytest.mark.parametrize("fault", ["latest", "new-time", "extra-rank", "time-alias", "extra-field",
                                   "missing-directory", "symlink-parent", "closed-state", "ordinary-receipt"])
def test_processor_release_pins_closed_owner_and_latest_scaffolding(processor_release_pilot, tmp_path, fault):
    state = processor_release_pilot
    if fault == "latest":
        path = state.case / "processor1" / state.latest / "U"
        path.write_bytes(path.read_bytes() + b"new state\n")
    elif fault in {"new-time", "time-alias"}:
        (state.case / "processor1" / ("0.375" if fault == "new-time" else "0.250")).mkdir()
    elif fault == "extra-rank":
        (state.case / "processor2").mkdir()
    elif fault == "extra-field":
        (state.local.parent / "unlisted").write_bytes(b"not in the release intent")
    elif fault == "missing-directory":
        shutil.rmtree(state.local.parent / "uniform")
    elif fault == "symlink-parent":
        parent = state.local.parent
        parent.rename(tmp_path / "moved-release-time")
        parent.symlink_to(tmp_path / "moved-release-time", target_is_directory=True)
    else:
        name, field, value = (("status.json", "state", "running") if fault == "closed-state" else
                              ("closed_progressive_duplicate_files.complete.json", "bytes", 0))
        _rewrite_marker(state, name, {**state.records[name], field: value})
    _release_refused_unchanged(state)


@pytest.mark.parametrize("phase", ["preflight", "beforeRemove"])
@pytest.mark.parametrize("fault", ["target", "latest", "request", "remote", "frame"])
def test_processor_release_refuses_drift_in_authority_callback_before_unlink(processor_release_pilot, tmp_path, phase, fault):
    state = processor_release_pilot
    changed = False
    after_drift = None

    def drift(check):
        nonlocal changed, after_drift
        accepted = state.authorize_release(check)
        if check.phase == phase and not changed:
            changed = True
            if fault == "target":
                _replace_inventory_file(state.local, tmp_path / "racing-release-target")
            elif fault == "latest":
                path = state.case / "processor1" / state.latest / "p"
                path.write_bytes(path.read_bytes() + b"latest changed\n")
            elif fault == "request":
                (state.root / "request.json").write_bytes(b"{}\n")
            elif fault == "remote":
                path = state.frame.directory / state.frame.manifest["files"][-1]["path"]
                path.write_bytes(b"source changed\n")
            else:
                state.frame.proof["authorizesCleanup"] = True
            after_drift = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
        return accepted

    with pytest.raises(ValueError):
        _release_processors(state, authorize=drift)
    assert changed
    assert (_inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)) == after_drift
    assert state.local.exists()


@pytest.mark.parametrize("when", ["before-unlink", "after-unlink", "directory-fsync", "afterRemove", "complete"])
def test_processor_release_interrupted_removal_revalidates_exact_owned_intent(processor_release_pilot, monkeypatch, when):
    state = processor_release_pilot
    before, remote = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
    unlink, fsync = os.unlink, os.fsync
    interrupted = False

    def interrupted_unlink(name, **kwargs):
        nonlocal interrupted
        if when in {"before-unlink", "after-unlink"} and not interrupted:
            interrupted = True
            if when == "after-unlink":
                unlink(name, **kwargs)
            raise KeyboardInterrupt
        return unlink(name, **kwargs)

    def interrupted_flush(descriptor):
        nonlocal interrupted
        if when == "directory-fsync" and stat.S_ISDIR(os.fstat(descriptor).st_mode) and not interrupted:
            interrupted = True
            raise KeyboardInterrupt
        return fsync(descriptor)

    def interrupted_authority(check):
        nonlocal interrupted
        accepted = state.authorize_release(check)
        if check.phase == when and not interrupted:
            interrupted = True
            raise KeyboardInterrupt
        return accepted

    with monkeypatch.context() as patch:
        patch.setattr(os, "unlink", interrupted_unlink)
        patch.setattr(os, "fsync", interrupted_flush)
        with pytest.raises(KeyboardInterrupt):
            _release_processors(state, authorize=interrupted_authority)
    assert interrupted
    removed = [name for name in state.pilot.members if not (state.root / name).exists()]
    expected_count = 0 if when == "before-unlink" else len(state.pilot.members) if when == "complete" else 1
    assert len(removed) == expected_count
    _assert_processor_release_leaves(state, before, removed)
    assert state.release.processor_release_intent_sha256(state.release.processor_release_intent_bytes(state.intent)) == state.intent_sha256
    state.owns_release = False
    _release_refused_unchanged(state)
    state.owns_release = True
    result = _release_processors(state)
    assert result["missingCount"] == expected_count
    assert result["removedCount"] == len(state.pilot.members) - expected_count
    _assert_processor_release_leaves(state, before, state.pilot.members)
    assert _inventory_snapshot(state.frame.directory) == remote


def test_processor_release_lost_authority_after_unlink_retains_truthful_prefix(processor_release_pilot):
    state = processor_release_pilot
    before = _inventory_snapshot(state.root)

    def lose_owner(check):
        if check.phase == "afterRemove":
            state.owns_release = False
        return state.authorize_release(check)

    with pytest.raises(ValueError):
        _release_processors(state, authorize=lose_owner)
    first = state.frame.manifest["files"][0]["path"]
    _assert_processor_release_leaves(state, before, [first])
    _release_refused_unchanged(state)
    state.owns_release = True
    assert _release_processors(state)["missingCount"] == 1


def test_processor_release_apply_has_only_exact_regular_leaf_unlink_authority(processor_release_pilot, monkeypatch):
    state = processor_release_pilot
    unlink, fsync, opened, removed, flushed = os.unlink, os.fsync, os.open, [], []
    manifest_names = set(state.pilot.members)

    def regular_leaf(name, *, dir_fd):
        assert type(name) is str and "/" not in name and name not in {"", ".", ".."}
        assert stat.S_ISDIR(os.fstat(dir_fd).st_mode)
        absolute = Path(os.readlink(f"/proc/self/fd/{dir_fd}")) / name
        relative = absolute.relative_to(state.root).as_posix()
        assert relative in manifest_names
        info = os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
        assert stat.S_ISREG(info.st_mode) and info.st_nlink == 1
        removed.append(relative)
        unlink(name, dir_fd=dir_fd)

    def read_only_open(path, flags, *args, **kwargs):
        assert not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
        return opened(path, flags, *args, **kwargs)

    def durable_parent(descriptor):
        assert stat.S_ISDIR(os.fstat(descriptor).st_mode)
        flushed.append(os.readlink(f"/proc/self/fd/{descriptor}"))
        fsync(descriptor)

    def forbidden(*args, **kwargs):
        raise AssertionError("processor release may only unlink exact covered regular leaves")

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", read_only_open)
        patch.setattr(os, "unlink", regular_leaf)
        patch.setattr(os, "fsync", durable_parent)
        for name in ("mkdir", "rmdir", "rename", "replace", "link", "symlink", "write", "chmod", "chown", "utime"):
            patch.setattr(os, name, forbidden)
        patch.setattr(shutil, "rmtree", forbidden)
        result = _release_processors(state)
    assert removed == [row["path"] for row in state.frame.manifest["files"]]
    assert result["removedCount"] == len(removed) and len(flushed) >= len(removed)


@pytest.fixture
def processor_dispatch_pilot(processor_inventory_pilot):
    """Use the real custody/recovery journey and real durable metadata IO.

    Only the external deployment observation and the parent's private control
    pipe are fixtures. They do not attest a deployed reader or grant production
    authority. Both original native locks remain held by the existing fixture;
    every dispatch below independently restores a new authenticated frame.
    """
    from airfoilfoam import processor_file_release_dispatch as dispatch
    from airfoilfoam.processor_file_restore import CustodyRefused, _identity

    state = processor_inventory_pilot
    state.dispatch = dispatch
    state.data_root = state.root.parent.parent
    row = state.frame.manifest["files"][0]
    reader = {
        "version": 1, "purpose": "closed-hz-processor-deployed-readers",
        "pins": deepcopy(state.pins), "authoritySha256": "d" * 64, "proof": deepcopy(state.frame.proof),
        "deployment": {"buildId": "fixture-reader", "sourceRevision": "a" * 40, "sourceSha256": "b" * 64},
        "DOWNLOAD": {"route": "/jobs/{job_id}/files/{path:path}", "path": row["path"],
                     "byteSize": row["byteSize"], "sha256": row["sha256"], "status": 200,
                     "contentSha256": _sha(state.remote.read_bytes()), "gcsGeneration": state.pins["generation"],
                     "workingFilePlan": state.source["planSha256"]},
        "MAINTENANCE": {"operation": "restore-dry-run", "proof": deepcopy(state.frame.proof),
                        "result": _recover_processors(state, apply=False)},
    }
    state.dispatch_context = {"version": 1, "authoritySha256": "d" * 64, "stateSha256": "f" * 64,
                              "expectedIntentSha256": None, "reader": reader}
    locks = {name: _identity((state.root / name).lstat()) for name in (".execute.lock", ".publication.lock")}
    state.dispatch_owns = True

    def owner():
        if not state.dispatch_owns or any(_identity((state.root / name).lstat()) != identity
                                        for name, identity in locks.items()):
            raise CustodyRefused("fixture owner or original lock changed")

    state.dispatch_owner = owner
    return state


def _dispatch_processor_release(state, monkeypatch, mode, *, context=None, acknowledgements=None,
                                before_ack=None, owner=None, expected_intent=...):
    from airfoilfoam.processor_file_probe import restored_processor_frame

    context = deepcopy(state.dispatch_context if context is None else context)
    if expected_intent is not ...:
        context["expectedIntentSha256"] = expected_intent
    elif context["expectedIntentSha256"] is None and mode != "preview":
        context["expectedIntentSha256"] = state.dispatch_digest
    packets, reads = [], []
    state.dispatch_packets, state.dispatch_reads = packets, reads

    class Control:
        def readline(self, limit):
            phase = "before" if not reads else "after"
            assert len(reads) < 2, "dispatch must use two bulk fences, never per-leaf IPC"
            packet = packets[-1]
            digest = packet["ready" if phase == "before" else "checked"]["intentSha256"]
            if before_ack is not None:
                before_ack(phase, digest)
            raw = (state.inventory._canonical({"authorize": phase, "intentSha256": digest})
                   if acknowledgements is None else acknowledgements[len(reads)])
            reads.append((phase, digest))
            assert len(raw) <= limit
            return raw

    with monkeypatch.context() as patch:
        patch.setattr(state.dispatch, "_emit", lambda value: packets.append(deepcopy(value)))
        with restored_processor_frame(io.BytesIO(state.frame_bytes), state.pins, data_root=state.data_root,
                                      scratch_parent=state.scratch) as fresh:
            assert fresh.directory != state.frame.directory
            result = state.dispatch._operation(state.data_root, state.pins, mode, context, Control(), fresh,
                                               state.dispatch_owner if owner is None else owner)
    if mode == "preview":
        state.dispatch_digest = result["intentSha256"]
    return result


def _dispatch_plan_path(state):
    return (state.data_root / state.dispatch.DIRECTORY / state.source["engineJobId"]
            / _sha(state.source["casePath"].encode()) / state.dispatch_digest)


def _dispatch_refused_unchanged(state, monkeypatch, mode="apply", **kwargs):
    before, remote = _inventory_snapshot(state.data_root), _inventory_snapshot(state.frame.directory)
    with pytest.raises((ValueError, OSError)):
        _dispatch_processor_release(state, monkeypatch, mode, **kwargs)
    assert _inventory_snapshot(state.data_root) == before
    assert _inventory_snapshot(state.frame.directory) == remote


def _interrupted_dispatch(state, monkeypatch, *, when="after-unlink"):
    unlink, fsync = os.unlink, os.fsync
    fired = False
    first = state.frame.manifest["files"][0]["path"]
    parent = state.root / PurePosixPath(first).parent

    def interrupt_unlink(name, **kwargs):
        nonlocal fired
        path = (Path(os.readlink(f"/proc/self/fd/{kwargs['dir_fd']}")) / name
                if kwargs.get("dir_fd") is not None else Path(name))
        if path == state.root / first and when in {"before-unlink", "after-unlink"} and not fired:
            fired = True
            if when == "after-unlink":
                unlink(name, **kwargs)
            raise KeyboardInterrupt
        return unlink(name, **kwargs)

    def interrupt_flush(descriptor):
        nonlocal fired
        if when == "parent-fsync" and Path(os.readlink(f"/proc/self/fd/{descriptor}")) == parent and not fired:
            assert not (state.root / first).exists(), "inject only after a genuine unlink"
            fired = True
            raise KeyboardInterrupt
        return fsync(descriptor)

    def interrupt_ack(phase, digest):
        nonlocal fired
        if when == "after-fence" and phase == "after":
            fired = True
            raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(os, "unlink", interrupt_unlink)
        patch.setattr(os, "fsync", interrupt_flush)
        with pytest.raises(KeyboardInterrupt):
            _dispatch_processor_release(state, monkeypatch, "apply", before_ack=interrupt_ack)
    assert fired, "interruption must reach the intended real disk operation"


@pytest.mark.parametrize("processor_inventory_pilot", [
    {},
    {"ranks": 4, "times": tuple(f"0.{index:02d}" for index in range(1, 25)), "latest": "0.370370914799"},
], indirect=True)
def test_processor_dispatch_real_durable_release_readback_replay_and_metadata_cost(processor_dispatch_pilot, monkeypatch):
    state = processor_dispatch_pilot
    # Keep real fixture archive bytes and a reconstructed field alongside the
    # covered partition. Neither becomes a release candidate through location.
    canonical = state.case / state.old_times[0] / "U"
    canonical.write_bytes(state.pilot.members[next(iter(state.pilot.members))])
    retained = state.root / "stored-evidence"
    retained.mkdir()
    (retained / "original.tar.zst").write_bytes(state.pilot.archive_bytes)
    before, remote = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
    data_before = _inventory_snapshot(state.data_root)
    rows = state.frame.manifest["files"]
    allocation = sum((state.root / row["path"]).stat().st_blocks * 512 for row in rows)
    preview = _dispatch_processor_release(state, monkeypatch, "preview")
    assert preview["applied"] is preview["complete"] is preview["replayed"] is False
    assert preview["metadata"]["logicalBytes"] == preview["metadata"]["allocatedBytes"] == 0
    assert _inventory_snapshot(state.data_root) == data_before

    applied = _dispatch_processor_release(state, monkeypatch, "apply")
    packets = state.dispatch_packets
    assert list(map(set, packets)) == [{"ready"}, {"checked", "proof"}]
    assert [phase for phase, _ in state.dispatch_reads] == ["before", "after"]
    assert packets[0]["ready"]["paths"] == [row["path"] for row in rows]
    assert applied["verified"] is applied["applied"] is applied["complete"] is True
    assert applied["replayed"] is applied["authorizesCleanup"] is False
    assert applied["missingCount"] == applied["missingBytes"] == applied["missingAllocatedBytes"] == 0
    assert applied["removedCount"] == len(rows)
    assert applied["removedBytes"] == sum(row["byteSize"] for row in rows)
    assert applied["removedAllocatedBytes"] == applied["eligibleAllocatedBytes"] == allocation
    _assert_processor_release_leaves(state, before, state.pilot.members)
    assert _inventory_snapshot(state.frame.directory) == remote

    plan = _dispatch_plan_path(state)
    assert {path.name for path in plan.iterdir()} == {"intent.json", "grant.json", "progress.bin"}
    intent, grant, journal = [(plan / name).read_bytes() for name in ("intent.json", "grant.json", "progress.bin")]
    assert _sha(intent) == state.dispatch_digest
    assert state.inventory._canonical(json.loads(intent)) == intent
    assert json.loads(intent)["manifest"] == state.frame.manifest
    assert json.loads(grant)["reader"] == state.dispatch_context["reader"]
    # Independent decoder: a bounded fixed-width journal, not another path or
    # manifest copy per member. Preserve every B/A pair and the final receipt.
    header = b"XFR1" + bytes.fromhex(state.dispatch_digest) + hashlib.sha256(grant).digest()
    record = struct.Struct(">cI32s")
    assert state.dispatch.HEADER == len(header) == 68 and state.dispatch.RECORD.size == record.size == 37
    assert journal[:68] == header
    expected = [(tag, index) for index in range(len(rows)) for tag in (b"B", b"A")] + [(b"C", len(rows))]
    assert len(journal) == 68 + len(expected) * record.size
    chain = hashlib.sha256(header).digest()
    for offset, (tag, index) in zip(range(68, len(journal), record.size), expected):
        chain = hashlib.sha256(chain + tag + struct.pack(">I", index)).digest()
        assert record.unpack_from(journal, offset) == (tag, index, chain)
    # Actual extents AND directory inodes are costs. Do not equate removed
    # blocks with filesystem free-space growth or hide the durable overhead.
    paths = [plan.parents[2], plan.parents[1], plan.parent, plan, plan.parent / ".owner.lock",
             *(plan / name for name in ("intent.json", "grant.json", "progress.bin"))]
    infos = [path.stat() for path in paths]
    assert applied["metadata"] == {
        "logicalBytes": sum(info.st_size for info in infos),
        "allocatedBytes": sum(info.st_blocks * 512 for info in infos),
        "intentBytes": len(intent), "grantBytes": len(grant), "maximumJournalBytes": len(journal),
    }
    assert applied["metadata"]["logicalBytes"] - packets[1]["checked"]["metadata"]["logicalBytes"] == record.size
    for path in paths[4:]:
        info = path.lstat()
        assert stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.geteuid()
        assert stat.S_IMODE(info.st_mode) == 0o600 and not os.listxattr(path)

    after = _inventory_snapshot(state.data_root)
    for mode in ("readback", "apply"):
        replay = _dispatch_processor_release(state, monkeypatch, mode)
        assert replay["complete"] is replay["replayed"] is True
        assert replay["missingCount"] == len(rows) and replay["missingBytes"] == applied["byteSize"]
        assert replay["missingAllocatedBytes"] == allocation
        assert replay["removedCount"] == replay["removedBytes"] == replay["removedAllocatedBytes"] == 0
        assert replay["metadata"] == applied["metadata"]
        assert _inventory_snapshot(state.data_root) == after
    assert _recover_processors(state, apply=True)["restoredCount"] == len(rows)
    assert state.verify()["fileCount"] == len(rows)
    _dispatch_refused_unchanged(state, monkeypatch)


def test_processor_dispatch_fsyncs_linked_intent_grant_and_write_ahead_before_real_unlink(processor_dispatch_pilot, monkeypatch):
    state = processor_dispatch_pilot
    _dispatch_processor_release(state, monkeypatch, "preview")
    plan = _dispatch_plan_path(state)
    fsync, link, unlink, write = os.fsync, os.link, os.unlink, os.write
    synced, linked, directory_sync, removed = {}, {}, {}, []
    sequence = 0

    def durable(descriptor):
        nonlocal sequence
        fsync(descriptor)  # Observe successful real fsync, never substitute it.
        sequence += 1
        info = os.fstat(descriptor)
        path = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
        if stat.S_ISDIR(info.st_mode):
            directory_sync[path] = sequence
        elif stat.S_ISREG(info.st_mode) and path.is_relative_to(plan):
            synced[info.st_dev, info.st_ino] = (info.st_size, _sha(os.pread(descriptor, info.st_size, 0)), sequence)

    def publish(source, name, **kwargs):
        nonlocal sequence
        link(source, name, **kwargs)
        if "dst_dir_fd" in kwargs and Path(os.readlink(f"/proc/self/fd/{kwargs['dst_dir_fd']}")) == plan:
            sequence += 1
            info = (plan / name).stat()
            assert synced[info.st_dev, info.st_ino][2] < sequence
            linked[name] = sequence

    def remove(name, **kwargs):
        absolute = (Path(os.readlink(f"/proc/self/fd/{kwargs['dir_fd']}")) / name
                    if kwargs.get("dir_fd") is not None else Path(name))
        if absolute.is_relative_to(state.root):
            index = len(removed)
            assert absolute == state.root / state.frame.manifest["files"][index]["path"]
            for entry in ("intent.json", "grant.json", "progress.bin"):
                path = plan / entry
                info, raw = path.stat(), path.read_bytes()
                size, digest, flushed = synced[info.st_dev, info.st_ino]
                assert (size, digest) == (len(raw), _sha(raw))
                assert linked[entry] < directory_sync[plan]
                if entry == "progress.bin":
                    assert state.dispatch.RECORD.unpack(raw[-37:])[:2] == (b"B", index)
                    assert flushed > linked[entry]
                elif entry == "intent.json":
                    assert _sha(raw) == state.dispatch_digest
            removed.append((absolute, sequence))
        return unlink(name, **kwargs)

    def append(descriptor, raw):
        path = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
        if path == plan / "progress.bin" and len(raw) == 37 and raw[:1] == b"A":
            absolute, unlinked_at = removed[-1]
            assert not absolute.exists() and directory_sync[absolute.parent] > unlinked_at
        return write(descriptor, raw)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", durable)
        patch.setattr(os, "link", publish)
        patch.setattr(os, "unlink", remove)
        patch.setattr(os, "write", append)
        result = _dispatch_processor_release(state, monkeypatch, "apply")
    assert result["removedCount"] == len(removed) == len(state.pilot.members)
    assert set(linked) == {"intent.json", "grant.json", "progress.bin"}


@pytest.mark.parametrize("when", ["before-unlink", "after-unlink", "parent-fsync", "after-fence"])
def test_processor_dispatch_replays_only_real_durable_interrupted_prefix(processor_dispatch_pilot, monkeypatch, when):
    state = processor_dispatch_pilot
    _dispatch_processor_release(state, monkeypatch, "preview")
    before, remote = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
    _interrupted_dispatch(state, monkeypatch, when=when)
    rows = state.frame.manifest["files"]
    count = 0 if when == "before-unlink" else len(rows) if when == "after-fence" else 1
    _assert_processor_release_leaves(state, before, [row["path"] for row in rows[:count]])
    plan = _dispatch_plan_path(state)
    intent, grant, progress = [(plan / name).read_bytes() for name in ("intent.json", "grant.json", "progress.bin")]
    assert _sha(intent) == state.dispatch_digest
    assert len(progress) == 68 + 37 * (2 * len(rows) if when == "after-fence" else 1)
    assert state.dispatch.RECORD.unpack(progress[-37:])[:2] == (
        (b"A", len(rows) - 1) if when == "after-fence" else (b"B", 0))
    state.dispatch_owns = False
    _dispatch_refused_unchanged(state, monkeypatch)
    state.dispatch_owns = True
    resumed = _dispatch_processor_release(state, monkeypatch, "apply")
    assert resumed["complete"] is resumed["replayed"] is True
    assert resumed["missingCount"] == count and resumed["removedCount"] == len(rows) - count
    assert (plan / "intent.json").read_bytes() == intent and (plan / "grant.json").read_bytes() == grant
    assert (plan / "progress.bin").read_bytes().startswith(progress)
    _assert_processor_release_leaves(state, before, state.pilot.members)
    assert _inventory_snapshot(state.frame.directory) == remote


@pytest.mark.parametrize("fault", ["survivor-bytes", "restored-inode", "unowned-absence", "authority", "state", "reader",
                                   "intent-bytes", "grant-bytes", "journal-chain", "journal-torn", "extra-metadata"])
def test_processor_dispatch_interrupted_intent_never_absorbs_changed_bytes_or_owner(processor_dispatch_pilot, monkeypatch, fault):
    state = processor_dispatch_pilot
    _dispatch_processor_release(state, monkeypatch, "preview")
    _interrupted_dispatch(state, monkeypatch)
    plan, context = _dispatch_plan_path(state), deepcopy(state.dispatch_context)
    if fault == "survivor-bytes":
        path = state.root / state.frame.manifest["files"][-1]["path"]
        info, raw = path.stat(), path.read_bytes()
        path.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
        os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns))
    elif fault == "restored-inode":
        assert _recover_processors(state, apply=True)["restoredCount"] == 1
    elif fault == "unowned-absence":
        (state.root / state.frame.manifest["files"][-1]["path"]).unlink()
    elif fault == "authority":
        context["authoritySha256"] = context["reader"]["authoritySha256"] = "c" * 64
    elif fault == "state":
        context["stateSha256"] = "c" * 64
    elif fault == "reader":
        context["reader"]["deployment"]["buildId"] = "another-reader"
    elif fault in {"intent-bytes", "grant-bytes"}:
        path = plan / ("intent.json" if fault == "intent-bytes" else "grant.json")
        path.write_bytes(path.read_bytes() + b"\n")
    elif fault.startswith("journal-"):
        path = plan / "progress.bin"
        raw = path.read_bytes()
        path.write_bytes(raw + b"B" if fault == "journal-torn" else raw[:-1] + bytes([raw[-1] ^ 1]))
    else:
        (plan / "unowned.json").write_bytes(b"not this release\n")
    _dispatch_refused_unchanged(state, monkeypatch, context=context)


@pytest.mark.parametrize("part", ["root", "job", "case", "plan", "lock", "intent.json", "grant.json", "progress.bin"])
def test_processor_dispatch_refuses_metadata_symlinks_without_touching_the_target(processor_dispatch_pilot, monkeypatch, tmp_path, part):
    state = processor_dispatch_pilot
    _dispatch_processor_release(state, monkeypatch, "preview")
    _interrupted_dispatch(state, monkeypatch, when="before-unlink")
    plan = _dispatch_plan_path(state)
    path = {"root": plan.parents[2], "job": plan.parents[1], "case": plan.parent,
            "plan": plan, "lock": plan.parent / ".owner.lock"}.get(part, plan / part)
    moved = tmp_path / "metadata-link-target"
    path.rename(moved)
    path.symlink_to(moved, target_is_directory=moved.is_dir())
    target = _inventory_snapshot(moved)
    _dispatch_refused_unchanged(state, monkeypatch)
    assert _inventory_snapshot(moved) == target


@pytest.mark.parametrize("when", ["intent", "intent-directory", "grant", "journal-header", "write-ahead"])
def test_processor_dispatch_failed_durable_intent_never_removes_an_original(processor_dispatch_pilot, monkeypatch, when):
    state = processor_dispatch_pilot
    _dispatch_processor_release(state, monkeypatch, "preview")
    plan = _dispatch_plan_path(state)
    before, remote = _inventory_snapshot(state.root), _inventory_snapshot(state.frame.directory)
    fsync, fired = os.fsync, False

    def fail_sync(descriptor):
        nonlocal fired
        info = os.fstat(descriptor)
        path = Path(os.readlink(f"/proc/self/fd/{descriptor}"))
        if (when == "intent-directory" and not fired and stat.S_ISDIR(info.st_mode) and path == plan
                and (plan / "intent.json").exists()):
            fired = True
            raise OSError("injected immutable name directory fsync failure")
        if stat.S_ISREG(info.st_mode) and path.is_relative_to(plan) and info.st_size:
            raw = os.pread(descriptor, info.st_size, 0)
            if raw.startswith(b"XFR1"):
                phase = "journal-header" if len(raw) == 68 else "write-ahead"
            elif info.st_nlink == 0:
                value = json.loads(raw)
                phase = "intent" if "manifest" in value else "grant"
            else:
                phase = None
            if phase == when and not fired:
                fired = True
                raise OSError("injected durable metadata fsync failure")
        return fsync(descriptor)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fail_sync)
        with pytest.raises((ValueError, OSError)):
            _dispatch_processor_release(state, monkeypatch, "apply")
    assert fired
    assert _inventory_snapshot(state.root) == before
    assert _inventory_snapshot(state.frame.directory) == remote
    assert not any("checked" in packet for packet in state.dispatch_packets)


def test_processor_dispatch_preserves_a_genuine_short_journal_write_and_refuses_repair(processor_dispatch_pilot, monkeypatch):
    state = processor_dispatch_pilot
    _dispatch_processor_release(state, monkeypatch, "preview")
    before = _inventory_snapshot(state.root)
    write, fired = os.write, False

    def short_append(descriptor, raw):
        nonlocal fired
        if Path(os.readlink(f"/proc/self/fd/{descriptor}")) == _dispatch_plan_path(state) / "progress.bin" and not fired:
            assert len(raw) == 37 and raw[:1] == b"B"
            fired = True
            return write(descriptor, raw[:7])
        return write(descriptor, raw)

    with monkeypatch.context() as patch:
        patch.setattr(os, "write", short_append)
        with pytest.raises(ValueError):
            _dispatch_processor_release(state, monkeypatch, "apply")
    assert fired and _inventory_snapshot(state.root) == before
    journal = _dispatch_plan_path(state) / "progress.bin"
    torn = journal.read_bytes()
    assert len(torn) == 68 + 7 and torn[68:69] == b"B"
    for mode in ("readback", "apply"):
        _dispatch_refused_unchanged(state, monkeypatch, mode)
        assert journal.read_bytes() == torn, "a torn journal is forensic material, never truncate or repack it"


@pytest.mark.parametrize("where", ["latest", "canonical", "unlisted", "sibling-case", "traversal"])
def test_processor_dispatch_download_receipt_cannot_widen_registered_membership(processor_dispatch_pilot, monkeypatch, where):
    state = processor_dispatch_pilot
    context = deepcopy(state.dispatch_context)
    case = state.source["casePath"]
    context["reader"]["DOWNLOAD"]["path"] = {
        "latest": f"{case}/processor0/{state.latest}/U",
        "canonical": f"{case}/{state.old_times[0]}/U",
        "unlisted": str(PurePosixPath(state.pilot.manifest["files"][0]["path"]).with_name("unlisted")),
        "sibling-case": f"cases/c2_u90/transient_a3/processor0/{state.old_times[0]}/U",
        "traversal": f"{case}/processor0/{state.old_times[0]}/../{state.latest}/U",
    }[where]
    _dispatch_refused_unchanged(state, monkeypatch, "preview", context=context)
    assert not (state.data_root / state.dispatch.DIRECTORY).exists()


@pytest.mark.parametrize("mode,expected", [
    ("preview", "a" * 64), ("apply", None), ("readback", None),
    ("apply", "0" * 64), ("readback", "0" * 64),
])
def test_processor_dispatch_requires_the_separate_exact_preview_digest(processor_dispatch_pilot, monkeypatch, mode, expected):
    state = processor_dispatch_pilot
    _dispatch_processor_release(state, monkeypatch, "preview")
    _dispatch_refused_unchanged(state, monkeypatch, mode, expected_intent=expected)
    assert not (state.data_root / state.dispatch.DIRECTORY).exists()


@pytest.mark.parametrize("phase", ["before", "after"])
def test_processor_dispatch_bad_database_fence_cannot_publish_completion(processor_dispatch_pilot, monkeypatch, phase):
    state = processor_dispatch_pilot
    _dispatch_processor_release(state, monkeypatch, "preview")
    before = _inventory_snapshot(state.root)
    digest = state.dispatch_digest
    acknowledgements = [state.inventory._canonical({"authorize": name, "intentSha256": digest})
                        for name in ("before", "after")]
    acknowledgements[0 if phase == "before" else 1] = state.inventory._canonical(
        {"authorize": phase, "intentSha256": "0" * 64})
    with pytest.raises(ValueError):
        _dispatch_processor_release(state, monkeypatch, "apply", acknowledgements=acknowledgements)
    if phase == "before":
        assert _inventory_snapshot(state.root) == before
        assert not (state.data_root / state.dispatch.DIRECTORY).exists()
    else:
        _assert_processor_release_leaves(state, before, state.pilot.members)
        journal = _dispatch_plan_path(state) / "progress.bin"
        prefix = journal.read_bytes()
        assert prefix[-37:-36] == b"A"
        after = _inventory_snapshot(state.data_root)
        readback = _dispatch_processor_release(state, monkeypatch, "readback")
        assert readback["complete"] is False and readback["missingCount"] == len(state.pilot.members)
        assert _inventory_snapshot(state.data_root) == after
        resumed = _dispatch_processor_release(state, monkeypatch, "apply")
        assert resumed["complete"] is True and resumed["removedCount"] == 0
        assert journal.read_bytes()[:-37] == prefix and journal.read_bytes()[-37:-36] == b"C"


@pytest.mark.parametrize("part", ["proof", "maintenance-proof"])
@pytest.mark.parametrize("key,value", [
    ("version", True), ("version", 1.0), ("preview", 1), ("verified", 1),
    ("authorizesRegistration", 0), ("authorizesCleanup", 0),
])
def test_processor_dispatch_reader_proofs_require_exact_json_types(processor_dispatch_pilot, monkeypatch, part, key, value):
    state = processor_dispatch_pilot
    context = deepcopy(state.dispatch_context)
    reader = context["reader"]
    proof = reader["proof"] if part == "proof" else reader["MAINTENANCE"]["proof"]
    proof[key] = value
    # Python mapping equality aliases True/1 and False/0. A native dispatch
    # must enforce the same immutable JSON proof types as the parent verifier.
    _dispatch_refused_unchanged(state, monkeypatch, "preview", context=context)


@pytest.mark.parametrize("phase", ["before", "after"])
@pytest.mark.parametrize("fault", ["missing-newline", "wrong-phase", "wrong-intent", "extra-key", "duplicate-key", "nan", "oversized"])
def test_processor_dispatch_control_fences_are_bounded_exact_and_strict(phase, fault):
    from airfoilfoam import processor_file_release_dispatch as dispatch
    from airfoilfoam.processor_file_restore import CustodyRefused

    digest = "a" * 64
    value = {"authorize": phase, "intentSha256": digest}
    dispatch._ack(io.BytesIO(dispatch.inventory._canonical(value)), phase, digest)
    if fault == "wrong-phase":
        value["authorize"] = "after" if phase == "before" else "before"
    elif fault == "wrong-intent":
        value["intentSha256"] = "b" * 64
    elif fault == "extra-key":
        value["authorizesCleanup"] = True
    raw = dispatch.inventory._canonical(value)
    if fault == "missing-newline":
        raw = raw[:-1]
    elif fault == "duplicate-key":
        raw = b'{"authorize":"' + phase.encode() + b'",' + raw[1:]
    elif fault == "nan":
        raw = b'{"authorize":NaN,"intentSha256":"' + digest.encode() + b'"}\n'
    elif fault == "oversized":
        raw = b" " * dispatch.MAX_CONTROL_BYTES + raw
    with pytest.raises(CustodyRefused):
        dispatch._ack(io.BytesIO(raw), phase, digest)


@pytest.mark.parametrize("fault", ["no-mode", "unknown-mode", "missing-pins", "extra-argument", "noncompact", "generation", "role"])
def test_processor_dispatch_cli_rejects_nonexact_requests_before_any_io(processor_dispatch_pilot, monkeypatch, capsys, fault):
    state = processor_dispatch_pilot
    from airfoilfoam.processor_file_probe import _compact

    pins = deepcopy(state.pins)
    arguments = ["--preview", _compact(pins).decode()]
    if fault == "no-mode":
        arguments = [arguments[1]]
    elif fault == "unknown-mode":
        arguments[0] = "--release"
    elif fault == "missing-pins":
        arguments.pop()
    elif fault == "extra-argument":
        arguments.append("--force")
    elif fault == "noncompact":
        arguments[1] = json.dumps(pins)
    elif fault == "generation":
        pins["proofGeneration"] = "0"
        arguments[1] = _compact(pins).decode()

    def forbidden(*args, **kwargs):
        raise AssertionError("invalid dispatch must refuse before resource, mount, control or custody IO")

    before = _inventory_snapshot(state.data_root)
    with monkeypatch.context() as patch:
        patch.setenv("AIRFOILFOAM_DEPLOYMENT_ROLE", "catalog" if fault == "role" else "remote-solver")
        patch.setattr(sys, "argv", ["processor-release", *arguments])
        patch.setattr(state.dispatch.signal, "alarm", lambda seconds: None)
        patch.setattr(state.dispatch.signal, "signal", forbidden)
        patch.setattr(state.dispatch, "_resource_guard", forbidden)
        patch.setattr(state.dispatch, "_mounted", forbidden)
        patch.setattr(state.dispatch, "restored_processor_frame", forbidden)
        with pytest.raises(SystemExit) as exc:
            state.dispatch.main(data_root=state.data_root, scratch_parent=state.scratch)
    assert exc.value.code == 1
    assert json.loads(capsys.readouterr().out) == {"refused": "Processor working-file release refused"}
    assert _inventory_snapshot(state.data_root) == before


@pytest.mark.parametrize("fault", ["version-bool", "version-float", "extra-key", "missing-key", "duplicate-key", "incomplete"])
def test_processor_dispatch_cli_context_refuses_before_leasing_a_source(processor_dispatch_pilot, monkeypatch, capsys, fault):
    state = processor_dispatch_pilot
    from airfoilfoam.processor_file_probe import _compact

    value = deepcopy(state.dispatch_context)
    if fault.startswith("version-"):
        value["version"] = True if fault == "version-bool" else 1.0
    elif fault == "extra-key":
        value["authorizesCleanup"] = True
    elif fault == "missing-key":
        del value["reader"]
    raw = state.inventory._canonical(value)
    if fault == "duplicate-key":
        raw = b'{"version":1,' + raw[1:]
    elif fault == "incomplete":
        raw = raw[:-1]

    def forbidden(*args, **kwargs):
        raise AssertionError("malformed control must not lease a job or a restored frame")

    fdopen = os.fdopen

    def control(descriptor, *args, **kwargs):
        return io.BytesIO(raw) if descriptor == 3 else fdopen(descriptor, *args, **kwargs)

    before = _inventory_snapshot(state.data_root)
    with monkeypatch.context() as patch:
        patch.setenv("AIRFOILFOAM_DEPLOYMENT_ROLE", "remote-solver")
        patch.setattr(sys, "argv", ["processor-release", "--preview", _compact(state.pins).decode()])
        patch.setattr(state.dispatch.signal, "alarm", lambda seconds: None)
        patch.setattr(state.dispatch.signal, "signal", lambda *args: None)
        patch.setattr(state.dispatch, "_resource_guard", lambda: None)
        patch.setattr(state.dispatch, "_mounted", lambda root: None)
        patch.setattr(os, "fdopen", control)
        patch.setattr(state.dispatch.recovery, "_maintenance_owner", forbidden)
        patch.setattr(state.dispatch, "restored_processor_frame", forbidden)
        with pytest.raises(SystemExit) as exc:
            state.dispatch.main(data_root=state.data_root, scratch_parent=state.scratch)
    assert exc.value.code == 1
    assert json.loads(capsys.readouterr().out) == {"refused": "Processor working-file release refused"}
    assert _inventory_snapshot(state.data_root) == before


@pytest.mark.parametrize("fault", [None, "unmounted", "overlay", "tmpfs", "read-only", "duplicate", "writable", "symlink"])
def test_processor_dispatch_requires_the_real_owned_durable_mount(tmp_path, monkeypatch, fault):
    import builtins
    from airfoilfoam import processor_file_release_dispatch as dispatch

    volume = tmp_path / "durable volume"
    volume.mkdir(mode=0o700)
    filesystem = fault if fault in {"overlay", "tmpfs"} else "ext4"
    options = "ro" if fault == "read-only" else "rw"
    escaped = str(volume).replace(" ", "\\040")
    line = f"42 24 8:1 / {escaped} {options},relatime - {filesystem} /dev/fixture {options}\n"
    mountinfo = "" if fault == "unmounted" else line * (2 if fault == "duplicate" else 1)
    if fault == "writable":
        volume.chmod(0o777)
    elif fault == "symlink":
        moved = tmp_path / "real-volume"
        volume.rename(moved)
        volume.symlink_to(moved, target_is_directory=True)
    opened = builtins.open

    def mount_table(path, *args, **kwargs):
        # Substitute only kernel mount discovery. The no-follow ancestor,
        # ownership and permission checks still inspect actual disk inodes.
        return io.StringIO(mountinfo) if path == "/proc/self/mountinfo" else opened(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(builtins, "open", mount_table)
        if fault is None:
            dispatch._mounted(volume)
        else:
            with pytest.raises((ValueError, OSError)):
                dispatch._mounted(volume)


# The existing governed native custody check exercises this adjacent forensic
# boundary too. Its real filesystem/Zstandard IO can express cancellation,
# preservation and restore without a new unit suite or Coordinator declaration.
@pytest.fixture
def cancelled_forensic(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts/deploy"))
    module = importlib.import_module("hz_cancelled_forensic")

    def create(*, requested=7, delivered=6, retirement=False, member_count=5):
        job = ("c299b38e-39f9-4f0c-8d76-e14e8ae6406b" if delivered else "3450ac74-5852-4237-9f37-96d2ab485cc7") if retirement else "00000007-1111-4111-8111-111111111111"
        root = tmp_path / "jobs" / job if retirement else tmp_path / job
        slug = "c2_u166" if retirement else "fixture-cancelled"
        scope = {"engineJobId": root.name, "engineCaseSlug": slug,
                 "evidencePath": f"cases/{slug}/a{delivered}/evidence",
                 "hzJobStatus": "cancelled", "engineState": "failed", "hubJobStatus": "failed",
                 "requestedAngleCount": requested, "deliveredAngleCount": delivered}
        evidence = root / scope["evidencePath"]
        evidence.mkdir(parents=True)
        files = {"openfoam/constant/polyMesh/points": b"FoamFile { class vectorField; }\n4\n((0 0 0)(1 0 0)(1 1 0)(0 1 0))\n",
                 "openfoam/system/controlDict": b"application rhoSimpleFoam;\nendTime 320;\n",
                 "openfoam/log.solver": b"fixture raw log: finalising\n",
                 "time_directories/320/U": b"internalField uniform (1 0 0);\n",
                 "time_directories/320/p": b"internalField uniform 101325;\n"}
        for index in range(member_count - len(files)):
            files[f"time_directories/320/field{index}"] = f"fixture field {index}\n".encode()
        for name, raw in files.items():
            path = evidence / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(raw)
        case_path = f"/data/airfoilfoam/jobs/{job}/cases/{slug}"
        manifest = module.canonical({"schemaVersion": 2, "bundleExcludes": [],
                                     "aoaDeg": delivered, "methodKey": "openfoam.urans", "media": {},
                                     "casePath": case_path, "postPath": case_path + f"/transient_a{delivered}",
                                     "files": [{"path": name, "sha256": _sha(raw), "byteSize": len(raw),
                                                "role": "raw_fixture"} for name, raw in files.items()]})
        (evidence / module.MANIFEST).write_bytes(manifest)
        stream = io.BytesIO()
        with tarfile.open(fileobj=stream, mode="w") as archive:
            for name, raw in {module.MANIFEST: manifest, **files}.items():
                info = tarfile.TarInfo(name)
                info.size = len(raw)
                archive.addfile(info, io.BytesIO(raw))
        complete = zstandard.ZstdCompressor(write_checksum=True).compress(stream.getvalue())
        interrupted = evidence / (".engine_evidence.tar.zst." + "a" * 32 + ".tmp")
        interrupted.write_bytes(complete[:-3])  # Genuine premature frame EOF, not a fake gzip.
        (root / "status.json").write_bytes(module.canonical({"job_id": root.name, "state": "failed",
                                                            "completed_cases": delivered, "active_pids": []}))
        return SimpleNamespace(module=module, root=root, scope=scope, evidence=evidence,
                               files=files, manifest=manifest, interrupted=interrupted,
                               complete=complete, output=tmp_path / "quarantine.tar.zst")
    return create


@pytest.mark.parametrize("requested,delivered", [(7, 6), (4, 0)])
def test_cancelled_forensic_cli_restores_exact_blobs_without_publishing_results(cancelled_forensic, tmp_path, requested, delivered):
    import subprocess

    case = cancelled_forensic(requested=requested, delivered=delivered)
    original = case.interrupted.read_bytes()
    before = {p.relative_to(case.root).as_posix(): p.read_bytes() for p in case.root.rglob("*") if p.is_file()}
    scope_file, proof_file = tmp_path / "scope.json", tmp_path / "proof.json"
    scope_file.write_bytes(case.module.canonical(case.scope))
    script = Path(case.module.__file__)
    encoded = subprocess.run([sys.executable, "-B", str(script), "encode", "--job-root", str(case.root),
                              "--scope", str(scope_file), "--scope-sha256", _sha(scope_file.read_bytes()),
                              "--output", str(case.output)], capture_output=True, text=True, timeout=30)
    assert encoded.returncode == 0, encoded.stderr
    proof = json.loads(encoded.stdout)
    proof_file.write_bytes(case.module.canonical(proof))
    restore = tmp_path / "independent-generation-download-restore"
    # A local copy stands for the parent's freshly generation-pinned SDK
    # download. This tests the real native file boundary, not cloud custody.
    downloaded = tmp_path / "downloaded.tar.zst"
    shutil.copyfile(case.output, downloaded)
    verified = subprocess.run([sys.executable, "-B", str(script), "verify", "--archive", str(downloaded),
                               "--proof", str(proof_file), "--proof-sha256", _sha(proof_file.read_bytes()),
                               "--restore-directory", str(restore)], capture_output=True, text=True, timeout=30)
    assert verified.returncode == 0, verified.stderr
    receipt = json.loads(verified.stdout)
    report = proof["report"]
    assert receipt["verified"] and receipt["verificationScope"] == "local-only"
    assert receipt["cleanupAuthorized"] is False and receipt["databaseRegistrationCompatible"] is False
    assert report["databaseRegistrationBlocker"] == case.module.DB_BLOCKER
    assert (restore / "original" / case.interrupted.name).read_bytes() == original
    assert (restore / "original/evidence_manifest.json").read_bytes() == case.manifest
    assert receipt["restoredMemberCount"] == len(case.files) + 4
    for name, raw in case.files.items():
        assert (restore / "retained" / name).read_bytes() == raw
    assert report["conservation"]["expectedMemberCount"] == report["conservation"]["retainedMemberCount"] == len(case.files)
    assert report["conservation"]["missingMemberCount"] == 0
    assert report["missingMembers"] == report["siblingDerivedMembers"] == []
    assert report["sourceArchives"][0]["compression"] == "zstd"
    assert report["sourceArchives"][0]["path"] == case.interrupted.name
    for name, raw in before.items():
        assert (case.root / name).read_bytes() == raw
    assert {p.relative_to(case.root).as_posix() for p in case.root.rglob("*") if p.is_file()} == (
        set(before) | {".execute.lock", ".publication.lock", case.module.HOLD})
    repeated = case.module.encode(case.root, case.scope, tmp_path / "second.tar.zst")
    assert repeated == proof
    with pytest.raises(case.module.ForensicRefused, match="destination already exists"):
        case.module.encode(case.root, case.scope, case.output)
    with pytest.raises(FileExistsError):
        case.module.verify(downloaded, proof, restore)


@pytest.mark.parametrize("fault", ["missing", "same-size-corruption", "extra-raw", "symlink-file", "symlink-directory",
                                  "fifo", "second-tmp", "complete-frame", "not-zstd", "live-job", "active-pids",
                                  "different-count", "published-angle", "hub-running", "duplicate-manifest", "coerced-size",
                                  "unsafe-path", "string-size"])
def test_cancelled_forensic_refuses_unsafe_or_unscoped_sources_without_losing_bytes(cancelled_forensic, fault):
    case = cancelled_forensic()
    member = case.evidence / "time_directories/320/U"
    if fault == "missing":
        member.unlink()
    elif fault == "same-size-corruption":
        member.write_bytes(b"!" * member.stat().st_size)
    elif fault == "extra-raw":
        (member.parent / "unmanifested").write_bytes(b"must not be discarded")
    elif fault == "symlink-file":
        member.unlink()
        member.symlink_to(case.evidence / "openfoam/system/controlDict")
    elif fault == "symlink-directory":
        directory = case.evidence / "time_directories"
        directory.rename(case.root / "moved-times")
        directory.symlink_to(case.root / "moved-times", target_is_directory=True)
    elif fault == "fifo":
        member.unlink()
        os.mkfifo(member)
    elif fault == "second-tmp":
        (case.evidence / case.interrupted.name.replace("a" * 32, "b" * 32)).write_bytes(case.interrupted.read_bytes())
    elif fault == "complete-frame":
        case.interrupted.write_bytes(case.complete)
    elif fault == "not-zstd":
        case.interrupted.write_bytes(b"corrupt arbitrary bytes")
    elif fault in {"live-job", "active-pids", "different-count"}:
        status = json.loads((case.root / "status.json").read_bytes())
        status.update({"state": "running"} if fault == "live-job" else
                      {"active_pids": [12345]} if fault == "active-pids" else {"completed_cases": 5})
        (case.root / "status.json").write_bytes(case.module.canonical(status))
    elif fault == "published-angle":
        case.scope["evidencePath"] = "cases/fixture-cancelled/a5/evidence"
    elif fault == "hub-running":
        case.scope["hubJobStatus"] = "running"
    else:
        manifest = json.loads(case.manifest)
        if fault == "duplicate-manifest":
            manifest["files"].append(manifest["files"][0])
        elif fault == "unsafe-path":
            manifest["files"][0]["path"] = "../outside"
        elif fault == "string-size":
            manifest["files"][0]["byteSize"] = str(manifest["files"][0]["byteSize"])
        else:
            manifest["files"][0]["byteSize"] = True
        (case.evidence / case.module.MANIFEST).write_bytes(case.module.canonical(manifest))
    interrupted_before = case.interrupted.read_bytes()
    with pytest.raises((case.module.ForensicRefused, OSError)):
        case.module.encode(case.root, case.scope, case.output)
    assert not case.output.exists()
    assert case.interrupted.read_bytes() == interrupted_before
    assert (case.evidence / case.module.MANIFEST).is_file()
    assert not (case.root / "result.json").exists()


@pytest.mark.parametrize("lock_name", [".execute.lock", ".publication.lock"])
def test_cancelled_forensic_shares_real_execution_and_publication_locks(cancelled_forensic, lock_name):
    case = cancelled_forensic()
    with (case.root / lock_name).open("a+b") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(case.module.ForensicRefused, match="lock is held"):
            case.module.encode(case.root, case.scope, case.output)
    assert case.interrupted.exists() and not case.output.exists()


def test_cancelled_forensic_holds_retention_and_whole_job_deletion(cancelled_forensic):
    import runpy
    from airfoilfoam.retention import JobRetentionRefused, delete_job_dir, strip_job_dir

    case = cancelled_forensic()
    with pytest.raises(case.module.ForensicRefused, match="interrupted package"):
        case.module.cleanup_guard(case.root)
    with case.module.locked_job(case.root):
        for cleanup in (delete_job_dir, strip_job_dir):
            with pytest.raises(JobRetentionRefused, match="lock is held"):
                cleanup(case.root)
    case.module.encode(case.root, case.scope, case.output)
    with pytest.raises(case.module.ForensicRefused, match="forensic retention hold"):
        strip_job_dir(case.root, source_guard=case.module.cleanup_guard)
    assert case.interrupted.exists()
    assert all((case.evidence / name).read_bytes() == raw for name, raw in case.files.items())
    assert (case.root / case.module.HOLD).exists()
    # The unchanged deployed retirement inventory refuses the persistent hold
    # even independently of the interrupted .tmp it already rejects.
    retirement = runpy.run_path(str(Path(case.module.__file__).with_name("retire-cancelled-delivered-hz.py")))
    held_only = case.root.parent / "hold-only-workspace"
    held_only.mkdir()
    (held_only / case.module.HOLD).write_bytes((case.root / case.module.HOLD).read_bytes())
    with pytest.raises(ValueError, match="local archive, diagnostic or media"):
        retirement["inventory"](held_only, set())


@pytest.mark.parametrize("fault", ["truncated-frame", "checksum", "second-frame", "member-bytes", "tar-link", "extra-member"])
def test_cancelled_forensic_restore_reads_outer_frame_to_eof_and_authenticates_every_blob(cancelled_forensic, tmp_path, fault):
    case = cancelled_forensic()
    proof = case.module.encode(case.root, case.scope, case.output)
    original = case.output.read_bytes()
    modified = deepcopy(proof)
    if fault == "truncated-frame":
        damaged = original[:-3]  # Tar has all members, frame trailer is absent.
    elif fault == "checksum":
        damaged = original[:-1] + bytes([original[-1] ^ 1])
    elif fault == "second-frame":
        damaged = original + zstandard.ZstdCompressor().compress(b"unwanted trailing frame")
    else:
        with zstandard.ZstdDecompressor().stream_reader(io.BytesIO(original)) as reader:
            decoded = reader.read()
        buffer = io.BytesIO()
        with tarfile.open(fileobj=io.BytesIO(decoded), mode="r:") as source, tarfile.open(fileobj=buffer, mode="w") as target:
            for info in source:
                raw = source.extractfile(info).read()
                if info.name == "retained/time_directories/320/U":
                    if fault == "member-bytes":
                        raw = b"!" * len(raw)
                    elif fault == "tar-link":
                        info.type, info.linkname, info.size = tarfile.SYMTYPE, "../../outside", 0
                target.addfile(info, io.BytesIO(raw) if info.isfile() else None)
            if fault == "extra-member":
                info = tarfile.TarInfo("unowned-blob")
                target.addfile(info, io.BytesIO())
        tar_bytes = buffer.getvalue()
        damaged = zstandard.ZstdCompressor(write_checksum=True).compress(tar_bytes)
        modified["archive"].update(tarSha256=_sha(tar_bytes), tarByteSize=len(tar_bytes))
    path = tmp_path / "damaged-download.tar.zst"
    path.write_bytes(damaged)
    # Re-pin ONLY the outer identity so member/EOF verification is independently
    # exercised; unchanged proof member hashes must still catch the defect.
    modified["archive"].update(sha256=_sha(damaged), byteSize=len(damaged))
    with pytest.raises((case.module.ForensicRefused, zstandard.ZstdError)):
        case.module.verify(path, modified, tmp_path / "failed-restore")
    assert case.output.read_bytes() == original
    assert all((case.evidence / name).read_bytes() == raw for name, raw in case.files.items())


def test_cancelled_forensic_never_publishes_when_source_changes_during_local_readback(cancelled_forensic, monkeypatch):
    case = cancelled_forensic()
    native_verify = case.module.verify

    def changed(*args, **kwargs):
        receipt = native_verify(*args, **kwargs)
        member = case.evidence / "time_directories/320/U"
        member.write_bytes(b"!" * member.stat().st_size)
        return receipt

    monkeypatch.setattr(case.module, "verify", changed)
    with pytest.raises(case.module.ForensicRefused, match="source evidence changed"):
        case.module.encode(case.root, case.scope, case.output)
    assert case.interrupted.exists() and not case.output.exists()
    assert (case.root / case.module.HOLD).exists()


def test_cancelled_forensic_keeps_header_only_interruption_truthful_and_refuses_live_restore(cancelled_forensic):
    case = cancelled_forensic()
    case.interrupted.write_bytes(case.complete[:4])
    proof = case.module.encode(case.root, case.scope, case.output)
    assert proof["report"]["sourceArchives"][0]["readableTarByteSize"] == 0
    assert proof["report"]["missingMembers"] == []  # All raw declarations still authenticated.
    with pytest.raises(case.module.ForensicRefused, match="outside the solver job"):
        case.module.verify(case.output, proof, case.root / "new-restore")
    assert not (case.root / "new-restore").exists()
    assert case.interrupted.read_bytes() == case.complete[:4]


def _interrupted_retirement(case, tmp_path, monkeypatch, *, full_count=False):
    """Use the nearest real codec/retirement journey; no DB or cloud transport."""
    import runpy

    codec = case.module
    native = runpy.run_path(str(Path(codec.__file__).with_name("retire-cancelled-delivered-hz.py")))
    requested, delivered = case.scope["requestedAngleCount"], case.scope["deliveredAngleCount"]
    if not full_count:
        # Mutation matrices use five real blobs; the two full-count journeys
        # below exercise the unchanged incident limits and pinned codec loader.
        monkeypatch.setitem(codec.RETIREMENT_SCOPES, case.root.name, (requested, delivered, len(case.files)))
        monkeypatch.setitem(native["retire"].__globals__, "forensic_codec", lambda: codec.__dict__)
    proof = codec.encode(case.root, case.scope, case.output)
    points, attempts = {}, []
    def write(path, value):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(codec.canonical(value))
    slug = "c2_u166"
    for i in range(delivered):
        folder = case.root / f"cases/{slug}/a{i}/evidence"
        manifest = codec.canonical({"aoaDeg": i, "methodKey": "openfoam.urans", "files": [], "media": {}})
        folder.mkdir(parents=True)
        (folder / codec.MANIFEST).write_bytes(manifest)
        p = {"manifestSize": len(manifest), "manifest": _sha(manifest), "sha": "a" * 64, "size": 475,
             "hmac": "e" * 64, "receipt": {"version": 1}, "method": "openfoam.urans", "history": None}
        auth = {"caseSlug": slug, "jobId": case.root.name, "evidenceBase": f"a{i}/evidence",
                "receiptHmac": p["hmac"], "receipt": p["receipt"]}
        write(folder / "brokered_hub_binding.database.json", {"authorization": auth, "state": "hub_progressive_custody"})
        intent = {"kind": "brokered-local-evidence-reclaim-intent", "authorization": auth, "plannedBytes": 475,
                  "paths": [{"name": "engine_evidence.tar.zst", "byteSize": 475}]}
        write(folder / "brokered_local_reclaim.intent.json", intent)
        write(folder / "brokered_local_reclaim.json", {"authorization": auth, "intentSha256": native["digest"](intent),
              "state": "complete", "deletedPaths": ["engine_evidence.tar.zst"], "bytesDeleted": 475})
        attempts.append({"case_slug": slug, "aoa_deg": i, "converged": False, "method_key": p["method"],
                         "evidence_artifacts": [{"path": f"a{i}/evidence/evidence_manifest.json", "sha256": p["manifest"],
                             "byte_size": p["manifestSize"], "kind": "manifest"},
                            {"path": f"a{i}/evidence/engine_evidence.tar.zst", "sha256": p["sha"],
                             "byte_size": p["size"], "kind": "engine_bundle"}]})
        points[(slug, i)] = p
    write(case.root / "request.json", {"execution_id": case.root.name, "aoa": {"angles": list(range(requested))}})
    write(case.root / "status.json", {"job_id": case.root.name, "state": "failed", "active_pids": [],
          "completed_cases": delivered, "total_cases": requested})
    write(case.root / "result.json", {"job_id": case.root.name, "state": "failed",
          "polars": [{"points": attempts, "attempts": attempts}]})
    sub = tmp_path / "submissions" / case.root.name
    write(sub / ".submission-accepted.json", {"execution_id": case.root.name, "state": "accepted"})
    write(sub / ".submission-cancelled.json", {"execution_id": case.root.name, "state": "cancelled"})
    (sub / ".submission.lock").write_bytes(b"")
    signature = "b" * 64
    def crc(raw):
        return base64.b64encode(google_crc32c.Checksum(raw).digest()).decode()
    proof_path = tmp_path / "proof.json"
    proof_path.write_bytes(codec.canonical(proof))
    obj = {"bucket": "fixture-quarantine", "key": "quarantine/" + _sha(case.output.read_bytes()), "generation": "123456",
           "crc32c": crc(case.output.read_bytes()), "sha256": _sha(case.output.read_bytes()), "byteSize": case.output.stat().st_size}
    proof_obj = {"bucket": obj["bucket"], "key": "proof/" + _sha(proof_path.read_bytes()), "generation": "123457",
                 "crc32c": crc(proof_path.read_bytes())}
    conservation, original = proof["report"]["conservation"], proof["report"]["sourceArchives"][0]
    r = {"simJobId": case.root.name, "engineJobId": case.root.name, "dispatchEpochId": native["N"]["CURRENT"],
         "dispatchGenerationId": native["GENERATION"], "promiseId": "00000009-1111-4111-8111-111111111111",
         "registeredSolverId": native["N"]["SOLVER"], "sourceInstanceId": "fixture-hz", "engineCaseSlug": slug,
         "scopeCasesPath": case.scope["evidencePath"], "interruptedAoaDeg": delivered, "deliveredCaseCount": delivered,
         "dispatchSignature": signature, "scope": deepcopy(case.scope), "scopeSha256": _sha(codec.canonical(case.scope)),
         "proofSha256": _sha(proof_path.read_bytes()), "proofByteSize": proof_path.stat().st_size, "proofObject": proof_obj,
         "originalManifestSha256": _sha(case.manifest), "originalManifestByteSize": len(case.manifest),
         "truncatedOriginalSha256": original["sha256"], "truncatedOriginalByteSize": original["byteSize"],
         "declaredMemberSetSha256": conservation["expectedMemberSetSha256"], "declaredMemberCount": len(case.files),
         "retainedMemberSetSha256": conservation["retainedMemberSetSha256"], "retainedMemberCount": len(case.files),
         "missingMemberSetSha256": conservation["missingMemberSetSha256"], "missingMemberCount": 0, "siblingDerivedMemberCount": 0,
         "packageMemberSetSha256": proof["packageMemberSetSha256"], "packageMemberCount": len(proof["packageMembers"]),
         "object": obj, "verification": {"mode": f"archive+manifest+all-members-restore:{len(case.files) + 3}",
             "restoredMemberCount": len(case.files) + 4, "generationPinned": True, "allMembersRestored": True},
         "provenance": {"codec": "hz_cancelled_forensic", "codecVersion": 1, "operationId": "fixture-operation",
             "actor": "test", "reason": "interrupted package fixture", "sourceInstanceId": "fixture-hz"}}
    ack = {"id": "00000008-1111-4111-8111-111111111111", "registration": r,
           "verifiedAt": "2026-12-19T00:00:01Z", "createdAt": "2026-12-19T00:00:00Z"}
    package = {"acknowledgement": ack}
    def refresh(number):
        download = tmp_path / f"readback-{number}.tar.zst"
        downloaded_proof = tmp_path / f"readback-{number}.json"
        restore = tmp_path / f"restore-{number}"
        shutil.copyfile(case.output, download)
        shutil.copyfile(proof_path, downloaded_proof)
        codec.verify(download, proof, restore)
        package["readback"] = {"acknowledgementId": ack["id"], "acknowledgementSha256": _sha(codec.canonical(ack)),
            "restoredAt": f"2026-12-19T00:{number:02}:00Z", "object": deepcopy(obj), "proofObject": deepcopy(proof_obj),
            "archivePath": str(download), "proofPath": str(downloaded_proof), "restoreDirectory": str(restore)}
    refresh(1)
    args = (tmp_path, case.root.name, "failed", points, "c" * 64, set(), lambda: True)
    def check(expected=None, *, opt_in=True, live=None, lease=None):
        actual = list(args)
        if live is not None:
            actual[5] = live
        if lease is not None:
            actual[6] = lease
        return native["retire"](*actual, expected is not None, expected,
                 **({"interrupted_package": package, "assignment_signature": signature} if opt_in else {}))
    return SimpleNamespace(case=case, native=native, package=package, registration=r, check=check, refresh=refresh,
                           sub=sub, signature=signature, write=write, points=points)


@pytest.mark.parametrize("requested,delivered,count", [(7, 6, 8427), (4, 0, 9179)])
def test_cancelled_forensic_native_retirement_exact_counts_and_second_restore(cancelled_forensic, tmp_path, monkeypatch,
                                                                             requested, delivered, count):
    case = cancelled_forensic(requested=requested, delivered=delivered, retirement=True, member_count=count)
    journey = _interrupted_retirement(case, tmp_path, monkeypatch, full_count=True)
    links,target = _cancelled_forensic_mesh_links(journey)
    metadata = _cancelled_forensic_continuation(journey) if delivered else None
    assert len(links)==(2 if delivered==0 else 8)
    original = {p.relative_to(case.root): _sha(p.read_bytes()) for p in case.root.rglob("*") if not p.is_symlink() and p.is_file()}
    with pytest.raises(ValueError):
        journey.check(opt_in=False)
    preview = journey.check()
    assert preview["interruptedPackage"]["scope"] == case.scope
    assert preview["interruptedPackage"]["object"] == journey.registration["object"]
    assert preview["interruptedPackage"]["proofObject"] == journey.registration["proofObject"]
    assert preview['meshLinks']['count']==len(links)
    if metadata is not None:
        assert preview['continuationMetadata']['files']==1
    assert all(os.readlink(link).endswith('/'+str(target.relative_to(case.root))) for link in links)
    assert {p.relative_to(case.root): _sha(p.read_bytes()) for p in case.root.rglob("*") if not p.is_symlink() and p.is_file()} == original
    journey.refresh(2)  # Independent post-ack cloud readback locations/time.
    assert journey.check() == preview
    assert journey.check(preview["plan"]) == preview
    assert not case.root.exists()
    assert (journey.sub / journey.native["JOURNAL"]).is_file()
    assert (journey.sub / ".submission-cancelled.json").exists()
    assert journey.check(preview["plan"]) == preview  # Journal replay without source.
    journey.native["confirm_retirement"](tmp_path, case.root.name, preview)


@pytest.fixture
def interrupted_retirement(cancelled_forensic, tmp_path, monkeypatch):
    return _interrupted_retirement(cancelled_forensic(retirement=True), tmp_path, monkeypatch)


@pytest.mark.parametrize("field,value", [
    ("simJobId", "00000001-1111-4111-8111-111111111111"), ("engineJobId", "00000001-1111-4111-8111-111111111111"),
    ("registeredSolverId", "00000001-1111-4111-8111-111111111111"), ("dispatchSignature", "d" * 64),
    ("dispatchEpochId", "00000001-1111-4111-8111-111111111111"), ("dispatchGenerationId", "00000001-1111-4111-8111-111111111111"),
    ("engineCaseSlug", "other"), ("scopeCasesPath", "cases/c2_u166/a5/evidence"), ("deliveredCaseCount", 0),
    ("scopeSha256", "d" * 64), ("proofSha256", "d" * 64), ("proofByteSize", 1),
    ("originalManifestSha256", "d" * 64), ("originalManifestByteSize", 1), ("truncatedOriginalSha256", "d" * 64),
    ("truncatedOriginalByteSize", 1), ("declaredMemberSetSha256", "d" * 64), ("declaredMemberCount", 4),
    ("retainedMemberSetSha256", "d" * 64), ("retainedMemberCount", 4), ("missingMemberSetSha256", "d" * 64),
    ("missingMemberCount", 1), ("siblingDerivedMemberCount", 1), ("packageMemberSetSha256", "d" * 64), ("packageMemberCount", 1),
    ("interruptedAoaDeg", 42),
])
def test_cancelled_forensic_retirement_rejects_mismatched_ack_fields(interrupted_retirement, field, value):
    j = interrupted_retirement
    j.registration[field] = value
    j.package["readback"]["acknowledgementSha256"] = _sha(j.case.module.canonical(j.package["acknowledgement"]))
    with pytest.raises((ValueError, KeyError)):
        j.check()
    assert j.case.interrupted.exists() and (j.case.root / j.case.module.HOLD).exists()
    assert not (j.sub / j.native["JOURNAL"]).exists()


@pytest.mark.parametrize("fault", ["engine-running", "hub-running", "hz-running", "requested-count", "delivered-count",
    "ack-id", "ack-digest", "pre-ack", "object-generation", "proof-generation", "crc", "proof-crc", "proof-bytes",
    "archive-bytes", "raw-bytes", "manifest-bytes", "tmp-bytes", "hold", "hold-whitespace", "extra-hold", "second-tmp", "extra-raw",
    "restored-bytes", "restored-extra", "symlink", "hardlink", "foreign-case", "extra-root", "media", "wrong-angles",
    "active-pids", "total-count", "first-prior-manifest", "last-prior-ack", "extra-result"])
def test_cancelled_forensic_retirement_retains_every_original_on_guard_failure(interrupted_retirement, fault):
    j = interrupted_retirement
    case, codec, readback = j.case, j.case.module, j.package["readback"]
    original_tmp = case.interrupted.read_bytes()
    raw = case.evidence / "time_directories/320/U"
    if fault in {"engine-running", "hub-running", "hz-running", "requested-count", "delivered-count"}:
        field, value = {"engine-running": ("engineState", "running"), "hub-running": ("hubJobStatus", "running"),
                       "hz-running": ("hzJobStatus", "running"), "requested-count": ("requestedAngleCount", 8),
                       "delivered-count": ("deliveredAngleCount", 5)}[fault]
        j.registration["scope"][field] = value
        j.registration["scopeSha256"] = _sha(codec.canonical(j.registration["scope"]))
        readback["acknowledgementSha256"] = _sha(codec.canonical(j.package["acknowledgement"]))
    elif fault == "ack-id": readback["acknowledgementId"] = "wrong"
    elif fault == "ack-digest": readback["acknowledgementSha256"] = "d" * 64
    elif fault == "pre-ack": readback["restoredAt"] = "2026-12-19T00:00:00Z"
    elif fault in {"object-generation", "proof-generation", "crc", "proof-crc"}:
        key = "proofObject" if fault.startswith("proof") else "object"
        readback[key]["generation" if fault.endswith("generation") else "crc32c"] = "987654" if fault.endswith("generation") else "AAAAAA=="
    elif fault in {"proof-bytes", "archive-bytes"}:
        path = Path(readback["proofPath" if fault == "proof-bytes" else "archivePath"])
        path.write_bytes(path.read_bytes() + b"!")
    elif fault == "raw-bytes": raw.write_bytes(b"!" * raw.stat().st_size)
    elif fault == "manifest-bytes": (case.evidence / codec.MANIFEST).write_bytes(case.manifest + b" ")
    elif fault == "tmp-bytes": case.interrupted.write_bytes(original_tmp + b"!")
    elif fault in {"hold", "hold-whitespace"}:
        hold = case.root / codec.HOLD
        original_hold = hold.read_bytes()
        hold.chmod(0o600)
        hold.write_bytes(b"{}" if fault == "hold" else original_hold + b" ")
    elif fault == "extra-hold": (case.root / "other.retention-hold.json").write_bytes(b"{}")
    elif fault == "second-tmp": (case.evidence / case.interrupted.name.replace("a" * 32, "b" * 32)).write_bytes(original_tmp)
    elif fault == "extra-raw": (raw.parent / "unmanifested").write_bytes(b"keep")
    elif fault == "restored-bytes":
        restored = Path(readback["restoreDirectory"]) / "retained/time_directories/320/U"
        restored.chmod(0o600)
        restored.write_bytes(b"!" * restored.stat().st_size)
    elif fault == "restored-extra": (Path(readback["restoreDirectory"]) / "extra").write_bytes(b"keep")
    elif fault == "symlink":
        raw.unlink()
        raw.symlink_to(case.evidence / "openfoam/system/controlDict")
    elif fault == "hardlink": (case.root.parent / "outside-hardlink").hardlink_to(raw)
    elif fault == "foreign-case": (case.root / "cases/foreign").mkdir()
    elif fault == "extra-root": (case.root / "unknown.json").write_bytes(b"{}")
    elif fault == "media": (case.root / "cases/c2_u166/image.png").write_bytes(b"keep")
    elif fault in {"active-pids", "total-count"}:
        path = case.root / "status.json"
        value = json.loads(path.read_bytes())
        value["active_pids" if fault == "active-pids" else "total_cases"] = [123] if fault == "active-pids" else 8
        j.write(path, value)
    elif fault == "wrong-angles":
        j.write(case.root / "request.json", {"execution_id": case.root.name, "aoa": {"angles": [0, 1, 2, 3, 4, 5, 42]}})
    elif fault == "first-prior-manifest": (case.root / "cases/c2_u166/a0/evidence/evidence_manifest.json").write_bytes(b"{}")
    elif fault == "last-prior-ack": (case.root / "cases/c2_u166/a5/evidence/brokered_hub_binding.database.json").write_bytes(b"{}")
    elif fault == "extra-result":
        path = case.root / "result.json"
        result = json.loads(path.read_bytes())
        result["polars"][0]["attempts"].append({"case_slug": "c2_u166", "aoa_deg": 6})
        j.write(path, result)
    with pytest.raises((ValueError, KeyError, OSError)):
        j.check()
    assert case.root.exists() and case.interrupted.exists() and (case.root / codec.HOLD).exists()
    assert case.interrupted.read_bytes() == (original_tmp + b"!" if fault == "tmp-bytes" else original_tmp)
    assert not (j.sub / j.native["JOURNAL"]).exists()


@pytest.mark.parametrize("name", [".submission.lock", ".execute.lock", ".publication.lock"])
def test_cancelled_forensic_retirement_requires_existing_native_locks(interrupted_retirement, name):
    j = interrupted_retirement
    path = (j.sub if name == ".submission.lock" else j.case.root) / name
    with path.open("rb") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            j.check()
    assert j.case.interrupted.exists()
    with pytest.raises(ValueError, match="active execution"):
        j.check(live={j.case.root.name})
    with pytest.raises(ValueError, match="lost worker ownership"):
        j.check(lease=lambda: False)
    assert not (j.sub / j.native["JOURNAL"]).exists()


def test_cancelled_forensic_retirement_binds_preview_and_rejects_changed_ack(interrupted_retirement):
    j = interrupted_retirement
    preview = j.check()
    j.registration["object"]["generation"] = "987654"
    j.package["readback"]["object"]["generation"] = "987654"
    j.package["readback"]["acknowledgementSha256"] = _sha(j.case.module.canonical(j.package["acknowledgement"]))
    with pytest.raises(ValueError, match="workspace changed since preview"):
        j.check(preview["plan"])
    assert j.case.interrupted.exists() and not (j.sub / j.native["JOURNAL"]).exists()


@pytest.mark.parametrize("detached", [False, True])
def test_cancelled_forensic_retirement_journal_rechecks_before_safe_unlink(interrupted_retirement, monkeypatch, detached):
    j = interrupted_retirement
    preview = j.check()
    detach = j.native["N"]["detach"]
    def interrupted(root, stage):
        if detached:
            detach(root, stage)
        raise InterruptedError("interrupted retirement")
    with monkeypatch.context() as patch:
        patch.setitem(j.native["N"], "detach", interrupted)
        with pytest.raises(InterruptedError, match="interrupted retirement"):
            j.check(preview["plan"])
    assert (j.sub / j.native["JOURNAL"]).exists()
    # The generic path cannot resume a quarantine journal, even after detach.
    with pytest.raises(ValueError, match="pending quarantine authority"):
        j.check(preview["plan"], opt_in=False)
    source = j.sub / j.native["STAGE"] if detached else j.case.root
    original = source / j.case.scope["evidencePath"] / j.case.interrupted.name
    assert original.exists()
    assert j.check(preview["plan"]) == preview
    assert not source.exists()


def test_cancelled_forensic_retirement_sql_and_zero_snapshot_keep_ordinary_owners(cancelled_forensic, tmp_path, monkeypatch):
    case = cancelled_forensic(requested=4, delivered=0, retirement=True)
    j = _interrupted_retirement(case, tmp_path, monkeypatch)
    pairs = [[case.root.name, j.signature]]
    for hub in (True, False):
        normal = j.native["locked_sql"](pairs, hub)
        guarded = j.native["locked_sql"](pairs, hub, interrupted_package=j.package)
        assert "j.completed_cases>0" in normal and "j.completed_cases=0" in guarded
        assert f"j.id='{case.root.name}'" in guarded
        assert f"c.signature='{j.signature}'" in guarded
        assert f"p.id='{j.registration['promiseId']}'" in guarded
        for guard in ("j.ingest_lease_token IS NULL", "p.registered_solver_id=", "p.status='cancelled'",
                      "j.engine_state='failed'", "FOR UPDATE OF j SKIP LOCKED", "source_engine_job_id",
                      "progressive_historical_raw_archives", "progressive_cfd_attempts", "solver_evidence_incomplete_quarantines",
                      "solver_evidence_orphan_quarantines", "result_media", "result_media_repairs", "valid_for_polar IS NOT FALSE",
                      "j.completed_cases=(SELECT count(*)", "child.outcome='running'"):
            assert guard in guarded
        row = f"{case.root.name}|failed|0|{j.registration['promiseId']}|null"
        def query(sql):
            return [row] if "FOR UPDATE OF j" in sql else []
        with pytest.raises(ValueError, match="unexpected execution"):
            j.native["snapshot"](query, pairs, hub)
        ready, held = j.native["snapshot"](query, pairs, hub, interrupted_package=j.package)
        assert not held and ready[case.root.name][1:4] == [0, j.registration["promiseId"], []]
        with pytest.raises(ValueError, match="one exact assignment"):
            j.native["locked_sql"](pairs + [["00000001-1111-4111-8111-111111111111", "b" * 64]], hub,
                                    interrupted_package=j.package)
    assert j.check()["plan"]

    # Even edits outside the extracted SQL require review of the entire authority.
    read_source = j.native["source_bytes"]
    def changed_source(name):
        data = read_source(name)
        return data + b"\n// unreviewed\n" if name == "progressive-checkpoint-authority.ts" else data
    monkeypatch.setitem(j.native["locked_sql"].__globals__, "source_bytes", changed_source)
    with pytest.raises(ValueError, match="checkpoint policy changed"):
        j.native["locked_sql"](pairs, True, interrupted_package=j.package)
    with pytest.raises(ValueError, match="transferred dependency changed"):
        j.native["_driver_sources"]({})


def test_cancelled_forensic_retirement_has_no_receipt_cli_or_generic_hold_escape(interrupted_retirement):
    import ast
    import subprocess
    j = interrupted_retirement
    script = Path(j.case.module.__file__).with_name("retire-cancelled-delivered-hz.py")
    cli = subprocess.run([sys.executable, "-B", str(script), "--help"], capture_output=True, text=True, timeout=10)
    assert cli.returncode == 0
    assert "interrupted_package" not in cli.stdout and "acknowledgement" not in cli.stdout
    tree = ast.parse(script.read_text())
    controller = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "controller")
    assert "interrupted_package" not in ast.get_source_segment(script.read_text(), controller)
    with pytest.raises(j.case.module.ForensicRefused, match="retention hold"):
        j.case.module.cleanup_guard(j.case.root)
    with pytest.raises(ValueError):
        j.check(opt_in=False)


@pytest.mark.parametrize("where", ["job", "evidence", "restored", "archive", "proof"])
def test_cancelled_forensic_retirement_refuses_same_device_bind_mounts(interrupted_retirement, monkeypatch, where):
    j = interrupted_retirement
    readback = j.package["readback"]
    path = {"job": j.case.root, "evidence": j.case.evidence / "time_directories",
            "restored": Path(readback["restoreDirectory"]) / "retained/time_directories",
            "archive": Path(readback["archivePath"]), "proof": Path(readback["proofPath"])}[where]
    actual_read = Path.read_text
    def mount_table(source, *args, **kwargs):
        if source == Path("/proc/self/mountinfo"):
            # Same device as /; os.path.ismount cannot prove this bind absent.
            escaped = str(path).replace(" ", "\\040")
            return f"1 0 0:1 / / rw - tmpfs tmpfs rw\n2 1 0:1 /source {escaped} rw - tmpfs tmpfs rw\n"
        return actual_read(source, *args, **kwargs)
    monkeypatch.setattr(Path, "read_text", mount_table)
    with pytest.raises(ValueError, match="mounted quarantine path"):
        j.check()
    assert j.case.interrupted.exists() and not (j.sub / j.native["JOURNAL"]).exists()


def test_cancelled_forensic_retirement_rejects_modified_detached_journal(interrupted_retirement, monkeypatch):
    j = interrupted_retirement
    preview = j.check()
    detach = j.native["N"]["detach"]
    def interrupted(root, stage):
        detach(root, stage)
        raise InterruptedError("after detach")
    with monkeypatch.context() as patch:
        patch.setitem(j.native["N"], "detach", interrupted)
        with pytest.raises(InterruptedError):
            j.check(preview["plan"])
    journal = j.sub / j.native["JOURNAL"]
    changed = json.loads(journal.read_bytes())
    changed["inventory"] = "0" * 64
    j.write(journal, changed)
    with pytest.raises(ValueError, match="quarantine journal digest differs"):
        j.check(preview["plan"])
    assert (j.sub / j.native["STAGE"]).exists()


@pytest.mark.parametrize("field,value", [("generationPinned", 1), ("allMembersRestored", 1),
                                        ("generationPinned", False), ("allMembersRestored", False)])
def test_cancelled_forensic_retirement_requires_typed_restore_attestation(interrupted_retirement, field, value):
    j = interrupted_retirement
    j.registration["verification"][field] = value
    j.package["readback"]["acknowledgementSha256"] = _sha(j.case.module.canonical(j.package["acknowledgement"]))
    with pytest.raises(ValueError, match="registration verification differs"):
        j.check()
    assert j.case.interrupted.exists() and not (j.sub / j.native["JOURNAL"]).exists()


def test_cancelled_forensic_retirement_readback_must_postdate_both_ack_timestamps(interrupted_retirement):
    j = interrupted_retirement
    # Verification can precede insertion of the DB acknowledgement row.
    j.package["acknowledgement"]["createdAt"] = "2026-12-19T00:02:00Z"
    j.package["readback"]["acknowledgementSha256"] = _sha(j.case.module.canonical(j.package["acknowledgement"]))
    with pytest.raises(ValueError, match="post-ack generation readback differs"):
        j.check()
    j.refresh(3)
    assert j.check()["plan"]


def test_cancelled_forensic_retirement_rechecks_lease_after_detached_verification(interrupted_retirement, monkeypatch):
    j = interrupted_retirement
    preview = j.check()
    detach = j.native["N"]["detach"]
    def interrupted(root, stage):
        detach(root, stage)
        raise InterruptedError("after detach")
    with monkeypatch.context() as patch:
        patch.setitem(j.native["N"], "detach", interrupted)
        with pytest.raises(InterruptedError):
            j.check(preview["plan"])
    verified = False
    original_verify = j.case.module.validate_retirement
    def ownership_expires(*args, **kwargs):
        nonlocal verified
        receipt = original_verify(*args, **kwargs)
        verified = True
        return receipt
    with monkeypatch.context() as patch:
        patch.setattr(j.case.module, "validate_retirement", ownership_expires)
        with pytest.raises(ValueError, match="lost worker ownership before quarantine unlink"):
            j.check(preview["plan"], lease=lambda: not verified)
    stage = j.sub / j.native["STAGE"]
    assert (stage / j.case.scope["evidencePath"] / j.case.interrupted.name).exists()
    assert (stage / j.case.module.HOLD).exists()
    assert j.check(preview["plan"]) == preview
    assert not stage.exists()


@pytest.fixture
def cancelled_forensic_driver(cancelled_forensic, tmp_path, monkeypatch):
    import contextlib
    def create(*, delivered=0):
        requested = 7 if delivered else 4
        j = _interrupted_retirement(cancelled_forensic(requested=requested, delivered=delivered, retirement=True),
                                   tmp_path, monkeypatch)
        volume = tmp_path / "volume"
        volume.mkdir()
        for name in ("jobs", "submissions"):
            (tmp_path / name).rename(volume / name)
        j.case.root = volume / "jobs" / j.case.root.name
        j.case.evidence = j.case.root / j.case.scope["evidencePath"]
        j.case.interrupted = j.case.evidence / j.case.interrupted.name
        j.sub = volume / "submissions" / j.case.root.name
        g = j.native["retire"].__globals__
        monkeypatch.setitem(g, "VOLUME", volume)
        hub_points, worker_points = [], []
        def uid(number):
            return f"{number:08x}-1111-4111-8111-111111111111"
        for i, ((slug, angle), p) in enumerate(j.points.items()):
            h = {**{k: p[k] for k in ("manifestSize", "manifest", "sha", "size", "method", "history")},
                 "case": slug, "alpha": angle, "id": uid(100 + i), "remote": uid(200 + i), "rid": uid(300 + i),
                 "seq": i + 1, "point": _sha(f"point {i}".encode()), "upload": uid(400 + i), "result": uid(500 + i),
                 "archive": uid(600 + i), "artifact": uid(700 + i), "bucket": "fixture", "key": f"bundle/{i}",
                 "generation": "123456", "crc": "AAAAAA==", "tarSize": 10240, "tarSha": "f" * 64, "members": 0}
            receipt = {"kind": "hub-progressive-evidence-custody", "brokeredUploadId": h["upload"],
                "canonical": {"resultId": h["result"], "resultAttemptId": h["id"], "archiveId": h["archive"], "artifactId": h["artifact"]},
                "remote": {a: h[b] for a, b in (("generation", "generation"), ("objectKey", "key"), ("bucket", "bucket"),
                    ("crc32c", "crc"), ("storedSha256", "sha"), ("storedByteSize", "size"), ("manifestSha256", "manifest"),
                    ("manifestByteSize", "manifestSize"), ("bundledFileCount", "members"), ("tarSha256", "tarSha"), ("tarByteSize", "tarSize"))},
                "source": {"engineJobId": j.case.root.name, "engineCaseSlug": slug, "aoaDeg": angle,
                    "remoteResultAttemptId": h["remote"], "remoteResultId": h["rid"], "promiseId": j.registration["promiseId"],
                    "solverId": j.native["N"]["SOLVER"], "progressiveEvidence": {"pointContentSignature": h["point"], "sequence": h["seq"]}}}
            p["receipt"] = receipt
            folder = j.case.root / f"cases/{slug}/a{i}/evidence"
            auth = {"caseSlug": slug, "jobId": j.case.root.name, "evidenceBase": f"a{i}/evidence",
                    "receiptHmac": p["hmac"], "receipt": receipt}
            intent = {"kind": "brokered-local-evidence-reclaim-intent", "authorization": auth, "plannedBytes": p["size"],
                      "paths": [{"name": "engine_evidence.tar.zst", "byteSize": p["size"]}]}
            j.write(folder / "brokered_hub_binding.database.json", {"authorization": auth, "state": "hub_progressive_custody"})
            j.write(folder / "brokered_local_reclaim.intent.json", intent)
            j.write(folder / "brokered_local_reclaim.json", {"authorization": auth, "intentSha256": j.native["digest"](intent),
                "state": "complete", "deletedPaths": ["engine_evidence.tar.zst"], "bytesDeleted": p["size"]})
            hub_points.append(h)
            worker_points.append({**{k: h[k] for k in ("remote", "rid", "seq", "point", "case", "alpha", "method", "id", "upload")},
                                  "receipt": receipt, "hmac": p["hmac"]})
        job = j.case.root.name
        state = SimpleNamespace(record=None, pending=None, tx=None, counter=0, events=[], worker=True, hub=True,
                                active=False, failure=None)
        def row():
            return f"{job}|failed|{delivered}|{j.registration['promiseId']}|null"
        def worker_query(sql):
            state.events.append(sql)
            if sql == "BEGIN":
                state.counter += 1
                state.tx = f"worker-{state.counter}"
                state.pending = deepcopy(state.record)
                return []
            if sql == "COMMIT":
                if state.failure == "commit": raise ValueError("worker commit failed")
                state.record = deepcopy(state.pending)
                state.tx = None
                return []
            if sql == "ROLLBACK":
                state.pending, state.tx = deepcopy(state.record), None
                return []
            if "txid_current_if_assigned" in sql: return [state.tx] if state.worker and state.tx else []
            if "txid_current()" in sql: return [state.tx]
            if "FOR UPDATE OF j SKIP LOCKED" in sql:
                if state.pending and "ARRAY['workerRetirement'," in sql: return []
                return [row()] if state.worker else []
            if sql.startswith("SELECT strip_report->'workerRetirement'"):
                return [json.dumps(state.pending)] if state.pending else [""]
            if sql.startswith("UPDATE sim_jobs SET strip_report"):
                if state.failure == "record": raise ValueError("worker record failed")
                raw = sql.split("jsonb_build_object('workerRetirement','", 1)[1].split("'::jsonb", 1)[0]
                state.pending = dict(json.loads(raw), authorizedAt="2026-12-19T00:02:00Z", removedAt="2026-12-19T00:02:01Z")
                return [job]
            if "SELECT a.sim_job_id,jsonb_build_object" in sql:
                return [job + "|" + json.dumps(p) for p in worker_points]
            raise AssertionError(sql[:100])
        @contextlib.contextmanager
        def database(hub):
            assert hub is False
            try:
                yield worker_query
            finally:
                if state.tx is not None:
                    worker_query("ROLLBACK")
        class Peer:
            def alive(self): return state.hub
        monkeypatch.setitem(g, "database", database)
        monkeypatch.setitem(g, "check_volume", lambda: None)
        monkeypatch.setitem(g, "_driver_live", lambda unused: state.active)
        monkeypatch.setitem(g, "_DriverPeer", Peer)
        frames = []
        monkeypatch.setitem(g, "_wire_write", lambda stream, value: frames.append(deepcopy(value)))
        cloud = {"checked": delivered, "bytes": sum(p["size"] for p in hub_points)}
        payload = {"package": j.package, "expectedPlan": None, "pythonModuleRoot": None,
                   "hub": {job: ["failed", delivered, j.registration["promiseId"], hub_points, None]}, "cloud": {job: cloud}}
        def run(plan=None):
            payload["expectedPlan"] = plan
            j.native["_interrupted_worker"](deepcopy(payload))
            assert frames[-1]["kind"] == "result"
            return frames[-1]["result"]
        j.driver = SimpleNamespace(state=state, run=run, payload=payload, globals=g, frames=frames, volume=volume,
                                   hub_points=hub_points, worker_points=worker_points, row=row)
        return j
    return create


@pytest.mark.parametrize("delivered", [0, 6])
def test_cancelled_forensic_driver_preview_apply_and_committed_replay(cancelled_forensic_driver, delivered):
    j = cancelled_forensic_driver(delivered=delivered)
    _cancelled_forensic_mesh_links(j)
    if delivered:
        _cancelled_forensic_continuation(j)
    preview = j.driver.run()
    assert preview["mode"] == "preview" and j.driver.state.record is None
    assert j.case.interrupted.exists() and not (j.sub / j.native["JOURNAL"]).exists()
    j.refresh(2)
    applied = j.driver.run(preview["plan"])
    assert applied["receipt"] == preview["receipt"] and applied["mode"] == "removed"
    assert not j.case.root.exists() and not (j.sub / j.native["JOURNAL"]).exists()
    assert j.driver.state.record["plan"] == preview["plan"]
    assert j.driver.run(preview["plan"]) == applied
    with pytest.raises(ValueError):
        j.driver.run("0" * 64)


@pytest.mark.parametrize("failure", ["record", "commit", "confirm"])
def test_cancelled_forensic_driver_recovers_unrecorded_and_unconfirmed_removal(cancelled_forensic_driver, monkeypatch, failure):
    j = cancelled_forensic_driver()
    preview = j.driver.run()
    j.driver.state.failure = failure
    with monkeypatch.context() as patch:
        if failure == "confirm":
            patch.setitem(j.driver.globals, "confirm_retirement", lambda *a, **k: (_ for _ in ()).throw(InterruptedError("confirm crash")))
        with pytest.raises((ValueError, InterruptedError)):
            j.driver.run(preview["plan"])
    assert not j.case.root.exists() and (j.sub / j.native["JOURNAL"]).exists()
    assert (j.driver.state.record is not None) == (failure == "confirm")
    j.driver.state.failure = None
    assert j.driver.run(preview["plan"])["mode"] == "removed"
    assert not (j.sub / j.native["JOURNAL"]).exists()


@pytest.mark.parametrize("failure", ["hub", "worker", "active", "cloud", "plan"])
def test_cancelled_forensic_driver_holds_sources_without_both_live_authorities(cancelled_forensic_driver, failure):
    j = cancelled_forensic_driver()
    preview = j.driver.run()
    if failure in {"hub", "worker"}: setattr(j.driver.state, failure, False)
    elif failure == "active": j.driver.state.active = True
    elif failure == "cloud": j.driver.payload["cloud"][j.case.root.name]["error"] = "missing"
    plan = "0" * 64 if failure == "plan" else preview["plan"]
    with pytest.raises(ValueError):
        j.driver.run(plan)
    assert j.case.interrupted.exists() and (j.case.root / j.case.module.HOLD).exists()
    assert j.driver.state.record is None


def test_cancelled_forensic_driver_checks_private_readback_and_large_proof(cancelled_forensic_driver):
    j = cancelled_forensic_driver()
    rb = j.package["readback"]
    proof_path = Path(rb["proofPath"])
    raw = proof_path.read_bytes()
    raw += b" " * (5_570_000 - len(raw))
    proof_path.write_bytes(raw)
    j.registration["proofSha256"], j.registration["proofByteSize"] = _sha(raw), len(raw)
    j.registration["proofObject"]["crc32c"] = base64.b64encode(google_crc32c.Checksum(raw).digest()).decode()
    rb["proofObject"] = deepcopy(j.registration["proofObject"])
    rb["acknowledgementSha256"] = _sha(j.case.module.canonical(j.package["acknowledgement"]))
    assert j.driver.run()["plan"]
    proof_path.parent.chmod(0o755)
    with pytest.raises(ValueError, match="not private"):
        j.driver.run()
    proof_path.parent.chmod(0o700)
    assert j.case.interrupted.exists()


def test_cancelled_forensic_driver_ack_sql_matches_all_0263_columns(interrupted_retirement):
    import re
    j = interrupted_retirement
    sql = j.native["interrupted_ack_sql"](j.package)
    migration = (Path(__file__).parents[1] / "packages/db/migrations/0263_solver_evidence_interrupted_packages.sql").read_text()
    columns = set(re.findall(r"^  ([a-z_0-9]+) (?:uuid|text|integer|bigint|double|boolean|jsonb|timestamptz)", migration.split("--> statement-breakpoint", 1)[0], re.M))
    assert set(re.findall(r"\bq\.([a-z_0-9]+)", sql)) == columns
    assert "FOR SHARE OF q,d,p NOWAIT" in sql and "FOR SHARE OF solver" not in sql
    assert "FOR SHARE OF campaign" not in sql and "FOR UPDATE OF campaign" not in sql
    assert "remoteStartAuthorization" in sql and "jsonb_array_length" in sql
    assert "result_attempts" in sql and "solver_evidence_artifacts" in sql
    assert "date_trunc('milliseconds'" in sql
    assert not re.search(r"\b(?:UPDATE|INSERT|DELETE|TRUNCATE)\b", sql)
    acknowledgement = deepcopy(j.package["acknowledgement"])
    acknowledgement["createdAt"] = "2026-12-19T00:00:00.000+00:00"
    assert j.native["confirm_interrupted_ack"](lambda _: [json.dumps(acknowledgement)], j.package)
    for key in j.registration:
        changed = deepcopy(acknowledgement)
        changed["registration"][key] = None
        with pytest.raises(ValueError, match="acknowledgement differs"):
            j.native["confirm_interrupted_ack"](lambda _: [json.dumps(changed)], j.package)
    with pytest.raises(ValueError, match="unavailable"):
        j.native["confirm_interrupted_ack"](lambda _: [], j.package)


@pytest.mark.parametrize("fault", [None, "modules", "codec", "policy", "hub", "sequence", "result"])
def test_cancelled_forensic_driver_stdin_bundle_uses_live_hub_and_no_installed_sources(
        cancelled_forensic, tmp_path, monkeypatch, fault):
    import contextlib
    import subprocess
    j = _interrupted_retirement(cancelled_forensic(requested=4, delivered=0, retirement=True), tmp_path, monkeypatch)
    g = j.native["retire"].__globals__
    (tmp_path / "volume").mkdir()
    calls, events = [], []
    alive_count = 0
    @contextlib.contextmanager
    def database(hub):
        assert hub is True
        def query(sql):
            nonlocal alive_count
            calls.append(sql)
            if sql in ("BEGIN", "ROLLBACK"): return []
            if "txid_current_if_assigned" in sql:
                alive_count += 1
                return [] if fault == "hub" and alive_count >= 2 else ["hub-transaction"]
            if "txid_current()" in sql: return ["hub-transaction"]
            if "FROM solver_evidence_interrupted_packages q" in sql:
                return [json.dumps(j.package["acknowledgement"])]
            if "FOR UPDATE OF j SKIP LOCKED" in sql:
                return [f"{j.case.root.name}|failed|0|{j.registration['promiseId']}|null"]
            if "SELECT a.sim_job_id,jsonb_build_object" in sql: return []
            raise AssertionError(sql[:100])
        yield query
    monkeypatch.setitem(g, "database", database)
    def cloud_check(groups):
        events.append("cloud")
        assert set(groups) == {j.case.root.name} and groups[j.case.root.name][3] == []
        return {j.case.root.name: {"checked": 0, "bytes": 0}}
    monkeypatch.setitem(g, "cloud_check", cloud_check)
    original_sources = g["_driver_sources"]
    worker = '''
def _interrupted_worker(payload):
    require(__file__ == "retire-cancelled-delivered-hz.py", "stdin file identity")
    if payload["pythonModuleRoot"] is not None:
        require(sys.path[0] == payload["pythonModuleRoot"], "scoped imports were not prepared")
        import driver_module_fixture
        require(driver_module_fixture.value == 313, "scoped module import")
    require(forensic_codec()["MANIFEST"] == "evidence_manifest.json", "codec loader")
    require(checkpoint_hold().startswith("(checkpoint.state"), "policy loader")
    global VOLUME
    VOLUME = Path(payload["package"]["readback"]["restoreDirectory"]).parent / "volume"
    subprocess.check_output = lambda *a, **k: "local " + str(VOLUME)
    check_volume()
    _private_hz_readback(payload["package"])
    peer = _DriverPeer()
    require(peer.alive(), "hub unavailable")
    require(peer.alive(), "hub unavailable")
    job = payload["package"]["acknowledgement"]["registration"]["engineJobId"]
    info = {"job":job,"basis":RELEASE,"authority":"a"*64,"inventory":"b"*64,"files":5,"allocatedBytes":100,
            "interruptedPackage":{"acknowledgementSha256":payload["package"]["readback"]["acknowledgementSha256"]}}
    info["plan"] = digest(info)
    _wire_write(sys.stdout,{"kind":"result","result":{"job":job,"plan":info["plan"],"mode":"preview","receipt":info}})
'''
    if fault == "modules":
        module_root = tmp_path / "python"
        module_root.mkdir(mode=0o700)
        (module_root / "driver_module_fixture.py").write_text("value = 313\n")
        # Emulate root's metadata in the otherwise real isolated subprocess.
        worker += "\n_original_lstat = Path.lstat\ndef _root_owned(path, *args, **kwargs):\n    values = list(_original_lstat(path, *args, **kwargs))\n    values[4] = 0\n    return os.stat_result(values)\nPath.lstat = _root_owned\nos.geteuid = lambda: 0\n"
    if fault == "sequence":
        worker = worker.replace('require(peer.alive(), "hub unavailable")', '_wire_write(sys.stdout,{"kind":"lease","sequence":999})', 1)
    if fault == "result":
        worker = worker.replace('"mode":"preview"', '"mode":"removed"')
    def sources(payload):
        packet = original_sources(payload)
        packet["source"] += worker
        packet["sourceSha256"] = _sha(packet["source"].encode())
        if fault == "codec": packet["sources"]["hz_cancelled_forensic.py"] += "\n# altered codec\n"
        if fault == "policy": packet["sources"]["progressive-checkpoint-authority.ts"] += "\n// unreviewed\n"
        assert str(Path(__file__).resolve().parents[1]) not in json.dumps(packet)
        events.append("transfer")
        return packet
    monkeypatch.setitem(g, "_driver_sources", sources)
    popen = subprocess.Popen
    def local_pipe(command, **kwargs):
        assert command[0] == "ssh" and "hz-solver2" in command
        assert "-c" in command[-1] and "python3" in command[-1]
        return popen([sys.executable, "-IB", "-c", g["DRIVER_BOOTSTRAP"]], **kwargs)
    monkeypatch.setattr(subprocess, "Popen", local_pipe)
    if fault in ("policy", "codec"):
        read_frame = g["_wire_read"]
        def verify_refusal(stream):
            message = read_frame(stream)
            reason = "checkpoint policy changed" if fault == "policy" else "forensic codec changed"
            assert message == {"kind": "error", "error": reason}
            return message
        monkeypatch.setitem(g, "_wire_read", verify_refusal)
    if fault in (None, "modules"):
        result = j.native["retire_interrupted_package"](j.package,
                    python_module_root=str(tmp_path / "python") if fault == "modules" else None)
        assert result["mode"] == "preview" and result["job"] == j.case.root.name
        assert alive_count >= 4
    else:
        reason = {"codec": "HZ interrupted driver failed", "policy": "HZ interrupted driver failed",
                  "hub": "lost Hub transaction", "sequence": "driver lease sequence differs",
                  "result": "HZ driver result differs"}[fault]
        with pytest.raises(ValueError, match=reason):
            j.native["retire_interrupted_package"](j.package)
    assert events == ["cloud", "transfer"] and calls[0] == "BEGIN" and calls[-1] == "ROLLBACK"
    assert not any(sql.startswith(("UPDATE", "INSERT", "DELETE")) for sql in calls)
    assert j.case.interrupted.exists() and not (j.sub / j.native["JOURNAL"]).exists()


def test_cancelled_forensic_driver_refuses_operations_host_path_before_transport(interrupted_retirement, monkeypatch):
    j = interrupted_retirement
    j.package["readback"]["proofPath"] = str(Path(__file__).resolve())
    def forbidden(*args, **kwargs): raise AssertionError("must not connect")
    monkeypatch.setitem(j.native["retire"].__globals__, "database", forbidden)
    with pytest.raises(ValueError, match="operations-host source"):
        j.native["retire_interrupted_package"](j.package)


def test_cancelled_forensic_driver_background_heartbeat_preserves_and_reports_authority(interrupted_retirement, monkeypatch):
    import threading
    j = interrupted_retirement
    g = j.native["retire"].__globals__
    monkeypatch.setitem(g, "DRIVER_HEARTBEAT", 0.01)
    pulse = threading.Event()
    def lost():
        pulse.set()
        return False
    with pytest.raises(ValueError, match="heartbeat failed"):
        with j.native["_driver_heartbeat"](lost):
            assert pulse.wait(2)


@pytest.mark.parametrize("fault", [None, "owner", "public-session", "public-root", "symlink-root", "symlink-file",
                                   "hardlink", "writable", "fifo", "mount"])
def test_cancelled_forensic_driver_scoped_python_module_root_before_imports(interrupted_retirement, tmp_path, monkeypatch, fault):
    import importlib.util
    j = interrupted_retirement
    g = j.native["retire"].__globals__
    module_root = tmp_path / "python"
    module_root.mkdir(mode=0o700)
    fixture_module = module_root / "driver_scope_fixture.py"
    fixture_module.write_text("value = 313\n")
    payload = {"package": j.package, "pythonModuleRoot": str(module_root)}
    # The governed executor is unprivileged. Emulate only root ownership of
    # real fixture inodes; every path, mode, link and mount check uses real IO.
    original_lstat = Path.lstat
    def owned(path, *args, **kwargs):
        st = original_lstat(path, *args, **kwargs)
        values = list(st)
        values[4] = 1000 if fault == "owner" and path == module_root else 0
        return os.stat_result(values)
    monkeypatch.setattr(Path, "lstat", owned)
    monkeypatch.setattr(sys, "path", list(sys.path))
    if fault == "public-session": tmp_path.chmod(0o755)
    elif fault == "public-root": module_root.chmod(0o755)
    elif fault == "symlink-root":
        other = tmp_path / "real-python"
        module_root.rename(other)
        module_root.symlink_to(other, target_is_directory=True)
    elif fault == "symlink-file":
        fixture_module.unlink()
        fixture_module.symlink_to(tmp_path / "proof.json")
    elif fault == "hardlink": (tmp_path / "other-copy").hardlink_to(fixture_module)
    elif fault == "writable": fixture_module.chmod(0o666)
    elif fault == "fifo":
        fixture_module.unlink()
        os.mkfifo(fixture_module)
    elif fault == "mount":
        original_text = Path.read_text
        def mount_table(path, *args, **kwargs):
            if path == Path("/proc/self/mountinfo"):
                return f"1 0 0:1 / / rw - tmpfs tmpfs rw\n2 1 0:1 /source {module_root} rw - tmpfs tmpfs rw\n"
            return original_text(path, *args, **kwargs)
        monkeypatch.setattr(Path, "read_text", mount_table)
    if fault is None:
        j.native["_driver_python_modules"](payload)
        assert sys.path[0] == str(module_root)
        assert importlib.util.find_spec("driver_scope_fixture").origin == str(fixture_module)
    else:
        with pytest.raises((ValueError, OSError)):
            j.native["_driver_python_modules"](payload)
        assert str(module_root) not in sys.path
    tmp_path.chmod(0o700)


def test_cancelled_forensic_driver_python_module_keyword_stays_scoped(interrupted_retirement, tmp_path, monkeypatch):
    import inspect
    j = interrupted_retirement
    public = j.native["retire_interrupted_package"]
    assert inspect.signature(public).parameters["python_module_root"].kind is inspect.Parameter.KEYWORD_ONLY
    assert inspect.signature(public).parameters["python_module_root"].default is None
    assert j.native["_driver_module_path"](j.package, str(tmp_path / "python")) == tmp_path / "python"
    for path in (str(tmp_path / "other/python"), str(tmp_path / "restore-1"), str(tmp_path / "../python"), "python"):
        with pytest.raises(ValueError):
            j.native["_driver_module_path"](j.package, path)
    monkeypatch.setattr(sys, "path", list(sys.path))
    before = list(sys.path)
    j.native["_driver_python_modules"]({"package": j.package, "pythonModuleRoot": None})
    assert sys.path == before


def test_cancelled_forensic_driver_live_scan_distinguishes_own_reads_and_real_users(interrupted_retirement, tmp_path, monkeypatch):
    j = interrupted_retirement
    g = j.native["retire"].__globals__
    monkeypatch.setitem(g, "VOLUME", tmp_path)
    original_glob = Path.glob
    processes = [Path("/proc") / str(os.getpid())]
    def scoped_proc(path, pattern):
        if path == Path("/proc"):
            return iter(processes)
        return original_glob(path, pattern)
    monkeypatch.setattr(Path, "glob", scoped_proc)
    before = j.case.interrupted.read_bytes()
    with j.case.interrupted.open("rb"):
        assert not j.native["_driver_live"](j.case.root.name)
    with j.case.interrupted.open("r+b"):
        assert j.native["_driver_live"](j.case.root.name)
    other = tmp_path / "foreign-process"
    (other / "fd").mkdir(parents=True)
    (other / "fd/7").symlink_to(j.case.interrupted)
    processes.append(other)
    assert j.native["_driver_live"](j.case.root.name)
    assert j.case.interrupted.read_bytes() == before


@pytest.mark.parametrize("authority", ["hub", "worker"])
def test_cancelled_forensic_driver_lost_authority_after_detach_retains_exact_stage(cancelled_forensic_driver, monkeypatch, authority):
    j = cancelled_forensic_driver()
    preview = j.driver.run()
    detach = j.native["N"]["detach"]
    def lose(root, stage):
        detach(root, stage)
        setattr(j.driver.state, authority, False)
    with monkeypatch.context() as patch:
        patch.setitem(j.native["N"], "detach", lose)
        with pytest.raises(ValueError):
            j.driver.run(preview["plan"])
    stage = j.sub / j.native["STAGE"]
    assert (stage / j.case.scope["evidencePath"] / j.case.interrupted.name).exists()
    assert (stage / j.case.module.HOLD).exists() and j.driver.state.record is None
    setattr(j.driver.state, authority, True)
    assert j.driver.run(preview["plan"])["mode"] == "removed"


def _cancelled_forensic_mesh_links(j):
    root = j.case.root
    target = root/'meshes/c2'/('recipe-'+'a'*64)/'constant/polyMesh'
    target.mkdir(parents=True)
    shutil.copyfile(j.case.evidence/'openfoam/constant/polyMesh/points',target/'points')
    # pipeline._link_mesh supplies the base case and each attempted transient.
    # Absolute container links intentionally do NOT resolve on this host.
    sources = [root/'cases/c2_u166/constant/polyMesh',*(root/f'cases/c2_u166/transient_a{i}/constant/polyMesh'
        for i in range(j.case.scope['deliveredAngleCount']+1))]
    for path in sources:
        path.parent.mkdir(parents=True,exist_ok=True)
        path.symlink_to('/data/airfoilfoam/jobs/'+root.name+'/'+str(target.relative_to(root)),target_is_directory=True)
    return sources,target


@pytest.mark.parametrize('fault',[
    'foreign-job','relative','dot-alias','double-slash','wrong-condition','bad-recipe','missing-target','target-file',
    'target-symlink','target-ancestor','source-ancestor','unattempted-index','uniform','nested-target-link',
    'evidence-link','link-hardlink','mesh-hardlink','link-swap','target-swap',
])
def test_cancelled_forensic_mesh_links_reject_every_other_shape(interrupted_retirement,monkeypatch,fault):
    j = interrupted_retirement
    links,target = _cancelled_forensic_mesh_links(j)
    link = links[-1]
    raw = os.readlink(link)
    original = j.case.interrupted.read_bytes()
    def replace(value):
        link.unlink()
        link.symlink_to(value)
    if fault=='foreign-job': replace(raw.replace(j.case.root.name,'00000000-0000-4000-8000-000000000001'))
    elif fault=='relative': replace('../../../../meshes/c2/recipe-'+'a'*64+'/constant/polyMesh')
    elif fault=='dot-alias': replace(raw.replace('/meshes/','/meshes/../meshes/'))
    elif fault=='double-slash': replace(raw.replace('/meshes/','//meshes/'))
    elif fault=='wrong-condition': replace(raw.replace('/c2/','/c3/'))
    elif fault=='bad-recipe': replace(raw.replace('recipe-'+'a'*64,'recipe-'+'a'*63))
    elif fault=='missing-target': shutil.rmtree(target)
    elif fault=='target-file':
        shutil.rmtree(target)
        target.write_bytes(b'not a directory')
    elif fault in ('target-symlink','target-ancestor','source-ancestor'):
        path = target if fault=='target-symlink' else target.parent if fault=='target-ancestor' else link.parent
        kept = path.with_name(path.name+'-original')
        path.rename(kept)
        path.symlink_to(kept,target_is_directory=True)
    elif fault=='unattempted-index':
        extra = j.case.root/f'cases/c2_u166/transient_a{j.case.scope["deliveredAngleCount"]+1}/constant/polyMesh'
        extra.parent.mkdir(parents=True)
        extra.symlink_to(raw)
    elif fault=='uniform': (link.parent/'uniform').symlink_to(raw)
    elif fault=='nested-target-link': (target/'nested').symlink_to(target/'points')
    elif fault=='evidence-link': (j.case.evidence/'openfoam/constant/polyMesh/extra').symlink_to(raw)
    elif fault=='link-hardlink': os.link(link,j.sub/'linked-symlink',follow_symlinks=False)
    elif fault=='mesh-hardlink': (j.sub/'linked-mesh').hardlink_to(target/'points')
    elif fault=='link-swap':
        readlink = os.readlink
        def changed(path,*args,**kwargs):
            value = readlink(path,*args,**kwargs)
            if path=='': replace(raw)
            return value
        monkeypatch.setattr(os,'readlink',changed)
    elif fault=='target-swap':
        import contextlib
        directory = j.native['quarantine_directory']
        @contextlib.contextmanager
        def swapped(root,relative,mesh):
            with directory(root,relative,mesh) as opened:
                if relative==target.relative_to(root):
                    target.rename(target.with_name('replaced-polyMesh'))
                    target.mkdir()
                yield opened
        monkeypatch.setitem(j.native['retire'].__globals__,'quarantine_directory',swapped)
    with pytest.raises((ValueError,OSError)):
        j.check()
    assert j.case.interrupted.read_bytes()==original
    assert not (j.sub/j.native['JOURNAL']).exists()


@pytest.mark.parametrize('where',['jobs','owner','mesh-parent','mesh','fd-mount'])
def test_cancelled_forensic_mesh_links_refuse_same_device_mount_aliases(interrupted_retirement,monkeypatch,where):
    j = interrupted_retirement
    _,target = _cancelled_forensic_mesh_links(j)
    path = {'jobs':j.case.root.parent,'owner':j.case.root,'mesh-parent':target.parent,'mesh':target,'fd-mount':target}[where]
    original_read = Path.read_text
    def mount_info(source,*args,**kwargs):
        if source==Path('/proc/self/mountinfo'):
            return '1 0 0:1 / / rw - tmpfs tmpfs rw\n'+('' if where=='fd-mount' else
                '2 1 0:1 /source '+str(path).replace(' ','\\040')+' rw - tmpfs tmpfs rw\n')
        if where=='fd-mount' and source.parent==Path('/proc/self/fdinfo') and os.readlink('/proc/self/fd/'+source.name)==str(target):
            return 'mnt_id:\t999999999\n'
        return original_read(source,*args,**kwargs)
    monkeypatch.setattr(Path,'read_text',mount_info)
    with pytest.raises(ValueError,match='mounted quarantine'):
        j.check()
    assert j.case.interrupted.exists() and not (j.sub/j.native['JOURNAL']).exists()


@pytest.mark.parametrize('boundary',['journal','detached','resumed','partial-unlink'])
def test_cancelled_forensic_mesh_links_bind_plan_and_detached_recovery(interrupted_retirement,monkeypatch,boundary):
    j = interrupted_retirement
    links,target = _cancelled_forensic_mesh_links(j)
    preview = j.check()
    detach = j.native['N']['detach']
    if boundary=='journal':
        save = j.native['save_journal']
        def mutate(*args):
            save(*args)
            (target/'points').write_bytes(b'changed mesh')
        with monkeypatch.context() as patch:
            patch.setitem(j.native['retire'].__globals__,'save_journal',mutate)
            with pytest.raises(ValueError,match='before detach'): j.check(preview['plan'])
        source = j.case.root
    else:
        def interrupted(root,stage):
            detach(root,stage)
            if boundary=='detached':
                path = stage/links[-1].relative_to(root)
                path.unlink()
                path.symlink_to(os.readlink(links[0]) if os.path.lexists(links[0]) else
                    '/data/airfoilfoam/jobs/'+root.name+'/meshes/c2/recipe-'+'b'*64+'/constant/polyMesh')
            if boundary=='resumed': raise InterruptedError('after detach')
        with monkeypatch.context() as patch:
            patch.setitem(j.native['N'],'detach',interrupted)
            if boundary=='partial-unlink':
                remove = shutil.rmtree
                def partial(path,*args,**kwargs):
                    if Path(path)==j.sub/j.native['STAGE']:
                        (Path(path)/target.relative_to(j.case.root)/'points').unlink()
                        raise InterruptedError('during unlink')
                    return remove(path,*args,**kwargs)
                partial.avoids_symlink_attacks = remove.avoids_symlink_attacks
                patch.setattr(shutil,'rmtree',partial)
            with pytest.raises((ValueError,OSError)): j.check(preview['plan'])
        source = j.sub/j.native['STAGE']
        if boundary=='resumed':
            j.refresh(2)
            assert j.check(preview['plan'])==preview
            assert not source.exists()
            return
    assert (source/j.case.scope['evidencePath']/j.case.interrupted.name).is_file()
    assert (source/j.case.module.HOLD).is_file()
    with pytest.raises((ValueError,OSError)): j.check(preview['plan'])


def _cancelled_forensic_continuation(j):
    from airfoilfoam.config import Settings
    from airfoilfoam.models import JobResult
    from airfoilfoam.storage import JobStore
    result = json.loads((j.case.root/'result.json').read_bytes())
    for polar in result['polars']:
        polar.update(speed=166.0,chord=2.0,reynolds=2_000_000.0,mach=None)
        for collection in ('points','attempts'):
            for point in polar[collection]:
                for artifact in point.get('evidence_artifacts',[]):
                    artifact['mime_type']='application/json' if artifact['kind']=='manifest' else 'application/zstd'
    store = JobStore(Settings(_env_file=None,data_dir=j.case.root.parent.parent))
    store.write_result(JobResult.model_validate(result))
    folder = j.case.root/'continuation-metadata'
    return folder/(hashlib.sha256(b'c2_u166').hexdigest()+'.json')


@pytest.mark.parametrize('fault',[
    'basename','case','schema-bool','job','requested-engine','engine','physical','omitted-point','history','extra',
    'duplicate-json','nonfinite','empty','oversized','extra-file','nested','symlink','directory-alias','hardlink',
])
def test_cancelled_forensic_continuation_requires_exact_authoritative_projection(interrupted_retirement,monkeypatch,fault):
    j = interrupted_retirement
    path = _cancelled_forensic_continuation(j)
    raw = j.case.interrupted.read_bytes()
    value = json.loads(path.read_bytes())
    if fault=='basename': path.rename(path.with_name('wrong.json'))
    elif fault=='case': value['case_slug']='foreign'
    elif fault=='schema-bool': value['schema_version']=True
    elif fault=='job': value['job_id']='00000000-0000-4000-8000-000000000001'
    elif fault=='requested-engine': value['requested_engine']={'foreign':True}
    elif fault=='engine': value['engine']={'foreign':True}
    elif fault=='physical': value['polars'][0]['speed']+=1
    elif fault=='omitted-point': value['polars'][0]['attempts'].pop()
    elif fault=='history': value['polars'][0]['attempts'][0]['force_history']={'t':[0],'cl':[9]}
    elif fault=='extra': value['unreported']='keep'
    elif fault=='duplicate-json': path.write_bytes(b'{"schema_version":1,'+path.read_bytes()[1:])
    elif fault=='nonfinite': path.write_bytes(path.read_bytes().replace(b'166.0',b'NaN'))
    elif fault=='empty': path.write_bytes(b'')
    elif fault=='oversized':
        with path.open('r+b') as stream: stream.truncate(64*1024**2+1)
    elif fault=='extra-file': (path.parent/'unreported.json').write_bytes(b'{}')
    elif fault=='nested': (path.parent/'nested').mkdir()
    elif fault=='symlink':
        kept=path.with_name('original')
        path.rename(kept)
        path.symlink_to(kept)
    elif fault=='directory-alias':
        original=path.parent.with_name('metadata-original')
        path.parent.rename(original)
        path.parent.symlink_to(original,target_is_directory=True)
    elif fault=='hardlink': (j.sub/'metadata-hardlink').hardlink_to(path)
    if fault in {'case','schema-bool','job','requested-engine','engine','physical','omitted-point','history','extra'}:
        j.write(path,value)
    with pytest.raises((ValueError,OSError)):
        j.check()
    assert j.case.interrupted.read_bytes()==raw
    assert not (j.sub/j.native['JOURNAL']).exists()


@pytest.mark.parametrize('boundary',['journal','detached','resumed','metadata-and-result'])
def test_cancelled_forensic_continuation_seals_rechecked_through_detach(interrupted_retirement,monkeypatch,boundary):
    j = interrupted_retirement
    path = _cancelled_forensic_continuation(j)
    preview = j.check()
    original = j.case.interrupted.read_bytes()
    if boundary=='journal':
        save=j.native['save_journal']
        def changed(*args):
            save(*args)
            path.write_bytes(path.read_bytes()+b' ')
        with monkeypatch.context() as patch:
            patch.setitem(j.native['retire'].__globals__,'save_journal',changed)
            with pytest.raises(ValueError): j.check(preview['plan'])
        assert j.case.interrupted.read_bytes()==original
    else:
        detach=j.native['N']['detach']
        def detached(root,stage):
            detach(root,stage)
            metadata=stage/path.relative_to(root)
            if boundary=='resumed': raise InterruptedError('after detach')
            if boundary=='metadata-and-result':
                result=json.loads((stage/'result.json').read_bytes())
                result['engine']={'unreported':True}
                j.write(stage/'result.json',result)
                sidecar=json.loads(metadata.read_bytes())
                sidecar['engine']=result['engine']
                j.write(metadata,sidecar)
            else: metadata.write_bytes(metadata.read_bytes()+b' ')
        with monkeypatch.context() as patch:
            patch.setitem(j.native['N'],'detach',detached)
            with pytest.raises((ValueError,OSError)): j.check(preview['plan'])
        stage=j.sub/j.native['STAGE']
        if boundary=='resumed':
            j.refresh(2)
            assert j.check(preview['plan'])==preview
            assert not stage.exists()
            return
        assert (stage/j.case.scope['evidencePath']/j.case.interrupted.name).read_bytes()==original
        with pytest.raises((ValueError,OSError)): j.check(preview['plan'])


def test_cancelled_forensic_mesh_sibling_files_share_verified_directory_probes(interrupted_retirement,monkeypatch,capsys):
    j=interrupted_retirement
    _,target=_cancelled_forensic_mesh_links(j)
    actual=Path.read_text
    reads={'mountinfo':0,'fdinfo':0}
    def measured(path,*args,**kwargs):
        if path==Path('/proc/self/mountinfo'): reads['mountinfo']+=1
        elif path.parent==Path('/proc/self/fdinfo'): reads['fdinfo']+=1
        return actual(path,*args,**kwargs)
    monkeypatch.setattr(Path,'read_text',measured)
    j.check()
    before=dict(reads)
    for index in range(128): (target/f'field{index}').write_bytes(b'owned mesh field\n')
    reads.update(mountinfo=0,fdinfo=0)
    j.check()
    assert reads==before, 'sibling fields repeated ancestor or mount probes'
    # Each leaf is still hashed independently; an edit must change the plan.
    first=j.check()
    (target/'field64').write_bytes(b'changed field\n')
    assert j.check()['plan']!=first['plan']
    with capsys.disabled(): print('quarantine sibling probe counts '+json.dumps(before,sort_keys=True),flush=True)
