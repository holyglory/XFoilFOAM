"""Real native one-shot frame/restore coverage, separate from hub custody tests.

The existing closed-retention integration suite covers the installed DB/ordinary
preview verifier. These tests exercise the new isolated consumer with genuine
native archives; no object-store transport or solver fixture is used.
"""
from copy import deepcopy
import base64
import hashlib
import inspect
import io
import json
import os
from pathlib import Path
import signal
import struct
import subprocess
import sys
import time
from types import SimpleNamespace

import google_crc32c
import pytest

from airfoilfoam import evidence_store as native
from airfoilfoam import processor_file_probe as probe
from airfoilfoam import processor_file_restore as custody


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def crc(raw):
    return base64.b64encode(google_crc32c.Checksum(raw).digest()).decode("ascii")


@pytest.fixture
def bundle(tmp_path):
    source = {
        "instanceId": "00000001-1111-4111-8111-111111111111",
        "solverId": "00000002-1111-4111-8111-111111111111",
        "engineJobId": "00000003-1111-4111-8111-111111111111",
        "planSha256": "a" * 64, "readbackSha256": "b" * 64, "scientificSha256": "c" * 64,
        "casePath": "cases/probe_consumer/transient_a0",
    }
    data = tmp_path / "solver"
    tree = data / "jobs" / source["engineJobId"]
    rows = []
    for rank in range(2):
        for field in ("p", "U"):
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
    (tree / custody.MANIFEST_NAME).write_bytes(manifest_raw)
    record = native.create_tar_zst(tree, tmp_path / "fixture.tar.zst", level=10)
    archive_raw = record.path.read_bytes()
    count, membership = native.manifest_bundle_member_set_sha256(manifest_raw)
    scope = {"schemaVersion": 1, "purpose": custody.PURPOSE, "source": source,
             "latestTime": "0.5", "rankCount": 2,
             "archive": {"sha256": record.stored_sha256, "byteSize": record.stored_size,
                         "tarSha256": record.tar_sha256, "tarByteSize": record.tar_size},
             "manifest": {"sha256": sha(manifest_raw), "byteSize": len(manifest_raw),
                          "closedMemberCount": count, "closedMemberSetSha256": membership}}
    scope_raw = custody._json_bytes(scope)
    scope_sha = sha(scope_raw)
    pointer = native.RemoteEvidencePointer(
        bucket="processor-probe-fixture", object_key=f"{custody.PREFIX}/sha256/{record.stored_sha256[:2]}/{record.stored_sha256}.tar.zst",
        generation=2**64 - 2, stored_sha256=record.stored_sha256, stored_size=record.stored_size,
        tar_sha256=record.tar_sha256, tar_size=record.tar_size, crc32c=crc(archive_raw), zstd_level=10,
        created_at="1970-01-01T00:00:00+00:00")

    def reference(name, raw, generation):
        return {"bucket": pointer.bucket, "objectKey": f"{custody.PREFIX}/associations/{scope_sha}/{name}",
                "generation": str(generation), "sha256": sha(raw), "byteSize": len(raw), "crc32c": crc(raw)}

    proof = custody._proof(scope_sha, scope, pointer, reference(custody.MANIFEST_NAME, manifest_raw, 2**53 + 7),
                           reference("scope.json", scope_raw, 2**53 + 9))
    receipt = {**proof, "proofObject": reference("proof.json", custody._json_bytes(proof), 2**64 - 1)}
    receipt_raw = custody._json_bytes(receipt)
    pins = {"source": source, "scopeSha256": scope_sha, "receiptSha256": sha(receipt_raw),
            "generation": str(pointer.generation), "proofGeneration": receipt["proofObject"]["generation"]}
    prefix = probe.HEADER.pack(b"XFP1", len(scope_raw), len(receipt_raw), len(manifest_raw), len(archive_raw))
    parts = (scope_raw, receipt_raw, manifest_raw, archive_raw)
    scratch = tmp_path / "scratch"
    scratch.mkdir(mode=0o700)
    originals = {path: (path.read_bytes(), custody._identity(path.stat())) for path in tree.rglob("*") if path.is_file()}
    return SimpleNamespace(pins=pins, parts=parts, prefix=prefix, frame=prefix + b"".join(parts), data=data,
                           scratch=scratch, originals=originals, manifest=manifest)


def consume(state, frame=None, pins=None):
    return probe.consume_processor_frame(io.BytesIO(state.frame if frame is None else frame),
                                         state.pins if pins is None else pins,
                                         data_root=state.data, scratch_parent=state.scratch)


def unchanged(state):
    assert list(state.scratch.iterdir()) == []
    for path, (raw, identity) in state.originals.items():
        assert path.read_bytes() == raw
        assert custody._identity(path.stat()) == identity
    assert not list(state.data.rglob("closed_progressive_working_file_restores"))


def test_exact_frame_restores_every_member_with_large_native_pins_and_preserves_originals(bundle, monkeypatch):
    real = custody.verified_processor_archive
    calls = []

    def verify(*args, **kwargs):
        result = real(*args, **kwargs)
        assert result["files"][0]["mtimeNs"] == 1_700_000_000_123456789
        assert kwargs["generation"] == str(2**64 - 2)
        assert kwargs["source"] == bundle.pins["source"]
        restored = kwargs["work"] / "restore"
        for row in result["files"]:
            assert sha((restored / row["path"]).read_bytes()) == row["sha256"]
        calls.append(True)
        return result

    monkeypatch.setattr(custody, "verified_processor_archive", verify)
    monkeypatch.setattr(native, "EvidenceObjectStore", lambda *a, **k: pytest.fail("consumer must not load a cloud store"))
    result = consume(bundle)
    assert calls == [True]
    assert result == {
        "version": 1, "preview": True, "verified": True,
        "requestSha256": sha(probe._compact(bundle.pins)),
        "sourceSha256": sha(custody._json_bytes(bundle.pins["source"])),
        "scopeSha256": bundle.pins["scopeSha256"], "receiptSha256": bundle.pins["receiptSha256"],
        "manifestSha256": sha(bundle.parts[2]), "archiveSha256": sha(bundle.parts[3]),
        "memberSetSha256": json.loads(bundle.parts[0])["manifest"]["closedMemberSetSha256"],
        "authorizesRegistration": False, "authorizesCleanup": False,
    }
    assert not any(word in json.dumps(result) for word in ("bucket", "objectKey", "mtimeNs", "processor0"))
    unchanged(bundle)


@pytest.mark.parametrize("part", ["scopeSha256", "receiptSha256", "generation", "proofGeneration", "casePath", "instanceId", "planSha256", "scientificSha256", "readbackSha256"])
def test_independent_pins_cannot_be_substituted(bundle, part):
    pins = deepcopy(bundle.pins)
    if part in {"scopeSha256", "receiptSha256"}:
        pins[part] = "d" * 64
    elif part in {"generation", "proofGeneration"}:
        pins[part] = "1"
    elif part == "casePath":
        pins["source"][part] = "cases/another_case/transient_a0"
    elif part == "instanceId":
        pins["source"][part] = "10000001-1111-4111-8111-111111111111"
    else:
        pins["source"][part] = "d" * 64
    with pytest.raises(ValueError):
        consume(bundle, pins=pins)
    unchanged(bundle)


@pytest.mark.parametrize("index,limit", [(1, custody.MAX_SCOPE_BYTES), (2, custody.MAX_RECEIPT_BYTES),
                                         (3, custody.MAX_MANIFEST_BYTES), (4, custody.MAX_STORED_BYTES)])
@pytest.mark.parametrize("out_of_bounds", ["zero", "above"])
def test_component_bounds_are_checked_before_reading_any_component(bundle, index, limit, out_of_bounds):
    values = list(probe.HEADER.unpack(bundle.prefix))
    values[index] = 0 if out_of_bounds == "zero" else limit + 1
    stream = io.BytesIO(probe.HEADER.pack(*values))
    with pytest.raises(ValueError, match="bounds"):
        probe.consume_processor_frame(stream, bundle.pins, data_root=bundle.data, scratch_parent=bundle.scratch)
    assert stream.tell() == 24
    unchanged(bundle)


@pytest.mark.parametrize("fault", ["magic", "short-header", "short-scope", "short-receipt", "short-manifest", "short-archive", "tail", "corrupt-archive", "swapped"])
def test_bad_frames_never_fall_back_to_existing_originals(bundle, fault):
    frame = bundle.frame
    if fault == "magic":
        frame = b"XFP2" + frame[4:]
    elif fault == "short-header":
        frame = frame[:23]
    elif fault.startswith("short-"):
        index = ["scope", "receipt", "manifest", "archive"].index(fault[6:])
        frame = frame[:24 + sum(len(part) for part in bundle.parts[:index + 1]) - 1]
    elif fault == "tail":
        frame += b"\x00"
    elif fault == "corrupt-archive":
        frame = frame[:-1] + bytes([frame[-1] ^ 1])
    elif fault == "swapped":
        frame = bundle.prefix + bundle.parts[1] + bundle.parts[0] + b"".join(bundle.parts[2:])
    with pytest.raises((ValueError, native.EvidenceStoreError)):
        consume(bundle, frame=frame)
    unchanged(bundle)


def test_capacity_refusal_precedes_archive_copy_and_removes_only_new_scratch(bundle, monkeypatch):
    monkeypatch.setattr(probe, "_safe_extraction_capacity", lambda _path: 0)
    stream = io.BytesIO(bundle.frame)
    with pytest.raises(ValueError, match="capacity"):
        probe.consume_processor_frame(stream, bundle.pins, data_root=bundle.data, scratch_parent=bundle.scratch)
    assert stream.tell() == 24 + sum(map(len, bundle.parts[:3]))
    unchanged(bundle)


@pytest.mark.parametrize("link", ["scratch", "solver"])
def test_symlink_directory_components_are_refused(bundle, tmp_path, link):
    alias = tmp_path / "alias"
    alias.symlink_to(bundle.scratch if link == "scratch" else bundle.data, target_is_directory=True)
    with pytest.raises(OSError):
        probe.consume_processor_frame(io.BytesIO(bundle.frame), bundle.pins,
                                     data_root=alias if link == "solver" else bundle.data,
                                     scratch_parent=alias if link == "scratch" else bundle.scratch)
    unchanged(bundle)


def test_scratch_inside_solver_data_is_refused(bundle):
    with pytest.raises(ValueError, match="outside solver data"):
        probe.consume_processor_frame(io.BytesIO(bundle.frame), bundle.pins, data_root=bundle.data, scratch_parent=bundle.data)
    unchanged(bundle)


@pytest.mark.parametrize("change", [
    lambda p: p.update(extra="no"), lambda p: p.pop("proofGeneration"),
    lambda p: p["source"].update(extra="no"), lambda p: p["source"].update(instanceId="hz-solver2"),
    lambda p: p["source"].update(engineJobId=p["source"]["engineJobId"].upper().replace("00000003", "AAAAAAAA")),
    lambda p: p.update(generation="0"), lambda p: p.update(generation="01"),
    lambda p: p.update(generation=str(2**64)), lambda p: p.update(proofGeneration=1),
    lambda p: p.update(scopeSha256="A" * 64), lambda p: p["source"].update(casePath="cases/../transient_a0"),
])
def test_request_has_no_defaults_extras_or_noncanonical_pins(bundle, change):
    pins = deepcopy(bundle.pins)
    change(pins)
    with pytest.raises(ValueError):
        probe.parse_pins(probe._compact(pins).decode())


def test_compact_request_rejects_duplicate_fields_and_whitespace(bundle):
    raw = probe._compact(bundle.pins).decode()
    for bad in (raw + "\n", " " + raw, raw[:-1] + ',"generation":"1"}'):
        with pytest.raises(ValueError):
            probe.parse_pins(bad)


def command(bundle, setup=""):
    source_root = Path(__file__).resolve().parents[3] / "src"
    script = ("import sys; from pathlib import Path; sys.path.insert(0,sys.argv.pop(1)); "
              "data=Path(sys.argv.pop(1)); scratch=Path(sys.argv.pop(1)); "
              "from airfoilfoam.processor_file_probe import main\n" + setup +
              "\nmain(data_root=data,scratch_parent=scratch)")
    return [sys.executable, "-IB", "-c", script, str(source_root), str(bundle.data), str(bundle.scratch),
            "--preview", probe._compact(bundle.pins).decode()]


def test_isolated_native_command_accepts_only_preview_and_has_no_provider_environment(bundle):
    env = {"PATH": os.environ.get("PATH", ""), "AIRFOILFOAM_DEPLOYMENT_ROLE": "remote-solver"}
    completed = subprocess.run(command(bundle), input=bundle.frame, capture_output=True, env=env, timeout=10)
    assert completed.returncode == 0, completed.stdout
    assert json.loads(completed.stdout)["result"]["verified"] is True
    for mode in ("--apply", "--preview-extra"):
        argv = command(bundle)
        argv[-2] = mode
        refused = subprocess.run(argv, input=bundle.frame, capture_output=True, env=env, timeout=10)
        assert refused.returncode == 1
        assert json.loads(refused.stdout) == {"refused": "Processor archive probe refused"}
    denied = subprocess.run(command(bundle), input=bundle.frame, capture_output=True, env={"PATH": env["PATH"]}, timeout=10)
    assert denied.returncode == 1
    unchanged(bundle)


def _interrupt_probe_at(checkpoint, signum, originals):
    """Inject real signals in the isolated peer, without changing its entrypoint."""
    from contextlib import contextmanager
    import os
    from pathlib import Path
    import sys
    from airfoilfoam import processor_file_probe as peer

    fired = set()

    def interrupt(at):
        if at in fired or not (checkpoint == at or checkpoint == "repeat" and at in {"mkdir", "cleanup"}):
            return
        fired.add(at)
        sys.stderr.write(f"injected:{at}\n")
        sys.stderr.flush()
        os.kill(os.getpid(), signum)

    real_mkdir, real_stat, real_unlink = os.mkdir, os.stat, os.unlink
    real_directory, real_rmtree = peer.custody._directory, peer.shutil.rmtree

    def own_name(name, kwargs):
        return isinstance(name, str) and name.startswith("processor-probe-") and kwargs.get("dir_fd") is not None

    def mkdir(name, *args, **kwargs):
        result = real_mkdir(name, *args, **kwargs)
        if own_name(name, kwargs):
            interrupt("mkdir")  # The name exists, but mkdir has not returned yet.
        return result

    def directory_stat(name, *args, **kwargs):
        result = real_stat(name, *args, **kwargs)
        if own_name(name, kwargs):
            interrupt("identity")  # The caller has not recorded its inode yet.
        return result

    @contextmanager
    def directory(path):
        with real_directory(path) as descriptor:
            own = Path(path).name.startswith("processor-probe-")
            if own:
                interrupt("enter")  # A partially entered private-directory context.
            try:
                yield descriptor
            finally:
                if own:
                    interrupt("exit")

    def rmtree(name, *args, **kwargs):
        if own_name(name, kwargs):
            # Cleanup must unlink this private alias, never traverse solver data.
            os.symlink(str(originals), name + "/original-data", target_is_directory=True, dir_fd=kwargs["dir_fd"])
            interrupt("cleanup")
        return real_rmtree(name, *args, **kwargs)

    def unlink(name, *args, **kwargs):
        result = real_unlink(name, *args, **kwargs)
        if name == peer.custody.ARCHIVE_NAME and kwargs.get("dir_fd") is not None:
            interrupt("unlink")  # Removal has already begun, before rmtree finishes.
        return result

    os.mkdir, os.stat, os.unlink = mkdir, directory_stat, unlink
    peer.custody._directory, peer.shutil.rmtree = directory, rmtree


@pytest.mark.parametrize("checkpoint", ["copy", "mkdir", "identity", "enter", "exit", "cleanup", "unlink", "repeat"])
@pytest.mark.parametrize("interruption", [signal.SIGTERM, signal.SIGALRM])
def test_interruption_unwinds_private_scratch_and_never_touches_originals(bundle, interruption, checkpoint):
    if checkpoint != "copy":
        setup = inspect.getsource(_interrupt_probe_at) + f"\n_interrupt_probe_at({checkpoint!r}, {int(interruption)}, data)\n"
        completed = subprocess.run(command(bundle, setup), input=bundle.frame, capture_output=True, timeout=5,
                                   env={"PATH": os.environ.get("PATH", ""), "AIRFOILFOAM_DEPLOYMENT_ROLE": "remote-solver"})
        assert completed.returncode == 1
        assert json.loads(completed.stdout) == {"refused": "Processor archive probe refused"}
        expected = [checkpoint] if checkpoint != "repeat" else ["mkdir", "cleanup"]
        assert completed.stderr == "".join(f"injected:{at}\n" for at in expected).encode()
        unchanged(bundle)
        return

    child = subprocess.Popen(command(bundle), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             env={"PATH": os.environ.get("PATH", ""), "AIRFOILFOAM_DEPLOYMENT_ROLE": "remote-solver"})
    try:
        child.stdin.write(bundle.prefix + b"".join(bundle.parts[:3]))
        child.stdin.flush()
        until = time.monotonic() + 5
        while time.monotonic() < until and not list(bundle.scratch.iterdir()) and child.poll() is None:
            time.sleep(0.01)
        assert list(bundle.scratch.iterdir()), "native peer never reached its bounded copy"
        child.send_signal(interruption)
        # Keep stdin open until refusal: closing it via communicate first could
        # turn a blocked/masked signal into an unrelated truncated-frame failure.
        child.wait(timeout=5)
        output, error = child.communicate(timeout=5)
        assert child.returncode == 1
        assert json.loads(output) == {"refused": "Processor archive probe refused"}
        assert not error
    finally:
        if child.poll() is None:
            child.kill()
        child.wait(timeout=5)
    unchanged(bundle)
