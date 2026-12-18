"""API regressions for verified remote-only solver evidence."""

from __future__ import annotations

import base64
import hashlib
import hmac
import importlib.util
import io
import json
import shutil
import time
import uuid
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from airfoilfoam.api import main as api_main
from airfoilfoam.evidence_runtime import EVIDENCE_POINTER_NAME
from airfoilfoam.evidence_store import (
    EvidenceHydrationError,
    create_tar_zst,
    manifest_bundle_member_set_sha256,
)
from airfoilfoam.held_raw_restore import MARKER_NAME
from airfoilfoam.storage import JobStore


HELD_CONTROL_TOKEN = "held-raw-test-control-token-with-more-than-32-bytes"


@pytest.fixture
def client() -> TestClient:
    return TestClient(api_main.app)


@pytest.fixture
def remote_case() -> tuple[str, Path, Path]:
    store = JobStore()
    job_id = f"api-remote-evidence-{uuid.uuid4().hex}"
    case_dir = store.case_dir(job_id, "case-1")
    evidence_dir = case_dir / "evidence"
    evidence_dir.mkdir(parents=True)
    (evidence_dir / EVIDENCE_POINTER_NAME).write_text("{}", encoding="utf-8")
    try:
        yield job_id, case_dir, evidence_dir
    finally:
        shutil.rmtree(store.job_dir(job_id), ignore_errors=True)


def _write_manifest(evidence_dir: Path, members: list[str], *, start=1.0, end=2.0) -> None:
    (evidence_dir / "evidence_manifest.json").write_text(
        json.dumps(
            {
                "schemaVersion": 2,
                "windowStart": start,
                "windowEnd": end,
                "files": [
                    {"path": path, "byteSize": 1, "sha256": "0" * 64}
                    for path in members
                ],
            }
        ),
        encoding="utf-8",
    )


def _write_pointer(evidence_dir: Path, archive: bytes) -> dict[str, object]:
    stored_sha256 = hashlib.sha256(archive).hexdigest()
    payload: dict[str, object] = {
        "schemaVersion": 1,
        "format": "tar+zstd",
        "bucket": "airfoils-pro-storage-bucket",
        "objectKey": f"sha256/{stored_sha256[:2]}/{stored_sha256}.tar.zst",
        "generation": "18446744073709551615",
        "storedSha256": stored_sha256,
        "storedSize": len(archive),
        "tarSha256": hashlib.sha256(b"tar stream").hexdigest(),
        "tarSize": 128,
        "crc32c": "AAAAAA==",
        "zstdLevel": 10,
        "createdAt": "2026-07-17T08:00:00.000Z",
    }
    (evidence_dir / EVIDENCE_POINTER_NAME).write_text(
        json.dumps(payload), encoding="utf-8"
    )
    return payload


def _expected_pointer_params(pointer: dict[str, object]) -> dict[str, object]:
    return {
        "expected_bucket": pointer["bucket"],
        "expected_object_key": pointer["objectKey"],
        "expected_generation": pointer["generation"],
        "expected_stored_sha256": pointer["storedSha256"],
        "expected_stored_size": pointer["storedSize"],
    }


@pytest.fixture
def held_client(monkeypatch, tmp_path) -> tuple[TestClient, object]:
    from airfoilfoam import held_raw_restore

    settings = api_main.get_settings().model_copy(
        update={"control_plane_token": HELD_CONTROL_TOKEN, "data_dir": tmp_path / "data"}
    )
    temporary_directory = held_raw_restore.tempfile.TemporaryDirectory
    monkeypatch.setattr(held_raw_restore, "tempfile", SimpleNamespace(
        TemporaryDirectory=lambda **kwargs: temporary_directory(dir=tmp_path, **kwargs),
    ))
    monkeypatch.setattr(api_main, "get_settings", lambda: settings)
    with TestClient(api_main.create_app()) as local_client:
        yield local_client, settings


@pytest.fixture
def held_case(held_client):
    _client, settings = held_client
    store = JobStore(settings)
    job_id = str(uuid.uuid4())
    case_slug = "cfoil_ufoil/a1"
    evidence_path = f"cases/{case_slug}/evidence"
    evidence_dir = store.case_dir(job_id, case_slug) / "evidence"
    member = "openfoam/logs/held.log"
    member_path = evidence_dir / member
    member_bytes = b"authenticated held duplicate\n"
    member_path.parent.mkdir(parents=True)
    member_path.write_bytes(member_bytes)
    manifest_bytes = json.dumps(
        {
            "schemaVersion": 2,
            "files": [
                {
                    "path": member,
                    "byteSize": len(member_bytes),
                    "sha256": hashlib.sha256(member_bytes).hexdigest(),
                }
            ],
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    (evidence_dir / "evidence_manifest.json").write_bytes(manifest_bytes)
    archive = create_tar_zst(
        evidence_dir,
        evidence_dir / "engine_evidence.tar.zst",
        level=settings.evidence_zstd_level,
    )

    marker = {
        "schemaVersion": 1,
        "jobId": job_id,
        "evidencePath": evidence_path,
        "scopeSha256": "1" * 64,
        "planSha256": "2" * 64,
        "archiveSha256": archive.stored_sha256,
        "archiveBytes": archive.stored_size,
        "tarSha256": archive.tar_sha256,
        "tarBytes": archive.tar_size,
        "manifestSha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "manifestBytes": len(manifest_bytes),
    }
    signed = json.dumps(
        marker,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("utf-8")
    marker["signature"] = hmac.new(
        HELD_CONTROL_TOKEN.encode("utf-8"),
        b"held-raw-v1\n" + signed,
        hashlib.sha256,
    ).hexdigest()
    marker_path = store.job_dir(job_id) / MARKER_NAME
    marker_path.write_text(
        json.dumps(marker, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    member_path.unlink()
    try:
        yield {
            "job_id": job_id,
            "member": member,
            "evidence_path": evidence_path,
            "evidence_dir": evidence_dir,
            "member_path": member_path,
            "archive_path": evidence_dir / "engine_evidence.tar.zst",
            "manifest_path": evidence_dir / "evidence_manifest.json",
            "marker_path": marker_path,
            "marker": marker,
        }
    finally:
        shutil.rmtree(store.job_dir(job_id), ignore_errors=True)


def test_job_file_reads_signed_held_member_from_local_archive(
    held_client, held_case
):
    client, _settings = held_client
    response = client.get(
        f"/jobs/{held_case['job_id']}/files/{held_case['evidence_path']}/{held_case['member']}"
    )
    assert response.status_code == 200, response.text
    assert response.content == b"authenticated held duplicate\n"
    assert response.headers["x-content-sha256"] == hashlib.sha256(response.content).hexdigest()
    assert response.headers["x-held-source"] == "local-archive"
    assert response.headers["x-held-plan"] == held_case["marker"]["planSha256"]
    assert held_case["marker"]["signature"] not in response.text


def test_held_raw_preflight_requires_control_bearer_and_reads_archive(
    held_client, held_case
):
    client, _settings = held_client
    path = f"/jobs/{held_case['job_id']}/files/{held_case['evidence_path']}/{held_case['member']}"
    unauthorized = client.get(path, headers={"x-held-raw-preflight": "1"})
    assert unauthorized.status_code == 401

    held_case["member_path"].write_bytes(b"mutable expanded duplicate")
    response = client.get(
        path,
        headers={
            "x-held-raw-preflight": "1",
            "Authorization": f"Bearer {HELD_CONTROL_TOKEN}",
        },
    )
    assert response.status_code == 200, response.text
    assert response.content == b"authenticated held duplicate\n"
    assert response.headers["x-content-sha256"] == hashlib.sha256(response.content).hexdigest()
    assert response.headers["x-held-source"] == "local-archive"
    assert response.headers["x-held-plan"] == held_case["marker"]["planSha256"]


def test_held_raw_rejects_tampered_marker_archive_and_manifest_pins(
    held_client, held_case
):
    client, _settings = held_client
    path = f"/jobs/{held_case['job_id']}/files/{held_case['evidence_path']}/{held_case['member']}"

    marker = json.loads(held_case["marker_path"].read_text(encoding="utf-8"))
    marker["signature"] = "f" * 64
    held_case["marker_path"].write_text(json.dumps(marker), encoding="utf-8")
    assert client.get(path).status_code == 404

    held_case["marker_path"].write_text(
        json.dumps(held_case["marker"], sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    archive_bytes = held_case["archive_path"].read_bytes()
    held_case["archive_path"].write_bytes(b"x" * len(archive_bytes))
    assert client.get(path).status_code == 404

    held_case["archive_path"].write_bytes(archive_bytes)
    held_case["manifest_path"].write_bytes(b"{}")
    assert client.get(path).status_code == 404


def test_held_raw_denies_marker_alias_and_linked_target(held_client, held_case):
    client, _settings = held_client
    marker_alias = (
        f"/jobs/{held_case['job_id']}/files/"
        f"{held_case['evidence_path']}/../../../../{MARKER_NAME}"
    )
    assert client.get(marker_alias).status_code == 404

    linked_source = held_case["evidence_dir"] / "linked-source"
    linked_source.write_bytes(b"linked")
    held_case["member_path"].symlink_to(linked_source)
    path = f"/jobs/{held_case['job_id']}/files/{held_case['evidence_path']}/{held_case['member']}"
    assert client.get(path).status_code == 404
    assert (
        client.get(
            path,
            headers={
                "x-held-raw-preflight": "1",
                "Authorization": f"Bearer {HELD_CONTROL_TOKEN}",
            },
        ).status_code
        == 404
    )


def _held_peer_json(value) -> bytes:
    # Match the sweeper's Python-compatible ownership encoding, including LF.
    return (json.dumps(value, sort_keys=True, separators=(",", ":"),
                       ensure_ascii=True, allow_nan=False) + "\n").encode("utf-8")


def _held_peer_owner(ack: dict) -> None:
    owner = {key: ack[key] for key in ("scope", "scopeSha256", "receipt", "plan",
                                       "databaseOwnerSha256", "checkpointOwnerSha256")}
    ack["ownerSha256"] = hashlib.sha256(_held_peer_json(owner)).hexdigest()


@pytest.fixture
def held_peer_case(held_client, held_case, monkeypatch):
    """Extend the real API-reader pair with native locks and expanded files.

    Only HTTP transport is adapted to TestClient. The peer, native guard,
    all-member archive verification and API reader execute their real paths.
    These fixtures do not establish production DB or cloud custody.
    """
    client, settings = held_client
    spec = importlib.util.spec_from_file_location(
        "held_local_peer_test",
        Path(__file__).resolve().parents[1] / "scripts/deploy/hz_held_local_peer.py",
    )
    peer = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(peer)
    monkeypatch.setattr(peer, "get_settings", lambda: settings)
    root = held_case["marker_path"].parent
    held_case["marker_path"].unlink()
    payloads = {
        held_case["member"]: b"authenticated held duplicate\n",
        "time_directories/2/U": b"stored field fixture\x00\xff\n",
        "time_directories/2/p": b"",
    }
    for relative, payload in payloads.items():
        path = held_case["evidence_dir"] / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
    manifest = _held_peer_json({"schemaVersion": 2, "files": [
        {"path": relative, "byteSize": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}
        for relative, payload in payloads.items()
    ]})
    held_case["manifest_path"].write_bytes(manifest)
    held_case["archive_path"].unlink()
    archive = create_tar_zst(held_case["evidence_dir"], held_case["archive_path"],
                             level=settings.evidence_zstd_level)
    for name in (".execute.lock", ".publication.lock"):
        (root / name).write_bytes(b"")
    for name, value in {
        "status.json": {"state": "cancelled", "active_pids": []},
        "result.json": {"state": "cancelled", "polars": []},
        "runtime.json": {"phase": "cancelled", "process_count": 0, "processes": []},
    }.items():
        (root / name).write_bytes(_held_peer_json({"job_id": held_case["job_id"], **value}))
    protected = root / "stored-media.bin"
    protected.write_bytes(b"retained unrelated stored artifact")
    count, membership = manifest_bundle_member_set_sha256(manifest)
    report = {"simJobId": held_case["job_id"], "assignmentSignature": "3" * 64,
              "sequence": 3, "contentSignature": "4" * 64}
    scope = {
        "schemaVersion": 1, "purpose": "held-hz-complete-pair-forensic-copy",
        "source": {"instanceId": "hz-local-peer-fixture", "solverId": str(uuid.uuid4()),
                   "engineJobId": held_case["job_id"], "unitId": str(uuid.uuid4()),
                   "token": str(uuid.uuid4()), "evidencePath": held_case["evidence_path"], "alpha": 1},
        "archive": {"sha256": archive.stored_sha256, "byteSize": archive.stored_size,
                    "tarSha256": archive.tar_sha256, "tarByteSize": archive.tar_size},
        "manifest": {"sha256": hashlib.sha256(manifest).hexdigest(), "byteSize": len(manifest),
                     "closedMemberCount": count, "closedMemberSetSha256": membership},
        "report": report, "stop": {**report, "stoppedEngineJobId": held_case["job_id"]},
    }
    raw = _held_peer_json(scope)
    case = {
        **held_case, "peer": peer, "root": root, "scope": scope, "payloads": payloads,
        "requests": [], "connections": [], "tamper": None, "protected": protected,
        "pair_bytes": (held_case["archive_path"].read_bytes(), manifest),
        "arguments": {"job_root": root, "scope_bytes": raw, "scope_sha256": hashlib.sha256(raw).hexdigest(),
                      "expected_instance_id": scope["source"]["instanceId"],
                      "expected_solver_id": scope["source"]["solverId"],
                      "expected_engine_job_id": held_case["job_id"]},
    }

    class Connection:
        def __init__(self, host, port, *, timeout):
            assert (host, port) == ("api", 8000)
            assert timeout > 0
            self.closed = False
            self.debuglevel = 1
            case["connections"].append(self)

        def set_debuglevel(self, level):
            assert level == 0
            self.debuglevel = level

        def request(self, method, path, *, headers):
            assert method == "GET"
            assert self.debuglevel == 0
            assert path.startswith(f"/jobs/{case['job_id']}/files/{case['evidence_path']}/")
            assert "://" not in path and "?" not in path and "#" not in path
            assert headers["Authorization"] == f"Bearer {HELD_CONTROL_TOKEN}"
            assert headers["Accept-Encoding"] == "identity"
            self.path, self.headers = path, headers

        def getresponse(self):
            phase = "before" if "x-held-raw-preflight" in self.headers else (
                "after" if case["marker_path"].exists() else "original")
            if phase == "before":
                assert self.headers["x-held-raw-preflight"] == "1"
                assert all((case["evidence_dir"] / relative).exists() for relative in payloads)
            elif phase == "after":
                assert all(not (case["evidence_dir"] / relative).exists() for relative in payloads)
            case["requests"].append((phase, self.path))
            response = client.get(self.path, headers=self.headers, follow_redirects=False)
            packet = {"status": response.status_code, "headers": list(response.headers.multi_items()),
                      "body": response.content}
            if case["tamper"] is not None:
                case["tamper"](phase, packet)
            body = io.BytesIO(packet["body"])
            return SimpleNamespace(status=packet["status"], getheaders=lambda: packet["headers"],
                                   read=body.read, close=body.close)

        def close(self):
            self.closed = True

    monkeypatch.setattr(peer, "HTTPConnection", Connection)
    return case


def _held_peer_call(case, *, mode="proof", **kwargs):
    return case["peer"].held_local_peer(**case["arguments"], mode=mode, **kwargs)


def _held_peer_ack(case, proof):
    scope = case["scope"]
    ack = {
        "schemaVersion": 1, "ownerSha256": "0" * 64, "databaseOwnerSha256": "6" * 64,
        "checkpointOwnerSha256": hashlib.sha256(scope["report"]["assignmentSignature"].encode()).hexdigest(),
        "scopeSha256": proof["scopeSha256"], "scope": deepcopy(scope),
        "receipt": {"scopeSha256": proof["scopeSha256"], "archiveSha256": scope["archive"]["sha256"],
                    "archiveBytes": scope["archive"]["byteSize"], "manifestSha256": scope["manifest"]["sha256"],
                    "manifestBytes": scope["manifest"]["byteSize"], "generation": "18446744073709551615",
                    "proofGeneration": "7", "receiptSha256": "5" * 64,
                    "restoredAt": datetime.now(timezone.utc).isoformat()},
        "plan": {key: value for key, value in proof.items() if key != "witness"},
        "state": "applying", "complete": False, "applyToken": str(uuid.uuid4()), "result": None,
    }
    _held_peer_owner(ack)
    return ack


def _held_peer_survivors(case, *, expanded=True):
    assert case["archive_path"].read_bytes() == case["pair_bytes"][0]
    assert case["manifest_path"].read_bytes() == case["pair_bytes"][1]
    assert case["protected"].read_bytes() == b"retained unrelated stored artifact"
    for relative, payload in case["payloads"].items():
        path = case["evidence_dir"] / relative
        if expanded:
            assert path.read_bytes() == payload
        else:
            assert not path.exists()
    assert all(connection.closed for connection in case["connections"])


def test_held_local_peer_proves_applies_and_only_verifies_complete_prior_custody(held_peer_case, monkeypatch, capsys):
    import fcntl

    case = held_peer_case
    paths = [case["root"], *case["root"].rglob("*")]
    snapshot = {path: case["peer"].guard.held._identity(path.lstat()) for path in paths}
    proof = _held_peer_call(case)
    assert proof["state"] == "planned" and proof["duplicateCount"] == 3
    assert proof["duplicateBytes"] == sum(map(len, case["payloads"].values()))
    assert {row["path"] for row in proof["witness"]} == {
        f"{case['evidence_path']}/{relative}" for relative in case["payloads"] if case["payloads"][relative]
    }
    assert snapshot == {path: case["peer"].guard.held._identity(path.lstat()) for path in paths}
    ack = _held_peer_ack(case, proof)
    callbacks = []

    def authorize(supplied, summary):
        assert supplied == ack
        for name in (".execute.lock", ".publication.lock"):
            with (case["root"] / name).open("rb") as lock:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        callbacks.append(summary["state"])
        return True

    removed = _held_peer_call(case, mode="apply", expected_plan=proof["planSha256"],
                              acknowledgement=ack, callback=authorize)
    assert removed == {**proof, "state": "removed", "removedBytes": proof["duplicateBytes"]}
    assert callbacks == ["planned"]
    _held_peer_survivors(case, expanded=False)
    with pytest.raises(case["peer"].HeldLocalPeerRefused):
        _held_peer_call(case, mode="apply", expected_plan=proof["planSha256"],
                        acknowledgement=ack, callback=authorize)
    assert callbacks == ["planned"]  # a marker never makes an apply retry successful
    ack.update(state="complete", complete=True,
               result={key: value for key, value in removed.items() if key != "witness"})
    # Advance time without changing the exact immutable receipt or owner.
    # Complete read-only verification must still work after freshness expires.
    class Tomorrow(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(days=1)

    monkeypatch.setattr(case["peer"], "datetime", Tomorrow)
    marker = case["marker_path"].read_bytes()
    verified = _held_peer_call(case, mode="verify", expected_plan=proof["planSha256"],
                               acknowledgement=ack, callback=authorize)
    assert verified["state"] == "verified" and verified["originalPlanSha256"] == proof["planSha256"]
    assert verified["duplicateCount"] == verified["duplicateBytes"] == verified["removedBytes"] == 0
    assert verified["witness"] == proof["witness"]
    assert case["marker_path"].read_bytes() == marker and callbacks == ["planned", "verified"]
    assert [phase for phase, _ in case["requests"]] == ["original"] * 4 + ["before"] * 2 + ["after"] * 4
    for result in (proof, removed, verified):
        public = json.dumps(result)
        assert HELD_CONTROL_TOKEN not in public and case["scope"]["source"]["token"] not in public
        assert json.loads(marker)["signature"] not in public and "signature" not in public
    output = capsys.readouterr()
    assert not output.out and not output.err


@pytest.mark.parametrize("fault", [
    "owner", "database-owner", "checkpoint-owner", "scope", "scope-source", "receipt-size",
    "receipt-scope", "receipt-digest", "generation", "proof-generation", "stale", "future",
    "timestamp", "plan-bytes", "plan-count", "plan-state", "plan-removed", "plan-bool",
    "intent", "complete", "apply-token", "extra",
])
def test_held_local_peer_refuses_changed_acknowledgement_before_unlink(held_peer_case, fault):
    case = held_peer_case
    proof = _held_peer_call(case)
    ack = _held_peer_ack(case, proof)
    if fault in {"owner", "database-owner", "checkpoint-owner"}:
        key = {"owner": "ownerSha256", "database-owner": "databaseOwnerSha256",
               "checkpoint-owner": "checkpointOwnerSha256"}[fault]
        ack[key] = "a" * 64
        if fault == "checkpoint-owner":
            _held_peer_owner(ack)  # the owner must also match the source assignment
    elif fault == "scope":
        ack["scopeSha256"] = "a" * 64
    elif fault == "scope-source":
        ack["scope"]["source"]["unitId"] = str(uuid.uuid4())
    elif fault.startswith("receipt-"):
        key, value = {"receipt-size": ("archiveBytes", ack["receipt"]["archiveBytes"] + 1),
                      "receipt-scope": ("scopeSha256", "a" * 64),
                      "receipt-digest": ("receiptSha256", "a" * 64)}[fault]
        ack["receipt"][key] = value
    elif fault in {"generation", "proof-generation"}:
        ack["receipt"]["generation" if fault == "generation" else "proofGeneration"] = (
            "0" if fault == "generation" else "18446744073709551616")
    elif fault in {"stale", "future", "timestamp"}:
        offset = timedelta(seconds=-601 if fault == "stale" else 60)
        ack["receipt"]["restoredAt"] = ("2026-02-30T12:00:00Z" if fault == "timestamp" else
                                         (datetime.now(timezone.utc) + offset).isoformat())
        _held_peer_owner(ack)
    elif fault.startswith("plan-"):
        key, value = {"plan-bytes": ("duplicateBytes", ack["plan"]["duplicateBytes"] + 1),
                      "plan-count": ("duplicateCount", ack["plan"]["duplicateCount"] + 1),
                      "plan-state": ("state", "removed"), "plan-removed": ("removedBytes", 1),
                      "plan-bool": ("duplicateCount", True)}[fault]
        ack["plan"][key] = value
        _held_peer_owner(ack)  # numeric checks/native summary must catch a repinned lie
    elif fault == "intent":
        ack.update(state="intent", applyToken=None)
    elif fault == "complete":
        ack.update(state="complete", complete=True)
    elif fault == "apply-token":
        ack["applyToken"] = None
    else:
        ack["signature"] = HELD_CONTROL_TOKEN
    callbacks = []
    with pytest.raises(case["peer"].HeldLocalPeerRefused) as refused:
        _held_peer_call(case, mode="apply", expected_plan=proof["planSha256"],
                        acknowledgement=ack, callback=lambda *args: callbacks.append(args) or True)
    assert HELD_CONTROL_TOKEN not in str(refused.value)
    assert not callbacks and not case["marker_path"].exists()
    _held_peer_survivors(case)


@pytest.mark.parametrize("answer", [False, None, 1, "exception", "mutate-summary", "mutate-ack"])
def test_held_local_peer_requires_literal_parent_authority_without_mutation(held_peer_case, answer, capsys):
    case = held_peer_case
    proof = _held_peer_call(case)
    ack = _held_peer_ack(case, proof)
    original = deepcopy(ack)

    def callback(supplied, summary):
        if answer == "exception":
            raise RuntimeError(HELD_CONTROL_TOKEN + " private provider payload")
        if answer == "mutate-summary":
            summary["removedBytes"] = 1
            return True
        if answer == "mutate-ack":
            supplied["receipt"]["receiptSha256"] = "a" * 64
            return True
        return answer

    with pytest.raises(case["peer"].HeldLocalPeerRefused) as refused:
        _held_peer_call(case, mode="apply", expected_plan=proof["planSha256"],
                        acknowledgement=ack, callback=callback)
    assert ack == original and not case["marker_path"].exists()
    assert HELD_CONTROL_TOKEN not in str(refused.value) and "provider payload" not in str(refused.value)
    output = capsys.readouterr()
    assert not output.out and not output.err
    _held_peer_survivors(case)


@pytest.mark.parametrize("phase", ["before", "after"])
@pytest.mark.parametrize("fault", [
    "redirect", "unauthorized", "length", "duplicate-length", "missing-length", "sha",
    "source", "plan", "body", "short-body", "long-body", "encoding",
])
def test_held_local_peer_never_reports_success_when_a_real_reader_probe_fails(held_peer_case, phase, fault):
    case = held_peer_case
    proof = _held_peer_call(case)
    ack = _held_peer_ack(case, proof)
    tampered = []

    def tamper(current, packet):
        if current != phase:
            return
        assert packet["status"] == 200  # begin with a real exact archived-member response
        tampered.append(current)
        if fault in {"redirect", "unauthorized"}:
            packet["status"] = 302 if fault == "redirect" else 401
            packet["headers"].append(("location", "http://other-host.invalid/leak"))
            packet["body"] = HELD_CONTROL_TOKEN.encode()
        elif fault in {"body", "short-body", "long-body"}:
            packet["body"] = {"body": b"x" * len(packet["body"]),
                              "short-body": packet["body"][:-1],
                              "long-body": packet["body"] + b"x"}[fault]
        elif fault == "duplicate-length":
            packet["headers"].append(("Content-Length", str(len(packet["body"]))))
        else:
            key, value = {"length": ("content-length", "1"), "missing-length": ("content-length", None),
                          "sha": ("x-content-sha256", "a" * 64), "source": ("x-held-source", "registered-hub"),
                          "plan": ("x-held-plan", "a" * 64), "encoding": ("content-encoding", "gzip")}[fault]
            packet["headers"] = [(k, v) for k, v in packet["headers"] if k.lower() != key]
            if value is not None:
                packet["headers"].append((key, value))

    case["tamper"] = tamper
    with pytest.raises(case["peer"].HeldLocalPeerRefused) as refused:
        _held_peer_call(case, mode="apply", expected_plan=proof["planSha256"],
                        acknowledgement=ack, callback=lambda *_: True)
    assert HELD_CONTROL_TOKEN not in str(refused.value)
    assert tampered == [phase]
    _held_peer_survivors(case, expanded=phase == "before")
    assert case["marker_path"].exists() is (phase == "after")
    assert not any("other-host" in path for _, path in case["requests"])
    if phase == "after":
        # A failed post-unlink probe retains custody; an incomplete DB receipt
        # cannot be promoted to success by a second apply or read-only verify.
        for mode in ("apply", "verify"):
            with pytest.raises(case["peer"].HeldLocalPeerRefused):
                _held_peer_call(case, mode=mode, expected_plan=proof["planSha256"],
                                acknowledgement=ack, callback=lambda *_: True)


@pytest.mark.parametrize("fault", ["body", "length", "redirect"])
def test_held_local_peer_proof_requires_normal_original_bytes_without_authority(held_peer_case, fault):
    case = held_peer_case
    tampered = []

    def tamper(phase, packet):
        assert phase == "original"
        assert packet["status"] == 200
        tampered.append(phase)
        if fault == "body":
            packet["body"] = b"x" * len(packet["body"])
        elif fault == "length":
            packet["headers"] = [(k, v) for k, v in packet["headers"] if k.lower() != "content-length"]
        else:
            packet["status"] = 307
            packet["headers"].append(("location", "http://other-host.invalid/leak"))

    case["tamper"] = tamper
    with pytest.raises(case["peer"].HeldLocalPeerRefused):
        _held_peer_call(case)
    assert tampered == ["original"]
    assert not case["marker_path"].exists()
    _held_peer_survivors(case)


def _held_session_frame(nonce, method, body, *, token=HELD_CONTROL_TOKEN) -> bytes:
    unsigned = {"nonce": nonce, "method": method, "body": body}
    mac = hmac.new(token.encode("utf-8"), b"held-peer-v1\n" + _held_peer_json(unsigned)[:-1],
                   hashlib.sha256).hexdigest()
    return _held_peer_json({**unsigned, "mac": mac})


def _held_session_decode(line):
    frame = json.loads(line)
    assert set(frame) == {"nonce", "method", "body", "mac"}
    assert _held_peer_json(frame) == line
    unsigned = {key: frame[key] for key in ("nonce", "method", "body")}
    expected = hmac.new(HELD_CONTROL_TOKEN.encode("utf-8"),
                        b"held-peer-v1\n" + _held_peer_json(unsigned)[:-1], hashlib.sha256).hexdigest()
    assert hmac.compare_digest(frame["mac"], expected)
    return frame


@pytest.fixture
def held_session_case(held_peer_case, held_client, monkeypatch):
    """Drive binary pipes through the real guard/archive/API-reader fixture.

    The in-process Node stand-in only signs/echoes protocol frames. It does not
    prove Node's DB custody or the parent operator's generation-pinned restore.
    """
    spec = importlib.util.spec_from_file_location(
        "held_session_test",
        Path(__file__).resolve().parents[1] / "scripts/deploy/hz_held_session.py",
    )
    session = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(session)
    monkeypatch.setattr(session, "get_settings", lambda: held_client[1])
    monkeypatch.setattr(session, "local_peer", held_peer_case["peer"])

    class Pipe:
        def __init__(self, method, body, *, nonce="c" * 64, answer=None, raw=None):
            self.input = io.BytesIO(raw if raw is not None else _held_session_frame(nonce, method, body))
            self.output = io.BytesIO()
            self.frames, self.reads = [], []
            self.flushed = 0
            self.answer = answer or (lambda frame: _held_session_frame(
                frame["nonce"], "authorized", deepcopy(frame["body"])))

        def readline(self, limit):
            assert 0 < limit <= 128 * 1024 + 2
            self.reads.append(limit)
            return self.input.readline(limit)

        def write(self, line):
            assert type(line) is bytes and len(line) <= 128 * 1024 + 1
            self.frames.append(_held_session_decode(line))
            return self.output.write(line)

        def flush(self):
            assert self.flushed + 1 == len(self.frames)
            self.flushed += 1
            frame = self.frames[-1]
            if frame["method"] == "authorize":
                self.input = io.BytesIO(self.answer(frame))

    # The HTTP connection closes over this exact mapping. Keep later readback
    # faults and operator extensions attached to the real reader fixture.
    held_peer_case.update(session=session, pipe=Pipe)
    return held_peer_case


def _held_session_plan(case, *, nonce="c" * 64):
    pipe = case["pipe"]("plan", {"scope": case["scope"],
                                 "scopeSha256": case["arguments"]["scope_sha256"]}, nonce=nonce)
    result = case["session"].run_session(pipe, pipe)
    assert len(pipe.frames) == 1 and pipe.frames[0]["method"] == "planned"
    assert pipe.frames[0]["nonce"] == nonce
    assert pipe.frames[0]["body"] == {
        "plan": {key: value for key, value in result.items() if key != "witness"},
        "witness": result["witness"],
    }
    assert pipe.reads == [128 * 1024 + 2]
    return result, pipe


def test_held_session_proof_apply_and_saved_complete_verify_use_exact_locked_peer(held_session_case, capsys):
    import fcntl

    case = held_session_case
    paths = [case["root"], *case["root"].rglob("*")]
    snapshot = {path: case["peer"].guard.held._identity(path.lstat()) for path in paths}
    proof, planning = _held_session_plan(case)
    assert snapshot == {path: case["peer"].guard.held._identity(path.lstat()) for path in paths}
    assert [phase for phase, _ in case["requests"]] == ["original"] * 2
    _held_peer_survivors(case)
    ack = _held_peer_ack(case, proof)
    challenges = []
    expected_verification = None

    def authorize(frame):
        assert frame["body"]["acknowledgement"] == ack
        summary = frame["body"]["summary"]
        assert summary == (expected_verification if ack["complete"] else proof)
        challenge = frame["body"]["challenge"]
        assert len(challenge) == 64 and all(character in "0123456789abcdef" for character in challenge)
        assert challenge not in challenges and challenge != frame["nonce"]
        challenges.append(challenge)
        for name in (".execute.lock", ".publication.lock"):
            with (case["root"] / name).open("rb") as lock:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _held_session_frame(frame["nonce"], "authorized", frame["body"])

    applying = case["pipe"]("apply", {"acknowledgement": ack}, nonce="d" * 64, answer=authorize)
    removed = case["session"].run_session(applying, applying)
    assert removed == {**proof, "state": "removed", "removedBytes": proof["duplicateBytes"]}
    assert [frame["method"] for frame in applying.frames] == ["authorize", "applied"]
    assert applying.frames[-1]["body"] == {"result": removed}
    assert all(frame["nonce"] == "d" * 64 for frame in applying.frames)
    assert len(applying.reads) == 2 and len(challenges) == 1
    _held_peer_survivors(case, expanded=False)
    marker = case["marker_path"].read_bytes()
    ack.update(state="complete", complete=True,
               result={key: value for key, value in removed.items() if key != "witness"})
    # Authenticate the remaining empty set independently; its digest describes
    # current filesystem identities, not the original nonempty removal plan.
    empty = case["peer"].guard.held.held_unpacked(**case["arguments"], verify_only=True)
    assert empty["state"] == "verified" and empty["scopeSha256"] == proof["scopeSha256"]
    assert empty["duplicateBytes"] == empty["duplicateCount"] == empty["removedBytes"] == 0
    assert empty["planSha256"] != proof["planSha256"]
    expected_verification = {**empty, "witness": proof["witness"], "originalPlanSha256": proof["planSha256"]}
    paths = [case["root"], *case["root"].rglob("*")]
    snapshot = {path: case["peer"].guard.held._identity(path.lstat()) for path in paths}
    verifying = case["pipe"]("verify", {"acknowledgement": ack}, nonce="e" * 64, answer=authorize)
    verified = case["session"].run_session(verifying, verifying)
    assert verified == expected_verification
    assert [frame["method"] for frame in verifying.frames] == ["authorize", "verified"]
    assert verifying.frames[-1]["body"] == {"result": verified}
    assert all(frame["nonce"] == "e" * 64 for frame in verifying.frames)
    assert len(verifying.reads) == 2 and len(challenges) == 2
    assert snapshot == {path: case["peer"].guard.held._identity(path.lstat()) for path in paths}
    assert case["marker_path"].read_bytes() == marker
    assert [phase for phase, _ in case["requests"]] == ["original"] * 4 + ["before"] * 2 + ["after"] * 4
    for pipe in (planning, applying, verifying):
        assert HELD_CONTROL_TOKEN.encode() not in pipe.output.getvalue()
    for result in (proof, removed, verified):
        assert HELD_CONTROL_TOKEN not in json.dumps(result)
        assert case["scope"]["source"]["token"] not in json.dumps(result)
    output = capsys.readouterr()
    assert not output.out and not output.err
    _held_peer_survivors(case, expanded=False)


@pytest.mark.parametrize("mode", ["apply", "verify"])
@pytest.mark.parametrize("fault", ["state", "current-plan", "removed-type", "witness"])
def test_held_session_refuses_result_drift_after_exact_authorization(held_session_case, mode, fault, monkeypatch):
    case = held_session_case
    proof, _ = _held_session_plan(case)
    ack = _held_peer_ack(case, proof)
    if mode == "verify":
        applying = case["pipe"]("apply", {"acknowledgement": ack})
        removed = case["session"].run_session(applying, applying)
        ack.update(state="complete", complete=True,
                   result={key: value for key, value in removed.items() if key != "witness"})
    native = case["peer"].held_local_peer

    def changed(**arguments):
        result = native(**arguments)
        if fault == "state":
            result["state"] = "verified" if mode == "apply" else "removed"
        elif fault == "current-plan":
            result["planSha256"] = proof["planSha256"] if mode == "verify" else "0" * 64
        elif fault == "removed-type":
            result["removedBytes"] = True if mode == "apply" else False
        else:
            result["witness"][0]["sha256"] = "0" * 64
        return result

    monkeypatch.setattr(case["peer"], "held_local_peer", changed)
    pipe = case["pipe"](mode, {"acknowledgement": ack})
    with pytest.raises(case["session"].HeldSessionRefused):
        case["session"].run_session(pipe, pipe)
    assert [frame["method"] for frame in pipe.frames] == ["authorize"]
    assert case["marker_path"].exists()
    assert ack["complete"] is (mode == "verify")
    _held_peer_survivors(case, expanded=False)


@pytest.mark.parametrize("fault", [
    "bad-mac", "wrong-key", "nonce", "method", "body-array", "extra-body", "extra-frame",
    "scope-pin", "scope-source", "duplicate-key", "whitespace", "missing-lf", "crlf",
    "raw-unicode", "escaped-unicode", "control", "unsafe-int", "nan", "infinity",
    "negative-zero", "float-integer", "oversized", "eof", "nested", "text-stream", "reader-timeout",
])
def test_held_session_rejects_bad_first_frame_without_native_work(held_session_case, fault, monkeypatch, capsys):
    case = held_session_case
    body = {"scope": deepcopy(case["scope"]), "scopeSha256": case["arguments"]["scope_sha256"]}
    method, nonce = "plan", "c" * 64
    if fault == "nonce":
        nonce = "C" * 64
    elif fault == "method":
        method = "authorize"
    elif fault == "body-array":
        body = []
    elif fault == "extra-body":
        body["receipt"] = {"private": HELD_CONTROL_TOKEN}
    elif fault == "scope-pin":
        body["scopeSha256"] = "0" * 64
    elif fault == "scope-source":
        body["scope"]["source"]["engineJobId"] = "../another-job"
    elif fault in {"unsafe-int", "nan", "infinity", "negative-zero", "float-integer"}:
        body["scope"]["source"]["alpha"] = {
            "unsafe-int": 9_007_199_254_740_992, "nan": float("nan"), "infinity": float("inf"),
            "negative-zero": -0.0, "float-integer": 1.0,
        }[fault]
    elif fault in {"raw-unicode", "escaped-unicode", "control"}:
        body["scope"]["source"]["instanceId"] = "fixture-\u00e9" if fault != "control" else "fixture-\x00"
    elif fault == "nested":
        nested = body
        for _ in range(40):
            nested["nested"] = {}
            nested = nested["nested"]
    if fault in {"nan", "infinity"}:
        # Deliberately invalid JSON constants; even an authentic-looking MAC
        # must not reach scope validation or the native guard.
        raw = _held_session_frame(nonce, method, {"constant": "NUMBER"})
        raw = raw.replace(b'"NUMBER"', b"NaN" if fault == "nan" else b"Infinity")
    else:
        raw = _held_session_frame(nonce, method, body,
                                  token="different-worker-control-token-32-bytes" if fault == "wrong-key" else HELD_CONTROL_TOKEN)
    if fault in {"bad-mac", "extra-frame"}:
        frame = json.loads(raw)
        if fault == "bad-mac":
            frame["mac"] = "0" * 64
        else:
            frame["extra"] = HELD_CONTROL_TOKEN
        raw = _held_peer_json(frame)
    elif fault == "duplicate-key":
        raw = raw.replace(b'"method":"plan"', b'"method":"plan","method":"plan"')
    elif fault == "whitespace":
        raw = b" " + raw
    elif fault == "missing-lf":
        raw = raw[:-1]
    elif fault == "crlf":
        raw = raw[:-1] + b"\r\n"
    elif fault == "raw-unicode":
        raw = raw.replace(b"\\u00e9", "\u00e9".encode("utf-8"))
    elif fault == "oversized":
        raw = b"x" * (128 * 1024 + 1) + b"\n"
    elif fault == "eof":
        raw = b""
    pipe = case["pipe"](method, body, raw=raw)
    if fault == "text-stream":
        pipe.input = io.StringIO(raw.decode("ascii"))
    elif fault == "reader-timeout":
        def readline(limit):
            pipe.reads.append(limit)
            raise TimeoutError(HELD_CONTROL_TOKEN + " private reader details")

        monkeypatch.setattr(pipe, "readline", readline)
    native_calls = []
    original = case["peer"].held_local_peer

    def native(**arguments):
        native_calls.append(arguments)
        return original(**arguments)

    monkeypatch.setattr(case["peer"], "held_local_peer", native)
    with pytest.raises(case["session"].HeldSessionRefused) as refused:
        case["session"].run_session(pipe, pipe)
    assert not native_calls and not case["requests"] and not pipe.frames
    assert HELD_CONTROL_TOKEN not in str(refused.value)
    assert pipe.reads == [128 * 1024 + 2]
    assert not case["marker_path"].exists()
    _held_peer_survivors(case)
    output = capsys.readouterr()
    assert not output.out and not output.err


@pytest.mark.parametrize("fault", [
    "bad-mac", "wrong-key", "nonce", "method", "acknowledgement", "summary", "witness",
    "challenge", "old-challenge", "extra", "duplicate-key", "whitespace", "eof", "timeout",
    "short-write", "write-error",
])
def test_held_session_requires_exact_fresh_signed_authorization_before_unlink(held_session_case, fault, monkeypatch, capsys):
    case = held_session_case
    proof, _ = _held_session_plan(case)
    ack = _held_peer_ack(case, proof)

    def answer(frame):
        body = deepcopy(frame["body"])
        nonce, method = frame["nonce"], "authorized"
        if fault == "nonce":
            nonce = "f" * 64
        elif fault == "method":
            method = "apply"  # repeating the opening request is never authority
        elif fault == "acknowledgement":
            body["acknowledgement"]["receipt"]["generation"] = "8"
        elif fault == "summary":
            body["summary"]["duplicateCount"] = True
        elif fault == "witness":
            body["summary"]["witness"][0]["sha256"] = "0" * 64
        elif fault in {"challenge", "old-challenge"}:
            body["challenge"] = "F" * 64 if fault == "challenge" else "0" * 64
        elif fault == "extra":
            body["authority"] = True
        elif fault == "eof":
            return b""
        elif fault == "timeout":
            raise TimeoutError(HELD_CONTROL_TOKEN + " private transport details")
        raw = _held_session_frame(nonce, method, body,
                                  token="different-worker-control-token-32-bytes" if fault == "wrong-key" else HELD_CONTROL_TOKEN)
        if fault == "bad-mac":
            supplied = json.loads(raw)
            supplied["mac"] = "0" * 64
            return _held_peer_json(supplied)
        if fault == "duplicate-key":
            return raw.replace(b'"method":"authorized"', b'"method":"authorized","method":"authorized"')
        return b" " + raw if fault == "whitespace" else raw

    pipe = case["pipe"]("apply", {"acknowledgement": ack}, answer=answer)
    if fault in {"short-write", "write-error"}:
        original_write = pipe.write

        def write(line):
            count = original_write(line)
            if fault == "write-error":
                raise OSError(HELD_CONTROL_TOKEN + " private writer details")
            return count - 1

        monkeypatch.setattr(pipe, "write", write)
    with pytest.raises(case["session"].HeldSessionRefused) as refused:
        case["session"].run_session(pipe, pipe)
    assert [frame["method"] for frame in pipe.frames] == ["authorize"]
    assert not case["marker_path"].exists()
    assert [phase for phase, _ in case["requests"]] == ["original"] * 4
    assert HELD_CONTROL_TOKEN not in str(refused.value) and "private" not in str(refused.value)
    assert HELD_CONTROL_TOKEN.encode() not in pipe.output.getvalue()
    _held_peer_survivors(case)
    output = capsys.readouterr()
    assert not output.out and not output.err


@pytest.mark.parametrize("fault", ["stale", "owner", "plan", "intent", "verify-incomplete", "source-job"])
def test_held_session_preserves_native_acknowledgement_guards(held_session_case, fault):
    case = held_session_case
    proof, _ = _held_session_plan(case)
    ack = _held_peer_ack(case, proof)
    method = "apply"
    if fault == "stale":
        ack["receipt"]["restoredAt"] = (datetime.now(timezone.utc) - timedelta(seconds=601)).isoformat()
        _held_peer_owner(ack)
    elif fault == "owner":
        ack["databaseOwnerSha256"] = "a" * 64
    elif fault == "plan":
        ack["plan"]["duplicateBytes"] += 1
        _held_peer_owner(ack)
    elif fault == "intent":
        ack.update(state="intent", applyToken=None)
    elif fault == "verify-incomplete":
        method = "verify"
    else:
        ack["scope"]["report"]["simJobId"] = str(uuid.uuid4())
        ack["scopeSha256"] = hashlib.sha256(_held_peer_json(ack["scope"])).hexdigest()
        _held_peer_owner(ack)
    pipe = case["pipe"](method, {"acknowledgement": ack})
    with pytest.raises(case["session"].HeldSessionRefused):
        case["session"].run_session(pipe, pipe)
    assert not pipe.frames and not case["marker_path"].exists()
    _held_peer_survivors(case)


@pytest.mark.parametrize("fault", ["readback", "terminal-write"])
def test_held_session_interruption_cannot_replay_or_verify_incomplete_custody(held_session_case, fault, monkeypatch):
    case = held_session_case
    proof, _ = _held_session_plan(case)
    ack = _held_peer_ack(case, proof)
    corrupted = []

    def tamper(phase, packet):
        if phase == "after":
            corrupted.append(phase)
            packet["body"] = b"x" * len(packet["body"])

    case["tamper"] = tamper if fault == "readback" else None
    pipe = case["pipe"]("apply", {"acknowledgement": ack})
    if fault == "terminal-write":
        original_write = pipe.write

        def write(line):
            if pipe.frames:
                raise OSError(HELD_CONTROL_TOKEN + " private terminal writer details")
            return original_write(line)

        monkeypatch.setattr(pipe, "write", write)
    with pytest.raises(case["session"].HeldSessionRefused):
        case["session"].run_session(pipe, pipe)
    assert corrupted == (["after"] if fault == "readback" else [])
    assert [phase for phase, _ in case["requests"]] == (
        ["original"] * 4 + ["before"] * 2 + ["after"] * (1 if fault == "readback" else 2))
    assert [frame["method"] for frame in pipe.frames] == ["authorize"]
    assert case["marker_path"].exists()
    marker = case["marker_path"].read_bytes()
    _held_peer_survivors(case, expanded=False)
    requests = list(case["requests"])
    for method in ("apply", "verify"):
        retry = case["pipe"](method, {"acknowledgement": ack}, nonce="f" * 64)
        with pytest.raises(case["session"].HeldSessionRefused):
            case["session"].run_session(retry, retry)
        assert not retry.frames
        assert case["requests"] == requests
        assert case["marker_path"].read_bytes() == marker
        _held_peer_survivors(case, expanded=False)


@pytest.mark.parametrize("fault", ["readback", "terminal-write"])
def test_held_session_interrupted_verify_preserves_saved_complete_custody(held_session_case, fault, monkeypatch):
    case = held_session_case
    proof, _ = _held_session_plan(case)
    ack = _held_peer_ack(case, proof)
    applying = case["pipe"]("apply", {"acknowledgement": ack})
    removed = case["session"].run_session(applying, applying)
    ack.update(state="complete", complete=True,
               result={key: value for key, value in removed.items() if key != "witness"})
    saved = deepcopy(ack)
    marker = case["marker_path"].read_bytes()
    paths = [case["root"], *case["root"].rglob("*")]
    snapshot = {path: case["peer"].guard.held._identity(path.lstat()) for path in paths}
    corrupted = []

    def tamper(phase, packet):
        assert phase == "after"
        corrupted.append(phase)
        packet["body"] = b"x" * len(packet["body"])

    case["tamper"] = tamper if fault == "readback" else None
    verifying = case["pipe"]("verify", {"acknowledgement": ack})
    if fault == "terminal-write":
        original_write = verifying.write

        def write(line):
            if verifying.frames:
                raise BrokenPipeError("private terminal verification details")
            return original_write(line)

        monkeypatch.setattr(verifying, "write", write)
    with pytest.raises(case["session"].HeldSessionRefused):
        case["session"].run_session(verifying, verifying)
    assert [frame["method"] for frame in verifying.frames] == ["authorize"]
    assert corrupted == (["after"] if fault == "readback" else [])
    assert ack == saved and case["marker_path"].read_bytes() == marker
    case["tamper"] = None
    retry = case["pipe"]("verify", {"acknowledgement": ack}, nonce="f" * 64)
    verified = case["session"].run_session(retry, retry)
    assert [frame["method"] for frame in retry.frames] == ["authorize", "verified"]
    assert verified["state"] == "verified" and verified["originalPlanSha256"] == proof["planSha256"]
    assert verified["planSha256"] != proof["planSha256"] and verified["witness"] == proof["witness"]
    assert all(type(verified[key]) is int and verified[key] == 0
               for key in ("duplicateBytes", "duplicateCount", "removedBytes"))
    assert ack == saved and case["marker_path"].read_bytes() == marker
    assert snapshot == {path: case["peer"].guard.held._identity(path.lstat()) for path in paths}
    _held_peer_survivors(case, expanded=False)


@pytest.mark.parametrize("alpha", [0, 1, 1.25, -0.5, 0.00001])
def test_held_session_accepts_approved_canonical_scope_number_spelling(held_session_case, alpha):
    case = held_session_case
    case["scope"] = deepcopy(case["scope"])
    case["scope"]["source"]["alpha"] = alpha
    raw = _held_peer_json(case["scope"])
    case["arguments"] = {**case["arguments"], "scope_sha256": hashlib.sha256(raw).hexdigest()}
    proof, _ = _held_session_plan(case)
    assert proof["scopeSha256"] == hashlib.sha256(raw).hexdigest()
    assert not case["marker_path"].exists()
    _held_peer_survivors(case)


def test_held_session_consumes_one_job_without_processing_a_queued_second_request(held_session_case):
    case = held_session_case
    proof = _held_peer_call(case)
    ack = _held_peer_ack(case, proof)
    body = {"scope": case["scope"], "scopeSha256": case["arguments"]["scope_sha256"]}
    first = _held_session_frame("c" * 64, "plan", body)
    queued = _held_session_frame("d" * 64, "apply", {"acknowledgement": ack})
    pipe = case["pipe"]("plan", body, raw=first + queued)
    assert case["session"].run_session(pipe, pipe) == proof
    assert pipe.input.tell() == len(first)
    assert [frame["method"] for frame in pipe.frames] == ["planned"]
    assert pipe.reads == [128 * 1024 + 2] and not case["marker_path"].exists()
    _held_peer_survivors(case)


@pytest.mark.parametrize("token", [None, "short", "x" * 32 + "\r", "x" * 32 + "\n"])
def test_held_session_requires_worker_key_before_reading_any_input(held_session_case, token, monkeypatch, capsys):
    case = held_session_case
    monkeypatch.setattr(case["session"], "get_settings", lambda: SimpleNamespace(control_plane_token=token))
    pipe = case["pipe"]("plan", {"scope": case["scope"], "scopeSha256": case["arguments"]["scope_sha256"]})
    with pytest.raises(case["session"].HeldSessionRefused) as refused:
        case["session"].run_session(pipe, pipe)
    assert not pipe.reads and not pipe.frames and not case["requests"]
    assert HELD_CONTROL_TOKEN not in str(refused.value)
    assert not case["marker_path"].exists()
    _held_peer_survivors(case)
    output = capsys.readouterr()
    assert not output.out and not output.err


@pytest.fixture
def held_operator_case(held_session_case, tmp_path, monkeypatch):
    """Real host execute -> signed native session -> archive and API readers.

    Only the remote transport/source package and DB/cloud acknowledgements are
    fixtures. This does not claim live database ownership or cloud custody.
    """
    case = held_session_case
    spec = importlib.util.spec_from_file_location(
        "held_maintenance_test",
        Path(__file__).resolve().parents[1] / "scripts/deploy/hz-held-maintenance.py",
    )
    host = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(host)
    private = tmp_path / "operator-receipts"
    private.mkdir(mode=0o700)
    scope_file = private / "scope.json"
    scope_file.write_bytes(case["arguments"]["scope_bytes"])
    scope_file.chmod(0o600)
    # Match receipt precision so datetime rounding cannot make a restore future-dated.
    clock = [time.time_ns() // 1_000_000 / 1000]

    class ClockDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromtimestamp(clock[0], tz=tz)

    monkeypatch.setattr(host, "datetime", ClockDateTime)
    monkeypatch.setattr(host, "time", SimpleNamespace(time=lambda: clock[0], monotonic=time.monotonic))
    sources = {name: ("isolated source fixture " + name).encode() for name in host.FILES}
    package = {
        "revision": "e" * 40,
        "sources": {name: base64.b64encode(raw).decode() for name, raw in sources.items()},
        "hashes": {name: host.digest(raw) for name, raw in sources.items()},
        "engineHashes": dict.fromkeys(host.ENGINE_MODULES, "1" * 64),
        "apiNodeHashes": dict.fromkeys(host.API_NODE_FILES, "2" * 64),
        "nodeHashes": dict.fromkeys(host.NODE_BASE_FILES, "3" * 64),
    }
    monkeypatch.setattr(host, "source_package", lambda *_: deepcopy(package))

    def forbidden(*_args, **_kwargs):
        pytest.fail("operator fixtures must never launch SSH, Docker, git or another live command")

    monkeypatch.setattr(host, "child", forbidden)
    monkeypatch.setattr(host, "command", forbidden)
    case.update(host=host, private=private, scope_file=scope_file, clock=clock,
                receipts={}, remote_calls=[], acknowledgement=None, remote_fault=None,
                interrupt_native=False, native_pipes=[])

    def remote(packet, role, alias, deadline):
        assert alias == packet["selection"][role + "Host"]
        assert deadline.remaining() > 0
        case["remote_calls"].append((role, deepcopy(packet)))
        if role == "hub":
            scope, selection = packet["scope"], packet["selection"]
            answer = {"type": "held-restoration-v1", "receipt": {
                "scopeSha256": selection["scopeSha256"],
                "archiveSha256": scope["archive"]["sha256"], "archiveBytes": scope["archive"]["byteSize"],
                "manifestSha256": scope["manifest"]["sha256"], "manifestBytes": scope["manifest"]["byteSize"],
                "generation": selection["archiveGeneration"], "proofGeneration": selection["proofGeneration"],
                "receiptSha256": selection["receiptSha256"],
                "restoredAt": ClockDateTime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            }}
        else:
            assert role == "hz"
            mode = packet["mode"]
            if mode in ("proof", "intent"):
                native, pipe = _held_session_plan(case)
                plan = {key: value for key, value in native.items() if key != "witness"}
                if case["acknowledgement"] is None:
                    ack = _held_peer_ack(case, native)
                    ack["receipt"] = deepcopy(packet["pinnedRestoration"])
                    _held_peer_owner(ack)
                    case["acknowledgement"] = ack
            else:
                ack = case["acknowledgement"]
                # The DB transport stand-in preserves the real peer's one-shot fence.
                host.require(ack is not None and (not ack["complete"] if mode == "apply" else ack["complete"]))
                plan = ack["plan"]
                pipe = case["pipe"](mode, {"acknowledgement": deepcopy(ack)})
                if case["interrupt_native"]:
                    original_write = pipe.write

                    def interrupted_write(line):
                        if pipe.frames:
                            raise BrokenPipeError("private terminal details " + HELD_CONTROL_TOKEN)
                        return original_write(line)

                    pipe.write = interrupted_write
                native = case["session"].run_session(pipe, pipe)
                if mode == "apply":
                    ack.update(state="complete", complete=True,
                               result={key: value for key, value in native.items() if key != "witness"})
            case["native_pipes"].append(pipe)
            answer = {"type": "held-phase-v1", "runtimeSha256": "a" * 64, "result": {
                "plan": plan, "ownerSha256": case["acknowledgement"]["ownerSha256"],
                "complete": mode in ("apply", "verify"),
                "witnessSha256": host.digest(host.canonical(native["witness"])),
                "readerWitnesses": len(native["witness"]), "nodeRuntimeSha256": "b" * 64,
                "databaseReadOnly": mode in ("proof", "verify"),
                "peerRequests": 1 if mode in ("proof", "intent") else 2,
            }}
        if case["remote_fault"] is not None:
            case["remote_fault"](role, answer)
        return deepcopy(answer)

    monkeypatch.setattr(host, "run_remote", remote)

    def arguments(mode, *, label=None):
        source = case["scope"]["source"]
        argv = [mode, "--repo", str(tmp_path), "--source-revision", package["revision"],
                "--scope-file", str(scope_file), "--scope-sha256", case["arguments"]["scope_sha256"],
                "--expected-instance-id", source["instanceId"], "--expected-solver-id", source["solverId"],
                "--expected-engine-job-id", source["engineJobId"], "--archive-generation", "18446744073709551615",
                "--proof-generation", "7", "--receipt-sha256", "5" * 64,
                "--hub-host", "fixture-hub", "--hz-host", "fixture-hz",
                "--output", str(private / ((label or mode) + ".json"))]
        for name in ("proof", "intent", "apply")[:("proof", "intent", "apply", "verify").index(mode)]:
            path, sha = case["receipts"][name]
            argv += ["--" + name + "-receipt", str(path), "--" + name + "-sha256", sha]
        return argv

    def execute(mode, *, label=None):
        args = host.parser().parse_args(arguments(mode, label=label))
        result = host.execute(args)
        case["receipts"][mode] = (args.output, result["phaseSha256"])
        return result, json.loads(args.output.read_bytes())

    case.update(argv=arguments, execute=execute)
    return case


def test_held_operator_four_commands_pin_receipts_and_preserve_real_reader_access(held_operator_case, capsys):
    case = held_operator_case
    predecessors, original = {}, None
    saved = {}
    for mode, status in zip(("proof", "intent", "apply", "verify"),
                            ("proved", "intent-recorded", "applied", "verified")):
        # A saved complete apply may be verified after the original restore ages out.
        if mode == "verify":
            case["clock"][0] += 601
        result, phase = case["execute"](mode)
        assert result["status"] == status and phase["mode"] == mode
        if mode == "proof":
            assert datetime.fromisoformat(
                phase["restoration"]["restoredAt"].replace("Z", "+00:00")
            ).timestamp() == case["clock"][0]
        assert phase["predecessors"] == predecessors
        path, digest = case["receipts"][mode]
        raw = path.read_bytes()
        assert case["host"].digest(raw) == digest
        assert path.stat().st_mode & 0o777 == 0o600
        assert case["host"].parse_frame(raw) == phase
        assert phase["complete"] is (mode in ("apply", "verify"))
        original = phase["restoration"] if original is None else original
        assert phase["restoration"] == original
        assert phase["counters"]["removedBytesThisRun"] == (
            phase["plan"]["duplicateBytes"] if mode == "apply" else 0)
        assert phase["counters"]["duplicateFiles"] == len(case["payloads"])
        predecessors[mode] = digest
        saved[path] = raw
        assert all(previous.read_bytes() == contents for previous, contents in saved.items())
        _held_peer_survivors(case, expanded=mode in ("proof", "intent"))
        public = json.dumps(result)
        for private in (HELD_CONTROL_TOKEN, case["scope"]["source"]["token"], str(case["root"]), "held duplicate"):
            assert private not in public
    assert [role for role, _ in case["remote_calls"]] == ["hub", "hz"] * 4
    assert [len(pipe.frames) for pipe in case["native_pipes"]] == [1, 1, 2, 2]
    assert [phase for phase, _ in case["requests"]] == ["original"] * 6 + ["before"] * 2 + ["after"] * 4
    assert phase["freshRestorationSha256"] != case["host"].digest(case["host"].canonical(original))
    assert not list(case["private"].glob(".held-phase-*"))
    output = capsys.readouterr()
    assert not output.out and not output.err


@pytest.fixture
def held_operator_relay(held_operator_case, monkeypatch):
    """Exercise the actual HZ relay with private pipe/container observations only.

    Signed bodies are opaque at this boundary; native-session tests above own
    authentication. No subprocess, service, lock or deployed path is opened.
    """
    case = held_operator_case
    _, phase = case["execute"]("proof")
    host = case["host"]
    packet = deepcopy(case["remote_calls"][-1][1])
    topology = {name: {"id": "fixture-" + name} for name in ("sweeper", "worker", "api", "node-api")}
    volume = {"fixture": "same-volume"}
    worker = {"volume": volume, "nativeSha256": "1" * 64}
    api = {"volume": volume, "nativeSha256": "2" * 64}
    marker = case["private"] / "deployed-source.json"
    marker.write_bytes(host.canonical({"sourceRevision": "e" * 40}))
    monkeypatch.setattr(host, "DEPLOY_MARKER", marker)
    relay = SimpleNamespace(packet=packet, sent=[], exited=[], finished=[], topology_reads=0,
                            api_checks=[], rechecks=[], fault=None, queues={})

    @contextmanager
    def lock():
        def recheck():
            relay.rechecks.append(True)
        yield "fixture-lock-identity", recheck

    def containers(*_args):
        relay.topology_reads += 1
        if relay.fault == "topology" and relay.topology_reads == 2:
            return {**topology, "worker": {"id": "changed-fixture-worker"}}
        if relay.fault == "marker" and relay.topology_reads == 2:
            marker.write_bytes(host.canonical({"sourceRevision": "f" * 40}))
        if relay.fault == "final-drift" and relay.topology_reads == 4:
            return {**topology, "worker": {"id": "changed-fixture-worker"}}
        return deepcopy(topology)

    def engine_call(_container, _packet, role, _deadline):
        value = deepcopy(worker if role == "probe-worker" else api)
        if relay.fault == "volume" and role == "probe-api":
            value["volume"] = {"fixture": "different-volume"}
        return value

    @contextmanager
    def child(argv):
        name = "node" if argv[0] == "docker" else "native"
        try:
            yield SimpleNamespace(stdin=name + "-in", stdout=name)
        finally:
            relay.exited.append(name)

    def read_frame(pipe, _deadline, limit=128 * 1024):
        if relay.fault == "interruption" and pipe == "native":
            raise BrokenPipeError("synthetic private interrupted pipe details")
        raw = relay.queues[pipe].pop(0)
        return host.parse_frame(raw, limit)

    monkeypatch.setattr(host, "deployment_lock", lock)
    monkeypatch.setattr(host, "containers", containers)
    monkeypatch.setattr(host, "engine_call", engine_call)
    monkeypatch.setattr(host, "check_api_node", lambda *_: relay.api_checks.append(True))
    monkeypatch.setattr(host, "_container_argv", lambda *_: (["fixture-native"], b"fixture-boot\n"))
    monkeypatch.setattr(host, "child", child)
    monkeypatch.setattr(host, "read_frame", read_frame)
    monkeypatch.setattr(host, "send_frame", lambda pipe, value, *_: relay.sent.append((pipe, deepcopy(value))))
    monkeypatch.setattr(host, "write_bytes", lambda *_: None)
    monkeypatch.setattr(host, "finish", lambda process, _: relay.finished.append(process.stdout))
    runtime = host.digest(host.canonical({
        "containers": topology, "deployLock": "fixture-lock-identity", "deployMarkerSha256": host.digest(marker.read_bytes()),
        "nativeSha256": {"worker": worker["nativeSha256"], "api": api["nativeSha256"]}, "volume": volume,
    }))

    def call(mode="apply"):
        packet["mode"] = mode
        packet["prior"] = None if mode == "proof" else {**phase, "runtimeSha256": runtime}
        if relay.fault == "runtime":
            packet["prior"]["runtimeSha256"] = "f" * 64
        result = {"plan": phase["plan"], "ownerSha256": phase["ownerSha256"],
                  "nodeRuntimeSha256": phase["nodeRuntimeSha256"], "witnessSha256": phase["witnessSha256"],
                  "complete": mode in ("apply", "verify"), "databaseReadOnly": mode in ("proof", "verify"),
                  "peerRequests": 1 if mode in ("proof", "intent") else 2, "readerWitnesses": 2}
        sequence = [("plan", "planned")] if mode in ("proof", "intent") else [
            (mode, "authorize"), ("authorized", "applied" if mode == "apply" else "verified")]

        def frame(method):
            return {"nonce": "c" * 64, "method": method, "body": {"opaque": "fixture-only"}, "mac": "d" * 64}

        relay.requests = [frame(request) for request, _ in sequence]
        relay.responses = [frame(response) for _, response in sequence]
        if relay.fault == "nonce":
            relay.responses[0]["nonce"] = "e" * 64
        if relay.fault == "method":
            relay.requests[0]["method"] = "verify"
        relay.queues = {
            "node": [host.canonical(value) + b"\n" for value in [*relay.requests, {"type": "held-result-v1", "result": result}]],
            "native": [host.canonical(value) + b"\n" for value in relay.responses],
        }
        if relay.fault == "malformed":
            relay.queues["node"][0] = b'{"nonce":0,"nonce":1}\n'
        return host.hz_phase(packet, host.Deadline())

    relay.call, relay.case, relay.runtime = call, case, runtime
    return relay


@pytest.mark.parametrize("mode", ["proof", "intent", "apply", "verify"])
def test_held_operator_hz_relay_preserves_exact_frames_and_rechecks_runtime(held_operator_relay, mode):
    relay = held_operator_relay
    answer = relay.call(mode)
    assert answer["type"] == "held-phase-v1" and answer["runtimeSha256"] == relay.runtime
    assert answer["result"]["complete"] is (mode in ("apply", "verify"))
    assert [value for pipe, value in relay.sent if pipe == "native-in"] == relay.requests
    assert [value for pipe, value in relay.sent[1:] if pipe == "node-in"] == relay.responses
    count = 1 if mode in ("proof", "intent") else 2
    assert relay.topology_reads == count + 2 and len(relay.rechecks) == count + 1
    assert relay.finished == ["native", "node"] and sorted(relay.exited) == ["native", "node"]
    assert len(relay.api_checks) == 2 and all(not queue for queue in relay.queues.values())
    _held_peer_survivors(relay.case)


@pytest.mark.parametrize("fault", ["runtime", "volume", "topology", "marker", "nonce", "method", "malformed", "interruption", "final-drift"])
def test_held_operator_hz_relay_refuses_drift_or_interruption_without_replaying_frames(held_operator_relay, fault):
    relay = held_operator_relay
    relay.fault = fault
    with pytest.raises((relay.case["host"].HeldOperatorRefused, BrokenPipeError)):
        relay.call()
    native = [value for pipe, value in relay.sent if pipe == "native-in"]
    assert len(native) <= 2
    if fault != "final-drift":
        assert all(frame["method"] != "authorized" for frame in native)
    if fault in ("runtime", "volume"):
        assert not relay.sent and not relay.exited
    else:
        assert sorted(relay.exited) == ["native", "node"]
    _held_peer_survivors(relay.case)


@pytest.mark.parametrize("fault", [
    "byte-pin", "extra-field", "predecessor", "source", "selection", "complete", "counter-bool",
    "generation", "created-future", "runtime-chain", "owner-chain", "node-chain", "plan-chain",
])
def test_held_operator_refuses_wrong_predecessor_before_remote_or_native_work(held_operator_case, fault):
    case = held_operator_case
    case["execute"]("proof")
    case["execute"]("intent")
    args = case["host"].parser().parse_args(case["argv"]("apply"))
    path = args.intent_receipt
    phase = json.loads(path.read_bytes())
    if fault == "byte-pin":
        args.intent_sha256 = "f" * 64
    else:
        if fault == "extra-field":
            phase["private"] = "untrusted input must remain private"
        elif fault == "predecessor":
            phase["predecessors"]["proof"] = "f" * 64
        elif fault in ("source", "selection"):
            phase[fault + "Sha256"] = "f" * 64
        elif fault == "complete":
            phase["complete"] = True
        elif fault == "counter-bool":
            phase["counters"]["readerWitnesses"] = True
        elif fault == "generation":
            phase["restoration"]["proofGeneration"] = "8"
        elif fault == "created-future":
            phase["createdAt"] = "2099-01-01T00:00:00.000Z"
        elif fault == "plan-chain":
            phase["plan"]["planSha256"] = "f" * 64
        else:
            phase[{"runtime-chain": "runtimeSha256", "owner-chain": "ownerSha256",
                   "node-chain": "nodeRuntimeSha256"}[fault]] = "f" * 64
        raw = case["host"].canonical(phase) + b"\n"
        path.write_bytes(raw)
        args.intent_sha256 = case["host"].digest(raw)
    before = len(case["remote_calls"])
    with pytest.raises(case["host"].HeldOperatorRefused):
        case["host"].execute(args)
    assert len(case["remote_calls"]) == before and not args.output.exists()
    _held_peer_survivors(case)


@pytest.mark.parametrize("mode", ["intent", "apply"])
def test_held_operator_fresh_restore_never_renews_an_expired_original_proof(held_operator_case, mode):
    case = held_operator_case
    case["execute"]("proof")
    if mode == "apply":
        case["execute"]("intent")
    case["clock"][0] += 601
    before = len(case["remote_calls"])
    with pytest.raises(case["host"].HeldOperatorRefused):
        case["execute"](mode)
    assert len(case["remote_calls"]) == before
    assert not (case["private"] / (mode + ".json")).exists()
    _held_peer_survivors(case)


@pytest.mark.parametrize("fault", ["generation", "proofGeneration", "receiptSha256", "scopeSha256",
                                      "archiveBytes", "extra", "stale", "future", "type"])
def test_held_operator_refuses_wrong_or_stale_fresh_restore_before_native_session(held_operator_case, fault):
    case = held_operator_case

    def tamper(role, answer):
        assert role == "hub"
        receipt = answer["receipt"]
        if fault == "extra":
            receipt["provider"] = "private raw provider response"
        elif fault in ("stale", "future"):
            stamp = case["clock"][0] + (-601 if fault == "stale" else 60)
            receipt["restoredAt"] = datetime.fromtimestamp(stamp, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        elif fault == "type":
            answer["type"] = "held-phase-v1"
        else:
            receipt[fault] = {"generation": "2", "proofGeneration": "8", "archiveBytes": True}.get(fault, "f" * 64)

    case["remote_fault"] = tamper
    with pytest.raises(case["host"].HeldOperatorRefused):
        case["execute"]("proof")
    assert [role for role, _ in case["remote_calls"]] == ["hub"]
    assert not case["requests"] and not (case["private"] / "proof.json").exists()
    _held_peer_survivors(case)


@pytest.mark.parametrize("fault", ["runtime", "node", "owner", "plan", "read-only", "requests", "witnesses", "complete"])
def test_held_operator_rejects_runtime_or_native_result_drift_without_publishing_intent(held_operator_case, fault):
    case = held_operator_case
    case["execute"]("proof")

    def tamper(role, answer):
        if role != "hz":
            return
        if fault == "runtime":
            answer["runtimeSha256"] = "f" * 64
        elif fault == "plan":
            answer["result"]["plan"]["planSha256"] = "f" * 64
        else:
            key, value = {"node": ("nodeRuntimeSha256", "f" * 64), "owner": ("ownerSha256", "f" * 64),
                          "read-only": ("databaseReadOnly", True), "requests": ("peerRequests", 2),
                          "witnesses": ("readerWitnesses", 0), "complete": ("complete", True)}[fault]
            answer["result"][key] = value

    case["remote_fault"] = tamper
    with pytest.raises(case["host"].HeldOperatorRefused):
        case["execute"]("intent")
    assert not (case["private"] / "intent.json").exists()
    _held_peer_survivors(case)


def test_held_operator_interrupted_native_apply_cannot_be_replayed_or_reproved(held_operator_case, capsys):
    case = held_operator_case
    case["execute"]("proof")
    case["execute"]("intent")
    saved = {path: path.read_bytes() for path, _ in case["receipts"].values()}
    case["interrupt_native"] = True
    with pytest.raises(case["session"].HeldSessionRefused):
        case["execute"]("apply")
    assert not (case["private"] / "apply.json").exists()
    marker = case["marker_path"].read_bytes()
    case["interrupt_native"] = False
    for mode in ("proof", "intent", "apply"):
        with pytest.raises(case["session"].HeldSessionRefused):
            case["execute"](mode, label="retry-" + mode)
        assert not (case["private"] / ("retry-" + mode + ".json")).exists()
        assert case["marker_path"].read_bytes() == marker
        assert all(path.read_bytes() == raw for path, raw in saved.items())
        _held_peer_survivors(case, expanded=False)
    # Verify also requires the actual saved complete apply receipt; an interrupted
    # invocation cannot substitute its earlier intent or recover through replay.
    argv = case["argv"]("apply", label="verify-without-apply")
    argv[0] = "verify"
    with pytest.raises(SystemExit) as refused:
        case["host"].parser().parse_args(argv)
    assert refused.value.code == 2
    output = capsys.readouterr()
    assert not output.out and output.err == case["host"].REFUSAL + "\n"
    assert not (case["private"] / "verify-without-apply.json").exists()


def test_held_operator_complete_apply_requires_verify_and_never_replays_native_removal(held_operator_case):
    case = held_operator_case
    for mode in ("proof", "intent", "apply"):
        case["execute"](mode)
    marker = case["marker_path"].read_bytes()
    before = len(case["native_pipes"])
    with pytest.raises(case["host"].HeldOperatorRefused):
        case["execute"]("apply", label="replayed-apply")
    assert len(case["native_pipes"]) == before
    assert not (case["private"] / "replayed-apply.json").exists()
    assert case["marker_path"].read_bytes() == marker
    for label in ("verify", "verify-again"):
        result, _ = case["execute"]("verify", label=label)
        assert result["counters"]["removedBytesThisRun"] == 0
        assert case["marker_path"].read_bytes() == marker
        _held_peer_survivors(case, expanded=False)


@pytest.mark.parametrize("fault", ["existing", "symlink", "public-parent", "public-scope", "scope-hardlink"])
def test_held_operator_requires_private_exclusive_paths_before_any_remote_work(held_operator_case, fault):
    case = held_operator_case
    args = case["host"].parser().parse_args(case["argv"]("proof"))
    if fault == "existing":
        args.output.write_bytes(b"retain existing receipt")
    elif fault == "symlink":
        args.output.symlink_to(case["scope_file"])
    elif fault == "public-parent":
        case["private"].chmod(0o755)
    elif fault == "public-scope":
        case["scope_file"].chmod(0o644)
    else:
        case["host"].os.link(case["scope_file"], case["private"] / "scope-copy.json")
    before = case["scope_file"].read_bytes()
    with pytest.raises(case["host"].HeldOperatorRefused):
        case["host"].execute(args)
    assert not case["remote_calls"] and case["scope_file"].read_bytes() == before
    if fault == "existing":
        assert args.output.read_bytes() == b"retain existing receipt"
    _held_peer_survivors(case)


@pytest.mark.parametrize("fsync_call", [1, 2], ids=["file", "directory"])
def test_held_operator_interrupted_receipt_publication_never_leaves_a_success_receipt(held_operator_case, monkeypatch, fsync_call):
    case = held_operator_case
    _, phase = case["execute"]("proof")
    host = case["host"]
    output = case["private"] / "interrupted-publication.json"
    saved = {path: path.read_bytes() for path, _ in case["receipts"].values()}
    native_fsync = host.os.fsync
    calls = []

    def interrupted(fd):
        calls.append(("directory" if host.stat.S_ISDIR(host.os.fstat(fd).st_mode) else "file", output.exists()))
        if len(calls) == fsync_call:
            raise OSError("synthetic private receipt-sync failure")
        return native_fsync(fd)

    # Keep fault injection local to this imported wrapper, not Python's shared os.
    monkeypatch.setattr(host, "os", SimpleNamespace(**{**vars(host.os), "fsync": interrupted}))
    with pytest.raises(OSError):
        host.write_phase(output, phase)
    assert calls == ([("file", False)] if fsync_call == 1 else [
        ("file", False), ("directory", True), ("directory", False),
    ])
    assert not output.exists(), "a refused publication must not leave a usable success receipt"
    assert not list(case["private"].glob(".held-phase-*"))
    assert all(path.read_bytes() == raw for path, raw in saved.items())
    _held_peer_survivors(case)


@pytest.mark.parametrize("failure", [RuntimeError, KeyboardInterrupt, BrokenPipeError])
def test_held_operator_main_suppresses_private_failures_without_a_success_receipt(held_operator_case, monkeypatch, capsys, failure):
    case = held_operator_case
    alarms = []
    monkeypatch.setattr(case["host"], "signal", SimpleNamespace(
        SIGALRM=14, signal=lambda *_: None, alarm=alarms.append,
    ))

    def refuse(*_args):
        raise failure(HELD_CONTROL_TOKEN + " private SQL/provider/raw evidence " + str(case["root"]))

    monkeypatch.setattr(case["host"], "run_remote", refuse)
    assert case["host"].main(case["argv"]("proof")) == 1
    output = capsys.readouterr()
    assert output.out == "" and output.err == case["host"].REFUSAL + "\n"
    assert alarms == [case["host"].TOTAL_SECONDS, 0]
    assert not (case["private"] / "proof.json").exists()
    _held_peer_survivors(case)


def test_remote_only_render_endpoints_hold_hydration_lease(
    client, remote_case, tmp_path, monkeypatch
):
    job_id, _case_dir, evidence_dir = remote_case
    _write_manifest(evidence_dir, ["VTK/frame.vtu"])
    hydrated = tmp_path / "hydrated"
    (hydrated / "VTK").mkdir(parents=True)
    (hydrated / "evidence_manifest.json").write_text(
        json.dumps({"windowStart": 3.0, "windowEnd": 4.0}), encoding="utf-8"
    )
    lease = {"active": False, "enters": 0, "exits": 0}

    @contextmanager
    def fake_hydrated_render_source(actual_evidence_dir, _settings):
        assert actual_evidence_dir == evidence_dir
        assert lease["active"] is False
        lease["active"] = True
        lease["enters"] += 1
        try:
            yield hydrated
        finally:
            lease["active"] = False
            lease["exits"] += 1

    def fake_custom(source_dir, out_dir, *_args, **_kwargs):
        assert lease["active"] is True
        assert source_dir == hydrated
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "custom.png").write_bytes(b"custom-image")
        return "custom.png"

    def fake_extents(source_dir, *_args, **_kwargs):
        assert lease["active"] is True
        assert source_dir == hydrated
        return {"pressure": {"vmin": -1.0, "vmax": 1.0}}

    def fake_contours(source_dir, out_dir, *_args, **_kwargs):
        assert lease["active"] is True
        assert source_dir == hydrated
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "pressure.png").write_bytes(b"default-image")
        return {"pressure": "pressure.png"}

    monkeypatch.setattr(api_main, "hydrated_render_source", fake_hydrated_render_source)
    monkeypatch.setattr(api_main, "render_custom_field", fake_custom)
    monkeypatch.setattr(api_main, "compute_field_extents", fake_extents)
    monkeypatch.setattr(api_main, "render_contours", fake_contours)

    common = {
        "case_slug": "case-1",
        "airfoil_points": [[0.0, 0.0], [1.0, 0.0]],
        "chord": 1.0,
        "speed": 20.0,
    }
    rendered = client.post(
        f"/jobs/{job_id}/render-field",
        json={**common, "field": "pressure"},
    )
    assert rendered.status_code == 200, rendered.text
    assert lease["active"] is False

    extents = client.post(
        f"/jobs/{job_id}/field-extents",
        json={**common, "fields": ["pressure"]},
    )
    assert extents.status_code == 200, extents.text
    assert extents.json()["window_start"] == 1.0
    assert extents.json()["window_end"] == 2.0
    assert lease["active"] is False

    defaults = client.post(
        f"/jobs/{job_id}/render-default-media",
        json={
            **common,
            "fields": ["pressure"],
            "scales": {"pressure": {"vmin": -1.0, "vmax": 1.0}},
        },
    )
    assert defaults.status_code == 200, defaults.text
    assert defaults.json()["images"][0]["field"] == "pressure"
    assert lease == {"active": False, "enters": 3, "exits": 3}


def test_archive_source_mode_forces_volume_hydration_for_every_render_endpoint(
    client, remote_case, tmp_path, monkeypatch
):
    job_id, _case_dir, evidence_dir = remote_case
    (evidence_dir / EVIDENCE_POINTER_NAME).unlink()
    (evidence_dir / "VTK").mkdir()
    hydrated = tmp_path / "volume-hydrated"
    (hydrated / "VTK").mkdir(parents=True)
    lease = {"active": False, "enters": 0, "exits": 0}

    @contextmanager
    def exact_volume(actual_evidence_dir, _settings):
        assert actual_evidence_dir == evidence_dir
        assert lease["active"] is False
        lease["active"] = True
        lease["enters"] += 1
        try:
            yield hydrated
        finally:
            lease["active"] = False
            lease["exits"] += 1

    @contextmanager
    def forbidden_remote(*_args, **_kwargs):
        raise AssertionError("volume-backed evidence must not use GCS hydration")
        yield  # pragma: no cover

    def fake_custom(source_dir, out_dir, *_args, **_kwargs):
        assert lease["active"] is True
        assert source_dir == hydrated
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "custom.png").write_bytes(b"custom-image")
        return "custom.png"

    def fake_extents(source_dir, *_args, **_kwargs):
        assert lease["active"] is True
        assert source_dir == hydrated
        return {"pressure": {"vmin": -1.0, "vmax": 1.0}}

    def fake_contours(source_dir, out_dir, *_args, **_kwargs):
        assert lease["active"] is True
        assert source_dir == hydrated
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "pressure.png").write_bytes(b"default-image")
        return {"pressure": "pressure.png"}

    monkeypatch.setattr(api_main, "hydrated_volume_render_source", exact_volume)
    monkeypatch.setattr(api_main, "hydrated_render_source", forbidden_remote)
    monkeypatch.setattr(api_main, "render_custom_field", fake_custom)
    monkeypatch.setattr(api_main, "compute_field_extents", fake_extents)
    monkeypatch.setattr(api_main, "render_contours", fake_contours)

    common = {
        "case_slug": "case-1",
        "airfoil_points": [[0.0, 0.0], [1.0, 0.0]],
        "chord": 1.0,
        "speed": 20.0,
        "source_mode": "archive",
    }
    rendered = client.post(
        f"/jobs/{job_id}/render-field",
        json={**common, "field": "pressure"},
    )
    assert rendered.status_code == 200, rendered.text

    extents = client.post(
        f"/jobs/{job_id}/field-extents",
        json={**common, "fields": ["pressure"]},
    )
    assert extents.status_code == 200, extents.text

    defaults = client.post(
        f"/jobs/{job_id}/render-default-media",
        json={
            **common,
            "fields": ["pressure"],
            "scales": {"pressure": {"vmin": -1.0, "vmax": 1.0}},
        },
    )
    assert defaults.status_code == 200, defaults.text
    assert lease == {"active": False, "enters": 3, "exits": 3}


def test_inline_remote_pointer_renders_brokered_evidence_without_local_job(
    client, tmp_path, monkeypatch
):
    """Hub-imported evidence has no matching local engine job directory.

    The exact generation-pinned GCS identity must therefore be sufficient to
    compute extents and persist default media under the synthetic sync job id.
    """

    store = JobStore()
    job_id = f"sync:brokered-test:{uuid.uuid4().hex}"
    hydrated = tmp_path / "brokered-hydrated"
    (hydrated / "VTK").mkdir(parents=True)
    (hydrated / "evidence_manifest.json").write_text(
        json.dumps({"windowStart": 5.0, "windowEnd": 6.0}), encoding="utf-8"
    )
    pointer = {
        "schemaVersion": 1,
        "format": "tar+zstd",
        "bucket": "airfoils-pro-storage-bucket",
        "objectKey": f"solver-evidence/v1/sha256/{'a' * 2}/{'a' * 64}.tar.zst",
        "generation": "18446744073709551615",
        "storedSha256": "a" * 64,
        "storedSize": 4096,
        "tarSha256": "b" * 64,
        "tarSize": 8192,
        "crc32c": "AAAAAA==",
        "zstdLevel": 10,
        "createdAt": "2026-07-20T00:00:00.000Z",
    }
    observed = {"pointer": None, "lease": False}

    @contextmanager
    def exact_remote(actual_pointer, _settings):
        assert actual_pointer.to_dict() == pointer
        assert observed["lease"] is False
        observed["pointer"] = actual_pointer
        observed["lease"] = True
        try:
            yield hydrated
        finally:
            observed["lease"] = False

    def fake_extents(source_dir, *_args, **_kwargs):
        assert observed["lease"] is True
        assert source_dir == hydrated
        return {"pressure": {"min": -1.0, "max": 1.0, "finite_count": 4}}

    def fake_contours(source_dir, out_dir, *_args, **_kwargs):
        assert observed["lease"] is True
        assert source_dir == hydrated
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "pressure.png").write_bytes(b"brokered-default-image")
        return {"pressure": "pressure.png"}

    monkeypatch.setattr(api_main, "hydrated_pointer_render_source", exact_remote)
    monkeypatch.setattr(api_main, "compute_field_extents", fake_extents)
    monkeypatch.setattr(api_main, "render_contours", fake_contours)
    common = {
        "case_slug": "case-1",
        "evidence_base": "evidence",
        "airfoil_points": [[0.0, 0.0], [1.0, 0.0]],
        "chord": 1.0,
        "speed": 20.0,
        "source_mode": "archive",
        "remote": pointer,
    }
    try:
        assert not store.exists(job_id)
        extents = client.post(
            f"/jobs/{job_id}/field-extents",
            json={**common, "fields": ["pressure"]},
        )
        assert extents.status_code == 200, extents.text
        assert extents.json()["window_start"] == 5.0
        assert extents.json()["window_end"] == 6.0

        defaults = client.post(
            f"/jobs/{job_id}/render-default-media",
            json={
                **common,
                "fields": ["pressure"],
                "scales": {"pressure": {"vmin": -1.0, "vmax": 1.0}},
            },
        )
        assert defaults.status_code == 200, defaults.text
        media_path = store.file_path(
            job_id,
            defaults.json()["images"][0]["url"].split("/files/", 1)[1],
        )
        assert media_path.read_bytes() == b"brokered-default-image"
        assert observed["pointer"] is not None
        assert observed["lease"] is False
    finally:
        shutil.rmtree(store.job_dir(job_id), ignore_errors=True)


def test_render_prefers_existing_local_finalized_vtk(
    client, remote_case, monkeypatch
):
    job_id, case_dir, evidence_dir = remote_case
    expected = evidence_dir
    (expected / "VTK").mkdir(parents=True)
    # Even if a mutable live case is also present, finalized exact evidence
    # has priority.
    (case_dir / "VTK").mkdir(parents=True)

    @contextmanager
    def forbidden_remote(*_args, **_kwargs):
        raise AssertionError("local VTK must not hydrate remote evidence")
        yield  # pragma: no cover

    def fake_extents(source_dir, *_args, **_kwargs):
        assert source_dir == expected
        return {}

    monkeypatch.setattr(api_main, "hydrated_render_source", forbidden_remote)
    monkeypatch.setattr(api_main, "compute_field_extents", fake_extents)
    response = client.post(
        f"/jobs/{job_id}/field-extents",
        json={
            "case_slug": "case-1",
            "airfoil_points": [[0.0, 0.0], [1.0, 0.0]],
            "chord": 1.0,
            "speed": 20.0,
            "fields": ["pressure"],
        },
    )
    assert response.status_code == 200, response.text


def test_render_uses_remote_exact_generation_over_mutable_live_case(
    client, remote_case, tmp_path, monkeypatch
):
    job_id, case_dir, evidence_dir = remote_case
    (case_dir / "VTK").mkdir(parents=True)
    hydrated = tmp_path / "hydrated"
    (hydrated / "VTK").mkdir(parents=True)
    calls = 0

    @contextmanager
    def exact_remote(actual_evidence_dir, _settings):
        nonlocal calls
        assert actual_evidence_dir == evidence_dir
        calls += 1
        yield hydrated

    def fake_extents(source_dir, *_args, **_kwargs):
        assert source_dir == hydrated
        return {}

    monkeypatch.setattr(api_main, "hydrated_render_source", exact_remote)
    monkeypatch.setattr(api_main, "compute_field_extents", fake_extents)
    response = client.post(
        f"/jobs/{job_id}/field-extents",
        json={
            "case_slug": "case-1",
            "airfoil_points": [[0.0, 0.0], [1.0, 0.0]],
            "chord": 1.0,
            "speed": 20.0,
            "fields": ["pressure"],
        },
    )
    assert response.status_code == 200, response.text
    assert calls == 1


def test_job_archive_expected_identity_verifies_remote_bytes_and_generation(
    client, remote_case, tmp_path, monkeypatch
):
    job_id, _case_dir, evidence_dir = remote_case
    archive = b"verified-generation-pinned-zstandard"
    pointer = _write_pointer(evidence_dir, archive)
    cached = tmp_path / "verified-archive.tar.zst"
    cached.write_bytes(archive)
    seen = []

    class ExactRemoteStore:
        @contextmanager
        def archive_source(self, exact_pointer):
            seen.append(exact_pointer)
            assert exact_pointer.bucket == pointer["bucket"]
            assert exact_pointer.object_key == pointer["objectKey"]
            assert str(exact_pointer.generation) == pointer["generation"]
            yield cached

    monkeypatch.setattr(
        api_main, "evidence_object_store", lambda _settings: ExactRemoteStore()
    )
    response = client.get(
        f"/jobs/{job_id}/files/cases/case-1/evidence/engine_evidence.tar.zst",
        params=_expected_pointer_params(pointer),
    )
    assert response.status_code == 200, response.text
    assert response.content == archive
    assert response.headers["x-content-sha256"] == pointer["storedSha256"]
    assert response.headers["x-gcs-generation"] == pointer["generation"]
    assert len(seen) == 1

    mismatched = _expected_pointer_params(pointer)
    mismatched["expected_generation"] = "18446744073709551614"
    response = client.get(
        f"/jobs/{job_id}/files/cases/case-1/evidence/engine_evidence.tar.zst",
        params=mismatched,
    )
    assert response.status_code == 409
    assert "expected immutable generation" in response.json()["detail"]
    assert len(seen) == 1


def test_job_archive_expected_identity_rejects_corrupt_local_bytes(
    client, remote_case, monkeypatch
):
    job_id, _case_dir, evidence_dir = remote_case
    pointer = _write_pointer(evidence_dir, b"genuine-zstandard-archive")
    (evidence_dir / "engine_evidence.tar.zst").write_bytes(
        b"corrupt-local-archive-bytes"
    )

    class ForbiddenRemoteStore:
        def archive_source(self, *_args):  # pragma: no cover - defensive
            raise AssertionError("a present local archive must be verified locally")

    monkeypatch.setattr(
        api_main, "evidence_object_store", lambda _settings: ForbiddenRemoteStore()
    )
    response = client.get(
        f"/jobs/{job_id}/files/cases/case-1/evidence/engine_evidence.tar.zst",
        params=_expected_pointer_params(pointer),
    )
    assert response.status_code == 502
    assert "does not match the immutable generation" in response.json()["detail"]


def test_job_files_stream_archive_and_every_packaged_artifact_from_remote_cache(
    client, remote_case, tmp_path, monkeypatch
):
    job_id, _case_dir, evidence_dir = remote_case
    members = [
        "openfoam/logs/log.simpleFoam",
        "openfoam/steady/system/controlDict",
        "openfoam/steady/constant/polyMesh/points",
        "time_directories/1/U",
        "VTK/frame.vtu",
    ]
    _write_manifest(evidence_dir, members)
    live_leases: set[str] = set()

    class FakeRemoteStore:
        @contextmanager
        def archive_source(self, pointer_path):
            assert pointer_path == evidence_dir / EVIDENCE_POINTER_NAME
            path = tmp_path / "cached-archive.tar.zst"
            path.write_bytes(b"verified-zstandard")
            live_leases.add("archive")
            try:
                yield path
            finally:
                live_leases.remove("archive")
                path.unlink(missing_ok=True)

        @contextmanager
        def member_source(self, pointer_path, member_path):
            assert pointer_path == evidence_dir / EVIDENCE_POINTER_NAME
            assert member_path in members
            path = tmp_path / f"member-{members.index(member_path)}"
            path.write_bytes(f"verified:{member_path}".encode())
            live_leases.add(member_path)
            try:
                yield path
            finally:
                live_leases.remove(member_path)
                path.unlink(missing_ok=True)

    monkeypatch.setattr(api_main, "evidence_object_store", lambda _settings: FakeRemoteStore())

    archive = client.get(
        f"/jobs/{job_id}/files/cases/case-1/evidence/engine_evidence.tar.zst"
    )
    assert archive.status_code == 200, archive.text
    assert archive.headers["content-type"].startswith("application/zstd")
    assert archive.content == b"verified-zstandard"
    assert live_leases == set()
    assert not (tmp_path / "cached-archive.tar.zst").exists()

    for member in members:
        response = client.get(
            f"/jobs/{job_id}/files/cases/case-1/evidence/{member}"
        )
        assert response.status_code == 200, response.text
        assert response.content == f"verified:{member}".encode()
        assert live_leases == set()


def test_job_file_does_not_hydrate_unlisted_or_excluded_members(
    client, remote_case, monkeypatch
):
    job_id, _case_dir, evidence_dir = remote_case
    _write_manifest(evidence_dir, [])

    class ForbiddenRemoteStore:
        def archive_source(self, *_args):  # pragma: no cover - defensive
            raise AssertionError("archive source should not be used")

        def member_source(self, *_args):  # pragma: no cover - defensive
            raise AssertionError("member source should not be used")

    monkeypatch.setattr(api_main, "evidence_object_store", lambda _settings: ForbiddenRemoteStore())
    unlisted = client.get(
        f"/jobs/{job_id}/files/cases/case-1/evidence/VTK/missing.vtu"
    )
    assert unlisted.status_code == 404
    missing_frame = client.get(
        f"/jobs/{job_id}/files/cases/case-1/evidence/frames/pressure/f0000.png"
    )
    assert missing_frame.status_code == 404


def test_job_file_reports_remote_integrity_failure(
    client, remote_case, monkeypatch
):
    job_id, _case_dir, evidence_dir = remote_case
    member = "VTK/bad.vtu"
    _write_manifest(evidence_dir, [member])

    class CorruptRemoteStore:
        @contextmanager
        def member_source(self, *_args):
            raise EvidenceHydrationError("downloaded archive SHA-256 does not match pointer")
            yield  # pragma: no cover

    monkeypatch.setattr(api_main, "evidence_object_store", lambda _settings: CorruptRemoteStore())
    response = client.get(
        f"/jobs/{job_id}/files/cases/case-1/evidence/{member}"
    )
    assert response.status_code == 502
    assert "could not be verified" in response.json()["detail"]


def test_remote_pointer_without_configured_store_is_service_unavailable(
    client, remote_case, monkeypatch
):
    job_id, _case_dir, evidence_dir = remote_case
    member = "openfoam/logs/log.simpleFoam"
    _write_manifest(evidence_dir, [member])
    monkeypatch.setattr(api_main, "evidence_object_store", lambda _settings: None)
    response = client.get(
        f"/jobs/{job_id}/files/cases/case-1/evidence/{member}"
    )
    assert response.status_code == 503
    assert response.json()["detail"] == "Remote evidence storage is not configured"
