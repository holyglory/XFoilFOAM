"""Import-only held-HZ peer for a verified invocation in the deployed worker.

Use the worker's installed airfoilfoam modules/settings and writable job volume.
The parent supplies the exact sweeper acknowledgement and rechecks DB ownership
and independent restoration in callback(acknowledgement, summary), under the
guard's native locks. This module has no cloud/DB client or launch interface.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import hashlib
from http.client import HTTPConnection
import importlib.util
import json
from pathlib import Path
import re
from typing import Callable
from urllib.parse import quote

from airfoilfoam.config import get_settings


_spec = importlib.util.spec_from_file_location(
    "_hz_held_local_guard", Path(__file__).with_name("hz_held_guard.py")
)
guard = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(guard)
_PLAN_FIELDS = "state scopeSha256 planSha256 duplicateBytes duplicateCount removedBytes"
_ACK_FIELDS = ("schemaVersion ownerSha256 databaseOwnerSha256 checkpointOwnerSha256 "
               "scopeSha256 scope receipt plan complete state applyToken result")
_SHA = re.compile(r"[a-f0-9]{64}")
_UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
_TIME = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?"
                   r"(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])")
_MAX_BYTES = 256 * 1024**3


class HeldLocalPeerRefused(ValueError):
    """A safe refusal; never includes input, bearer, signature or HTTP body."""


def _require(ok: object, message: str) -> None:
    if not ok:
        raise HeldLocalPeerRefused(message)


def _exact(value: object, fields: str) -> bool:
    return type(value) is dict and set(value) == set(fields.split())


def _json(value: object) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":"),
                       ensure_ascii=True, allow_nan=False) + "\n").encode("utf-8")


def _sha(value: object) -> bool:
    return type(value) is str and _SHA.fullmatch(value) is not None


def _positive(value: object) -> bool:
    return type(value) is int and 0 < value <= 9_007_199_254_740_991


def _generation(value: object) -> bool:
    return (type(value) is str and re.fullmatch(r"[1-9][0-9]{0,19}", value) is not None
            and int(value) <= 18_446_744_073_709_551_615)


def _plan(value: object, scope: dict, scope_sha256: str, expected_plan: str) -> None:
    _require(_exact(value, _PLAN_FIELDS), "native plan fields differ")
    _require(value["state"] == "planned" and value["scopeSha256"] == scope_sha256
             and _sha(value["planSha256"]) and value["planSha256"] == expected_plan
             and _positive(value["duplicateBytes"]) and _positive(value["duplicateCount"])
             and value["duplicateCount"] == scope["manifest"]["closedMemberCount"] - 1
             and value["duplicateBytes"] <= min(scope["archive"]["tarByteSize"], _MAX_BYTES)
             and type(value["removedBytes"]) is int and value["removedBytes"] == 0,
             "native duplicate plan differs")


def _acknowledgement(ack: dict, scope: dict, raw: bytes, digest: str,
                     expected_plan: str, mode: str) -> None:
    _require(_exact(ack, _ACK_FIELDS), "acknowledgement fields differ")
    _require(type(ack["schemaVersion"]) is int and ack["schemaVersion"] == 1
             and all(_sha(ack[key]) for key in ("ownerSha256", "databaseOwnerSha256",
                                                "checkpointOwnerSha256", "scopeSha256"))
             and ack["scopeSha256"] == digest and _json(ack["scope"]) == raw,
             "acknowledgement scope differs")
    receipt = ack["receipt"]
    _require(_exact(receipt, "scopeSha256 archiveSha256 archiveBytes manifestSha256 manifestBytes "
                             "generation proofGeneration receiptSha256 restoredAt"),
             "restoration receipt fields differ")
    _require(all(_sha(receipt[key]) for key in ("scopeSha256", "archiveSha256", "manifestSha256", "receiptSha256"))
             and _positive(receipt["archiveBytes"]) and _positive(receipt["manifestBytes"])
             and receipt["scopeSha256"] == digest
             and (receipt["archiveSha256"], receipt["archiveBytes"]) == (scope["archive"]["sha256"], scope["archive"]["byteSize"])
             and (receipt["manifestSha256"], receipt["manifestBytes"]) == (scope["manifest"]["sha256"], scope["manifest"]["byteSize"])
             and _generation(receipt["generation"]) and _generation(receipt["proofGeneration"]),
             "restoration receipt pins differ")
    timestamp = receipt["restoredAt"]
    _require(type(timestamp) is str and _TIME.fullmatch(timestamp), "invalid restoration timestamp")
    restored = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    if mode == "apply":
        age = (datetime.now(timezone.utc) - restored).total_seconds()
        _require(0 <= age <= 600, "restoration is stale or in the future")
    _plan(ack["plan"], scope, digest, expected_plan)
    _require(ack["checkpointOwnerSha256"] == hashlib.sha256(
        scope["report"]["assignmentSignature"].encode("utf-8")).hexdigest(),
        "acknowledgement checkpoint owner differs")
    owner = {key: ack[key] for key in ("scope", "scopeSha256", "receipt", "plan",
                                       "databaseOwnerSha256", "checkpointOwnerSha256")}
    _require(hashlib.sha256(_json(owner)).hexdigest() == ack["ownerSha256"],
             "acknowledgement owner differs")
    _require(type(ack["applyToken"]) is str and _UUID.fullmatch(ack["applyToken"]),
             "one-use apply token is required")
    if mode == "apply":
        _require(ack["state"] == "applying" and ack["complete"] is False and ack["result"] is None,
                 "apply requires the reserved incomplete acknowledgement")
    else:
        expected = {**ack["plan"], "state": "removed", "removedBytes": ack["plan"]["duplicateBytes"]}
        _require(ack["state"] == "complete" and ack["complete"] is True
                 and _exact(ack["result"], _PLAN_FIELDS) and _json(ack["result"]) == _json(expected),
                 "verify requires the exact complete acknowledgement")


def _witnesses(value: object, scope: dict) -> list[dict]:
    _require(type(value) is list and 1 <= len(value) <= 2, "reader witnesses are missing")
    roots = set()
    prefix = scope["source"]["evidencePath"] + "/"
    rows = []
    for row in value:
        _require(_exact(row, "path byteSize sha256"), "reader witness fields differ")
        path = row["path"]
        _require(type(path) is str and path.startswith(prefix) and "\\" not in path and "\0" not in path
                 and all(part not in {"", ".", ".."} for part in path.split("/")), "reader path differs")
        parts = path[len(prefix):].split("/")
        _require(len(parts) >= 2 and parts[0] in {"openfoam", "time_directories"}
                 and parts[0] not in roots and _positive(row["byteSize"])
                 and row["byteSize"] <= scope["archive"]["tarByteSize"] and _sha(row["sha256"]),
                 "reader witness pins differ")
        roots.add(parts[0])
        rows.append({key: row[key] for key in ("path", "byteSize", "sha256")})
    return rows


def _read(witness: dict, job_id: str, token: str, *, phase: str, plan: str | None) -> None:
    # HTTPConnection never consults proxy environment variables or follows
    # redirects. Only this fixed Compose host receives the control bearer.
    connection = HTTPConnection("api", 8000, timeout=600)
    response = None
    try:
        connection.set_debuglevel(0)
        headers = {"Authorization": "Bearer " + token, "Accept-Encoding": "identity"}
        if phase == "before":
            headers["x-held-raw-preflight"] = "1"
        path = "/jobs/" + job_id + "/files/" + quote(witness["path"], safe="/")
        connection.request("GET", path, headers=headers)
        response = connection.getresponse()
        _require(response.status == 200, "original file GET refused")

        def header(name: str) -> str | None:
            values = [value for key, value in response.getheaders() if key.lower() == name]
            _require(len(values) <= 1, "ambiguous original file headers")
            return values[0] if values else None

        _require(header("content-length") == str(witness["byteSize"])
                 and header("content-encoding") in (None, "identity")
                 and header("transfer-encoding") is None and header("content-range") is None,
                 "original file length or encoding differs")
        if phase == "original":
            # The normal expanded-file route is FileResponse: it has length,
            # but no held-reader headers. Authenticate its actual body below.
            _require(header("x-content-sha256") in (None, witness["sha256"])
                     and header("x-held-source") is None and header("x-held-plan") is None,
                     "original expanded-file route differs")
        else:
            _require(header("x-content-sha256") == witness["sha256"]
                     and header("x-held-source") == "local-archive" and header("x-held-plan") == plan,
                     "held reader identity differs")
        size, digest = 0, hashlib.sha256()
        while chunk := response.read(min(1024**2, witness["byteSize"] + 1 - size)):
            size += len(chunk)
            _require(size <= witness["byteSize"], "original file exceeds its exact size")
            digest.update(chunk)
        _require(size == witness["byteSize"] and digest.hexdigest() == witness["sha256"],
                 "original file body differs")
    finally:
        try:
            if response is not None:
                response.close()
        finally:
            connection.close()


def held_local_peer(
    *, job_root: Path, scope_bytes: bytes, scope_sha256: str,
    expected_instance_id: str, expected_solver_id: str, expected_engine_job_id: str,
    mode: str, expected_plan: str | None = None, acknowledgement: dict | None = None,
    callback: Callable[[dict, dict], object] | None = None,
) -> dict:
    """Return the sanitized guard result including witnesses; failures raise.

    proof: no acknowledgement, plan or callback; ordinary original GET proof.
    apply: exact applying acknowledgement, fresh restore, no existing marker.
    verify: exact complete acknowledgement; never resumes an interrupted apply.
    Apply/verify call the parent's callback exactly inside guard.authorize.
    """
    try:
        _require(type(mode) is str and mode in {"proof", "apply", "verify"}, "unsupported peer mode")
        _require(type(scope_bytes) is bytes, "scope requires exact bytes")
        scope = guard.held._contract.validate_scope(scope_bytes, scope_sha256, expected_instance_id,
                                                   expected_solver_id, expected_engine_job_id)
        _require(_json(scope) == scope_bytes, "scope must be canonical sweeper JSON")
        report, stop = scope["report"], scope["stop"]
        _require(report["simJobId"] == expected_engine_job_id
                 and type(report["sequence"]) is int and report["sequence"] > 0
                 and type(stop["sequence"]) is int
                 and stop == {**report, "stoppedEngineJobId": expected_engine_job_id},
                 "report and stop must identify the same terminal source job")
        settings = get_settings()
        root = Path(job_root)
        _require(root.is_absolute() and root == settings.job_dir(expected_engine_job_id)
                 and root.parent == settings.data_dir / "jobs", "worker job volume differs")
        token = settings.control_plane_token
        _require(type(token) is str and len(token) >= 32 and "\r" not in token and "\n" not in token,
                 "worker control bearer is unavailable")
        arguments = dict(scope_sha256=scope_sha256, expected_instance_id=expected_instance_id,
                         expected_solver_id=expected_solver_id, expected_engine_job_id=expected_engine_job_id)

        def read_all(phase: str, witnesses: list[dict]) -> bool:
            for witness in _witnesses(witnesses, scope):
                _read(witness, expected_engine_job_id, token, phase=phase, plan=expected_plan)
            if mode == "apply":
                _acknowledgement(ack, scope, scope_bytes, scope_sha256, expected_plan, mode)
            return True

        if mode == "proof":
            _require(expected_plan is None and acknowledgement is None and callback is None,
                     "proof does not accept authority or a prior plan")
            result = guard.run_guard(root, scope_bytes, mode=mode, **arguments)
            _plan({key: result[key] for key in _PLAN_FIELDS.split()}, scope, scope_sha256, result["planSha256"])
            read_all("original", result["witness"])
        else:
            _require(_sha(expected_plan) and callable(callback), "explicit plan and parent callback required")
            ack = deepcopy(acknowledgement)
            _acknowledgement(ack, scope, scope_bytes, scope_sha256, expected_plan, mode)
            if mode == "apply":
                _require(not (root / guard.MARKER).exists() and not (root / guard.MARKER).is_symlink(),
                         "apply replay refused; only complete custody may use verify")

            def authorize(summary: dict) -> bool:
                _acknowledgement(ack, scope, scope_bytes, scope_sha256, expected_plan, mode)
                _witnesses(summary["witness"], scope)
                if mode == "apply":
                    _require(_json({key: summary[key] for key in _PLAN_FIELDS.split()}) == _json(ack["plan"]),
                             "guard summary differs from acknowledged plan")
                    read_all("original", summary["witness"])
                else:
                    _require(summary["state"] == "verified" and summary["scopeSha256"] == scope_sha256
                             and summary["originalPlanSha256"] == expected_plan
                             and all(type(summary[key]) is int and summary[key] == 0
                                     for key in ("duplicateBytes", "duplicateCount", "removedBytes")),
                             "guard did not verify the complete prior removal")
                request, details = deepcopy(ack), deepcopy(summary)
                before = _json([request, details])
                _require(callback(request, details) is True, "parent authorization refused")
                _require(_json([request, details]) == before, "parent changed its authorization request")
                _acknowledgement(ack, scope, scope_bytes, scope_sha256, expected_plan, mode)
                return True

            result = guard.run_guard(root, scope_bytes, mode=mode, expected_plan=expected_plan,
                                     control_token=token, authorize=authorize, probe=read_all, **arguments)
        # Allowlist the guard's public result; no source token, acknowledgement,
        # marker signature, bearer, response body or provider exception escapes.
        clean = {key: result[key] for key in _PLAN_FIELDS.split()}
        clean["witness"] = _witnesses(result["witness"], scope)
        if mode == "verify":
            clean["originalPlanSha256"] = result["originalPlanSha256"]
        return clean
    except HeldLocalPeerRefused:
        raise
    except Exception:
        raise HeldLocalPeerRefused("held local peer refused; source custody remains required") from None
