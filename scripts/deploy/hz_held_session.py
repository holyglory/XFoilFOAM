"""Import-only, single-use private STDIO peer for held-HZ custody.

The operator pins both deployed peers, scripts, images and mounts and relays
private pipes without learning the key. Node owns the fresh session nonce,
database custody and independent restoration receipt. Only its explicit CLI
actions may invoke this peer. There is no shell, public API or retry interface.

Frames use the existing custody contract's ordinal, compact Python-compatible
JSON encoding (without its scope LF); integer-valued numbers encode as integers.
The transport owner supplies deadlines and terminates an interrupted session.
One invocation consumes one plan request, or one apply/verify request followed
by exactly one authorization echo. It never resumes or loops into another job.
"""
from __future__ import annotations

from copy import deepcopy
import hashlib
import hmac
import importlib.util
import json
import math
from pathlib import Path
import re
import secrets
from typing import BinaryIO

from airfoilfoam.config import get_settings


_spec = importlib.util.spec_from_file_location(
    "_hz_held_session_local_peer", Path(__file__).with_name("hz_held_local_peer.py")
)
local_peer = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(local_peer)
MAX_FRAME_BYTES = 128 * 1024  # JSON bytes; the required LF is one extra byte.
_MAX_INTEGER = 9_007_199_254_740_991
_HEX = re.compile(r"[a-f0-9]{64}")
_DOMAIN = b"held-peer-v1\n"
_REFUSAL = "held peer session refused; source custody remains required"


class HeldSessionRefused(ValueError):
    """A refusal containing no input, key, MAC, provider text or traceback cause."""


def _require(condition: object) -> None:
    if not condition:
        raise HeldSessionRefused(_REFUSAL)


def _exact(value: object, fields: str) -> bool:
    return type(value) is dict and set(value) == set(fields.split())


def _normal(value: object, depth: int = 0) -> object:
    _require(depth <= 32)
    if value is None or type(value) is bool:
        return value
    if type(value) is str:
        _require(all(32 <= ord(character) <= 126 for character in value))
        return value
    if type(value) is int:
        _require(abs(value) <= _MAX_INTEGER)
        return value
    if type(value) is float:
        _require(math.isfinite(value) and abs(value) <= _MAX_INTEGER
                 and not (value == 0 and math.copysign(1, value) < 0))
        return int(value) if value.is_integer() else value
    if type(value) is list:
        return [_normal(item, depth + 1) for item in value]
    _require(type(value) is dict)
    result = {}
    for key, item in value.items():
        _require(type(key) is str)
        result[_normal(key, depth + 1)] = _normal(item, depth + 1)
    return result


def _canonical(value: object) -> bytes:
    return json.dumps(_normal(value), sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False).encode("ascii")


def _pairs(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        _require(key not in result)
        result[key] = value
    return result


def _number(text: str) -> object:
    # Check lexical negative zero before Python can erase its sign as an int.
    number = float(text) if any(character in text for character in ".eE") else int(text)
    _require(not (text.startswith("-") and number == 0))
    return _normal(number)


def _constant(_text: str) -> None:
    raise HeldSessionRefused(_REFUSAL)


def _receive(reader: BinaryIO, key: bytes, *, nonce: str | None = None,
             method: str | None = None) -> dict:
    # Never use read(), an unbounded readline(), or a loop awaiting more data.
    line = reader.readline(MAX_FRAME_BYTES + 2)
    _require(type(line) is bytes and 1 < len(line) <= MAX_FRAME_BYTES + 1
             and line.endswith(b"\n") and all(32 <= byte <= 126 for byte in line[:-1]))
    frame = json.loads(line[:-1], object_pairs_hook=_pairs, parse_int=_number,
                       parse_float=_number, parse_constant=_constant)
    _require(_exact(frame, "nonce method body mac") and type(frame["nonce"]) is str
             and _HEX.fullmatch(frame["nonce"]) is not None
             and type(frame["method"]) is str and type(frame["body"]) is dict
             and type(frame["mac"]) is str and _HEX.fullmatch(frame["mac"]) is not None)
    _require(line[:-1] == _canonical(frame)
             and (nonce is None or frame["nonce"] == nonce)
             and (method is None or frame["method"] == method))
    unsigned = {name: frame[name] for name in ("nonce", "method", "body")}
    expected = hmac.new(key, _DOMAIN + _canonical(unsigned), hashlib.sha256).hexdigest()
    _require(hmac.compare_digest(frame["mac"], expected))
    return unsigned


def _send(writer: BinaryIO, key: bytes, nonce: str, method: str, body: dict) -> None:
    unsigned = {"nonce": nonce, "method": method, "body": body}
    frame = {**unsigned, "mac": hmac.new(key, _DOMAIN + _canonical(unsigned), hashlib.sha256).hexdigest()}
    line = _canonical(frame) + b"\n"
    _require(len(line) <= MAX_FRAME_BYTES + 1)
    count = writer.write(line)
    _require(type(count) is int and count == len(line))
    writer.flush()


def _arguments(settings: object, scope: object, digest: object) -> dict:
    _require(type(scope) is dict and type(scope.get("source")) is dict)
    source = scope["source"]
    raw = _canonical(scope) + b"\n"
    # Validate before deriving a filesystem path. The signed Node peer supplies
    # the expected registered identity; the existing guard proves the exact job.
    local_peer.guard.held._contract.validate_scope(
        raw, digest, source["instanceId"], source["solverId"], source["engineJobId"]
    )
    return dict(job_root=settings.job_dir(source["engineJobId"]), scope_bytes=raw,
                scope_sha256=digest, expected_instance_id=source["instanceId"],
                expected_solver_id=source["solverId"], expected_engine_job_id=source["engineJobId"])


def run_session(reader: BinaryIO, writer: BinaryIO) -> dict:
    """Process one authenticated session and return only the native clean result.

    No diagnostic/error frame is emitted. All failures raise the same safe
    refusal; EOF, timeout, malformed frames and partial writes never authorize
    another attempt. The caller must not replay interrupted native application.
    """
    try:
        settings = get_settings()
        token = settings.control_plane_token
        _require(type(token) is str and len(token) >= 32 and "\r" not in token and "\n" not in token)
        key = token.encode("utf-8")
        request = _receive(reader, key)
        nonce, method, body = request["nonce"], request["method"], request["body"]
        _require(method in {"plan", "apply", "verify"})
        if method == "plan":
            _require(_exact(body, "scope scopeSha256"))
            arguments = _arguments(settings, body["scope"], body["scopeSha256"])
            result = local_peer.held_local_peer(**arguments, mode="proof")
            _require(_exact(result, local_peer._PLAN_FIELDS + " witness"))
            _send(writer, key, nonce, "planned", {
                "plan": {name: result[name] for name in local_peer._PLAN_FIELDS.split()},
                "witness": result["witness"],
            })
        else:
            _require(_exact(body, "acknowledgement"))
            ack = body["acknowledgement"]
            _require(_exact(ack, local_peer._ACK_FIELDS) and type(ack["plan"]) is dict)
            arguments = _arguments(settings, ack["scope"], ack["scopeSha256"])
            calls = 0
            authorized_result = None

            def authorize(acknowledgement: dict, summary: dict) -> bool:
                nonlocal calls, authorized_result
                _require(calls == 0)
                calls += 1
                challenge = secrets.token_hex(32)
                _require(type(challenge) is str and _HEX.fullmatch(challenge) is not None and challenge != nonce)
                details = deepcopy({"acknowledgement": acknowledgement, "summary": summary,
                                    "challenge": challenge})
                expected = _canonical(details)
                _send(writer, key, nonce, "authorize", details)
                reply = _receive(reader, key, nonce=nonce, method="authorized")
                _require(_exact(reply["body"], "acknowledgement summary challenge")
                         and _canonical(reply["body"]) == expected)
                # Verify authorizes the current empty-set digest while retaining
                # the completed removal's digest in originalPlanSha256. Apply
                # alone changes the authorized plan into a removal result.
                authorized_result = _canonical(
                    {**details["summary"], "state": "removed",
                     "removedBytes": details["summary"]["duplicateBytes"]}
                    if method == "apply" else details["summary"]
                )
                return True

            result = local_peer.held_local_peer(
                **arguments, mode=method, expected_plan=ack["plan"]["planSha256"],
                acknowledgement=ack, callback=authorize,
            )
            _require(calls == 1 and _exact(result, local_peer._PLAN_FIELDS + " witness"
                                          + (" originalPlanSha256" if method == "verify" else ""))
                     and _canonical(result) == authorized_result)
            _send(writer, key, nonce, "applied" if method == "apply" else "verified", {"result": result})
        return result
    except Exception:
        raise HeldSessionRefused(_REFUSAL) from None
