"""Read exact registered processor members without writing to solver storage."""
from __future__ import annotations

from contextlib import ExitStack
import errno
import hashlib
import hmac
import json
import mimetypes
import os
from pathlib import Path
import re
import stat
from threading import BoundedSemaphore
import time
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from fastapi import HTTPException

from . import processor_file_probe as probe
from . import processor_file_restore as custody
from .evidence_store import EvidenceCapacityError, EvidenceStoreError
from .working_file_restore import _leased_response_class

GATEWAY = "http://node-api:4000/internal/processor-working-files"
_REGISTRATION_LIMIT = 16 * 1024
_MAX_FRAME_BYTES = (probe.HEADER.size + custody.MAX_SCOPE_BYTES + custody.MAX_RECEIPT_BYTES
                    + custody.MAX_MANIFEST_BYTES + custody.MAX_STORED_BYTES)
_COLD_READ = BoundedSemaphore(1)
_SOURCE_ORDER = ("instanceId", "solverId", "engineJobId", "planSha256", "readbackSha256",
                 "scientificSha256", "casePath")
_PIN_ORDER = ("scopeSha256", "receiptSha256", "generation", "proofGeneration")
_DIGESTS = {"requestSha256", "sourceSha256", "scopeSha256", "receiptSha256",
            "manifestSha256", "archiveSha256", "memberSetSha256"}
PREFLIGHT_HEADER = b"x-processor-working-file-preflight"
_PREFLIGHT = re.compile(
    r"v1\.([0-9a-f]{64})\.([1-9][0-9]{12})\.([0-9a-f]{64})\.([0-9a-f]{64})\.([0-9a-f]{64})")


def _preflight_parts(job, rel, value, token):
    """Authenticate the exact challenge before touching original or cloud files."""
    match = _PREFLIGHT.fullmatch(value) if type(value) is str else None
    if not token or match is None:
        raise HTTPException(401, "Valid processor working-file preflight required")
    parts = match.groups()
    expires = int(parts[1])
    now = time.time_ns() // 1_000_000
    if not 0 < expires - now <= 180_000:
        raise HTTPException(401, "Processor working-file preflight expired or invalid")
    message = "\n".join(("closed-hz-processor-read-v1", job, rel, *parts[:4]))
    expected = hmac.new(token.encode("utf-8"), message.encode("utf-8"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(parts[4], expected):
        raise HTTPException(401, "Valid processor working-file preflight required")
    return parts[:4]


def validate_preflight_request(scope, job, rel, token):
    """Admit only one literal GET mode; the route checks its existing bearer first."""
    try:
        headers = {}
        for name, value in scope["headers"]:
            name = name.lower()
            custody.require(name not in headers, "duplicate processor read header")
            headers[name] = value
            if name != PREFLIGHT_HEADER:
                custody.require(b"preflight" not in name and b"proof" not in name
                                and not name.startswith((b"x-processor-working-file-", b"x-historical-raw-"))
                                and name not in {b"range", b"if-range", b"content-range", b"x-content-sha256",
                                                 b"x-gcs-generation", b"x-working-file-plan"},
                                "mixed processor read mode")
        custody.require(scope["method"] == "GET" and not scope.get("query_string")
                        and probe.UUID.fullmatch(job) and rel.isascii() and _case_path(rel) is not None
                        and scope.get("raw_path") == f"/jobs/{job}/files/{rel}".encode("ascii"),
                        "noncanonical processor read request")
        value = headers[PREFLIGHT_HEADER].decode("ascii")
        _preflight_parts(job, rel, value, token)
        return value
    except (KeyError, TypeError, ValueError):
        raise HTTPException(400, "Invalid processor working-file preflight request") from None


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _check_deadline(deadline):
    if time.monotonic() > deadline:
        raise TimeoutError("Processor read deadline elapsed")


def _post(endpoint, value, token, deadline, timeout):
    _check_deadline(deadline)
    request = Request(GATEWAY + endpoint, data=probe._compact(value), method="POST", headers={
        "authorization": "Bearer " + token, "content-type": "application/json", "accept-encoding": "identity",
    })
    return build_opener(ProxyHandler({}), _NoRedirect()).open(
        request, timeout=min(timeout, max(0.001, deadline - time.monotonic())))


def _pairs(items):
    result = {}
    for key, value in items:
        custody.require(key not in result, "duplicate registration field")
        result[key] = value
    return result


def _canonical_pins(value):
    pins = probe.parse_pins(probe._compact(value).decode("utf-8"))
    # Match canonicalProcessorRegistrationPins, rather than JSONB key order.
    return {"source": {key: pins["source"][key] for key in _SOURCE_ORDER},
            **{key: pins[key] for key in _PIN_ORDER}}


def _registered(job, case, token, deadline):
    with _post("/registered", {"engineJobId": job, "casePath": case}, token, deadline, 10) as response:
        custody.require(response.status == 200 and response.headers.get_content_type() == "application/json"
                        and response.headers.get("content-encoding") is None, "invalid processor registration response")
        raw = response.read(_REGISTRATION_LIMIT + 1)
    _check_deadline(deadline)
    custody.require(0 < len(raw) <= _REGISTRATION_LIMIT, "processor registration exceeds bound")
    entry = json.loads(raw, object_pairs_hook=_pairs)
    custody.require(type(entry) is dict and entry.keys() == {"version", "pins", "authoritySha256", "proof"}
                    and type(entry["version"]) is int and entry["version"] == 1, "invalid registration receipt")
    custody._sha(entry["authoritySha256"])
    pins = _canonical_pins(entry["pins"])
    custody.require(pins["source"]["engineJobId"] == job and pins["source"]["casePath"] == case,
                    "processor registration belongs to another case")
    proof = entry["proof"]
    custody.require(type(proof) is dict and proof.keys() == _DIGESTS | {
        "version", "preview", "verified", "authorizesRegistration", "authorizesCleanup"}, "invalid registered proof")
    custody.require(type(proof["version"]) is int and proof["version"] == 1
                    and proof["preview"] is True and proof["verified"] is True
                    and proof["authorizesRegistration"] is False and proof["authorizesCleanup"] is False,
                    "invalid registered proof authority")
    for key in _DIGESTS:
        custody._sha(proof[key])
    custody.require(proof["requestSha256"] == hashlib.sha256(probe._compact(pins)).hexdigest()
                    and proof["sourceSha256"] == hashlib.sha256(custody._json_bytes(pins["source"])).hexdigest()
                    and proof["scopeSha256"] == pins["scopeSha256"]
                    and proof["receiptSha256"] == pins["receiptSha256"], "registered proof pins differ")
    return {**entry, "pins": pins}


class _FrameStream:
    def __init__(self, response, deadline):
        headers = response.headers
        length = headers.get("content-length", "")
        custody.require(response.status == 200 and headers.get("content-type") == "application/octet-stream"
                        and headers.get("content-encoding") is None and headers.get("transfer-encoding") is None
                        and headers.get("cache-control", "").replace(" ", "") == "private,no-store"
                        and re.fullmatch(r"[1-9][0-9]{0,19}", length), "invalid processor frame response")
        self.length = int(length)
        custody.require(probe.HEADER.size < self.length <= _MAX_FRAME_BYTES, "processor frame exceeds bound")
        self.response, self.deadline, self.seen = response, deadline, 0

    def read(self, size):
        _check_deadline(self.deadline)
        block = self.response.read(size)
        _check_deadline(self.deadline)
        custody.require(type(block) is bytes, "invalid processor frame bytes")
        self.seen += len(block)
        custody.require(self.seen <= self.length, "extra processor frame bytes")
        return block


def _case_path(rel):
    if type(rel) is not str:
        return None
    parts = rel.split("/")
    if len(parts) < 6 or parts[0] != "cases" or not parts[3].startswith("processor"):
        return None
    custody.require(len(rel.encode("utf-8")) <= 4096 and "\\" not in rel
                    and all(part not in {"", ".", ".."} for part in parts), "invalid processor member path")
    case = "/".join(parts[:3])
    match = custody.CASE.fullmatch(case)
    custody.require(match and match[1] not in {".", ".."} and len(match[1]) <= 255 and len(case) <= 512,
                    "invalid exact processor case")
    rank = re.fullmatch(r"processor(0|[1-9][0-9]*)", parts[3])
    custody.require(rank and len(rank[1]) <= 2 and int(rank[1]) < 16, "invalid processor rank")
    custody._time(parts[4])
    # Ordinary exclusions remain unchanged. This reader admits only the native
    # processor allowlist, and still requires exact authenticated membership.
    if "/".join(parts[5:]) not in custody.FIELDS:
        return None
    return case


def _path_snapshot(root, parts):
    """Record existing components through no-follow descriptors, even when absent."""
    with ExitStack() as stack:
        descriptor = stack.enter_context(custody._walk_directory(root))
        root_info = os.fstat(descriptor)
        result = [(root_info.st_dev, root_info.st_ino, root_info.st_mode, root_info.st_uid, root_info.st_gid)]
        for index, part in enumerate(parts):
            try:
                info = os.stat(part, dir_fd=descriptor, follow_symlinks=False)
            except FileNotFoundError:
                result.append(None)
                break
            if index == len(parts) - 1:
                custody.require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, "processor target is an alias")
                result.append(custody._identity(info))
            else:
                custody.require(stat.S_ISDIR(info.st_mode), "linked processor path component")
                child = os.open(part, custody._DIR_FLAGS, dir_fd=descriptor)
                stack.callback(os.close, child)
                custody.require(os.path.samestat(info, os.fstat(child)), "processor path changed")
                descriptor = child
                result.append((info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid))
        return tuple(result)


def original_processor_file(root: Path, rel: str, target: Path, settings, *, preflight=None):
    """Force an exact registered remote read, even when the local member exists."""
    try:
        token = settings.control_plane_token
        challenge = _preflight_parts(root.name, rel, preflight, token) if preflight is not None else None
        case = _case_path(rel)
        if case is None:
            if challenge is not None:
                raise HTTPException(404, "Registered processor working-file member unavailable")
            return None
        custody.require(probe.UUID.fullmatch(root.name) and root / rel == target
                        and (challenge is None or rel.isascii()), "processor job or path differs")
        data_root = Path(settings.data_dir)
        probe._absolute(data_root)
        probe._absolute(root)
        custody.require(root == data_root / "jobs" / root.name, "processor job is outside solver data")
        if not token:
            return None
        snapshot = _path_snapshot(root, rel.split("/"))
        deadline = time.monotonic() + probe.DEADLINE_SECONDS
        if challenge is not None:
            deadline = min(deadline, time.monotonic() + (int(challenge[1]) - time.time_ns() // 1_000_000) / 1000)
        with ExitStack() as lease:
            if not _COLD_READ.acquire(blocking=False):
                raise HTTPException(503, "Processor working-file restore is busy", headers={"Retry-After": "2"})
            lease.callback(_COLD_READ.release)
            try:
                before = _registered(root.name, case, token, deadline)
            except HTTPError as exc:
                if exc.code == 404:
                    exc.close()
                    if challenge is not None:
                        raise HTTPException(409, "Registered processor working-file source unavailable") from None
                    return None
                raise
            pins = before["pins"]
            if challenge is not None:
                custody.require(before["proof"]["requestSha256"] == challenge[2]
                                and before["authoritySha256"] == challenge[3],
                                "processor preflight registration differs")
                _preflight_parts(root.name, rel, preflight, token)
            with _post("/source", pins, token, deadline, 120) as response:
                stream = _FrameStream(response, deadline)
                restored = lease.enter_context(probe.restored_processor_frame(stream, pins, data_root=data_root))
                custody.require(stream.seen == stream.length and restored.proof == before["proof"],
                                "restored processor proof differs from registration")
            after = _registered(root.name, case, token, deadline)
            custody.require(after == before and settings.control_plane_token == token,
                            "processor registration or control-plane binding changed")
            rows = [row for row in restored.manifest["files"] if row["path"] == rel]
            if not rows:
                if challenge is not None:
                    raise HTTPException(404, "Registered processor working-file member unavailable")
                return None
            custody.require(len(rows) == 1, "ambiguous registered processor member")
            row = rows[0]
            member = restored.directory / rel
            restored_snapshot = _path_snapshot(restored.directory, rel.split("/"))
            with custody._walk_directory(member.parent) as parent:
                descriptor = os.open(member.name, custody._FILE_FLAGS, dir_fd=parent)
                lease.callback(os.close, descriptor)
            info = os.fstat(descriptor)
            custody.require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_size == row["byteSize"]
                            and custody._identity(info) == restored_snapshot[-1], "restored processor member changed")

            def check():
                try:
                    if challenge is not None:
                        _preflight_parts(root.name, rel, preflight, token)
                        _check_deadline(deadline)
                        custody.require(settings.control_plane_token == token,
                                        "processor control-plane binding changed")
                    custody.require(_path_snapshot(root, rel.split("/")) == snapshot
                                    and _path_snapshot(restored.directory, rel.split("/")) == restored_snapshot
                                    and custody._identity(os.fstat(descriptor)) == custody._identity(info),
                                    "processor member or original path changed")
                except (OSError, ValueError):
                    raise HTTPException(409, "Processor working-file response identity changed") from None

            check()
            _check_deadline(deadline)
            headers = {"x-content-sha256": row["sha256"], "x-gcs-generation": pins["generation"],
                       "x-working-file-plan": pins["source"]["planSha256"]}
            if challenge is not None:
                facts = (row["sha256"], str(info.st_size), pins["generation"], pins["source"]["planSha256"])
                message = "\n".join(("closed-hz-processor-bytes-v1", root.name, rel,
                                     challenge[0], challenge[1], restored.proof["requestSha256"],
                                     after["authoritySha256"], *facts))
                headers.update({"x-processor-working-file-proof": hmac.new(
                    token.encode("utf-8"), message.encode("utf-8"), hashlib.sha256).hexdigest(),
                    "cache-control": "private,no-store", "content-length": str(info.st_size)})
            result = _leased_response_class()(Path(f"/proc/self/fd/{descriptor}"), lease=lease, check=check, stat_result=info,
                                    teardown_detail="Processor working-file scratch teardown refused",
                                    media_type="application/octet-stream" if challenge is not None else (
                                        mimetypes.guess_type(target.name)[0] or "application/octet-stream"),
                                    headers=headers)
            if challenge is not None and "accept-ranges" in result.headers:
                del result.headers["accept-ranges"]
            result.lease = lease.pop_all()
            return result
    except HTTPError as exc:
        status = 403 if exc.code == 403 else 503 if exc.code >= 500 else 409
        exc.close()
        raise HTTPException(status, "Registered processor working-file source unavailable",
                            headers={"Retry-After": "2"} if status == 503 else None) from None
    except EvidenceCapacityError:
        raise HTTPException(503, "Processor working-file restore capacity unavailable") from None
    except OSError as exc:
        if exc.errno in {errno.ELOOP, errno.ENOTDIR}:
            raise HTTPException(409, "Processor working-file path is linked or invalid") from None
        raise HTTPException(503, "Processor working-file source or scratch unavailable") from None
    except (KeyError, TypeError, ValueError, RecursionError, OverflowError, EvidenceStoreError):
        raise HTTPException(409, "Processor working-file registration or immutable proof differs") from None
