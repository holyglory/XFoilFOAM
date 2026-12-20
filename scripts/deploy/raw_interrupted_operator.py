#!/usr/bin/env python3
"""Private manual raw preservation: review, capture, copy, fresh restore.

No live operation is performed on import. The CLI has no fake authority,
arbitrary remote path/script, credential, cleanup or result-registration option.
Only the existing two SSH operator aliases are accepted. HZ executes reviewed
helpers in memory and emits bytes; all persistent output is controller/Hub-only.
"""
from __future__ import annotations

import argparse
import base64
from contextlib import contextmanager, ExitStack
from functools import wraps
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import select
import shlex
import signal
import stat
import sys
import time
import weakref

FILES = {
    "host": "scripts/deploy/hz-held-maintenance.py",
    "frames": "scripts/deploy/hz-held-node.mjs",
    "base": "scripts/deploy/backup-held-hz-evidence.py",
    "raw": "scripts/deploy/raw_interrupted_forensic.py",
    "source": "scripts/deploy/raw_interrupted_source.py",
    "owner": "scripts/deploy/raw-interrupted-owner.mjs",
    "driver": "scripts/deploy/raw_interrupted_operator.py",
    "ack": "scripts/deploy/raw_interrupted_ack.py",
    "ack_node": "scripts/deploy/raw-interrupted-ack.mjs",
}
ENGINE = ("config", "storage", "models", "execution_stop", "submission", "jobs", "evidence_store")
ALIASES = {"hz": ("hz-solver2", "hz-solver2"), "hub": ("airfoils.pro", "app")}
DATA = Path("/data/airfoilfoam")
HUB_PRIVATE = Path("/var/tmp/xfoilfoam-raw-interrupted")
MAX_REPORT = 512 * 1024**2
MAX_FRAME = 2 * MAX_REPORT + 64 * 1024**2
BOOT_LIMIT = 2 * 1024**2
REFUSED = "Raw preservation refused; original source remains required"
ERROR_KIND = "raw-preservation-error-v1"
PHASES = frozenset(("local-input", "package", "receipt", "host-bootstrap", "engine-bootstrap", "host-runtime",
    "engine-runtime", "owner-runtime", "owner-check", "owner-recheck", "source-open", "source-inventory",
    "source-capture", "source-check", "source-finalize", "capture-verify", "cloud-binding", "cloud-copy", "cloud-restore",
    "hub-ack", "ack-restore", "historical-reader", "owner-bridge"))
REASONS = frozenset(("input-invalid", "packet-invalid", "integrity", "dependency-missing", "runtime-unavailable",
    "runtime-mismatch", "not-eligible", "busy", "deadline", "child-start", "child-exited", "transport-closed",
    "protocol", "access-refused", "io-failed", "operation-failed", "working-directory-mismatch", "helper-mismatch",
    "source-mismatch", "loader-mismatch", "fingerprint-mismatch", "deployment-role-mismatch", "database-unavailable",
    "database-mismatch", "schema-mismatch", "deployment-mismatch", "container-mismatch",
    "owner-check-failed", "owner-input", "owner-row", "owner-assignment", "owner-promise", "owner-job-identity",
    "owner-job-state", "owner-job-finish", "owner-job-lease", "owner-job-counts", "owner-authorization",
    "owner-envelope", "owner-scope", "owner-registration", "owner-hub-identity", "owner-campaign", "owner-terminal",
    "owner-stop", "owner-request", "owner-selection", "owner-report-history", "owner-report-ack", "owner-report-obligation",
    "owner-science-query", "owner-stored-attempts", "owner-stored-results", "owner-stored-artifacts",
    "owner-running-attempt", "owner-active-child", "owner-claims-query", "owner-delivery-claim", "owner-archive-claim",
    "owner-reclaim-claim", "owner-report-conflict", "owner-upload-claim", "owner-points", "owner-point-coverage",
    "owner-point-signatures", "owner-unpaired", "owner-pair", "owner-cloud-binding", "owner-lock-row", "owner-changed",
    "reader-integrity", "reader-import-refused", "reader-dependency-mismatch", "reader-compile-failed",
    "current-reader-failed", "historical-reader-failed", "owner-response-invalid", "owner-original-identity",
    "ack-stage-refused", "ack-rollback-unconfirmed", "ack-release-unconfirmed", "ack-commit-unconfirmed",
    "ack-nowait-exhausted"))


class OperatorFailure(ValueError):
    """Only fixed enum codes may leave a child or the local CLI."""
    def __init__(self, phase, reason):
        self.phase = phase if phase in PHASES else "host-runtime"
        self.reason = reason if reason in REASONS else "operation-failed"
        super().__init__(REFUSED)
    def frame(self):
        return {"error": ERROR_KIND, "phase": self.phase, "reason": self.reason}


class TransportClosed(ValueError):
    pass


def failure(error, phase, reason="operation-failed", deadline=None):
    if isinstance(error, OperatorFailure):
        return error
    if isinstance(error, TransportClosed):
        reason = "child-exited"
    elif isinstance(error, (BrokenPipeError, ConnectionResetError, EOFError)):
        reason = "transport-closed"
    elif isinstance(error, TimeoutError) or (deadline is not None and time.time() * 1000 >= deadline.end_at):
        reason = "deadline"
    elif isinstance(error, ImportError):
        reason = "dependency-missing"
    elif isinstance(error, BlockingIOError):
        reason = "busy"
    elif isinstance(error, PermissionError):
        reason = "access-refused"
    elif isinstance(error, OSError):
        reason = "io-failed"
    return OperatorFailure(phase, reason)


@contextmanager
def phase(name, reason="operation-failed", deadline=None):
    try:
        yield
    except Exception as error:
        raise failure(error, name, reason, deadline) from None


def classified(name, reason):
    def decorate(function):
        @wraps(function)
        def run(*args, **kwargs):
            with phase(name, reason):
                return function(*args, **kwargs)
        return run
    return decorate


def check_error(value):
    if type(value) is dict and "error" in value:
        if (set(value) == {"error", "phase", "reason"} and value["error"] == ERROR_KIND
                and type(value["phase"]) is str and type(value["reason"]) is str
                and value["phase"] in PHASES and value["reason"] in REASONS):
            raise OperatorFailure(value["phase"], value["reason"])
        raise OperatorFailure("host-runtime", "protocol")
    return value


def ready(role, stage):
    return {"ready": "raw-private-" + stage + "-v1", "role": role}


def load_modules():
    if "_pinned_modules" in globals():
        return _pinned_modules
    result = {}
    for key in ("host", "base", "raw", "source", "ack"):
        path = Path(__file__).with_name(Path(FILES[key]).name)
        spec = importlib.util.spec_from_file_location("_raw_operator_" + key, path)
        module = importlib.util.module_from_spec(spec)
        if key == "raw":
            module._pinned_raw_contract = result["base"]
        spec.loader.exec_module(module)
        result[key] = module
    return result


try:
    M = load_modules()
except Exception as error:
    safe = failure(error, "local-input", "runtime-unavailable")
    if __name__ == "__main__":
        print(json.dumps(safe.frame(), sort_keys=True), file=sys.stderr)
        raise SystemExit(1) from None
    raise safe from None
host, raw, native = M["host"], M.get("raw"), M.get("source")
ack = M.get("ack")
MAX_STREAM = 16 * 1024**3 + 32 * 1024**2 + 100_000 * 1024
MAX_ENVELOPE = MAX_STREAM + (MAX_STREAM + 999) // 1000 + 65536
FORMAT = "raw-interrupted-ustar-gzip-v2"
SUFFIX = ".raw-forensic.tar.gz"
NODE_CWD = "/app/apps/sweeper"
CHUNK_BYTES = 64 * 1024
READ_AHEAD = weakref.WeakKeyDictionary()


def require(value):
    if not value:
        raise ValueError(REFUSED)


def digest(body):
    return hashlib.sha256(body).hexdigest()


def read_private(path, pin, limit=MAX_FRAME):
    body = host.read_regular(Path(path), limit, private=True)
    require(digest(body) == pin)
    return body


def write_private(path, body):
    path = Path(path)
    with raw.directory(path.parent, private=True) as parent:
        fd = os.open(path.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o400, dir_fd=parent)
        with os.fdopen(fd, "wb") as output:
            output.write(body)
            output.flush()
            os.fsync(output.fileno())
        os.fsync(parent)
    return digest(body)


@contextmanager
def private_output(path):
    path = Path(path)
    with raw.directory(path.parent, private=True) as parent:
        fd = os.open(path.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o400, dir_fd=parent)
        with os.fdopen(fd, "wb") as output:
            yield output
            output.flush()
            os.fsync(output.fileno())
        os.fsync(parent)


def decode(body):
    return json.loads(body, object_pairs_hook=host._pairs,
                      parse_constant=lambda _: require(False))


def frame_read(pipe, deadline, limit=MAX_FRAME):
    # A tar may follow its header in the SAME OS read. Preserve those bytes;
    # the older frame-only helper deliberately refuses such trailing data.
    pending = READ_AHEAD.setdefault(pipe, bytearray())
    while True:
        end = pending.find(b"\n")
        if end >= 0:
            line = bytes(pending[:end + 1])
            del pending[:end + 1]
            return check_error(host.parse_frame(line, limit))
        require(len(pending) <= limit)
        ready, _, _ = select.select([pipe], [], [], deadline.remaining())
        require(ready)
        block = os.read(pipe.fileno(), min(65536, limit + 1 - len(pending)))
        if not block:
            raise TransportClosed()
        pending.extend(block)


def frame_send(pipe, value, deadline, limit=MAX_FRAME):
    host.send_frame(pipe, value, deadline, limit)


def transfer(source, destination, size, deadline):
    require(type(size) is int and 0 < size <= MAX_ENVELOPE)
    counted, sha = 0, hashlib.sha256()
    while counted < size:
        pending = READ_AHEAD.setdefault(source, bytearray())
        if pending:
            block = bytes(pending[:size - counted])
            del pending[:len(block)]
        else:
            ready, _, _ = select.select([source], [], [], deadline.remaining())
            require(ready)
            block = os.read(source.fileno(), min(1024 * 1024, size - counted))
        require(block)
        if not destination.seekable():
            host.write_bytes(destination, block, deadline)
        else:
            require(destination.write(block) == len(block))
        counted += len(block)
        sha.update(block)
    destination.flush()
    return {"envelopeBytes": counted, "envelopeSha256": sha.hexdigest()}


def stream_size(scope_bytes, inventory_bytes):
    rows = decode(inventory_bytes)["entries"]
    sizes = [len(scope_bytes), len(inventory_bytes), *[row["byteSize"] for row in rows if row["kind"] == "file"]]
    size = sum(512 + ((n + 511) // 512) * 512 for n in sizes) + 1024
    return ((size + 10239) // 10240) * 10240


def capture_header(stream_bytes):
    require(type(stream_bytes) is int and 0 < stream_bytes <= MAX_STREAM)
    return {"envelopeFormat": FORMAT, "streamBytes": stream_bytes,
            "envelopeLimitBytes": stream_bytes + (stream_bytes + 999) // 1000 + 65536}


def read_exact(pipe, size, deadline):
    require(type(size) is int and 0 < size <= CHUNK_BYTES)
    pending = READ_AHEAD.setdefault(pipe, bytearray())
    result = bytearray()
    while len(result) < size:
        if pending:
            block = pending[:size - len(result)]
            del pending[:len(block)]
        else:
            ready, _, _ = select.select([pipe], [], [], deadline.remaining())
            require(ready)
            block = os.read(pipe.fileno(), size - len(result))
            require(block)
        result.extend(block)
    return bytes(result)


class CaptureOutput:
    """Bounded one-way framing; no source file or staging directory exists."""
    def __init__(self, pipe, deadline):
        self.pipe, self.deadline, self.pending = pipe, deadline, bytearray()
    def write(self, data):
        length = len(data)
        while data:
            take = min(len(data), CHUNK_BYTES - len(self.pending))
            self.pending.extend(data[:take])
            data = data[take:]
            if len(self.pending) == CHUNK_BYTES:
                self.flush()
        return length
    def flush(self):
        if self.pending:
            frame_send(self.pipe, {"chunkBytes": len(self.pending)}, self.deadline)
            host.write_bytes(self.pipe, self.pending, self.deadline)
            self.pending.clear()


def receive_capture(pipe, output, stream_bytes, deadline, *, relay=None):
    header = frame_read(pipe, deadline)
    require(header == capture_header(stream_bytes))
    if relay is not None:
        frame_send(relay, header, deadline)
    size, sha = 0, hashlib.sha256()
    while True:
        frame = frame_read(pipe, deadline)
        if set(frame) == {"complete"}:
            proof = frame["complete"]
            require(proof["envelopeFormat"] == FORMAT and proof["streamBytes"] == stream_bytes
                    and proof["envelopeBytes"] == size and proof["envelopeSha256"] == sha.hexdigest())
            output.flush()
            return proof
        require(set(frame) == {"chunkBytes"} and type(frame["chunkBytes"]) is int
                and 0 < frame["chunkBytes"] <= CHUNK_BYTES)
        size += frame["chunkBytes"]
        require(size <= header["envelopeLimitBytes"])
        block = read_exact(pipe, frame["chunkBytes"], deadline)
        sha.update(block)
        require(output.write(block) == len(block))


def review_inventory(scope, inventory):
    rows = decode(inventory)["entries"]
    # Presence proves only original history worth preserving, never validity,
    # convergence, completion or authority to publish a point.
    case = scope["selection"]["roots"][0]
    require(any(row["kind"] == "file" and row["byteSize"] > 0
                and row["path"].startswith(case + "/")
                and re.search(r"/postProcessing/[^/]+/[^/]+/(coefficient|forceCoeffs)\.dat$", row["path"])
                for row in rows))
    if scope["selection"]["kind"] == "next-unreported-angle":
        # A caller cannot append unrelated mesh trees. Every selected mesh
        # must be reachable through the selected angle's actual link closure.
        mapped = {row["path"]: row for row in rows}
        pending = [row for row in rows if row["path"].startswith(case + "/") and row["kind"] == "symlink"]
        reached = set()
        while pending:
            row = pending.pop()
            target = raw.link_target(row, scope)
            require(target in mapped)
            mesh = next((root for root in scope["selection"]["roots"][1:]
                         if target == root or target.startswith(root + "/")), None)
            if mesh and mesh not in reached:
                reached.add(mesh)
                pending.extend(r for r in rows if r["path"].startswith(mesh + "/") and r["kind"] == "symlink")
        require(reached == set(scope["selection"]["roots"][1:]))


def validate_servers(servers, scope):
    raw.base._keys(servers, "schemaVersion hz hub")
    require(servers["schemaVersion"] == 1)
    for role in ("hz", "hub"):
        server = servers[role]
        raw.base._keys(server, "alias project deploymentRevision engineRevision instanceId databaseName" + (" bucket account" if role == "hub" else ""))
        require((server["alias"], server["project"]) == ALIASES[role]
                and re.fullmatch(r"[a-f0-9]{40}", server["deploymentRevision"])
                and re.fullmatch(r"[a-f0-9]{40}", server["engineRevision"])
                and re.fullmatch(r"[A-Za-z0-9_-]{1,63}", server["databaseName"]))
        raw.base._instance(server["instanceId"])
    require(servers["hz"]["instanceId"] == scope["binding"]["sourceInstanceId"]
            and servers["hub"]["instanceId"] != servers["hz"]["instanceId"]
            and re.fullmatch(r"[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]", servers["hub"]["bucket"])
            and re.fullmatch(r"(?:[a-z0-9-]+@[a-z0-9.-]+\.iam\.gserviceaccount\.com|[0-9]+-compute@developer\.gserviceaccount\.com)", servers["hub"]["account"]))


@classified("package", "integrity")
def source_package(repo, revision, servers):
    repo = Path(repo).absolute()
    require(re.fullmatch(r"[a-f0-9]{40}", revision) and all(
        re.fullmatch(r"[a-f0-9]{40}", servers[side][field])
        for side in ("hz", "hub") for field in ("deploymentRevision", "engineRevision")))
    require(repo.resolve(strict=True) == repo and Path(__file__).resolve() == repo / FILES["driver"])
    deadline = host.Deadline()
    def git(*args):
        return host.command(["git", "-C", str(repo), *args], deadline=deadline)
    require(git("rev-parse", "--show-toplevel").decode().strip() == str(repo)
            and git("rev-parse", "HEAD").decode().strip() == revision)
    sources = {key: git("show", revision + ":" + path) for key, path in FILES.items()}
    for key, path in FILES.items():
        require(host.read_regular(repo / path, BOOT_LIMIT) == sources[key])
    runtimes = {}
    for role, server in ((role, servers[role]) for role in ("hz", "hub")):
        version = server["deploymentRevision"]
        node_paths = git("ls-tree", "-r", "--name-only", version, "--", "packages/db/src", "packages/core/src", "packages/engine-client/src").decode().splitlines()
        node_paths = sorted({path for path in node_paths if path.endswith(".ts")} | {
            "pnpm-lock.yaml", "package.json", "apps/sweeper/package.json", "tsconfig.base.json", "apps/sweeper/tsconfig.json",
            "packages/db/package.json", "packages/core/package.json", "packages/engine-client/package.json"})
        runtimes[role] = {
            "nodeHashes": {path: digest(git("show", version + ":" + path)) for path in node_paths},
            "engineHashes": {name: digest(git("show", server["engineRevision"] + ":src/airfoilfoam/" + name.replace(".", "/") + ".py")) for name in ENGINE},
        }
    return {"revision": revision, "sources": {key: base64.b64encode(value).decode() for key, value in sources.items()},
            "hashes": {key: digest(value) for key, value in sources.items()}, "runtimes": runtimes}


def compare_owners(hz, hub, pins):
    require(hz["role"] == "hz" and hub["role"] == "hub")
    for key in ("scopeSha256", "workerInstanceId", "hubInstanceId", "authorizationSha256", "assignmentOwner", "envelopeSha256", "reportsSha256", "points", "engineRequest", "stopProof"):
        require(hz[key] == hub[key])
    require(hz["scopeSha256"] == pins["scopeSha256"] and hz["campaignOwner"] is None
            and hub["campaignOwner"] is not None and hub["localCampaignId"] == hub["campaignOwner"]["campaignId"]
            and hz["localCampaignId"] in (None, hub["localCampaignId"])
            and hub["campaignOwner"]["generationId"] == hz["assignmentOwner"]["generationId"]
            and hub["campaignOwner"]["epochId"] == hz["assignmentOwner"]["epochId"])


@classified("capture-verify", "integrity")
def snapshot_authority(directory, capture_sha, review_sha, package_sha, *, require_envelope=True):
    directory = Path(directory)
    capture_bytes = read_private(directory / "capture.json", capture_sha)
    capture = decode(capture_bytes)
    review_bytes = read_private(directory / "review.json", review_sha)
    review = decode(review_bytes)
    require(raw.canonical(capture) == capture_bytes and raw.canonical(review) == review_bytes)
    require(capture["kind"] == "sealed-raw-capture-v2" and review["kind"] == "reviewed-raw-scope-v2"
            and review["envelopeFormat"] == FORMAT and capture["reviewSha256"] == review_sha
            and capture["packageSha256"] == review["packageSha256"] == package_sha
            and capture["ownerBefore"] == capture["ownerAfter"] == review["owners"]
            and capture["source"] == review["source"] and capture["pins"] == review["pins"]
            and capture["authorizesRegistration"] is False and capture["authorizesCleanup"] is False)
    scope_bytes = base64.b64decode(review["scope"], validate=True)
    inventory = base64.b64decode(review["inventory"], validate=True)
    require(digest(inventory) == review["inventorySha256"])
    scope = raw.scope_input(scope_bytes, capture["pins"])
    raw.inventory_input(inventory, review["inventorySha256"], scope, capture["pins"]["scopeSha256"])
    review_inventory(scope, inventory)
    compare_owners(*capture["ownerAfter"], capture["pins"])
    proof = capture["envelope"]
    raw.envelope_proof(proof, scope_bytes, inventory, capture["pins"], review["inventorySha256"])
    path = directory / ("snapshot" + SUFFIX)
    def check():
        require(read_private(directory / "capture.json", capture_sha) == capture_bytes
                and read_private(directory / "review.json", review_sha) == review_bytes)
        if require_envelope:
            with raw.directory(path.parent, private=True) as parent, raw.base._regular(parent, path.name, proof["envelopeBytes"]) as (fd, _):
                require(raw.base._file_digests(fd, proof["envelopeBytes"])[:2]
                        == (proof["envelopeBytes"], proof["envelopeSha256"]))
        return True
    @contextmanager
    def authority(scope):
        require(raw.canonical(scope) == scope_bytes)
        check()
        yield check
        check()
    check()
    return capture, review, scope_bytes, inventory, authority


def source_request(request, pins, owners, terminal_bytes):
    """Only after both signed readers agree. Send no report bytes to the worker."""
    opening = {"op": "open", "scope": request["scope"], "pins": pins,
               "engineRequest": owners[0]["engineRequest"], "stopProof": owners[0]["stopProof"]}
    if len(opening["engineRequest"]["aoa"]["angles"]) == 1:
        require(digest(terminal_bytes) == request["terminalSha256"])
        report = decode(terminal_bytes)
        require(report["stopProof"] == opening["stopProof"])
        opening["watchdogSha256"] = native.watchdog_pin(raw, report["status"], report["result"])
    return opening


@classified("owner-check", "not-eligible")
def inspect(owner_hz, owner_hub, source, scope_bytes, pins, terminal_bytes, servers, package_sha):
    scope = raw.scope_input(scope_bytes, pins)
    validate_servers(servers, scope)
    request = {"scope": base64.b64encode(scope_bytes).decode(), "scopeSha256": pins["scopeSha256"],
               "terminal": base64.b64encode(terminal_bytes).decode(), "terminalSha256": digest(terminal_bytes),
               "hubInstanceId": servers["hub"]["instanceId"]}
    owners = [peer.ask({"op": "inspect", **request}) for peer in (owner_hz, owner_hub)]
    compare_owners(*owners, pins)
    require(digest(raw.canonical(source.engine_hashes)) == scope["binding"]["engineSourceSha256"])
    opened = source.ask(source_request(request, pins, owners, terminal_bytes))
    inventory = source.ask({"op": "inventory"})
    body = base64.b64decode(inventory["inventory"], validate=True)
    raw.inventory_input(body, inventory["inventorySha256"], scope, pins["scopeSha256"])
    review_inventory(scope, body)
    return {"kind": "reviewed-raw-scope-v2", "envelopeFormat": FORMAT, "scope": request["scope"], "pins": pins,
            "terminalSha256": request["terminalSha256"], "serversSha256": digest(raw.canonical(servers)),
            "packageSha256": package_sha, "owners": owners, "source": opened,
            "inventory": inventory["inventory"], "inventorySha256": inventory["inventorySha256"]}


@classified("owner-recheck", "not-eligible")
def final_owners(peers, owners, request):
    acquired = []
    try:
        current = []
        for peer, before in zip(peers, owners):
            value = peer.ask({"op": "lock", "expected": before, **request})
            acquired.append(peer)
            require(value == before)
            current.append(value)
        return current
    finally:
        for peer in reversed(acquired):
            require(peer.ask({"op": "release"}) == {"released": True})


@classified("capture-verify", "integrity")
def run_capture(peers, source, review, scope_bytes, pins, terminal_bytes, directory, *, capture=False):
    # Live source locks remain held; NO SQL lock exists during file streaming,
    # controller restore, hashing or filesystem publication.
    directory = Path(directory)
    inventory = base64.b64decode(review["inventory"], validate=True)
    envelope = None
    if capture:
        path = directory / ("snapshot" + SUFFIX)
        with private_output(path) as output:
            envelope = source.capture(review["inventory"], review["inventorySha256"], output,
                                      stream_bytes=stream_size(scope_bytes, inventory))
            output.flush()
            os.fsync(output.fileno())
        raw.envelope_proof(envelope, scope_bytes, inventory, pins, review["inventorySha256"])
        # Source authority is the verified, still-held native peer, not a JSON
        # assertion. Recheck it around the complete independent local restore.
        @contextmanager
        def live_authority(scope):
            require(raw.canonical(scope) == scope_bytes and source.ask({"op": "check"}) == review["source"])
            yield lambda: source.ask({"op": "check"}) == review["source"]
        raw.restore(path, scope_bytes, inventory, directory / "capture-restore", pins=pins,
            inventory_sha256=review["inventorySha256"], envelope_sha256=envelope["envelopeSha256"],
            envelope_bytes=envelope["envelopeBytes"], stream_sha256=envelope["streamSha256"],
            stream_bytes=envelope["streamBytes"], authority=live_authority)
    request = {"scope": base64.b64encode(scope_bytes).decode(), "scopeSha256": pins["scopeSha256"],
               "terminal": base64.b64encode(terminal_bytes).decode(), "terminalSha256": digest(terminal_bytes),
               "hubInstanceId": review["owners"][0]["hubInstanceId"]}
    require(source.ask({"op": "check"}) == review["source"])
    current = final_owners(peers, review["owners"], request)
    require(current == review["owners"])
    require(source.ask({"op": "finish"}) == {"released": True, "source": review["source"]})
    if not capture:
        return review
    return {"kind": "sealed-raw-capture-v2", "reviewSha256": digest(raw.canonical(review)),
            "packageSha256": review["packageSha256"], "pins": pins, "source": review["source"],
            "ownerBefore": review["owners"], "ownerAfter": current, "envelope": envelope,
            "authorizesRegistration": False, "authorizesCleanup": False}


# Bootstrap loads only the fixed reviewed files in memory. In particular no
# helper or pycache file is installed on HZ. The first line is hash-bound.
BOOT = r'''import base64,hashlib,json,os,signal,sys,time,types
sys.dont_write_bytecode=True
mods={};stage='host-bootstrap';reason='packet-invalid'
def emit(value):
 try:os.write(1,(json.dumps(value,sort_keys=True,separators=(',',':'))+'\n').encode('ascii'))
 except BaseException:pass
def exact(n):
 out=bytearray()
 while len(out)<n:
  part=os.read(0,min(65536,n-len(out)))
  if not part:raise ValueError()
  out.extend(part)
 return bytes(out)
try:
 signal.signal(signal.SIGALRM,lambda *_:(_ for _ in ()).throw(TimeoutError()));signal.alarm(1800)
 role=sys.argv[2]
 if role not in ('owner-hz','owner-hub','source','cloud','engine-source','engine-probe','engine-cloud'):raise ValueError()
 engine=role in ('engine-source','engine-probe','engine-cloud');stage='engine-bootstrap' if engine else 'host-bootstrap'
 n=int.from_bytes(exact(4),'big')
 if not 0<n<=2097152:raise ValueError()
 line=exact(n)
 if not line.endswith(b'\n') or hashlib.sha256(line).hexdigest()!=sys.argv[1]:raise ValueError()
 p=json.loads(line)
 reason='deadline'
 if type(p.get('deadlineAt')) is not int or not 0<p['deadlineAt']/1000-time.time()<=1800:raise ValueError()
 extras=('release',) if engine and p['package'].get('release') else ()
 for name in ('host','base','raw','source','ack',*extras,'driver'):
  reason='integrity'
  body=base64.b64decode(p['package']['sources'][name],validate=True)
  if hashlib.sha256(body).hexdigest()!=p['package']['hashes'][name]:raise ValueError()
  if not engine and name in ('base','raw','source','ack'):continue
  reason='runtime-unavailable'
  m=types.ModuleType('_pinned_'+name);m.__file__='/raw-private/'+name+'.py'
  if name=='raw':m._pinned_raw_contract=mods['base']
  if name=='driver':m._pinned_modules=mods
  mods[name]=m;sys.modules[m.__name__]=m
  exec(compile(body,m.__file__,'exec'),m.__dict__)
 emit(mods['driver'].ready(role,'bootstrap'))
 stage='engine-runtime' if engine else 'host-runtime';reason='runtime-unavailable'
 mods['driver'].remote_main(role,p)
except BaseException as error:
 driver=mods.get('driver')
 if driver is not None and hasattr(driver,'OperatorFailure') and isinstance(error,driver.OperatorFailure):value=error.frame()
 else:
  if isinstance(error,ImportError):reason='dependency-missing'
  elif isinstance(error,TimeoutError):reason='deadline'
  value={'error':'raw-preservation-error-v1','phase':stage,'reason':reason}
 emit(value);raise SystemExit(1) from None
finally:signal.alarm(0)
'''


class Remote:
    def __init__(self, role, package, servers, end_at=None):
        self.role, self.package, self.servers = role, package, servers
        self.completed = False
        side = "hz" if role in {"owner-hz", "source"} else "hub"
        self.engine_hashes = package["runtimes"][side]["engineHashes"]
        self.deadline = host.Deadline(end_at)
        boot = host.canonical({"package": package, "servers": servers, "deadlineAt": self.deadline.end_at}) + b"\n"
        require(len(boot) <= BOOT_LIMIT)
        argv = [*host.SSH, servers[side]["alias"], shlex.join(["python3", "-IB", "-c", BOOT, digest(boot), role])]
        self.context = host.child(argv)
        with phase("host-bootstrap", "child-start", self.deadline):
            self.process = self.context.__enter__()
        try:
            with phase("host-bootstrap", "protocol", self.deadline):
                host.write_bytes(self.process.stdin, len(boot).to_bytes(4, "big") + boot, self.deadline)
                require(frame_read(self.process.stdout, self.deadline, 1024) == ready(role, "bootstrap"))
                require(frame_read(self.process.stdout, self.deadline, 1024) == ready(role, "runtime"))
        except BaseException:
            self.close()
            raise
    def ask(self, value):
        name = {"inspect": "owner-check", "lock": "owner-recheck", "release": "owner-recheck", "close": "owner-runtime",
                "open": "source-open", "inventory": "source-inventory", "check": "source-check", "finish": "source-finalize",
                "restore": "cloud-restore", "reader-load": "historical-reader", "inspect-both": "owner-check",
                "owner-bridge": "owner-bridge", "ack-read": "hub-ack", "ack-register": "hub-ack",
                "ack-verify": "hub-ack", "ack-restore": "ack-restore"}.get(value["op"], "host-runtime")
        with phase(name, "protocol", self.deadline):
            frame_send(self.process.stdin, value, self.deadline)
            result = frame_read(self.process.stdout, self.deadline)
            if value["op"] in {"finish", "close", "restore", "ack-verify", "ack-restore"}:
                self.finish()
            return result
    def capture(self, inventory, pin, output, *, stream_bytes):
        with phase("source-capture", "protocol", self.deadline):
            frame_send(self.process.stdin, {"op": "stream", "inventory": inventory, "inventorySha256": pin}, self.deadline)
            return receive_capture(self.process.stdout, output, stream_bytes, self.deadline)
    def send_archive(self, request, path, size):
        with phase("cloud-copy", "protocol", self.deadline):
            frame_send(self.process.stdin, request, self.deadline)
            require(frame_read(self.process.stdout, self.deadline) == {"ready": True})
            path = Path(path)
            with raw.directory(path.parent, private=True) as parent, raw.base._regular(parent, path.name, size) as (fd, _):
                with os.fdopen(os.dup(fd), "rb") as source:
                    transfer(source, self.process.stdin, size, self.deadline)
            result = frame_read(self.process.stdout, self.deadline)
            self.finish()
            return result
    def finish(self):
        require(not READ_AHEAD.get(self.process.stdout))
        host.finish(self.process, self.deadline)
        self.completed = True
    def close(self):
        self.context.__exit__(None, None, None)


@contextmanager
def endpoint(role, package, servers, deadline):
    peer = Remote(role, package, servers, deadline.end_at)
    try:
        yield peer
        if role.startswith("owner-") and not peer.completed:
            require(peer.ask({"op": "close"}) == {"closed": True})
        require(peer.completed)
    finally:
        peer.close()


@classified("engine-runtime", "runtime-mismatch")
def engine_runtime(package, side):
    import importlib.util
    import importlib.metadata
    import zlib
    expected = package["runtimes"][side]["engineHashes"]
    require(set(expected) == set(ENGINE))
    actual = {}
    for name in ENGINE:
        spec = importlib.util.find_spec("airfoilfoam." + name)
        require(spec is not None and type(spec.origin) is str)
        actual[name] = digest(host.read_regular(Path(spec.origin), BOOT_LIMIT))
    require(actual == expected)
    return {"sourceSha256": digest(raw.canonical(actual)), "pythonSha256": digest(Path(sys.executable).read_bytes()),
            "pythonVersion": sys.version, "envelopeFormat": FORMAT, "zlibRuntimeVersion": zlib.ZLIB_RUNTIME_VERSION,
            "packages": {name: importlib.metadata.version(name)
                for name in ("google-cloud-storage", "google-auth", "google-crc32c", "pydantic", "pydantic-settings")}}


def marker(server):
    # Only the deployment's fixed app pointer may be a symlink. Resolve its
    # exact immutable release first; retain the shared regular-file reader's
    # canonical-path, no-follow, single-link and stable-identity protections.
    app = host.DEPLOY_MARKER.parent
    parent, releases = app.parent, app.parent / "releases"
    require(parent.resolve(strict=True) == parent and releases.resolve(strict=True) == releases)
    def identity(value):
        return [str(getattr(value, key)) for key in ("st_dev", "st_ino", "st_mode", "st_nlink", "st_uid",
                "st_gid", "st_size", "st_mtime_ns", "st_ctime_ns")]
    namespace = [(path, path.lstat()) for path in (parent, releases)]
    require(all(stat.S_ISDIR(value.st_mode) for _, value in namespace))
    link = app.lstat()
    require(stat.S_ISLNK(link.st_mode) and link.st_nlink == 1)
    target = os.readlink(app)
    name = target.removeprefix(str(releases) + "/") if target.startswith("/") else target.removeprefix("releases/")
    require(re.fullmatch(re.escape(server["deploymentRevision"]) + r"-[a-f0-9]{16}", name))
    release = releases / name
    require(target in (str(release), "releases/" + name)
            and app.resolve(strict=True) == release and release.resolve(strict=True) == release)
    directory = release.lstat()
    require(stat.S_ISDIR(directory.st_mode))
    path = release / host.DEPLOY_MARKER.name
    before = path.lstat()
    body = host.read_regular(path, 64 * 1024)
    value = decode(body)
    require(type(value) is dict and set(value) == {"schemaVersion", "sourceRevision", "sourceTreeSha256", "fileCount"}
            and type(value["schemaVersion"]) is int and value["schemaVersion"] == 1
            and value["sourceRevision"] == server["deploymentRevision"]
            and type(value["sourceTreeSha256"]) is str and re.fullmatch(r"[a-f0-9]{64}", value["sourceTreeSha256"])
            and type(value["fileCount"]) is int and value["fileCount"] > 0
            and name == value["sourceRevision"] + "-" + value["sourceTreeSha256"][:16])
    require(identity(before) == identity(path.lstat()) and identity(directory) == identity(release.lstat())
            and identity(link) == identity(app.lstat()) and os.readlink(app) == target
            and all(identity(saved) == identity(path.lstat()) for path, saved in namespace)
            and app.resolve(strict=True) == release)
    return digest(host.canonical({"manifestSha256": digest(body), "manifestIdentity": identity(before),
        "appIdentity": identity(link), "release": name, "releaseIdentity": identity(directory),
        "namespaceIdentity": [identity(saved) for _, saved in namespace]}))


def engine_argv(container, boot, role):
    packet = host.canonical(boot) + b"\n"
    require(len(packet) <= BOOT_LIMIT)
    return ["docker", "exec", "-i", "-w", "/", container, "python", "-IB", "-c", BOOT, digest(packet), role], len(packet).to_bytes(4, "big") + packet


def start_engine(process, packet, role, deadline):
    with phase("engine-bootstrap", "protocol", deadline):
        host.write_bytes(process.stdin, packet, deadline)
        require(frame_read(process.stdout, deadline, 1024) == ready(role, "bootstrap"))
    with phase("engine-runtime", "protocol", deadline):
        require(frame_read(process.stdout, deadline, 1024) == ready(role, "runtime"))


@classified("source-open", "not-eligible")
def source_engine(boot):
    require(Path.cwd() == Path("/") and not Path("/.env").exists())
    runtime = engine_runtime(boot["package"], "hz")
    frame_send(sys.stdout.buffer, ready("engine-source", "runtime"), host.Deadline(boot["deadlineAt"]))
    first = frame_read(sys.stdin.buffer, host.Deadline(boot["deadlineAt"]))
    scope_bytes = base64.b64decode(first["scope"], validate=True)
    pins = first["pins"]
    scope = raw.scope_input(scope_bytes, pins)
    require(runtime["sourceSha256"] == scope["binding"]["engineSourceSha256"])
    deadline = host.Deadline(boot["deadlineAt"])
    with native.source_guard(raw, scope_bytes, pins, first["engineRequest"], first["stopProof"],
                             signed_pin=first.get("watchdogSha256")) as (root, identity, recheck, inspect_inventory):
        require(root == DATA / "jobs" / scope["binding"]["engineJobId"])
        source = {"native": identity, "runtime": runtime}
        frame_send(sys.stdout.buffer, source, deadline)
        @contextmanager
        def authority(value):
            require(raw.canonical(value) == scope_bytes)
            recheck()
            yield recheck
            recheck()
        original = None
        # A separate, explicitly packaged manual operator. Neither the
        # capture driver nor acknowledgement restore ships this helper.
        if "release" in M:
            M["release"].source_session(sys.modules[__name__], first, root, source,
                                        recheck, inspect_inventory, authority, deadline)
        while "release" not in M:
            request = frame_read(sys.stdin.buffer, deadline)
            op = request["op"]
            if op == "inventory":
                with phase("source-inventory", "not-eligible", deadline):
                    original = inspect_inventory(authority)
                frame_send(sys.stdout.buffer, {"inventory": base64.b64encode(original).decode(), "inventorySha256": digest(original)}, deadline)
            elif op == "stream":
                inventory = base64.b64decode(request["inventory"], validate=True)
                require(original == inventory and digest(inventory) == request["inventorySha256"])
                frame_send(sys.stdout.buffer, capture_header(raw.stream_size(scope_bytes, inventory)), deadline)
                with phase("source-capture", "integrity", deadline):
                    result = raw.stream_capture(root, scope_bytes, inventory, CaptureOutput(sys.stdout.buffer, deadline), pins=pins,
                        inventory_sha256=digest(inventory), authority=authority)
                frame_send(sys.stdout.buffer, {"complete": result}, deadline)
            else:
                require(op in {"check", "finish"} and original is not None)
                recheck()
                if op == "finish":
                    # The complete inventory includes the exact hashes of
                    # the validated sidecar, every member and partial frame.
                    require(raw.inspect_source(root, scope_bytes, pins=pins, authority=authority) == original)
                    break
                frame_send(sys.stdout.buffer, source, deadline)
    # Do not acknowledge the seal until all native lock/namespace/directory
    # context exit checks succeeded and their descriptors have been released.
    frame_send(sys.stdout.buffer, {"released": True, "source": source}, deadline)


@classified("host-runtime", "runtime-mismatch")
def source_host(boot):
    deadline = host.Deadline(boot["deadlineAt"])
    server = boot["servers"]["hz"]
    with host.deployment_lock():
        topology = host.containers(server["project"], ("worker", "api", "sweeper", "node-api"), deadline)
        deployed = marker(server)
        frame_send(sys.stdout.buffer, ready("source", "runtime"), deadline)
        first = frame_read(sys.stdin.buffer, deadline)
        argv, packet = engine_argv(topology["worker"]["id"], boot, "engine-source")
        with host.child(argv) as process:
            start_engine(process, packet, "engine-source", deadline)
            frame_send(process.stdin, first, deadline)
            opened = frame_read(process.stdout, deadline)
            # The API reader must see the same volume/job and original locks.
            argv_api, packet_api = engine_argv(topology["api"]["id"], boot, "engine-probe")
            scope_body = base64.b64decode(first["scope"], validate=True)
            require(digest(scope_body) == first["pins"]["scopeSha256"])
            job = decode(scope_body)["binding"]["engineJobId"]
            require(re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", job))
            probe = {"job": job}
            with host.child(argv_api) as api_process:
                start_engine(api_process, packet_api, "engine-probe", deadline)
                frame_send(api_process.stdin, probe, deadline)
                api = frame_read(api_process.stdout, deadline, BOOT_LIMIT)
                require(not READ_AHEAD.get(api_process.stdout))
                host.finish(api_process, deadline)
            worker_volume = opened["native"]["volume"]
            require(all(api["volume"][name][key] == worker_volume[name][key]
                        for name in ("data", "jobs", "job", ".execute.lock", ".publication.lock") for key in ("device", "inode")))
            result = {**opened, "topology": topology, "deploymentSha256": deployed, "api": api}
            frame_send(sys.stdout.buffer, result, deadline)
            while True:
                request = frame_read(sys.stdin.buffer, deadline)
                frame_send(process.stdin, request, deadline)
                if request["op"] == "stream":
                    inventory = base64.b64decode(request["inventory"], validate=True)
                    require(digest(inventory) == request["inventorySha256"])
                    proof = receive_capture(process.stdout, CaptureOutput(sys.stdout.buffer, deadline),
                        stream_size(scope_body, inventory), deadline, relay=sys.stdout.buffer)
                    frame_send(sys.stdout.buffer, {"complete": proof}, deadline)
                    continue
                response = frame_read(process.stdout, deadline)
                if request["op"] in {"check", "finish"}:
                    require(response == ({"released": True, "source": opened} if request["op"] == "finish" else opened)
                            and marker(server) == deployed
                            and host.containers(server["project"], ("worker", "api", "sweeper", "node-api"), deadline) == topology)
                    response = result
                if request["op"] == "finish":
                    host.finish(process, deadline)
                    break
                frame_send(sys.stdout.buffer, response, deadline)
    frame_send(sys.stdout.buffer, {"released": True, "source": result}, deadline)


def remote_main(role, boot):
    deadline = host.Deadline(boot["deadlineAt"])
    signal.signal(signal.SIGALRM, lambda *_: (_ for _ in ()).throw(TimeoutError()))
    signal.alarm(max(1, int(deadline.remaining())))
    try:
        if role == "source":
            source_host(boot)
        elif role == "engine-source":
            source_engine(boot)
        elif role == "engine-probe":
            runtime = engine_runtime(boot["package"], "hz")
            frame_send(sys.stdout.buffer, ready(role, "runtime"), deadline)
            job = frame_read(sys.stdin.buffer, deadline)["job"]
            volume = host.volume_identity(job)
            names = {"execute": ".execute.lock", "publication": ".publication.lock"}
            frame_send(sys.stdout.buffer, {"runtime": runtime, "volume": {names.get(key, key): value for key, value in volume.items()}}, deadline)
        elif role in {"owner-hz", "owner-hub"}:
            owner_host(role, boot)
        elif role == "cloud":
            cloud_host(boot)
        elif role == "engine-cloud":
            cloud_engine(boot)
        else:
            require(False)
    finally:
        signal.alarm(0)


# Owner and cloud adapters are defined below. Neither uses a global SQL lock or
# a live HZ authority during cloud work.

NODE_BOOT = r'''
import { createHash } from 'node:crypto';
import { readFileSync,realpathSync,lstatSync } from 'node:fs';
import { createRequire } from 'node:module';
import { once } from 'node:events';
const need=x=>{if(!x)throw Error('Raw owner refused')};
const sha=x=>createHash('sha256').update(x).digest('hex');
async function take(n){let out=[],size=0;while(size<n){
 const part=process.stdin.read(Math.min(65536,n-size,Math.max(1,process.stdin.readableLength)));
 if(part===null){if(process.stdin.readableEnded)throw Error();await once(process.stdin,'readable');continue;}
 out.push(part);size+=part.length;}return Buffer.concat(out,size);}
let timer=setTimeout(()=>process.exit(1),1800000), client, frames, owner, catalogue, historyOwner, historical, compiler, staged, release;
let phase='owner-runtime',reason='packet-invalid';
try {
 const n=(await take(4)).readUInt32BE();need(n>0&&n<=2097152);const bytes=await take(n);
 need(sha(bytes)===process.argv[1]);const boot=JSON.parse(bytes.toString('utf8'));
 reason='working-directory-mismatch';
 need(process.cwd()==='/app/apps/sweeper'&&realpathSync(process.cwd())===process.cwd());
 reason='helper-mismatch';
 for(const name of ['frames','owner'])need(sha(Buffer.from(boot.sources[name],'base64'))===boot.hashes[name]);
 const protocol=await import('data:text/javascript;base64,'+boot.sources.frames);
 owner=await import('data:text/javascript;base64,'+boot.sources.owner);
 if(boot.custody){
  need(sha(Buffer.from(boot.custody.source,'base64'))===boot.custody.sha256);
  catalogue=await import('data:text/javascript;base64,'+boot.custody.source);
  staged=catalogue.terminalStage(boot.deadlineAt);
  if(boot.custody.historyOwner){need(sha(Buffer.from(boot.custody.historyOwner,'base64'))===boot.custody.historyOwnerSha256);
   historyOwner=await import('data:text/javascript;base64,'+boot.custody.historyOwner);}
 }
 frames=new protocol.PrivateFrames(process.stdin,process.stdout,boot.deadlineAt);
 reason='source-mismatch';
 const actual={};
 for(const [path,pin] of Object.entries(boot.nodeHashes)){
  need(/^(packages\/(db|core|engine-client)\/src\/[A-Za-z0-9_./-]+\.ts|(?:packages\/(db|core|engine-client)|apps\/sweeper)\/package\.json|apps\/sweeper\/tsconfig\.json|tsconfig\.base\.json|pnpm-lock\.yaml|package\.json)$/.test(path)&&!path.split('/').includes('..'));
  const file='/app/'+path;need(realpathSync(file)===file&&lstatSync(file).isFile());actual[path]=sha(readFileSync(file));need(actual[path]===pin);
 }
 need(process.env.TSX_TSCONFIG_PATH==='/app/apps/sweeper/tsconfig.json'
  &&Object.hasOwn(actual,'tsconfig.base.json')&&Object.hasOwn(actual,'apps/sweeper/tsconfig.json')
  &&Object.hasOwn(actual,'pnpm-lock.yaml')&&Object.hasOwn(actual,'packages/db/src/progressive-remote-execution.ts')
  &&Object.hasOwn(actual,'packages/db/src/progressive-remote-report.ts')&&Object.hasOwn(actual,'packages/db/src/registered-worker-archive-owner.ts'));
 const dbRequire=createRequire('/app/packages/db/package.json'),appRequire=createRequire('/app/apps/sweeper/package.json');
 reason='dependency-missing';
 const deps={sql:appRequire('drizzle-orm').sql,PostgresError:dbRequire('postgres').PostgresError,
  verifyProgressiveRemoteExecution:dbRequire('./src/progressive-remote-execution.ts').verifyProgressiveRemoteExecution,
  validateProgressiveRemoteReport:dbRequire('./src/progressive-remote-report.ts').validateProgressiveRemoteReport,
  isFinalProgressiveRemoteReport:dbRequire('./src/progressive-remote-report.ts').isFinalProgressiveRemoteReport,
  progressiveReportedPointSources:dbRequire('./src/progressive-remote-report.ts').progressiveReportedPointSources,
  registeredWorkerArchiveOwner:dbRequire('./src/registered-worker-archive-owner.ts').registeredWorkerArchiveOwner};
 const entries={};for(const name of ['postgres','drizzle-orm/postgres-js'])entries[name]=sha(readFileSync(dbRequire.resolve(name)));
 reason='loader-mismatch';
 const loader=realpathSync(appRequire.resolve('tsx'));need(loader.startsWith('/app/')&&lstatSync(loader).isFile());
 entries.tsx=sha(readFileSync(loader));entries.tsxManifest=sha(readFileSync(appRequire.resolve('tsx/package.json')));
 const loaderVersion=appRequire('tsx/package.json').version;
 need(typeof loaderVersion==='string'&&readFileSync('/app/pnpm-lock.yaml','utf8').includes('\n  tsx@'+loaderVersion+':\n'));
 entries.tsxVersion=loaderVersion;
 if(boot.custody){compiler=appRequire('typescript');entries.typescript=sha(readFileSync(appRequire.resolve('typescript')));}
 reason='fingerprint-mismatch';
 const runtime=sha(Buffer.from(protocol.canonical({sources:actual,entries,binary:sha(readFileSync(process.execPath)),versions:process.versions},2097152)));
 const historyRuntime=()=>sha(Buffer.from(protocol.canonical({current:runtime,sources:historical.sources,externals:historical.externals},2097152)));
 const historicalProof=async(tx,input)=>{
  let fingerprint=historyRuntime();
  let value=await historyOwner.inspectOwner(tx,{...input,nodeRuntimeSha256:fingerprint},historical.deps);
  const warmed=historyRuntime();
  if(warmed!==fingerprint){fingerprint=warmed;value=await historyOwner.inspectOwner(tx,{...input,nodeRuntimeSha256:fingerprint},historical.deps);}
  need(historyRuntime()===fingerprint);historical.runtime=fingerprint;return value;
 };
 reason='deployment-role-mismatch';
 need((process.env.AIRFOILFOAM_DEPLOYMENT_ROLE??'hub')===(boot.role==='hz'?'remote-solver':'hub'));
 reason='database-unavailable';
 client=dbRequire('postgres')(process.env.DATABASE_URL,{max:1,onnotice:()=>{},connection:{application_name:'raw_forensic_owner',statement_timeout:'5s',lock_timeout:'50ms',idle_in_transaction_session_timeout:'5s'}});
 const drizzle=dbRequire('drizzle-orm/postgres-js').drizzle,db=drizzle(client);
 const [database]=await db.execute(deps.sql`SELECT current_database() AS database,current_schema() AS schema`);
 reason='database-mismatch';need(database.database===boot.databaseName);
 reason='schema-mismatch';need(database.schema==='public');
 if(boot.release){
  need(catalogue&&historyOwner&&sha(Buffer.from(boot.release.source,'base64'))===boot.release.sha256);
  const module=await import('data:text/javascript;base64,'+boot.release.source);
  release=module.session({db,deps,owner,catalogue,frames,boot,runtime,historicalProof,historyOwner,
   historical:()=>historical,analysisContentHash:dbRequire('./src/analysis-target.ts').analysisContentHash});
 }
 await frames.send({ready:true});
 while(true){
  const request=await frames.next(boot.maxFrame);
  phase=request.op==='lock'?'owner-recheck':request.op==='binding'?'cloud-binding':request.op==='owner-bridge'?'owner-bridge':
   ['ack-read','ack-register'].includes(request.op)?'hub-ack':'owner-check';reason='not-eligible';
  if(release&&request.op.startsWith('raw-')){
   await frames.send(await release(request),boot.maxFrame);continue;
  }
  need(['inspect','lock','binding','close','reader-load','inspect-both','owner-bridge','ack-read','ack-register'].includes(request.op));
  if(request.op==='close'){await frames.send({closed:true});break;}
  if(request.op==='reader-load'){
   need(catalogue&&historyOwner&&!historical);
   historical=catalogue.historicalDependencies(request.sources,boot.custody.historyNodeHashes,compiler,dbRequire,deps);
   historical.runtime=historyRuntime();
   await frames.send({loaded:true,runtimeSha256:historical.runtime});continue;
  }
  if(request.op==='owner-bridge'){
   need(catalogue&&boot.role==='hub');const groups=request.groups;
   const bytes=Buffer.from(request.terminal,'base64');need(bytes.length<=536870912&&sha(bytes)===request.terminalSha256);
   const terminal=JSON.parse(bytes.toString('utf8'));
   const semantic=catalogue.ownerBridge(groups.captured,groups.historical,groups.current);
   const bridge={semanticOwnerSha256:semantic,
    hzSemanticSha256:sha(Buffer.from(catalogue.canonical(catalogue.semanticOwner(groups.current[0])))),
    hubSemanticSha256:sha(Buffer.from(catalogue.canonical(catalogue.semanticOwner(groups.current[1])))),
    resultSha256:sha(Buffer.from(catalogue.canonical(terminal.result))),statusSha256:sha(Buffer.from(catalogue.canonical(terminal.status))),
    stopSha256:sha(Buffer.from(catalogue.canonical(terminal.stopProof))),pointsSha256:sha(Buffer.from(catalogue.canonical(groups.current[0].points)))};
   if(Object.hasOwn(request,'acknowledgementSha256')){
    need(historical&&historyOwner);
    const terminalStage=staged.put(bytes,request.acknowledgementSha256,groups,bridge,runtime,historical.runtime);
    await frames.send({bridge,terminalStage});
   }else await frames.send(bridge);
   continue;
  }
  if(request.op==='ack-read'){
   need(catalogue&&boot.role==='hub');await frames.send(await catalogue.readAcknowledgement(db,request.id,request.acknowledgementSha256,deps),boot.maxFrame);continue;
  }
  if(request.op==='ack-register'){
   need(catalogue&&historical&&historyOwner&&boot.role==='hub');
   need(Object.keys(request).sort().join(' ')==='acknowledgementSha256 anchors op terminalStage');
   const doc=request.anchors;
   const terminal=staged.take(request.terminalStage,doc,request.acknowledgementSha256,runtime,historical.runtime);
   const base={role:'hub',scope:JSON.parse(Buffer.from(doc.scope,'base64').toString('utf8')),scopeSha256:doc.pins.scopeSha256,
    hubInstanceId:doc.hubInstanceId,terminalReport:terminal};
   const verification={...deps,verifyCurrentOwner:async(tx,anchors)=>{
    for(const label of ['current','historical']){
     const current=label==='current'?await owner.inspectOwner(tx,{...base,nodeRuntimeSha256:runtime},deps):await historicalProof(tx,base);
     need(sha(Buffer.from(catalogue.canonical(catalogue.semanticOwner(current))))===anchors.pins.hubSemanticSha256
      &&current.ownerSha256===anchors.owners[label].hub.ownerSha256&&current.nodeRuntimeSha256===anchors.owners[label].hub.nodeRuntimeSha256);
    }
   }};
   const result=await catalogue.certifiedAcknowledgement(client,drizzle,doc,request.acknowledgementSha256,verification,boot.deadlineAt);
   await frames.send(result.kind==='raw-ack-nowait-rolled-back-v1'
    ?{...result,acknowledgementSha256:request.acknowledgementSha256,terminalStageSha256:sha(Buffer.from(request.terminalStage))}
    :result,boot.maxFrame);continue;
  }
  if(request.op==='binding'){need(boot.role==='hub');await frames.send(await db.transaction(tx=>owner.cloudBinding(tx,
    {scope:JSON.parse(Buffer.from(request.scope,'base64').toString('utf8')),hubInstanceId:request.hubInstanceId,nodeRuntimeSha256:runtime},deps),{accessMode:'read only'}));continue;}
  const report=Buffer.from(request.terminal,'base64');need(report.length<=536870912&&sha(report)===request.terminalSha256);
  const input={role:boot.role,scope:JSON.parse(Buffer.from(request.scope,'base64').toString('utf8')),
   scopeSha256:request.scopeSha256,hubInstanceId:request.hubInstanceId,terminalReport:JSON.parse(report.toString('utf8')),nodeRuntimeSha256:runtime};
  if(request.op==='inspect-both'){
   need(historical&&historyOwner);
   const paired=await db.transaction(async tx=>{
    reason='current-reader-failed';const current=await owner.inspectOwner(tx,input,deps);
    reason='historical-reader-failed';const previous=await historicalProof(tx,input);
    reason='owner-original-identity';await catalogue.verifyCapturedOwner(tx,input,request.capturedOwner,historyOwner,historical.deps);
    return {current,historical:previous};
   },{accessMode:'read only',isolationLevel:'repeatable read'});
   reason='owner-response-invalid';await frames.send(paired,boot.maxFrame);
  }
  else if(request.op==='inspect')await frames.send(await db.transaction(tx=>owner.inspectOwner(tx,input,deps),{accessMode:'read only',isolationLevel:'repeatable read'}),boot.maxFrame);
  else {await owner.lockedOwner(db,input,request.expected,async value=>{
    const release=frames.next();release.catch(()=>{});await frames.send(value,boot.maxFrame);
    need((await release).op==='release');return true;},deps);await frames.send({released:true});}
 }
} catch(error) {
 if(catalogue&&error instanceof catalogue.HistoricalReaderRefusal){phase='historical-reader';reason=error.reason;}
 else if(catalogue&&error instanceof catalogue.AcknowledgementRefusal)reason=error.reason;
 else if(owner&&error instanceof owner.OwnerRefusal)reason=error.reason;
 else if(historyOwner&&error instanceof historyOwner.OwnerRefusal)reason=error.reason;
 else if(['MODULE_NOT_FOUND','ERR_MODULE_NOT_FOUND'].includes(error?.code))reason='dependency-missing';
 else if(['55P03','40001'].includes(error?.code??error?.cause?.code))reason='busy';
 else if(['57014','25P03'].includes(error?.code??error?.cause?.code))reason='deadline';
 else if(reason==='not-eligible')reason='owner-check-failed';
 const safe={error:'raw-preservation-error-v1',phase,reason};
 try {if(frames&&!frames.failed)await frames.send(safe,1024);else process.stdout.write(JSON.stringify(safe)+'\n');}catch{}
 process.exitCode=1;
}
finally {clearTimeout(timer);staged?.clear();frames?.close();if(client)await client.end({timeout:2});process.stdin.destroy();}
'''


@contextmanager
def owner_channel(boot, side):
    server, package = boot["servers"][side], boot["package"]
    deadline = host.Deadline(boot["deadlineAt"])
    with phase("owner-runtime", "container-mismatch", deadline):
        topology = host.containers(server["project"], ("sweeper",), deadline)
    with phase("owner-runtime", "deployment-mismatch", deadline):
        deployed = marker(server)
    with phase("owner-runtime", "packet-invalid", deadline):
        node_boot = {"sources": {key: package["sources"][key] for key in ("frames", "owner")},
                     "hashes": {key: package["hashes"][key] for key in ("frames", "owner")},
                     "nodeHashes": package["runtimes"][side]["nodeHashes"], "role": side,
                     "databaseName": server["databaseName"], "deadlineAt": boot["deadlineAt"], "maxFrame": MAX_FRAME}
        if package.get("custody"):
            node_boot["custody"] = {"source": package["sources"]["ack_node"], "sha256": package["hashes"]["ack_node"]}
            if package.get("history"):
                node_boot["custody"].update(historyOwner=package["history"]["sources"]["owner"],
                    historyOwnerSha256=package["history"]["hashes"]["owner"], historyNodeHashes=package["history"]["runtimes"][side]["nodeHashes"])
        if package.get("release") and package.get("gates"):
            node_boot["release"] = package["gates"][side]
        packet = host.canonical(node_boot) + b"\n"
        require(len(packet) <= BOOT_LIMIT)
    argv = ["docker", "exec", "-i", "-w", NODE_CWD, "-e", "TSX_DISABLE_CACHE=1", "-e", "NODE_DISABLE_COMPILE_CACHE=1",
            "-e", "TSX_TSCONFIG_PATH=/app/apps/sweeper/tsconfig.json",
            topology["sweeper"]["id"], "node", "--import", "tsx", "--input-type=module", "-e", NODE_BOOT, digest(packet)]
    with ExitStack() as children:
        with phase("owner-runtime", "child-start", deadline):
            process = children.enter_context(host.child(argv))
        with phase("owner-runtime", "protocol", deadline):
            host.write_bytes(process.stdin, len(packet).to_bytes(4, "big") + packet, deadline)
            require(frame_read(process.stdout, deadline) == {"ready": True})
        closed = False
        def ask(request):
            nonlocal closed
            require(not closed and (request["op"] in {"inspect", "lock", "release", "binding", "close",
                "reader-load", "inspect-both", "owner-bridge", "ack-read", "ack-register"}
                or ("release" in node_boot and request["op"] in {"raw-stage", "raw-lock", "raw-commit", "raw-receipt"})))
            with phase("owner-runtime", "protocol", deadline):
                frame_send(process.stdin, request, deadline)
                response = frame_read(process.stdout, deadline)
            with phase("owner-runtime", "deployment-mismatch", deadline):
                require(marker(server) == deployed)
            with phase("owner-runtime", "container-mismatch", deadline):
                require(host.containers(server["project"], ("sweeper",), deadline) == topology)
            if request["op"] == "close":
                closed = True
            return response
        yield ask
        if not closed:
            require(ask({"op": "close"}) == {"closed": True})
        with phase("owner-runtime", "protocol", deadline):
            host.finish(process, deadline)


@classified("owner-runtime", "protocol")
def owner_host(role, boot):
    deadline = host.Deadline(boot["deadlineAt"])
    with owner_channel(boot, "hz" if role == "owner-hz" else "hub") as ask:
        frame_send(sys.stdout.buffer, ready(role, "runtime"), deadline)
        while True:
            request = frame_read(sys.stdin.buffer, deadline)
            response = ask(request)
            frame_send(sys.stdout.buffer, response, deadline)
            if request["op"] == "close":
                return


@contextmanager
def cloud_binding(server, work):
    """Use the configured native SDK; allow only the confirmed metadata account.

    A separate metadata email check is insufficient if ADC could choose a key
    file or an impersonation credential. Check the SDK's ACTUAL credential too.
    """
    import urllib.request
    from google.auth.compute_engine.credentials import Credentials
    from google.auth.transport.requests import Request
    require(not any(os.environ.get(key) for key in ("GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_IMPERSONATE_SERVICE_ACCOUNT",
                                                   "CLOUDSDK_AUTH_ACCESS_TOKEN")))
    require(os.environ.get("AIRFOILFOAM_EVIDENCE_BUCKET") == server["bucket"])
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            raise ValueError(REFUSED)
    def account():
        request = urllib.request.Request("http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email",
                                         headers={"Metadata-Flavor": "Google"})
        with urllib.request.build_opener(NoRedirect).open(request, timeout=5) as response:
            require(response.status == 200 and response.headers.get("Metadata-Flavor") == "Google")
            email = response.read(16385)
        require(len(email) <= 16384 and email.decode().strip() == server["account"])
    account()
    store = raw.base._configured_store(work)
    credentials = store.client._credentials
    require(type(credentials) is Credentials)
    credentials.refresh(Request())
    require(credentials.service_account_email == server["account"] and store.bucket_name == server["bucket"]
            and store.object_prefix == raw.base.FORENSIC_PREFIX)
    yield store
    account()
    require(credentials.service_account_email == server["account"])


@classified("cloud-copy", "integrity")
def cloud_engine(boot):
    import tempfile
    require(Path.cwd() == Path("/") and not Path("/.env").exists())
    runtime = engine_runtime(boot["package"], "hub")
    deadline = host.Deadline(boot["deadlineAt"])
    frame_send(sys.stdout.buffer, ready("engine-cloud", "runtime"), deadline)
    request = frame_read(sys.stdin.buffer, deadline)
    require(request["op"] in {"copy", "restore", "ack-verify", "ack-restore"})
    if request["op"] in {"ack-verify", "ack-restore"}:
        result = ack.cloud_execute(sys.modules[__name__], boot, request, runtime)
        frame_send(sys.stdout.buffer, result, deadline)
        return
    capture_bytes = base64.b64decode(request["capture"], validate=True)
    review_bytes = base64.b64decode(request["review"], validate=True)
    capture, review = decode(capture_bytes), decode(review_bytes)
    require(digest(capture_bytes) == request["captureSha256"] and digest(review_bytes) == request["reviewSha256"])
    # The only writable server namespace is new private HUB staging. Never HZ.
    HUB_PRIVATE.mkdir(mode=0o700, exist_ok=True)
    with raw.directory(HUB_PRIVATE, private=True) as parent:
        try:
            os.mkdir(request["captureSha256"], 0o700, dir_fd=parent)
        except FileExistsError:
            pass
    work = HUB_PRIVATE / request["captureSha256"]
    with raw.directory(work, private=True):
        for name, body in (("capture.json", capture_bytes), ("review.json", review_bytes)):
            target = work / name
            if target.exists():
                require(read_private(target, digest(body)) == body)
            else:
                write_private(target, body)
        archive = work / ("snapshot" + SUFFIX)
        # Refuse wrong format, scope, stream bounds or owner-chain pins BEFORE
        # accepting bulk bytes into staging or opening the cloud SDK.
        captured, reviewed, scope_bytes, inventory, authority = snapshot_authority(
            work, request["captureSha256"], request["reviewSha256"], digest(raw.canonical(boot["package"])),
            require_envelope=False)
        proof = captured["envelope"]
        if request["op"] == "copy":
            # Only a caller-pinned exact envelope is accepted. An existing hit
            # is still authenticated after transfer; it is never overwritten.
            frame_send(sys.stdout.buffer, {"ready": True}, deadline)
            if archive.exists():
                with tempfile.TemporaryFile(dir=work) as discard:
                    got = transfer(sys.stdin.buffer, discard, proof["envelopeBytes"], deadline)
            else:
                with private_output(archive) as output:
                    got = transfer(sys.stdin.buffer, output, proof["envelopeBytes"], deadline)
                    output.flush()
                    os.fsync(output.fileno())
            require(all(proof[key] == value for key, value in got.items()))
        captured, reviewed, scope_bytes, inventory, authority = snapshot_authority(
            work, request["captureSha256"], request["reviewSha256"], digest(raw.canonical(boot["package"])),
            require_envelope=request["op"] == "copy")
        server = boot["servers"]["hub"]
        @contextmanager
        def cloud(scope):
            with cloud_binding(server, work) as store:
                yield store
        if request["op"] == "copy":
            receipt = raw.copy_to_google(archive, scope_bytes, inventory, pins=review["pins"],
                inventory_sha256=review["inventorySha256"], envelope_sha256=proof["envelopeSha256"],
                envelope_bytes=proof["envelopeBytes"], stream_sha256=proof["streamSha256"],
                stream_bytes=proof["streamBytes"], authority=authority, cloud=cloud)
            with cloud_binding(server, work) as store:
                key = f'{raw.PREFIX}/{review["pins"]["scopeSha256"]}/{request["captureSha256"]}.capture.json'
                association = raw._remote(store, work / "capture.json", key,
                    raw.cloud_metadata(review["pins"], review["inventorySha256"], proof))
            result = {"kind": "private-raw-cloud-v2", "captureSha256": request["captureSha256"],
                      "reviewSha256": request["reviewSha256"], "rawReceipt": base64.b64encode(receipt).decode(),
                      "rawReceiptSha256": digest(receipt), "captureObject": association, "runtime": runtime,
                      "authorizesRegistration": False, "authorizesCleanup": False}
        else:
            cloud_bytes = base64.b64decode(request["cloud"], validate=True)
            require(digest(cloud_bytes) == request["cloudSha256"])
            original = decode(cloud_bytes)
            require(original["kind"] == "private-raw-cloud-v2" and original["captureSha256"] == request["captureSha256"]
                    and original["reviewSha256"] == request["reviewSha256"] and original["runtime"] == runtime)
            with tempfile.TemporaryDirectory(dir=work) as temporary, cloud_binding(server, work) as store:
                ref = original["captureObject"]
                require(ref["sha256"] == request["captureSha256"] and ref["key"]
                    == f'{raw.PREFIX}/{review["pins"]["scopeSha256"]}/{request["captureSha256"]}.capture.json')
                metadata = raw.cloud_metadata(review["pins"], review["inventorySha256"], proof)
                blob, etag = raw.fresh_download(store, ref, metadata, Path(temporary) / "capture.json")
                require((Path(temporary) / "capture.json").read_bytes() == capture_bytes)
                raw.check_blob(store, blob, ref, metadata, etag)
            receipt = base64.b64decode(original["rawReceipt"], validate=True)
            # Every explicit restore goes to a NEW directory; no old success or
            # hydration cache can stand in for this generation-pinned read.
            destination = work / ("restored-" + os.urandom(16).hex())
            verified = raw.restore_from_google(receipt, receipt_sha256=original["rawReceiptSha256"],
                scope_bytes=scope_bytes, inventory_bytes=inventory, pins=review["pins"],
                inventory_sha256=review["inventorySha256"], destination=destination, authority=authority, cloud=cloud)
            result = {"kind": "private-raw-restored-v2", "cloudSha256": request["cloudSha256"],
                      "captureSha256": request["captureSha256"], "restoreDirectory": str(destination), "verified": verified,
                      "authorizesRegistration": False, "authorizesCleanup": False}
        frame_send(sys.stdout.buffer, result, deadline)


@classified("cloud-binding", "not-eligible")
def cloud_host(boot):
    deadline = host.Deadline(boot["deadlineAt"])
    frame_send(sys.stdout.buffer, ready("cloud", "runtime"), deadline)
    request = frame_read(sys.stdin.buffer, deadline)
    if request["op"] in {"ack-verify", "ack-restore"}:
        scope = request["scope"]
        require(digest(base64.b64decode(scope, validate=True)) == request["scopeSha256"])
    else:
        review = decode(base64.b64decode(request["review"], validate=True))
        scope = review["scope"]
    binding_request = {"op": "binding", "scope": scope, "hubInstanceId": boot["servers"]["hub"]["instanceId"]}
    server = boot["servers"]["hub"]
    # No deployment/DB lock is retained for any GCS or bulk network IO. A
    # changed container/deployment/principal or revoked binding refuses success.
    topology = host.containers(server["project"], ("worker",), deadline)
    deployed = marker(server)
    with owner_channel(boot, "hub") as ask:
        if request["op"] == "ack-restore":
            stored = ask({"op": "ack-read", "id": request["id"], "acknowledgementSha256": request["acknowledgementSha256"]})
            require(stored["anchors"] == request["anchors"] and stored["anchors"]["scope"] == scope)
        before = ask(binding_request)
        argv, packet = engine_argv(topology["worker"]["id"], boot, "engine-cloud")
        with host.child(argv) as process:
            start_engine(process, packet, "engine-cloud", deadline)
            frame_send(process.stdin, request, deadline)
            if request["op"] == "copy":
                require(frame_read(process.stdout, deadline) == {"ready": True})
                frame_send(sys.stdout.buffer, {"ready": True}, deadline)
                size = decode(base64.b64decode(request["capture"], validate=True))["envelope"]["envelopeBytes"]
                transfer(sys.stdin.buffer, process.stdin, size, deadline)
            result = frame_read(process.stdout, deadline)
            host.finish(process, deadline)
        require(ask(binding_request) == before and marker(server) == deployed
                and host.containers(server["project"], ("worker",), deadline) == topology)
        frame_send(sys.stdout.buffer, result, deadline)


def collect(package, servers, scope_bytes, pins, terminal_bytes, directory, *, reviewed=None):
    """The actual manual caller path, also exercised with private test peers."""
    deadline = host.Deadline()
    package_sha = digest(raw.canonical(package))
    with ExitStack() as stack:
        peers = [stack.enter_context(endpoint(role, package, servers, deadline))
                 for role in ("owner-hz", "owner-hub")]
        source = stack.enter_context(endpoint("source", package, servers, deadline))
        current = inspect(*peers, source, scope_bytes, pins, terminal_bytes, servers, package_sha)
        require(reviewed is None or current == reviewed)
        result = run_capture(peers, source, current, scope_bytes, pins, terminal_bytes,
                             directory, capture=reviewed is not None)
    # Neither a source/deployment lock nor a DB transaction remains here.
    return result


def cloud_operation(operation, directory, capture_sha, review_sha, package, servers,
                    *, cloud_sha=None):
    require(operation in {"copy", "restore"})
    capture, review, scope_bytes, inventory, authority = snapshot_authority(
        directory, capture_sha, review_sha, digest(raw.canonical(package)),
        require_envelope=operation == "copy")
    scope = raw.scope_input(scope_bytes, review["pins"])
    validate_servers(servers, scope)
    require(review["serversSha256"] == digest(raw.canonical(servers)))
    review_inventory(scope, inventory)
    request = {"op": operation, "capture": base64.b64encode(raw.canonical(capture)).decode(),
               "captureSha256": capture_sha, "review": base64.b64encode(raw.canonical(review)).decode(),
               "reviewSha256": review_sha}
    if operation == "restore":
        body = read_private(Path(directory) / "cloud.json", cloud_sha)
        request.update(cloud=base64.b64encode(body).decode(), cloudSha256=cloud_sha)
    with authority(scope), endpoint("cloud", package, servers, host.Deadline()) as peer:
        if operation == "copy":
            result = peer.send_archive(request, Path(directory) / ("snapshot" + SUFFIX),
                                       capture["envelope"]["envelopeBytes"])
            require(result["kind"] == "private-raw-cloud-v2" and result["captureSha256"] == capture_sha
                    and result["reviewSha256"] == review_sha)
        else:
            result = peer.ask(request)
            require(result["kind"] == "private-raw-restored-v2" and result["captureSha256"] == capture_sha
                    and result["cloudSha256"] == cloud_sha)
        require(result["authorizesRegistration"] is False and result["authorizesCleanup"] is False)
    return result


class PrivateParser(argparse.ArgumentParser):
    def error(self, message):
        raise OperatorFailure("local-input", "input-invalid")


def main(argv=None):
    selected = sys.argv[1:] if argv is None else argv
    if selected and selected[0] in {"ack-review", "acknowledge", "restore-acknowledgement"}:
        try:
            return ack.main(sys.modules[__name__], selected)
        except Exception as error:
            print(json.dumps(failure(error, "hub-ack", "integrity").frame(), sort_keys=True), file=sys.stderr)
            return 1
    parser = PrivateParser(description=__doc__)
    parser.add_argument("action", choices=("review", "capture", "copy", "restore"))
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--tool-revision", required=True)
    parser.add_argument("--servers", type=Path, required=True)
    parser.add_argument("--servers-sha256", required=True)
    parser.add_argument("--operation-dir", type=Path, required=True)
    parser.add_argument("--scope", type=Path)
    parser.add_argument("--scope-sha256")
    parser.add_argument("--binding-sha256")
    parser.add_argument("--terminal-report", type=Path)
    parser.add_argument("--terminal-sha256")
    parser.add_argument("--review-sha256")
    parser.add_argument("--inventory-sha256")
    parser.add_argument("--capture-sha256")
    parser.add_argument("--cloud-sha256")
    try:
        args = parser.parse_args(argv)
        servers = raw.parsed(read_private(args.servers, args.servers_sha256), args.servers_sha256)
        directory = args.operation_dir.absolute()
        if args.action == "review":
            # Exclusive controller-only operation directory. No source output.
            with raw.directory(directory.parent, private=True) as parent:
                os.mkdir(directory.name, 0o700, dir_fd=parent)
        with raw.directory(directory, private=True):
            package = source_package(args.repository, args.tool_revision, servers)
            if args.action in {"review", "capture"}:
                pins = {"scopeSha256": args.scope_sha256, "bindingSha256": args.binding_sha256}
                scope_bytes = read_private(args.scope, args.scope_sha256, raw.MAX_JSON)
                scope = raw.scope_input(scope_bytes, pins)
                validate_servers(servers, scope)
                terminal = read_private(args.terminal_report, args.terminal_sha256, MAX_REPORT)
                reviewed = None
                if args.action == "capture":
                    body = read_private(directory / "review.json", args.review_sha256)
                    reviewed = raw.parsed(body, args.review_sha256)
                    require(reviewed["inventorySha256"] == args.inventory_sha256
                            and reviewed["terminalSha256"] == args.terminal_sha256)
                result = collect(package, servers, scope_bytes, pins, terminal, directory, reviewed=reviewed)
                if args.action == "review":
                    # Scope and inventory are ordinary reviewable JSON, in
                    # addition to their hash-bound private protocol records.
                    write_private(directory / "scope.json", scope_bytes)
                    write_private(directory / "inventory.json", base64.b64decode(result["inventory"], validate=True))
                    name = "review.json"
                else:
                    name = "capture.json"
            else:
                result = cloud_operation(args.action, directory, args.capture_sha256, args.review_sha256,
                                         package, servers, cloud_sha=args.cloud_sha256)
                name = "cloud.json" if args.action == "copy" else "restore-" + os.urandom(16).hex() + ".json"
            body = raw.canonical(result)
            pin = write_private(directory / name, body)
        # The receipt stays private. No signed report, source content,
        # credentials, settings, provider payload or stack crosses diagnostics.
        print(json.dumps({"receipt": name, "sha256": pin,
                          "authorizesRegistration": False, "authorizesCleanup": False}, sort_keys=True))
        return 0
    except Exception as error:
        print(json.dumps(failure(error, "local-input", "input-invalid").frame(), sort_keys=True), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
