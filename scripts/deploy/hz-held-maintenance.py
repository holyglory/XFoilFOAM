#!/usr/bin/env python3
"""One job's held-file custody: separate proof, intent, apply and verify commands.

Run only from the exact committed canonical checkout. Scope and phase receipts
are owner-only regular files. Subsequent commands pin the actual earlier receipt
bytes, not a plan copied from a log. The hub performs fresh READ-ONLY full restores
with the existing ADC inside app-worker-1. Only protected SSH/STDIO carries those
receipts. There is no receipt-input override, cloud write, registration, restart,
remote shell option, native replay, or scientific/result acceptance operation.

The immutable proof restoration stays bound into custody for the entire chain;
intent/apply must fit its existing ten-minute freshness window. Each command also
repeats the independent restore. Verify uses the saved complete acknowledgement.
Every command has one 30-minute total deadline, including all SSH/native work.
An interrupted apply requires explicit reconciliation, never another apply.
"""
from __future__ import annotations

import argparse
import base64
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import importlib.metadata
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import select
import shlex
import signal
import stat
import subprocess
import sys
import tempfile
import time

FRAME_BYTES = 128 * 1024
BOOT_BYTES = 2 * 1024 * 1024
TOTAL_SECONDS = 30 * 60
MAX_INTEGER = 9_007_199_254_740_991
PURPOSE = "held-hz-operator-phase-v1"
REFUSAL = "Held maintenance refused; source custody remains required; interrupted apply must not be replayed"
SHA = re.compile(r"[a-f0-9]{64}")
REVISION = re.compile(r"[a-f0-9]{40}")
UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
ALIAS = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
DEPLOY_LOCK = Path("/tmp/airfoils-pro-deploy.lock")
DEPLOY_MARKER = Path("/opt/airfoils-pro/app/.deployment-source.json")
DATA_ROOT = Path("/data/airfoilfoam")
ROOT = "hz-solver2"
SSH = ("ssh", "-T", "-C", "-oBatchMode=yes", "-oForwardAgent=no", "-oClearAllForwardings=yes",
       "-oStrictHostKeyChecking=yes", "-oConnectTimeout=10", "-oServerAliveInterval=15", "-oServerAliveCountMax=3")
FILES = {
    "host": "scripts/deploy/hz-held-maintenance.py",
    "node": "scripts/deploy/hz-held-node.mjs",
    "restore": "scripts/deploy/hz_held_restore.py",
    "backup": "scripts/deploy/backup-held-hz-evidence.py",
    "unpacked": "scripts/deploy/hz_held_unpacked.py",
    "guard": "scripts/deploy/hz_held_guard.py",
    "local": "scripts/deploy/hz_held_local_peer.py",
    "session": "scripts/deploy/hz_held_session.py",
    "peer": "apps/sweeper/src/held-unpacked-peer.ts",
    "custody": "apps/sweeper/src/held-unpacked-custody.ts",
}
ENGINE_MODULES = ("config", "evidence_store", "evidence_runtime", "held_raw_restore", "historical_raw_restore",
                  "storage", "jobs", "tasks", "retention", "force_coefficient_files", "api.main")
API_NODE_FILES = ("apps/api/src/historical-worker-restore.ts", "apps/api/src/historical-raw-archive.ts",
                  "apps/api/src/media-store.ts", "packages/db/src/registered-worker-archive-owner.ts",
                  "packages/core/src/registered-archive-read.ts")
NODE_BASE_FILES = ("apps/sweeper/src/registered-retention-owner.ts", "pnpm-lock.yaml", "package.json",
                   "apps/sweeper/package.json", "packages/db/package.json", "packages/core/package.json",
                   "packages/engine-client/package.json")
RESTORE_FIELDS = "scopeSha256 archiveSha256 archiveBytes manifestSha256 manifestBytes generation proofGeneration receiptSha256 restoredAt"
PLAN_FIELDS = "state scopeSha256 planSha256 duplicateBytes duplicateCount removedBytes"
PHASE_FIELDS = ("schemaVersion purpose mode sourceRevision sourceSha256 selectionSha256 scopeSha256 predecessors "
                "runtimeSha256 nodeRuntimeSha256 restoration freshRestorationSha256 plan ownerSha256 complete "
                "witnessSha256 counters createdAt")
# A hash-bound, bounded first line is separate from the 128-KiB peer protocol.
# No source or script filename can be supplied independently of the git package.
BOOT = """import base64,hashlib,json,signal,sys
signal.alarm(1800)
raw=sys.stdin.buffer.readline(2097154)
if len(raw)>2097153 or not raw.endswith(b'\\n') or hashlib.sha256(raw).hexdigest()!=sys.argv[1]:raise SystemExit(1)
try:
 p=json.loads(raw);s=base64.b64decode(p['sources']['host'],validate=True)
 if hashlib.sha256(s).hexdigest()!=p['hashes']['host']:raise ValueError()
 ns={'__name__':'_held_operator'};exec(compile(s,'<pinned held operator>','exec'),ns)
 ns['remote_main'](ns['parse_frame'](raw,2097152),sys.argv[2])
except BaseException:raise SystemExit(1) from None
"""
INSPECT = ('{"id":{{json .Id}},"image":{{json .Image}},"running":{{json .State.Running}},'
           '"paused":{{json .State.Paused}},"restarting":{{json .State.Restarting}},'
           '"startedAt":{{json .State.StartedAt}},"restarts":{{json .RestartCount}},'
           '"project":{{json (index .Config.Labels "com.docker.compose.project")}},'
           '"service":{{json (index .Config.Labels "com.docker.compose.service")}},"mounts":{{json .Mounts}}}')


class HeldOperatorRefused(ValueError):
    """A fixed message: no provider output, scope, path, key, MAC or traceback."""


def require(condition):
    if not condition:
        raise HeldOperatorRefused(REFUSAL)


def exact(value, fields):
    return type(value) is dict and set(value) == set(fields.split())


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def _normal(value, depth=0):
    require(depth <= 32)
    if value is None or type(value) is bool:
        return value
    if type(value) is str:
        require(all(32 <= ord(char) <= 126 for char in value))
        return value
    if type(value) in (int, float):
        require(math.isfinite(value) and abs(value) <= MAX_INTEGER
                and not (value == 0 and math.copysign(1, value) < 0))
        return int(value) if type(value) is float and value.is_integer() else value
    if type(value) is list:
        require(len(value) <= 65536)
        return [_normal(item, depth + 1) for item in value]
    require(type(value) is dict and len(value) <= 65536)
    return {_normal(key, depth + 1): _normal(item, depth + 1) for key, item in value.items() if _string_key(key)}


def _string_key(key):
    require(type(key) is str)
    return True


def canonical(value):
    return json.dumps(_normal(value), sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("ascii")


def _pairs(pairs):
    out = {}
    for key, value in pairs:
        require(key not in out)
        out[key] = value
    return out


def _number(text):
    value = float(text) if any(char in text for char in ".eE") else int(text)
    require(not (text.startswith("-") and value == 0))
    return _normal(value)


def parse_frame(raw, limit=FRAME_BYTES):
    require(type(raw) is bytes and 1 < len(raw) <= limit + 1 and raw.endswith(b"\n")
            and all(32 <= char <= 126 for char in raw[:-1]))
    value = json.loads(raw[:-1], object_pairs_hook=_pairs, parse_int=_number, parse_float=_number,
                       parse_constant=lambda _: require(False))
    require(canonical(value) == raw[:-1])
    return value


class Deadline:
    def __init__(self, end_at=None):
        now = time.time()
        self.end_at = int((now + TOTAL_SECONDS) * 1000) if end_at is None else end_at
        require(type(self.end_at) is int and 0 < self.end_at / 1000 - now <= TOTAL_SECONDS)
        self.monotonic_end = time.monotonic() + (self.end_at / 1000 - now)

    def remaining(self):
        remaining = min(self.monotonic_end - time.monotonic(), self.end_at / 1000 - time.time())
        require(remaining > 0)
        return remaining


def _stop(process):
    if process.poll() is None:
        try:
            os.killpg(process.pid, signal.SIGTERM)
            process.wait(timeout=2)
        except (ProcessLookupError, subprocess.TimeoutExpired):
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait(timeout=2)


@contextmanager
def child(argv):
    # Never inherit stderr: imports and provider errors can contain credentials.
    process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                               bufsize=0, start_new_session=True)
    os.set_blocking(process.stdin.fileno(), False)
    os.set_blocking(process.stdout.fileno(), False)
    try:
        yield process
    finally:
        for stream in (process.stdin, process.stdout):
            if not stream.closed:
                stream.close()
        _stop(process)


def write_bytes(pipe, raw, deadline):
    offset = 0
    while offset < len(raw):
        _, ready, _ = select.select([], [pipe], [], deadline.remaining())
        require(ready)
        count = os.write(pipe.fileno(), raw[offset:offset + 65536])
        require(count > 0)
        offset += count


def send_frame(pipe, value, deadline, limit=FRAME_BYTES):
    raw = canonical(value)
    require(len(raw) <= limit)
    write_bytes(pipe, raw + b"\n", deadline)


def read_frame(pipe, deadline, limit=FRAME_BYTES):
    raw = bytearray()
    while True:
        ready, _, _ = select.select([pipe], [], [], deadline.remaining())
        require(ready)
        part = os.read(pipe.fileno(), min(65536, limit + 2 - len(raw)))
        require(part)
        raw.extend(part)
        require(len(raw) <= limit + 1)
        if b"\n" in part:
            return parse_frame(bytes(raw), limit)


def finish(process, deadline):
    process.stdin.close()
    require(process.wait(timeout=deadline.remaining()) == 0)
    # Also refuse a second response, diagnostic output or partial trailing frame.
    require(os.read(process.stdout.fileno(), 1) == b"")


def command(argv, data=None, *, deadline=None, limit=BOOT_BYTES):
    deadline = deadline or Deadline()
    with child(argv) as process:
        # Fixed commands either produce no output until their bounded input is
        # consumed, or have no input. Interactive peers use explicit frames.
        if data is not None:
            write_bytes(process.stdin, data, deadline)
        process.stdin.close()
        out = bytearray()
        while True:
            ready, _, _ = select.select([process.stdout], [], [], deadline.remaining())
            require(ready)
            part = os.read(process.stdout.fileno(), min(65536, limit + 1 - len(out)))
            if not part:
                break
            out.extend(part)
            require(len(out) <= limit)
        require(process.wait(timeout=deadline.remaining()) == 0)
        return bytes(out)


def _file_identity(st):
    return (st.st_dev, st.st_ino, st.st_mode, st.st_uid, st.st_gid, st.st_nlink, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


def read_regular(path, limit, *, private=False):
    path = Path(path).absolute()
    require(path.resolve(strict=True) == path)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC), "rb") as stream:
        before = os.fstat(stream.fileno())
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1 and 0 < before.st_size <= limit)
        if private:
            require(before.st_uid == os.geteuid() and stat.S_IMODE(before.st_mode) in (0o400, 0o600))
        raw = stream.read(before.st_size + 1)
        require(len(raw) == before.st_size and _file_identity(before) == _file_identity(os.fstat(stream.fileno()))
                == _file_identity(path.lstat()))
    return raw


def validate_scope(raw, expected_sha, instance, solver, job):
    require(type(expected_sha) is str and SHA.fullmatch(expected_sha) and digest(raw) == expected_sha)
    scope = parse_frame(raw, 64 * 1024)
    require(exact(scope, "schemaVersion purpose source archive manifest report stop")
            and type(scope["schemaVersion"]) is int and scope["schemaVersion"] == 1
            and scope["purpose"] == "held-hz-complete-pair-forensic-copy")
    source = scope["source"]
    require(exact(source, "instanceId solverId engineJobId unitId token evidencePath alpha")
            and type(instance) is str and ALIAS.fullmatch(instance)
            and (source["instanceId"], source["solverId"], source["engineJobId"]) == (instance, solver, job))
    require(all(type(value) is str and UUID.fullmatch(value) for value in (solver, job, source["unitId"], source["token"])))
    require(type(source["alpha"]) in (int, float) and type(source["evidencePath"]) is str
            and len(source["evidencePath"]) <= 300
            and re.fullmatch(r"cases/c[A-Za-z0-9.-]+_u[A-Za-z0-9.-]+/a[0-9]+/evidence", source["evidencePath"]))
    require(exact(scope["archive"], "sha256 byteSize tarSha256 tarByteSize")
            and exact(scope["manifest"], "sha256 byteSize closedMemberCount closedMemberSetSha256"))
    for value in (scope["archive"]["sha256"], scope["archive"]["tarSha256"], scope["manifest"]["sha256"], scope["manifest"]["closedMemberSetSha256"]):
        require(type(value) is str and SHA.fullmatch(value))
    for value, cap in ((scope["archive"]["byteSize"], 256 * 1024**3), (scope["archive"]["tarByteSize"], 256 * 1024**3),
                       (scope["manifest"]["byteSize"], 64 * 1024**2), (scope["manifest"]["closedMemberCount"], MAX_INTEGER)):
        require(type(value) is int and 0 < value <= cap)
    report, stop = scope["report"], scope["stop"]
    require(exact(report, "simJobId assignmentSignature sequence contentSignature")
            and exact(stop, "simJobId assignmentSignature sequence contentSignature stoppedEngineJobId")
            and report["simJobId"] == job and stop == {**report, "stoppedEngineJobId": job}
            and type(report["sequence"]) is int and report["sequence"] > 0
            and type(stop["sequence"]) is int
            and all(type(report[key]) is str and SHA.fullmatch(report[key]) for key in ("assignmentSignature", "contentSignature")))
    return scope


def generation(value):
    require(type(value) is str and re.fullmatch(r"[1-9][0-9]{0,19}", value) and int(value) <= 18_446_744_073_709_551_615)
    return value


def validate_restoration(receipt, selection, scope, *, fresh=True):
    require(exact(receipt, RESTORE_FIELDS))
    expected = {"scopeSha256": selection["scopeSha256"], "archiveSha256": scope["archive"]["sha256"],
                "archiveBytes": scope["archive"]["byteSize"], "manifestSha256": scope["manifest"]["sha256"],
                "manifestBytes": scope["manifest"]["byteSize"], "generation": selection["archiveGeneration"],
                "proofGeneration": selection["proofGeneration"], "receiptSha256": selection["receiptSha256"]}
    require(canonical({key: receipt[key] for key in expected}) == canonical(expected)
            and type(receipt["restoredAt"]) is str
            and re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", receipt["restoredAt"]))
    stamp = datetime.fromisoformat(receipt["restoredAt"].replace("Z", "+00:00")).timestamp()
    require(stamp <= time.time() and (not fresh or time.time() - stamp <= 600))
    return receipt


def validate_plan(plan, scope, scope_sha):
    require(exact(plan, PLAN_FIELDS) and plan["state"] == "planned" and plan["scopeSha256"] == scope_sha
            and type(plan["planSha256"]) is str and SHA.fullmatch(plan["planSha256"])
            and type(plan["duplicateCount"]) is int and plan["duplicateCount"] == scope["manifest"]["closedMemberCount"] - 1
            and plan["duplicateCount"] > 0 and type(plan["duplicateBytes"]) is int
            and 0 < plan["duplicateBytes"] <= scope["archive"]["tarByteSize"]
            and type(plan["removedBytes"]) is int and plan["removedBytes"] == 0)


def validate_result(result, mode, scope, selection):
    require(exact(result, "plan ownerSha256 complete witnessSha256 readerWitnesses nodeRuntimeSha256 databaseReadOnly peerRequests")
            and result["complete"] is (mode in ("apply", "verify"))
            and result["databaseReadOnly"] is (mode in ("proof", "verify"))
            and type(result["peerRequests"]) is int and result["peerRequests"] == (1 if mode in ("proof", "intent") else 2)
            and type(result["readerWitnesses"]) is int and 1 <= result["readerWitnesses"] <= 2)
    for key in ("ownerSha256", "witnessSha256", "nodeRuntimeSha256"):
        require(type(result[key]) is str and SHA.fullmatch(result[key]))
    validate_plan(result["plan"], scope, selection["scopeSha256"])


def _unpack(package, name):
    raw = base64.b64decode(package["sources"][name], validate=True)
    require(base64.b64encode(raw).decode() == package["sources"][name] and digest(raw) == package["hashes"][name])
    return raw


def validate_sources(package):
    require(set(package["sources"]) == set(FILES) == set(package["hashes"])
            and type(package["revision"]) is str and REVISION.fullmatch(package["revision"])
            and set(package["engineHashes"]) == set(ENGINE_MODULES)
            and set(package["apiNodeHashes"]) == set(API_NODE_FILES))
    for name in FILES:
        _unpack(package, name)
    for mapping in (package["engineHashes"], package["apiNodeHashes"], package["nodeHashes"]):
        require(all(type(value) is str and SHA.fullmatch(value) for value in mapping.values()))
    require(all(path in package["nodeHashes"] for path in NODE_BASE_FILES))
    return digest(canonical({"revision": package["revision"], "scripts": package["hashes"],
                             "engine": package["engineHashes"], "node": package["nodeHashes"], "apiNode": package["apiNodeHashes"]}))


def source_package(repo, revision, deadline):
    repo = Path(repo).absolute()
    require(repo.resolve(strict=True) == repo and REVISION.fullmatch(revision))
    def git(*args):
        return command(["git", "-C", str(repo), *args], deadline=deadline)
    require(git("rev-parse", "--show-toplevel").decode().strip() == str(repo)
            and git("rev-parse", "HEAD").decode().strip() == revision)
    def source(path):
        return git("show", revision + ":" + path)
    raw_sources = {name: source(path) for name, path in FILES.items()}
    require(Path(__file__).resolve() == repo / FILES["host"] and read_regular(repo / FILES["host"], BOOT_BYTES) == raw_sources["host"])
    installed = git("ls-tree", "-r", "--name-only", revision, "--", "packages/db/src", "packages/core/src", "packages/engine-client/src").decode().splitlines()
    installed = sorted(set(NODE_BASE_FILES) | {path for path in installed if path.endswith(".ts")})
    package = {"revision": revision, "sources": {name: base64.b64encode(raw).decode() for name, raw in raw_sources.items()},
               "hashes": {name: digest(raw) for name, raw in raw_sources.items()},
               "nodeHashes": {path: digest(source(path)) for path in installed},
               "apiNodeHashes": {path: digest(source(path)) for path in API_NODE_FILES},
               "engineHashes": {name: digest(source("src/airfoilfoam/" + name.replace(".", "/") + ".py")) for name in ENGINE_MODULES}}
    require(len(canonical(package)) < BOOT_BYTES)
    validate_sources(package)
    return package


def ordered_mounts(mounts):
    """Docker mount order is incidental; every complete mount record is not."""
    require(type(mounts) is list)
    destinations = set()
    for mount in mounts:
        require(type(mount) is dict and type(mount.get("Destination")) is str)
        destination = mount["Destination"]
        require(destination.startswith("/") and not destination.startswith("//")
                and all(32 <= ord(char) <= 126 for char in destination)
                and str(Path(destination)) == destination and ".." not in Path(destination).parts
                and destination not in destinations)
        require(type(mount.get("Type")) is str and bool(mount["Type"])
                and type(mount.get("Source")) is str and type(mount.get("RW")) is bool
                and all(key not in mount or type(mount[key]) is str for key in ("Name", "Driver", "Mode", "Propagation")))
        destinations.add(destination)
    # Do not project, default, merge or rewrite any field of a mount tuple.
    return sorted(mounts, key=lambda mount: mount["Destination"])


def containers(project, services, deadline):
    rows = {}
    for service in services:
        raw = command(["docker", "inspect", "--format", INSPECT, project + "-" + service + "-1"], deadline=deadline, limit=64 * 1024)
        row = json.loads(raw, object_pairs_hook=_pairs)
        require(exact(row, "id image running paused restarting startedAt restarts project service mounts")
                and type(row["id"]) is str and SHA.fullmatch(row["id"])
                and type(row["image"]) is str and re.fullmatch(r"sha256:[a-f0-9]{64}", row["image"])
                and row["running"] is True and row["paused"] is False and row["restarting"] is False
                and row["project"] == project and row["service"] == service and type(row["mounts"]) is list)
        row["mounts"] = ordered_mounts(row["mounts"])
        mounts = [mount for mount in row["mounts"] if mount.get("Destination") == str(DATA_ROOT)]
        require(len(mounts) == 1 and mounts[0].get("Type") == "volume" and mounts[0].get("Name") == project + "_results"
                and mounts[0].get("RW") is (service != "node-api"))
        rows[service] = row
    locations = {(next(mount for mount in row["mounts"] if mount["Destination"] == str(DATA_ROOT))["Source"]) for row in rows.values()}
    require(len(locations) == 1)
    return rows


@contextmanager
def deployment_lock():
    require(DEPLOY_LOCK.resolve(strict=True) == DEPLOY_LOCK)
    with os.fdopen(os.open(DEPLOY_LOCK, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC), "rb") as lock:
        before = os.fstat(lock.fileno())
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1 and os.path.samestat(before, DEPLOY_LOCK.lstat()))
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        identity = [before.st_dev, before.st_ino]
        def recheck():
            require(os.path.samestat(before, os.fstat(lock.fileno())) and os.path.samestat(before, DEPLOY_LOCK.lstat()))
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        yield identity, recheck
        recheck()


def installed_engine(package, *, hub=False):
    names = ("evidence_store",) if hub else ENGINE_MODULES
    actual = {}
    for name in names:
        spec = importlib.util.find_spec("airfoilfoam." + name)
        require(spec is not None and type(spec.origin) is str)
        actual[name] = digest(read_regular(Path(spec.origin), BOOT_BYTES))
        require(actual[name] == package["engineHashes"][name])
    packages = {}
    for name in ("zstandard", "google-crc32c", "pydantic", "pydantic-settings"):
        distribution = importlib.metadata.distribution(name)
        record = distribution.read_text("RECORD")
        require(type(record) is str and len(record) > 0)
        packages[name] = [distribution.version, digest(record.encode())]
    return digest(canonical({"modules": actual, "python": sys.version, "binary": digest(Path(sys.executable).read_bytes()), "packages": packages}))


def volume_identity(job):
    require(type(job) is str and UUID.fullmatch(job))
    root = DATA_ROOT / "jobs" / job
    out = {}
    for name, path in (("data", DATA_ROOT), ("jobs", root.parent), ("job", root),
                       ("execute", root / ".execute.lock"), ("publication", root / ".publication.lock")):
        require(path.resolve(strict=True) == path)
        value = path.lstat()
        require((stat.S_ISREG(value.st_mode) and value.st_nlink == 1) if name in ("execute", "publication") else stat.S_ISDIR(value.st_mode))
        out[name] = {"path": str(path), "device": value.st_dev, "inode": value.st_ino}
    require(len({value["device"] for value in out.values()}) == 1)
    return out


@contextmanager
def private_helpers(package, names):
    with tempfile.TemporaryDirectory(prefix="held-private-") as temporary:
        root = Path(temporary)
        for name in names:
            target = root / Path(FILES[name]).name
            with target.open("xb") as stream:
                stream.write(_unpack(package, name))
            target.chmod(0o400)
        yield root


def _load(root, name):
    spec = importlib.util.spec_from_file_location("_operator_" + name, root / Path(FILES[name]).name)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def engine_main(package, role, deadline):
    # Run outside /app so Settings cannot find an app .env. No env/secret file
    # is opened by this adapter; existing process settings and ADC stay native.
    require(Path.cwd() == Path("/") and not Path("/.env").exists() and not Path("/.env").is_symlink())
    native_sha = installed_engine(package, hub=role == "restore")
    if role in ("probe-worker", "probe-api"):
        from airfoilfoam.config import get_settings
        settings = get_settings()
        job = package["selection"]["engineJobId"]
        require(settings.data_dir == DATA_ROOT and settings.job_dir(job) == DATA_ROOT / "jobs" / job)
        return {"nativeSha256": native_sha, "volume": volume_identity(job)}
    if role == "restore":
        with private_helpers(package, ("restore", "backup")) as root:
            module = _load(root, "restore")
            selection, scope = package["selection"], package["scope"]
            return module.restore(canonical(scope) + b"\n", scope_sha256=selection["scopeSha256"],
                                  expected_instance_id=selection["instanceId"], expected_solver_id=selection["solverId"],
                                  expected_engine_job_id=selection["engineJobId"], generation=selection["archiveGeneration"],
                                  proof_generation=selection["proofGeneration"], receipt_sha256=selection["receiptSha256"])
    require(role == "session")
    require(volume_identity(package["selection"]["engineJobId"]) == package["volume"])
    with private_helpers(package, ("session", "local", "guard", "unpacked", "backup")) as root:
        module = _load(root, "session")
        module.run_session(sys.stdin.buffer, sys.stdout.buffer)
    require(volume_identity(package["selection"]["engineJobId"]) == package["volume"])
    return None


def _container_argv(container, package, role):
    packet = canonical(package) + b"\n"
    require(len(packet) <= BOOT_BYTES + 1)
    return ["docker", "exec", "-i", "-w", "/", container, "python", "-IB", "-c", BOOT, digest(packet), role], packet


def engine_call(container, package, role, deadline):
    argv, packet = _container_argv(container, package, role)
    return parse_frame(command(argv, packet, deadline=deadline, limit=FRAME_BYTES + 1))


def check_api_node(package, topology, deadline):
    paths = list(API_NODE_FILES)
    rows = command(["docker", "exec", "-w", "/app", topology["node-api"]["id"], "sha256sum", *paths], deadline=deadline, limit=64 * 1024).decode().splitlines()
    require(len(rows) == len(paths))
    actual = {}
    for row in rows:
        value, path = row.split(None, 1)
        require(path not in actual)
        actual[path] = value
    require(actual == package["apiNodeHashes"])


def hub_restore(package, deadline):
    with deployment_lock() as (_, recheck):
        before = containers("app", ("worker",), deadline)
        result = engine_call(before["worker"]["id"], package, "restore", deadline)
        validate_restoration(result, package["selection"], package["scope"])
        recheck()
        require(containers("app", ("worker",), deadline) == before)
        return {"type": "held-restoration-v1", "receipt": result}


def _peer_frame(value, method, nonce=None):
    require(exact(value, "nonce method body mac") and type(value["nonce"]) is str and SHA.fullmatch(value["nonce"])
            and type(value["mac"]) is str and SHA.fullmatch(value["mac"]) and type(value["body"]) is dict
            and value["method"] == method and (nonce is None or value["nonce"] == nonce))
    return value["nonce"]


def hz_phase(package, deadline):
    mode, prior = package["mode"], package["prior"]
    services = ("sweeper", "worker", "api", "node-api")
    with deployment_lock() as (lock_identity, recheck):
        topology = containers(ROOT, services, deadline)
        marker = read_regular(DEPLOY_MARKER, 64 * 1024)
        deployed = json.loads(marker, object_pairs_hook=_pairs)
        require(type(deployed.get("sourceRevision")) is str and REVISION.fullmatch(deployed["sourceRevision"]))
        check_api_node(package, topology, deadline)
        worker = engine_call(topology["worker"]["id"], package, "probe-worker", deadline)
        api = engine_call(topology["api"]["id"], package, "probe-api", deadline)
        require(worker["volume"] == api["volume"])
        runtime = {"containers": topology, "deployLock": lock_identity, "deployMarkerSha256": digest(marker),
                   "nativeSha256": {"worker": worker["nativeSha256"], "api": api["nativeSha256"]}, "volume": worker["volume"]}
        runtime_sha = digest(canonical(runtime))
        require(prior is None or prior["runtimeSha256"] == runtime_sha)
        package = {**package, "volume": worker["volume"]}
        pinned = package["pinnedRestoration"]
        validate_restoration(package["freshReceipt"], package["selection"], package["scope"])
        validate_restoration(pinned, package["selection"], package["scope"], fresh=mode != "verify")
        native_input = {"mode": mode, "scope": package["scope"], "scopeSha256": package["selection"]["scopeSha256"], "receipt": pinned}
        if prior is not None:
            native_input.update(plan=prior["plan"], expectedOwnerSha256=prior["ownerSha256"])
        boot = {"input": native_input, "freshReceipt": package["freshReceipt"], "deadlineAt": deadline.end_at,
                "helpers": {FILES[name]: package["sources"][name] for name in ("peer", "custody")},
                "helperHashes": {FILES[name]: package["hashes"][name] for name in ("peer", "custody")},
                "nodeHashes": package["nodeHashes"], "volume": worker["volume"],
                "expectedNodeRuntimeSha256": None if prior is None else prior["nodeRuntimeSha256"]}
        # New helpers may be private and in memory; installed API/worker reader,
        # engine/store and Node dependencies must all match the exact git pins.
        node_source = _unpack(package, "node").decode("utf-8") + "\nif (!import.meta.main) await main();\n"
        node_argv = ["docker", "exec", "-i", "-w", "/app", "-e", "TSX_DISABLE_CACHE=1", "-e", "NODE_DISABLE_COMPILE_CACHE=1",
                     topology["sweeper"]["id"], "node", "--import", "tsx", "--input-type=module", "-e", node_source]
        worker_argv, worker_packet = _container_argv(topology["worker"]["id"], package, "session")
        with child(node_argv) as node, child(worker_argv) as native:
            send_frame(node.stdin, boot, deadline, BOOT_BYTES)
            write_bytes(native.stdin, worker_packet, deadline)
            nonce = None
            sequence = (("plan", "planned"),) if mode in ("proof", "intent") else ((mode, "authorize"), ("authorized", "applied" if mode == "apply" else "verified"))
            for request_method, response_method in sequence:
                recheck()
                require(containers(ROOT, services, deadline) == topology and read_regular(DEPLOY_MARKER, 64 * 1024) == marker)
                request = read_frame(node.stdout, deadline)
                nonce = _peer_frame(request, request_method, nonce)
                # The relay never sees the key and never manufactures a MAC.
                send_frame(native.stdin, request, deadline)
                response = read_frame(native.stdout, deadline)
                _peer_frame(response, response_method, nonce)
                send_frame(node.stdin, response, deadline)
            finish(native, deadline)
            final = read_frame(node.stdout, deadline)
            require(exact(final, "type result") and final["type"] == "held-result-v1")
            finish(node, deadline)
        result = final["result"]
        validate_result(result, mode, package["scope"], package["selection"])
        if prior is not None:
            require(result["plan"] == prior["plan"] and result["ownerSha256"] == prior["ownerSha256"]
                    and result["nodeRuntimeSha256"] == prior["nodeRuntimeSha256"])
        recheck()
        require(containers(ROOT, services, deadline) == topology and read_regular(DEPLOY_MARKER, 64 * 1024) == marker
                and engine_call(topology["worker"]["id"], package, "probe-worker", deadline) == worker
                and engine_call(topology["api"]["id"], package, "probe-api", deadline) == api)
        check_api_node(package, topology, deadline)
        return {"type": "held-phase-v1", "runtimeSha256": runtime_sha, "result": result}


def remote_main(package, role):
    try:
        validate_sources(package)
        deadline = Deadline(package["deadlineAt"])
        signal.signal(signal.SIGALRM, _deadline_signal)
        signal.alarm(max(1, math.ceil(deadline.remaining())))
        selection = package["selection"]
        validate_scope(canonical(package["scope"]) + b"\n", selection["scopeSha256"], selection["instanceId"], selection["solverId"], selection["engineJobId"])
        if role == "hub":
            result = hub_restore(package, deadline)
        elif role == "hz":
            result = hz_phase(package, deadline)
        else:
            require(role in ("probe-worker", "probe-api", "restore", "session"))
            result = engine_main(package, role, deadline)
        if result is not None:
            raw = canonical(result)
            require(len(raw) <= FRAME_BYTES)
            sys.stdout.buffer.write(raw + b"\n")
            sys.stdout.buffer.flush()
    except BaseException:
        raise SystemExit(1) from None
    finally:
        signal.alarm(0)


def run_remote(package, role, alias, deadline):
    require(role in ("hub", "hz") and type(alias) is str and ALIAS.fullmatch(alias))
    raw = canonical(package) + b"\n"
    require(len(raw) <= BOOT_BYTES + 1)
    remote = shlex.join(["python3", "-IB", "-c", BOOT, digest(raw), role])
    return parse_frame(command([*SSH, alias, remote], raw, deadline=deadline, limit=FRAME_BYTES + 1))


def read_phase(path, expected_sha, mode, source_sha, selection_sha, scope, selection):
    require(type(expected_sha) is str and SHA.fullmatch(expected_sha))
    raw = read_regular(path, FRAME_BYTES + 1, private=True)
    require(digest(raw) == expected_sha)
    phase = parse_frame(raw)
    require(exact(phase, PHASE_FIELDS) and type(phase["schemaVersion"]) is int and phase["schemaVersion"] == 1
            and phase["purpose"] == PURPOSE and phase["mode"] == mode
            and phase["sourceSha256"] == source_sha and phase["selectionSha256"] == selection_sha
            and phase["scopeSha256"] == selection["scopeSha256"]
            and phase["complete"] is (mode == "apply"))
    for key in ("runtimeSha256", "nodeRuntimeSha256", "ownerSha256", "witnessSha256", "freshRestorationSha256"):
        require(type(phase[key]) is str and SHA.fullmatch(phase[key]))
    validate_plan(phase["plan"], scope, selection["scopeSha256"])
    validate_restoration(phase["restoration"], selection, scope, fresh=False)
    require(exact(phase["counters"], "duplicateFiles duplicateBytes removedBytesThisRun readerWitnesses")
            and all(type(value) is int for value in phase["counters"].values())
            and phase["counters"]["duplicateFiles"] == phase["plan"]["duplicateCount"]
            and phase["counters"]["duplicateBytes"] == phase["plan"]["duplicateBytes"]
            and phase["counters"]["removedBytesThisRun"] == (phase["plan"]["duplicateBytes"] if mode == "apply" else 0)
            and 1 <= phase["counters"]["readerWitnesses"] <= 2
            and type(phase["createdAt"]) is str
            and re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", phase["createdAt"]))
    created = datetime.fromisoformat(phase["createdAt"].replace("Z", "+00:00")).timestamp()
    restored = datetime.fromisoformat(phase["restoration"]["restoredAt"].replace("Z", "+00:00")).timestamp()
    require(restored <= created <= time.time())
    if mode == "proof":
        require(phase["freshRestorationSha256"] == digest(canonical(phase["restoration"])))
    return phase


def output_path(path):
    path = Path(path).absolute()
    parent = path.parent
    require(parent.resolve(strict=True) == parent and parent.is_dir())
    identity = parent.stat()
    require(identity.st_uid == os.geteuid() and stat.S_IMODE(identity.st_mode) == 0o700 and not path.exists() and not path.is_symlink())
    return path, identity


def write_phase(path, phase):
    path, identity = output_path(path)
    parent = path.parent
    raw = canonical(phase) + b"\n"
    require(len(raw) <= FRAME_BYTES + 1)
    # A same-directory exclusive link publishes a complete file without replacing
    # an earlier receipt. Keep the directory pinned through publication and
    # rollback: a failed directory sync must remove only our new receipt inode.
    directory = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    created = None
    try:
        require(os.path.samestat(identity, os.fstat(directory)))
        with tempfile.NamedTemporaryFile(dir=parent, prefix=".held-phase-", delete=False) as stream:
            temporary = Path(stream.name)
            try:
                # Keep the inode open through the final sync and any rollback;
                # a replaced pathname must never match a reused inode number.
                created = os.dup(stream.fileno())
                written = stream.write(raw)
                require(type(written) is int and written == len(raw))
                stream.flush(); os.fsync(stream.fileno())
                require(os.path.samestat(identity, parent.stat())
                        and os.path.samestat(os.fstat(created), os.stat(temporary.name, dir_fd=directory, follow_symlinks=False)))
                os.link(temporary.name, path.name, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False)
            finally:
                try:
                    os.unlink(temporary.name, dir_fd=directory)
                except FileNotFoundError:
                    pass
        os.fsync(directory)
    except BaseException:
        if created is not None:
            try:
                current = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
            except FileNotFoundError:
                pass
            else:
                if os.path.samestat(os.fstat(created), current):
                    os.unlink(path.name, dir_fd=directory)
                    os.fsync(directory)
        raise
    finally:
        try:
            if created is not None:
                os.close(created)
        finally:
            os.close(directory)
    return digest(raw)


class PrivateArgumentParser(argparse.ArgumentParser):
    def error(self, _message):
        self.exit(2, REFUSAL + "\n")


def parser():
    root = PrivateArgumentParser(prog="hz-held-maintenance", description=__doc__)
    actions = root.add_subparsers(dest="mode", required=True)
    for mode in ("proof", "intent", "apply", "verify"):
        action = actions.add_parser(mode)
        action.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[2])
        action.add_argument("--source-revision", required=True)
        action.add_argument("--scope-file", type=Path, required=True)
        action.add_argument("--scope-sha256", required=True)
        action.add_argument("--expected-instance-id", required=True)
        action.add_argument("--expected-solver-id", required=True)
        action.add_argument("--expected-engine-job-id", required=True)
        action.add_argument("--archive-generation", required=True)
        action.add_argument("--proof-generation", required=True)
        action.add_argument("--receipt-sha256", required=True)
        action.add_argument("--hub-host", default="airfoils.pro")
        action.add_argument("--hz-host", default="hz-solver2")
        action.add_argument("--output", type=Path, required=True)
        for predecessor in (("proof",) if mode == "intent" else ("proof", "intent") if mode == "apply" else ("proof", "intent", "apply") if mode == "verify" else ()):
            action.add_argument("--" + predecessor + "-receipt", type=Path, required=True)
            action.add_argument("--" + predecessor + "-sha256", required=True)
    return root


def execute(args):
    deadline = Deadline()
    output_path(args.output)  # Refuse an unusable receipt destination before remote work.
    require(ALIAS.fullmatch(args.hub_host) and ALIAS.fullmatch(args.hz_host) and args.hub_host != args.hz_host
            and SHA.fullmatch(args.receipt_sha256))
    selection = {"scopeSha256": args.scope_sha256, "instanceId": args.expected_instance_id,
                 "solverId": args.expected_solver_id, "engineJobId": args.expected_engine_job_id,
                 "archiveGeneration": generation(args.archive_generation), "proofGeneration": generation(args.proof_generation),
                 "receiptSha256": args.receipt_sha256, "hubHost": args.hub_host, "hzHost": args.hz_host}
    scope = validate_scope(read_regular(args.scope_file, 64 * 1024 + 1, private=True), args.scope_sha256,
                           args.expected_instance_id, args.expected_solver_id, args.expected_engine_job_id)
    package = source_package(args.repo, args.source_revision, deadline)
    source_sha, selection_sha = validate_sources(package), digest(canonical(selection))
    predecessors, prior = {}, None
    original = None
    for name in ("proof", "intent", "apply"):
        path = getattr(args, name + "_receipt", None)
        if path is None:
            continue
        expected = getattr(args, name + "_sha256")
        phase = read_phase(path, expected, name, source_sha, selection_sha, scope, selection)
        require(phase["sourceRevision"] == args.source_revision and phase["predecessors"] == predecessors)
        if prior is not None:
            require(all(phase[key] == prior[key] for key in ("restoration", "plan", "ownerSha256", "runtimeSha256", "nodeRuntimeSha256")))
        original = phase["restoration"] if original is None else original
        predecessors[name], prior = expected, phase
    if original is not None:
        validate_restoration(original, selection, scope, fresh=args.mode != "verify")
    packet = {**package, "selection": selection, "scope": scope, "mode": args.mode, "prior": prior, "deadlineAt": deadline.end_at}
    restored = run_remote(packet, "hub", args.hub_host, deadline)
    require(exact(restored, "type receipt") and restored["type"] == "held-restoration-v1")
    fresh = validate_restoration(restored["receipt"], selection, scope)
    original = fresh if original is None else original
    validate_restoration(original, selection, scope, fresh=args.mode != "verify")
    require(all(original[key] == fresh[key] for key in RESTORE_FIELDS.split() if key != "restoredAt")
            and original["restoredAt"] <= fresh["restoredAt"])
    packet.update(freshReceipt=fresh, pinnedRestoration=original)
    answer = run_remote(packet, "hz", args.hz_host, deadline)
    require(exact(answer, "type runtimeSha256 result") and answer["type"] == "held-phase-v1"
            and type(answer["runtimeSha256"]) is str and SHA.fullmatch(answer["runtimeSha256"]))
    result = answer["result"]
    validate_result(result, args.mode, scope, selection)
    if prior is not None:
        require(answer["runtimeSha256"] == prior["runtimeSha256"]
                and all(result[key] == prior[key] for key in ("plan", "ownerSha256", "nodeRuntimeSha256")))
    phase = {"schemaVersion": 1, "purpose": PURPOSE, "mode": args.mode, "sourceRevision": args.source_revision,
             "sourceSha256": source_sha, "selectionSha256": selection_sha, "scopeSha256": args.scope_sha256,
             "predecessors": predecessors, "runtimeSha256": answer["runtimeSha256"], "nodeRuntimeSha256": result["nodeRuntimeSha256"],
             "restoration": original, "freshRestorationSha256": digest(canonical(fresh)), "plan": result["plan"],
             "ownerSha256": result["ownerSha256"], "complete": result["complete"], "witnessSha256": result["witnessSha256"],
             "counters": {"duplicateFiles": result["plan"]["duplicateCount"], "duplicateBytes": result["plan"]["duplicateBytes"],
                          "removedBytesThisRun": result["plan"]["duplicateBytes"] if args.mode == "apply" else 0,
                          "readerWitnesses": result["readerWitnesses"]},
             "createdAt": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")}
    require(result["complete"] is (args.mode in ("apply", "verify")))
    deadline.remaining()
    receipt_sha = write_phase(args.output, phase)
    return {"schemaVersion": 1, "purpose": PURPOSE, "mode": args.mode,
            "status": {"proof": "proved", "intent": "intent-recorded", "apply": "applied", "verify": "verified"}[args.mode],
            "scopeSha256": args.scope_sha256, "planSha256": result["plan"]["planSha256"], "ownerSha256": result["ownerSha256"],
            "phaseSha256": receipt_sha, "runtimeSha256": answer["runtimeSha256"], "counters": phase["counters"]}


def _deadline_signal(_number, _frame):
    raise HeldOperatorRefused(REFUSAL)


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        signal.signal(signal.SIGALRM, _deadline_signal)
        signal.alarm(TOTAL_SECONDS)
        result = execute(args)
        print(canonical(result).decode("ascii"), flush=True)
        return 0
    except BaseException:
        print(REFUSAL, file=sys.stderr)
        return 1
    finally:
        signal.alarm(0)


if __name__ == "__main__":
    raise SystemExit(main())
