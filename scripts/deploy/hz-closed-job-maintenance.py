#!/usr/bin/env python3
"""Run the versioned closed-job storage proof on HZ through existing operator SSH and docker exec."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import re
import secrets
import shlex
import signal
import stat
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = "hz-solver2"
RUNTIME_BASE = "a42f6d62477de2925dd3ed6a359557df516bc137"
DEPLOY_LOCK = "/tmp/airfoils-pro-deploy.lock"
FRAME = 2 * 1024**2
FILES = {
    "host": "scripts/deploy/hz-closed-job-maintenance.py",
    "node": "scripts/deploy/hz-closed-job-node.mjs",
    "engine": "scripts/deploy/hz-closed-job-engine.py",
    "sql": "apps/sweeper/src/closed-progressive-retention.ts",
    "native": "src/airfoilfoam/closed_progressive_retention.py",
}
TERMINAL_RANK_FILES = {"terminalRanksNative": "scripts/deploy/hz_terminal_rank_scratch.py"}
MEDIA_READERS = ("apps/api/src/media-store.ts", "apps/api/src/routes.ts", "apps/api/src/services/sim.ts")
HISTORICAL_NODE_READERS = ("apps/api/src/historical-worker-restore.ts", "apps/api/src/historical-raw-archive.ts",
                          "apps/api/src/media-store.ts", "packages/db/src/registered-worker-archive-owner.ts",
                          "packages/core/src/registered-archive-read.ts")
HISTORICAL_GATEWAY_MODULES = {"api.main": "src/airfoilfoam/api/main.py",
                              "historical_raw_restore": "src/airfoilfoam/historical_raw_restore.py"}
ENGINE_MODULES = ("retention", "evidence_store", "evidence_runtime", "config", "jobs", "tasks", "force_coefficient_files")
WITNESS_REVISION = "0539952782d6f631a5e19961ae31bac03ca5d017"
WITNESS_MODULES = ("retention", "evidence_store", "evidence_runtime", "config", "jobs", "tasks")
STANDALONE_MODULES = ("processor_file_restore", "working_file_restore", "config", "force_coefficient_files",
                      "automatic_retention", "closed_progressive_retention", "working_file_recovery", "evidence_runtime",
                      "retention", "processor_file_probe", "evidence_store", "processor_file_inventory",
                      "processor_file_recovery", "__init__")
STANDALONE_PYTHON = "/opt/airfoilfoam-retention/bin/python"
STANDALONE_BUILDS = ("docker/Dockerfile.node", "docker/requirements.lock")
STANDALONE_DEPENDENCIES = ("annotated-types", "google-crc32c", "pydantic", "pydantic-core", "pydantic-settings",
                           "python-dotenv", "typing-extensions", "typing-inspection", "zstandard")
NODE_CANDIDATE_FILES = ("apps/sweeper/src/registered-retention-owner.ts",
                        "packages/db/src/progressive-checkpoint-authority.ts")
NODE_FILES = ("apps/sweeper/src/progressive-archive-reclaim.ts", "apps/sweeper/src/config.ts",
              "packages/core/src/remote-hub-url.ts", "packages/db/src/progressive-evidence-custody.ts",
              "packages/db/src/client.ts", "apps/sweeper/src/retention.ts", "pnpm-lock.yaml", "package.json",
              "packages/db/package.json", "packages/core/package.json", "packages/engine-client/package.json", "apps/sweeper/package.json",
              *NODE_CANDIDATE_FILES)
SHA = re.compile(r"[0-9a-f]{64}")
UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
SSH = ("ssh", "-T", "-C", "-oBatchMode=yes", "-oForwardAgent=no", "-oClearAllForwardings=yes",
       "-oStrictHostKeyChecking=yes", "-oConnectTimeout=10", "-oServerAliveInterval=15", "-oServerAliveCountMax=3")
BOOT = """import hashlib,json,sys
data=sys.stdin.buffer.read(2097153)
if len(data)>2097152 or hashlib.sha256(data).hexdigest()!=sys.argv[1]:raise SystemExit("maintenance package mismatch")
package=json.loads(data)
scope={"__name__":"_hz_operator"}
exec(compile(package["sources"]["host"],"<versioned operator>","exec"),scope)
scope["host_main"](package)
"""
INSPECT = ('{{.Id}}|{{.Image}}|{{.State.Running}}|{{.State.StartedAt}}|'
           '{{index .Config.Labels "com.docker.compose.project"}}|{{index .Config.Labels "com.docker.compose.service"}}|'
           '{{range .Mounts}}{{if eq .Destination "/data/airfoilfoam"}}{{.Type}}|{{.Name}}|{{.RW}}{{end}}{{end}}')
WORKER_PROBE = """import hashlib,importlib.util,importlib.metadata,json,os,stat,sys
from pathlib import Path
from airfoilfoam.config import get_settings
req=json.load(sys.stdin)
if "witnessRevision" in req:
 if req["witnessRevision"]!="0539952782d6f631a5e19961ae31bac03ca5d017" or set(req["engineHashes"])!={"retention","evidence_store","evidence_runtime","config","jobs","tasks"}:raise SystemExit("legacy witness identity differs")
 if importlib.util.find_spec("airfoilfoam.force_coefficient_files") is not None:raise SystemExit("legacy witness has a force coefficient parser")
for name,sha in req["engineHashes"].items():
 spec=importlib.util.find_spec("airfoilfoam."+name)
 if spec is None or not spec.origin:raise SystemExit("worker retention module missing: "+name)
 p=Path(spec.origin)
 if hashlib.sha256(p.read_bytes()).hexdigest()!=sha:raise SystemExit("worker retention source mismatch: "+name)
s=get_settings()
job=s.job_dir(req["id"])
if job.resolve()!=job or job.parent!=s.data_dir/"jobs" or str(s.data_dir)!="/data/airfoilfoam":raise SystemExit("worker job root mismatch")
packages={}
for name in ("zstandard","google-crc32c","pydantic","pydantic-settings"):
 d=importlib.metadata.distribution(name);record=d.read_text("RECORD")
 if not record:raise SystemExit("installed engine wheel identity unavailable: "+name)
 packages[name]=[d.version,hashlib.sha256(record.encode()).hexdigest()]
binary=hashlib.sha256(Path(sys.executable).read_bytes()).hexdigest()
out={"pythonPackages":hashlib.sha256(json.dumps([sys.version,binary,packages],sort_keys=True).encode()).hexdigest()}
if "witnessRevision" in req:
 out.update(witnessRevision=req["witnessRevision"],engineHashes=req["engineHashes"],absentModules=["force_coefficient_files"],dataDir=str(s.data_dir))
for key,p,kind in [("jobsInode",job.parent,stat.S_ISDIR),("jobInode",job,stat.S_ISDIR),("lockInode",job/".execute.lock",stat.S_ISREG)]:
 try:st=p.lstat()
 except FileNotFoundError:
  print(json.dumps({"refused":"job directory or execution lock is absent"}));sys.exit(0)
 if not kind(st.st_mode):
  print(json.dumps({"refused":"worker lock path has unexpected type"}));sys.exit(0)
 out[key]=[st.st_dev,st.st_ino]
print(json.dumps(out))
"""


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def encoded(obj):
    return json.dumps(obj, separators=(",", ":"), sort_keys=True).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def selection(mode, job, plan):
    require(isinstance(job, str) and UUID.fullmatch(job), "invalid stable job UUID")
    require(mode in ("proof", "verify", "reclaim") and (plan is None and mode == "proof" or
            isinstance(plan, str) and SHA.fullmatch(plan)), "reclaim requires the expected plan SHA-256")
    return {"id": job, "plan": plan, "mode": mode}


def command(argv, data=None, timeout=30):
    result = subprocess.run(argv, input=data, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    if result.returncode:
        # Never emit a packet, credential, or command line in a receipt.
        raise RuntimeError(f"{argv[0]} failed ({result.returncode}): " +
                           result.stderr.decode(errors="replace").strip().split("\n")[-1][:300])
    return result.stdout


def containers(include_media=False):
    found = {}
    services = ("sweeper", "api", "worker", "node-api") if include_media else ("sweeper", "api", "worker")
    for service in services:
        row = command(["docker", "inspect", "--format", INSPECT, f"{ROOT}-{service}-1"]).decode().strip().split("|")
        require(len(row) == 9 and SHA.fullmatch(row[0]) and row[2] == "true" and row[4:9] ==
                [ROOT, service, "volume", ROOT + "_results", "false" if service == "node-api" else "true"],
                f"{service} container/volume identity differs")
        found[service] = {"id": row[0], "image": row[1], "startedAt": row[3]}
    return found


def validate_sources(package):
    startup_only = package.get("startupOnly") is True
    require("startupOnly" not in package or startup_only, "invalid startup-only source selection")
    require(not startup_only or "standaloneRuntime" in package and
            "terminalRanks" not in package and "postCloseRanks" not in package,
            "startup-only requires the separate standalone sibling runtime")
    terminal_ranks = package.get("terminalRanks") is True
    post_close_ranks = package.get("postCloseRanks") is True
    require("terminalRanks" not in package or terminal_ranks, "invalid terminal-rank source selection")
    require("postCloseRanks" not in package or post_close_ranks, "invalid post-close-rank source selection")
    require(not (terminal_ranks and post_close_ranks), "terminal and post-close rank sources cannot be combined")
    require(not (terminal_ranks or post_close_ranks) or "standaloneRuntime" in package,
            "rank scratch requires the standalone sibling runtime")
    hashes = {k: digest(v.encode()) for k, v in package["sources"].items()}
    require(set(hashes) == set(FILES) | (set(TERMINAL_RANK_FILES) if terminal_ranks or post_close_ranks else set()) and
            hashes == package["hashes"], "helper files differ")
    require(set(package["nodeHashes"]) == set(NODE_FILES) and set(package["engineHashes"]) == set(ENGINE_MODULES),
            "incomplete runtime dependency identity")
    require(set(package["mediaReaderHashes"]) == set(MEDIA_READERS) and
            all(SHA.fullmatch(h) for h in package["mediaReaderHashes"].values()), "incomplete media reader identity")
    require(set(package["historicalNodeHashes"]) == set(HISTORICAL_NODE_READERS) and
            set(package["historicalGatewayHashes"]) == set(HISTORICAL_GATEWAY_MODULES) and
            all(SHA.fullmatch(h) for h in (*package["historicalNodeHashes"].values(),
                                           *package["historicalGatewayHashes"].values())), "incomplete historical reader identity")
    identity = {"helpers": hashes, "engine": package["engineHashes"], "node": package["nodeHashes"],
                           "mediaReaders": package["mediaReaderHashes"], "historicalNode": package["historicalNodeHashes"],
                           "historicalGateway": package["historicalGatewayHashes"]}
    if terminal_ranks:
        identity["terminalRanks"] = True
    if post_close_ranks:
        identity["postCloseRanks"] = True
    if startup_only:
        identity["startupOnly"] = True
    if "standaloneRuntime" in package:
        runtime = package["standaloneRuntime"]
        require(isinstance(runtime, dict) and set(runtime) == {"witnessRevision", "witnessHashes", "moduleHashes",
                "buildHashes", "dependencyVersions", "python"} and runtime["witnessRevision"] == WITNESS_REVISION and
                runtime["python"] == STANDALONE_PYTHON and set(runtime["witnessHashes"]) == set(WITNESS_MODULES) and
                set(runtime["moduleHashes"]) == set(STANDALONE_MODULES) and set(runtime["buildHashes"]) == set(STANDALONE_BUILDS) and
                set(runtime["dependencyVersions"]) == set(STANDALONE_DEPENDENCIES) and
                all(isinstance(v, str) and v for v in runtime["dependencyVersions"].values()) and
                all(isinstance(h, str) and SHA.fullmatch(h) for group in ("witnessHashes", "moduleHashes", "buildHashes")
                    for h in runtime[group].values()), "incomplete standalone runtime identity")
        identity["standaloneRuntime"] = runtime
    return digest(encoded(identity))


def standalone_selection(target):
    if "standaloneSibling" not in target:
        return False
    name = target.get("preserveSolver")
    require(target["standaloneSibling"] is True and target.get("mode") in ("proof", "reclaim", "verify") and
            target.get("keepMedia") is True and not target.get("historicalRaw") and
            isinstance(name, str) and re.fullmatch(r"cases/[A-Za-z0-9_.-]+/transient_a[0-9]+", name) and
            not any(part in (".", "..") for part in name.split("/")),
            "standalone sibling requires one named keep-media preserved-solver operation")
    return True


def terminal_rank_selection(target):
    if "terminalRanks" not in target:
        return False
    require(target["terminalRanks"] is True and standalone_selection(target) and
            isinstance(target.get("id"), str) and UUID.fullmatch(target["id"]) and
            target.get("linkedContinuation") is None and not target.get("historicalRaw") and "startupOnly" not in target,
            "terminal ranks require one named standalone keep-media preserved-solver operation without continuation links")
    return True


def post_close_rank_selection(target):
    if "postCloseRanks" not in target:
        require("ordinaryPlan" not in target, "post-close ordinary-plan binding differs")
        return False
    require(target["postCloseRanks"] is True and "terminalRanks" not in target and "startupOnly" not in target and
            "standaloneSibling" not in target and target.get("mode") in ("proof", "reclaim", "verify") and
            target.get("keepMedia") is True and isinstance(target.get("id"), str) and
            UUID.fullmatch(target["id"]) and isinstance(target.get("ordinaryPlan"), str) and
            SHA.fullmatch(target["ordinaryPlan"]) and
            not any(key in target for key in ("preserveSolver", "linkedContinuation", "historicalRaw",
                                              "terminalStop", "expectedTerminalStop", "autoselection", "autoSelection", "autoSelect",
                                              "automatic", "registerCompletedRead")),
            "post-close ranks require one named keep-media ordinary-plan operation")
    return True


def startup_selection(target):
    if "startupOnly" not in target:
        return False
    require(target["startupOnly"] is True and standalone_selection(target) and
            isinstance(target.get("id"), str) and UUID.fullmatch(target["id"]) and
            "terminalRanks" not in target and "postCloseRanks" not in target and "ordinaryPlan" not in target and
            target.get("linkedContinuation") is None and
            not target.get("automatic"),
            "startup-only requires one named standalone keep-media sibling operation without continuation links")
    selection(target["mode"], target["id"], target.get("plan"))
    return True


def check_startup_scope(value, startup_only):
    require(isinstance(value, dict) and (value.get("startupOnly") is True) == startup_only and
            (startup_only or "startupOnly" not in value), "startup-only proof or receipt belongs to another scope")


def standalone_probes(package, pinned, job):
    runtime = package["standaloneRuntime"]
    probes = {}
    for service, key in (("worker", "worker"), ("api", "gateway")):
        probes[key] = json.loads(command(["docker", "exec", "-i", pinned[service], "python", "-IB", "-c", WORKER_PROBE],
            encoded({"id": job, "engineHashes": runtime["witnessHashes"], "witnessRevision": runtime["witnessRevision"]})))
    probes["sweeper"] = json.loads(command(["docker", "exec", "-i", pinned["sweeper"], STANDALONE_PYTHON, "-IB", "-c",
        package["sources"]["engine"]], encoded({"probeOnly": True, "id": job, "standaloneRuntime": runtime})))
    for probe in probes.values():
        require("refused" not in probe, str(probe.get("refused", "standalone runtime refused")))
        require(all(probe[k] == probes["worker"][k] for k in ("jobsInode", "jobInode", "lockInode")),
                "worker, gateway and standalone sweeper execution paths differ")
    return probes


def send_frame(pipe, value):
    frame = encoded(value)
    require(len(frame) <= FRAME, "oversized maintenance frame")
    pipe.write(frame + b"\n")
    pipe.flush()


def host_job(package):
    target = package["target"]
    scope = selection(target["mode"], target["id"], target["plan"])
    startup_only = startup_selection(target)
    check_startup_scope(package, startup_only)
    post_close_ranks = post_close_rank_selection(target)
    standalone = standalone_selection(target) or post_close_ranks
    terminal_ranks = terminal_rank_selection(target)
    require(not (terminal_ranks and post_close_ranks), "terminal and post-close rank scopes cannot be combined")
    require(standalone == ("standaloneRuntime" in package), "standalone and gateway runtime profiles cannot be mixed")
    require(terminal_ranks == (package.get("terminalRanks") is True) and
            post_close_ranks == (package.get("postCloseRanks") is True), "rank source and operation differ")
    scope.update(helper=validate_sources(package), nonce=secrets.token_hex(32), expectedScience=target.get("science"),dependencies=target.get("dependencies"),nodePackages=target.get("nodePackages"))
    if startup_only:
        scope["startupOnly"] = True
    if terminal_ranks:
        scope.update(terminalRanks=True, terminalRanksNativeSha256=package["hashes"]["terminalRanksNative"])
    if post_close_ranks:
        scope.update(postCloseRanks=True, ordinaryPlan=target["ordinaryPlan"],
                     terminalRanksNativeSha256=package["hashes"]["terminalRanksNative"])
    if standalone:
        if not post_close_ranks:
            scope["standaloneSibling"] = True
        for key in ("dependencies", "nodePackages"):
            require(key not in target or isinstance(target[key], str) and SHA.fullmatch(target[key]),
                    "invalid pinned standalone dependency fingerprint")
        require("nativePackages" not in target or isinstance(target["nativePackages"], dict) and
                set(target["nativePackages"]) == {"worker", "gateway", "sweeper"} and
                all(isinstance(v, str) and SHA.fullmatch(v) for v in target["nativePackages"].values()),
                "invalid pinned standalone Python fingerprints")
    require(scope["expectedScience"] is None or SHA.fullmatch(scope["expectedScience"]), "invalid scientific source digest")
    if target.get("preserveSolver") is not None:
        name = target["preserveSolver"]
        require(isinstance(name,str) and re.fullmatch(r"cases/[A-Za-z0-9_.-]+/transient_a[0-9]+",name) and
                not any(part in (".","..") for part in name.split("/")) and target.get("keepMedia") is True and
                not target.get("historicalRaw"), "invalid signed sibling preservation scope")
        scope["preserveSolver"] = name
        if "terminalStop" in target:
            pinned = target["terminalStop"]
            require(pinned is None or (isinstance(pinned,str) and SHA.fullmatch(pinned)), "invalid terminal owner fingerprint")
            scope["expectedTerminalStop"] = pinned
    if target.get("linkedContinuation") is not None:
        value=target["linkedContinuation"]
        require(scope.get("preserveSolver") and isinstance(value,str) and len(value.split("/"))==2 and
                UUID.fullmatch(value.split("/")[0]) and value.split("/")[0]!=scope["id"] and
                re.fullmatch(r"[A-Za-z0-9_.-]+",value.split("/")[1]) and value.split("/")[1] not in (".",".."),
                "invalid closed continuation scope")
        scope["linkedContinuation"]=value
    if target.get("historicalRaw"):
        require(target["historicalRaw"] is True,"invalid historical source mode")
        scope["historicalRaw"] = True
    if target.get("keepMedia"):
        require(target["keepMedia"] is True, "invalid keep-media selection")
        scope["keepMedia"] = True
        scope["expectedMedia"] = target.get("media")
        require(scope["expectedMedia"] is None or SHA.fullmatch(scope["expectedMedia"]), "invalid media proof digest")
        require(scope["mode"] != "reclaim" or scope["expectedMedia"] is not None, "keep-media removal needs the served-media proof")
    lock_fd = os.open(DEPLOY_LOCK, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(lock_fd, "rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        deploy_identity=[os.fstat(lock_fd).st_dev,os.fstat(lock_fd).st_ino]
        require(stat.S_ISREG(os.fstat(lock_fd).st_mode) and os.path.samestat(os.fstat(lock_fd), os.stat(DEPLOY_LOCK)),
                "deployment lock identity changed")
        keep_media = scope.get("keepMedia") is True
        historical = scope.get("historicalRaw") is True
        if historical and scope["mode"] == "reclaim":
            # The gateway may be returning to its previous image until its reader
            # proof and exact control-plane restoration have both completed.
            state = Path("/opt/airfoils-pro/state/.env.deploy")
            flags = {key: value.strip().strip("\"'") for line in state.read_text().splitlines()
                     if "=" in line for key, value in [line.split("=", 1)]
                     if key in {"REMOTE_SOLVER2606_DRAIN_KIND", "REMOTE_SOLVER2606_DRAIN_PENDING"}}
            require(flags.get("REMOTE_SOLVER2606_DRAIN_KIND") != "historical-raw-gateway" or
                    flags.get("REMOTE_SOLVER2606_DRAIN_PENDING") != "1", "file gateway cutover or recovery is pending")
        include_node = keep_media or historical
        topology = containers(include_node)
        if historical:
            rows = command(["docker", "exec", "-w", "/app", topology["node-api"]["id"],
                            "sha256sum", *HISTORICAL_NODE_READERS]).decode().splitlines()
            actual = {name: sha for sha, name in (row.split(None, 1) for row in rows)}
            require(actual == package["historicalNodeHashes"], "installed closed-owner Node reader differs")
        if keep_media:
            rows = command(["docker", "exec", "-w", "/app", topology["node-api"]["id"], "sha256sum", *MEDIA_READERS]).decode().splitlines()
            actual = {name: sha for sha, name in (row.split(None, 1) for row in rows)}
            require(actual == package["mediaReaderHashes"], "installed media read or public point module differs")
        images={s:v["image"] for s,v in topology.items()}
        if target.get("images") and target["images"]!=images:
            return {"status":"runtime-changed","observedImages":images,"job":scope["id"]}
        pinned = {s: v["id"] for s, v in topology.items()}
        if standalone:
            probes = standalone_probes(package, pinned, scope["id"])
            observed = {k: probes["worker"][k] for k in ("jobsInode", "jobInode", "lockInode")}
            native_packages = {key: probe["pythonPackages"] for key, probe in probes.items()}
        else:
            observed = json.loads(command(["docker", "exec", "-i", pinned["worker"], "python", "-IB", "-c", WORKER_PROBE],
                                      encoded({"id": scope["id"], "engineHashes": package["engineHashes"]})))
            if "refused" in observed:
                return {"status": "refused", "job": scope["id"], "reason": observed["refused"]}
            gateway_hashes = dict(package["engineHashes"])
            if historical:
                gateway_hashes.update(package["historicalGatewayHashes"])
            api_observed=json.loads(command(["docker","exec","-i",pinned["api"],"python","-IB","-c",WORKER_PROBE],
                                 encoded({"id":scope["id"],"engineHashes":gateway_hashes})))
            if "refused" in api_observed:
                return {"status":"refused","job":scope["id"],"reason":api_observed["refused"]}
            require(all(observed[k]==api_observed[k] for k in ("jobsInode","jobInode","lockInode")),"worker and gateway execution paths differ")
            native_packages={"worker":observed.pop("pythonPackages"),"gateway":api_observed["pythonPackages"]}
        require(not target.get("nativePackages") or target["nativePackages"]==native_packages,"installed Python dependency fingerprint changed")
        scope.update(observed)
        marker = json.loads(Path("/opt/airfoils-pro/app/.deployment-source.json").read_bytes())
        require(re.fullmatch("[0-9a-f]{40}", marker["sourceRevision"]), "invalid deployed revision")
        if standalone:
            binding = {"sources": package["standaloneRuntime"], "sourceRevision": package["revision"],
                       "deployedRevision": marker["sourceRevision"], "containers": topology,
                       "deployLockInode": deploy_identity, "probes": probes}
            scope["standaloneRuntime"] = binding
            scope["standaloneRuntimeSha256"] = digest(encoded(binding))
            scope["sourceHelper"] = scope["helper"]
            helper_binding = {"sourceHelper": scope["sourceHelper"], "standaloneSibling": True,
                              "standaloneRuntimeSha256": scope["standaloneRuntimeSha256"]}
            if startup_only:
                helper_binding["startupOnly"] = True
            if terminal_ranks:
                helper_binding.update(terminalRanks=True, terminalRanksNativeSha256=scope["terminalRanksNativeSha256"])
            elif post_close_ranks:
                helper_binding.update(postCloseRanks=True, ordinaryPlan=scope["ordinaryPlan"],
                                      terminalRanksNativeSha256=scope["terminalRanksNativeSha256"])
            scope["helper"] = digest(encoded(helper_binding))
            require("standaloneRuntime" not in target or target["standaloneRuntime"] == binding,
                    "standalone runtime changed since the pinned proof")
            require("standaloneRuntimeSha256" not in target or target["standaloneRuntimeSha256"] == scope["standaloneRuntimeSha256"],
                    "standalone runtime fingerprint changed since the pinned proof")
            require(scope["mode"] != "reclaim" or all(k in target for k in
                    ("proof", "standaloneRuntime", "standaloneRuntimeSha256", "nativePackages", "dependencies", "nodePackages")),
                    "standalone removal requires its complete pinned proof")
        if "proof" in target:
            earlier=target["proof"]
            check_startup_scope(earlier, startup_only)
            require(earlier["helper"]==scope["helper"] and earlier["containers"]==topology and earlier["deployLockInode"]==deploy_identity and
                    all(earlier[k]==scope[k] for k in ("lockInode","jobInode","jobsInode")),
                    "runtime or lock changed since the pinned proof; re-prove this job")
        node_argv = ["docker", "exec", "-i", "-w", "/app", "-e", "TSX_DISABLE_CACHE=1", "-e", "NODE_DISABLE_COMPILE_CACHE=1",
                     pinned["sweeper"], "node", "--import", "tsx", "--input-type=module", "-e", package["sources"]["node"]]
        # stdout contains signed engine frames. Only the final safe receipt is returned over SSH.
        with subprocess.Popen(node_argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
            try:
                send_frame(proc.stdin, {"scope": scope, "nodeHashes": package["nodeHashes"], "sql": package["sources"]["sql"],
                                        "sqlSha": package["hashes"]["sql"]})
                count = 0
                preview_calls = 2 if terminal_ranks or post_close_ranks else 1
                allowed_calls = preview_calls + (scope["mode"] == "reclaim")
                while True:
                    line = proc.stdout.readline(FRAME + 1)
                    require(line.endswith(b"\n") and len(line) <= FRAME, "lost or oversized maintenance peer frame")
                    msg = json.loads(line)
                    if msg["type"] in ("result", "refusal","fault"):
                        break
                    count += 1
                    require(msg["type"] == "engine" and msg["step"] == count and
                            count <= allowed_calls, "unexpected native call")
                    require(containers(include_node) == topology, "runtime changed during maintenance")
                    if standalone:
                        require(standalone_probes(package, pinned, scope["id"]) == probes,
                                "standalone runtime or lock changed during maintenance")
                    boot = {"scope": scope, "packet": msg["packet"], "native": package["sources"]["native"],
                            "nativeSha": package["hashes"]["native"]}
                    if terminal_ranks or post_close_ranks:
                        boot.update(terminalRanksNative=package["sources"]["terminalRanksNative"],
                                    terminalRanksNativeSha=scope["terminalRanksNativeSha256"])
                    if standalone:
                        boot["standaloneRuntime"] = package["standaloneRuntime"]
                    else:
                        boot["engineHashes"] = package["engineHashes"]
                    native_container = pinned["sweeper"] if standalone else pinned["api"]
                    native_python = STANDALONE_PYTHON if standalone else "python"
                    answer = command(["docker", "exec", "-i", native_container, native_python, "-IB", "-c", package["sources"]["engine"]],
                                     encoded(boot), timeout=15*60+30)
                    require(len(answer) <= FRAME, "oversized engine response")
                    send_frame(proc.stdin, json.loads(answer))
                proc.stdin.close()
                code = proc.wait(timeout=30)
                if msg["type"] == "fault":
                    raise RuntimeError(str(msg["reason"])[:400])
                if msg["type"] == "refusal":
                    return {"status": "refused", "reason": str(msg["reason"])[:400], "job": scope["id"]}
                receipt = msg["value"]
                check_startup_scope(receipt, startup_only)
                check_startup_scope(receipt.get("plan", {}) if receipt.get("status") != "already-settled" else receipt["record"], startup_only)
                require((receipt.get("terminalRanks") is True) == terminal_ranks and
                        (terminal_ranks or "terminalRanks" not in receipt) and
                        (receipt.get("postCloseRanks") is True) == post_close_ranks and
                        (post_close_ranks or "postCloseRanks" not in receipt), "rank receipt scope changed")
                if post_close_ranks:
                    require(receipt.get("ordinaryPlanSha256") == scope["ordinaryPlan"] and
                            "preservedSolver" not in receipt and "linkedContinuation" not in receipt,
                            "post-close receipt scope changed")
                require(receipt.get("preserveSolver") == scope.get("preserveSolver"), "unreported solver scope changed")
                require(receipt.get("linkedContinuation")==scope.get("linkedContinuation"),"linked continuation scope changed")
                if scope["mode"] in ("proof","verify"):
                    require(count == preview_calls and receipt["status"] == ("proved" if scope["mode"]=="proof" else "verified") and receipt["databaseReadOnly"] is True and
                            receipt["settled"] is False, "proof peer returned an invalid receipt")
                elif receipt["status"] == "already-settled":
                    require(count == 0 and receipt["record"]["planSha256"] == scope["plan"], "settled receipt changed")
                else:
                    require(receipt["status"] == "settled" and receipt["settled"] is True and
                            receipt["plan"]["plan"] == scope["plan"] and
                            count == preview_calls + (1 if post_close_ranks else bool(receipt["plan"]["files"])),
                            "apply peer returned an invalid receipt")
                require(code == 0 and containers(include_node) == topology, "runtime changed or receipt lost; repeat the same pinned plan")
                if standalone:
                    require(standalone_probes(package, pinned, scope["id"]) == probes,
                            "standalone runtime changed before the final receipt")
            finally:
                if proc.poll() is None:
                    proc.stdin.close()
                    try:
                        proc.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        proc.terminate()
        runtime_receipt = {"standaloneSibling": True, "standaloneRuntime": scope["standaloneRuntime"],
                           "standaloneRuntimeSha256": scope["standaloneRuntimeSha256"]} if standalone else {}
        return {"job": scope["id"], "helperRevision": package["revision"], "helperSha256": scope["helper"],
                "deployedRevision": marker["sourceRevision"], "deployLockInode":deploy_identity,"nativePackages":native_packages, "containers": topology, "jobsInode": scope["jobsInode"],
                "jobInode": scope["jobInode"], "lockInode": scope["lockInode"], **msg["value"], **runtime_receipt}


def host_main(package):
    try:
        signal.alarm(55*60)
        print(json.dumps(host_job(package)), flush=True)
    except Exception as exc:
        print("Closed job maintenance refused: " + str(exc)[:400], file=sys.stderr)
        raise SystemExit(1)
    finally:
        signal.alarm(0)


def source_package(repo, standalone_sibling=False, terminal_ranks=False, post_close_ranks=False, startup_only=False):
    require(type(standalone_sibling) is bool, "invalid standalone runtime selection")
    require(type(terminal_ranks) is bool and type(post_close_ranks) is bool and
            not (terminal_ranks and post_close_ranks) and
            (not (terminal_ranks or post_close_ranks) or standalone_sibling),
            "rank scratch requires the standalone sibling runtime")
    require(type(startup_only) is bool and
            (not startup_only or standalone_sibling and not terminal_ranks and not post_close_ranks),
            "startup-only requires its separate standalone sibling runtime")
    def git(*args):
        return command(["git", "-C", str(repo), *args])
    revision = git("rev-parse", "HEAD").decode().strip()
    def source(ref, path):
        return git("show", ref + ":" + path)
    files = {**FILES, **(TERMINAL_RANK_FILES if terminal_ranks or post_close_ranks else {})}
    sources = {k: source(revision, path).decode() for k, path in files.items()}
    require(Path(__file__).read_bytes() == sources["host"].encode(), "run the operator from its committed checkout")
    package = {"revision": revision, "sources": sources, "hashes": {k: digest(v.encode()) for k,v in sources.items()},
            "mediaReaderHashes": {p: digest(source(revision, p)) for p in MEDIA_READERS},
            "historicalNodeHashes": {p: digest(source(revision, p)) for p in HISTORICAL_NODE_READERS},
            "historicalGatewayHashes": {n: digest(source(revision, p)) for n,p in HISTORICAL_GATEWAY_MODULES.items()},
            "nodeHashes": {p: sorted({digest(source(ref, p)) for ref in
                                     ((revision,) if p in NODE_CANDIDATE_FILES else (RUNTIME_BASE, revision))})
                           for p in NODE_FILES},
            "engineHashes": {n: digest(source(revision, f"src/airfoilfoam/{n}.py")) for n in ENGINE_MODULES}}
    if terminal_ranks:
        package["terminalRanks"] = True
    if post_close_ranks:
        package["postCloseRanks"] = True
    if startup_only:
        package["startupOnly"] = True
    if standalone_sibling:
        builds = {p: source(revision, p) for p in STANDALONE_BUILDS}
        versions = dict(re.findall(r"(?m)^([a-z0-9-]+)==([^\s;\\]+)", builds["docker/requirements.lock"].decode()))
        package["standaloneRuntime"] = {"witnessRevision": WITNESS_REVISION,
            "witnessHashes": {n: digest(source(WITNESS_REVISION, f"src/airfoilfoam/{n}.py")) for n in WITNESS_MODULES},
            "moduleHashes": {n: digest(source(revision, f"src/airfoilfoam/{n}.py")) for n in STANDALONE_MODULES},
            "buildHashes": {p: digest(data) for p, data in builds.items()},
            "dependencyVersions": {n: versions[n] for n in STANDALONE_DEPENDENCIES}, "python": STANDALONE_PYTHON}
    return package


def run_remote(package, target):
    data = encoded({**package, "target": target})
    remote = shlex.join(["python3", "-IB", "-c", BOOT, digest(data)])
    return json.loads(command([*SSH, ROOT, remote], data, timeout=56*60))


def atomic_json(path, value):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".receipt-", delete=False) as f:
        tmp = Path(f.name)
        try:
            f.write(encoded(value) + b"\n")
            f.flush()
            os.fsync(f.fileno())
            os.replace(tmp, path)
            directory = os.open(path.parent, os.O_DIRECTORY | os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            tmp.unlink(missing_ok=True)


def read_json(path):
    return json.loads(path.read_bytes())


def terminal_stop_digest(receipt):
    original = receipt.get("registeredTerminalPromise")
    saved = receipt.get("registeredTerminalPromiseSha256")
    if original is None:
        require(saved is None, "missing original terminal witness")
        return None
    # df293e44 stored the complete registered witness before it also had its
    # own hash. These fixed ASCII keys have the same order in canonicalAnalysisJson.
    keys = {"baseUrl", "solverId", "promiseId", "executionId", "assignmentSignature",
            "localEnvelopeSha256", "stoppedReportSignature", "receivedSequence",
            "promiseState", "jobState", "engineState"}
    require(isinstance(original,dict) and set(original)==keys and
            type(original["receivedSequence"]) is int and 0<original["receivedSequence"]<=2**53-1 and
            all(isinstance(original[k],str) and original[k].isascii() for k in keys-{"receivedSequence"}),
            "invalid original terminal witness")
    actual = digest(encoded(original))
    require(saved is None or saved == actual, "terminal witness fingerprint differs from its original")
    return actual


def confirm_reclaim(package, target, effect, qualified=None):
    prior = effect.get("record", {})
    science = effect.get("scientificSha256") or prior.get("scientificSha256")
    require(isinstance(science, str) and SHA.fullmatch(science), "completed job lacks its pre-removal scientific signature")
    check = {**selection("verify", target["id"], target["plan"]), "science": science}
    startup_only = startup_selection(target)
    check_startup_scope(effect, startup_only)
    check_startup_scope(prior if effect.get("status") == "already-settled" else effect.get("plan", {}), startup_only)
    if startup_only:
        check["startupOnly"] = True
    terminal_ranks = terminal_rank_selection(target)
    post_close_ranks = post_close_rank_selection(target)
    standalone = standalone_selection(target) or post_close_ranks
    require(not (terminal_ranks and post_close_ranks), "terminal and post-close rank scopes cannot be combined")
    require((effect.get("terminalRanks") is True) == terminal_ranks and
            (terminal_ranks or "terminalRanks" not in effect), "result belongs to another terminal-rank scope")
    require((effect.get("postCloseRanks") is True) == post_close_ranks and
            (post_close_ranks or "postCloseRanks" not in effect), "result belongs to another post-close-rank scope")
    if terminal_ranks:
        check["terminalRanks"] = True
    if post_close_ranks:
        ordinary_plan = effect.get("ordinaryPlanSha256") or prior.get("ordinaryPlanSha256")
        require(ordinary_plan == target["ordinaryPlan"], "completed ordinary plan differs from its pinned proof")
        check.update(postCloseRanks=True, ordinaryPlan=target["ordinaryPlan"])
    require((effect.get("standaloneSibling") is True) == standalone, "result belongs to another native runtime mode")
    if standalone:
        binding = effect["standaloneRuntime"]
        binding_sha = effect["standaloneRuntimeSha256"]
        require(digest(encoded(binding)) == binding_sha and target.get("standaloneRuntime") == binding and
                target.get("standaloneRuntimeSha256") == binding_sha, "completed standalone runtime differs from its pinned proof")
        require(target.get("nativePackages") == effect.get("nativePackages") and
                target.get("dependencies") == effect.get("dependenciesSha256") and
                target.get("nodePackages") == effect.get("nodePackagesSha256"), "completed standalone dependencies changed")
        check.update(standaloneRuntime=binding, standaloneRuntimeSha256=binding_sha,
                     dependencies=effect["dependenciesSha256"], nodePackages=effect["nodePackagesSha256"],
                     nativePackages=effect["nativePackages"])
        if not post_close_ranks:
            check["standaloneSibling"] = True
    if target.get("historicalRaw"):
        require(effect.get("historicalRaw") is True, "result belongs to another custody mode")
        check["historicalRaw"] = True
    if target.get("preserveSolver"):
        check["preserveSolver"] = target["preserveSolver"]
        check["terminalStop"] = terminal_stop_digest(prior if effect.get("status")=="already-settled" else effect)
        if target.get("linkedContinuation"):
            check["linkedContinuation"] = target["linkedContinuation"]
    kept = effect.get("mediaSha256") or prior.get("mediaSha256")
    if target.get("keepMedia"):
        require(isinstance(kept, str) and SHA.fullmatch(kept), "completed keep-set lacks a served-media signature")
        check.update(keepMedia=True, media=kept)
    after = qualified(check) if qualified is not None else run_remote(package, {**check,
        "dependencies":effect.get("dependenciesSha256"), "nodePackages":effect.get("nodePackagesSha256"),
        "nativePackages":effect.get("nativePackages")})
    check_startup_scope(after, startup_only)
    check_startup_scope(after.get("plan", {}), startup_only)
    require(after["status"]=="verified" and after["databaseReadOnly"] is True and after["plan"].get("replayed") is True and
            after["scientificSha256"]==science and after["readbacks"] and after["points"],
            "post-operation point, native receipt or GCS verification refused: "+str(after.get("reason","missing proof"))[:300])
    require((after.get("standaloneSibling") is True) == standalone, "confirmation belongs to another native runtime mode")
    require((after.get("terminalRanks") is True) == terminal_ranks and
            (terminal_ranks or "terminalRanks" not in after), "confirmation belongs to another terminal-rank scope")
    require((after.get("postCloseRanks") is True) == post_close_ranks and
            (post_close_ranks or "postCloseRanks" not in after), "confirmation belongs to another post-close-rank scope")
    if terminal_ranks:
        require(after["plan"]["plan"] == target["plan"] and after["plan"].get("remainingFiles") == 0,
                "terminal-rank post-check did not prove the exact completed plan")
    if post_close_ranks:
        require(after.get("ordinaryPlanSha256") == target["ordinaryPlan"] and
                "terminalRanks" not in after and "preservedSolver" not in after and
                "linkedContinuation" not in after,
                "post-close post-check did not prove the exact ordinary plan")
    if standalone:
        require(after.get("standaloneRuntime") == binding and after.get("standaloneRuntimeSha256") == binding_sha and
                after.get("nativePackages") == effect.get("nativePackages") and
                after.get("dependenciesSha256") == effect.get("dependenciesSha256") and
                after.get("nodePackagesSha256") == effect.get("nodePackagesSha256"), "standalone confirmation runtime changed")
    if target.get("keepMedia"):
        require(after.get("mediaSha256")==kept, "media bytes, served links or legend changed after removal")
    if target.get("preserveSolver"):
        require(terminal_stop_digest(after) == check["terminalStop"],
                "post-removal terminal source differs from the saved owner")
        before = effect.get("plan", {}).get("preservedSolver") or prior.get("preservedSolver")
        require(before and before["directory"] == target["preserveSolver"] and after["plan"].get("preservedSolver") == before,
                "unreported working source changed after the sibling operation")
    if effect["status"]=="settled":
        identity = lambda rows: sorted((r.get("brokeredUploadId",""),r.get("historicalPointSignature",""),r["generation"],r["storedSha256"],r["storedByteSize"],
                                        json.dumps(r.get("verifiedMember"),sort_keys=True)) for r in rows)
        require(effect["points"]==after["points"] and identity(effect["readbacks"])==identity(after["readbacks"]),
                "scientific evidence or archived original changed after removal")
    return after


def totals_add(status, receipt):
    status["examined"]+=1
    if receipt["outcome"]=="deferred":
        status["deferred"]+=1
        return
    status["verified"]+=1
    after=receipt["after"]
    status["logicalBytes"]+=after["plan"]["bytes"]
    status["files"]+=after["plan"]["files"]
    allocation=receipt["effect"].get("allocation") or receipt["effect"].get("record",{}).get("allocation")
    if allocation is None:
        status["unmeasuredJobs"]+=1
    else:
        status["fileAllocatedBytes"]+=allocation["fileAllocatedBytes"]
        status["netAttributedAllocatedBytes"]+=allocation["netAttributedAllocatedBytes"]


def run_inventory(package, inventory, expected_sha, state, apply, runtime_proof):
    require("standaloneRuntime" not in package and not any(k in runtime_proof for k in
            ("standaloneSibling", "standaloneRuntime", "standaloneRuntimeSha256", "startupOnly", "terminalRanks", "postCloseRanks",
             "ordinaryPlan")) and "startupOnly" not in package and "terminalRanks" not in package and "postCloseRanks" not in package,
            "standalone sibling proofs cannot authorize an inventory")
    require(apply and state.is_absolute(), "inventory reclaim requires --apply and an absolute private state directory")
    data=inventory.read_bytes()
    require(digest(data)==expected_sha, "private inventory digest differs")
    targets=[selection("reclaim",row["id"],row["plan"]) for row in map(json.loads,data.splitlines())]
    require(targets and len({r["id"] for r in targets})==len(targets),"empty or duplicate inventory")
    state.mkdir(parents=True,exist_ok=True,mode=0o700)
    require(not state.is_symlink() and state.stat().st_uid==os.getuid() and state.stat().st_mode & 0o077==0,
            "controller state directory must be private to the operator")
    contract={"helperRevision":package["revision"],"helperSha256":validate_sources(package),
              "inventorySha256":expected_sha,"total":len(targets),"host":ROOT}
    canary=runtime_proof
    require(canary.get("status")=="verified" and canary.get("databaseReadOnly") is True and
            canary.get("helperSha256")==contract["helperSha256"] and canary["plan"].get("replayed") is True and
            canary.get("readbacks") and SHA.fullmatch(canary.get("nodePackagesSha256","")) and
            all(SHA.fullmatch(canary.get("nativePackages",{}).get(s,"")) for s in ("worker","gateway")) and
            SHA.fullmatch(canary.get("dependenciesSha256","")) and SHA.fullmatch(canary.get("scientificSha256","")),
            "runtime pin requires a read-only post-canary receipt from this exact helper")
    contract["dependenciesSha256"]=canary["dependenciesSha256"]
    contract["nodePackages"]=canary["nodePackagesSha256"]
    contract["nativePackages"]=canary["nativePackages"]
    contract["runtimeCanary"]={"id":canary["job"],"plan":canary["plan"]["plan"],"science":canary["scientificSha256"]}
    contract["initialImages"]={s:v["image"] for s,v in canary["containers"].items()}
    with (state/"operator.lock").open("a+b") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        manifest=state/"manifest.json"
        if manifest.exists():
            require(read_json(manifest)==contract,"resume requires the same pinned helper and inventory")
        else:
            atomic_json(manifest,contract)
        runtime_file=state/"runtime.json"
        runtime=read_json(runtime_file) if runtime_file.exists() else {"images":contract["initialImages"],"dependencies":contract["dependenciesSha256"]}
        def qualified(target):
            nonlocal runtime
            packages={"nodePackages":contract["nodePackages"],"nativePackages":contract["nativePackages"]}
            pin={"images":runtime["images"],"dependencies":runtime["dependencies"],**packages}
            effect=run_remote(package,{**target,**pin})
            if effect["status"]=="runtime-changed":
                # The host returned before opening the job. Requalify an already settled canary
                # read-only, using the original dependency and scientific fingerprints.
                anchor=contract["runtimeCanary"]
                fresh=run_remote(package,{**selection("verify",anchor["id"],anchor["plan"]),
                    "science":anchor["science"],**packages})
                require(fresh["status"]=="verified" and fresh["scientificSha256"]==anchor["science"] and
                        fresh["nodePackagesSha256"]==contract["nodePackages"] and fresh["nativePackages"]==contract["nativePackages"] and
                        fresh["plan"].get("replayed") is True,
                        "changed runtime did not reproduce the qualified scientific and storage proof")
                runtime={"images":{s:v["image"] for s,v in fresh["containers"].items()},"dependencies":fresh["dependenciesSha256"],"revalidation":fresh}
                atomic_json(runtime_file,runtime)
                effect=run_remote(package,{**target,"dependencies":runtime["dependencies"],"images":runtime["images"],**packages})
            require(effect["status"]!="runtime-changed","runtime changed again during requalification")
            return effect
        status={**contract,"examined":0,"verified":0,"deferred":0,"logicalBytes":0,"files":0,
                "fileAllocatedBytes":0,"netAttributedAllocatedBytes":0,"unmeasuredJobs":0}
        def publish(phase, **extra):
            atomic_json(state/"status.json",{**status,**extra,"phase":phase,"updatedAt":datetime.now(timezone.utc).isoformat()})
        for index,target in enumerate(targets):
            key=f"{index:05d}-{target['id']}.json"
            done=state/"receipts"/key
            pending=state/"pending"/key
            if done.exists():
                saved=read_json(done)
                require(saved["target"]==target and saved["index"]==index,"private receipt no longer matches inventory")
                totals_add(status,saved)
                continue
            publish("checking",index=index,job=target["id"])
            try:
                if pending.exists():
                    entry=read_json(pending)
                    require(entry["target"]==target and entry["index"]==index,"pending job identity changed")
                else:
                    entry={"index":index,"target":target,"startedAt":datetime.now(timezone.utc).isoformat()}
                    atomic_json(pending,entry)
                if "effect" not in entry:
                    entry["effect"]=qualified(target)
                    atomic_json(pending,entry)
                effect=entry["effect"]
                if effect["status"]=="refused":
                    entry["outcome"]="deferred"
                else:
                    require(effect["status"] in ("settled","already-settled"),"unrecognized storage outcome")
                    publish("verifying",index=index,job=target["id"])
                    entry["after"]=confirm_reclaim(package,target,effect,qualified)
                    entry["outcome"]="verified"
                entry["finishedAt"]=datetime.now(timezone.utc).isoformat()
                atomic_json(done,entry)
                pending.unlink(missing_ok=True)
                totals_add(status,entry)
                publish("running",nextOffset=index+1)
                print(json.dumps({"index":index,"outcome":entry["outcome"],"netAllocated":status["netAttributedAllocatedBytes"]}),flush=True)
            except Exception as exc:
                publish("attention",index=index,job=target["id"],reason=str(exc)[:450])
                raise
        publish("complete",nextOffset=len(targets))
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    for name in ("proof", "verify", "reclaim"):
        sub = modes.add_parser(name)
        sub.add_argument("job")
        sub.add_argument("--historical-raw",action="store_true",help="verify historical physical custody and retire only the exact original bundle and its authenticated unpacked raw members")
        sub.add_argument("--linked-continuation",help="retain all hardlink aliases in one exact terminal continuation UUID/case")
        sub.add_argument("--preserve-solver", help="pin and retain one unreported next URANS solver while releasing only verified copies in signed siblings")
        sub.add_argument("--keep-media", action="store_true", help="retain all proven instantaneous PNGs and verify stable, legacy and engine reads")
        sub.add_argument("--standalone-sibling", action="store_true", help="use the independently pinned installed sweeper runtime for this named keep-media preserved-solver operation")
        sub.add_argument("--startup-only", action="store_true", help="retain the explicitly pinned unreported startup solver and adjacent case; requires --standalone-sibling --keep-media --preserve-solver EXACTREL")
        sub.add_argument("--terminal-ranks", action="store_true", help="prove or reclaim terminal rank scratch after completed sibling cleanup; requires --standalone-sibling --keep-media --preserve-solver EXACTREL")
        sub.add_argument("--post-close-ranks", action="store_true", help="prove or reclaim post-close rank scratch after the exact ordinary plan; implies the standalone runtime")
        sub.add_argument("--ordinary-plan", help="exact SHA-256 of the completed ordinary duplicate-file plan for post-close ranks")
        sub.add_argument("plan", nargs="?" if name == "proof" else None)
        if name=="reclaim":
            sub.add_argument("--proof-receipt", type=Path, help="pin an earlier current read-only canary proof")
    batch = modes.add_parser("batch")
    batch.add_argument("inventory", type=Path)
    batch.add_argument("--sha256", help="expected SHA-256 of the candidate JSONL")
    batch.add_argument("--offset", type=int, default=0)
    batch.add_argument("--limit", type=int, default=1, choices=range(1,9))
    batch.add_argument("--apply", action="store_true", help="apply only the plans pinned in the selected rows")
    full=modes.add_parser("run-inventory",help="resume one serial proof, reclaim and verification run")
    full.add_argument("inventory",type=Path)
    full.add_argument("--sha256",required=True)
    full.add_argument("--state",type=Path,required=True)
    full.add_argument("--runtime-proof",type=Path,required=True,help="private completed-canary verification receipt")
    full.add_argument("--apply",action="store_true")
    args = parser.parse_args()
    standalone = getattr(args, "standalone_sibling", False)
    startup_only = getattr(args, "startup_only", False)
    terminal_ranks = getattr(args, "terminal_ranks", False)
    post_close_ranks = getattr(args, "post_close_ranks", False)
    ordinary_plan = getattr(args, "ordinary_plan", None)
    require(ordinary_plan is None or post_close_ranks, "--ordinary-plan requires --post-close-ranks")
    require(not (terminal_ranks and post_close_ranks), "--terminal-ranks and --post-close-ranks are separate modes")
    if startup_only:
        startup_selection({"startupOnly": True, "id": args.job, "mode": args.mode, "plan": args.plan,
                           **({"standaloneSibling": True} if standalone else {}),
                           **({"terminalRanks": True} if terminal_ranks else {}),
                           **({"postCloseRanks": True} if post_close_ranks else {}),
                           **({"ordinaryPlan": ordinary_plan} if ordinary_plan is not None else {}),
                           "keepMedia": args.keep_media, "preserveSolver": args.preserve_solver,
                           "historicalRaw": args.historical_raw, "linkedContinuation": args.linked_continuation})
    if post_close_ranks:
        require(not standalone and not terminal_ranks and args.keep_media and
                args.preserve_solver is None and args.linked_continuation is None and not args.historical_raw,
                "post-close ranks cannot be combined with standalone, terminal, preserved, linked or historical scope")
        post_close_rank_selection({"postCloseRanks": True, "ordinaryPlan": ordinary_plan, "id": args.job,
                                   "mode": args.mode, "keepMedia": args.keep_media})
    if standalone:
        standalone_selection({"standaloneSibling": True, "mode": args.mode, "keepMedia": args.keep_media,
                              "preserveSolver": args.preserve_solver, "historicalRaw": args.historical_raw})
    if terminal_ranks:
        terminal_rank_selection({"terminalRanks": True, "id": args.job, "mode": args.mode,
                                 **({"standaloneSibling": True} if standalone else {}),
                                 "keepMedia": args.keep_media, "preserveSolver": args.preserve_solver,
                                 "historicalRaw": args.historical_raw, "linkedContinuation": args.linked_continuation})
    repo = Path(__file__).resolve().parents[2]
    package = (source_package(repo, standalone_sibling=True, terminal_ranks=True) if terminal_ranks else
               source_package(repo, standalone_sibling=True, post_close_ranks=True) if post_close_ranks else
               source_package(repo, standalone_sibling=True, startup_only=True) if startup_only else
               source_package(repo, standalone_sibling=True) if standalone else source_package(repo))
    if args.mode=="run-inventory":
        return run_inventory(package,args.inventory,args.sha256,args.state,args.apply,read_json(args.runtime_proof))
    offset = 0
    if args.mode == "batch":
        data = args.inventory.read_bytes()
        require(args.offset >= 0 and (not args.sha256 or digest(data) == args.sha256), "inventory offset or digest differs")
        rows = data.splitlines()
        require(args.offset <= len(rows), "offset is past the inventory")
        offset = args.offset
        items = [selection("reclaim" if args.apply else "proof", r["id"], r["plan"])
                 for r in map(json.loads, rows[offset:offset + args.limit])]
    else:
        item=selection(args.mode, args.job, args.plan)
        if startup_only:
            item["startupOnly"] = True
        if standalone:
            item["standaloneSibling"] = True
        if terminal_ranks:
            item["terminalRanks"] = True
        if post_close_ranks:
            item.update(postCloseRanks=True, ordinaryPlan=ordinary_plan)
        if args.preserve_solver is not None:
            require(args.keep_media and not args.historical_raw, "signed sibling release requires the complete local media inventory")
            item["preserveSolver"] = args.preserve_solver
        if args.linked_continuation is not None:
            require(bool(args.preserve_solver), "linked continuation requires an explicitly preserved solver")
            item["linkedContinuation"] = args.linked_continuation
        if args.historical_raw:
            item["historicalRaw"] = True
            require(args.mode != "reclaim" or args.proof_receipt is not None, "historical raw removal needs the live original-file restore proof")
        if args.keep_media:
            item["keepMedia"] = True
            require(args.mode != "reclaim" or args.proof_receipt is not None,
                    "use the prior served-media proof receipt for a keep-media removal")
        if getattr(args, "proof_receipt", None):
            proof=json.loads(args.proof_receipt.read_bytes())
            require(proof["status"]=="proved" and proof["databaseReadOnly"] is True and proof["settled"] is False and
                    proof["job"]==args.job and proof["plan"]["plan"]==args.plan and
                    (post_close_ranks or proof["plan"]["bytes"]>0) and
                    proof["readbacks"] and SHA.fullmatch(proof["scientificSha256"]), "invalid pinned pre-removal proof")
            require(proof.get("preserveSolver") == args.preserve_solver, "proof belongs to another sibling custody scope")
            check_startup_scope(proof, startup_only)
            check_startup_scope(proof["plan"], startup_only)
            require((proof.get("standaloneSibling") is True) == (standalone or post_close_ranks), "proof belongs to another native runtime mode")
            require((proof.get("terminalRanks") is True) == terminal_ranks and
                    (terminal_ranks or "terminalRanks" not in proof), "proof belongs to another terminal-rank scope")
            require((proof.get("postCloseRanks") is True) == post_close_ranks and
                    (post_close_ranks or "postCloseRanks" not in proof), "proof belongs to another post-close-rank scope")
            if post_close_ranks:
                require(proof.get("ordinaryPlanSha256") == ordinary_plan and
                        "terminalRanks" not in proof and "preserveSolver" not in proof and
                        "linkedContinuation" not in proof, "proof belongs to another post-close ordinary plan")
            if standalone or post_close_ranks:
                require(digest(encoded(proof["standaloneRuntime"])) == proof["standaloneRuntimeSha256"] and
                        proof["standaloneRuntime"]["sources"] == package["standaloneRuntime"] and
                        set(proof["nativePackages"]) == {"worker", "gateway", "sweeper"} and
                        all(SHA.fullmatch(v) for v in proof["nativePackages"].values()) and
                        all(SHA.fullmatch(proof[k]) for k in ("dependenciesSha256", "nodePackagesSha256")),
                        "invalid pinned standalone runtime proof")
                item.update(standaloneRuntime=proof["standaloneRuntime"], standaloneRuntimeSha256=proof["standaloneRuntimeSha256"],
                            nativePackages=proof["nativePackages"], dependencies=proof["dependenciesSha256"], nodePackages=proof["nodePackagesSha256"])
            require(proof.get("linkedContinuation")==args.linked_continuation, "proof belongs to a different linked continuation")
            if args.linked_continuation:
                linked=proof["plan"]["preservedSolver"].get("linkedContinuation") or {}
                require(str(linked.get("jobId"))+"/"+str(linked.get("caseSlug"))==args.linked_continuation and
                        SHA.fullmatch(linked.get("pathSetSha256","")) and linked.get("sharedFiles",0)>0,
                        "unproved continuation hardlink paths")
            if args.preserve_solver:
                require(proof["plan"].get("preservedSolver",{}).get("directory")==args.preserve_solver,
                        "named remaining solver differs from the file proof")
                stop = proof.get("registeredTerminalPromise")
                require(stop is None or (isinstance(stop,dict) and stop.get("executionId")==args.job),
                        "terminal owner proof belongs to another job")
                item["terminalStop"] = terminal_stop_digest(proof)
            require(bool(proof.get("historicalRaw")) == args.historical_raw, "proof belongs to another custody mode")
            require(bool(proof.get("mediaSha256")) == bool(args.keep_media), "proof belongs to another retention mode")
            if args.keep_media:
                require(SHA.fullmatch(proof["mediaSha256"]), "invalid keep-media proof")
                item["media"] = proof["mediaSha256"]
            item["science"]=proof["scientificSha256"]
            item["proof"]={"helper":proof["helperSha256"], "containers":proof["containers"],
                           **({"startupOnly": True} if startup_only else {}),
                           **{key:proof[key] for key in ("lockInode","jobInode","jobsInode","deployLockInode")}}
        items=[item]
    refused = False
    for n, target in enumerate(items, offset):
        result = run_remote(package, target)
        if target["mode"]=="reclaim" and result["status"] in ("settled","already-settled"):
            result["after"]=confirm_reclaim(package,target,result)
        refused |= result["status"] == "refused"
        print(json.dumps({"checkedAt": datetime.now(timezone.utc).isoformat(), "offset": n, "nextOffset": n + 1,
                          **result}, separators=(",", ":")), flush=True)
    return int(refused)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
        print(f"Closed job maintenance stopped: {exc}", file=sys.stderr)
        raise SystemExit(2)
