"""Private stdin peer of the HZ closed-job operator. This module serves no requests over a network."""
from __future__ import annotations

import fcntl
import hashlib
import hmac
import importlib.metadata
import importlib.util
import json
import os
import re
import signal
import stat
import sys
import types
from pathlib import Path

MAX_FRAME = 2 * 1024**2
WITNESS_REVISION = "0539952782d6f631a5e19961ae31bac03ca5d017"
WITNESS_MODULES = {"retention", "evidence_store", "evidence_runtime", "config", "jobs", "tasks"}
STANDALONE_MODULES = {"processor_file_restore", "working_file_restore", "config", "force_coefficient_files",
                      "automatic_retention", "closed_progressive_retention", "working_file_recovery", "evidence_runtime",
                      "retention", "processor_file_probe", "evidence_store", "processor_file_inventory",
                      "processor_file_recovery", "__init__"}
STANDALONE_DEPENDENCIES = {"annotated-types", "google-crc32c", "pydantic", "pydantic-core", "pydantic-settings",
                           "python-dotenv", "typing-extensions", "typing-inspection", "zstandard"}
STANDALONE_PYTHON = "/opt/airfoilfoam-retention/bin/python"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def signature(token, kind, nonce, body):
    return hmac.new(token.encode(), f"XFoilFOAM closed-job exec v1\0{kind}\0{nonce}\0{body}".encode(),
                    hashlib.sha256).hexdigest()


def inode(path):
    st = path.lstat()
    return [st.st_dev, st.st_ino]


def installed(digests):
    for name, digest in digests.items():
        spec = importlib.util.find_spec("airfoilfoam." + name)
        require(spec and spec.origin and hashlib.sha256(Path(spec.origin).read_bytes()).hexdigest() == digest,
                "installed engine module differs: " + name)


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, separators=(",", ":"), sort_keys=True).encode()).hexdigest()


def standalone_probe(runtime, job):
    """Read only the independent installed sweeper runtime and its shared lock paths."""
    require(isinstance(runtime, dict) and set(runtime) == {"witnessRevision", "witnessHashes", "moduleHashes",
            "buildHashes", "dependencyVersions", "python"} and runtime["witnessRevision"] == WITNESS_REVISION and
            set(runtime["witnessHashes"]) == WITNESS_MODULES and set(runtime["moduleHashes"]) == STANDALONE_MODULES and
            set(runtime["buildHashes"]) == {"docker/Dockerfile.node", "docker/requirements.lock"} and
            set(runtime["dependencyVersions"]) == STANDALONE_DEPENDENCIES and runtime["python"] == STANDALONE_PYTHON and
            all(isinstance(h, str) and re.fullmatch("[0-9a-f]{64}", h) for group in
                ("witnessHashes", "moduleHashes", "buildHashes") for h in runtime[group].values()),
            "incomplete standalone runtime identity")
    require(sys.executable == STANDALONE_PYTHON, "standalone Python interpreter differs")
    sys.path.insert(0, "/app/src")
    root = Path("/app/src/airfoilfoam")
    require(root.resolve() == root and {p.name for p in root.glob("*.py")} == {n + ".py" for n in STANDALONE_MODULES},
            "standalone module set differs")
    for name, sha in runtime["moduleHashes"].items():
        path = root / (name + ".py")
        require(path.resolve() == path and stat.S_ISREG(path.lstat().st_mode) and
                hashlib.sha256(path.read_bytes()).hexdigest() == sha, "installed standalone module differs: " + name)
    # Resolve each import to this one package, never an engine or an overlaid source tree.
    for name in STANDALONE_MODULES:
        module_name = "airfoilfoam" if name == "__init__" else "airfoilfoam." + name
        spec = importlib.util.find_spec(module_name)
        require(spec and spec.origin == str(root / (name + ".py")), "standalone import origin differs: " + name)
        loaded = sys.modules.get(module_name)
        require(loaded is None or getattr(loaded, "__file__", None) == spec.origin, "mixed standalone runtime: " + name)
    packages = {}
    for name in sorted(STANDALONE_DEPENDENCIES):
        dist = importlib.metadata.distribution(name)
        record = dist.read_text("RECORD")
        require(record and dist.version == runtime["dependencyVersions"][name], "standalone dependency identity differs: " + name)
        packages[name] = [dist.version, hashlib.sha256(record.encode()).hexdigest()]
    binary = hashlib.sha256(Path(sys.executable).read_bytes()).hexdigest()
    python_packages = hashlib.sha256(json.dumps([sys.version, binary, packages], sort_keys=True).encode()).hexdigest()
    from airfoilfoam.config import get_settings
    settings = get_settings()
    require(re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", job), "invalid standalone job UUID")
    job_dir = settings.job_dir(job)
    require(str(settings.data_dir) == "/data/airfoilfoam" and job_dir.parent == settings.data_dir / "jobs" and
            job_dir.resolve() == job_dir, "standalone job root mismatch")
    require(os.environ.get("AIRFOILFOAM_DEPLOYMENT_ROLE") == "remote-solver" and
            not os.environ.get("AIRFOILFOAM_EVIDENCE_BUCKET", "").strip(), "standalone deployment profile differs")
    require(len(os.environ.get("ENGINE_CONTROL_PLANE_TOKEN", "").strip()) >= 32,
            "standalone sweeper control-plane authentication is not configured")
    out = {"python": sys.executable, "pythonPackages": python_packages, "dataDir": str(settings.data_dir),
           "moduleHashes": runtime["moduleHashes"]}
    for key, path, kind in (("jobsInode", job_dir.parent, stat.S_ISDIR), ("jobInode", job_dir, stat.S_ISDIR),
                            ("lockInode", job_dir / ".execute.lock", stat.S_ISREG)):
        info = path.lstat()
        require(kind(info.st_mode), "standalone lock path has unexpected type")
        out[key] = [info.st_dev, info.st_ino]
    return out


def standalone_binding(scope):
    binding = scope["standaloneRuntime"]
    require(set(binding) == {"sources", "sourceRevision", "deployedRevision", "containers", "deployLockInode", "probes"} and
            all(re.fullmatch("[0-9a-f]{40}", binding[k]) for k in ("sourceRevision", "deployedRevision")) and
            set(binding["probes"]) == {"worker", "gateway", "sweeper"} and
            set(binding["containers"]) == {"worker", "api", "sweeper", "node-api"} and
            fingerprint(binding) == scope["standaloneRuntimeSha256"] and
            re.fullmatch("[0-9a-f]{64}", scope["sourceHelper"]) and
            fingerprint({"sourceHelper": scope["sourceHelper"], "standaloneSibling": True,
                         "standaloneRuntimeSha256": scope["standaloneRuntimeSha256"]}) == scope["helper"],
            "standalone signed runtime binding differs")
    for probe in binding["probes"].values():
        require(all(probe[k] == scope[k] for k in ("jobsInode", "jobInode", "lockInode")) and
                probe["dataDir"] == "/data/airfoilfoam", "standalone lock witnesses differ")
    for name in ("worker", "gateway"):
        probe = binding["probes"][name]
        require(probe["witnessRevision"] == WITNESS_REVISION and probe["engineHashes"] == binding["sources"]["witnessHashes"] and
                probe["absentModules"] == ["force_coefficient_files"], "standalone legacy witness differs")
    require(standalone_probe(binding["sources"], scope["id"]) == binding["probes"]["sweeper"],
            "standalone runtime changed since its pinned probe")
    return binding


def run_engine(scope, packet, source, settings):
    standalone = scope.get("standaloneSibling") is True
    require("standaloneSibling" not in scope or standalone, "invalid standalone runtime selection")
    require(standalone == ("standaloneRuntime" in scope), "standalone and gateway runtime profiles cannot be mixed")
    if standalone:
        standalone_binding(scope)
    from airfoilfoam.retention import JobRetentionRefused

    token = os.environ.get("ENGINE_CONTROL_PLANE_TOKEN", "").strip() if standalone else settings.control_plane_token or ""
    require(not standalone or len(token) >= 32, "standalone sweeper control-plane authentication is not configured")
    require(token and isinstance(packet["body"], str) and
            hmac.compare_digest(signature(token, "request", scope["nonce"], packet["body"]), packet["mac"]),
            "engine control-plane authentication refused")
    req = json.loads(packet["body"])
    require(req["id"] == scope["id"] and req["helper"] == scope["helper"] and req["mode"] == scope["mode"],
            "request does not belong to this maintenance operation")
    plan = req.get("expectedPlan")
    require((plan is None and req["step"] == 1) or
            (scope["mode"] == "reclaim" and plan == scope["plan"] and plan is not None and req["step"] == 2),
            "operation differs from the authorized plan")
    manifests, readbacks = req["manifests"], req["readbacks"]
    keep_media = scope.get("keepMedia") is True
    require((req.get("keepMedia") is True) == keep_media and
            all(("keepMedia" in manifest) == keep_media for manifest in manifests),
            "media keep-set differs from the explicitly named operation")
    require(isinstance(manifests, list) and 1 <= len(manifests) <= 256 and
            isinstance(readbacks, list) and len(readbacks) <= 256, "invalid custody inventory")
    preserved = scope.get("preserveSolver")
    require(preserved == req.get("preserveSolver") and (preserved is None or
            (keep_media and not scope.get("historicalRaw") and isinstance(preserved,str) and
             re.fullmatch(r"cases/[A-Za-z0-9_.-]+/transient_a[0-9]+",preserved) and
             not any(p in (".","..") for p in preserved.split("/")))), "signed unreported solver scope differs")
    require(not standalone or (keep_media and preserved is not None and not scope.get("historicalRaw") and
            scope["mode"] in ("proof", "reclaim", "verify")), "standalone requires a named sibling preservation scope")
    linked=scope.get("linkedContinuation")
    require(req.get("linkedContinuation")==linked and (linked is None or preserved is not None),
            "signed continuation scope differs")
    historical=scope.get("historicalRaw") is True
    require((req.get("historicalRaw") is True)==historical and any("historicalRaw" in m for m in manifests)==historical,
            "historical proof belongs to another scope")
    for m in manifests:
        require(isinstance(m["directory"],str) and all(re.fullmatch("[0-9a-f]{64}",m[k]) for k in ("catalogSha256","manifestSha256"))
                and re.fullmatch("[1-9][0-9]{0,19}",m["generation"]) and type(m["manifestByteSize"]) is int and m["manifestByteSize"]>0,
                "invalid manifest identity")
        if "historicalRaw" in m:
            c=m["historicalRaw"]
            require(historical and "brokeredUploadId" not in m and "receiptHmac" not in m and c["sim_job_id"]==scope["id"] and
                    c["manifest_sha256"]==m["manifestSha256"] and c["manifest_bytes"]==m["manifestByteSize"] and c["generation"]==m["generation"]
                    and re.fullmatch("[0-9a-f]{64}",c["point_content_signature"]), "historical original scope differs")
        else:
            require(isinstance(m["brokeredUploadId"],str) and re.fullmatch("[0-9a-f]{64}",m["receiptHmac"]), "ordinary manifest ownership differs")
    for r in readbacks:
        require(("brokeredUploadId" in r) != ("historicalPointSignature" in r) and
                (isinstance(r.get("brokeredUploadId"),str) or historical and re.fullmatch("[0-9a-f]{64}",r["historicalPointSignature"]))
                and isinstance(r["verifiedAt"],str) and re.fullmatch("[1-9][0-9]{0,19}",r["generation"])
                and re.fullmatch("[0-9a-f]{64}",r["storedSha256"]) and type(r["storedByteSize"]) is int and r["storedByteSize"]>0,
                "invalid complete byte readback")
    root = settings.job_dir(scope["id"])
    require(root.parent == settings.data_dir / "jobs" and root.resolve() == root and root.is_dir() and
            root.name == scope["id"] and inode(root.parent) == scope["jobsInode"] and inode(root) == scope["jobInode"],
            "gateway and worker job directories differ")
    lock = root / ".execute.lock"
    descriptor = os.open(lock, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        info = os.fstat(descriptor)
        require(stat.S_ISREG(info.st_mode) and [info.st_dev, info.st_ino] == scope["lockInode"],
                "gateway and worker execution locks differ")
        if plan is None:
            # Inspect holds the existing inode without creating a lock or writing an intent.
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise JobRetentionRefused("worker holds .execute.lock") from exc
        if standalone:
            require(hashlib.sha256(source.encode()).hexdigest() ==
                    scope["standaloneRuntime"]["sources"]["moduleHashes"]["closed_progressive_retention"],
                    "standalone native source differs from the signed candidate")
            module = importlib.import_module("airfoilfoam.closed_progressive_retention")
        else:
            # Relative imports resolve the verified, installed engine primitives; nothing is installed.
            module = types.ModuleType("airfoilfoam.closed_progressive_maintenance")
            module.__package__ = "airfoilfoam"
            exec(compile(source, "<closed-progressive-retention>", "exec"), module.__dict__)
        result = module.reclaim_closed_progressive_files(root, req["manifests"], plan, req["readbacks"],
                                                        lock_identity=scope["lockInode"], preserve_solver=preserved, linked_continuation=linked)
        require(inode(lock) == scope["lockInode"], "execution lock was replaced")
        if standalone:
            standalone_binding(scope)
    finally:
        os.close(descriptor)
    body = json.dumps({"id": scope["id"], "step": req["step"], "result": result}, separators=(",", ":"))
    return {"body": body, "mac": signature(token, "response", scope["nonce"], body)}


def main():
    raw = sys.stdin.buffer.read(MAX_FRAME + 1)
    require(len(raw) <= MAX_FRAME, "oversized maintenance request")
    boot = json.loads(raw)
    if boot.get("probeOnly") is True:
        require(set(boot) == {"probeOnly", "id", "standaloneRuntime"}, "invalid standalone identity-only probe")
        print(json.dumps(standalone_probe(boot["standaloneRuntime"], boot["id"])))
        return
    standalone = boot["scope"].get("standaloneSibling") is True
    require(standalone == ("standaloneRuntime" in boot) and standalone != ("engineHashes" in boot),
            "standalone bootstrap profiles cannot be mixed")
    if standalone:
        require(boot["standaloneRuntime"] == boot["scope"]["standaloneRuntime"]["sources"], "standalone bootstrap source differs")
        standalone_binding(boot["scope"])
    else:
        installed(boot["engineHashes"])
    from airfoilfoam.config import get_settings
    from airfoilfoam.retention import JobRetentionRefused
    source = boot["native"]
    require(hashlib.sha256(source.encode()).hexdigest() == boot["nativeSha"], "native helper digest differs")
    def expired(*_):
        raise JobRetentionRefused("bounded native maintenance time expired")
    signal.signal(signal.SIGALRM, expired)
    signal.alarm(14*60)
    try:
        reply = run_engine(boot["scope"], boot["packet"], source, get_settings())
    except JobRetentionRefused as exc:
        # Include the filed refusal, never a signed request or secret.
        print(json.dumps({"refused": str(exc)[:400]}))
        return
    finally:
        signal.alarm(0)
    print(json.dumps(reply))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("Maintenance engine refused: " + (str(exc)[:180] if isinstance(exc, ValueError)
              else type(exc).__name__), file=sys.stderr)
        sys.exit(1)
