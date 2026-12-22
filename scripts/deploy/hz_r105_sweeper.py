"""Version 3 only. Preserve the post-engine R105 host during one sweeper transfer.

Loaded by hz-control-transfer.py, which owns the deployment lock, durable
transaction intent, transfer drain and compare-and-restore protocol.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import select
import stat
import subprocess
import time


TREE = "4766b4db147fa058a5c66d69c3824c86dc0161a53d5ef8695417719d6cafaf1c"
BUILD = "hz-fast-finite-d-795ee7f105d2-20261222"
WRITER = "b8113b9b6e8500d4ea941474a3dd417190155c813bf6de591b9284daf8634bab"
CONTAINER = "88649592c6d9e9db4da4287cd216a97592890dad878a6cfae71e709101696237"
IMAGE = "sha256:1c1faec825d276ea22442ba3d02e68592dc1f0919cc1ae0ded907327cb13d0d3"
TAG = "hz-solver2-sweeper"
# SHA256 of compact JSON, ordered [timestamp as text, SQL sha256] from 0277.
THROUGH_0284 = "5384433d3e077eada7c58c14416d220deb53ea2d766054e8a18d767fd208d403"
THROUGH_0285 = "c8b347910767aa6a63fbae5c96da58ec39ef95333aa721e1499cfacb0089a963"
# All eight non-sweeper services, including exited storage-init. See inventory().
PROTECTED = "4eab0ff2d3b0f4e9f47e9b0c255ec3ede9c80ea49162bbeb37e376eb0bf0991f"
SWEEPER_RESOURCES = "a1a45647122e3d25658d73d68159b1fa075ba210c82165affc68b02957a282d8"
ORIGINAL_START = "2026-12-22T20:53:52.450663154Z"
TOOLS = Path(__file__).resolve().parent


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def run(*args, data=None, timeout=30):
    return subprocess.run(args, input=data, capture_output=True, check=True,
                          timeout=timeout).stdout.decode().strip()


def digest(values):
    return hashlib.sha256(json.dumps(values, separators=(",", ":"), sort_keys=True).encode()).hexdigest()


def private_file(path, pin):
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and
            info.st_uid == os.geteuid() and info.st_gid == os.getegid() and
            stat.S_IMODE(info.st_mode) == 0o600, "unsafe HZ state file")
    raw = path.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == pin, "HZ state file changed")
    return raw


def verify_release(root, revision, tree):
    fields = run("python3", "-IB", TOOLS / "deployment-source-manifest.py",
                 "--verify", "--root", root, "--manifest", root / ".deployment-source.json")
    require(fields.split("\t")[:2] == [revision, tree], "HZ source identity changed")


def health():
    for port, role in ((4000, "api"), (3100, "web")):
        raw = run("curl", "-q", "--noproxy", "*", "--max-time", "5", "--fail", "--silent",
                  "--write-out", "\n%{http_code}\t%{content_type}", f"http://127.0.0.1:{port}/health")
        body, meta = raw.rsplit("\n", 1)
        require(meta.split(";")[0] == "200\tapplication/json" and
                json.loads(body) == {"ok": True, "service": "aerodb-" + role}, "wrong HZ health response")


def verify_0285(report):
    table = "progressive_publication_rechecks"
    indices = {i["relname"]: i["definition"] for i in report["indexes"]}
    require(indices.get(table + "_due") ==
            "CREATE INDEX progressive_publication_rechecks_due ON public.progressive_publication_rechecks "
            "USING btree (not_before, model_id)" and table + "_pkey" in indices, "0285 index differs")
    columns = [(c["name"], c["type"], c["default_expr"]) for c in report["columns"]]
    require(all(c["required"] for c in report["columns"]) and columns == [
        ("model_id", "text", None), ("prediction_id", "text", None), ("epoch_id", "uuid", None),
        ("source_version", "integer", None), ("failures", "integer", "0"),
        ("not_before", "timestamp with time zone", "clock_timestamp()")], "0285 columns differ")
    rules = {r["definition"].replace("public.", "") for r in report["rules"] if r["valid"]}
    require(len(rules) == len(report["rules"]) == 5 and {
        "PRIMARY KEY (model_id)",
        "FOREIGN KEY (model_id) REFERENCES progressive_polar_models(id) ON DELETE CASCADE",
        "FOREIGN KEY (prediction_id) REFERENCES neuralfoil_predictions(id) ON DELETE CASCADE",
        "FOREIGN KEY (epoch_id) REFERENCES calculation_epochs(id) ON DELETE CASCADE"} <= rules and
        any(re.sub(r"[()\s]", "", s) == "CHECKfailures>=0ANDfailures<=6" for s in rules),
        "0285 constraints differ")
    enqueue, finish = "enqueue_progressive_publication_recheck", "finish_progressive_publication_recheck"
    require(len(report["functions"]) == 2 and
            {f["proname"]: f["digest"] for f in report["functions"] if f["shape"]} == {
                enqueue: "264a88ae96501dcb8891910ff35280c8900822aa7ec546d5b790814ec57f1497",
                finish: "ec44a5e2e7aecf60d6a7db852c8d88c8286458f8982a4a7d401e7f8e34250eda"},
            "0285 function definition differs")
    require(len(report["triggers"]) == 3 and
            {t["name"]: (t["relation"], t["kind"], t["fn"], t["attrs"])
             for t in report["triggers"] if t["valid"]} == {
                "publication_recheck_proved": ("progressive_model_publications", 5, finish, []),
                "publication_recheck_revoked": ("progressive_model_publications", 9, enqueue, []),
                "progressive_selected_publication_recheck": ("progressive_polar_fit_work", 21, enqueue,
                                                              ["model_id", "state"])},
            "0285 trigger binding differs")


# Read the exact release files in the isolated candidate and running writer.
# The list travels on stdin. No database URL, credential or mount is required.
PROBE = r"""
const fs = require('node:fs'), h = require('node:crypto').createHash('sha256');
for (const name of JSON.parse(fs.readFileSync(0,'utf8'))) {
  const file = '/app/' + name;
  if (!fs.lstatSync(file).isFile()) process.exit(12);
  h.update(name).update('\0').update(fs.readFileSync(file)).update('\0');
}
console.log(h.digest('hex'));
"""


class SweeperTransfer:
    scope = """
      AND s.enabled AND s.remote_solver_enabled AND s.remote_solver_cpu_budget=96
      AND s.instance_id='2d8e363d-9698-4234-bfdc-e0527d6fb70b'
      AND s.remote_solver_registered_id='b4276a63-7bda-431c-b796-de5eb1366094'
      AND s.upstream_base_url<>'' AND w.max_concurrent_jobs=96
      AND NOT w.admission_fence_active AND NOT w.disk_admission_blocked
      AND (SELECT count(*) FROM sync_api_permissions WHERE
        (data_type='sweeps' AND can_fetch AND NOT can_push) OR
        (data_type IN ('evidence_artifacts','result_media') AND NOT can_fetch AND can_push))=3
      AND (SELECT count(*) FROM solver_execution_pools WHERE
        (id='3f8bc764-09ae-4ff3-8fd2-240600000001' AND NOT enabled AND capacity_limit IS NULL) OR
        (id='3f8bc764-09ae-4ff3-8fd2-260600000001' AND NOT enabled AND capacity_limit=96) OR
        (id='3f8bc764-09ae-4ff3-8fd2-260600000002' AND enabled AND capacity_limit IS NULL
          AND routing_key='openfoam-opencfd-2606-numerics-2'
          AND solver_implementation_id='2f8bc764-09ae-4ff3-8fd2-260600000002'))=3"""

    def __init__(self, handoff, source, target, action):
        self.h = handoff
        b = handoff.binding
        require(b["writer"] == CONTAINER and b["build"] == BUILD and target != WRITER and
                b["tree"] != TREE and (action == "reconcile" or os.getenv("HZ_CONTROL_ORIGIN_TREE") == TREE),
                "wrong R105 predecessor or successor")
        require(digest(handoff.journal[:-1]) == THROUGH_0284 and
                digest(handoff.journal) == THROUGH_0285, "expected exactly 0284 to 0285")
        state = handoff.path.parent
        root = state.parent
        app = root / "app"
        env = state / ".env.deploy"
        override = state / "docker-compose.remote-solver.yml"
        self.origin = root / "releases" / (source + "-" + TREE[:16])
        self.release = root / "releases" / (b["revision"] + "-" + b["tree"][:16])
        stage = Path(os.environ["STAGING_DIR"])
        require(root.is_absolute() and state == root / "state" and state.resolve(strict=True) == state
                and self.release.resolve(strict=True) == self.release == TOOLS.parents[1]
                and self.origin.resolve(strict=True) == self.origin and app.is_symlink(),
                "unexpected HZ deployment paths")
        require(stage.parent.parent == root and stage.name == "source" and stage.resolve(strict=True) == stage
                and re.fullmatch(r"hz-r106-" + b["revision"][:12] + r"\.[a-zA-Z0-9_-]{6,12}", stage.parent.name)
                and stage.parent.stat().st_uid == os.geteuid() and stat.S_IMODE(stage.parent.stat().st_mode) == 0o700,
                "unexpected private HZ stage")
        active = Path(os.environ.get("APP_DIR", str(app)))
        before = active == self.release and action == "preflight"
        require((before or active == app) and app.resolve(strict=True) == (self.origin if before else self.release),
                "wrong active HZ release")
        for path in (self.origin, self.release):
            link = path / ".env.deploy"
            require(link.is_symlink() and link.resolve(strict=True) == env, "non-authoritative HZ env")
        require(handoff.compose == ["docker", "compose", "--env-file", str(env), "-p", "hz-solver2",
                                    "-f", str(active / "docker-compose.deploy.yml"), "-f", str(override)],
                "unexpected HZ Compose invocation")
        env_pin, override_pin = os.environ["HZ_CONTROL_ENV_SHA256"], os.environ["HZ_CONTROL_OVERRIDE_SHA256"]
        lines = private_file(env, env_pin).decode().splitlines()
        private_file(override, override_pin)
        for key, value in {
            "OPENCFD2606_ENGINE_SOURCE_REVISION": source, "OPENCFD2606_NUMERICS_REVISION": "2",
            "OPENCFD2606_EXECUTION_POOL": "openfoam-opencfd-2606-numerics-2",
            "AIRFOILFOAM_BUILD_ID": BUILD, "ENGINE_EXPECTED_BUILD_ID": BUILD,
        }.items():
            require([line for line in lines if line.startswith(key + "=")] == [key + "=" + value],
                    "R105 engine settings changed")
        b.update(version=3, phase="sweeper-only", source=source, sourceTree=TREE, original=WRITER,
                 originalImage=IMAGE, replacement=target, stage=stage.parent.name, env=env_pin,
                 override=override_pin, label=b["revision"] + ":" + b["tree"])
        self.stage = stage
        self.action = action
        self.name = "hz-solver2-migrate-" + b["revision"]
        self.verify_tag(TAG)
        self.merged = self.profile(active)
        require(self.profile(self.origin) == self.merged, "merged HZ configuration changed")

    def check_lock(self, lock):
        root = self.h.path.parent.parent
        # Both deployment and lock must belong to the same filesystem layout.
        require(root.parts[-2:] == ("opt", "airfoils-pro") and
                lock == root.parents[1] / "tmp/airfoils-pro-deploy.lock" and
                lock.resolve(strict=True) == lock, "wrong HZ deployment root or lock")

    def profile(self, root):
        command = list(self.h.compose)
        command[-3] = str(root / "docker-compose.deploy.yml")
        config = json.loads(run(*command, "config", "--format", "json"))
        runpy.run_path(str(TOOLS / "validate-remote-solver-compose.py"))["validate"](config, 96)
        services = config["services"]
        require(config["name"] == "hz-solver2" and services["sweeper"]["build"]["target"] == "sweeper"
                and services["sweeper"].get("image") in (None, TAG), "wrong HZ Compose service")
        for name in ("api", "worker", "sweeper"):
            env = services[name]["environment"]
            require(env["AIRFOILFOAM_BUILD_ID"] == BUILD and
                    (name == "sweeper" or env["AIRFOILFOAM_ENABLE_FAST_FINITE_D"] == "true"),
                    "HZ build or finite D drift")
        for service in services.values():
            build = service.get("build")
            if isinstance(build, dict) and build.get("context") in (str(root), str(root.resolve())):
                build["context"] = "<release>"
        require(services["sweeper"]["build"]["context"] == "<release>", "wrong sweeper context")
        return config

    def verify_tag(self, tag):
        require(tag == TAG and TAG in run(*self.h.compose, "config", "--images", "sweeper").splitlines(),
                "unexpected HZ sweeper tag")

    def schema(self, original):
        x = self.h.query((TOOLS / "hz-r105-schema.sql").read_text())
        require(x["readOnly"] == "on" and x["indexBuilds"] == 0 and x["legacyColumns"] == 2 and
                x["journal"] == (self.h.original_journal if original else self.h.journal) and
                x["relation"] is not original, "HZ writer schema differs")
        require(sum(i["prerequisite"] for i in x["indexes"]) == 16, "missing prerequisite index")
        require(len(x["indexes"]) == (16 if original else 18) and all(i["usable"] for i in x["indexes"]),
                "missing or invalid HZ prerequisite index")
        if original:
            require(not any(x[k] for k in ("columns", "rules", "functions", "triggers")), "partial 0285")
        else:
            verify_0285(x)

    def inventory(self, current, running=True):
        # Stable Docker fields only. Normalize mount and ulimit ordering.
        # Exclude mutable activity, provider data and all credentials.
        ids = run("docker", "ps", "-aq", "--no-trunc", "--filter",
                  "label=com.docker.compose.project=hz-solver2").splitlines()
        require(len(ids) == 9 and current in ids, "unexpected HZ service inventory")
        protected = []
        writer = None
        for item in json.loads(run("docker", "inspect", *ids)):
            cfg, state = item["Config"], item["State"]
            labels = cfg["Labels"]
            service = labels["com.docker.compose.service"]
            require(labels["com.docker.compose.project"] == "hz-solver2", "wrong project")
            env = dict(s.split("=", 1) for s in cfg["Env"])
            host = item["HostConfig"]
            resources = [
                {k: host[k] for k in ("CpuPeriod", "CpuQuota", "CpusetCpus", "NanoCpus")},
                host["ShmSize"],
                sorted([u["Name"], u["Soft"], u["Hard"]] for u in host["Ulimits"] or []),
                sorted([m["Name"], m["Source"], m["Destination"], m["RW"]] for m in item["Mounts"]),
            ]
            if service in ("api", "worker"):
                require(env["AIRFOILFOAM_BUILD_ID"] == BUILD and env["AIRFOILFOAM_ENABLE_FAST_FINITE_D"] == "true",
                        "running engine drift")
            if service != "sweeper":
                protected.append([service, item["Id"], item["Image"], state["Status"],
                                  state["StartedAt"], item["RestartCount"], resources])
                continue
            writer = item
            require(item["Id"] == current and state["Status"] == ("running" if running else "exited")
                    and item["RestartCount"] == 0 and cfg["Image"] == TAG, "sweeper runtime changed")
            require(digest(resources) == SWEEPER_RESOURCES, "sweeper limits or mounts changed")
            if current == CONTAINER and self.action in ("preflight", "arm"):
                require(state["StartedAt"] == ORIGINAL_START, "R105 sweeper restarted")
            require(all(env.get(k) == v for k, v in self.merged["services"]["sweeper"]["environment"].items())
                    and env["AIRFOILFOAM_DEPLOYMENT_ROLE"] == "remote-solver"
                    and env["AIRFOILFOAM_WORKER_CPU_BUDGET"] == "96", "sweeper environment changed")
            if current != CONTAINER:
                require(labels["io.xfoilfoam.hz-control.release"] == self.h.binding["label"] and
                        item["Image"] == self.h.binding["image"], "replacement release label differs")
        require(writer and digest(sorted(protected)) == PROTECTED, "protected HZ service changed")
        return writer["State"]["StartedAt"]

    def prove_files(self, root, command):
        files = sorted(p.relative_to(root).as_posix()
                       for path in ("apps/sweeper/src", "packages/db/src", "packages/db/migrations")
                       for p in (root / path).rglob("*") if p.is_file())
        h = hashlib.sha256()
        for name in files:
            path = root / name
            require(path.resolve() == path, "unsafe image source file")
            h.update(name.encode() + b"\0" + path.read_bytes() + b"\0")
        require(run(*command, "-e", PROBE, data=json.dumps(files).encode(), timeout=60) == h.hexdigest(),
                "HZ installed code or migrations differ")

    def installed(self, current, original):
        self.started = self.inventory(current)
        self.current = current
        self.prove_files(self.origin if original else self.release, ["docker", "exec", "-i", current, "node"])
        if not original:
            require(self.tag_image() == self.h.binding["image"], "replacement tag drift")

    def tag_image(self):
        return run("docker", "image", "inspect", "--format", "{{.Id}}", TAG)

    def verify_sources(self):
        b = self.h.binding
        verify_release(self.origin, b["source"], TREE)
        verify_release(self.stage, b["revision"], b["tree"])
        verify_release(self.release, b["revision"], b["tree"])
        journal = "packages/db/migrations/meta/_journal.json"
        require(json.loads((self.release / journal).read_bytes())["entries"][:-1] ==
                json.loads((self.origin / journal).read_bytes())["entries"], "changed earlier migration history")
        for module in ("migrate", "migration-session", "online-partial-indexes",
                       "solver-evidence-owner-indexes", "report-payload-reference-indexes"):
            path = f"packages/db/src/{module}.ts"
            require((self.origin / path).read_bytes() == (self.release / path).read_bytes(),
                    "unreviewed migration entry point")

    def preflight(self):
        self.verify_sources()
        require(self.h.query(f"""SELECT to_json(EXISTS (SELECT 1 {self.h.scope}
            AND NOT s.remote_solver_transfer_paused AND NOT EXISTS
            (SELECT FROM public.result_media_repairs WHERE state='running'
                OR claim_expires_at>clock_timestamp())));""") is True,
            "unexpected R105 registration, capacity, permissions, pause or repair")
        self.h.migration_finished()
        health()
        if self.action == "preflight":
            require(self.tag_image() == IMAGE, "wrong initial HZ tag")

    def candidate(self, image):
        self.prove_files(self.release, ["docker", "run", "--rm", "-i", "--network", "none",
                                        "--read-only", "--pull=never", "--entrypoint", "node", image])
        require(self.tag_image() == image, "HZ candidate tag changed")

    def stopped(self, row):
        require(not run(*self.h.compose, "ps", "--status", "running", "-q", "sweeper"),
                "original sweeper running")
        self.inventory(CONTAINER, running=False)
        require(self.h.candidate_image() == row["image"], "HZ candidate changed")

    def migrate(self, row):
        self.verify_sources()
        self.h.before_restart(row, True)
        # Keep the repair process running. A SHARE lock conflicts with all
        # INSERT/UPDATE/DELETE claims. Once held, reject already claimed work.
        # Both sessions are bounded. Never infer a rollback from a client exit.
        with subprocess.Popen(self.h.psql, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.DEVNULL) as client:
            try:
                client.stdin.write(b"""SET statement_timeout='8s'; SET idle_in_transaction_session_timeout='330s';
BEGIN;
LOCK TABLE public.result_media_repairs IN SHARE MODE NOWAIT;
SELECT NOT EXISTS (SELECT FROM public.result_media_repairs
                   WHERE state='running' OR claim_expires_at>clock_timestamp());
""")
                client.stdin.flush()
                require(select.select([client.stdout], [], [], 12)[0] and client.stdout.readline() == b"t\n",
                        "active or unconfirmed media repair")
                require(self.tag_image() == row["image"] and not self.h.counts(row, 0), "late HZ change")
                run(*self.h.compose, "run", "--rm", "--no-deps", "--pull", "never", "--name", self.name,
                    "sweeper", "node", "--import", "tsx", "packages/db/src/migrate.ts", timeout=300)
                out, _ = client.communicate(b"""SELECT EXISTS (SELECT FROM pg_locks WHERE pid=pg_backend_pid()
  AND relation='public.result_media_repairs'::regclass AND mode='ShareLock' AND granted);
ROLLBACK;
""", timeout=12)
                require(client.returncode == 0 and out == b"t\n", "lost media repair lock")
            finally:
                if client.poll() is None:
                    client.kill()

    def before_restore(self, row, paused, outcome):
        self.verify_sources()
        if self.current != CONTAINER:
            require(outcome == "committed" and os.getenv("HZ_STABLE_SWEEPER_ID") == self.current,
                    "unconfirmed replacement start")
            # A healthy process can still be wedged before its first tick.
            # Compare against Docker's UTC start time, never an old heartbeat.
            start = self.started
            require(re.fullmatch(r"[0-9T:.-]+Z", start), "invalid sweeper start time")
            end = time.monotonic() + 120
            while self.h.query(f"""SELECT to_json(w."lastTickCompletedAt">='{start}'::timestamptz AND
                    w."heartbeatAt">='{start}'::timestamptz) {self.h.scope};""") is not True:
                require(time.monotonic() < end, "no completed replacement tick")
                time.sleep(2)
            require(self.inventory(self.current) == start and self.tag_image() == row["image"],
                    "replacement changed while checking health")
            self.h.migration_finished()
            self.h.verify_schema(False)
        health()
        if paused:
            require(not self.h.counts(row, 0), "late HZ transfer claim")
