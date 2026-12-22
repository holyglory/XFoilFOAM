"""Guarded v3 acceptance. Each case needs its own fresh Coordinator PostgreSQL 16 database."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile

import pytest

from test_deploy_sweeper_state import ROOT, _hz_control_env
from test_remote_solver_2606_deploy import _compose_config


R105 = "795ee7f105d2ee84be540fddd40f7cab8ca56f66"
TREE = "4766b4db147fa058a5c66d69c3824c86dc0161a53d5ef8695417719d6cafaf1c"
BUILD = "hz-fast-finite-d-795ee7f105d2-20261222"
FIXTURES = ROOT / "tests/fixtures/hz-r105"
MANIFEST = ROOT / "scripts/deploy/deployment-source-manifest.py"
CASES = ("success", "registration", "journal", "compose", "engine", "bytes", "abort", "detached",
         "lost", "trigger", "retag", "mount", "startup", "health", "writer", "index", "profile")


def manifest(root, revision):
    path = root / ".deployment-source.json"
    subprocess.run([sys.executable, "-IB", MANIFEST, "--create", "--root", root,
                    "--manifest", path, "--revision", revision], check=True, capture_output=True)
    return json.loads(path.read_bytes())["sourceTreeSha256"]


def writer_digest(stage):
    h = hashlib.sha256()
    for stem in ("archive-reclaim-service", "index", "progressive-archive-reclaim",
                 "progressive-archive-service", "progressive-delivery-selection",
                 "progressive-publication-selection", "progressive-worker-archive-delivery", "remote-solver",
                 "retention-service", "worker-retirement", "worker-retirement-original-media",
                 "original-media-custody-client"):
        name = f"apps/sweeper/src/{stem}.ts"
        h.update(name.encode() + b"\0" + (stage / name).read_bytes() + b"\0")
    return h.hexdigest()


def release_fixture(root, env, fault):
    original = root / "releases" / (R105 + "-" + TREE[:16])
    original.mkdir(parents=True)
    with subprocess.Popen(["git", "archive", R105], cwd=ROOT, stdout=subprocess.PIPE,
                          env={**os.environ, "GIT_NO_LAZY_FETCH": "1", "GIT_NO_REPLACE_OBJECTS": "1"}) as archive:
        with tarfile.open(fileobj=archive.stdout, mode="r|") as files:
            files.extractall(original, filter="data")
        assert archive.wait() == 0
    assert manifest(original, R105) == TREE
    app, settings = Path(env["APP_DIR"]), Path(env["ENV_FILE"])
    app.rename(root / "unused-initial-app")
    app.symlink_to(original)
    (original / ".env.deploy").symlink_to(settings)
    settings.write_text(settings.read_text().replace("old-build", BUILD) +
                        f"OPENCFD2606_ENGINE_SOURCE_REVISION={R105}\nOPENCFD2606_NUMERICS_REVISION=2\n"
                        "OPENCFD2606_EXECUTION_POOL=openfoam-opencfd-2606-numerics-2\n")
    override = settings.with_name("docker-compose.remote-solver.yml")
    override.chmod(0o600)
    config = _compose_config(96)
    servers = json.loads((FIXTURES / "services.json").read_bytes())
    for name in ("api", "worker", "sweeper"):
        config["services"][name].setdefault("environment", {}).update(servers[name]["nonSecretEnv"])
    config["name"] = "hz-solver2"
    config["services"]["sweeper"]["build"] = {"target": "sweeper"}
    (root / "config.json").write_text(json.dumps(config))
    shutil.copyfile(FIXTURES / "services.json", root / "services.json")
    shutil.copyfile(FIXTURES / "docker.py", root / "bin/docker")
    (root / "bin/docker").chmod(0o755)
    (root / "bin/curl").write_text(r"""#!/usr/bin/env bash
set -eu
case "${!#}" in
    http://127.0.0.1:3100/health) role=web ;;
    http://127.0.0.1:4000/health) role=api ;;
    *) exit 99 ;;
esac
if [[ "$FAKE_HZ_FAULT" == health && -f "$AIRFOILS_PRO_STATE_DIR/../replaced" ]]; then role=wrong; fi
printf '{"ok":true,"service":"aerodb-%s"}\n200\tapplication/json; charset=utf-8' "$role"
""")
    revision = env["EXPECTED_SOURCE_REVISION"]
    stage = root / ("hz-r106-" + revision[:12] + ".Review01") / "source"
    stage.parent.mkdir(mode=0o700)
    Path(env["STAGING_DIR"]).rename(stage)
    for folder in ("scripts/deploy", "apps/sweeper/src", "packages/db"):
        shutil.copytree(ROOT / folder, stage / folder, dirs_exist_ok=True,
                        ignore=shutil.ignore_patterns("node_modules", "__pycache__", "dist", "coverage"))
    shutil.copy2(ROOT / "docker-compose.deploy.yml", stage / "docker-compose.deploy.yml")
    if fault == "success":
        # An independently reviewed later change must use fresh writer AND tree pins.
        with (stage / "apps/sweeper/src/worker-retirement.ts").open("a") as source:
            source.write("\n// Successor-specific change in this fixture.\n")
    env.update(STAGING_DIR=str(stage), HZ_CONTROL_TRANSFER_FROM=R105, FAKE_HZ_SOURCE=str(original),
               HZ_CONTROL_SWEEPER_ID=servers["sweeper"]["id"], FAKE_HZ_BUILD=BUILD,
               HZ_CONTROL_TRANSFER_TARGET_TREE_SHA256=manifest(stage, revision),
               HZ_CONTROL_TRANSFER_TARGET_WRITER_SHA256=writer_digest(stage), FAKE_HZ_FAULT=fault,
               HZ_CONTROL_ENV_SHA256=hashlib.sha256(settings.read_bytes()).hexdigest(),
               HZ_CONTROL_OVERRIDE_SHA256=hashlib.sha256(override.read_bytes()).hexdigest(),
               FAKE_WORKSPACE=str(ROOT), LOCK_FILE=str(root.parents[1] / "tmp/airfoils-pro-deploy.lock"))
    Path(env["LOCK_FILE"]).parent.mkdir()
    return stage, original


def database(original, env):
    def sql(statement):
        return subprocess.check_output(["psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-c", statement],
                                       text=True, env=env).strip()

    assert sql("SELECT current_database()") == env["PGDATABASE"]
    assert sql("SELECT to_regclass('drizzle.__drizzle_migrations') IS NULL") == "t"
    # Both migrations run the actual release's entry point. Only dependencies
    # are shared with the offline installation in the test worktree.
    for folder in ("", "packages/db"):
        (original / folder / "node_modules").symlink_to(ROOT / folder / "node_modules")
    subprocess.run(["node", "--import", "tsx", "packages/db/src/migrate.ts"],
                   cwd=original, env=env, check=True, stdout=subprocess.DEVNULL)
    assert sql("SELECT count(*) FROM drizzle.__drizzle_migrations WHERE created_at>=1797879600000") == "8"
    sql("""INSERT INTO sweeper_state (id,enabled,cpu_slots,max_concurrent_jobs) VALUES (1,false,96,96)
           ON CONFLICT(id) DO UPDATE SET enabled=false,cpu_slots=96,max_concurrent_jobs=96;
        UPDATE sync_api_settings SET enabled=true,remote_solver_enabled=true,remote_solver_cpu_budget=96,
          remote_solver_auth_token='fixture-only',upstream_base_url='https://fixture.invalid',
          instance_id='2d8e363d-9698-4234-bfdc-e0527d6fb70b',
          remote_solver_registered_id='b4276a63-7bda-431c-b796-de5eb1366094' WHERE id=1;
        UPDATE sync_api_permissions SET can_fetch=data_type='sweeps',
          can_push=data_type IN ('evidence_artifacts','result_media');
        UPDATE solver_execution_pools SET enabled=routing_key='openfoam-opencfd-2606-numerics-2',
          capacity_limit=CASE WHEN routing_key='openfoam-opencfd-2606' THEN 96 END;""")
    return sql


@pytest.mark.skipif(os.environ.get("HZ_SWEEPER_DISPOSABLE_DB") != "1", reason="one empty Coordinator case DB per test")
@pytest.mark.parametrize("fault", CASES)
def test_hz_r105_sweeper_transfer(tmp_path, fault):
    assert os.environ["PGDATABASE"].startswith("dc2_case_") and os.environ["DATABASE_URL"]
    root = tmp_path / "opt/airfoils-pro"
    env, _ = _hz_control_env(root)
    env.pop("PGOPTIONS")
    stage, original = release_fixture(root, env, fault)
    sql = database(original, env)
    state = root / "state"
    marker = state / "hz-control-transfer.json"
    files = [state / ".env.deploy", state / "docker-compose.remote-solver.yml",
             original / ".deployment-source.json", stage / ".deployment-source.json"]
    saved = [(f.stat().st_ino, f.stat().st_mode, f.read_bytes()) for f in files]
    if fault == "registration":
        sql("UPDATE sync_api_settings SET remote_solver_registered_id=gen_random_uuid()")
    if fault == "journal":
        sql("UPDATE drizzle.__drizzle_migrations SET hash=repeat('a',64) WHERE created_at=1797879600000")
    if fault == "index":
        sql("DROP INDEX sim_jobs_closed_progressive_first_attempt_idx")
    if fault == "writer":
        env["HZ_CONTROL_TRANSFER_TARGET_WRITER_SHA256"] = "0"*64
    if fault == "profile":
        env["HZ_CONTROL_OVERRIDE_SHA256"] = "0"*64

    def invoke(*args, **changes):
        return subprocess.run(["/bin/bash", *args], env={**env, **changes}, cwd=root,
                              capture_output=True, text=True, timeout=180)

    promote = stage / "scripts/deploy/promote-and-redeploy.sh"
    if fault == "success":
        for changes in ({"HZ_CONTROL_TRANSFER_TARGET_TREE_SHA256": "0"*64},
                        {"HZ_CONTROL_TRANSFER_CUTOVER": "0"*40}, {"HZ_CONTROL_SWEEPER_ID": "f"*64},
                        {"HZ_CONTROL_TRANSFER_FROM": "0"*40}, {"DEPLOY_OPENFOAM_SERVICES": "1"},
                        {"HZ_CONTROL_ENV_SHA256": ""}):
            assert invoke(promote, **changes).returncode != 0
            assert not marker.exists() and (root / "app").resolve() == original
    result = invoke(promote)
    output = result.stdout + result.stderr
    assert "fixture-only" not in output
    assert saved == [(f.stat().st_ino, f.stat().st_mode, f.read_bytes()) for f in files]
    assert (result.returncode == 0) == (fault == "success"), output
    assert sql("SELECT enabled OR cpu_slots<>96 FROM sweeper_state") == "f"
    assert sql("SELECT count(*) FROM drizzle.__drizzle_migrations WHERE created_at>=1797879600000") == (
        "9" if fault in ("success", "lost", "trigger", "retag", "mount", "startup", "health") else "8"), output
    held = fault in ("detached", "lost", "trigger", "retag", "mount", "startup", "health")
    assert sql("SELECT remote_solver_transfer_paused FROM sync_api_settings") == ("t" if held else "f"), output
    assert marker.exists() == held, output
    if fault in ("registration", "journal", "compose", "engine", "writer", "index", "profile"):
        assert (root / "app").resolve() == original and not (root / "built").exists(), output
        assert {"registration": "unexpected R105 registration", "journal": "schema differs", "compose": "configuration changed",
                "writer": "writer differs from review", "index": "missing prerequisite index", "profile": "state file changed",
                "engine": "protected HZ service changed"}[fault] in output, output
        return
    assert (root / "built").is_file(), output
    if fault == "bytes":
        assert "installed code or migrations differ" in output and not (root / "intent").exists(), output
        return
    calls = (root / "docker.calls").read_text().splitlines()
    writes = [c for c in calls if c.split()[0] in ("build", "stop", "start", "up", "run")]
    assert [c.split()[0] for c in writes] == ["build", "stop", "run"] + (
        ["start"] if fault == "abort" else ["up"] if fault in ("success", "mount", "startup", "health") else []), output
    assert all(("sweeper" in call or call == "start " + env["HZ_CONTROL_SWEEPER_ID"])
               and "--force-recreate" not in call for call in writes)
    assert (root / "stopped").exists() == (fault in ("detached", "lost", "trigger", "retag"))
    intent = json.loads((root / "intent").read_bytes())
    assert intent["version"] == 3 and intent["phase"] == "sweeper-only" and intent["source"] == R105
    assert intent["sourceTree"] == TREE and intent["stage"] == stage.parent.name
    assert intent["replacement"] == env["HZ_CONTROL_TRANSFER_TARGET_WRITER_SHA256"]
    assert intent["tree"] == env["HZ_CONTROL_TRANSFER_TARGET_TREE_SHA256"] and intent["prior"] is False
    if held:
        assert marker.read_bytes() == (root / "intent").read_bytes()
    if fault == "success":
        assert "HZ sweeper-only transfer verified" in output
        assert sql("SELECT count(*) FROM progressive_publication_rechecks") == "0"
        assert invoke(promote).returncode != 0
    if fault in ("startup", "mount", "health"):
        raw = marker.read_bytes()
        reconcile = (root / "app/scripts/deploy/vps-redeploy.sh", "--reconcile-hz-transfer")
        pin = hashlib.sha256(raw).hexdigest()
        assert invoke(*reconcile, HZ_CONTROL_TRANSFER_RECONCILE="0"*64).returncode != 0
        assert invoke(*reconcile, HZ_CONTROL_TRANSFER_RECONCILE=pin,
                      HZ_CONTROL_TRANSFER_TARGET_WRITER_SHA256="0"*64).returncode != 0
        assert marker.read_bytes() == raw
        recovery = invoke(*reconcile, HZ_CONTROL_TRANSFER_RECONCILE=pin)
        assert (recovery.returncode == 0) == (fault == "startup"), recovery.stdout + recovery.stderr
        assert marker.exists() == (fault != "startup")
        assert sql("SELECT remote_solver_transfer_paused FROM sync_api_settings") == ("f" if fault == "startup" else "t")
        assert (root / "docker.calls").read_text().count("up -d ") == 1
