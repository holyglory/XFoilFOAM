#!/usr/bin/env python3
"""Host boundary double. Delegate every SQL query, migration and Node proof."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys


env = os.environ
args = sys.argv[1:]
root = Path(env["AIRFOILS_PRO_STATE_DIR"]).parent
app = root / "app"
original = Path(env["FAKE_HZ_SOURCE"])
services = json.loads((root / "services.json").read_bytes())
old = services["sweeper"]["id"]
new = env["FAKE_NEW_ID"]
tag = "hz-solver2-sweeper"
image = "sha256:" + new
fault = env["FAKE_HZ_FAULT"]
built = root / "built"
stopped = root / "stopped"
replaced = root / "replaced"
marker = root / "state/hz-control-transfer.json"
name = "hz-solver2-migrate-" + env["EXPECTED_SOURCE_REVISION"]
current = new if replaced.exists() else old
candidate = root / "image"
psql = ["psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1"]
if args[0] == "compose" and args[1] != "version":
    assert args[1:6] == ["--env-file", env["ENV_FILE"], "-p", "hz-solver2", "-f"]
    release = Path(args[6]).parent.resolve()
    assert args[7:9] == ["-f", str(root / "state/docker-compose.remote-solver.yml")]
    args = args[9:]
if args[:4] == ["exec", "-T", "postgres", "psql"]:
    assert args[4:] == [*psql[1:], "-U", "aerodb", "-d", "aerodb"]
    os.execvp("psql", psql)
if args[:2] == ["exec", "-i"] or args[:1] == ["exec"] or args[:1] == ["run"]:
    if args[0] == "exec":
        container = args[2] if args[1] == "-i" else args[1]
        assert container == current and not stopped.exists()
        source = original if container == old else candidate
    elif "--entrypoint" in args:
        assert args[1:10] == ["--rm", "-i", "--network", "none", "--read-only", "--pull=never",
                              "--entrypoint", "node", image]
        source = candidate
    else:
        source = None
    if source is not None:
        os.chdir(source)
        env["AIRFOILFOAM_BUILD_ID"] = env["FAKE_HZ_BUILD"]
        # Map the container mount point to the fixture's image filesystem.
        command = args[args.index("-e"):]
        command[1] = command[1].replace("/app/", "./")
        os.execvp("node", ["node", *command])

with (root / "docker.calls").open("a") as stream:
    print(" ".join(args), file=stream)


def sql(query):
    return subprocess.check_output([*psql, "-c", query], text=True).strip()


def inventory():
    rows = []
    for name_, info in services.items():
        labels = {"com.docker.compose.project": "hz-solver2", "com.docker.compose.service": name_}
        config = {"Labels": labels, "Env": [k + "=" + v for k, v in info["nonSecretEnv"].items()]}
        status = {"Status": info["status"], "StartedAt": info["startedAt"]}
        item = {"Id": info["id"], "Image": info["imageId"], "State": status,
                "HostConfig": info["host"], "Mounts": info["mounts"],
                "RestartCount": info["restartCount"], "Config": config}
        if name_ == "sweeper":
            config["Image"] = tag
            if stopped.exists():
                status["Status"] = "exited"
            if replaced.exists():
                item.update(Id=new, Image=image)
                status["StartedAt"] = replaced.read_text()
                labels["io.xfoilfoam.hz-control.release"] = built.read_text()
                if fault == "mount":
                    item["Mounts"][0]["RW"] = False
        elif name_ == "worker" and fault == "engine":
            item["HostConfig"]["NanoCpus"] //= 2
        rows.append(item)
    return rows


if args == ["compose", "version"]:
    print("Docker Compose version v2")
elif args == ["config", "--images", "sweeper"]:
    print("postgres:16\nredis:7\n" + tag)
elif args == ["config", "--format", "json"]:
    config = json.loads((root / "config.json").read_bytes())
    config["services"]["sweeper"]["build"]["context"] = str(release)
    if fault == "compose" and release != original:
        config["services"]["node-api"]["command"] = "drift"
    print(json.dumps(config))
elif args == ["ps", "-aq", "--no-trunc", "--filter", "label=com.docker.compose.project=hz-solver2"]:
    print("\n".join(row["Id"] for row in inventory()))
elif args == ["inspect", *[row["Id"] for row in inventory()]]:
    print(json.dumps(inventory()))
elif args == ["ps", "-aq", "--filter", "name=^/" + name + "$"]:
    if fault == "detached" and (root / "migration").exists():
        print("detached")
elif args == ["ps", "--status", "running", "-q", "sweeper"]:
    if not stopped.exists():
        print(current)
elif args == ["ps", "--all", "-q", "sweeper"]:
    print(current)
elif args == ["inspect", "--format", "{{.HostConfig.ShmSize}}", "hz-solver2-postgres-1"]:
    print(1073741824)
elif args == ["inspect", "--format", "{{.Config.Image}}", old]:
    print(tag)
elif args == ["inspect", "--format", "{{.Image}}", current]:
    print(services["sweeper"]["imageId"] if current == old else image)
elif args == ["image", "inspect", "--format", "{{.Id}}", tag]:
    if fault == "retag" and (root / "migration").exists():
        print("sha256:" + "d" * 64)
    else:
        print(image if built.exists() else services["sweeper"]["imageId"])
elif args == ["image", "inspect", "--format", '{{index .Config.Labels "io.xfoilfoam.hz-control.release"}}', image]:
    print(built.read_text())
elif args == ["build", "--build-arg", "HZ_CONTROL_RELEASE=" + env["EXPECTED_SOURCE_REVISION"] + ":"
              + env["HZ_CONTROL_TRANSFER_TARGET_TREE_SHA256"], "sweeper"]:
    assert app.resolve() != original and not built.exists() and not marker.exists()
    built.write_text(args[2].split("=", 1)[1])
    for directory in ("apps/sweeper/src", "packages/db"):
        shutil.copytree(app / directory, candidate / directory)
    for folder in ("", "packages/db"):
        (candidate / folder / "node_modules").symlink_to(Path(env["FAKE_WORKSPACE"]) / folder / "node_modules")
    if fault == "bytes":
        (candidate / "packages/db/src/progressive-publication-recheck.ts").write_text("wrong")
elif args == ["stop", "sweeper"]:
    assert sql("SELECT remote_solver_transfer_paused FROM sync_api_settings") == "t"
    assert marker.stat().st_mode & 0o777 == 0o600
    shutil.copyfile(marker, root / "intent")
    stopped.touch()
elif args == ["run", "--rm", "--no-deps", "--pull", "never", "--name", name,
              "sweeper", "node", "--import", "tsx", "packages/db/src/migrate.ts"]:
    assert stopped.exists() and marker.exists()
    assert sql("SELECT count(*) FROM pg_locks WHERE relation='result_media_repairs'::regclass "
               "AND granted AND mode='ShareLock'") == "1"
    conflict = subprocess.run([*psql, "-c", "BEGIN; LOCK TABLE result_media_repairs IN ROW EXCLUSIVE MODE NOWAIT"],
                              capture_output=True, text=True)
    assert conflict.returncode and "could not obtain lock" in conflict.stderr
    with (root / "migration").open("x") as stream:
        print(name, file=stream)
    if fault in ("abort", "detached"):
        sys.exit(43)
    subprocess.run(args[-4:], cwd=candidate, check=True)
    if fault == "lost":
        sys.exit(43)
    if fault == "trigger":
        sql("ALTER TABLE progressive_model_publications DISABLE TRIGGER publication_recheck_proved")
elif args == ["start", old]:
    assert fault == "abort" and stopped.exists()
    stopped.unlink()
elif args == ["up", "-d", "--no-deps", "--no-build", "--pull", "never", "sweeper"]:
    assert stopped.exists() and not replaced.exists()
    assert sql("SELECT max(created_at) FROM drizzle.__drizzle_migrations") == "1797975000000"
    assert sql("SELECT remote_solver_transfer_paused FROM sync_api_settings") == "t"
    stopped.unlink()
    replaced.write_text(sql("""SELECT to_char(clock_timestamp() AT TIME ZONE 'utc',
        'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')"""))
    sql('UPDATE sweeper_state SET "lastTickCompletedAt"=now(), "heartbeatAt"=now()')
    if fault == "startup":
        sys.exit(45)
else:
    raise SystemExit("unapproved Docker operation")
