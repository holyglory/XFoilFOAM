from __future__ import annotations

import fcntl
import os
from pathlib import Path
import shutil
import subprocess
import time

import pytest


ROOT = Path(__file__).resolve().parents[1]
PRUNE = ROOT / "scripts" / "deploy" / "airfoils-docker-storage-prune"


def _fake_docker(bin_dir: Path) -> Path:
    bin_dir.mkdir()
    log = bin_dir / "docker.log"
    executable = bin_dir / "docker"
    executable.write_text(
        """#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >>"$DOCKER_LOG"
case "${1:-} ${2:-}" in
  "image prune"|"builder prune")
    printf 'Total reclaimed space: 0B\n'
    ;;
  *)
    printf 'unexpected fake docker invocation: %s\n' "$*" >&2
    exit 64
    ;;
esac
"""
    )
    executable.chmod(0o755)
    return log


def _tree(path: Path, label: str) -> Path:
    path.mkdir(parents=True)
    (path / "payload.txt").write_text(label)
    return path


def _age(path: Path, *, hours: int) -> None:
    timestamp = time.time() - hours * 60 * 60
    os.utime(path, (timestamp, timestamp))


def _prune_env(tmp_path: Path, deploy_root: Path, **extra: str) -> dict[str, str]:
    fake_bin = tmp_path / "bin"
    docker_log = _fake_docker(fake_bin)
    docker_root = tmp_path / "docker-root"
    docker_root.mkdir()
    deploy_lock = tmp_path / "deploy.lock"
    deploy_lock.touch(mode=0o444, exist_ok=True)
    deploy_lock.chmod(0o444)
    return os.environ | {
        "PATH": f"{fake_bin}:{os.environ['PATH']}",
        "DOCKER_LOG": str(docker_log),
        "DOCKER_ROOT_DIR": str(docker_root),
        "DOCKER_PRUNE_LOCK_FILE": str(tmp_path / "cleanup.lock"),
        "AIRFOILS_PRO_DEPLOY_LOCK_FILE": str(deploy_lock),
        "AIRFOILS_PRO_DEPLOY_ROOT": str(deploy_root),
        "AIRFOILS_PRO_APP_DIR": str(deploy_root / "app"),
        "AIRFOILS_PRO_RELEASES_DIR": str(deploy_root / "releases"),
        "DEPLOYMENT_RELEASE_KEEP_COUNT": "3",
        "DEPLOYMENT_STAGING_MAX_AGE_HOURS": "24",
    } | extra


def _run_prune(env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [str(PRUNE)], env=env, text=True, capture_output=True, timeout=15
    )


def test_cleanup_bounds_releases_and_staging_without_touching_live_or_fresh_sources(
    tmp_path: Path,
) -> None:
    deploy_root = tmp_path / "airfoils-pro"
    releases = deploy_root / "releases"
    current = _tree(releases / "current-old", "current")
    newest = _tree(releases / "newest", "newest")
    previous = _tree(releases / "previous", "previous")
    expired = _tree(releases / "expired", "expired")
    partial = _tree(releases / ".materializing-expired", "partial")
    _age(current, hours=120)
    _age(newest, hours=1)
    _age(previous, hours=2)
    _age(expired, hours=3)
    _age(partial, hours=48)
    (deploy_root / "app").symlink_to(current)

    stale_paths = [
        _tree(deploy_root / "deploy-staging" / "old", "old"),
        _tree(deploy_root / "staging" / "old", "old"),
        _tree(deploy_root / "incoming" / "old", "old"),
        _tree(deploy_root / "staging-legacy", "old"),
    ]
    for path in stale_paths:
        _age(path, hours=48)
    fresh = _tree(deploy_root / "deploy-staging" / "fresh", "fresh")
    outside = _tree(tmp_path / "outside", "outside")
    (deploy_root / "staging" / "outside-link").symlink_to(outside)

    env = _prune_env(tmp_path, deploy_root)
    docker_log = Path(env["DOCKER_LOG"])
    completed = _run_prune(env)

    assert completed.returncode == 0, completed.stderr
    assert (deploy_root / "app").resolve() == current
    assert {path.name for path in releases.iterdir()} == {
        current.name,
        newest.name,
        previous.name,
    }
    assert all(not path.exists() for path in stale_paths)
    assert fresh.exists()
    assert outside.exists()
    assert (deploy_root / "staging" / "outside-link").is_symlink()
    commands = docker_log.read_text().splitlines()
    assert commands == [
        "image prune --all --force --filter until=72h",
        "builder prune --all --force --keep-storage 10GB",
    ]
    assert f"docker_root={tmp_path / 'docker-root'}" in completed.stdout
    assert "removed_trees=6" in completed.stdout


def test_exclusive_deployment_skips_all_cleanup(tmp_path: Path) -> None:
    deploy_root = tmp_path / "airfoils-pro"
    current = _tree(deploy_root / "releases" / "current", "current")
    stale = _tree(deploy_root / "deploy-staging" / "old", "old")
    _age(stale, hours=48)
    (deploy_root / "app").symlink_to(current)
    deploy_lock = tmp_path / "deploy.lock"

    env = _prune_env(tmp_path, deploy_root, DOCKER_ROOT_DIR="")
    docker_log = Path(env["DOCKER_LOG"])
    with deploy_lock.open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        completed = _run_prune(env)

    assert completed.returncode == 0, completed.stderr
    assert "A deployment is running" in completed.stdout
    assert stale.exists()
    assert not docker_log.exists()


def test_shared_reader_allows_docker_and_defers_all_source_trees(tmp_path: Path) -> None:
    root = tmp_path / "deploy"
    current = _tree(root / "releases" / "current", "live")
    (root / "app").symlink_to(current)
    expired = [
        _tree(root / path, "expired")
        for path in (
            "staging/old", "deploy-staging/old", "incoming/old", "staging-old",
            "releases/.materializing-old", "releases/previous",
        )
    ]
    for path in expired:
        _age(path, hours=96)
    env = _prune_env(tmp_path, root, DEPLOYMENT_RELEASE_KEEP_COUNT="1")
    with Path(env["AIRFOILS_PRO_DEPLOY_LOCK_FILE"]).open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        run = _run_prune(env)
        assert run.returncode == 0, run.stderr
        assert "state=deferred removed_trees=0 removed_bytes=0" in run.stdout
        assert "Docker storage cleanup complete" in run.stdout
        assert Path(env["DOCKER_LOG"]).read_text().splitlines() == [
            "image prune --all --force --filter until=72h",
            "builder prune --all --force --keep-storage 10GB",
        ]
        assert all((path / "payload.txt").is_file() for path in expired)

    run = _run_prune(env)
    assert run.returncode == 0, run.stderr
    assert "state=complete removed_trees=6" in run.stdout
    assert all(not path.exists() for path in expired)
    assert (root / "app").resolve() == current


@pytest.mark.parametrize("stage", ["image", "builder", "handoff", "source"])
def test_lock_modes_and_single_cleanup_across_processes(tmp_path: Path, stage: str) -> None:
    root = tmp_path / "deploy"
    stale = _tree(root / "staging" / "old", "expired")
    _age(stale, hours=96)
    env = _prune_env(tmp_path, root)
    # Pause immediately before the selected operation. The flock and find
    # shims forward to the real tools; the competing process uses the same inode.
    if stage == "source":
        command, condition = "find", '[ "${!#}" = "-delete" ]'
    elif stage == "handoff":
        command, condition = "flock", '[ "$1" = "-x" ] && [ "${!#}" = 8 ]'
    else:
        command, condition = "docker", f'[ "$1" = "{stage}" ]'
    real_tool = shutil.which(command, path=env["PATH"])
    assert real_tool
    gate_bin = tmp_path / "gate-bin"
    gate_bin.mkdir()
    shim = gate_bin / command
    shim.write_text(
        f'#!/usr/bin/env bash\nset -eu\nif {condition}; then\n'
        '  touch "$PRUNE_TEST_ENTERED"\n  flock -s -w 12 "$PRUNE_TEST_GATE" true\n'
        'fi\nexec "$PRUNE_TEST_TOOL" "$@"\n'
    )
    shim.chmod(0o755)
    gate = tmp_path / "gate"
    entered = tmp_path / "entered"
    env.update(
        PATH=f"{gate_bin}:{env['PATH']}",
        PRUNE_TEST_GATE=str(gate),
        PRUNE_TEST_ENTERED=str(entered),
        PRUNE_TEST_TOOL=real_tool,
    )
    with gate.open("w") as barrier:
        fcntl.flock(barrier, fcntl.LOCK_EX)
        with subprocess.Popen(
            [str(PRUNE)], env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        ) as first:
            try:
                deadline = time.monotonic() + 8
                while not entered.exists() and time.monotonic() < deadline and first.poll() is None:
                    time.sleep(0.02)
                assert entered.exists(), f"cleanup did not reach {stage}"
                with Path(env["AIRFOILS_PRO_DEPLOY_LOCK_FILE"]).open("rb") as probe:
                    if stage == "handoff":
                        # A real deployment wins the gap after Docker releases its lock.
                        fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    else:
                        with pytest.raises(BlockingIOError):
                            fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        if stage == "source":
                            with pytest.raises(BlockingIOError):
                                fcntl.flock(probe, fcntl.LOCK_SH | fcntl.LOCK_NB)
                        else:
                            fcntl.flock(probe, fcntl.LOCK_SH | fcntl.LOCK_NB)

                    second = _run_prune(env)
                    assert second.returncode == 0, second.stderr
                    assert "cleanup is already running" in second.stdout
                    fcntl.flock(barrier, fcntl.LOCK_UN)
                    stdout, stderr = first.communicate(timeout=12)
                    assert first.returncode == 0, stderr
            finally:
                fcntl.flock(barrier, fcntl.LOCK_UN)
                if first.poll() is None:
                    first.kill()
    assert len(Path(env["DOCKER_LOG"]).read_text().splitlines()) == 2
    assert stale.exists() == (stage != "source")
    assert f"state={'complete' if stage == 'source' else 'deferred'}" in stdout


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("DOCKER_PRUNE_RETENTION_HOURS", "0"),
        ("DOCKER_BUILD_CACHE_KEEP_STORAGE", "all"),
        ("DEPLOYMENT_RELEASE_KEEP_COUNT", "0"),
        ("DEPLOYMENT_STAGING_MAX_AGE_HOURS", "0"),
    ],
)
def test_cleanup_rejects_unbounded_or_malformed_settings(
    tmp_path: Path, name: str, value: str
) -> None:
    deploy_root = tmp_path / "airfoils-pro"
    deploy_root.mkdir()

    env = _prune_env(tmp_path, deploy_root, **{name: value})
    docker_log = Path(env["DOCKER_LOG"])
    completed = _run_prune(env)

    assert completed.returncode == 2
    assert "must be" in completed.stderr
    assert not docker_log.exists()


@pytest.mark.parametrize("kind", ["missing", "symlink"])
def test_cleanup_and_core_guard_refuse_missing_or_symlinked_deploy_lock(tmp_path, monkeypatch, kind):
    import importlib

    root = tmp_path / "deploy"
    root.mkdir()
    env = _prune_env(tmp_path, root)
    lock = Path(env["AIRFOILS_PRO_DEPLOY_LOCK_FILE"])
    lock.unlink()
    target = tmp_path / "unrelated-lock"
    target.write_text("preserve this inode\n")
    identity = target.stat()
    if kind == "symlink":
        lock.symlink_to(target)
    completed = _run_prune(env)
    assert completed.returncode == 2
    assert "existing non-symlink regular file" in completed.stderr
    assert not Path(env["DOCKER_LOG"]).exists()

    monkeypatch.syspath_prepend(str(ROOT / "scripts/deploy"))
    maintenance = importlib.import_module("solver_core_maintenance")
    monkeypatch.setattr(maintenance, "Path", lambda p: lock if p == "/tmp/airfoils-pro-deploy.lock" else Path(p))
    with pytest.raises(maintenance.Held, match="canonical deployment lock missing"):
        with maintenance.deploy_guard():
            pytest.fail("an unsafe deployment lock must not admit maintenance")
    assert lock.is_symlink() == (kind == "symlink")
    if kind == "missing":
        assert not lock.exists()
    else:
        assert lock.resolve() == target
    assert target.stat() == identity
    assert target.read_text() == "preserve this inode\n"


def test_core_guard_shares_the_exact_deploy_inode_and_excludes_deployment(tmp_path, monkeypatch):
    import importlib

    lock = tmp_path / "deploy.lock"
    lock.write_text("canonical inode\n")
    lock.chmod(0o444)
    before = lock.stat()
    monkeypatch.syspath_prepend(str(ROOT / "scripts/deploy"))
    maintenance = importlib.import_module("solver_core_maintenance")
    monkeypatch.setattr(maintenance, "Path", lambda p: lock if p == "/tmp/airfoils-pro-deploy.lock" else Path(p))
    with maintenance.deploy_guard(), lock.open("rb") as probe:
        assert (os.fstat(probe.fileno()).st_dev, os.fstat(probe.fileno()).st_ino) == (before.st_dev, before.st_ino)
        fcntl.flock(probe, fcntl.LOCK_SH | fcntl.LOCK_NB)
        fcntl.flock(probe, fcntl.LOCK_UN)
        with pytest.raises(BlockingIOError):
            fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
    with lock.open("rb") as deployment:
        fcntl.flock(deployment, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):
            with maintenance.deploy_guard():
                pytest.fail("an exclusive deployment must exclude maintenance")
    after = lock.stat()
    assert (after.st_dev, after.st_ino, after.st_mode, after.st_uid, after.st_gid, after.st_mtime_ns) == (
        before.st_dev, before.st_ino, before.st_mode, before.st_uid, before.st_gid, before.st_mtime_ns)
    assert lock.read_text() == "canonical inode\n"


def test_solver_core_soft_limit_is_inherited_and_reversible_for_the_exact_tree(tmp_path: Path) -> None:
    import json
    import resource
    import runpy
    import sys

    policy = runpy.run_path(str(ROOT / "scripts/deploy/solver_core_limits.py"))
    script = """import json,resource,subprocess,sys
hard=resource.getrlimit(resource.RLIMIT_CORE)[1]
start=min(8388608, hard) if hard>=0 else 8388608
resource.setrlimit(resource.RLIMIT_CORE,(start,hard))
p=subprocess.Popen([sys.executable,'-I','-S','-c','import time;time.sleep(25)'])
print(json.dumps([p.pid,start]),flush=True)
for line in sys.stdin:
 if line.strip()=='inherit':
  print(subprocess.check_output([sys.executable,'-I','-S','-c','import resource;print(resource.getrlimit(resource.RLIMIT_CORE)[0])'],text=True).strip(),flush=True)
 else:break
p.terminate();p.wait()
"""
    process = subprocess.Popen([sys.executable, "-I", "-S", "-c", script], stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, text=True, cwd=tmp_path, env={"PATH": os.defpath})
    assert process.stdin and process.stdout
    try:
        child, initial = json.loads(process.stdout.readline())
        assert initial > 0
        leader, originals = policy["inspect_tree"](process.pid)
        assert {r["pid"] for r in originals} == {process.pid, child}
        own = resource.getrlimit(resource.RLIMIT_CORE)
        actual = policy["change_tree"](process.pid, leader, originals, restore=False)
        assert not actual["held"]
        assert all(item["after"] == 0 for item in actual["verified"])
        process.stdin.write("inherit\n"); process.stdin.flush()
        assert process.stdout.readline().strip() == "0"
        # A stale recorded birth identity cannot authorize changing a new process.
        stale = [{**r, "start": r["start"]-1} for r in originals]
        assert policy["change_tree"](process.pid, leader, stale, restore=True)["verified"] == []
        restored = policy["change_tree"](process.pid, leader, originals, restore=True)
        assert all(item["after"] == initial for item in restored["verified"])
        assert resource.getrlimit(resource.RLIMIT_CORE) == own
        assert policy["inspect_tree"](process.pid)[1] == originals
    finally:
        process.stdin.write("exit\n"); process.stdin.flush(); process.wait(timeout=8)


def test_only_the_solver_compose_services_default_to_no_core_files() -> None:
    import yaml

    for name in ("docker-compose.yml", "docker-compose.deploy.yml"):
        services = yaml.safe_load((ROOT / name).read_text())["services"]
        scoped = {name for name, service in services.items() if "core" in service.get("ulimits", {})}
        assert scoped == {"worker", "worker-foundation14"}
        for name in scoped:
            limits = services[name]["ulimits"]
            assert limits["core"] == {"soft": "${AIRFOILFOAM_SOLVER_CORE_SOFT_BYTES:-0}",
                                      "hard": "${AIRFOILFOAM_SOLVER_CORE_HARD_BYTES:--1}"}
            assert limits["nofile"] == {"soft": 65536, "hard": 524288}


def _synthetic_linux_core(path):
    """An ELF structure with invented notes and bytes, never process memory."""
    import struct

    def note(kind, data):
        return struct.pack("<III", 5, len(data), kind) + b"CORE\0\0\0\0" + data
    status=bytearray(336);struct.pack_into("<h",status,12,6);struct.pack_into("<i",status,32,321)
    info=bytearray(136);struct.pack_into("<i",info,24,321);info[40:52]=b"core-fixture"
    signal=bytearray(128);struct.pack_into("<i",signal,0,6)
    notes=note(1,status)+note(3,info)+note(0x53494749,signal)
    start=64+3*56;load=start+len(notes)
    header=b"\x7fELF\x02\x01\x01"+b"\0"*9+struct.pack("<HHIQQQIHHHHHH",4,62,1,0,64,0,0,64,56,3,0,0,0)
    segments=b"".join(struct.pack("<IIQQQQQQ",kind,0,offset,0,0,size,size,4)
                      for kind,offset,size in [(4,start,len(notes)),(1,load,16),(1,load+16,16)])
    path.write_bytes(header+segments+notes+b"\0"*32)
    return path


@pytest.fixture(scope="session")
def ordinary_linux_core(tmp_path_factory):
    """Use a disposable process, or synthetic bytes for dump-free regression."""
    import resource
    d = tmp_path_factory.mktemp("ordinary-elf-core")
    if os.environ.get("SOLVER_CORE_TEST_SYNTHETIC_ONLY")=="1":
        return _synthetic_linux_core(d/"core.321")
    exe = d / "crash-fixture"
    subprocess.run(["cc", "-x", "c", "-", "-o", str(exe)],
                   input="#include <stdlib.h>\nint main(void){abort();}\n", text=True, check=True)
    def enable_core():
        _, hard = resource.getrlimit(resource.RLIMIT_CORE)
        resource.setrlimit(resource.RLIMIT_CORE, (hard, hard))
    crashed = subprocess.run([str(exe)], cwd=d, env={"PATH":os.defpath}, preexec_fn=enable_core)
    assert crashed.returncode < 0
    dumps = [f for f in d.iterdir() if f.name == "core" or f.name.startswith("core.")]
    if not dumps:
        dump = d / "core.1"
        subprocess.run(["gdb", "-nx", "-batch", "-ex", "run", "-ex", "generate-core-file "+str(dump),
                        "--args", str(exe)], cwd=d, env={"PATH":os.defpath}, check=True, capture_output=True)
        dumps = [dump]
    assert len(dumps) == 1 and dumps[0].read_bytes()[:4] == b"\x7fELF"
    return dumps[0]


@pytest.fixture(params=[("c1_u30",None,"core.321"),
                       ("c1_u90","transient_a0","core.2514084"),
                       ("c0p1_u90","transient_a0","core.3833352"),
                       ("c1_u90","transient_a12","core.321")],
                ids=["steady","native-c1","native-c0p1","transient-sibling"])
def core_case(tmp_path, monkeypatch, ordinary_linux_core, request):
    import json
    import uuid
    import importlib
    from contextlib import contextmanager
    monkeypatch.syspath_prepend(str(ROOT / "scripts/deploy"))
    m = importlib.import_module("solver_core_maintenance")
    files = importlib.import_module("solver_core_files")
    job = str(uuid.uuid4())
    condition,transient,core_name=request.param
    volume = tmp_path/"volume"/"_data"; root = volume/"jobs"/job; case=root/"cases"/condition
    if transient:case=case/transient
    case.mkdir(parents=True); (root/".execute.lock").touch()
    native_state="cancelled" if transient else "completed"
    (root/"result.json").write_text(json.dumps({"state":native_state,"polars":[{"points":[{"aoa_deg":2,"cl":0.42}]}]}))
    (root/"status.json").write_text(json.dumps({"state":native_state})); (case/"log.simpleFoam").write_text("end of fixture\n")
    dump=case/core_name;shutil.copyfile(ordinary_linux_core,dump)
    row=dict(j=job,r=dump.relative_to(root).as_posix(),**files.file_id(dump.stat()))
    class Db:
        closed=True
        refs=[]
        @contextmanager
        def fence(self, ids):
            yield {job:{"closed":self.closed,"owner":{"id":job},"refs":list(self.refs)}}
        def references(self, ids):return [{"native":job,"case":c,"ref":v}for c,v in self.refs]
        def science(self,native,owner):return {"owner":owner,"cl":0.42}
    db=Db();state=tmp_path/"state"
    def process(mode, survey=lambda *_:{}):
        return m.process_batch(db,volume,state,[row],mode,None,survey=survey,
             service_science=lambda _,j:json.loads((volume/"jobs"/j/"result.json").read_text()))
    return files,m,job,volume,case,dump,row,state,db,process


def test_core_quarantine_canary_release_and_replay_conserve_the_native_job(core_case):
    import hashlib
    f,m,j,vol,case,dump,row,state,db,process=core_case
    before=m.native_science(vol,j);signature=hashlib.sha256(dump.read_bytes()).hexdigest()
    canary=process("canary")[0]
    assert canary["state"]=="restored" and canary["sha256"]==signature and canary["allocated"]==0
    assert (dump.stat().st_dev,dump.stat().st_ino)==(row["dev"],row["ino"])
    assert hashlib.sha256(dump.read_bytes()).hexdigest()==signature
    assert canary["scientificProof"]["files"]==before
    actual=process("release")[0]
    assert actual["state"]=="released" and actual["allocated"]==row["allocated"] and not dump.exists()
    assert m.native_science(vol,j)==before and process("release")[0]["allocated"]==0


@pytest.mark.parametrize("hold",["db-open","execution-lock","manifest","db-source","diagnostic","forensic","open-fd","hardlink","symlink","parent-symlink","case-symlink","parent-mount","file-mount","wrong-inode","changed-size","non-elf","not-core-elf"])
def test_core_guards_retain_exact_or_replaced_bytes(core_case,hold,monkeypatch):
    f,m,j,vol,case,dump,row,state,db,process=core_case
    root=vol/"jobs"/j; lock=None; process_fd=None
    try:
        if hold=="db-open":db.closed=False
        elif hold=="execution-lock":
            lock=(root/".execute.lock").open("r");fcntl.flock(lock,fcntl.LOCK_EX)
        elif hold=="manifest":
            dest=case/"a2"/"evidence";dest.mkdir(parents=True)
            import json
            (dest/"evidence_manifest.json").write_text(json.dumps({"files":[{"sourcePath":row["r"]}]}))
        elif hold=="db-source":db.refs=[(row["r"].split("/")[1],{"file":"/jobs/"+j+"/files/"+row["r"]})]
        elif hold=="diagnostic":(root/".retain-solver-core-dumps").touch()
        elif hold=="forensic":(case/"incomplete_evidence_quarantine.receipt.json").write_text("{}")
        elif hold=="open-fd":
            import sys
            process_fd=subprocess.Popen([sys.executable,"-I","-c","import sys,time;f=open(sys.argv[1],'rb');print('open',flush=True);time.sleep(25)",str(dump)],stdout=subprocess.PIPE,text=True)
            assert process_fd.stdout.readline().strip()=="open"
        elif hold=="hardlink":os.link(dump,case/"also-needed")
        elif hold=="symlink":dump.rename(case/"real");dump.symlink_to("real")
        elif hold in ("parent-symlink","case-symlink"):
            parent=case if hold=="parent-symlink" else root/"cases"/row["r"].split("/")[1]
            original=parent.with_name("retained-parent");parent.rename(original);parent.symlink_to(original,target_is_directory=True)
        elif hold in ("parent-mount","file-mount"):
            mounted=(case if hold=="parent-mount" else dump).stat().st_ino
            mount=f._mount_id
            monkeypatch.setattr(f,"_mount_id",lambda fd:"other-mount" if os.fstat(fd).st_ino==mounted else mount(fd))
        elif hold=="wrong-inode":row["ino"]+=1
        elif hold=="changed-size":
            with dump.open("ab")as output:output.write(b"changed")
        elif hold=="non-elf":
            dump.write_text("scientific log");row.update(f.file_id(dump.stat()))
        elif hold=="not-core-elf":
            with dump.open("r+b")as output:output.seek(16);output.write(b"\x02\x00")
            row.update(f.file_id(dump.stat()))
        verdict=process("release")[0]
        assert verdict["state"].startswith("held") and dump.exists()
        assert not verdict.get("allocated") and (case/"log.simpleFoam").read_text()=="end of fixture\n"
    finally:
        if lock:lock.close()
        if process_fd:process_fd.terminate();process_fd.wait(timeout=4)


def test_core_name_replacement_during_claim_never_unlinks_the_replacement(core_case):
    f,m,j,volume,case,dump,row,state,db,process=core_case
    def replace():
        dump.rename(case/"raced-original")
        dump.write_bytes(b"valuable new scientific result")
    with f.locked_job(volume,j) as job:
        with pytest.raises(f.Held,match="raced"):
            f.core_action(volume,state,row,job,[],[],"stage",holders=lambda:False,
                          science_check=lambda:None,race_hook=replace)
    assert dump.read_bytes()==b"valuable new scientific result"
    assert (case/"raced-original").stat().st_ino==row["ino"]
    assert not list((volume.parent/".airfoils-solver-core-retirement").glob("*.core"))


def test_core_quarantine_keeps_both_files_when_source_reappears(core_case):
    f,m,j,volume,case,dump,row,state,db,process=core_case
    with f.locked_job(volume,j) as job:
        claim=f.core_action(volume,state,row,job,[],[],"stage",holders=lambda:False,science_check=lambda:None)
        dump.write_bytes(b"different generation")
        with pytest.raises(f.Held,match="replaced"):
            f.core_action(volume,state,row,job,[],[],"release",holders=lambda:False,science_check=lambda:None)
        assert dump.read_bytes()==b"different generation"
        assert (volume.parent/".airfoils-solver-core-retirement"/(claim["key"]+".core")).stat().st_ino==row["ino"]


def test_preexisting_native_reader_holds_the_job_even_for_a_different_file(core_case, tmp_path):
    import sys
    from solver_core_processes import open_jobs
    _,_,j,volume,case,_,row,_,_,process=core_case
    proc_root=tmp_path/"observed-proc";proc_root.mkdir();(proc_root/"self").symlink_to("/proc/self")
    child=subprocess.Popen([sys.executable,"-I","-c","import sys,time;f=open(sys.argv[1]);print(1,flush=True);time.sleep(30)",str(case/"log.simpleFoam")],stdout=subprocess.PIPE,text=True)
    try:
        assert child.stdout.readline().strip()=="1";(proc_root/str(child.pid)).symlink_to("/proc/"+str(child.pid))
        def observed(v,js,ns):return open_jobs(v,js,ns,proc_root)
        assert j in observed(volume,{j},{(row['dev'],row['ino']):j})
        assert process("release",observed)[0]["state"]=="held"
    finally:child.terminate();child.wait(timeout=4)


def _exercise_installed_worker_limit_transport(lib, project, tmp_path, monkeypatch):
    import json
    import resource
    import runpy
    import sys

    host = runpy.run_path(str(lib / "solver_core_host.py"))
    policy = runpy.run_path(str(lib / "solver_core_limits.py"))
    program = (lib / "solver_core_limits.py").read_text()
    script = """import ctypes,resource,subprocess,sys
assert ctypes.CDLL(None).prctl(15,b'celery',0,0,0)==0
hard=resource.getrlimit(resource.RLIMIT_CORE)[1]
initial=min(8388608,hard) if hard>=0 else 8388608
resource.setrlimit(resource.RLIMIT_CORE,(initial,hard))
p=subprocess.Popen([sys.executable,'-I','-c','import time;time.sleep(60)'])
print(initial,flush=True)
for line in sys.stdin:
 if line.strip()=='inherit':
  print(subprocess.check_output([sys.executable,'-I','-c','import resource;print(resource.getrlimit(resource.RLIMIT_CORE)[0])'],text=True).strip(),flush=True)
 else:break
p.terminate();p.wait()
"""
    process = subprocess.Popen([sys.executable, "-I", "-c", script], stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, text=True, cwd=tmp_path, env={"PATH": os.defpath})
    assert process.stdin and process.stdout
    try:
        initial = int(process.stdout.readline())
        assert initial > 0
        leader, live = policy["inspect_tree"](process.pid)
        assert len(live) == 2
        worker = dict(id="a" * 64, image="sha256:" + "b" * 64, started="2026-11-28T00:00:00Z",
                      project=project, service="worker", pid=process.pid, pidMode="private",
                      ulimits=[dict(Name="core", Soft=0, Hard=-1)])
        binding = {k: worker[k] for k in ("id", "image", "started", "project", "service", "pid")}
        # Many extinct generations of the same PID must remain reversible history,
        # never authorization to restore a replacement process to a retired limit.
        original = dict(worker=binding, leader=leader, rows={})
        retired = next(r for r in live if r["pid"] == process.pid)
        for index in range(2048):
            row = {**retired, "start": leader["start"] + index + 1,
                   "name": "retired-celery", "core": [initial // 2, retired["core"][1]]}
            original["rows"][f"{row['pid']}:{row['start']}"] = row
        original["rows"].update({f"{r['pid']}:{r['start']}": r for r in live})
        state = tmp_path / "limits-state"
        receipt = state / "limits" / worker["id"] / "original.json"
        host["atomic_json"](receipt, original)
        durable = receipt.read_bytes()
        assert len(durable) > 279027 and len(original["rows"]) > 1759
        pattern = tmp_path / "kernel-core-pattern"
        pattern.write_text("core\n")
        namespace = host["worker_limits"].__globals__
        monkeypatch.setitem(namespace, "Path", lambda p: pattern if str(p) == "/proc/sys/kernel/core_pattern" else Path(p))
        def container(selected, service):
            assert (selected, service) == (project, "worker")
            return worker.copy()
        monkeypatch.setitem(namespace, "container", container)
        actions = []
        lose_reply = {"disable"}
        # A disposable real tree stands in for PID 1's private container tree.
        # Execute the installed program and its actual stdin entry point in a
        # separate interpreter; only the inspection root is adapted for the fixture.
        entry = '\nif __name__ == "__main__":'
        assert program.count(entry) == 1
        bridge = f'\n_fixture_inspect_tree = inspect_tree\ndef inspect_tree(root):\n    return _fixture_inspect_tree({process.pid} if root == 1 else root)\n'
        code = program.replace(entry, bridge + entry)
        def docker(*args, input=None, timeout=30):
            assert args == ("exec", "-i", worker["id"], "python3", "-I", "-c", program)
            assert timeout == 45
            request = json.loads(input)
            actions.append(request["action"])
            if request["action"] != "inspect":
                assert len(input.encode()) > 279027
                assert {f"{r['pid']}:{r['start']}": r for r in request["rows"]} == original["rows"]
                assert request["leader"] == leader and receipt.read_bytes() == durable
            actual = subprocess.run([sys.executable, "-I", "-c", code], input=input,
                                    text=True, capture_output=True, check=True, timeout=10,
                                    env={"PATH": os.defpath})
            if request["action"] in lose_reply:
                lose_reply.remove(request["action"])
                raise subprocess.TimeoutExpired("fixture-docker", timeout)
            return actual.stdout.strip()
        monkeypatch.setitem(namespace, "docker", docker)
        own = resource.getrlimit(resource.RLIMIT_CORE)
        with pytest.raises(subprocess.TimeoutExpired):
            host["worker_limits"](project, state, "disable")
        assert receipt.read_bytes() == durable
        assert not (receipt.parent / "disable.json").exists()
        assert all(r["core"][0] == 0 for r in policy["inspect_tree"](process.pid)[1])
        worker["started"] = "2026-12-13T00:00:00Z"
        count = len(actions)
        with pytest.raises(RuntimeError, match="worker generation differs"):
            host["worker_limits"](project, state, "restore")
        assert actions[count:] == ["inspect"] and receipt.read_bytes() == durable
        worker["started"] = binding["started"]
        disabled = host["worker_limits"](project, state, "disable")
        assert not disabled["held"] and not disabled["nonzeroSurvivors"]
        process.stdin.write("inherit\n"); process.stdin.flush()
        assert process.stdout.readline().strip() == "0"
        restored = host["worker_limits"](project, state, "restore")
        assert not restored["held"] and restored["originalSha256"] == disabled["originalSha256"]
        assert receipt.read_bytes() == durable
        assert policy["inspect_tree"](process.pid)[1] == live
        assert resource.getrlimit(resource.RLIMIT_CORE) == own
    finally:
        process.communicate("exit\n", timeout=8)


@pytest.mark.parametrize("explicit_lib", [False, True])
def test_real_top_level_installer_installs_and_validates_the_solver_core_dropin(tmp_path, explicit_lib, monkeypatch):
    from shutil import which

    units=tmp_path/"units";sbin=tmp_path/"prefix"/"sbin"
    lib=tmp_path/"private library" if explicit_lib else tmp_path/"prefix"/"lib"/"airfoils-pro"/"solver-core"
    localbin=tmp_path/"commands";localbin.mkdir()
    # Exercise the actual installer and actual systemd parser without contacting
    # the host manager. Every install destination is inside this fixture.
    for cmd,body in {"id":"printf '0\\n'", "systemctl":'printf "%s\\n" "$*" >> "$FIXTURE_CTL_LOG"'}.items():
        tool=localbin/cmd;tool.write_text("#!/bin/sh\n"+body+"\n");tool.chmod(0o755)
    units.mkdir()
    # The real systemd parser must resolve the dependency in the isolated unit load path.
    (units/"docker.service").write_text("[Service]\nExecStart=/bin/true\n")
    env=os.environ|{"PATH":str(localbin)+os.pathsep+os.environ["PATH"],"SBIN_DIR":str(sbin),"SYSTEMD_DIR":str(units),
                    "SYSTEMD_UNIT_PATH":str(units)+":","RUN_INITIAL_CLEANUP":"0","FIXTURE_CTL_LOG":str(tmp_path/"ctl.log")}
    env.pop("SOLVER_CORE_COMPOSE_PROJECT",None)
    project="hz-solver2" if explicit_lib else "app"
    deployment_env=tmp_path/".env.deploy"
    deployment_env.write_text("AIRFOILFOAM_DEPLOYMENT_ROLE=remote-solver\nCOMPOSE_PROJECT_NAME=hz-solver2\n"
                              if explicit_lib else "AIRFOILFOAM_DEPLOYMENT_ROLE=hub\n")
    env["SOLVER_CORE_DEPLOY_ENV"]=str(deployment_env)
    env.pop("SOLVER_CORE_LIB_DIR",None)
    if explicit_lib:env["SOLVER_CORE_LIB_DIR"]=str(lib)
    # The parent service has a production absolute ExecStart. Override only
    # that path for systemd-analyze on test hosts without the installed binary.
    drop=units/"airfoils-docker-storage-prune.service.d";drop.mkdir()
    (drop/"fixture-exec.conf").write_text(f'[Service]\nExecStart=\nExecStart="{sbin}/airfoils-docker-storage-prune"\n')
    run=subprocess.run(["bash",str(ROOT/"scripts/deploy/install-docker-storage-prune-timer.sh")],
                       cwd=ROOT,env=env,text=True,capture_output=True)
    assert run.returncode==0,run.stderr
    assert (drop/"solver-core-maintenance.conf").read_text()==f'[Service]\nExecStartPost="{lib}/solver_core_maintenance.py" auto --project "{project}"\n'
    helper=lib/"solver_core_maintenance.py"
    assert os.access(helper,os.X_OK)
    verify=subprocess.run([which("systemd-analyze"),"verify",str(units/"airfoils-docker-storage-prune.service"),
                           str(units/"airfoils-docker-storage-prune.timer")],env=env,text=True,capture_output=True)
    assert verify.returncode==0,verify.stderr
    assert "enable --now airfoils-docker-storage-prune.timer" in (tmp_path/"ctl.log").read_text()
    _exercise_installed_worker_limit_transport(lib, project, tmp_path, monkeypatch)


def test_core_inspection_of_an_interrupted_claim_is_strictly_read_only(core_case):
    f,_,j,volume,_,dump,row,state,_,_=core_case
    with f.locked_job(volume,j) as job:
        claim=f.core_action(volume,state,row,job,[],[],"stage",holders=lambda:False,science_check=lambda:None)
        journal=state/"files"/(claim["key"]+".json")
        before=journal.read_bytes()
        view=f.core_action(volume,state,row,job,[],[],"inspect",holders=lambda:False,science_check=lambda:None)
        assert view["state"]=="pending-quarantined" and journal.read_bytes()==before and not dump.exists()
        assert f.core_action(volume,state,row,job,[],[],"restore",holders=lambda:False,science_check=lambda:None)["state"]=="restored"
    assert dump.stat().st_ino==row["ino"]


def test_core_catalog_owner_arms_match_exactly_with_and_without_postgres_indexes(monkeypatch):
    import uuid
    import json
    from collections import Counter
    monkeypatch.syspath_prepend(str(ROOT/"scripts/deploy"))
    from solver_core_database import Database
    url=os.environ.get("DATABASE_URL")
    if not url:pytest.skip("requires the governed disposable PostgreSQL component")
    class Temporary(Database):
        def query(self,sql):return super().query(sql.replace("public.","pg_temp."))
    db=Temporary(["psql",url])
    native,job,other=[str(uuid.uuid4())for _ in range(3)]
    try:
        db.query("BEGIN")
        definitions={
            "solver_evidence_artifacts":"id uuid PRIMARY KEY,sim_job_id uuid,engine_job_id text,engine_case_slug text,storage_key text,engine_url text,metadata jsonb",
            "result_attempts":"id uuid PRIMARY KEY,sim_job_id uuid,engine_job_id text,result_id uuid,engine_case_slug text,evidence_payload jsonb",
            "result_media":"result_id uuid,result_attempt_id uuid,storage_key text",
            "results":"id uuid,sim_job_id uuid",
            "solver_evidence_artifact_members":"artifact_id uuid,member_path text",
            "sim_solver_incidents":"sim_job_id uuid,metadata jsonb",
            "remote_asset_references":"local_kind text,local_row_id uuid,local_storage_key text,result_attempt_id uuid",
        }
        for name,cols in definitions.items():db.query(f"CREATE TEMP TABLE {name} ({cols})")
        for i,(sim,engine) in enumerate([(job,other),(other,native),(job,native),(other,other)]):
            db.query(f"INSERT INTO solver_evidence_artifacts VALUES ('{uuid.uuid4()}','{sim}','{engine}','c1_u30','job/cases/c1_u30/core.{i+1}',NULL,'{{}}')")
        def paths():
            rows=db.references({native:job})
            return Counter((r["native"],r["case"],r["ref"]) for r in rows)
        expected=Counter((native,"c1_u30",f"job/cases/c1_u30/core.{i}")for i in (1,2,3))
        assert paths()==expected
        db.query("CREATE INDEX core_fixture_sim ON solver_evidence_artifacts(sim_job_id) WHERE sim_job_id IS NOT NULL")
        db.query("CREATE INDEX core_fixture_engine ON solver_evidence_artifacts(engine_job_id) WHERE engine_job_id IS NOT NULL")
        assert paths()==expected
    finally:db.query("ROLLBACK");db.close()


def _partial_core_fixture(path):
    """Cut only the last populated PT_LOAD, preserving every structural byte."""
    import struct

    with path.open("r+b") as f:
        ident=f.read(16)
        if ident[4:6]!=b"\x02\x01":pytest.skip("partial canary contract is Linux x86-64 ELF")
        h=struct.unpack("<HHIQQQIHHHHHH",f.read(48))
        if h[1]!=62 or h[5]:pytest.skip("requires a kernel-written x86-64 core, not a debugger section table")
        f.seek(h[4]);headers=list(struct.iter_unpack("<IIQQQQQQ",f.read(h[9]*56)))
        nonempty=[(i,ph) for i,ph in enumerate(headers)if ph[0]==1 and ph[5]]
        index,tail=nonempty[-1];note=next(ph for ph in headers if ph[0]==4)
        assert len(nonempty)>1 and tail[2]>note[2]+note[5]
        off=note[2];pid=None
        while off+12<=note[2]+note[5]:
            f.seek(off);ns,ds,nt=struct.unpack("<III",f.read(12));desc=off+12+(ns+3)//4*4
            if nt==3 and ds>=136:
                f.seek(desc+24);pid=struct.unpack("<i",f.read(4))[0]
            off=desc+(ds+3)//4*4
        assert pid and pid>0
        f.truncate(tail[2])
    return pid,h[4]+index*56,note[2],note[5]


def test_proven_partial_kernel_dump_is_reversible_and_released_only_under_the_same_guards(core_case):
    files,_,_,_,case,dump,row,_,_,process=core_case
    pid,_,_,_=_partial_core_fixture(dump);new=case/f"core.{pid}";dump.rename(new)
    row.update(r=row["r"].rsplit("/",1)[0]+"/"+new.name,**files.file_id(new.stat()))
    canary=process("canary")[0];assert canary["state"]=="restored" and new.stat().st_ino==row["ino"]
    proof=canary["elf"];assert proof["processId"]==pid and proof["signal"]==6 and proof["trailingPartialLoadSegments"]>0
    actual=process("release")[0];assert actual["allocated"]==row["allocated"] and not new.exists()


@pytest.mark.parametrize("error",["header","program-table","note","ambiguous-machine","wrong-filename","non-load-tail"])
def test_partial_core_with_missing_structural_evidence_is_retained(core_case,error):
    import struct

    files,_,_,_,case,dump,row,_,_,process=core_case
    pid,load_entry,note,size=_partial_core_fixture(dump)
    with dump.open("r+b")as f:
        if error=="header":f.truncate(9)
        elif error=="program-table":f.truncate(65)
        elif error=="note":f.truncate(note+size-1)
        elif error=="ambiguous-machine":f.seek(18);f.write(struct.pack("<H",243))
        elif error=="non-load-tail":f.seek(load_entry);f.write(struct.pack("<I",2))
    new=case/f"core.{pid+(error=='wrong-filename')}";dump.rename(new)
    row.update(r=row["r"].rsplit("/",1)[0]+"/"+new.name,**files.file_id(new.stat()))
    item=process("release")[0]
    assert item["state"]=="held" and not item.get("allocated") and new.exists()


@pytest.mark.parametrize("relative",[
    "/cases/c1_u90/transient_a0/core.2514084", "cases/c1_u90//core.2514084",
    "cases/c1_u90/../core.2514084", "cases/c1_u90/./core.2514084",
    "cases/c1_u90/transient_a-1/core.2514084", "cases/c1_u90/transient_a00/core.2514084",
    "cases/c1_u90/transient_a0.0/core.2514084", "cases/c1_u90/transient_a1p5/core.2514084",
    "cases/c1_u90/transient_a1e1/core.2514084", "cases/c1_u90/transient_a\u0661/core.2514084",
    "cases/c1_u90/transient_a0.tmp/core.2514084", "cases/c1_u90/a0/core.2514084",
    "cases/c1_u90/evidence/core.2514084", "cases/c1_u90/transient_a0/evidence/core.2514084",
    "cases/c1_u90/transient_a0/transient_a1/core.2514084",
    "cases/c1_u90/transient_a0/core.2514084.tmp", "cases/c1_u90/transient_a0/core.0",
    "cases/not-native/transient_a0/core.2514084",
])
def test_core_subject_rejects_non_native_transient_paths(monkeypatch,relative):
    import importlib
    monkeypatch.syspath_prepend(str(ROOT/"scripts/deploy"))
    f=importlib.import_module("solver_core_files")
    row=dict.fromkeys(f.FIELDS,0)|dict(j="11111111-1111-4111-8111-111111111111",r=relative,nlink=1)
    with pytest.raises(f.Held,match="outside native"):
        f.subject(row)


def test_core_inventory_discovers_only_native_transient_siblings_without_opening_payloads(core_case,monkeypatch):
    f,m,j,volume,case,dump,row,state,_,process=core_case
    condition=volume/"jobs"/j/"cases"/row["r"].split("/")[1]
    preserved=[]
    for folder in (case,condition/"a0",condition/"transient_a-1",condition/"transient_a00",
                   condition/"transient_a0p1",condition/"transient_a3.tmp",condition/"transient_a3"/"nested"):
        folder.mkdir(parents=True,exist_ok=True)
        p=folder/(dump.name+".tmp" if folder==case else "core.123")
        p.write_bytes(b"retained non-core evidence");preserved.append(p)
    real_open=os.open
    def directory_only(path,flags,*args,**kwargs):
        assert not f.CORE.fullmatch(os.fsdecode(path)),"discovery opened a payload"
        return real_open(path,flags,*args,**kwargs)
    with monkeypatch.context()as discovery:
        discovery.setattr(os,"open",directory_only)
        rows,cursor=m.inventory_page(volume,state)
    assert rows==[row] and cursor==""
    assert process("release")[0]["state"]=="released"
    assert all(p.read_bytes()==b"retained non-core evidence" for p in preserved)


@pytest.mark.parametrize("level",["case","parent"])
def test_core_parent_substitution_during_claim_retains_both_generations(core_case,level):
    f,_,j,volume,case,dump,row,state,_,_=core_case
    parent=case if level=="parent" else volume/"jobs"/j/"cases"/row["r"].split("/")[1]
    moved=parent.with_name("displaced-native-parent")
    original=moved/dump.relative_to(parent)
    def replace():
        parent.rename(moved);dump.parent.mkdir(parents=True)
        dump.write_bytes(b"new evidence generation")
    with f.locked_job(volume,j)as job:
        with pytest.raises(f.Held,match="raced"):
            f.core_action(volume,state,row,job,[],[],"stage",holders=lambda:False,
                          science_check=lambda:None,race_hook=replace)
    assert dump.read_bytes()==b"new evidence generation" and original.stat().st_ino==row["ino"]
    assert not list((volume.parent/".airfoils-solver-core-retirement").glob("*.core"))


def test_core_discovery_discards_rows_when_a_parent_changes(core_case,monkeypatch):
    _,m,j,volume,case,dump,row,state,_,_=core_case
    real_listdir=os.listdir;changed=False
    def replace(fd):
        nonlocal changed
        names=real_listdir(fd)
        if isinstance(fd,int) and os.fstat(fd).st_ino==case.stat().st_ino and not changed:
            changed=True;case.rename(case.with_name("displaced-native-parent"))
            case.mkdir();dump.write_bytes(b"replacement evidence")
        return names
    monkeypatch.setattr(os,"listdir",replace)
    assert m.inventory_page(volume,state)==([],"") and changed
    assert dump.read_bytes()==b"replacement evidence"
    assert (case.with_name("displaced-native-parent")/dump.name).stat().st_ino==row["ino"]


@pytest.mark.parametrize("late_hold",["manifest","database","reader"])
def test_core_release_refresh_restores_transient_bytes_after_a_new_hold(core_case,late_hold):
    import json
    _,_,_,_,case,dump,row,_,db,process=core_case
    calls=0
    def survey(*_):
        nonlocal calls
        calls+=1
        if calls==2:
            if late_hold=="manifest":
                (case/"evidence_manifest.json").write_text(json.dumps({"files":[{"sourcePath":dump.name}]}))
            elif late_hold=="database":db.refs=[(row["r"].split("/")[1],{"sourcePath":row["r"]})]
            else:return {row["j"]:"new active reader"}
        return {}
    verdict=process("release",survey)[0]
    assert verdict["state"]=="held" and not verdict.get("allocated") and dump.stat().st_ino==row["ino"]


@pytest.mark.parametrize("level",["file","parent"])
def test_core_inspection_rechecks_the_named_file_and_parent_after_elf_validation(core_case,monkeypatch,level):
    f,_,j,volume,case,dump,row,state,_,_=core_case
    validate=f.elf_core
    original=case/"displaced-core" if level=="file" else case.with_name("displaced-parent")/dump.name
    def replace(fd,name):
        proof=validate(fd,name)
        if level=="file":dump.rename(original)
        else:case.rename(original.parent);case.mkdir()
        dump.write_bytes(b"new evidence generation")
        return proof
    monkeypatch.setattr(f,"elf_core",replace)
    with f.locked_job(volume,j)as job:
        with pytest.raises(f.Held,match="source changed during inspection"):
            f.core_action(volume,state,row,job,[],[],"inspect",holders=lambda:False,science_check=lambda:None)
    assert dump.read_bytes()==b"new evidence generation" and original.stat().st_ino==row["ino"]
    assert not state.exists() and not (volume.parent/".airfoils-solver-core-retirement").exists()


@pytest.mark.parametrize("mode",["inspect","canary","release","auto","stale-release"])
def test_core_operator_modes_keep_the_implementation_seal_for_native_transients(core_case,tmp_path,monkeypatch,capsys,mode):
    import json
    import sys
    from contextlib import nullcontext
    from types import SimpleNamespace

    f,m,j,volume,_,dump,row,_,db,_=core_case
    project="local-fixture";state=tmp_path/"operator"/project
    state.mkdir(parents=True)
    binding=dict(project=project,volume=str(volume),device=volume.stat().st_dev,
                 inode=volume.stat().st_ino,implementation=m.implementation())
    if mode in ("release","stale-release"):
        sealed=dict(binding,implementation="0"*64)if mode=="stale-release" else binding
        f.atomic_json(state/"qualified.json",{"binding":sealed})
    roster=tmp_path/"roster.jsonl"
    roster.write_text("\n".join(json.dumps(v)for v in [
        {"source":"synthetic-only","pathScope":"native cases"},row,
        {"finish":True,"errors":0,"verifiedElfCoreFiles":1}])+"\n")
    real_path=Path;batch=m.process_batch
    monkeypatch.setattr(m,"Path",lambda p:tmp_path/"operator" if str(p)=="/var/lib/airfoils-pro/solver-core-retention" else real_path(p))
    monkeypatch.setattr(m,"os",SimpleNamespace(**(vars(os)|{"geteuid":lambda:0})))
    monkeypatch.setattr(m,"deploy_guard",nullcontext)
    monkeypatch.setattr(m,"container",lambda *_:{"id":"fixture","ulimits":[]})
    monkeypatch.setattr(m,"result_volume",lambda _:volume)
    monkeypatch.setattr(m,"worker_limits",lambda *_:{"state":"disabled"})
    monkeypatch.setattr(db,"close",lambda:None,raising=False)
    monkeypatch.setattr(m,"Database",lambda _:db)
    monkeypatch.setattr(m,"process_batch",lambda db,vol,state,rows,action,api:
        batch(db,vol,state,rows,action,api,survey=lambda *_:{},service_science=lambda *_:{"fixture":True}))
    argv=["solver_core_maintenance.py","release" if mode=="stale-release" else mode,"--project",project]
    if mode!="auto":argv += ["--roster",str(roster),"--roster-sha256",m.digest_file(roster),"--job",j,"--relative",row["r"]]
    monkeypatch.setattr(sys,"argv",argv)
    if mode=="stale-release":
        with pytest.raises(f.Held,match="same-volume canary"):m.main()
        assert dump.stat().st_ino==row["ino"] and not (state/"files").exists()
        return
    m.main();output=json.loads(capsys.readouterr().out)
    expected={"inspect":"eligible","canary":"restored","auto":"restored","release":"released"}[mode]
    assert output["binding"]==binding and output["rows"][0]["r"]==row["r"]
    assert output["rows"][0]["state"]==expected
    if mode in ("canary","auto"):
        assert json.loads((state/"qualified.json").read_bytes())["binding"]==binding
        assert dump.stat().st_ino==row["ino"]
    if mode=="auto":
        m.main();output=json.loads(capsys.readouterr().out)
        assert output["mode"]=="release" and output["rows"][0]["state"]=="released"
    if mode=="inspect":assert not (state/"files").exists() and dump.exists()
    elif mode in ("release","auto"):assert not dump.exists()
