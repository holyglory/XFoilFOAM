"""Run the actual HZ maintenance lifecycle against disposable PostgreSQL."""

import importlib.util
import fcntl
import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from uuid import uuid4

import pytest
from test_deploy_sweeper_state import _compaction_harness

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts/deploy"
FIXTURE = ROOT / "tests/fixtures/hz-rewrite/runtime.py"


def read_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


ops = read_module("hz_operator", SCRIPTS / "rewrite-hz-worker-reports.py")
boundary = read_module("test_rewrite_host", FIXTURE)


def sql(q):
    return subprocess.check_output(
        [
            "psql",
            "-XwqAt",
            "-v",
            "ON_ERROR_STOP=1",
            "-d",
            os.environ["DATABASE_URL"],
            "-c",
            q,
        ],
        text=True,
    ).strip()


@pytest.fixture(scope="module")
def database():
    if os.environ.get("HZ_REPORT_REWRITE_DISPOSABLE") != "1":
        pytest.skip("requires the hz-worker-report-rewrite disposable PostgreSQL graph")
    if not all(os.environ.get(name) for name in ("PGHOST", "PGPORT", "DATABASE_URL")):
        pytest.fail(
            "The disposable rewrite graph must supply PGHOST, PGPORT and DATABASE_URL"
        )
    if (
        sql(
            "SELECT count(*) FROM pg_class WHERE relnamespace='public'::regnamespace AND relkind='r'"
        )
        != "0"
    ):
        pytest.fail("Expected an empty, isolated PostgreSQL schema")
    sql("""CREATE TABLE progressive_worker_reports (sim_job_id uuid,sequence bigint, report jsonb NOT NULL,
         content_signature text, result_payload_hash text,archive_bundle_id uuid, archived_at timestamptz,
         acknowledged_at timestamptz,PRIMARY KEY(sim_job_id,sequence)) WITH (autovacuum_enabled=false,toast.autovacuum_enabled=false);
         CREATE INDEX fixture_reports_sequence ON progressive_worker_reports(sequence);
         CREATE TABLE progressive_report_result_payloads(content_hash text PRIMARY KEY,result jsonb);
         CREATE TABLE sim_jobs(id uuid primary key,status text,engine_job_id text,request_payload jsonb);
         CREATE TABLE sync_api_settings(id int,instance_id uuid,remote_solver_registered_id uuid,upstream_base_url text,
             remote_solver_enabled boolean,remote_solver_transfer_paused boolean,remote_solver_heartbeat_interval_seconds int);
         INSERT INTO sync_api_settings VALUES(1,gen_random_uuid(),gen_random_uuid(),'https://upstream.invalid',true,false,10);
         CREATE TABLE registered_remote_solvers(id uuid PRIMARY KEY,instance_id uuid,revoked_at timestamptz);
         INSERT INTO registered_remote_solvers SELECT remote_solver_registered_id,instance_id,NULL FROM sync_api_settings;
         CREATE TABLE sync_sweep_promises(id uuid,status text,"expiresAt" timestamptz,registered_solver_id uuid,request_payload jsonb);
         INSERT INTO sync_sweep_promises SELECT gen_random_uuid(),'active',now()+interval '2 days',id,'{}' FROM registered_remote_solvers;
         CREATE TABLE progressive_worker_evidence_delivery_claims(claim_expires_at timestamptz);
         CREATE TABLE sweeper_state(id integer,enabled boolean);
         INSERT INTO sweeper_state VALUES(1,true);
         CREATE TABLE solver_execution_pools(id uuid primary key,enabled boolean);
         INSERT INTO solver_execution_pools VALUES(gen_random_uuid(),true);
         CREATE TABLE progressive_worker_staging_copies(sim_job_id uuid,sequence bigint,source_sequence bigint,PRIMARY KEY(sim_job_id,sequence));""")
    for table in [
        t[0]
        for t in ops.host.SOURCES.values()
        if t[0]
        not in ("progressive_worker_reports", "progressive_report_result_payloads")
    ]:
        sql(f"""CREATE TABLE {table}(id uuid PRIMARY KEY,sim_job_id uuid,result_attempt_id uuid,result_id uuid,
             sequence bigint,source_kind text,member_kind text,point_content_signature text,evidence_payload jsonb,archive_id uuid)""")
    # Real force histories have a JSONB time-series column named t.
    sql("ALTER TABLE force_history ADD COLUMN t jsonb")
    return True


@pytest.fixture
def runtime(tmp_path, monkeypatch, database):
    # The fixture reuses the hub's existing stop/start/error-injection boundary.
    env = _compaction_harness(tmp_path, (True, False, True, False))
    ids = json.loads(env["COMPACTION_IDS"])
    ids["redis"] = "e" * 64
    ids["worker-foundation14"] = "f" * 64
    # The hub Docker stub reserves f*64 as a deliberate conflicting one-off. HZ
    # does not configure this optional service in this fixture.
    del ids["worker-foundation14"]
    env["COMPACTION_IDS"] = json.dumps(ids)
    states = Path(env["COMPACTION_STATES"])
    (states / "redis").write_text(
        json.dumps({"state": "running", "started": "2026-11-09T00:00:00Z"})
    )
    state_dir = Path(env["AIRFOILS_PRO_STATE_DIR"])
    override = state_dir / "docker-compose.remote-solver.yml"
    override.write_text("services: {}\n")
    override.chmod(0o600)
    env.update(
        COMPOSE_PROJECT_NAME="hz-solver2",
        COMPOSE_OVERRIDE_FILE=str(override),
        REWRITE_TEST_MOUNT=str(tmp_path),
        REWRITE_TEST_SOURCE=str(SCRIPTS),
        MAINTENANCE_TIMEOUT_SECONDS="90",
        RESTORE_TIMEOUT_SECONDS="60",
        READINESS_TIMEOUT_SECONDS="3",
    )
    env_text = """AIRFOILFOAM_DEPLOYMENT_ROLE=remote-solver
COMPOSE_PROJECT_NAME=hz-solver2
AIRFOILFOAM_EVIDENCE_BUCKET=
AIRFOILFOAM_EVIDENCE_OBJECT_PREFIX=solver-evidence/v1
AIRFOILFOAM_EVIDENCE_ZSTD_LEVEL=10
AIRFOILFOAM_EVIDENCE_REMOTE_ONLY=false
AIRFOILFOAM_CONTROL_PLANE_TOKEN=fixture-private-test-token-longer-than-32-bytes
AIRFOILFOAM_WORKER_CPU_BUDGET=4
AIRFOILFOAM_CASE_CONCURRENCY=4
AIRFOILFOAM_CELERY_CONCURRENCY=4
"""
    env_file = Path(env["ENV_FILE"])
    env_file.write_text(env_text + "COMPOSE_OVERRIDE_FILE=" + str(override) + "\n")
    # The original fixture owns the pod states. Psql cancellation is sent to
    # the real tagged backend and never to the lock holder.
    executable = tmp_path / "bin/docker"
    control = executable.with_name("docker-control")
    executable.rename(control)
    executable.write_text("""#!/usr/bin/env python3
import os,sys
args=sys.argv[1:]
if args and args[0]=='exec' and 'psql' in args:
 if os.getenv('REWRITE_TEST_ROLLBACK_LAG')=='1' and 'hz_rewrite_' in args[-1]:
  from pathlib import Path
  import time
  mark=Path(os.environ['REWRITE_TEST_MOUNT'])/'terminate-requested'
  if 'pg_terminate_backend' in args[-1]:mark.write_text(str(time.monotonic()))
  if 'SELECT count(*) FROM pg_stat_activity' in args[-1] and (not mark.exists() or time.monotonic()-float(mark.read_text())<1.6):
   print(1);sys.exit(0)
 opts=next(x[10:] for x in args if x.startswith('PGOPTIONS='))
 os.environ['PGOPTIONS']=opts;a=args[args.index('psql')+1:]
 i=a.index('-d');a[i+1]=os.environ['DATABASE_URL'];i=a.index('-U');del a[i:i+2]
 os.execv('/usr/bin/psql',['psql',*a])
os.execv(os.path.join(os.path.dirname(sys.argv[0]),'docker-control'),['docker-control',*args])
""")
    executable.chmod(0o700)
    for k in (
        "COMPACTION_IDS",
        "COMPACTION_STATES",
        "REWRITE_TEST_MOUNT",
        "REWRITE_TEST_SOURCE",
    ):
        monkeypatch.setenv(k, env[k])
    env["DATABASE_URL"] = os.environ["DATABASE_URL"]
    host = read_module(
        "bounded_hz_rewrite", SCRIPTS / "hz-worker-report-rewrite-host.py"
    )
    boundary.install(host)
    run = uuid4().hex
    directory = state_dir / "worker-report-rewrite" / run
    directory.mkdir(parents=True, mode=0o700)
    for f in ops.FILES:
        shutil.copyfile(SCRIPTS / f, directory / f)
    (directory / "hz-worker-report-rewrite-host.py").write_text(f"""import runpy
runpy.run_path({str(FIXTURE)!r})['stage_entry']()
""")
    sql(
        "TRUNCATE "
        + ",".join(dict.fromkeys(t[0] for t in host.SOURCES.values()))
        + ", progressive_worker_staging_copies,sim_jobs"
    )
    job, result, attempt = str(uuid4()), str(uuid4()), str(uuid4())
    sql(f"""INSERT INTO sim_jobs VALUES('{job}','running','physical-fixture','{{"remoteProgressiveExecution":{{}}}}');
      INSERT INTO progressive_worker_reports(sim_job_id,sequence,report,content_signature)
      SELECT '{job}',i,b,encode(sha256(convert_to(b::text,'UTF8')),'hex') FROM generate_series(1,400) i
      CROSS JOIN LATERAL (SELECT jsonb_build_object('sequence',i,'result',jsonb_build_object('unknown',9007199254740993123.00,
      'samples',string_agg(md5(i::text||':'||j::text),'' ORDER BY j))) b FROM generate_series(1,512) j) x;
      DELETE FROM progressive_worker_reports WHERE sequence%4<>1;
      INSERT INTO progressive_report_result_payloads SELECT encode(sha256(convert_to('null','UTF8')),'hex'),'null';
      UPDATE progressive_worker_reports SET report='{{"sequence":1,"result":null}}',result_payload_hash=(SELECT content_hash FROM progressive_report_result_payloads) WHERE sequence=1;
      INSERT INTO result_attempts(id,result_id,sim_job_id,evidence_payload) VALUES('{attempt}','{result}','{job}','{{"channel":[1.00,null,9007199254740993]}}');
      INSERT INTO results(id,result_attempt_id) VALUES('{result}','{attempt}');
      INSERT INTO progressive_worker_evidence_attempts(id,sim_job_id,sequence,result_attempt_id,point_content_signature) VALUES(gen_random_uuid(),'{job}',1,'{attempt}','fixture');
      INSERT INTO progressive_worker_staging_copies VALUES('{job}',5,1)""")
    for table in [
        "progressive_worker_evidence_receipts",
        "progressive_worker_hub_receipts",
        "progressive_worker_report_conflicts",
        "progressive_report_archive_members",
        "progressive_report_archive_bundles",
        "result_classifications",
        "force_history",
    ]:
        sql(
            f"INSERT INTO {table}(id,result_attempt_id,sim_job_id,sequence,source_kind,member_kind,point_content_signature) VALUES(gen_random_uuid(),'{attempt}','{job}',1,'worker','report','fixture')"
        )
    sql("""UPDATE progressive_worker_reports SET archive_bundle_id=(SELECT id FROM progressive_report_archive_bundles),
           archived_at=now(),report='{"sequence":9,"storage":"archive"}' WHERE sequence=9;
           UPDATE progressive_report_archive_members SET sequence=9;
           UPDATE force_history SET t='[0.000,0.005]';""")
    # Direct job ownership also protects science before the staging receipt.
    sql(f"""WITH newer AS (INSERT INTO results(id,sim_job_id) VALUES(gen_random_uuid(),'{job}') RETURNING id)
            INSERT INTO result_attempts(id,sim_job_id,result_id) SELECT gen_random_uuid(),'{job}',id FROM newer;
            INSERT INTO result_attempts(id,sim_job_id) VALUES(gen_random_uuid(),gen_random_uuid());""")
    measured = host.measured(ids["postgres"])
    plan = {
        "run": run,
        "worker": measured,
        "identity": host.identity(measured),
        "remainingWorkSeconds": 120,
        "leaseDeadline": time.time() + 3600,
        "restoreReserve": 60,
        "identitySeconds": 30,
        "sqlSeconds": 30,
        "allReportBytes": False,
        "budget": {"floor": 4096, "replacement": None, "wal": 30 << 20, "growth": 4096},
    }
    host.dump(directory / "plan.json", plan)
    prior = {k: (states / k).read_bytes() for k in ids}
    return env, directory, host, prior


def shell(env, directory, *args):
    return subprocess.run(
        [
            "bash",
            str(directory / ops.FILES[0]),
            "--execute",
            "--hz-worker-session",
            *args,
        ],
        env=env,
        text=True,
        capture_output=True,
        timeout=90,
    )


def restored(env, prior):
    p = Path(env["COMPACTION_STATES"])
    for name, raw in prior.items():
        old = json.loads(raw)
        new = json.loads((p / name).read_text())
        assert old["state"] == new["state"], name
        if name not in ("node-api", "web", "sweeper", "media-repair"):
            assert old == new, name
    assert (
        sql(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE 'hz_rewrite_%' AND state='active'"
        )
        == "0"
    )


def test_full_shell_rewrites_only_the_worker_relation_and_restores(
    runtime, capsys, monkeypatch
):
    env, directory, host, prior = runtime
    # Stat actual main/TOAST/index files on the disposable PG server. These
    # small relations have one segment per fork.
    file_sizes = """WITH roots AS (
        SELECT oid FROM pg_class WHERE oid='public.progressive_worker_reports'::regclass
        UNION ALL SELECT reltoastrelid FROM pg_class WHERE oid='public.progressive_worker_reports'::regclass),
      relations AS (SELECT oid FROM roots UNION ALL SELECT indexrelid FROM pg_index WHERE indrelid IN (SELECT oid FROM roots)),
      files AS (SELECT pg_relation_filepath(oid)||suffix AS path FROM relations CROSS JOIN (VALUES (''),('_vm'),('_fsm')) forks(suffix))
      SELECT jsonb_object_agg(path,coalesce((pg_stat_file(path,true)).size,0)) FROM files"""
    old_files = json.loads(sql(file_sizes))
    res = shell(env, directory)
    assert res.returncode == 0, res.stdout + res.stderr
    before = json.loads((directory / "identity-before.json").read_text())
    physical = json.loads((directory / "quiesced.json").read_text())
    restored_snapshot = json.loads((directory / "resumed.json").read_text())

    def observed(before, after):
        monkeypatch.setattr(
            ops,
            "read_host",
            lambda _: json.dumps({"committed": None, "physical": [before, after]}),
        )
        return ops.status({"run": directory.name})["committed"]

    mixed = dict(
        physical,
        oid=str(physical["oid"]),
        relfilenode=str(physical["relfilenode"]),
        toastOid=str(physical["toastOid"]),
        toastFilenode=str(physical["toastFilenode"]),
        indexFiles={k: str(v) for k, v in physical["indexFiles"].items()},
    )
    assert observed(physical, mixed) is False
    assert observed(mixed, restored_snapshot) is True
    assert observed(physical, dict(mixed, toastFilenode=1)) is None
    assert observed(physical, dict(mixed, relfilenode=False)) is None
    assert observed(physical, dict(mixed, serverStartedAt="other")) is None
    assert observed(physical, dict(mixed, indexFiles={})) is None
    assert host.identity(physical) == host.identity(mixed)
    assert before == json.loads((directory / "identity-after.json").read_text())
    assert (
        before["reports"]["rows"] == 100
        and before["staged-attempts"]["rows"] == 1
        and before["staging-copies"]["rows"] == 1
    )
    assert (
        before["shared-results"]["rows"] == 1 and before["force_history"]["rows"] == 1
    )
    assert before["result-attempts"]["rows"] == before["selected-results"]["rows"] == 2
    space = json.loads((directory / "space-result.json").read_text())
    new_files = json.loads(sql(file_sizes))
    assert sum(old_files.values()) == space["beforeAllocation"]
    assert sum(new_files.values()) == space["afterAllocation"]
    retired = sorted(set(old_files) - set(new_files))
    assert retired and sum(old_files[p] for p in retired) > 0
    assert (
        sql(
            "SELECT sum(coalesce((pg_stat_file(p,true)).size,0)) FROM jsonb_array_elements_text('"
            + json.dumps(retired)
            + "'::jsonb) f(p)"
        )
        == "0"
    )
    with capsys.disabled():
        print("Disposable report allocation", json.dumps(space, sort_keys=True))
    assert space["relationBytesReturned"] > 2 * 1024**2, space
    assert (directory / "rewrite-commit.json").is_file()
    assert "exit=0" in (directory / "result").read_text()
    assert json.loads((directory / "resumed.json").read_text())["solverProcesses"] == {
        "pimpleFoam": 1
    }
    restored(env, prior)


@pytest.mark.parametrize(
    ("fault", "committed"),
    [
        ("space-before", False),
        ("wal-growth", False),
        ("changed-body", True),
        ("changed-science", True),
    ],
)
def test_refusal_and_postcommit_mismatch_preserve_services(runtime, fault, committed):
    env, directory, _, prior = runtime
    before = sql("SELECT pg_relation_filenode('progressive_worker_reports'::regclass)")
    env["REWRITE_TEST_FAULT"] = fault
    res = shell(env, directory)
    assert res.returncode != 0, res.stdout + res.stderr
    assert (directory / "rewrite-commit.json").is_file() == committed
    assert (
        sql("SELECT pg_relation_filenode('progressive_worker_reports'::regclass)")
        != before
    ) == committed
    if committed:
        assert "fingerprint mismatch" in res.stderr
        assert not (directory / "space-result.json").exists()
    elif fault == "space-before":
        assert "Insufficient available" in res.stderr
        assert not (directory / "entered-identity-before").exists()
    else:
        assert "WAL directory exceeded" in res.stderr
    restored(env, prior)


def test_rollback_confirmation_outlives_the_terminate_reply(runtime):
    env, directory, _, prior = runtime
    env.update(REWRITE_TEST_ROLLBACK_LAG="1", REWRITE_TEST_FAULT="wal-growth")
    before = sql("SELECT pg_relation_filenode('progressive_worker_reports'::regclass)")
    refused = shell(env, directory)
    assert refused.returncode != 0 and "WAL directory exceeded" in refused.stderr
    assert (Path(env["REWRITE_TEST_MOUNT"]) / "terminate-requested").exists()
    assert "recovery_failed=false" in (directory / "result").read_text()
    assert (
        sql("SELECT pg_relation_filenode('progressive_worker_reports'::regclass)")
        == before
    )
    restored(env, prior)


def test_real_access_exclusive_wait_cancel_does_not_cancel_unrelated_transaction(
    runtime,
):
    env, directory, h, prior = runtime
    tag = "hz_rewrite_" + directory.name
    lock = subprocess.Popen(
        ["psql", "-XwqAt", "-d", env["DATABASE_URL"]],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        lock.stdin.write(
            "BEGIN; LOCK TABLE public.progressive_worker_reports IN ACCESS SHARE MODE; SELECT 'held';\n"
        )
        lock.stdin.flush()
        assert lock.stdout.readline().strip() == "held"
        calls = []

        def watch():
            if not calls:
                calls.append("prelaunch")
                return
            wait = sql(
                f"SELECT count(*) FROM pg_stat_activity WHERE application_name='{tag}' AND wait_event_type='Lock'"
            )
            assert int(wait) == 1
            plan = json.loads((directory / "plan.json").read_text())
            disk = plan["worker"]["disk"]
            # Use a real filesystem reading and move the test floor up to
            # that reading. The production guard must cancel the waiting SQL.
            vfs = os.statvfs(disk["mount"])
            calls.append("low-space")
            h.check_phase_space(
                plan["worker"], {"floor": (vfs.f_bavail + 65536) * vfs.f_frsize}
            )

        def cancel():
            sql(
                f"SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name='{tag}' AND pid<>pg_backend_pid()"
            )

        before = sql(
            "SELECT pg_relation_filenode('progressive_worker_reports'::regclass)"
        )
        with pytest.raises(RuntimeError, match="Low-space cancellation"):
            argv = h.pg_command("", tag, 15, True)
            argv[1] = argv[1].replace("lock_timeout=3000", "lock_timeout=12000")
            h.run_phase(argv, h.VACUUM, 15, watch, cancel)
        # pg_cancel_backend acknowledges the signal before rollback finishes.
        # The production shell also waits for this exact transaction to end.
        deadline = time.monotonic() + 5
        while int(sql(
            f"SELECT count(*) FROM pg_stat_activity WHERE application_name='{tag}' "
            "AND datname=current_database() AND xact_start IS NOT NULL"
        )):
            assert time.monotonic() < deadline, "The cancelled rewrite still owns a transaction"
            time.sleep(0.05)
        assert (
            calls
            and sql(
                "SELECT pg_relation_filenode('progressive_worker_reports'::regclass)"
            )
            == before
        )
        lock.stdin.write("SELECT 'untouched'; ROLLBACK;\\q\n")
        lock.stdin.flush()
        assert lock.stdout.readline().strip() == "untouched"
    finally:
        lock.terminate()
        lock.wait(timeout=4)
    restored(env, prior)


def units_fixture():
    def unit(state, sub, pid, freezer="running"):
        return dict(
            LoadState="loaded",
            ActiveState=state,
            SubState=sub,
            MainPID=pid,
            FreezerState=freezer,
            FragmentPath="/etc/systemd/user/existing-unit",
            UnitFileState="enabled",
            InvocationID="original",
            ControlGroup=f"/fixture.slice/maintenance-{pid}.service",
        )

    # systemd timers have no service process or cgroup properties.
    timer = unit("active", "waiting", "0")
    del timer["ControlGroup"], timer["MainPID"]
    return {
        "airfoils-hz-bulk.service": unit("active", "running", "44"),
        "airfoils-hz-maint.service": unit("active", "running", "42", "frozen"),
        "airfoils-hz-failed.service": unit("failed", "failed", "0"),
        "airfoils-hz-maint.timer": timer,
        "airfoils-hz-idle.service": unit("inactive", "dead", "0"),
    }


def timed_readback_fixture(monkeypatch):
    timer, review, readback = (
        "airfoils-hz-worker-report-space-review-20261122.timer",
        "airfoils-hz-worker-report-space-review-20261122.service",
        "airfoils-hz-worker-report-window-readback-20261123.service",
    )
    prior = {}
    for name in (timer, review, readback):
        prior[name] = dict(
            LoadState="loaded", ActiveState="inactive", SubState="dead",
            FreezerState="running", MainPID="0", ControlGroup="",
            FragmentPath="/home/fixture/.config/systemd/user/" + name,
            UnitFileState="static", InvocationID="old-" + name,
        )
    prior[timer].update(ActiveState="active", SubState="waiting", UnitFileState="enabled")
    prior[readback].update(ActiveState="failed", SubState="failed")
    live = {n: dict(v, InvocationID="new-" + n) for n, v in prior.items()}
    live[readback].update(ActiveState="inactive", SubState="dead")
    props = {
        n: dict(
            v, Id=n, DropInPaths="", NeedDaemonReload="no", Result="success",
            ExecMainStatus="0", OnSuccess="", Triggers="", TriggeredBy="", After="",
            ActiveEnterTimestampMonotonic="0", InactiveEnterTimestampMonotonic="0",
        )
        for n, v in live.items()
    }
    props[timer].update(
        ActiveEnterTimestampMonotonic="3334122858448", Triggers=review,
        # Real systemctl humanizes this property. It is deliberately unused.
        LastTriggerUSecMonotonic="1month 1w 1d 3h 48min 35.934659s",
    )
    props[review].update(
        TriggeredBy=timer, OnSuccess=readback, After="app.slice " + timer,
        DropInPaths=prior[review]["FragmentPath"] + ".d/30-certified-parking-window.conf",
        ExecMainStartTimestampMonotonic="3334715935293",
        ExecMainExitTimestampMonotonic="3334735757753",
        InactiveEnterTimestampMonotonic="3334735757897",
    )
    props[readback].update(
        After=review + " basic.target app.slice -.mount",
        ExecMainStartTimestampMonotonic="3334735758992",
        ExecMainExitTimestampMonotonic="3334736132477",
        ActiveEnterTimestampMonotonic="3334735808933",
        InactiveEnterTimestampMonotonic="3334736132602",
    )

    def control(action, name, *args):
        if action == "cat":
            return "# " + prior[name]["FragmentPath"] + "\nfixture definition " + name
        assert action == "show", "Recovery must not control the read-only chain"
        assert args == ("--property=" + ops.READBACK_PROPERTIES,)
        return "\n".join(f"{k}={v}" for k, v in props[name].items())

    monkeypatch.setattr(ops, "ctl", control)
    monkeypatch.setattr(ops.time, "monotonic_ns", lambda: 3336000000000000)
    state = dict(units=prior, extraUnits=[], touched=[], submissionIntent=True)
    recovered = dict(
        ActiveState="failed", SubState="failed", snapshot=True,
        result=dict(operation_exit="143", exit="143", recovery_failed="false", readiness_failed="false"),
        recovered=None,
    )
    return state, live, props, recovered


@pytest.mark.parametrize("toast", [False, True])
def test_operator_cancel_releases_real_wait_and_restores_original_containers(
    runtime, monkeypatch, tmp_path, toast
):
    env, directory, host, prior = runtime
    plan = json.loads((directory / "plan.json").read_text())
    if toast:
        plan["budget"]["mode"] = "toast"
        host.dump(directory / "plan.json", plan)
    original_files = sql("""SELECT pg_relation_filenode(oid),
        pg_relation_filenode(reltoastrelid) FROM pg_class
        WHERE oid='progressive_worker_reports'::regclass""")
    original_status = ops.status
    state = {"run": directory.name}
    remote, unit = ops.location(state)
    holder = subprocess.Popen(
        ["psql", "-XwqAt", "-d", env["DATABASE_URL"]],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    server = None
    try:
        holder.stdin.write(
            "BEGIN; LOCK TABLE progressive_worker_reports IN ACCESS SHARE MODE; SELECT 'held';\n"
        )
        holder.stdin.flush()
        assert holder.stdout.readline().strip() == "held"
        server = subprocess.Popen(
            ["bash", str(directory / ops.FILES[0]), "--execute", "--hz-worker-session"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        deadline = time.monotonic() + 45
        query = (
            "SELECT count(*) FROM pg_stat_activity WHERE application_name='hz_rewrite_"
            + directory.name
            + "' AND wait_event_type='Lock'"
        )
        while sql(query) != "1":
            assert server.poll() is None and time.monotonic() < deadline
            time.sleep(0.1)

        def transport(machine, args):
            assert machine == ops.HOST
            if args == ["touch", remote + "/cancel"]:
                (directory / "cancel").touch()
            else:
                assert args == ["systemctl", "--no-block", "stop", unit]
                server.send_signal(signal.SIGTERM)

        monkeypatch.setattr(ops, "ssh", transport)
        monkeypatch.setattr(
            ops, "status", lambda _: {"ActiveState": "active", "SubState": "running"}
        )
        ops.cancel(state)
        stdout, stderr = server.communicate(timeout=40)
        assert server.returncode != 0, stdout + stderr
        assert "recovery_failed=false" in (directory / "result").read_text()
        assert not (directory / "rewrite-commit.json").exists()
        holder.stdin.write("SELECT 'still held'; ROLLBACK;\\q\n")
        holder.stdin.flush()
        assert holder.stdout.readline().strip() == "still held"
        restored(env, prior)
        if toast:
            # Resume the actual cancelled TOAST run after its operator had
            # restored all services, then lost the final checkpoint reply.
            state, live, props, _ = timed_readback_fixture(monkeypatch)
            state.update(plan)
            state["checkpointedOwners"] = {}
            run_dir = tmp_path / "operator-run"
            run_dir.mkdir()
            host.dump(run_dir / "operator.json", state)
            monkeypatch.setattr(ops, "CONTROL", tmp_path / "operator-control")
            ops.CONTROL.mkdir()
            marker = ops.CONTROL / "active-rewrite.json"
            host.dump(marker, {"run": state["run"], "directory": str(run_dir)})
            result = (directory / "result").read_bytes()
            assert b"operation_exit=0\n" not in result
            systemctl = Path(env["PATH"].split(os.pathsep)[0]) / "systemctl"
            systemctl.write_text("#!/bin/sh\nprintf '%s\\n' LoadState=loaded ActiveState=failed SubState=failed\n")
            systemctl.chmod(0o700)

            def read_transport(machine, args, **kwargs):
                assert machine == ops.HOST and args[:3] == ["python3", "-B", "-c"]
                return subprocess.check_output(
                    [sys.executable, "-B", "-c", args[3], str(directory), *args[5:]],
                    env=env, text=True,
                )

            monkeypatch.setattr(ops, "ssh", read_transport)
            monkeypatch.setattr(ops, "status", original_status)
            monkeypatch.setattr(ops, "inventory", lambda _: json.loads(json.dumps(live)))
            thaw = ops.restore_units
            monkeypatch.setattr(
                ops, "restore_units",
                lambda s, save, **kw: thaw(
                    s, save, lambda _: json.loads(json.dumps(live)),
                    lambda *_: pytest.fail("recontrolled an already restored unit"), **kw,
                ),
            )
            monkeypatch.setattr(
                ops, "launch", lambda *_a, **_kw: pytest.fail("resubmitted cancelled SQL")
            )
            monkeypatch.setattr(
                ops.audit, "query",
                lambda role, q: [json.loads(x) for x in sql("BEGIN READ ONLY;\n" + q + "\nCOMMIT;").splitlines()],
            )
            # Ordinary collection can progress after restoration without
            # resubmitting the cancelled rewrite or waiting for a quiet engine.
            sql("""INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report)
                SELECT sim_job_id,s,encode(sha256(convert_to(body::text,'UTF8')),'hex'),body
                FROM (SELECT sim_job_id,max(sequence)+1 s FROM progressive_worker_reports GROUP BY sim_job_id) x
                CROSS JOIN LATERAL (SELECT jsonb_build_object('status','running','sequence',s) body) b""")
            monkeypatch.setattr(sys, "argv", ["rewrite", "--recover", str(run_dir)])
            ops.main()
            saved = json.loads((run_dir / "operator.json").read_text())
            proof = saved["completedTimerReadbacks"][-1]
            assert proof["before"] == proof["after"]
            assert proof["prior"] == state["units"] == saved["units"]
            assert proof["serverRecovery"]["result"]["exit"] != "0"
            assert not marker.exists() and saved["touched"] == []
            assert json.loads((run_dir / "collection.json").read_text())["state"] == "observed-new-report"
            assert (run_dir / "result").read_bytes() == result == (directory / "result").read_bytes()
            assert not (directory / "rewrite-commit.json").exists()
            assert ops.status(saved)["committed"] is False
            assert original_files == sql("""SELECT pg_relation_filenode(oid),
                pg_relation_filenode(reltoastrelid) FROM pg_class
                WHERE oid='progressive_worker_reports'::regclass""")
            # A saved receipt never bypasses fresh live validation.
            props[ops.READBACK_CHAIN[-1]]["Result"] = "exit-code"
            host.dump(marker, {"run": state["run"], "directory": str(run_dir)})
            with pytest.raises(RuntimeError, match="Unexpected operator unit state"):
                ops.main()
            assert marker.exists()
            assert len(json.loads((run_dir / "operator.json").read_text())["completedTimerReadbacks"]) == 1
            restored(env, prior)
    finally:
        holder.terminate()
        holder.wait(timeout=5)
        if server and server.poll() is None:
            server.terminate()
            server.wait(timeout=40)


def test_operator_releases_only_its_captured_units_after_partial_control_failure():
    original = units_fixture()
    live = json.loads(json.dumps(original))
    state = {"units": original, "touched": [], "extraUnits": []}
    calls = []

    def control(action, name):
        calls.append((action, name))
        if action in ("stop", "start"):
            live[name].update(
                ActiveState="inactive" if action == "stop" else "active",
                SubState="dead" if action == "stop" else "waiting",
            )
        else:
            live[name]["FreezerState"] = "frozen" if action == "freeze" else "running"
            if action == "freeze":
                raise RuntimeError("client disconnected after freezing")

    discover = lambda _: live
    with pytest.raises(RuntimeError, match="disconnected"):
        ops.freeze_units(state, lambda: None, discover, control)
    assert state["touched"] == ["airfoils-hz-maint.timer", "airfoils-hz-bulk.service"]
    ops.restore_units(state, lambda: None, discover, control)
    assert live == original and state["touched"] == []
    assert calls == [
        ("stop", "airfoils-hz-maint.timer"),
        ("freeze", "airfoils-hz-bulk.service"),
        ("thaw", "airfoils-hz-bulk.service"),
        ("start", "airfoils-hz-maint.timer"),
    ]


def test_operator_will_not_thaw_a_replacement_or_start_an_originally_failed_unit():
    previous = units_fixture()
    now = json.loads(json.dumps(previous))
    now["airfoils-hz-bulk.service"].update(
        InvocationID="replacement", FreezerState="frozen"
    )
    s = {"units": previous, "touched": ["airfoils-hz-bulk.service"], "extraUnits": []}
    with pytest.raises(RuntimeError, match="recovery incomplete"):
        ops.restore_units(
            s,
            lambda: None,
            lambda _: now,
            lambda *_: pytest.fail("mutated a replacement"),
        )
    assert s["touched"]


def test_recovery_records_only_the_completed_untouched_timer_chain(monkeypatch):
    state, live, _, recovered = timed_readback_fixture(monkeypatch)
    captured = json.loads(json.dumps(state["units"]))
    saved = []
    # Neither the paused validator nor the ordinary inventory guard adopts it.
    for paused in (True, False):
        with pytest.raises(RuntimeError, match="Unexpected operator unit state"):
            ops.check_units(state, paused, lambda _: live)
    with pytest.raises(RuntimeError, match="Unexpected operator unit state"):
        ops.restore_units(state, lambda: saved.append(True), lambda _: live)
    ops.restore_units(
        state, lambda: saved.append(True), lambda _: live, recovered=recovered
    )
    assert saved == [True] and state["units"] == captured and state["touched"] == []
    proof = state["completedTimerReadbacks"][-1]
    assert proof["prior"] == captured and proof["before"] == proof["after"]
    assert proof["after"][ops.READBACK_CHAIN[-1]]["Result"] == "success"
    assert proof["serverRecovery"]["result"]["operation_exit"] == "143"
    # A previous acceptance is evidence, never authority for a later guard.
    with pytest.raises(RuntimeError, match="Unexpected operator unit state"):
        ops.check_units(state, False, lambda _: live)


@pytest.mark.parametrize("fault", [
    "unsubmitted", "server-running", "no-snapshot", "failed-recovery", "failed-readiness",
    "no-recovery", "missing-prior-invocation", "prior-inactive-timer", "readback-touched",
    "untouched-timer-invocation", "unchanged-review-invocation",
    "unchanged-readback-invocation", "prior-active-readback", "prior-live-pid",
    "prior-live-cgroup", "prior-active-review", "timer-inactive", "timer-disabled",
    "readback-active", "readback-pid", "readback-cgroup", "review-pid", "review-cgroup",
    "readback-failed", "review-failed", "readback-status", "review-status",
    "reload", "fragment", "static", "frozen", "captured-definition", "captured-dropin",
    "trigger", "triggered-by", "on-success", "ordering", "extra-success",
    "missing-start", "human-start", "before-timer", "before-review-exit",
    "exit-before-start", "inactive-before-exit", "future-exit", "changed-observation",
    "checkpointed-readback", "checkpointed-review", "extra-active-writer", "missing-chain",
    "changed-id", "other-readback",
])
def test_recovery_refuses_unproven_timer_readbacks(monkeypatch, fault):
    state, live, props, recovered = timed_readback_fixture(monkeypatch)
    timer, review, readback = ops.READBACK_CHAIN
    changes = {
        "untouched-timer-invocation": (timer, "InvocationID", state["units"][timer]["InvocationID"]),
        "unchanged-review-invocation": (review, "InvocationID", state["units"][review]["InvocationID"]),
        "unchanged-readback-invocation": (readback, "InvocationID", state["units"][readback]["InvocationID"]),
        "timer-inactive": (timer, "ActiveState", "inactive"),
        "timer-disabled": (timer, "UnitFileState", "disabled"),
        "readback-active": (readback, "ActiveState", "active"),
        "readback-pid": (readback, "MainPID", "123"),
        "readback-cgroup": (readback, "ControlGroup", "/live.service"),
        "review-pid": (review, "MainPID", "123"),
        "review-cgroup": (review, "ControlGroup", "/live.service"),
        "readback-failed": (readback, "Result", "exit-code"),
        "review-failed": (review, "Result", "exit-code"),
        "readback-status": (readback, "ExecMainStatus", "1"),
        "review-status": (review, "ExecMainStatus", "1"),
        "reload": (review, "NeedDaemonReload", "yes"),
        "fragment": (readback, "FragmentPath", "/changed/" + readback),
        "static": (readback, "UnitFileState", "transient"),
        "frozen": (readback, "FreezerState", "frozen"),
        "trigger": (timer, "Triggers", "other.service"),
        "triggered-by": (review, "TriggeredBy", "other.timer"),
        "on-success": (review, "OnSuccess", "other.service"),
        "ordering": (readback, "After", "basic.target"),
        "extra-success": (readback, "OnSuccess", "writer.service"),
        "missing-start": (readback, "ExecMainStartTimestampMonotonic", "0"),
        "human-start": (readback, "ExecMainStartTimestampMonotonic", "1month 1w"),
        "before-timer": (review, "ExecMainStartTimestampMonotonic", "3334122858447"),
        "before-review-exit": (readback, "ExecMainStartTimestampMonotonic", "3334735757752"),
        "exit-before-start": (readback, "ExecMainExitTimestampMonotonic", "3334735758991"),
        "inactive-before-exit": (readback, "InactiveEnterTimestampMonotonic", "3334736132476"),
        "future-exit": (readback, "InactiveEnterTimestampMonotonic", "9999999999999"),
        "changed-id": (readback, "Id", "other.service"),
    }
    if fault in changes:
        name, key, value = changes[fault]
        props[name][key] = value
        if key in live[name]:
            live[name][key] = value
    elif fault == "unsubmitted":
        state["submissionIntent"] = False
    elif fault == "server-running":
        recovered.update(ActiveState="active", SubState="running")
    elif fault == "no-snapshot":
        recovered["snapshot"] = False
    elif fault in ("failed-recovery", "failed-readiness"):
        recovered["result"]["recovery_failed" if fault == "failed-recovery" else "readiness_failed"] = "true"
    elif fault == "no-recovery":
        recovered = None
    elif fault == "missing-prior-invocation":
        state["units"][readback]["InvocationID"] = ""
    elif fault == "prior-inactive-timer":
        state["units"][timer].update(ActiveState="inactive", SubState="dead")
    elif fault == "readback-touched":
        state["touched"] = [readback]
    elif fault == "prior-active-readback":
        state["units"][readback].update(ActiveState="active", SubState="running")
    elif fault == "prior-live-pid":
        state["units"][readback]["MainPID"] = "123"
    elif fault == "prior-live-cgroup":
        state["units"][readback]["ControlGroup"] = "/former-writer.service"
    elif fault == "prior-active-review":
        state["units"][review].update(ActiveState="active", SubState="running")
    elif fault == "captured-definition":
        state["units"][review]["definitionSha256"] = "different"
    elif fault == "captured-dropin":
        state["units"][review]["DropInPaths"] = "/old.conf"
    elif fault == "changed-observation":
        live[readback]["InvocationID"] = "unrelated"
    elif fault in ("checkpointed-readback", "checkpointed-review"):
        state["checkpointedOwners"] = {readback if fault.endswith("readback") else review: {}}
    elif fault == "extra-active-writer":
        live["airfoils-hz-new-writer.service"] = units_fixture()["airfoils-hz-bulk.service"]
    elif fault == "missing-chain":
        del state["units"][timer]
    elif fault == "other-readback":
        for rows in (state["units"], live, props):
            rows["other-readback.service"] = rows.pop(readback)
    else:
        pytest.fail("unhandled refusal fixture")
    saves = []
    with pytest.raises(RuntimeError):
        ops.restore_units(
            state, lambda: saves.append(True), lambda _: live, recovered=recovered
        )
    assert not saves and "completedTimerReadbacks" not in state


@pytest.mark.parametrize("race", ["properties", "definition"])
def test_recovery_refuses_a_timer_chain_that_changes_during_capture(monkeypatch, race):
    state, live, props, recovered = timed_readback_fixture(monkeypatch)
    control = ops.ctl
    calls = []

    def changing(action, name, *args):
        if name == ops.READBACK_CHAIN[-1] and action == ("show" if race == "properties" else "cat"):
            calls.append(name)
            if len(calls) == 2:
                if race == "properties":
                    props[name]["InvocationID"] = "changed-during-capture"
                else:
                    return "changed definition"
        return control(action, name, *args)

    monkeypatch.setattr(ops, "ctl", changing)
    with pytest.raises(RuntimeError, match="Unexpected operator unit state"):
        ops.restore_units(state, lambda: pytest.fail("saved a racing receipt"), lambda _: live, recovered=recovered)
    assert "completedTimerReadbacks" not in state


def test_operator_refuses_to_freeze_itself_before_stopping_any_timer(monkeypatch):
    units = units_fixture()
    obs = "/fixture-control/bulk"
    units["airfoils-hz-bulk.service"]["ControlGroup"] = obs
    monkeypatch.setattr(ops, "operator_cgroups", lambda: [obs + "/child"])
    state = {"units": units, "touched": [], "extraUnits": []}
    with pytest.raises(RuntimeError, match="Run the operator outside"):
        ops.freeze_units(
            state,
            lambda: None,
            lambda _: units,
            lambda *_: pytest.fail("paused a unit"),
        )
    assert state["touched"] == []


def test_restarting_operator_writer_reports_budget_and_does_not_strand_prior_units(
    runtime, tmp_path, monkeypatch
):
    env, directory, host, prior = runtime
    writer = "airfoils-report-migration-fixture.service"
    recheck = "airfoils-report-0209-recheck-fixture.service"
    examples = units_fixture()
    units = {
        writer: examples["airfoils-hz-bulk.service"],
        recheck: examples["airfoils-hz-idle.service"],
    }
    calls = []

    def ctl(action, *args):
        if action == "list-units":
            return "\n".join(units)
        name = args[0]
        if action == "show":
            return "\n".join(f"{k}={v}" for k, v in units[name].items())
        assert name == writer and action in ("freeze", "thaw")
        calls.append((action, name))
        units[name]["FreezerState"] = "frozen" if action == "freeze" else "running"

    monkeypatch.setattr(ops, "ctl", ctl)
    initial = ops.inventory()
    monkeypatch.setattr(ops, "worker", lambda *_: host.measured(host.PG))
    monkeypatch.setattr(
        ops.audit,
        "query",
        lambda role, q: [
            json.loads(x)
            for x in sql("BEGIN READ ONLY;\n" + q + "\nCOMMIT;").splitlines()
        ],
    )
    monkeypatch.setattr(
        ops,
        "ssh",
        lambda *_a, **_kw: pytest.fail("staged or submitted a refused rewrite"),
    )

    # Real long-lived operator service shape between its restart attempts.
    def restarting():
        units[recheck].update(
            ActiveState="activating",
            SubState="auto-restart",
            MainPID="0",
            ControlGroup="",
        )

    restarting()
    output = tmp_path / "plan.json"
    monkeypatch.setattr(
        sys,
        "argv",
        ["rewrite", "--dry-run", "--growth-bytes", "0", "--output", str(output)],
    )
    ops.main()
    plan = json.loads(output.read_text())
    assert plan["workspace"]["availableBytes"] > 0 and plan["authority"]["active"] == 1
    assert (
        plan["units"][recheck]["MainPID"] == "0"
        and "activating/auto-restart" in plan["refusals"][0]
    )
    run_dir = tmp_path / "refused"
    monkeypatch.setattr(
        sys,
        "argv",
        ["rewrite", "--execute", "--growth-bytes", "0", "--run-dir", str(run_dir)],
    )
    with pytest.raises(SystemExit, match="before the pause"):
        ops.main()
    assert not run_dir.exists() and not calls
    # A transition after a different service was frozen must first release
    # that exact process, then report the independent inventory discrepancy.
    units[recheck] = dict(initial[recheck])
    state = {"units": initial, "extraUnits": [], "touched": []}
    ops.freeze_units(state, lambda: None, control=ctl)
    restarting()
    with pytest.raises(RuntimeError, match="activating/auto-restart"):
        ops.check_units(state, True)
    with pytest.raises(RuntimeError, match="activating/auto-restart"):
        ops.restore_units(state, lambda: None, control=ctl)
    assert calls == [("freeze", writer), ("thaw", writer)]
    assert state["touched"] == [] and units[writer] == initial[writer]
    restored(env, prior)


def test_short_lease_refuses_before_pausing_any_service(runtime):
    env, directory, _, prior = runtime
    p = directory / "plan.json"
    plan = json.loads(p.read_text())
    plan["leaseDeadline"] = time.time() + 15
    p.write_text(json.dumps(plan))
    res = shell(env, directory)
    assert res.returncode and "lease window" in res.stderr
    assert not (directory / "entered-quiesced").exists()
    restored(env, prior)


def test_shell_restore_after_command_error_and_orphan_recovery_preserves_original_result(
    runtime,
):
    env, directory, _, prior = runtime
    env["COMPACTION_STOP_ERROR"] = "node-api"
    env["COMPACTION_START_ERROR"] = "node-api"
    broken = shell(env, directory)
    assert broken.returncode == 18
    previous = (directory / "result").read_bytes()
    assert (
        b"recovery_failed=true" in previous
        and not (directory / "rewrite-commit.json").exists()
    )
    del env["COMPACTION_STOP_ERROR"], env["COMPACTION_START_ERROR"]
    recovered = shell(env, directory, "--restore-worker-state")
    assert recovered.returncode == 0, recovered.stderr
    assert (directory / "result").read_bytes() == previous
    assert b"recovery_failed=false" in (directory / "recovery-result").read_bytes()
    restored(env, prior)


def test_full_body_mode_and_forks_on_same_device(runtime):
    env, directory, h, prior = runtime
    f = h.measured(json.loads(env["COMPACTION_IDS"])["postgres"], census=True)
    config = dict(
        replacement=f["totalBytes"] - 1, wal=None, floor=1048576, growth=524288
    )
    assert not h.budget(f, config)["refusals"]
    mismatched = dict(f, allFilesOnVolume=False)
    assert h.budget(mismatched, config)["refusals"]
    low = dict(config, replacement=1)
    assert h.budget(f, low)["refusals"]
    retaining = dict(f, wal=dict(f["wal"], slots=1))
    assert h.budget(retaining, config)["additionalWalBytes"] >= config["replacement"]
    p = directory / "plan.json"
    plan = json.loads(p.read_text())
    plan["allReportBytes"] = True
    p.write_text(json.dumps(plan))
    r = shell(env, directory)
    assert r.returncode == 0, r.stdout + r.stderr
    space = json.loads((directory / "space-result.json").read_text())
    assert (
        0 < space["afterAllocation"] <= h.budget(f, config)["modeledReplacementBytes"]
    )
    assert (directory / "identity-before.json").read_bytes() == (
        directory / "identity-after.json"
    ).read_bytes()
    restored(env, prior)


def test_toast_scope_budgets_only_owned_auxiliary_and_requires_chunk_proof(runtime):
    env, _, host, _ = runtime
    f = host.measured(
        json.loads(env["COMPACTION_IDS"])["postgres"], census=True, toast=True
    )
    cfg = dict(mode="toast", replacement=None, wal=None, floor=1048576, growth=524288)
    space = host.budget(f, cfg)
    assert not space["refusals"]
    assert (
        space["parentTotalBytes"]
        == f["totalBytes"]
        > space["allocatedBytes"]
        == f["toastTotalBytes"]
    )
    assert space["replacementBytes"] == f["toastTotalBytes"]
    assert space["indexScratchBytes"] == max(
        f["toastIndexBytes"], f["packing"]["chunkIndexEstimate"]
    )
    assert (
        space["requiredBytes"]
        == space["replacementBytes"]
        + space["indexScratchBytes"]
        + space["additionalWalBytes"]
        + cfg["floor"]
        + cfg["growth"]
    )
    assert f["toastProofPlan"]["orderedByChunkIndex"] and f["auxiliaryFiles"]
    assert host.budget(dict(f, toastReadable=False), cfg)["refusals"]
    assert host.budget(dict(f, toastProofPlan={"orderedByChunkIndex": False}), cfg)[
        "refusals"
    ]
    assert host.budget(f, dict(cfg, replacement=1))["refusals"]
    assert host.budget(
        dict(f, disk=dict(f["disk"], freeBytes=space["requiredBytes"] - 1)), cfg
    )["refusals"]
    assert (
        host.budget(dict(f, wal=dict(f["wal"], slots=1)), cfg)["additionalWalBytes"]
        >= f["toastTotalBytes"]
    )


@pytest.mark.parametrize(
    "scenario",
    [
        "normal",
        "lost-reply",
        "checkpointed",
        "checkpointed-refusal",
        "checkpointed-second-journal-changed",
        "toast-lost-commit",
    ],
)
def test_operator_recovers_the_same_rewrite_and_witnesses_collection(
    runtime, tmp_path, monkeypatch, request, scenario
):
    env, remote, host, prior = runtime
    run_dir = tmp_path / "operator-run"
    monkeypatch.setattr(ops, "CONTROL", tmp_path / "operator-control")
    run_id = ops.uuid.UUID(remote.name)
    monkeypatch.setattr(ops.uuid, "uuid4", lambda: run_id)
    monkeypatch.setattr(ops, "worker", lambda *args: host.measured(host.PG))
    original = units_fixture()
    units = json.loads(json.dumps(original))
    freeze, thaw = ops.freeze_units, ops.restore_units
    discover = lambda extra=(): json.loads(json.dumps(units))
    submitted = []
    checks = []
    checkpointed = scenario.startswith("checkpointed")
    archive_unit = "airfoils-report-migration-qualification.service"
    checkpoint = tmp_path / "archive.json"
    second_journal = tmp_path / "late-originals.sqlite3"
    second_wal = second_journal.with_name(second_journal.name + "-wal")
    changed_second = scenario == "checkpointed-second-journal-changed"
    config = tmp_path / "checkpointed-units.json"
    processes = []

    def start_archiver():
        proc = subprocess.Popen(
            [
                sys.executable,
                "-u",
                str(FIXTURE.with_name("checkpointed_writer.py")),
                env["LOCK_FILE"],
                str(checkpoint),
            ],
            stdout=subprocess.PIPE,
            text=True,
        )
        processes.append(proc)
        assert int(proc.stdout.readline()) == len(processes)
        return proc.pid

    def stop_fixture():
        for proc in processes:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=5)

    if checkpointed:
        request.addfinalizer(stop_fixture)
        checkpoint.write_text('{"source":"same-archive","cursor":0}')
        spec = str(checkpoint)
        if changed_second:
            db = sqlite3.connect(second_journal)
            request.addfinalizer(db.close)
            assert db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
            with db:
                db.execute("CREATE TABLE progress (sequence INTEGER)")
                db.execute("INSERT INTO progress VALUES (41)")
            # Keep the real WAL in place. A change to this file alone must
            # prevent restart even though the first journal can still reopen.
            assert second_wal.is_file()
            spec = {
                "checkpoint": str(checkpoint),
                "extraCheckpoints": [str(second_journal)],
            }
        config.write_text(json.dumps({archive_unit: spec}))
        fragment = tmp_path / archive_unit
        fragment.write_text("persistent test service")
        pid = start_archiver()
        original[archive_unit] = dict(
            original["airfoils-hz-bulk.service"],
            FragmentPath=str(fragment),
            MainPID=str(pid),
            InvocationID=str(pid),
        )
        units[archive_unit] = dict(original[archive_unit])
        monkeypatch.setattr(
            ops, "definition_digest", lambda _: ops.file_witness(fragment)["sha256"]
        )
        if changed_second:
            for name in (
                "airfoils-closed-worker-originals.service",
                "airfoils-hz-registered-report-custody.service",
                "hz-closed-progressive-maintenance.service",
            ):
                assert any(
                    ops.fnmatch.fnmatchcase(name, pattern) for pattern in ops.PATTERNS
                )
                owners, reasons = ops.plan_checkpoints({}, {name: units[archive_unit]})
                assert not owners and any(name in reason for reason in reasons)

    def control(action, name):
        if name == archive_unit:
            assert action in ("stop", "start")
            if action == "stop":
                processes[-1].terminate()
                processes[-1].wait(timeout=4)
                units[name].update(ActiveState="inactive", SubState="dead", MainPID="0")
            else:
                pid = start_archiver()
                units[name].update(
                    ActiveState="active",
                    SubState="running",
                    MainPID=str(pid),
                    InvocationID=str(pid),
                )
        elif name.endswith(".timer"):
            units[name].update(
                ActiveState="active" if action == "start" else "inactive",
                SubState="waiting" if action == "start" else "dead",
            )
        else:
            units[name]["FreezerState"] = "frozen" if action == "freeze" else "running"
        if action == "thaw" and not checks:
            # A later, independent producer observation while ordinary collection
            # is back. The operator must witness this sequence through its SELECT.
            sql("""INSERT INTO progressive_worker_reports(sim_job_id,sequence,content_signature,report)
                SELECT sim_job_id,s,encode(sha256(convert_to(body::text,'UTF8')),'hex'),body
                FROM (SELECT sim_job_id,max(sequence)+1 s FROM progressive_worker_reports GROUP BY sim_job_id) x
                CROSS JOIN LATERAL (SELECT jsonb_build_object('status','running','sequence',s) body) b""")
            checks.append("new-report")

    monkeypatch.setattr(ops, "inventory", discover)
    monkeypatch.setattr(
        ops, "freeze_units", lambda s, save: freeze(s, save, discover, control)
    )
    monkeypatch.setattr(
        ops, "restore_units", lambda s, save, **kw: thaw(s, save, discover, control, **kw)
    )

    def query(role, q):
        assert role in ("hub", "worker")
        return [
            json.loads(line)
            for line in sql("BEGIN READ ONLY;\n" + q + "\nCOMMIT;").splitlines()
        ]

    monkeypatch.setattr(ops.audit, "query", query)
    systemctl = Path(env["PATH"].split(os.pathsep)[0]) / "systemctl"
    systemctl.write_text(
        "#!/bin/sh\nprintf '%s\\n' LoadState=not-found ActiveState=inactive SubState=dead\n"
    )
    systemctl.chmod(0o700)

    def transport(machine, args, text=None, seconds=30):
        assert machine == ops.HOST
        if args[0] == "env":
            assert "--server-run" in args and "--restore-worker-state" not in args
            assert not submitted
            submitted.append("rewrite")
            assert units["airfoils-hz-bulk.service"]["FreezerState"] == "frozen"
            if checkpointed:
                assert units[archive_unit]["ActiveState"] == "inactive"
                with open(env["LOCK_FILE"], "a") as lock:
                    with pytest.raises(BlockingIOError):
                        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if scenario == "checkpointed-refusal":
                env["REWRITE_TEST_FAULT"] = "space-before"
            result = shell(env, remote)
            if scenario == "checkpointed-refusal":
                assert (
                    result.returncode != 0 and "Insufficient available" in result.stderr
                )
            else:
                assert result.returncode == 0, result.stderr
            if changed_second:
                second_wal.rename(tmp_path / "held-original-wal")
            if scenario == "toast-lost-commit":
                # The database commit succeeded but its acknowledgement/marker was lost.
                (remote / "rewrite-commit.json").unlink()
                raise RuntimeError("SSH reply lost after TOAST-only commit")
            if scenario == "lost-reply":
                raise RuntimeError("SSH reply lost after submission")
            return ""
        assert args[:3] == ["python3", "-B", "-c"]
        script = args[3]
        if script == ops.STAGE:
            stage = tmp_path / "staged" / remote.name
            subprocess.run(
                [sys.executable, "-B", "-c", script, str(stage)],
                input=text,
                text=True,
                check=True,
            )
            assert all(
                (stage / n).read_bytes() == (SCRIPTS / n).read_bytes()
                for n in ops.FILES
            )
            shutil.copyfile(stage / "plan.json", remote / "plan.json")
            return ""
        return subprocess.check_output(
            [sys.executable, "-B", "-c", script, str(remote), *args[5:]],
            env=env,
            text=True,
        )

    monkeypatch.setattr(ops, "ssh", transport)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "rewrite",
            "--execute",
            "--run-dir",
            str(run_dir),
            "--growth-bytes",
            "4096",
            "--stop-free-bytes",
            "4096",
            "--identity-seconds",
            "30",
            "--rewrite-seconds",
            "30",
            *(["--checkpointed-units", str(config)] if checkpointed else []),
            *(["--toast-only"] if scenario == "toast-lost-commit" else []),
        ],
    )
    old_file = sql(
        "SELECT pg_relation_filenode('progressive_worker_reports'::regclass)"
    )
    if changed_second:
        with pytest.raises(RuntimeError, match="Stopped checkpoint changed before restart"):
            ops.main()
        assert submitted == ["rewrite"]
        assert units[archive_unit]["ActiveState"] == "inactive"
        owner = json.loads((run_dir / "operator.json").read_text())[
            "checkpointedOwners"
        ][archive_unit]
        assert owner["stopped"]["extraCheckpoints"][str(second_journal)]["wal"]["sha256"]
        (tmp_path / "held-original-wal").rename(second_wal)
        monkeypatch.setattr(sys, "argv", ["rewrite", "--recover", str(run_dir)])
        ops.main()
        assert db.execute("SELECT sequence FROM progress").fetchall() == [(41,)]
    elif scenario in ("lost-reply", "toast-lost-commit"):
        with pytest.raises(RuntimeError, match="reply lost"):
            ops.main()
    elif scenario == "checkpointed-refusal":
        with pytest.raises(RuntimeError, match="did not finish successfully"):
            ops.main()
    else:
        ops.main()
    assert submitted == ["rewrite"]
    if checkpointed:
        owner = json.loads((run_dir / "operator.json").read_text())[
            "checkpointedOwners"
        ][archive_unit]
        assert owner["beforeStop"] == owner["stopped"]
        assert owner["advancedReceipt"]["sha256"] != owner["stoppedReceipt"]["sha256"]
        assert len(processes) == 2 and owner["restoredInvocation"] == str(
            processes[-1].pid
        )
        assert json.loads(checkpoint.read_text()) == {
            "source": "same-archive",
            "cursor": 2,
        }
        assert units.pop(archive_unit)["ActiveState"] == "active"
        original.pop(archive_unit)
    assert units == original
    assert not (ops.CONTROL / "active-rewrite.json").exists()
    assert json.loads((run_dir / "operator.json").read_text())["touched"] == []
    if scenario == "checkpointed-refusal":
        assert (
            sql("SELECT pg_relation_filenode('progressive_worker_reports'::regclass)")
            == old_file
        )
        assert not (remote / "rewrite-commit.json").exists()
        restored(env, prior)
        return
    assert (
        json.loads((run_dir / "collection.json").read_text())["state"]
        == "observed-new-report"
    )
    assert json.loads((run_dir / "authority-after.json").read_text())["active"] == 1
    if scenario == "toast-lost-commit":
        operator = json.loads((run_dir / "operator.json").read_text())
        assert (
            not (run_dir / "rewrite-commit.json").exists()
            and operator["budget"]["mode"] == "toast"
        )
        before = json.loads((run_dir / "quiesced.json").read_text())
        after = json.loads((run_dir / "resumed.json").read_text())
        assert (
            before["relfilenode"] == after["relfilenode"]
            and before["parentIndexFiles"] == after["parentIndexFiles"]
        )
        assert (
            before["toastOid"] == after["toastOid"]
            and before["toastFilenode"] != after["toastFilenode"]
        )
        assert before["toastIndexFiles"] != after["toastIndexFiles"]
        assert (
            json.loads((run_dir / "identity-before.json").read_text())["toast-values"][
                "rows"
            ]
            > 0
        )
        assert (run_dir / "identity-before.json").read_bytes() == (
            run_dir / "identity-after.json"
        ).read_bytes()
        assert ops.status(operator)["committed"] is True
        mixed = dict(
            before,
            relfilenode=str(before["relfilenode"]),
            toastOid=str(before["toastOid"]),
            toastFilenode=str(before["toastFilenode"]),
        )
        assert ops.audit.rewrite_outcome(mixed, before, "toast") is False
        assert ops.audit.rewrite_outcome(mixed, after, "toast") is True
        assert ops.audit.rewrite_outcome(mixed, dict(after, oid=1), "toast") is None
        assert (
            ops.audit.rewrite_outcome(mixed, dict(after, parentIndexFiles={}), "toast")
            is None
        )
        assert (
            ops.audit.rewrite_outcome(
                mixed, dict(after, toastIndexFiles=mixed["toastIndexFiles"]), "toast"
            )
            is None
        )
        monkeypatch.setattr(sys, "argv", ["rewrite", "--recover", str(run_dir)])
        ops.main()
        assert submitted == ["rewrite"] and ops.status(operator)["committed"] is True
    else:
        assert (run_dir / "rewrite-commit.json").read_bytes() == (
            remote / "rewrite-commit.json"
        ).read_bytes()
    assert (
        json.loads((run_dir / "space-result.json").read_text())["relationBytesReturned"]
        > 0
    )
    restored(env, prior)


def test_recovery_adopts_only_a_bound_systemd_dependency_and_its_progress(
    tmp_path, monkeypatch
):
    """Older operator state: starting the captured backup also started its watcher."""
    watcher, backup = "fixture-watcher.service", "fixture-backup.service"
    example = units_fixture()["airfoils-hz-bulk.service"]
    prior = {
        n: dict(
            example,
            InvocationID="old-" + n,
            MainPID=str(i + 10),
            ControlGroup="/fixture/" + n,
        )
        for i, n in enumerate((watcher, backup))
    }
    live = {
        n: dict(v, InvocationID="new-" + n, MainPID=str(i + 110))
        for i, (n, v) in enumerate(prior.items())
    }
    props = {
        n: dict(
            v,
            ExecMainStartTimestampMonotonic=str(50000 + i * 1000),
            Wants="",
            Requires="",
            After="",
            BindsTo="",
            Restart="on-failure",
            NRestarts="0",
        )
        for i, (n, v) in enumerate(live.items())
    }
    state = {
        "units": prior,
        "extraUnits": [],
        "touched": [watcher],
        "checkpointedOwners": {},
    }
    for name in (watcher, backup):
        p = tmp_path / name
        p.write_text("saved source 7")
        first = ops.file_witness(p)
        state["checkpointedOwners"][name] = {
            "checkpoint": str(p),
            "receipt": str(p),
            "definitionSha256": "definition:" + name,
            "stopped": {"main": first},
            "stoppedReceipt": first,
            "stopIntent": True,
        }
        p.write_text("verified source 8")
        stat = p.stat()
        os.utime(p, ns=(stat.st_atime_ns, first["mtimeNs"] + 1_000_000))
    w, b = state["checkpointedOwners"].values()
    b.update(restartIntent=True, restoredInvocation=live[backup]["InvocationID"])
    monkeypatch.setattr(ops, "activation", lambda n: props[n])
    monkeypatch.setattr(ops, "definition_digest", lambda n: "definition:" + n)
    actions = []

    def recover():
        ops.restore_units(
            state, lambda: None, lambda _: live, lambda *c: actions.append(c)
        )

    for changes in (
        {"BindsTo": "", "After": watcher},
        {"BindsTo": watcher, "After": ""},
        {"BindsTo": watcher, "After": watcher, "InvocationID": "unrelated-invocation"},
    ):
        props[backup].update(changes)
        with pytest.raises(RuntimeError, match="recovery incomplete"):
            recover()
        assert (
            state["touched"] == [watcher]
            and not actions
            and "restoredViaDependency" not in w
        )
    props[backup].update(
        BindsTo=watcher, After=watcher, InvocationID=live[backup]["InvocationID"]
    )
    mismatch = state["checkpointedOwners"][watcher]["definitionSha256"]
    w["definitionSha256"] = "different"
    with pytest.raises(RuntimeError, match="recovery incomplete"):
        recover()
    w["definitionSha256"] = mismatch
    recover()
    ops.verify_restarted_checkpoints(state, lambda: None)
    assert not actions and state["touched"] == []
    assert (
        w["restoredViaDependency"]["activatedBy"] == backup
        and w["restoredInvocation"] == live[watcher]["InvocationID"]
    )
    assert w["advancedReceipt"]["sha256"] != w["stoppedReceipt"]["sha256"]
    # A later manual replacement has no recorded systemd retry.
    live[backup] = dict(live[backup], InvocationID="new-retry")
    props[backup].update(InvocationID="new-retry")
    with pytest.raises(RuntimeError, match="Unexpected restored invocation"):
        recover()
    props[backup]["NRestarts"] = "1"
    recover()
    assert b["automaticRestarts"][-1]["to"] == "new-retry" and not actions


@pytest.fixture
def failed_history_pair(tmp_path, monkeypatch):
    """The restored watcher later failed; its bound backup then stopped cleanly."""
    watcher, backup = ops.HISTORY_PAIR
    names = (*ops.HISTORY_PAIR, "airfoils-hz-point-history-watch.service",
             "airfoils-hz-registered-report-custody.service", "airfoils-closed-worker-originals.service")
    state = dict(
        run=uuid4().hex, units={}, extraUnits=[], touched=[], submissionIntent=True,
        budget={"mode": "toast"}, checkpointedOwners={}, restoreReserve=0,
    )
    live, definitions, actions = {}, {}, []
    clock = {"us": 10_000_000_000}
    stamp = time.time_ns() - 10_000_000

    def progress(name, text, step):
        path = tmp_path / (name + ".json")
        path.write_text(text)
        os.utime(path, ns=(stamp + step * 1_000_000, stamp + step * 1_000_000))
        return ops.file_witness(path)

    for i, name in enumerate(names):
        definition = "persistent fixture definition " + name
        definitions[name] = definition
        prior = dict(
            Id=name, LoadState="loaded", ActiveState="active", SubState="running",
            MainPID=str(100 + i), ControlPID="0", ControlGroup="/fixture.slice/" + name,
            FreezerState="running", FragmentPath=str(tmp_path / name), UnitFileState="enabled",
            InvocationID="captured-" + name, DropInPaths="", NeedDaemonReload="no",
            Restart="on-failure", Requires="", Wants="", BindsTo="", Upholds="", After="",
            Type="simple", Slice="fixture.slice", KillMode="control-group", Delegate="no",
            PartOf="", OnSuccess="", OnFailure="", Triggers="", TriggeredBy="",
        )
        if name == backup:
            prior.update(BindsTo=watcher, After="app.slice " + watcher)
        state["units"][name] = prior
        live[name] = dict(
            prior, InvocationID="restored-" + name, MainPID=str(200 + i),
            Result="success", ExecMainCode="0", ExecMainStatus="0", NRestarts="0",
            ExecMainStartTimestampMonotonic=str(1_000_000 + i * 1_000),
            ActiveEnterTimestampMonotonic=str(1_000_001 + i * 1_000),
            ExecMainExitTimestampMonotonic="0", InactiveEnterTimestampMonotonic="0",
        )
        first = progress(name, "stopped page 7", 0)
        advanced = progress(name, "restored page 8", 1)
        owner = dict(
            checkpoint=str(tmp_path / (name + ".json")), receipt=str(tmp_path / (name + ".json")),
            definitionSha256=ops.hashlib.sha256(definition.encode()).hexdigest(),
            stopIntent=True, stopped={"main": first}, stoppedReceipt=first,
            restartIntent=True, restoredInvocation=live[name]["InvocationID"], advancedReceipt=advanced,
        )
        state["checkpointedOwners"][name] = owner
        if name in ops.HISTORY_PAIR:
            progress(name, "later readback page 9", 2)
            live[name].update(
                ActiveState="failed" if name == watcher else "inactive",
                SubState="failed" if name == watcher else "dead", MainPID="0", ControlGroup="",
                Result="exit-code" if name == watcher else "success", ExecMainCode="1",
                ExecMainStatus="1" if name == watcher else "0",
                ExecMainExitTimestampMonotonic=str(9_000_000_000 + i * 15_000_000),
                InactiveEnterTimestampMonotonic=str(9_000_000_001 + i * 15_000_000),
            )
    w, b = (state["checkpointedOwners"][n] for n in ops.HISTORY_PAIR)
    del w["restartIntent"]
    w["restoredViaDependency"] = dict(
        activatedBy=backup, sourceInvocation=b["restoredInvocation"], edges=["BindsTo"],
        invocation=w["restoredInvocation"], startMonotonicUs=1_000_000,
    )
    recovered = dict(
        ActiveState="inactive", SubState="dead", snapshot=True, committed=True,
        result=dict(operation_exit="0", exit="0", recovery_failed="false", readiness_failed="false"),
        recovered=None,
    )
    run_dir = tmp_path / "operator-run"
    run_dir.mkdir()
    monkeypatch.setattr(ops, "CONTROL", tmp_path / "operator-control")
    ops.CONTROL.mkdir()
    marker = ops.CONTROL / "active-rewrite.json"
    ops.host.dump(marker, {"run": state["run"], "directory": str(run_dir)})
    monkeypatch.setattr(ops.time, "monotonic_ns", lambda: clock["us"] * 1_000)
    monkeypatch.setattr(ops, "inventory", lambda _: json.loads(json.dumps(live)))
    monkeypatch.setattr(ops, "status", lambda _: json.loads(json.dumps(recovered)))
    monkeypatch.setattr(ops, "recover_host", lambda _: json.loads(json.dumps(recovered)))
    monkeypatch.setattr(ops, "ssh", lambda *_a, **_kw: pytest.fail("recovery accessed SSH"))
    monkeypatch.setattr(ops, "launch", lambda *_a, **_kw: pytest.fail("recovery submitted SQL"))
    monkeypatch.setattr(ops, "cancel", lambda *_a, **_kw: pytest.fail("recovery cancelled server work"))
    monkeypatch.setattr(ops, "collect", lambda *_: None)
    monkeypatch.setattr(ops, "verify_collection", lambda *_: None)

    def control(action, name, *args):
        if action == "cat":
            return definitions[name]
        if action == "show":
            keys = args[0].removeprefix("--property=").split(",")
            return "\n".join(f"{k}={live[name][k]}" for k in keys if k in live[name])
        assert (action, name, args) == ("start", backup, ())
        journal = json.loads((run_dir / "operator.json").read_text())
        pending = journal["failedHistoryPairRecoveries"][-1]
        assert pending["starts"] and not pending.get("completedAt")
        assert pending["before"][watcher]["Result"] == "exit-code"
        actions.append((action, name))
        for i, unit in enumerate(ops.HISTORY_PAIR):
            live[unit].update(
                ActiveState="active", SubState="running", Result="success", ExecMainStatus="0",
                ExecMainCode="0", MainPID=str(300 + i), ControlGroup=state["units"][unit]["ControlGroup"],
                InvocationID="recovered-" + unit, ExecMainExitTimestampMonotonic="0",
                ExecMainStartTimestampMonotonic=str(clock["us"] + i + 1),
                ActiveEnterTimestampMonotonic=str(clock["us"] + i + 2),
            )
            progress(unit, "resumed page 10", 3)
        clock["us"] += 100
        return ""

    monkeypatch.setattr(ops, "ctl", control)
    ops.host.dump(run_dir / "operator.json", state)
    return state, live, definitions, recovered, run_dir, actions, clock


def run_history_recovery(fixture, monkeypatch, *, opt_in=True):
    state, _, _, _, run_dir, _, _ = fixture
    ops.host.dump(run_dir / "operator.json", state)
    monkeypatch.setattr(sys, "argv", [
        "rewrite", "--recover", str(run_dir),
        *(["--restart-failed-history-pair"] if opt_in else []),
    ])
    ops.main()
    return json.loads((run_dir / "operator.json").read_text())


@pytest.mark.parametrize("fault", [None, "before-start", "after-exit", "changed-peer", "unchanged-peer"])
def test_recover_after_inventory_failed_before_first_receipt(failed_history_pair, monkeypatch, fault):
    state, live, _, _, run_dir, actions, _ = failed_history_pair
    owners = state["checkpointedOwners"]
    for owner in owners.values():
        del owner["advancedReceipt"]
    watcher, backup = ops.HISTORY_PAIR
    peer = next(name for name in owners if name not in ops.HISTORY_PAIR)
    mtime = Path(owners[watcher]["receipt"]).stat().st_mtime_ns
    # The fixture clock reads 10,000s. Both terminated services were alive at
    # 8,500s. The other three services are still on their original invocation.
    elapsed = {"before-start": 10_000, "after-exit": 500}.get(fault, 1_500)
    monkeypatch.setattr(ops.time, "time_ns", lambda: mtime + elapsed * 1_000_000_000)
    if fault == "changed-peer":
        live[peer]["InvocationID"] = "unrelated"
    if fault == "unchanged-peer":
        owners[peer]["stoppedReceipt"] = ops.file_witness(owners[peer]["receipt"])
    if fault:
        with pytest.raises(RuntimeError, match="Unproven delayed checkpoint receipt"):
            run_history_recovery(failed_history_pair, monkeypatch)
        assert not actions
        assert "failedHistoryPairRecoveries" not in json.loads((run_dir / "operator.json").read_text())
        return
    original = json.loads(json.dumps(owners))
    saved = run_history_recovery(failed_history_pair, monkeypatch)
    assert actions == [("start", backup)]
    prior = saved["failedHistoryPairRecoveries"][0]["priorOwners"]
    assert set(saved["delayedHistoryReceipts"]) == set(original)
    for name, old in original.items():
        delayed = saved["delayedHistoryReceipts"][name]
        assert delayed["invocation"] == old["restoredInvocation"]
        assert prior[name] == dict(old, advancedReceipt=delayed["receipt"])
        assert ops.fresh_history_receipt(delayed["receipt"], old["stoppedReceipt"])
    state.update(saved)
    assert run_history_recovery(failed_history_pair, monkeypatch)["delayedHistoryReceipts"] == saved["delayedHistoryReceipts"]
    assert actions == [("start", backup)]


def test_recovery_explicitly_restarts_only_the_proven_delayed_history_pair(failed_history_pair, monkeypatch):
    state, live, _, _, run_dir, actions, _ = failed_history_pair
    captured = json.loads(json.dumps(state))
    with pytest.raises(RuntimeError, match="Unexpected restored invocation"):
        run_history_recovery(failed_history_pair, monkeypatch, opt_in=False)
    assert actions == []
    saved = run_history_recovery(failed_history_pair, monkeypatch)
    proof = saved["failedHistoryPairRecoveries"][-1]
    assert actions == [("start", ops.HISTORY_PAIR[1])]
    assert saved["units"] == captured["units"] and saved["touched"] == []
    assert proof["priorOwners"] == captured["checkpointedOwners"]
    assert proof["before"][ops.HISTORY_PAIR[0]]["ExecMainStatus"] == "1"
    assert proof["before"][ops.HISTORY_PAIR[1]]["Result"] == "success"
    assert set(proof["inventoryBefore"]) == set(proof["inventoryAfter"]) == set(captured["units"])
    assert proof["starts"][0]["requestedUs"] <= proof["starts"][0]["returnedUs"]
    for name in ops.HISTORY_PAIR:
        owner = saved["checkpointedOwners"][name]
        assert owner["restoredInvocation"] == live[name]["InvocationID"]
        assert ops.fresh_history_receipt(owner["advancedReceipt"], proof["receipts"][name])
        assert owner["stopped"] == captured["checkpointedOwners"][name]["stopped"]
    for name in set(saved["checkpointedOwners"]) - set(ops.HISTORY_PAIR):
        assert saved["checkpointedOwners"][name] == captured["checkpointedOwners"][name]
    assert not (ops.CONTROL / "active-rewrite.json").exists()
    # A repeated verification validates the new pair without another start.
    state.update(saved)
    again = run_history_recovery(failed_history_pair, monkeypatch)
    assert again["failedHistoryPairRecoveries"] == saved["failedHistoryPairRecoveries"]
    assert len(actions) == 1
    assert (run_dir / "operator.json").is_file()


def test_recovery_accepts_the_exact_current_watcher_wants_edge(failed_history_pair, monkeypatch):
    state, live, _, _, run_dir, actions, _ = failed_history_pair
    watcher, backup = ops.HISTORY_PAIR
    # This mirrors the real transition: the saved prior unit omitted Wants,
    # while the current terminal row has only its paired backup as a Wants edge.
    state["units"][watcher].pop("Wants", None)
    live[watcher]["Wants"] = backup

    saved = run_history_recovery(failed_history_pair, monkeypatch)

    assert actions == [("start", backup)]
    assert saved["failedHistoryPairRecoveries"][-1]["completedAt"]
    assert not (ops.CONTROL / "active-rewrite.json").exists()
    assert (run_dir / "operator.json").is_file()


@pytest.mark.parametrize("edge", [
    ("Wants", "unrelated.service"),
    ("Requires", ops.HISTORY_PAIR[1]),
    ("BindsTo", ops.HISTORY_PAIR[1]),
    ("Upholds", ops.HISTORY_PAIR[1]),
])
def test_recovery_refuses_unproven_watcher_service_edges(failed_history_pair, monkeypatch, edge):
    state, live, _, _, run_dir, actions, _ = failed_history_pair
    watcher, _backup = ops.HISTORY_PAIR
    # Keep the older definition free of these optional fields so the check
    # exercises the current dependency allowlist rather than a stale mismatch.
    for key in ("Requires", "Wants", "BindsTo", "Upholds"):
        state["units"][watcher].pop(key, None)
    key, target = edge
    live[watcher][key] = target

    with pytest.raises(RuntimeError, match="start would activate another service"):
        run_history_recovery(failed_history_pair, monkeypatch)

    saved = json.loads((run_dir / "operator.json").read_text())
    assert actions == [] and "failedHistoryPairRecoveries" not in saved
    assert (ops.CONTROL / "active-rewrite.json").exists()


@pytest.mark.parametrize("fault", [
    "unsubmitted", "touched", "whole-rewrite", "host-running", "no-snapshot", "uncommitted",
    "cancelled-rewrite", "failed-readiness", "failed-recovery", "failed-later-recovery",
    "missing-captured-pair", "missing-owner", "originally-failed", "replacement", "active-watcher",
    "failed-backup", "clean-watcher", "different-exit", "signal-exit", "live-pid", "live-control-pid",
    "live-cgroup", "cgroup-children", "reload", "definition", "fragment", "transient", "frozen", "automatic-retry",
    "missing-prior-receipt", "stale-prior-receipt", "stale-current-receipt", "stale-checkpoint",
    "missing-dependency-proof", "wrong-parent", "wrong-source-invocation", "wrong-child-invocation",
    "weak-dependency", "missing-binds-to", "extra-bound-unit", "extra-start-dependency", "missing-ordering", "missing-parent-intent",
    "missing-start", "human-time", "future-exit", "reversed-exit", "early-backup-exit", "late-backup-exit",
    "wrong-child-time", "unrelated-starts", "sibling-replacement", "sibling-definition", "sibling-proof",
    "extra-unit",
])
def test_recovery_refuses_unproven_delayed_history_pairs(failed_history_pair, monkeypatch, fault):
    state, live, definitions, recovered, run_dir, actions, _ = failed_history_pair
    watcher, backup = ops.HISTORY_PAIR
    w = state["checkpointedOwners"][watcher]
    sibling = "airfoils-hz-point-history-watch.service"
    changes = {
        "replacement": (watcher, "InvocationID", "another-start"),
        "active-watcher": (watcher, "ActiveState", "active"),
        "failed-backup": (backup, "Result", "exit-code"),
        "clean-watcher": (watcher, "Result", "success"),
        "different-exit": (watcher, "ExecMainStatus", "2"),
        "signal-exit": (watcher, "ExecMainCode", "2"),
        "live-pid": (watcher, "MainPID", "88"),
        "live-control-pid": (backup, "ControlPID", "89"),
        "live-cgroup": (watcher, "ControlGroup", "/another.service"),
        "reload": (watcher, "NeedDaemonReload", "yes"),
        "fragment": (watcher, "FragmentPath", "/changed.service"),
        "transient": (backup, "UnitFileState", "transient"),
        "frozen": (watcher, "FreezerState", "frozen"),
        "automatic-retry": (watcher, "NRestarts", "1"),
        "missing-binds-to": (backup, "BindsTo", ""),
        "extra-bound-unit": (backup, "BindsTo", watcher + " other.service"),
        "missing-ordering": (backup, "After", "app.slice"),
        "missing-start": (watcher, "ExecMainStartTimestampMonotonic", "0"),
        "human-time": (watcher, "ExecMainStartTimestampMonotonic", "1month 1w"),
        "future-exit": (watcher, "InactiveEnterTimestampMonotonic", "99999999999"),
        "reversed-exit": (watcher, "ExecMainExitTimestampMonotonic", "1"),
        "early-backup-exit": (backup, "ExecMainExitTimestampMonotonic", "8000000000"),
        "late-backup-exit": (backup, "ExecMainExitTimestampMonotonic", "9900000000"),
        "unrelated-starts": (backup, "ExecMainStartTimestampMonotonic", "1000000000"),
        "sibling-replacement": (sibling, "InvocationID", "manual-start"),
    }
    if fault in changes:
        name, key, value = changes[fault]
        live[name][key] = value
    elif fault == "unsubmitted":
        state["submissionIntent"] = False
    elif fault == "touched":
        state["touched"] = [sibling]
    elif fault == "whole-rewrite":
        state["budget"]["mode"] = "whole"
    elif fault == "host-running":
        recovered.update(ActiveState="active", SubState="running")
    elif fault == "no-snapshot":
        recovered["snapshot"] = False
    elif fault == "uncommitted":
        recovered["committed"] = False
    elif fault == "cancelled-rewrite":
        recovered["result"]["operation_exit"] = "143"
    elif fault in ("failed-readiness", "failed-recovery"):
        recovered["result"]["readiness_failed" if fault == "failed-readiness" else "recovery_failed"] = "true"
    elif fault == "failed-later-recovery":
        recovered["recovered"] = dict(recovered["result"], recovery_failed="true")
    elif fault == "missing-captured-pair":
        del state["units"][backup]
    elif fault == "missing-owner":
        del state["checkpointedOwners"][backup]
    elif fault == "originally-failed":
        state["units"][watcher].update(ActiveState="failed", SubState="failed")
    elif fault in ("definition", "sibling-definition"):
        definitions[watcher if fault == "definition" else sibling] += " changed"
    elif fault == "cgroup-children":
        exists, read_text = Path.exists, Path.read_text
        target = "/sys/fs/cgroup" + state["units"][watcher]["ControlGroup"] + "/cgroup.events"
        monkeypatch.setattr(Path, "exists", lambda p: str(p) == target or exists(p))
        monkeypatch.setattr(Path, "read_text", lambda p, *a, **kw: "populated 1\n" if str(p) == target else read_text(p, *a, **kw))
    elif fault == "missing-prior-receipt":
        del w["advancedReceipt"]
    elif fault == "stale-prior-receipt":
        w["advancedReceipt"] = w["stoppedReceipt"]
    elif fault == "stale-current-receipt":
        w["receipt"] = str(run_dir / "old-receipt")
        Path(w["receipt"]).write_text("stopped page 7")
        os.utime(w["receipt"], ns=(w["stoppedReceipt"]["mtimeNs"], w["stoppedReceipt"]["mtimeNs"]))
    elif fault == "stale-checkpoint":
        Path(w["checkpoint"]).write_text("stopped page 7")
    elif fault == "missing-dependency-proof":
        del w["restoredViaDependency"]
    elif fault in ("wrong-parent", "wrong-source-invocation", "wrong-child-invocation", "weak-dependency", "wrong-child-time"):
        key, value = {
            "wrong-parent": ("activatedBy", sibling),
            "wrong-source-invocation": ("sourceInvocation", "different"),
            "wrong-child-invocation": ("invocation", "different"),
            "weak-dependency": ("edges", ["Wants"]),
            "wrong-child-time": ("startMonotonicUs", 1),
        }[fault]
        w["restoredViaDependency"][key] = value
    elif fault == "missing-parent-intent":
        del state["checkpointedOwners"][backup]["restartIntent"]
    elif fault == "extra-start-dependency":
        # Older capture omitted extended properties; the current exact parent
        # still cannot start any third service through a different edge.
        del state["units"][backup]["Wants"]
        live[backup]["Wants"] = "airfoils-hz-unrelated.service"
    elif fault == "sibling-proof":
        del state["checkpointedOwners"][sibling]["advancedReceipt"]
    elif fault == "extra-unit":
        live["airfoils-hz-extra.service"] = dict(live[sibling])
    else:
        pytest.fail("unhandled delayed-history fault")
    with pytest.raises(RuntimeError):
        run_history_recovery(failed_history_pair, monkeypatch)
    saved = json.loads((run_dir / "operator.json").read_text())
    assert actions == [] and "failedHistoryPairRecoveries" not in saved
    assert (ops.CONTROL / "active-rewrite.json").exists()


@pytest.mark.parametrize("after_start", [False, True])
def test_recovery_resumes_an_interrupted_history_start_without_losing_proofs(failed_history_pair, monkeypatch, after_start):
    state, _, _, _, run_dir, actions, _ = failed_history_pair
    control = ops.ctl

    def disconnect(action, name, *args):
        if action == "start":
            if after_start:
                control(action, name, *args)
            raise RuntimeError("lost exact start reply")
        return control(action, name, *args)

    monkeypatch.setattr(ops, "ctl", disconnect)
    with pytest.raises(RuntimeError, match="lost exact start reply"):
        run_history_recovery(failed_history_pair, monkeypatch)
    interrupted = json.loads((run_dir / "operator.json").read_text())
    proof = json.loads(json.dumps(interrupted["failedHistoryPairRecoveries"][0]))
    assert proof["starts"][0]["error"] == "lost exact start reply"
    assert not proof.get("completedAt") and (ops.CONTROL / "active-rewrite.json").exists()
    state.update(interrupted)
    monkeypatch.setattr(ops, "ctl", control)
    saved = run_history_recovery(failed_history_pair, monkeypatch)
    resumed = saved["failedHistoryPairRecoveries"][0]
    assert resumed["before"] == proof["before"] and resumed["priorOwners"] == proof["priorOwners"]
    assert resumed["completedAt"] and len(actions) == 1
    assert len(resumed["starts"]) == (1 if after_start else 2)


@pytest.mark.parametrize("fault", ["unchanged-receipts", "one-stale-receipt", "old-activation", "late-activation", "wrong-cgroup", "changed-config", "failed", "replacement-after-success", "receipt-regressed-after-success"])
def test_recovery_never_accepts_an_unproven_new_history_pair(failed_history_pair, monkeypatch, fault):
    state, live, _, _, run_dir, actions, clock = failed_history_pair
    watcher, backup = ops.HISTORY_PAIR
    control = ops.ctl
    old_bytes = {n: Path(state["checkpointedOwners"][n]["receipt"]).read_bytes() for n in ops.HISTORY_PAIR}
    old_times = {n: Path(state["checkpointedOwners"][n]["receipt"]).stat().st_mtime_ns for n in ops.HISTORY_PAIR}

    def unproven(action, name, *args):
        result = control(action, name, *args)
        if action == "start":
            if fault in ("unchanged-receipts", "one-stale-receipt"):
                for n in (ops.HISTORY_PAIR if fault == "unchanged-receipts" else (backup,)):
                    path = Path(state["checkpointedOwners"][n]["receipt"])
                    path.write_bytes(old_bytes[n])
                    os.utime(path, ns=(old_times[n], old_times[n]))
            elif fault == "old-activation":
                live[watcher]["ExecMainStartTimestampMonotonic"] = "1000000"
            elif fault == "late-activation":
                for n in ops.HISTORY_PAIR:
                    live[n]["ExecMainStartTimestampMonotonic"] = str(clock["us"] + 30_000_000)
                    live[n]["ActiveEnterTimestampMonotonic"] = str(clock["us"] + 30_000_001)
                clock["us"] += 40_000_000
            elif fault == "wrong-cgroup":
                live[backup]["ControlGroup"] = "/different.service"
            elif fault == "changed-config":
                live[backup]["BindsTo"] = ""
            elif fault == "failed":
                live[watcher].update(ActiveState="failed", SubState="failed", Result="exit-code")
        return result

    monkeypatch.setattr(ops, "ctl", unproven)
    completed_first = fault in ("replacement-after-success", "receipt-regressed-after-success")
    if completed_first:
        state.update(run_history_recovery(failed_history_pair, monkeypatch))
        if fault == "replacement-after-success":
            live[watcher]["InvocationID"] = "later-manual-start"
        else:
            path = Path(state["checkpointedOwners"][watcher]["receipt"])
            path.write_bytes(old_bytes[watcher])
            os.utime(path, ns=(old_times[watcher], old_times[watcher]))
    with pytest.raises(RuntimeError):
        run_history_recovery(failed_history_pair, monkeypatch)
    assert actions == [("start", backup)]
    saved = json.loads((run_dir / "operator.json").read_text())
    if not completed_first:
        assert not saved["failedHistoryPairRecoveries"][0].get("completedAt")
        assert saved["checkpointedOwners"] == state["checkpointedOwners"]
        assert (ops.CONTROL / "active-rewrite.json").exists()


@pytest.mark.parametrize("race", ["invocation", "definition", "receipt"])
def test_history_recovery_refuses_a_pair_that_changes_during_capture(failed_history_pair, monkeypatch, race):
    state, live, definitions, _, run_dir, actions, _ = failed_history_pair
    watcher = ops.HISTORY_PAIR[0]
    control, count = ops.ctl, [0]

    def changing(action, name, *args):
        if action == "show" and name == watcher:
            count[0] += 1
            if count[0] == 2:
                if race == "invocation":
                    live[name]["InvocationID"] = "racing-start"
                elif race == "definition":
                    definitions[name] += " new config"
                else:
                    Path(state["checkpointedOwners"][name]["receipt"]).write_text("racing progress")
        return control(action, name, *args)

    monkeypatch.setattr(ops, "ctl", changing)
    with pytest.raises(RuntimeError):
        run_history_recovery(failed_history_pair, monkeypatch)
    assert actions == []
    assert "failedHistoryPairRecoveries" not in json.loads((run_dir / "operator.json").read_text())


@pytest.mark.parametrize("fault", ["proof", "checkpoint", "invocation", "delayed-start"])
def test_interrupted_history_recovery_keeps_refusing_changed_evidence(failed_history_pair, monkeypatch, fault):
    state, live, _, _, run_dir, actions, clock = failed_history_pair
    watcher = ops.HISTORY_PAIR[0]
    control = ops.ctl

    def disconnect(action, name, *args):
        if action == "start":
            raise RuntimeError("start request interrupted")
        return control(action, name, *args)

    monkeypatch.setattr(ops, "ctl", disconnect)
    with pytest.raises(RuntimeError, match="start request interrupted"):
        run_history_recovery(failed_history_pair, monkeypatch)
    state.update(json.loads((run_dir / "operator.json").read_text()))
    before = json.loads(json.dumps(state["failedHistoryPairRecoveries"]))
    if fault == "proof":
        state["checkpointedOwners"][watcher]["restoredViaDependency"]["edges"].append("Wants")
    elif fault == "checkpoint":
        Path(state["checkpointedOwners"][watcher]["checkpoint"]).write_text("changed while terminal")
    elif fault == "invocation":
        live[watcher]["InvocationID"] = "outside-start"
    else:
        # A start hours after an unacknowledged request cannot be adopted.
        clock["us"] += 7_200_000_000
        control("start", ops.HISTORY_PAIR[1])
        actions.clear()
    monkeypatch.setattr(ops, "ctl", control)
    with pytest.raises(RuntimeError):
        run_history_recovery(failed_history_pair, monkeypatch)
    assert actions == []
    assert json.loads((run_dir / "operator.json").read_text())["failedHistoryPairRecoveries"] == before
    assert (ops.CONTROL / "active-rewrite.json").exists()


def test_history_recovery_retains_an_interruption_marker_and_waits_for_both_receipts(failed_history_pair, monkeypatch):
    state, _, _, _, run_dir, actions, _ = failed_history_pair
    marker = ops.CONTROL / "active-rewrite.json"
    marker.unlink()
    control = ops.ctl
    paths = {n: Path(state["checkpointedOwners"][n]["receipt"]) for n in ops.HISTORY_PAIR}
    original = {n: (p.read_bytes(), p.stat().st_mtime_ns) for n, p in paths.items()}

    def late_receipts(action, name, *args):
        result = control(action, name, *args)
        if action == "start":
            assert marker.is_file()
            for n, p in paths.items():
                data, stamp = original[n]
                p.write_bytes(data)
                os.utime(p, ns=(stamp, stamp))
        return result

    monkeypatch.setattr(ops, "ctl", late_receipts)
    with pytest.raises(RuntimeError, match="lacks fresh durable receipts"):
        run_history_recovery(failed_history_pair, monkeypatch)
    assert marker.exists() and len(actions) == 1
    state.update(json.loads((run_dir / "operator.json").read_text()))
    with pytest.raises(RuntimeError, match="requires --restart-failed-history-pair"):
        run_history_recovery(failed_history_pair, monkeypatch, opt_in=False)
    for n, p in paths.items():
        p.write_text("late durable progress from " + n)
        os.utime(p, ns=(original[n][1] + 1_000_000, original[n][1] + 1_000_000))
    monkeypatch.setattr(ops, "ctl", control)
    saved = run_history_recovery(failed_history_pair, monkeypatch)
    assert saved["failedHistoryPairRecoveries"][0]["completedAt"]
    assert len(actions) == 1 and not marker.exists()


@pytest.mark.parametrize("mode", [[], ["--dry-run"], ["--execute", "--run-dir", "unused"], ["--status", "unused"], ["--cancel", "unused"]])
def test_history_restart_flag_cannot_authorize_another_mode(monkeypatch, mode):
    monkeypatch.setattr(sys, "argv", ["rewrite", *mode, "--restart-failed-history-pair"])
    monkeypatch.setattr(ops, "make_plan", lambda *_: pytest.fail("planned a new rewrite"))
    with pytest.raises(SystemExit) as exc:
        ops.main()
    assert exc.value.code == 2


@pytest.mark.parametrize("settled", ["success", "failed", "never"])
def test_recovery_waits_only_boundedly_for_the_read_only_review_to_settle(monkeypatch, settled):
    state, live, props, recovered = timed_readback_fixture(monkeypatch)
    review = ops.READBACK_CHAIN[1]
    original = dict(live[review])
    live[review].update(ActiveState="activating", SubState="start", captureRefusal="transient activating/start")
    ticks, sleeps, saves = [0], [], []
    state["restoreReserve"] = 3
    monkeypatch.setattr(ops.time, "monotonic", lambda: ticks[0])

    def settle(seconds):
        sleeps.append(seconds)
        ticks[0] += seconds
        if settled != "never":
            live[review] = dict(original)
            if settled == "failed":
                live[review].update(ActiveState="failed", SubState="failed")
                props[review].update(ActiveState="failed", SubState="failed", Result="exit-code", ExecMainStatus="1")

    monkeypatch.setattr(ops.time, "sleep", settle)
    if settled == "success":
        ops.restore_units(state, lambda: saves.append(True), lambda _: live, recovered=recovered)
        assert sleeps == [2] and saves == [True]
    else:
        with pytest.raises(RuntimeError):
            ops.restore_units(state, lambda: saves.append(True), lambda _: live, recovered=recovered)
        assert sleeps and sum(sleeps) <= 4 and saves == []
        assert "completedTimerReadbacks" not in state


@pytest.mark.parametrize("settled", ["success", "failed", "never"])
def test_history_restart_preflight_waits_for_review_without_accepting_its_failure(failed_history_pair, monkeypatch, settled):
    state, live, _, _, run_dir, actions, _ = failed_history_pair
    name = ops.READBACK_CHAIN[1]
    prior = dict(
        LoadState="loaded", ActiveState="inactive", SubState="dead", FreezerState="running",
        FragmentPath=str(run_dir / name), UnitFileState="static", InvocationID="old-review",
        MainPID="0", ControlGroup="", Result="success",
    )
    state["units"][name] = prior
    live[name] = dict(prior, ActiveState="activating", SubState="start", captureRefusal="transient")
    ticks, sleeps = [0], []
    state["restoreReserve"] = 3
    monkeypatch.setattr(ops.time, "monotonic", lambda: ticks[0])

    def settle(seconds):
        sleeps.append(seconds)
        ticks[0] += seconds
        if settled != "never":
            live[name] = dict(prior, InvocationID="timer-review")
            if settled == "failed":
                live[name].update(ActiveState="failed", SubState="failed", Result="exit-code")

    monkeypatch.setattr(ops.time, "sleep", settle)
    if settled == "success":
        saved = run_history_recovery(failed_history_pair, monkeypatch)
        assert saved["failedHistoryPairRecoveries"][0]["completedAt"]
        assert len(actions) == 1 and sleeps == [2]
    else:
        with pytest.raises(RuntimeError):
            run_history_recovery(failed_history_pair, monkeypatch)
        assert not actions and sleeps and sum(sleeps) <= 4
        assert "failedHistoryPairRecoveries" not in json.loads((run_dir / "operator.json").read_text())
        assert (ops.CONTROL / "active-rewrite.json").exists()
