"""Run each governed native retention check in its own disposable database.

The benchmark guard must see every open transaction. A pooled case role
cannot see other writers, so use the check's ordinary PostgreSQL service.
Never grant capabilities or share the other checks' data.
"""
from pathlib import Path
import os
import re
import subprocess
import sys
from urllib.parse import unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.dev.retention_database import prepared_database


def test_cluster(env):
    url = urlsplit(env["DATABASE_URL"])
    port = env["PGPORT"]
    if not (
        re.fullmatch(r"t[0-9]{8}T[0-9]{6}Z-[0-9a-f]{6}", env["DEVCOORDINATOR_RUN_ID"])
        and env["DEVCOORDINATOR_CHECK_NAME"] in {
            "closed-job-file-verification", "engine-retention", "cancelled-historical-release",
        }
        and env["NODE_ENV"] == "test"
        and env["PGHOST"] == url.hostname == "127.0.0.1"
        and port.isdecimal() and 1024 < int(port) == url.port <= 65535
        and port not in {"5432", "5544"}
        and url.scheme in {"postgres", "postgresql"} and not url.query and not url.fragment
        and env["PGDATABASE"] == "aerodb" and url.path == "/aerodb"
        and env["PGUSER"] == url.username == "aerodb"
        and env["PGPASSWORD"] and unquote(url.password or "") == env["PGPASSWORD"]
        and not any(env.get(k) for k in ("PGSERVICE", "PGHOSTADDR", "PGSERVICEFILE"))
    ):
        raise RuntimeError("Expected the Coordinator run PostgreSQL fixture")
    return url


def sql(env, statement):
    return subprocess.run(
        ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1"], input=statement,
        env=env, text=True, check=True, stdout=subprocess.PIPE, timeout=30,
    ).stdout.strip()


def main(argv=None):
    env = os.environ.copy()
    url = test_cluster(env)
    check = env["DEVCOORDINATOR_CHECK_NAME"]
    arguments = sys.argv[1:] if argv is None else argv
    if check in {"engine-retention", "closed-job-file-verification"}:
        if len(arguments) != 1 or arguments[0] not in {"0", "1", "2"}:
            raise RuntimeError("Retention check requires one declared shard")
    elif arguments:
        raise RuntimeError("This retention check does not accept shard arguments")
    report = Path(env["DEVCOORDINATOR_DIAGNOSTICS_DIR"]) / "report.xml"
    owner = sql(env, """SELECT current_database()='aerodb' AND current_user='aerodb'
        AND (rolsuper OR (rolcreatedb AND pg_has_role(current_user,'pg_read_all_stats','MEMBER')
          AND pg_has_role(current_user,'pg_checkpoint','MEMBER')
          AND has_function_privilege(current_user,'pg_control_checkpoint()','EXECUTE')
          AND has_function_privilege(current_user,'pg_ls_waldir()','EXECUTE')))
        FROM pg_roles WHERE rolname=current_user""")
    if owner != "t":
        raise RuntimeError("Retirement needs an isolated database and transaction visibility")
    sql(env, Path('scripts/dev/postgres/pg16.sql').read_text())
    with prepared_database(env, url, query=sql, run=subprocess.run) as private:
        name = private['PGDATABASE']
        if sql(private, "SELECT current_database()") != name:
            raise RuntimeError("Retirement database identity changed")
        for preflight in ("pg16", "locks"):
            sql(private, Path(f"scripts/dev/postgres/{preflight}.sql").read_text())
        command = [
            sys.executable, "scripts/dev/run-test-scratch.py", "--tmpfs-fallback", "--",
            sys.executable, "-m", "pytest", "-q", "tests/test_retention.py", f"--junitxml={report}",
        ]
        private["PYTHONPATH"] = os.pathsep.join(filter(None, (
            str(Path(__file__).resolve().parents[2]), private.get("PYTHONPATH", ""),
        )))
        if check in {"engine-retention", "closed-job-file-verification"}:
            command.extend([
                "-p", "scripts.dev.retention_shard", "--closed-retention-shard", arguments[0], "-vv",
            ])
        if check == "engine-retention":
            command.extend([
                "tests/test_hz_processor_custody.py", "apps/sweeper/test/test_processor_working_file_probe.py",
                "-k", "not cancelled_historical",
            ])
        elif check == "cancelled-historical-release":
            command.extend(["-k", "cancelled_historical"])
        if check != "closed-job-file-verification":
            command.extend(["-o", "tmp_path_retention_policy=failed"])
        return subprocess.run(command, env=private).returncode


if __name__ == "__main__":
    sys.exit(main())
