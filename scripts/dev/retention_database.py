"""Private native-test fixture copies and bounded WAL housekeeping.

Only the Coordinator run's disposable service is eligible. A read-only seeded
template belongs to that service's lifetime; each consumer owns a separate DB.
No server settings, privileges, production seed contents or test cases change.
"""
from contextlib import contextmanager
import fcntl
import hashlib
import os
from pathlib import Path
import re
import secrets
import stat
import subprocess
import time
from urllib.parse import unquote, urlsplit, urlunsplit


ROOT = Path(__file__).resolve().parents[2]
LOCK_ROOT = ROOT / '.devcoordinator' / 'native-retention-locks'
PREPARED = 'XFOILFOAM_NATIVE_RETENTION_PREPARED'
WAL_BOUNDARY_BYTES = 32 * 1024**2


def receipt(env):
    return 'native-retention-v1:' + env['DEVCOORDINATOR_RUN_ID']


def sql(env, statement):
    return subprocess.run(['psql', '-XqAtw', '-v', 'ON_ERROR_STOP=1'],
        input=statement, env=env, text=True, check=True, stdout=subprocess.PIPE,
        timeout=30).stdout.strip()


@contextmanager
def preparation_lock(env):
    LOCK_ROOT.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = LOCK_ROOT.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o700 or LOCK_ROOT.resolve() != LOCK_ROOT):
        raise RuntimeError('Native fixture lock directory must be private and owned')
    key = hashlib.sha256((env['DEVCOORDINATOR_RUN_ID'] + ':' + env['PGPORT']).encode()).hexdigest()
    fd = os.open(LOCK_ROOT / key, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1):
            raise RuntimeError('Native fixture lock must be private and unlinked elsewhere')
        # Preserve the existing migrate + seed preparation ceiling (300s each).
        deadline = time.monotonic() + 600
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TimeoutError('Native fixture preparation lock deadline')
                time.sleep(0.1)
        yield
    finally:
        # Do not unlink the inode while a sibling may already be waiting on it.
        os.close(fd)


def space_report(env, phase, query=sql):
    body = query(env, f"""SELECT json_build_object('phase','{phase}',
      'databaseBytes',pg_database_size(current_database()),
      'clusterDatabaseBytes',(SELECT sum(pg_database_size(oid)) FROM pg_database),
      'walBytes',(SELECT coalesce(sum(size),0) FROM pg_ls_waldir()))::text""")
    print('native-retention-storage ' + body, flush=True)


@contextmanager
def prepared_database(env, url, *, query=sql, run=subprocess.run):
    template = 'retention_seed_' + hashlib.sha256(env['DEVCOORDINATOR_RUN_ID'].encode()).hexdigest()[:24]
    stamp = receipt(env)
    name = 'retirement_' + secrets.token_hex(16)
    private = dict(env, PGDATABASE=name, DATABASE_URL=urlunsplit(url._replace(path='/' + name)),
                   **{PREPARED: stamp})
    with preparation_lock(env):
        existing = query(env, f"""SELECT (pg_get_userbyid(datdba)=current_user AND NOT datallowconn
          AND shobj_description(oid,'pg_database')='{stamp}')::text
          FROM pg_database WHERE datname='{template}'""")
        if existing not in ('', 'true'):
            raise RuntimeError('Native seed template has a different owner or preparation receipt')
        if not existing:
            query(env, f'CREATE DATABASE "{template}" TEMPLATE template0;')
            try:
                seeded = dict(env, PGDATABASE=template, DATABASE_URL=urlunsplit(url._replace(path='/' + template)))
                for action in ('migrate', 'seed'):
                    run(['corepack', 'pnpm', '--filter', '@aerodb/db', action],
                        env=seeded, cwd=ROOT, check=True, timeout=300)
                    query(env, 'CHECKPOINT;')
                    space_report(seeded, action, query)
                query(env, f"COMMENT ON DATABASE \"{template}\" IS '{stamp}';")
                query(env, f'ALTER DATABASE "{template}" ALLOW_CONNECTIONS false;')
            except BaseException:
                query(env, f'DROP DATABASE "{template}";')
                raise
        # Seed clients have closed; do not clone a still-connected database.
        deadline = time.monotonic() + 30
        while query(env, f"SELECT count(*) FROM pg_stat_activity WHERE datname='{template}'") != '0':
            if time.monotonic() >= deadline:
                raise TimeoutError('Native seed clients did not finish before cloning')
            time.sleep(0.05)
        # FILE_COPY checkpoints before/after copying instead of WAL-logging
        # every seeded relation block once again for each parallel shard.
        query(env, f'CREATE DATABASE "{name}" TEMPLATE "{template}" STRATEGY FILE_COPY;')
        query(env, f"COMMENT ON DATABASE \"{name}\" IS '{stamp}';")
    try:
        space_report(private, 'cloned', query)
        yield private
    finally:
        query(env, f'DROP DATABASE "{name}";')
        checkpoint_boundary(private, query=query)


def maintenance_environment(env):
    url = urlsplit(env['DATABASE_URL'])
    port, name = env['PGPORT'], env['PGDATABASE']
    if not (re.fullmatch(r't[0-9]{8}T[0-9]{6}Z-[0-9a-f]{6}', env['DEVCOORDINATOR_RUN_ID'])
            and env.get(PREPARED) == receipt(env)
            and env.get('DEVCOORDINATOR_CHECK_NAME') in {
                'engine-retention', 'closed-job-file-verification', 'cancelled-historical-release'}
            and env.get('NODE_ENV') == 'test'
            and env['PGHOST'] == url.hostname == '127.0.0.1'
            and port.isdecimal() and 1024 < int(port) == url.port <= 65535
            and port not in {'5432', '5544'} and url.scheme in {'postgres', 'postgresql'}
            and not url.query and not url.fragment
            and re.fullmatch(r'retirement_[a-f0-9]{32}', name) and url.path == '/' + name
            and env['PGUSER'] == url.username == 'aerodb'
            and env['PGPASSWORD'] and unquote(url.password or '') == env['PGPASSWORD']
            and not any(env.get(k) for k in ('PGSERVICE', 'PGHOSTADDR', 'PGSERVICEFILE'))):
        raise RuntimeError('Native WAL housekeeping requires the exact disposable fixture')
    return dict(env, PGDATABASE='aerodb', DATABASE_URL=urlunsplit(url._replace(path='/aerodb')))


def checkpoint_boundary(env, *, query=sql):
    maintenance = maintenance_environment(env)
    # One maintenance-DB session lock coalesces sibling requests. No native
    # transaction or fixture data is held while a cluster checkpoint runs.
    body = query(maintenance, f"""SET statement_timeout='30s';
      SELECT pg_try_advisory_lock(hashtextextended('native-retention-wal-boundary',0)) AS held \\gset
      \\if :held
        SELECT pg_wal_lsn_diff(pg_current_wal_lsn(),redo_lsn)>={WAL_BOUNDARY_BYTES} AS due
          FROM pg_control_checkpoint() \\gset
        \\if :due
          CHECKPOINT;
          SELECT json_build_object('phase','fixture-boundary',
            'clusterDatabaseBytes',(SELECT sum(pg_database_size(oid)) FROM pg_database),
            'walBytes',(SELECT coalesce(sum(size),0) FROM pg_ls_waldir()))::text;
        \\endif
      \\endif
    """)
    if body:
        print('native-retention-storage ' + body, flush=True)
