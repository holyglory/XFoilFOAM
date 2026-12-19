#!/usr/bin/python3
"""Explicit local rollout of one known coverage launcher; never controls services."""
import argparse
from contextlib import contextmanager
import ast
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import stat
import subprocess
import sys

OLD_SHA256 = 'a0016d44bd9e8cb8a2f400b6666486da92540128e4e5e58751f852b597d025d6'
NEW_SHA256 = 'ab37927f66185859329d49ae1ef198440dbe35fbcaef548f685068e020f10641'
SOURCE = Path(__file__).absolute().with_name('hz-original-coverage.py')


def require(condition, message):
    if not condition:
        raise ValueError(message)


@contextmanager
def directory(path):
    """Walk every component without following links; anchor mutations to the fd."""
    require(path.is_absolute() and '..' not in path.parts, 'Use an absolute local path without ..')
    fd = os.open('/', os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for component in path.parts[1:]:
            next_fd = os.open(component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        yield fd
    finally:
        os.close(fd)


def owned(info):
    require(info.st_uid == os.geteuid(), 'Operator must own the target and its pins')
    require(not info.st_mode & 0o7022, 'Refuse special modes or group/other writable paths')


def read_file(path, *, content=False):
    with directory(path.parent) as parent:
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        with os.fdopen(fd, 'rb') as stream:
            before = os.fstat(stream.fileno())
            owned(before)
            require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1, 'Expected one owned regular file')
            require(not content or before.st_size <= 1024 * 1024, 'Launcher/config is unexpectedly large')
            digest = hashlib.sha256()
            chunks = []
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
                if content:
                    chunks.append(chunk)
            after = os.fstat(stream.fileno())
            fields = ('st_dev', 'st_ino', 'st_uid', 'st_gid', 'st_mode', 'st_nlink',
                      'st_size', 'st_mtime_ns', 'st_ctime_ns')
            require(all(getattr(before, field) == getattr(after, field) for field in fields),
                    'File changed while reading')
    witness = {key: getattr(after, key) for key in (
        'st_dev', 'st_ino', 'st_uid', 'st_gid', 'st_mode', 'st_nlink', 'st_size', 'st_mtime_ns', 'st_ctime_ns')}
    witness['sha256'] = digest.hexdigest()
    return witness, b''.join(chunks)


def stopped_service(service, target):
    require(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.@-]*\.service', service), 'Specify one user .service unit')
    properties = ('LoadState', 'ActiveState', 'SubState', 'MainPID', 'ControlPID',
                  'Job', 'TriggeredBy', 'NeedDaemonReload', 'ExecStart', 'TasksCurrent', 'ControlGroup')
    result = subprocess.run(['/usr/bin/systemctl', '--user', 'show', service,
                             '--property=' + ','.join(properties)],
                            capture_output=True, text=True, timeout=10, check=True)
    rows = result.stdout.splitlines()
    require(all('=' in row for row in rows), 'Invalid user service response')
    state = dict(row.split('=', 1) for row in rows)
    require(len(rows) == len(state) and set(state) == set(properties), 'Incomplete user service response')
    require(all(state[key] == value for key, value in {
        'LoadState': 'loaded', 'ActiveState': 'inactive', 'SubState': 'dead',
        'MainPID': '0', 'ControlPID': '0', 'Job': '', 'TriggeredBy': '',
        'NeedDaemonReload': 'no', 'ControlGroup': ''}.items())
        and state['TasksCurrent'] in ('0', '[not set]'),
        'Stop the exact service and remove pending/triggered activation first')
    match = re.fullmatch(r'\{ path=([^;]+) ; argv\[\]=(.*?) ; [^{}]*\}', state['ExecStart'])
    require(match is not None, 'Cannot prove service launcher identity')
    argv = shlex.split(match[2])
    require(argv in ([str(target)], ['/usr/bin/python3', str(target)]) and match[1] == argv[0],
            'Service does not execute this exact launcher')
    return state


def snapshot(target, service):
    require(target.parent.name == 'bin' and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,79}', target.name),
            'Target must be one launcher in the operator bin directory')
    base = target.parent.parent
    parents = {}
    for path in (base, target.parent):
        with directory(path) as fd:
            info = os.fstat(fd)
            owned(info)
            parents[str(path)] = [info.st_dev, info.st_ino, info.st_uid, info.st_gid, info.st_mode]
    current, _ = read_file(target, content=True)
    require(current['st_mode'] & 0o100, 'Existing launcher must be owner-executable')
    config_pin, config_bytes = read_file(base / 'coverage.json', content=True)
    config = json.loads(config_bytes)
    require(isinstance(config, dict) and isinstance(config.get('revision'), str)
            and re.fullmatch(r'[0-9a-f]{40}', config['revision']), 'Invalid pinned revision')
    require(isinstance(config.get('frozenFile'), str), 'Missing frozen scope pin')
    scope = Path(config['frozenFile'])
    scope_pin, _ = read_file(scope)
    control_pin, _ = read_file(base / 'bin' / 'backup-control')
    require(control_pin['st_mode'] & 0o100, 'Pinned backup-control must be executable')
    pins = dict(target=str(target), service=service, revision=config['revision'],
                configSha256=config_pin['sha256'], controlSha256=control_pin['sha256'],
                frozenFile=str(scope), frozenSha256=scope_pin['sha256'],
                mode=stat.S_IMODE(current['st_mode']), uid=current['st_uid'], gid=current['st_gid'])
    token = hashlib.sha256(json.dumps(pins, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    return dict(target=current, parents=parents, config=config_pin, control=control_pin, scope=scope_pin,
                service=stopped_service(service, target), pins=pins, pinsSha256=token)


def stage(parent, name, payload, mode, gid):
    temporary = f'.{name}.new-{secrets.token_hex(12)}'
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=parent)
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(payload)
            os.fchown(stream.fileno(), -1, gid)
            os.fchmod(stream.fileno(), mode)
            stream.flush()
            os.fsync(stream.fileno())
    except BaseException:
        os.unlink(temporary, dir_fd=parent)
        raise
    return temporary


def rollout(action, target, service, expected_pins=None):
    # No configurable source, arbitrary old hash, service controller, or test bypass.
    source_pin, replacement = read_file(SOURCE, content=True)
    require(source_pin['sha256'] == NEW_SHA256, 'Versioned replacement hash differs')
    ast.parse(replacement, filename=SOURCE.name)
    before = snapshot(target, service)
    accepted = NEW_SHA256 if action == 'rollback' else OLD_SHA256
    if action == 'check':
        require(before['target']['sha256'] in (OLD_SHA256, NEW_SHA256), 'Unknown deployed launcher')
        return dict(action='check', currentSha256=before['target']['sha256'], sourceSha256=NEW_SHA256,
                    rollbackSha256=OLD_SHA256, pinsSha256=before['pinsSha256'], pins=before['pins'])
    require(before['target']['sha256'] == accepted, 'Refuse replacing an unknown launcher hash')
    require(expected_pins == before['pinsSha256'], 'Pins differ; review a fresh check before applying')
    base = target.parent.parent
    with directory(base) as base_fd, directory(target.parent) as parent:
        lock = os.open('.coverage.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600, dir_fd=base_fd)
        try:
            info = os.fstat(lock)
            owned(info)
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, 'Unsafe coverage writer lock')
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            require(snapshot(target, service) == before, 'Operator changed before rollout')
            require(read_file(SOURCE, content=True)[0] == source_pin, 'Replacement changed before rollout')
            backup = target.with_name(f'.{target.name}.rollback-{OLD_SHA256}')
            mode = before['pins']['mode']
            gid = before['pins']['gid']
            old_pin, original = read_file(target, content=True)
            require(old_pin == before['target'], 'Target changed before staging')
            if action == 'install':
                try:
                    backup_pin, _ = read_file(backup, content=True)
                except FileNotFoundError:
                    staged_backup = stage(parent, target.name, original, mode, gid)
                    try:
                        # link is atomic and refuses to overwrite an existing backup.
                        os.link(staged_backup, backup.name, src_dir_fd=parent, dst_dir_fd=parent,
                                follow_symlinks=False)
                        os.fsync(parent)
                    finally:
                        os.unlink(staged_backup, dir_fd=parent)
                    backup_pin, _ = read_file(backup, content=True)
                require(backup_pin['sha256'] == OLD_SHA256
                        and stat.S_IMODE(backup_pin['st_mode']) == mode
                        and backup_pin['st_gid'] == gid, 'Rollback copy differs')
            else:
                backup_pin, replacement = read_file(backup, content=True)
                require(backup_pin['sha256'] == OLD_SHA256
                        and stat.S_IMODE(backup_pin['st_mode']) == mode
                        and backup_pin['st_gid'] == gid, 'Rollback copy differs')
                ast.parse(replacement, filename=backup.name)
            temporary = stage(parent, target.name, replacement, mode, gid)
            try:
                # All gates run again after staging and immediately before the only replacement.
                require(snapshot(target, service) == before, 'Operator changed during rollout')
                with directory(target.parent) as fresh:
                    require(os.fstat(fresh).st_ino == os.fstat(parent).st_ino
                            and os.fstat(fresh).st_dev == os.fstat(parent).st_dev, 'Target directory moved')
                os.replace(temporary, target.name, src_dir_fd=parent, dst_dir_fd=parent)
                temporary = None
                try:
                    os.fsync(parent)
                    after = snapshot(target, service)
                    wanted = NEW_SHA256 if action == 'install' else OLD_SHA256
                    require(after['target']['sha256'] == wanted and after['pins'] == before['pins'],
                            'Post-rollout hash, mode or pins differ')
                except Exception as error:
                    raise RuntimeError('Launcher replaced; verification failed; leave service stopped') from error
            finally:
                if temporary is not None:
                    os.unlink(temporary, dir_fd=parent)
            return dict(action=action, currentSha256=wanted, pinsSha256=after['pinsSha256'],
                        rollbackSha256=OLD_SHA256, rollback=str(backup), service='stopped')
        finally:
            os.close(lock)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('check', 'install', 'rollback'))
    parser.add_argument('--target', type=Path, required=True)
    parser.add_argument('--service', required=True)
    parser.add_argument('--expect-pins')
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args(argv)
    if (args.action != 'check') != args.apply or (args.action != 'check' and not args.expect_pins):
        parser.error('install/rollback require --apply and --expect-pins; check is read-only')
    os.umask(0o077)
    try:
        print(json.dumps(rollout(args.action, args.target, args.service, args.expect_pins), sort_keys=True))
        return 0
    except Exception as error:
        print(f'Coverage rollout refused/failed ({type(error).__name__}): {error}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
