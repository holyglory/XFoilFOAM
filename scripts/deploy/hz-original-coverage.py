#!/usr/bin/python3
"""Drive the pinned archive-only operator; install manually under its bin directory."""
from contextlib import closing as close_database
import datetime
import fcntl
import json
import os
import pathlib
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time

# Only the read-only local status probe has a deadline or automatic retry.
STATUS_TIMEOUT_SECONDS = 120
STATUS_ATTEMPTS = 3
STATUS_RETRY_SECONDS = 2
STOP_GRACE_SECONDS = 5
POLL_SECONDS = 0.1


def acquire_lock(base):
    fd = os.open(base / '.coverage.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1:
            raise RuntimeError('unsafe coverage lock')
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BaseException:
        os.close(fd)
        raise
    return fd


class OperationFailed(Exception):
    def __init__(self, **details):
        self.details = details


class Coverage:
    def __init__(self, base):
        self.base = base
        self.stop = threading.Event()
        self.operation = 'configuration'
        self.revision = None

    def closing(self, *_):
        # All child cleanup happens synchronously before releasing the writer lock.
        self.stop.set()

    def save(self, phase, extra=None):
        fd, name = tempfile.mkstemp(prefix='.coverage-status-', dir=self.base)
        try:
            with os.fdopen(fd, 'w') as stream:
                json.dump({'phase': phase, 'revision': self.revision,
                           'at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
                           **(extra or {})}, stream)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(name, self.base / 'coverage-status.json')
            directory = os.open(self.base, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            if os.path.exists(name):
                os.unlink(name)

    @staticmethod
    def terminate(process):
        # Include descendants, even when the immediate wrapper exited first.
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            process.communicate(timeout=STOP_GRACE_SECONDS)
        except subprocess.TimeoutExpired:
            pass
        # A wrapper can exit before a descendant that ignores TERM. Its exit
        # must not release the writer lock while that descendant keeps working.
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            return process.communicate(timeout=STOP_GRACE_SECONDS)
        except subprocess.TimeoutExpired as error:
            # Cleanup failure is not a retryable status timeout.
            raise OperationFailed(error='ChildStopTimeout') from error

    def command(self, args, *, status=False, log=None):
        if self.stop.is_set():
            return None
        command = [str(self.base / 'bin' / 'backup-control'), self.revision, *args]
        with subprocess.Popen(command, stdout=subprocess.PIPE if status else log,
                              stderr=subprocess.PIPE if status else log,
                              start_new_session=True) as process:
            deadline = time.monotonic() + STATUS_TIMEOUT_SECONDS if status else None
            try:
                while True:
                    if self.stop.is_set():
                        self.terminate(process)
                        return None
                    remaining = deadline - time.monotonic() if status else POLL_SECONDS
                    if status and remaining <= 0:
                        raise subprocess.TimeoutExpired(command, STATUS_TIMEOUT_SECONDS)
                    try:
                        output, error = process.communicate(timeout=min(POLL_SECONDS, remaining))
                        if status and error:
                            with (self.base / 'coverage-operator.log').open('ab') as diagnostic:
                                diagnostic.write(error)
                        return process.returncode, output
                    except subprocess.TimeoutExpired:
                        continue
            except BaseException:
                self.terminate(process)
                raise

    def invoke(self, phase, args):
        if self.stop.is_set():
            return False
        self.operation = phase
        self.save(phase)
        with (self.base / 'coverage-operator.log').open('ab') as log:
            result = self.command(args, log=log)
        if result is None:
            return False
        if result[0]:
            raise OperationFailed(exit=result[0])
        return not self.stop.is_set()

    def status(self, follow):
        self.operation = 'live-status'
        for attempt in range(1, STATUS_ATTEMPTS + 1):
            if self.stop.is_set():
                return None
            self.save(self.operation, {'attempt': attempt, 'timeoutSeconds': STATUS_TIMEOUT_SECONDS})
            try:
                result = self.command(['status', '--directory', str(follow)], status=True)
            except subprocess.TimeoutExpired:
                if self.stop.is_set():
                    return None
                if attempt == STATUS_ATTEMPTS:
                    raise OperationFailed(error='TimeoutExpired', attempts=attempt,
                                          timeoutSeconds=STATUS_TIMEOUT_SECONDS)
                self.save('live-status-retry', {'operation': self.operation, 'attempt': attempt,
                                               'error': 'TimeoutExpired'})
                if self.stop.wait(STATUS_RETRY_SECONDS):
                    return None
                continue
            if result is None:
                return None
            if result[0]:
                raise OperationFailed(exit=result[0])
            state = json.loads(result[1])
            if (not isinstance(state, dict) or not isinstance(state.get('inventory'), dict)
                    or type(state['inventory'].get('complete')) is not bool
                    or not isinstance(state.get('rows'), list)
                    or any(not isinstance(row, dict) or not isinstance(row.get('state'), str)
                           for row in state['rows'])):
                raise ValueError('invalid status inventory')
            return state

    def run(self):
        config = json.loads((self.base / 'coverage.json').read_text())
        self.revision = config['revision']
        scope = pathlib.Path(config['frozenFile'])
        frozen, follow = self.base / 'frozen-backup', self.base / 'live-originals'
        count = str(config.get('limit', 16))
        while not self.stop.is_set():
            self.operation = 'frozen-status'
            if (frozen / 'originals.sqlite3').exists():
                uri = (frozen / 'originals.sqlite3').resolve().as_uri() + '?mode=ro'
                with close_database(sqlite3.connect(uri, uri=True, timeout=5)) as check:
                    finished = check.execute("SELECT count(*) FROM originals WHERE state IN ('pending','uploaded')").fetchone()[0] == 0
                    deferred = check.execute("SELECT count(*) FROM originals WHERE state='deferred'").fetchone()[0]
                if finished and deferred and not self.invoke('frozen-version-copies', [
                        'versions', '--apply', '--directory', str(frozen), '--scope', str(scope), '--until-complete']):
                    break
            if not self.invoke('frozen-backup', [
                    'backup', '--apply', '--directory', str(frozen), '--scope', str(scope),
                    '--limit', count, '--until-complete', '--retry-deferred']):
                break
            if not self.invoke('frozen-version-copies', [
                    'versions', '--apply', '--directory', str(frozen), '--scope', str(scope), '--until-complete']):
                break
            # Keep the frozen receipt fixed; refresh only a completed live inventory.
            flags = []
            if (follow / 'originals.sqlite3').exists():
                state = self.status(follow)
                if state is None:
                    break
                if state['inventory']['complete'] and all(row['state'] not in ('pending', 'uploaded') for row in state['rows']):
                    flags.append('--refresh')
            if not self.invoke('live-inventory', [
                    'inventory', '--directory', str(follow), '--limit', '32', '--until-complete', *flags]):
                break
            if not self.invoke('live-backup', [
                    'backup', '--apply', '--directory', str(follow), '--limit', count,
                    '--until-complete', '--retry-deferred', '--capture-live-versions']):
                break
            self.operation = 'waiting-for-new-originals'
            self.save(self.operation)
            self.stop.wait(config.get('rescanSeconds', 3600))
        self.save('quiesced')


def main():
    os.umask(0o077)
    base = pathlib.Path(__file__).absolute().parent.parent
    # A rejected second writer must not overwrite the owner's status.
    try:
        lock = acquire_lock(base)
    except (OSError, RuntimeError) as error:
        print(f'Coverage writer lock refused: {type(error).__name__}', file=sys.stderr)
        return 1
    try:
        coverage = Coverage(base)
        signal.signal(signal.SIGTERM, coverage.closing)
        signal.signal(signal.SIGINT, coverage.closing)
        try:
            coverage.run()
        except Exception as error:
            details = error.details if isinstance(error, OperationFailed) else {'error': type(error).__name__}
            coverage.save('requires-inspection', {'operation': coverage.operation, **details})
            print(f'Coverage stopped: {coverage.operation}: {details}', file=sys.stderr)
            return 1
        return 0
    finally:
        os.close(lock)


if __name__ == '__main__':
    sys.exit(main())
