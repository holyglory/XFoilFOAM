"""Local process/file integration; every executable and operator path is disposable."""
import ast
import datetime
import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

ROOT = Path(__file__).absolute().parents[1]
LAUNCHER = ROOT / 'scripts/deploy/hz-original-coverage.py'
ROLLOUT = LAUNCHER.with_name('rollout-hz-original-coverage.py')
ORIGINAL = ROOT / 'tests/fixtures/original-coverage/coverage-original.py'
OLD_SHA = 'a0016d44bd9e8cb8a2f400b6666486da92540128e4e5e58751f852b597d025d6'
REVISION = 'f7' * 20
REAL_RUN = subprocess.run

CONTROL = '''#!/usr/bin/python3
import json, os, pathlib, signal, subprocess, sys, time
base = pathlib.Path(__file__).absolute().parent.parent
args = sys.argv[1:]
with (base/'calls').open('a') as log:
    log.write(json.dumps(dict(args=args,pid=os.getpid()))+'\\n');log.flush()
settings = json.loads((base/'fixture.json').read_text())
mode = args[1]
if settings.get('pause') == mode:
    if settings.get('descendant'):
        code = "import pathlib,signal,sys,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);p=pathlib.Path(sys.argv[1]);exec('while True: p.write_text(str(time.monotonic()));time.sleep(.01)')"
        descendant = subprocess.Popen([sys.executable,'-c',code,str(base/'heartbeat')])
        (base/'descendant.pid').write_text(str(descendant.pid))
    else: signal.signal(signal.SIGTERM, signal.SIG_IGN)
    while True: time.sleep(.01)
if mode == 'status':
    n = len([line for line in (base/'calls').read_text().splitlines() if json.loads(line)['args'][1]=='status'])
    if n <= settings.get('timeouts', 0): time.sleep(20)
    time.sleep(settings.get('delay', 0))
    if settings.get('badJson'): print('not JSON')
    elif settings.get('badSchema'): print('{}')
    else: print(json.dumps(dict(inventory=dict(complete=settings.get('complete',True)),rows=settings.get('rows',[]))))
if settings.get('fail') == mode: sys.exit(settings.get('exit', 7))
'''


def load(path):
    spec = importlib.util.spec_from_file_location('fixture_' + path.stem.replace('-', '_'), path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Disposable(unittest.TestCase):
    def setUp(self):
        scratch = ROOT / '.codex-artifacts'
        scratch.mkdir(exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(prefix='original-coverage-', dir=scratch)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.started = time.time()
        self.base = self.root / 'operator fixture'
        (self.base / 'bin').mkdir(parents=True, mode=0o700)
        self.base.chmod(0o700)
        (self.base / 'bin').chmod(0o700)
        self.target = self.base / 'bin' / 'coverage'
        self.scope = self.base / 'frozen.jsonl'
        self.scope.write_bytes(b'{"fixture":"immutable scope"}\n')
        self.scope.chmod(0o600)
        self.config = self.base / 'coverage.json'
        self.config.write_text(json.dumps(dict(revision=REVISION, frozenFile=str(self.scope), limit=13, rescanSeconds=3600)))
        self.config.chmod(0o600)
        self.control = self.base / 'bin' / 'backup-control'
        self.control.write_text(CONTROL)
        self.control.chmod(0o700)
        (self.base / 'live-originals').mkdir()
        (self.base / 'live-originals' / 'originals.sqlite3').write_bytes(b'fixture live checkpoint')
        (self.base / 'fixture.json').write_text('{}')

    def owned_target(self):
        # There is no test mode or environment variable authorizing real operator paths.
        self.assertTrue(self.target.is_relative_to(self.root))
        return self.target

    def pinned_bytes(self):
        files = [self.config, self.scope, self.control, self.base/'live-originals'/'originals.sqlite3']
        return {str(p): p.read_bytes() for p in files}


class LauncherJourney(Disposable):
    def setUp(self):
        super().setUp()
        shutil.copyfile(LAUNCHER, self.target)
        self.target.chmod(0o750)
        self.before = self.pinned_bytes()
        self.processes = []
        self.addCleanup(self.reap)

    def reap(self):
        for process in self.processes:
            if process.poll() is None:
                process.terminate()
            try:
                process.communicate(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate(timeout=3)
        descendant = self.base/'descendant.pid'
        if descendant.exists():
            try:
                os.kill(int(descendant.read_text()), signal.SIGKILL)
            except ProcessLookupError:
                pass

    def launch(self, settings=None, *, timeout=.2, attempts=3, retry=.02):
        (self.base/'fixture.json').write_text(json.dumps(settings or {}))
        # Load a COPY of the exact source. Timing changes exist only in this test
        # interpreter, not in the launcher CLI, environment, or installed files.
        code = ('import importlib.machinery,importlib.util,sys; '
                'loader=importlib.machinery.SourceFileLoader("coverage_fixture",sys.argv[1]); '
                's=importlib.util.spec_from_loader(loader.name,loader); '
                'm=importlib.util.module_from_spec(s);s.loader.exec_module(m); '
                f'm.STATUS_TIMEOUT_SECONDS={timeout!r};m.STATUS_ATTEMPTS={attempts!r};'
                f'm.STATUS_RETRY_SECONDS={retry!r};m.STOP_GRACE_SECONDS=.1; '
                'sys.exit(m.main())')
        process = subprocess.Popen([sys.executable, '-B', '-c', code, str(self.owned_target())],
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.processes.append(process)
        return process

    def calls(self):
        path = self.base/'calls'
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def status(self):
        return json.loads((self.base/'coverage-status.json').read_text())

    def until(self, condition):
        end = time.monotonic() + 4
        while time.monotonic() < end:
            try:
                result = condition()
                if result:
                    return result
            except (FileNotFoundError, json.JSONDecodeError):
                pass
            if self.processes and self.processes[-1].poll() is not None:
                self.fail('fixture launcher exited early: ' + self.processes[-1].communicate()[1].decode())
            time.sleep(.01)
        self.fail('fixture did not reach expected boundary')

    def stop(self, process):
        process.send_signal(signal.SIGTERM)
        _, error = process.communicate(timeout=3)
        self.assertEqual(process.returncode, 0, error)
        self.assertEqual(self.status()['phase'], 'quiesced')
        self.assertEqual(self.pinned_bytes(), self.before)

    def failed(self, process, operation):
        _, error = process.communicate(timeout=4)
        self.assertEqual(process.returncode, 1, error)
        state = self.status()
        self.assertEqual((state['phase'], state['operation'], state['revision']),
                         ('requires-inspection', operation, REVISION))
        self.assertIn(b'Coverage stopped', error)
        self.assertGreaterEqual(datetime.datetime.fromisoformat(state['at']).timestamp(), self.started)
        self.assertEqual(self.pinned_bytes(), self.before)
        return state

    def test_exact_source_and_default_budget(self):
        self.assertEqual(hashlib.sha256(ORIGINAL.read_bytes()).hexdigest(), OLD_SHA)
        values = {node.targets[0].id: ast.literal_eval(node.value) for node in ast.parse(LAUNCHER.read_bytes()).body
                  if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)}
        self.assertEqual([values[key] for key in ('STATUS_TIMEOUT_SECONDS','STATUS_ATTEMPTS','STATUS_RETRY_SECONDS')], [120,3,2])

    def test_slow_read_preserves_all_original_commands_and_refresh_gate(self):
        process = self.launch(dict(delay=.3), timeout=1)
        self.until(lambda: self.status()['phase']=='waiting-for-new-originals')
        args = [call['args'] for call in self.calls()]
        frozen, follow = str(self.base/'frozen-backup'), str(self.base/'live-originals')
        self.assertEqual(args, [
            [REVISION,'backup','--apply','--directory',frozen,'--scope',str(self.scope),'--limit','13','--until-complete','--retry-deferred'],
            [REVISION,'versions','--apply','--directory',frozen,'--scope',str(self.scope),'--until-complete'],
            [REVISION,'status','--directory',follow],
            [REVISION,'inventory','--directory',follow,'--limit','32','--until-complete','--refresh'],
            [REVISION,'backup','--apply','--directory',follow,'--limit','13','--until-complete','--retry-deferred','--capture-live-versions']])
        self.stop(process)

    def test_incomplete_or_unfinished_inventory_never_refreshes(self):
        for state in (dict(complete=False), dict(rows=[dict(state='pending')]), dict(rows=[dict(state='uploaded')])):
            with self.subTest(state=state):
                (self.base/'calls').unlink(missing_ok=True)
                process = self.launch(state)
                self.until(lambda: any(c['args'][1]=='inventory' for c in self.calls()))
                inventory = next(c['args'] for c in self.calls() if c['args'][1]=='inventory')
                self.assertNotIn('--refresh', inventory)
                self.until(lambda: self.status()['phase']=='waiting-for-new-originals')
                self.stop(process)

    def test_timeout_retry_reaps_first_child_before_continuing(self):
        process = self.launch(dict(timeouts=1))
        self.until(lambda: self.status()['phase']=='waiting-for-new-originals')
        probes = [call for call in self.calls() if call['args'][1]=='status']
        self.assertEqual(len(probes), 2)
        for probe in probes:
            with self.assertRaises(ProcessLookupError):
                os.kill(probe['pid'], 0)
        self.stop(process)

    def test_timeout_exhaustion_is_bounded_and_publishes_actual_failure(self):
        started = time.monotonic()
        state = self.failed(self.launch(dict(timeouts=99), timeout=.12), 'live-status')
        self.assertLess(time.monotonic()-started, 3)
        self.assertEqual((state['error'], state['attempts']), ('TimeoutExpired',3))
        self.assertEqual([c['args'][1] for c in self.calls()], ['backup','versions','status','status','status'])
        for call in self.calls():
            with self.assertRaises(ProcessLookupError):
                os.kill(call['pid'], 0)

    def test_real_failures_are_never_retried_or_left_at_old_phase(self):
        for settings, expected in ((dict(fail='status',exit=9),dict(exit=9)),
                                   (dict(badJson=True),dict(error='JSONDecodeError')),
                                   (dict(badSchema=True),dict(error='ValueError'))):
            with self.subTest(settings=settings):
                (self.base/'calls').unlink(missing_ok=True)
                state = self.failed(self.launch(settings), 'live-status')
                self.assertTrue(all(state[k]==v for k,v in expected.items()))
                self.assertEqual([c['args'][1] for c in self.calls()], ['backup','versions','status'])

    def test_write_failure_is_not_retried(self):
        state = self.failed(self.launch(dict(fail='backup',exit=11)), 'frozen-backup')
        self.assertEqual(state['exit'], 11)
        self.assertEqual(len(self.calls()), 1)

    def test_termination_reaps_term_resistant_status_and_write_child(self):
        for operation, phase in (('status','live-status'), ('backup','frozen-backup')):
            with self.subTest(operation=operation):
                (self.base/'calls').unlink(missing_ok=True)
                process = self.launch(dict(pause=operation), timeout=10)
                call = self.until(lambda: next((c for c in self.calls() if c['args'][1]==operation), None))
                self.assertEqual(self.status()['phase'], phase)
                self.stop(process)
                with self.assertRaises(ProcessLookupError):
                    os.kill(call['pid'], 0)
                self.assertEqual(self.calls()[-1], call)

    def test_termination_interrupts_retry_wait_and_sleep(self):
        process = self.launch(dict(timeouts=99), timeout=.1, retry=10)
        self.until(lambda: self.status()['phase']=='live-status-retry')
        before = self.calls()
        self.stop(process)
        self.assertEqual(self.calls(), before)

    def test_termination_kills_descendant_when_write_wrapper_exits_first(self):
        process = self.launch(dict(pause='backup',descendant=True), timeout=10)
        heartbeat = self.base/'heartbeat'
        self.until(heartbeat.exists)
        self.stop(process)
        before = heartbeat.read_bytes()
        time.sleep(.08)
        self.assertEqual(heartbeat.read_bytes(), before, 'descendant kept writing after quiesced')

    def test_second_writer_cannot_change_status_or_start_a_child(self):
        first = self.launch(dict(pause='status'), timeout=10)
        self.until(lambda: any(c['args'][1]=='status' for c in self.calls()))
        before, calls = (self.base/'coverage-status.json').read_bytes(), self.calls()
        second = self.launch(dict(pause='status'), timeout=10)
        _, error = second.communicate(timeout=2)
        self.assertEqual(second.returncode, 1)
        self.assertIn(b'lock refused', error)
        self.assertEqual((self.base/'coverage-status.json').read_bytes(), before)
        self.assertEqual(self.calls(), calls)
        self.stop(first)

    def test_frozen_deferred_prepass_and_read_only_sqlite(self):
        checkpoint = self.base/'frozen-backup'/'originals.sqlite3'
        checkpoint.parent.mkdir()
        with sqlite3.connect(checkpoint) as db:
            db.execute('CREATE TABLE originals (state TEXT)')
            db.execute("INSERT INTO originals VALUES ('deferred')")
        before = checkpoint.read_bytes()
        process = self.launch()
        self.until(lambda: self.status()['phase']=='waiting-for-new-originals')
        self.assertEqual([c['args'][1] for c in self.calls()][:3], ['versions','backup','versions'])
        self.stop(process)
        self.assertEqual(checkpoint.read_bytes(), before)

    def test_sqlite_and_spawn_failure_publish_current_operation(self):
        checkpoint = self.base/'frozen-backup'/'originals.sqlite3'
        checkpoint.parent.mkdir()
        checkpoint.write_bytes(b'invalid sqlite')
        state = self.failed(self.launch(), 'frozen-status')
        self.assertEqual(state['error'], 'DatabaseError')
        self.assertEqual(self.calls(), [])
        checkpoint.unlink()
        original = self.control.read_bytes()
        self.control.unlink()
        process = self.launch()
        process.communicate(timeout=3)
        self.assertEqual(self.status()['operation'], 'frozen-backup')
        self.assertEqual(self.status()['error'], 'FileNotFoundError')
        self.control.write_bytes(original)


class RolloutJourney(Disposable):
    def setUp(self):
        super().setUp()
        self.target.write_bytes(ORIGINAL.read_bytes())
        self.target.chmod(0o750)
        release = self.root/'reviewed source'
        release.mkdir()
        for source in (LAUNCHER, ROLLOUT):
            shutil.copyfile(source, release/source.name)
            (release/source.name).chmod(0o600)
        self.operator = load(release/ROLLOUT.name)
        self.service = 'fixture-original-coverage.service'
        self.service_values = dict(LoadState='loaded',ActiveState='inactive',SubState='dead',
                                  MainPID='0',ControlPID='0',Job='',TriggeredBy='',NeedDaemonReload='no',
                                  TasksCurrent='[not set]', ControlGroup='',
                                  ExecStart='{ path=/usr/bin/python3 ; argv[]=/usr/bin/python3 '
                                  + shlex_quote(str(self.target)) + ' ; ignore_errors=no ; }')
        self.queries = []
        self.query_patch = patch.object(self.operator.subprocess, 'run', side_effect=self.query)
        self.query_patch.start()
        self.addCleanup(self.query_patch.stop)
        self.pins = self.pinned_bytes()

    def query(self, args, **options):
        self.assertEqual(args[:4], ['/usr/bin/systemctl','--user','show',self.service])
        self.assertEqual(options, dict(capture_output=True,text=True,timeout=10,check=True))
        self.queries.append(args)
        return subprocess.CompletedProcess(args, 0, '\n'.join(k+'='+v for k,v in self.service_values.items()), '')

    def check(self):
        return self.operator.rollout('check', self.owned_target(), self.service)

    def apply(self, action='install', token=None):
        return self.operator.rollout(action, self.owned_target(), self.service,
                                     token if token is not None else self.check()['pinsSha256'])

    def test_manual_install_and_rollback_preserve_mode_and_every_pin(self):
        before = self.target.read_bytes()
        review = self.check()
        result = self.apply(token=review['pinsSha256'])
        self.assertEqual(self.target.read_bytes(), LAUNCHER.read_bytes())
        self.assertEqual(stat.S_IMODE(self.target.stat().st_mode), 0o750)
        self.assertEqual(self.target.stat().st_gid, self.control.stat().st_gid)
        backup = Path(result['rollback'])
        self.assertTrue(backup.is_relative_to(self.root))
        self.assertEqual(backup.read_bytes(), before)
        self.assertEqual(self.pinned_bytes(), self.pins)
        self.assertEqual(self.check()['pinsSha256'], review['pinsSha256'])
        self.assertEqual(self.apply('rollback')['currentSha256'], OLD_SHA)
        self.assertEqual(self.target.read_bytes(), before)
        self.assertEqual(stat.S_IMODE(self.target.stat().st_mode), 0o750)
        self.assertEqual(self.pinned_bytes(), self.pins)
        self.assertEqual(backup.read_bytes(), before)
        self.assertFalse((self.base/'calls').exists())
        self.assertFalse((self.base/'coverage-status.json').exists())
        self.assertFalse(list(self.target.parent.glob('*.new-*')))

    def test_refuse_running_wrong_or_unproven_service(self):
        original = self.target.read_bytes()
        for key, value in (('ActiveState','active'),('SubState','failed'),('MainPID','23'),('ControlPID','23'),
                           ('Job','4'),('TriggeredBy','some.timer'),('NeedDaemonReload','yes'),
                           ('TasksCurrent','1'),('ControlGroup','/remaining-writer'),
                           ('LoadState','not-found'),('ExecStart','{ path=/wrong ; argv[]=/wrong ; }')):
            with self.subTest(key=key):
                with patch.dict(self.service_values, {key:value}):
                    with self.assertRaises(ValueError):
                        self.check()
                self.assertEqual(self.target.read_bytes(), original)
        for failure in (subprocess.TimeoutExpired('fixture systemctl',10),subprocess.CalledProcessError(1,'fixture systemctl')):
            with patch.object(self.operator.subprocess,'run',side_effect=failure) as call:
                with self.assertRaises(type(failure)):
                    self.check()
                self.assertEqual(call.call_count,1)

    def test_refuse_unknown_hashes_stale_pins_modes_and_wrong_owner(self):
        token = self.check()['pinsSha256']
        self.target.write_bytes(b'unknown launcher')
        with self.assertRaises(ValueError): self.apply(token=token)
        self.assertEqual(self.target.read_bytes(), b'unknown launcher')
        self.target.write_bytes(ORIGINAL.read_bytes())
        self.config.write_text(self.config.read_text()+'\n')
        with self.assertRaises(ValueError): self.apply(token=token)
        self.target.chmod(0o770)
        with self.assertRaises(ValueError): self.check()
        self.target.chmod(0o640)
        with self.assertRaises(ValueError): self.check()
        self.target.chmod(0o750)
        with patch.object(self.operator.os,'geteuid',return_value=-1):
            with self.assertRaises(ValueError): self.check()

    def test_no_symlinks_or_hardlinks_in_target_source_or_pins(self):
        for path in (self.target,self.config,self.scope,self.control,self.operator.SOURCE):
            with self.subTest(path=path.name):
                saved = path.with_name(path.name+'.saved')
                path.rename(saved)
                path.symlink_to(saved)
                with self.assertRaises(OSError): self.check()
                path.unlink()
                saved.rename(path)
                sibling = path.with_name(path.name+'.hardlink')
                os.link(path,sibling)
                with self.assertRaises(ValueError): self.check()
                sibling.unlink()
        moved = self.base.with_name('moved operator')
        self.base.rename(moved)
        self.base.symlink_to(moved, target_is_directory=True)
        try:
            with self.assertRaises(OSError): self.check()
        finally:
            self.base.unlink()
            moved.rename(self.base)

    def test_writer_lock_prevents_any_replacement(self):
        token = self.check()['pinsSha256']
        with (self.base/'.coverage.lock').open('w') as stream:
            os.fchmod(stream.fileno(), 0o600)
            fcntl.flock(stream,fcntl.LOCK_EX|fcntl.LOCK_NB)
            with self.assertRaises(BlockingIOError): self.apply(token=token)
        self.assertEqual(self.target.read_bytes(), ORIGINAL.read_bytes())
        self.assertFalse(list(self.target.parent.glob('*.rollback-*')))

    def test_every_gate_is_rechecked_after_staging_before_atomic_replace(self):
        token = self.check()['pinsSha256']
        original_stage = self.operator.stage
        def changed(parent, name, payload, mode, gid):
            result = original_stage(parent,name,payload,mode,gid)
            self.config.write_text(self.config.read_text()+'\n')
            return result
        with patch.object(self.operator,'stage',side_effect=changed):
            with self.assertRaises(ValueError): self.apply(token=token)
        self.assertEqual(self.target.read_bytes(), ORIGINAL.read_bytes())
        self.assertFalse(list(self.target.parent.glob('*.new-*')))

    def test_failed_replace_and_corrupt_backup_leave_original_intact(self):
        token = self.check()['pinsSha256']
        with patch.object(self.operator.os,'replace',side_effect=OSError('fixture atomic replace failed')):
            with self.assertRaises(OSError): self.apply(token=token)
        self.assertEqual(self.target.read_bytes(), ORIGINAL.read_bytes())
        self.assertEqual(self.pinned_bytes(), self.pins)
        backup = next(self.target.parent.glob('.*.rollback-*'))
        backup.write_bytes(b'wrong backup')
        with self.assertRaises(ValueError): self.apply(token=token)
        self.assertEqual(backup.read_bytes(), b'wrong backup')
        self.assertEqual(self.target.read_bytes(), ORIGINAL.read_bytes())

    def test_rollback_refuses_changed_replacement_or_backup(self):
        result = self.apply()
        backup = Path(result['rollback'])
        backup.write_bytes(b'bad rollback')
        with self.assertRaises(ValueError): self.apply('rollback')
        self.assertEqual(self.target.read_bytes(), LAUNCHER.read_bytes())
        backup.write_bytes(ORIGINAL.read_bytes())
        self.target.write_bytes(b'other replacement')
        with self.assertRaises(ValueError): self.apply('rollback', token=result['pinsSha256'])
        self.assertEqual(self.target.read_bytes(), b'other replacement')

    def test_changed_source_is_never_installed_and_cli_is_explicit(self):
        token = self.check()['pinsSha256']
        self.operator.SOURCE.write_bytes(LAUNCHER.read_bytes()+b'\n')
        with self.assertRaises(ValueError): self.apply(token=token)
        self.assertEqual(self.target.read_bytes(), ORIGINAL.read_bytes())
        command = [sys.executable,'-B',str(ROLLOUT),'install','--target',str(self.owned_target()),'--service',self.service]
        completed = REAL_RUN(command,capture_output=True,timeout=2)
        self.assertEqual(completed.returncode,2)
        self.assertIn(b'--apply and --expect-pins',completed.stderr)
        self.assertEqual(self.target.read_bytes(), ORIGINAL.read_bytes())


def shlex_quote(value):
    import shlex
    return shlex.quote(value)


def run_suite():
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromModule(sys.modules[__name__]))
    if not result.wasSuccessful():
        raise SystemExit(1)


if __name__ == '__main__':
    run_suite()
