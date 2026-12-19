#!/usr/bin/python3
"""Drive the deployed archive-only operator from a durable, private checkpoint."""
from contextlib import closing as close_database
import sqlite3
import datetime,json,os,pathlib,signal,subprocess,sys,threading,time
os.umask(0o077)
base=pathlib.Path(__file__).resolve().parent.parent;config=json.loads((base/'coverage.json').read_text());rev=config['revision']
scope=pathlib.Path(config['frozenFile']);frozen=base/'frozen-backup';follow=base/'live-originals'
stop=threading.Event();child=None
def closing(*_):
 stop.set()
 if child and child.poll() is None:child.send_signal(signal.SIGTERM)
signal.signal(signal.SIGTERM,closing);signal.signal(signal.SIGINT,closing)
def save(phase,extra=None):
 p=base/'coverage-status.json';tmp=base/'.coverage-status.tmp'
 with tmp.open('w') as f:json.dump({'phase':phase,'revision':rev,'at':datetime.datetime.now(datetime.timezone.utc).isoformat(),**(extra or {})},f);f.flush();os.fsync(f.fileno())
 os.replace(tmp,p);fd=os.open(base,os.O_RDONLY|os.O_DIRECTORY);os.fsync(fd);os.close(fd)
def invoke(phase,args):
 global child
 if stop.is_set():return False
 save(phase)
 with (base/'coverage-operator.log').open('ab') as log:
  child=subprocess.Popen([str(base/'bin'/'backup-control'),rev,*args],stdout=log,stderr=log)
  if stop.is_set():child.send_signal(signal.SIGTERM)
  rc=child.wait();child=None
 if stop.is_set():return False
 if rc:save('requires-inspection',{'operation':phase,'exit':rc});raise SystemExit(1)
 return True
count=str(config.get('limit',16))
while not stop.is_set():
 if (frozen/'originals.sqlite3').exists():
  with close_database(sqlite3.connect((frozen/'originals.sqlite3').resolve().as_uri()+'?mode=ro',uri=True,timeout=5)) as check:
   finished=check.execute("SELECT count(*) FROM originals WHERE state IN ('pending','uploaded')").fetchone()[0]==0
   deferred=check.execute("SELECT count(*) FROM originals WHERE state='deferred'").fetchone()[0]
  if finished and deferred and not invoke('frozen-version-copies',['versions','--apply','--directory',str(frozen),'--scope',str(scope),'--until-complete']):break
 if not invoke('frozen-backup',['backup','--apply','--directory',str(frozen),'--scope',str(scope),'--limit',count,'--until-complete','--retry-deferred']):break
 if not invoke('frozen-version-copies',['versions','--apply','--directory',str(frozen),'--scope',str(scope),'--until-complete']):break
 # The original frozen receipt remains fixed. A separate high-water inventory
 # includes later UUIDs. Existing HZ-owned generations are always reused.
 checkpoint=follow/'originals.sqlite3'
 flags=[]
 if checkpoint.exists():
  status=subprocess.run([str(base/'bin'/'backup-control'),rev,'status','--directory',str(follow)],capture_output=True,text=True,timeout=25)
  if status.returncode:raise SystemExit(1)
  state=json.loads(status.stdout)
  if state['inventory']['complete'] and all(r['state'] not in ('pending','uploaded') for r in state['rows']):flags.append('--refresh')
 if not invoke('live-inventory',['inventory','--directory',str(follow),'--limit','32','--until-complete',*flags]):break
 if not invoke('live-backup',['backup','--apply','--directory',str(follow),'--limit',count,'--until-complete','--retry-deferred','--capture-live-versions']):break
 save('waiting-for-new-originals')
 stop.wait(config.get('rescanSeconds',3600))
if stop.is_set():save('quiesced')
