"""Transfer-only handoff for a reviewed hz-solver2 control cutover.

Called under the canonical deployment lock. The private intent is durable before
COMMIT. Its PostgreSQL xid8 distinguishes a lost reply from an aborted write.
No credentials, outbox records, lease tokens or payloads leave PostgreSQL.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import select
import stat
import subprocess
import sys
import time
from uuid import UUID


# Transfer admission paths from R99 227d643a and R100e cefad117, respectively.
WRITER_FILES = [
    "archive-reclaim-service", "index", "progressive-archive-reclaim",
    "progressive-archive-service", "progressive-delivery-selection",
    "progressive-publication-selection", "progressive-worker-archive-delivery", "remote-solver",
]
ORIGINAL_WRITER_SHA = "3afbe6017e6410120dddeddf01f6e65cb4cb85bb25d652ca7321502d511e96d5"
REPLACEMENT_WRITER_SHA = "5df8bb1ab21962972288dec6d0ee1658aca696f69176b1bea29cfd8b40ba8967"
# R100g was the *replacement* in v1. Its eight admission files are still
# identical in R104. Keep v1's two roles intact, including old intents.
R100G = "da79019a412dee0d94ad2c54fc980c1e02f0b7cd"
R100G_TREE = "c37b94c4338e4be13c5c38a4b2447113c0015126bdb2a2dfd850bf4c6c8e98dc"
R100G_BUILD = "hz-fast-pilots-227d643ac93d-20261221"
R100G_IMAGE = "sha256:968687f099611aa3176ade383ee92a318d0ac3be6887bd9708730d720f4a49ef"
R100G_WRITER = "fbd7a0c5c10cb7e754fc901808c65e9f5d787f9037dbf10a4016a68d02add966"
R100G_TIP = ["1797879600000", "c96c1f49faf94aec1e150ed348a54a7fd137bbf630f315255cc86b2e937a644b"]
R105 = "795ee7f105d2ee84be540fddd40f7cab8ca56f66"
SUCCESSOR_FILES = [*WRITER_FILES, "retention-service", "worker-retirement",
                   "worker-retirement-original-media", "original-media-custody-client"]
WRITER_PROBE = r"""
const fs = require('node:fs'), h = require('node:crypto').createHash('sha256');
for (const name of process.argv.slice(1)) {
  const file = 'apps/sweeper/src/' + name + '.ts';
  h.update(file).update('\0').update(fs.readFileSync('/app/' + file)).update('\0');
}
console.log(JSON.stringify([process.env.AIRFOILFOAM_BUILD_ID,h.digest('hex')]));
"""
COUNTERS = {
    "unsettled_deliveries", "unsettled_cancellations", "progressive_archive_claims",
    "progressive_reclaim_claims", "brokered_reclaims", "evidence_deliveries", "prior_transactions",
}
SCOPE = """FROM sync_api_settings s JOIN sweeper_state w ON w.id=1
WHERE s.id=1 AND NOT w.enabled AND w.cpu_slots=96
  AND s.remote_solver_registered_id IS NOT NULL AND s.remote_solver_auth_token<>''
  AND s.upstream_base_url IS NOT NULL"""
IDENTITY = "json_build_array(s.instance_id,s.remote_solver_registered_id,s.remote_solver_cpu_budget)"
TIMEOUTS = "SET statement_timeout='8s'; SET lock_timeout='3s'; SET idle_in_transaction_session_timeout='15s';"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def maintenance_query():
    # Reuse the exact four maintenance counters without sourcing/executing the
    # engine driver. Treat only the pinned standalone SELECT as data.
    script = Path(__file__).with_name("rebuild-remote-solver-engine.sh").read_text()
    block = script.split("\nremote_transfer_activity() {\n", 1)[1]
    sql = block[block.index("WITH activity AS ("):block.index('FROM activity;"') + len("FROM activity;")]
    require(hashlib.sha256(sql.encode()).hexdigest() ==
            "06077cf50db7a0a6bdbd0a40a33dbd5a3c3543573d2b1a6328c6c933e50d5646",
            "maintenance transfer query changed")
    return sql.removesuffix(";")


def run(command, data=None):
    result = subprocess.run(command, input=data, capture_output=True, timeout=15, check=True)
    return result.stdout.decode().strip()


def fsync_directory(path):
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def validate_owner(owner):
    require(type(owner) is list and len(owner) == 3 and type(owner[2]) is int and
            all(str(UUID(item)) == item for item in owner[:2]), "unknown transfer owner")


def successor_source():
    """Derive the destination only from the independently pinned, verified release."""
    root = Path(__file__).resolve().parents[2]
    h = hashlib.sha256()
    for name in SUCCESSOR_FILES:
        relative = f"apps/sweeper/src/{name}.ts"
        path = root / relative
        require(path.resolve() == path and path.is_file(), "unsafe HZ writer source")
        h.update(relative.encode() + b"\0" + path.read_bytes() + b"\0")
    require(h.hexdigest() != R100G_WRITER, "indistinguishable HZ destination")
    migrations = root / "packages/db/migrations"
    entries = json.loads((migrations / "meta/_journal.json").read_bytes())["entries"][277:]
    journal = []
    for i, entry in enumerate(entries, 277):
        require(entry["idx"] == i and re.fullmatch(r"[0-9]{4}_[a-z0-9_]+", entry["tag"]),
                "unexpected HZ migration sequence")
        digest = hashlib.sha256((migrations / (entry["tag"] + ".sql")).read_bytes()).hexdigest()
        journal.append([str(entry["when"]), digest])
    require(len(journal) >= 6 and journal[0] == R100G_TIP, "unrecognized HZ journal")
    return h.hexdigest(), journal


class Handoff:
    def __init__(self, state, revision, tree, writer, build, compose, action):
        self.path = state / "hz-control-transfer.json"
        self.binding = dict(version=1, revision=revision, tree=tree, writer=writer, build=build)
        self.journal = None
        self.original_journal = [R100G_TIP]
        self.scope = SCOPE
        self.sweeper = None
        self.intent_limit = 1024
        self.compose = compose
        source = os.environ.get("HZ_CONTROL_TRANSFER_FROM")
        destination = os.environ.get("HZ_CONTROL_TRANSFER_TARGET_TREE_SHA256")
        candidate = os.environ.get("HZ_CONTROL_TRANSFER_TARGET_WRITER_SHA256")
        if source == R105:
            require(destination == tree and os.environ.get("HZ_CONTROL_TRANSFER_CUTOVER") == revision
                    and revision != source, "unreviewed HZ sweeper transition")
            target, self.journal = successor_source()
            require(candidate == target, "HZ target writer differs from review")
            # Only the independently reviewed successor ships the v3 guard.
            guard = runpy.run_path(str(Path(__file__).with_name("hz_r105_sweeper.py")))
            self.sweeper = guard["SweeperTransfer"](self, source, target, action)
            self.original_journal = self.journal[:-1]
            self.scope += self.sweeper.scope
            self.intent_limit = 2048
        elif source or destination or candidate:
            require(source == R100G and build == R100G_BUILD and
                    (action == "reconcile" or os.environ.get("HZ_CONTROL_ORIGIN_TREE") == R100G_TREE) and
                    revision != source and tree != R100G_TREE and destination == tree and
                    os.environ.get("HZ_CONTROL_TRANSFER_CUTOVER") == revision, "unreviewed HZ transition")
            target, self.journal = successor_source()
            require(candidate == target, "HZ target writer differs from review")
            self.binding.update(version=2, source=source, sourceTree=R100G_TREE,
                                original=R100G_WRITER, replacement=target, originalImage=R100G_IMAGE)
        self.psql = [*compose, "exec", "-T", "postgres", "psql", "-X", "-qAt", "-v",
                     "ON_ERROR_STOP=1", "-U", "aerodb", "-d", "aerodb"]
        self.activity = maintenance_query()

    def query(self, sql):
        return json.loads(run(self.psql, (TIMEOUTS + "\n" + sql + "\n").encode()))

    def verify_schema(self, original):
        # A failed migration client may have lost the COMMIT reply. Check
        # the complete suffix before allowing either writer to resume.
        if self.sweeper:
            # One read-only snapshot for the suffix and its schema objects.
            self.sweeper.schema(original)
            return
        journal = self.query(f"""SELECT json_agg(json_build_array(created_at::text, hash) ORDER BY created_at)
            FROM (SELECT created_at, hash FROM drizzle.__drizzle_migrations
                  WHERE created_at >= {R100G_TIP[0]} ORDER BY created_at LIMIT {len(self.journal)+1}) m;""")
        require(journal == (self.original_journal if original else self.journal), "HZ writer schema differs")

    def candidate_image(self):
        # Compose builds the tag of the original service. Pin its immutable
        # result before pausing, then recheck the tag before starting it.
        tag = run(["docker", "inspect", "--format", "{{.Config.Image}}", self.binding["writer"]])
        require(tag and not tag.startswith("-"), "missing HZ sweeper image reference")
        if self.sweeper:
            self.sweeper.verify_tag(tag)
        image = run(["docker", "image", "inspect", "--format", "{{.Id}}", tag])
        self.verify_target_image(image)
        return image

    def verify_target_image(self, image):
        require(re.fullmatch("sha256:[0-9a-f]{64}", image) and image != self.binding["originalImage"],
                "missing HZ replacement image")
        label = run(["docker", "image", "inspect", "--format",
                     '{{index .Config.Labels "io.xfoilfoam.hz-control.release"}}', image])
        require(label == self.binding["revision"] + ":" + self.binding["tree"], "HZ image release differs")

    def verify_image(self, current, original):
        image = run(["docker", "inspect", "--format", "{{.Image}}", current])
        if original:
            require(image == self.binding["originalImage"], "original HZ image changed")
        else:
            require(image == self.binding["image"], "replacement HZ image changed")
            self.verify_target_image(image)

    def migration_finished(self):
        # A detached Compose client can leave a migrator on the old journal.
        # First exclude the client, then its possible in-flight DB transaction,
        # and only then take a fresh snapshot of the journal.
        name = "hz-solver2-migrate-" + self.binding["revision"]
        require(not run(["docker", "ps", "-aq", "--filter", f"name=^/{name}$"]),
                "HZ migrator still present")
        if self.sweeper:
            # A client already absent cannot start another transaction.
            # Drain the transactions predating that observation, without
            # waiting for unrelated work started by later health polls.
            cutoff = self.query("SELECT (extract(epoch FROM clock_timestamp())*1000000)::bigint;")
            require(type(cutoff) is int, "invalid HZ server time")
            end = time.monotonic() + 15
            while self.query(f"""SELECT to_json(NOT EXISTS (SELECT FROM pg_prepared_xacts
                    WHERE database=current_database()) AND NOT EXISTS (SELECT FROM pg_stat_activity
                    WHERE datname=current_database() AND backend_type='client backend'
                    AND pid<>pg_backend_pid() AND xact_start<=to_timestamp({cutoff}/1000000.0)));""") is not True:
                require(time.monotonic() < end, "HZ migration transaction unconfirmed")
                time.sleep(1)
            return
        require(self.query("""SELECT to_json(NOT EXISTS (SELECT FROM pg_stat_activity
            WHERE datname=current_database() AND backend_type='client backend'
              AND pid<>pg_backend_pid() AND xact_start<=statement_timestamp()));""") is True,
                "HZ migration transaction unconfirmed")

    def before_restart(self, row, original):
        require(self.journal and self.inspect(row)[:2] == (True, "committed"), "unconfirmed HZ restart")
        stopped = run([*self.compose, "ps", "--all", "-q", "sweeper"])
        require(stopped == self.binding["writer"], "missing original HZ container")
        self.verify_image(stopped, True)
        if original or self.sweeper:
            self.migration_finished()
        if self.sweeper:
            self.sweeper.stopped(row)
            require(not self.counts(row, 0), "late HZ claim before restart")
        self.verify_schema(original)
        if not original:
            require(self.candidate_image() == row["image"], "retagged HZ replacement")

    def writer(self, expected="original"):
        current = run([*self.compose, "ps", "--status", "running", "-q", "sweeper"])
        original = current == self.binding["writer"]
        # A reviewed recovery may follow either side of the switch. The original
        # digest belongs only to the exact container recorded before the pause.
        role = "original" if original else "replacement"
        require(re.fullmatch("[0-9a-f]{64}", current) and expected in (role, "reconcile"),
                "missing or changed HZ sweeper")
        files = WRITER_FILES
        digest = ORIGINAL_WRITER_SHA if original else REPLACEMENT_WRITER_SHA
        if self.journal:
            self.verify_image(current, original)
            if expected == "reconcile" and original:
                self.migration_finished()
            self.verify_schema(original)
            files, digest = SUCCESSOR_FILES, self.binding[role]
        proof = run(["docker", "exec", current, "node", "-e", WRITER_PROBE, *files])
        require(json.loads(proof) == [self.binding["build"], digest], "unreviewed HZ transfer writer")
        if self.sweeper:
            self.sweeper.installed(current, original)

    def preflight(self):
        require(not os.path.lexists(self.path), "pending HZ handoff needs reconciliation")
        self.writer()
        if self.sweeper:
            self.sweeper.preflight()
        else:
            validate_owner(self.query(f"SELECT {IDENTITY} {self.scope};"))

    def arm(self):
        self.preflight()
        if self.journal:
            self.binding["image"] = self.candidate_image()
            if self.sweeper:
                self.sweeper.candidate(self.binding["image"])
        # The old writer can update heartbeat columns concurrently. Lock just
        # the one settings row until the intent has reached durable storage.
        begin = f"""{TIMEOUTS}
BEGIN;
SELECT json_build_object('owner',{IDENTITY},'prior',s.remote_solver_transfer_paused,
  'xid',pg_current_xact_id()::text) {self.scope} FOR UPDATE OF s;
"""
        with subprocess.Popen(self.psql, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.DEVNULL) as client:
            try:
                client.stdin.write(begin.encode())
                client.stdin.flush()
                require(select.select([client.stdout], [], [], 12)[0], "pause transaction unavailable")
                row = json.loads(client.stdout.readline())
                validate_owner(row["owner"])
                if self.sweeper:
                    require(row["prior"] is False, "R105 transfer state changed")
                require(type(row["prior"]) is bool and re.fullmatch(r"[1-9][0-9]{0,19}", row["xid"]),
                        "invalid transfer state")
                raw = json.dumps({**self.binding, **row}, sort_keys=True).encode() + b"\n"
                require(len(raw) < self.intent_limit, "oversized HZ transfer intent")
                # Directory ACLs may supersede umask. Disallow access at creation.
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                with os.fdopen(fd, "wb") as stream:
                    stream.write(raw)
                    stream.flush()
                    os.fsync(stream.fileno())
                fsync_directory(self.path.parent)
                require(self.path.read_bytes() == raw, "transfer intent readback failed")
                change = "" if row["prior"] else (
                    "UPDATE sync_api_settings SET remote_solver_transfer_paused=true WHERE id=1;\n"
                )
                client.communicate((change + "COMMIT;\n").encode(), timeout=12)
                require(client.returncode == 0, "pause commit acknowledgement missing")
            finally:
                if client.poll() is None:
                    client.kill()
        return row

    def read_intent(self, pin):
        info = self.path.lstat()
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and
                stat.S_IMODE(info.st_mode) == 0o600 and info.st_nlink == 1 and info.st_size < self.intent_limit,
                "unsafe transfer intent")
        raw = self.path.read_bytes()
        if pin:
            require(hashlib.sha256(raw).hexdigest() == pin, "transfer intent pin differs")
        row = json.loads(raw)
        if self.journal:
            require(re.fullmatch("sha256:[0-9a-f]{64}", row["image"]) and row["image"] != self.binding["originalImage"],
                    "invalid HZ replacement image")
            self.binding["image"] = row["image"]
        require(set(row) == {*self.binding, "owner", "prior", "xid"} and
                all(row[k] == v for k, v in self.binding.items()) and type(row["prior"]) is bool and
                re.fullmatch(r"[1-9][0-9]{0,19}", row["xid"]), "transfer intent differs")
        validate_owner(row["owner"])
        if self.sweeper:
            require(row["prior"] is False, "R105 prior pause differs")
        return row

    def inspect(self, row):
        result = self.query(f"""SELECT json_build_array({IDENTITY},s.remote_solver_transfer_paused,
            pg_xact_status('{row["xid"]}'::xid8), (extract(epoch from clock_timestamp())*1000000)::bigint)
            {self.scope};""")
        owner, paused, outcome, observed = result
        require(owner == row["owner"] and type(paused) is bool and type(observed) is int and
                outcome in ("committed", "aborted"), "unconfirmed pause ownership or transaction")
        return paused, outcome, observed

    def counts(self, row, cutoff):
        # A selection that took its snapshot before the pause can still be
        # committing its claim. Wait for those transactions, then sample again.
        result = self.query(f"""
SELECT json_build_array({IDENTITY}, s.remote_solver_transfer_paused,
  ({self.activity})::jsonb || jsonb_build_object(
    'brokered_reclaims',(SELECT count(*) FROM sync_remote_hub_binding_receipts
      WHERE reclaim_state='claiming' AND (reclaim_claim_expires_at IS NULL OR reclaim_claim_expires_at>clock_timestamp())),
    'evidence_deliveries',(SELECT count(*) FROM progressive_worker_evidence_delivery_claims
      WHERE claim_expires_at>clock_timestamp()),
    'prior_transactions',(SELECT count(*) FROM pg_stat_activity
      WHERE datname=current_database() AND backend_type='client backend' AND pid<>pg_backend_pid()
        AND xact_start <= to_timestamp({cutoff} / 1000000.0))))
{self.scope};""")
        owner, paused, counts = result
        require(owner == row["owner"] and paused is True and set(counts) == COUNTERS and
                all(type(n) is int and n >= 0 for n in counts.values()), "unknown transfer activity")
        return {k: v for k, v in counts.items() if v}

    def wait(self, row, timeout):
        paused, outcome, cutoff = self.inspect(row)
        require(paused and outcome == "committed", "transfer pause not confirmed")
        end = time.monotonic() + timeout
        previous = None
        while True:
            busy = self.counts(row, cutoff)
            require(time.monotonic() < end, "transfer quiescence timed out")
            if not busy and previous == {}:
                self.writer()
                if self.sweeper:
                    require(self.candidate_image() == self.binding["image"] and
                            self.inspect(row)[:2] == (True, "committed") and not self.counts(row, 0),
                            "late change before sweeper stop")
                return
            if busy and busy != previous:
                print("Waiting for HZ transfers", busy, flush=True)
            previous = busy
            time.sleep(min(2, max(0, end - time.monotonic())))

    def restore(self, row, expected):
        self.writer(expected)
        paused, outcome, _ = self.inspect(row)
        if self.sweeper:
            self.sweeper.before_restore(row, paused, outcome)
        if paused != row["prior"]:
            require(paused and outcome == "committed", "cannot attribute changed pause")
            instance, solver, budget = row["owner"]
            try:
                extra = f"AND EXISTS (SELECT 1 {self.scope})" if self.sweeper else ""
                changed = self.query(f"""UPDATE sync_api_settings s SET remote_solver_transfer_paused=false
                    WHERE id=1 AND remote_solver_transfer_paused AND instance_id='{instance}'::uuid
                    AND remote_solver_registered_id='{solver}'::uuid AND remote_solver_cpu_budget={budget}
                    AND EXISTS (SELECT FROM sweeper_state WHERE id=1 AND NOT enabled AND cpu_slots=96)
                    {extra}
                    RETURNING to_json(remote_solver_transfer_paused);""")
                require(changed is False, "transfer restoration refused")
            except (subprocess.SubprocessError, json.JSONDecodeError):
                # A lost COMMIT response is not a request to repeat the write.
                pass
        require(self.inspect(row)[0] is row["prior"], "transfer restoration not confirmed")
        self.path.unlink()
        fsync_directory(self.path.parent)
        print("Verified original HZ transfer pause", row["prior"])


def main():
    action, state, revision, tree, writer, build, lock, *compose = sys.argv[1:]
    os.umask(0o077)
    require(os.path.samefile(lock, 9), "deployment lock required")
    fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)
    require(re.fullmatch("[0-9a-f]{40}", revision) and re.fullmatch("[0-9a-f]{64}", tree)
            and re.fullmatch("[0-9a-f]{64}", writer) and build, "missing handoff binding")
    handoff = Handoff(Path(state), revision, tree, writer, build, compose, action)
    if handoff.sweeper:
        handoff.sweeper.check_lock(Path(lock))
    if action == "preflight":
        handoff.preflight()
    elif action == "arm":
        timeout = int(os.environ.get("HZ_CONTROL_TRANSFER_TIMEOUT_SECONDS", "300"))
        require(1 <= timeout <= 300, "invalid transfer wait")
        handoff.wait(handoff.arm(), timeout)
    elif action == "stopped":
        row = handoff.read_intent(None)
        require(not run([*compose, "ps", "--status", "running", "-q", "sweeper"]),
                "old sweeper still running")
        require(not handoff.counts(row, 0), "late HZ claim after writer stop")
    elif action == "migrate":
        require(handoff.sweeper, "named sweeper migration requires R105")
        handoff.sweeper.migrate(handoff.read_intent(None))
    elif action in ("rollback", "replacement"):
        handoff.before_restart(handoff.read_intent(None), action == "rollback")
    elif action in ("restore-original", "restore-replacement", "reconcile"):
        pin = os.environ.get("HZ_CONTROL_TRANSFER_RECONCILE") if action == "reconcile" else None
        require(action != "reconcile" or pin, "missing recovery pin")
        handoff.restore(handoff.read_intent(pin), action.removeprefix("restore-"))
    else:
        raise ValueError("invalid handoff action")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # Never echo invocation arguments, database errors or provider messages.
        reason = str(error) if type(error) is ValueError else type(error).__name__
        print("HZ control transfer hold:", reason, file=sys.stderr)
        sys.exit(12)
