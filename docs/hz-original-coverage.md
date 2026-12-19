# Manual original-history coverage launcher rollout

The operator can finish its read-only inventory check on a loaded controller
without losing coverage to the former 25-second timeout. The replacement gives
only `backup-control REVISION status --directory LIVE` 120 seconds per attempt,
with at most three attempts and two interruptible two-second pauses. It retries
only `TimeoutExpired`, after terminating and reaping the previous child. A
nonzero exit, invalid JSON/inventory, SQLite error, or spawn/cleanup failure
stops immediately with a fresh `requires-inspection` status naming the actual
operation and error/exit. Status stderr is retained in the private operator log.

All backup, versions and inventory arguments, page limits, revision, frozen
scope, live refresh condition, and rescan interval remain those of the original.
The launcher adds no deadline or retry to a mutating command. It adds no
scheduler, result acceptance, database migration, or solver behavior.

`SIGTERM`/`SIGINT` interrupt the current probe, retry pause, operation or rescan
sleep. Child process groups receive TERM, then KILL if still present, with
five-second cleanup waits. A successful stop publishes `quiesced` only after
cleanup. The private `.coverage.lock` permits one launcher or rollout at a time;
a rejected second launcher cannot overwrite the first launcher's status. The
three-probe timeout path is bounded by 394 seconds including the maximum cleanup
waits. Cleanup failure stops instead of opening another probe.

## Reviewable sources

| File | SHA256 |
| --- | --- |
| [Exact supplied original](../tests/fixtures/original-coverage/coverage-original.py) | `a0016d44bd9e8cb8a2f400b6666486da92540128e4e5e58751f852b597d025d6` |
| [Replacement launcher](../scripts/deploy/hz-original-coverage.py) | `ab37927f66185859329d49ae1ef198440dbe35fbcaef548f685068e020f10641` |

The retained original is a byte-for-byte reference fixture, never a test
entrypoint. The [rollout CLI](../scripts/deploy/rollout-hz-original-coverage.py)
pins both hashes in source. It accepts no alternate source, old hash, executable,
service controller, environment override, or test bypass. Keep the two reviewed
scripts together; the rollout reads its sibling replacement without executing
it. Reviewed source files and operator pins must be owned by the invoking user
and must not be writable by group or others. Do not copy the repository script directly into place: only the guarded
rollout should replace the existing known original.

## Operator procedure

Run locally as the user who owns the operator. Stop its exact user service
yourself and keep it stopped throughout review, install or rollback. The tool
never stops, starts, enables or schedules a service. There must be no pending
job, trigger unit, remaining task/control group, or pending daemon reload. The
loaded unit must be `inactive/dead`, with zero main/control PIDs, and its sole
ExecStart must identify exactly the target launcher, either directly or through
`/usr/bin/python3`. An unknown or unavailable service state refuses the operation.

Use the real absolute launcher path under the operator's `bin` directory and
the exact existing `.service` name in place of these placeholders:

```sh
python3 scripts/deploy/rollout-hz-original-coverage.py check \
  --target /ABSOLUTE/OPERATOR/bin/LAUNCHER --service EXISTING.service
```

Review `currentSha256`, `sourceSha256`, `pins`, and `pinsSha256` in its JSON
output. The pins bind the target, service, owner/group/mode, revision and exact
bytes of `coverage.json`, `bin/backup-control`, and the configured frozen scope.
The check does not invoke backup-control, open checkpoint databases, read
credentials, connect to peers or mutate operator files.

After reviewing the actual replacement file, copy that exact returned
`pinsSha256` value into this explicit command:

```sh
python3 scripts/deploy/rollout-hz-original-coverage.py install --apply \
  --target /ABSOLUTE/OPERATOR/bin/LAUNCHER --service EXISTING.service \
  --expect-pins REVIEWED_PINS_SHA256
```

Before replacement, the CLI checks user ownership, private writable ownership
boundaries, regular single-link files, executable mode, every path component
without symlinks, exact old hash, source hash/syntax, stopped service and unchanged
pins. It acquires the same writer lock, repeats the checks, creates and fsyncs a
non-overwriting rollback copy, stages the new bytes in the target directory,
preserves uid/gid/mode, rechecks all gates, then atomically replaces only the
target and fsyncs its directory. Unknown bytes or a changed gate refuse before
replacement. It verifies the installed hash and unchanged pins afterwards.
An error after replacement explicitly reports that replacement occurred and
requires leaving the service stopped for inspection.

The rollback file is a sibling named
`.LAUNCHER.rollback-a0016d44bd9e8cb8a2f400b6666486da92540128e4e5e58751f852b597d025d6`.
Keep it. Config, frozen scopes, checkpoints, receipts, logs, backup-control and
service definitions are not replaced. After a successful install, starting and
observing the service remains a separate operator action.

For rollback, stop the service again, run `check` again and review its pins.
Then use the fresh token:

```sh
python3 scripts/deploy/rollout-hz-original-coverage.py rollback --apply \
  --target /ABSOLUTE/OPERATOR/bin/LAUNCHER --service EXISTING.service \
  --expect-pins REVIEWED_PINS_SHA256
```

Rollback requires the exact replacement hash at the target and the exact
original hash/mode/group in the retained rollback file. It uses the same service,
ownership, link, pin, lock, staging and atomic-replacement gates. It restores the
original 25-second behavior intentionally and never deletes the rollback copy.

## Local verification

The existing governed operator release check runs the disposable coverage
journeys alongside its existing deployment/reader lock checks:

```sh
devcoordinator2 call test.start --params '{"path":"/ABSOLUTE/ISOLATED/CHECKOUT","test":"worker-staging-key-rollout","checks":["release-identity"],"tier":"development"}'
```

No `.devcoordinator.toml` edit or new check graph is needed. The standard-library
suite copies both sources into disposable directories within the checkout's
test scratch. Its actual launcher subprocesses can execute only fixture
backup-control files. Systemctl queries are intercepted with fixture responses;
tests never control a real service or touch real operator paths. Short timings
exist only in the interpreter loading the disposable launcher copy; the suite
also asserts the shipped 120/3/2 constants. It covers slow reads, timeout recovery
and exhaustion, non-timeout failures, signals during reads/writes/backoff/sleep,
descendant termination, duplicate writers, frozen SQLite reads, unchanged
command arguments/refresh gates, guarded install/rollback, pin changes, links,
ownership/mode/service refusals and atomic-replace failure.
