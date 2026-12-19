# Manual release of cancelled historical HZ directories

`scripts/deploy/retire-cancelled-historical-hz.py` is a separate, manual path for
cancelled historical jobs whose remaining bytes are inside their original
evidence directories. The existing `--historical-working-files` mode continues
to preserve those originals and can correctly preview zero duplicate fields.
Neither mode is an automatic cleanup policy.

The new command accepts the same exact job and assignment roster on stdin:

```sh
python3 scripts/deploy/retire-cancelled-historical-hz.py < reviewed-jobs.json
```

The preview reports `[plan, allocatedBytes, files]` for each eligible job and the
digest of the corresponding `[job, assignment, plan]` roster. Review that exact
roster before applying it:

```sh
python3 scripts/deploy/retire-cancelled-historical-hz.py --discard REVIEWED_DIGEST < reviewed-plans.json
```

Every invocation repeats the signed historical report/terminal-stop proof and
the complete generation-pinned Google download, CRC and SHA check. It uses the
existing full local archive/member traversal, including archive EOF, manifest
member-set identity and exact report/force-history equivalence. A separate
complete directory traversal accounts for every file and processor rank.
Full directory removal also requires both the original attempt reports and the
terminal report to be immutable, freshly verified Google archive members. An
inline database report by itself is insufficient. Report headers and physical
polar metadata must match as well as every full point and force history.
Working aliases require the same logical archived member and exact bytes;
internal mesh/uniform links must stay within the authenticated job. Hardlinks,
external mounts/links, additional packages, unarchived histories, unreported
sidecars, missing archives and unknown files refuse the entire source. A refusal
names the missing local proof; a historical receipt or zero-field preview alone
never authorizes directory removal.

No result or history is copied locally or moved into a retained directory.
Redundant result JSON is discarded only after the complete semantic proof
against Google-held originals. Continuation sidecars must exactly reproduce the
addressed case, including full histories and provenance, in that proven result.
An extra field or history without equivalent Google evidence refuses removal;
this command does not upload it or manufacture a substitute archive. Known
ephemeral request/status/runtime, ownership, cancellation and retention-control
files are disposable after the existing fences pass. Their content is never
transferred, including server settings or credentials. Unknown files still
refuse removal. No database histories, failed
attempts, report archives, cloud generations, checkpoints or cancellation
tombstones are deleted. Any checkpoint ownership blocks this narrow path,
including consumed/exhausted records; active continuation dependencies also
block it.

After all byte reads, the worker and hub take the existing short NOWAIT owner,
foreign-key and non-key-reference fences and recheck current ownership. Both
remain held through the bounded native removal. The child owns submission,
execution and publication locks itself; its short lease starts before the hub
gate. If a historical job has no publication lock, apply creates and locks an
empty inode exclusively and binds it to the recovery journal; preview never
creates one. That empty lock is separate from the plan inventory so interruption
between lock creation and journal publication allows the same reviewed retry.
The atomic journal seals the complete file inventory before removal. All files
are unlinked in their original `jobs/<job>/` locations; no history is renamed,
staged or copied under submissions or anywhere else. Removal checks the entire surviving
sealed subset first, then rechecks each entry before unlinking it. There is no
blind recursive deletion. A changed entry or expired lease preserves the
remaining original source and its journal. Native locks are removed last, after
all content is gone; the existing submission/cancellation fence protects a retry
interrupted during those final empty-lock removals.

If interrupted before the database records `workerRetirement`, rerun the same
reviewed `--discard` request. It repeats remote custody and ownership checks,
then authenticates every surviving file against the hash-only recovery journal
before taking the short database gate. A new file, replaced inode, changed
history, changed cancellation fence or changed authority blocks recovery.
The journal contains paths, hashes and identities, never raw history, report
bodies or request/status contents. After a fresh database read confirms the exact
committed removal receipt, it is pruned. Only the original submission anti-replay
fences and a small database removal receipt remain permanently. A lost commit or
confirmation reply can be retried with the same reviewed request without another
native deletion. Already committed retirements remain excluded from a new
preview. Version-1 retained-copy directories/journals are not silently migrated
or erased by this version-2 path.

Preview uses repeatable-read, read-only snapshots and creates no files, journals,
locks or receipts. Google/network reads and full local hashing run outside the
short final database fences. The empty existing native locks may be acquired
read-only to exclude writers; only apply may create a missing publication lock.

The scoped `cancelled-historical-release` check in the existing
`closed-progressive-retention` Coordinator graph extends the
existing retirement acceptance tests with no-copy assertions, full-history and
extra-evidence refusals, Google report admission, read-only preview, interrupted
deletion and commit-confirmation recovery. Google and production transports are
stubbed; the native verifier, files, subprocess protocol and disposable migrated
PostgreSQL locking tests run locally. This is not live Google or HZ evidence.

The reported `60327399` shape is eligible in principle: it does not need working
time fields or hardlinks to exist. Actual eligibility still requires its full
job UUID/assignment, every artifact and every current owner check. This local
implementation does not constitute a live verification or cleanup of that job
or the sixteen-job cohort.
