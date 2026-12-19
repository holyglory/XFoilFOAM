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
Working aliases require the same logical archived member and exact bytes;
internal mesh/uniform links must stay within the authenticated job. Hardlinks,
external mounts/links, additional packages, unarchived histories, unreported
sidecars, missing archives and unknown files refuse the entire source. A refusal
names the missing local proof; a historical receipt or zero-field preview alone
never authorizes directory removal.

Original request/status/result/runtime and recognized retention metadata are
retained byte-for-byte in
`submissions/<job>/retained-cancelled-historical-directory-v1/`. Continuation
sidecars must exactly reproduce the addressed case in the signed local result;
their original bytes are retained there too. These are local durable copies,
not a claim that the ancillary JSON was independently archived in Google. The
preview's byte count describes the removed directory, so net disk recovery is
smaller by the retained metadata allocation. No database histories, failed
attempts, report archives, cloud generations, checkpoints or cancellation
tombstones are deleted. Any checkpoint ownership blocks this narrow path,
including consumed/exhausted records; active continuation dependencies also
block it.

After all byte reads, the worker and hub take the existing short NOWAIT owner,
foreign-key and non-key-reference fences and recheck current ownership. Both
remain held through the native atomic detach. The child owns submission,
execution and publication locks itself; its short lease starts before the hub
gate. If a historical job has no publication lock, apply creates and locks an
empty inode exclusively and binds it to the recovery journal; preview never
creates one. The existing atomic-journal and no-replace rename primitives seal the
complete file inventory before detachment. Removal checks the entire surviving
sealed subset first, then rechecks each entry before unlinking it. There is no
blind recursive deletion. A changed entry or expired lease preserves the
remaining staged source and its journal.

If interrupted before the database records `workerRetirement`, rerun the same
reviewed `--discard` request. It repeats remote custody and ownership checks,
then permits only the journal's exact surviving entries. A new file, replaced
inode, changed retained history, changed cancellation fence or changed authority
blocks recovery. The journal and all original submission tombstones remain as
durable proof after success; the typed retirement receipt marks the worker job
removed. Already committed retirements remain excluded from a new preview.

The reported `60327399` shape is eligible in principle: it does not need working
time fields or hardlinks to exist. Actual eligibility still requires its full
job UUID/assignment, every artifact and every current owner check. This local
implementation does not constitute a live verification or cleanup of that job
or the sixteen-job cohort.
