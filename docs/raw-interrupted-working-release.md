# Release fully restored, zero-output HZ working files

This is a manual operation for one exact execution. Use
`scripts/deploy/raw_interrupted_release.py` from the reviewed, clean checkout.
Keep the existing operators and credentials on their respective hosts. Run
with Python in isolated mode (`python3 -IB`). No service, queue or automatic
retirement path consumes this plan.

## Before preview

Obtain the immutable Hub 0267 acknowledgement ID and its separately retained
SHA-256, the original independently pinned full signed terminal report, the
exact current server manifest and SHA-256, and the full committed tool revision.
Use the same private input, Git, host, installed-reader, execution namespace
and Google account requirements as [raw preservation](raw-interrupted-forensic.md).
Historical Git objects must still be available. The capture review and earlier
restore receipts confer no release authority.

Choose a new release operation UUID distinct from the preservation operation.
Use a new private operation directory under an owned mode 0700 parent. Supply
all of the following options on every invocation, using the same values.

```text
--repository ABSOLUTE_CHECKOUT --tool-revision FULL_COMMIT
--servers PRIVATE_MANIFEST --servers-sha256 MANIFEST_SHA
--terminal-report PRIVATE_TERMINAL --terminal-sha256 TERMINAL_SHA
--acknowledgement-id HUB_UUID --acknowledgement-sha256 HUB_ANCHORS_SHA
--job ENGINE_JOB_UUID --operation-id NEW_RELEASE_UUID
--actor OPERATOR --reason REVIEWED_REASON --operation-dir PRIVATE_DIRECTORY
```

1. Run `preview` with these options. Review the private `inventory.json` in
   full against `plan.json`, including the exact job, source, paths, link
   targets, counts, allocated bytes and authority. Independently retain the
   plan SHA-256. Preview changes no HZ file or database row.
2. Run `apply` with the same options and `--plan-sha256 REVIEWED_PLAN_SHA`
   only after explicit approval of that exact plan. A changed plan refuses.
3. On interruption or an uncertain result preserve the original operation
   directory and HZ journal. Reconcile the exact receipt and journal first.
   Use `recover` with the identical options and plan pin for an existing
   intent or committed receipt only. Never remove the journal by hand, reuse
   another job's plan or replay an uncertain apply. A refusal before intent
   publication and with no committed receipt leaves the source untouched.

## What this proves and retains

Every turn freshly restores all three registered Google generations through
both authenticated codecs in temporary private Hub storage. It independently
checks the restored files and directories. Original links are verified as
metadata only. The worker must match the complete original inventory and
both current and historical owner proofs. Only `whole-unreported-job`,
zero completed cases and exactly `cases` plus `meshes` are eligible. The
worker must be cancelled. Both engine states and Hub job state must be
cancelled, or the exact single-angle failed postprocessing watchdog contract
must hold on the failed Hub assignment. Any published point, other package
custody, conflicting result, media, reader, continuation, extension (even
consumed or exhausted), unverified producer or alternate retention owner
blocks the operation. The signed stop, current epoch, active nonbenchmark
generation, current plan and closed promise must still agree. An authenticated
watchdog sidecar and truncated compressor output remain opaque Google-held
originals. They never become a result or a canonical archive.

The final report's identity, counts and stop must agree with the stored
header on each side. Each execution attempt present must match the signed
unit, token and angle. The registered stop must equal the signed instant
or its deterministic legacy millisecond projection. Acknowledgement can
never precede the full signed instant, including its microseconds.

Only the listed single-link regular files and approved internal links are
unlinked in place. Directories, native records, cancellation markers, locks,
original reports and submission anti-replay fences stay intact. Full job
removal would require independent authority over the surviving records.
No result, history, case or archive is moved under submissions.

The release cap is 32,768 inventory entries including directories and an
8 MiB journal. Both limits apply to the complete set before approval. The
reader limits remain 16 MiB for inventory JSON and 16 GiB for file bytes.
One 4.5-second commit lease covers both NOWAIT database fences and unlink.
The worker starts its own monotonic timer before either database gate.
Every statement consumes the remaining budget. The worker checks expiry
throughout the final census, before publishing the durable intent and
immediately before each unlink. Each unlink still requires a directory
sync. At 24,251 leaves even 186 microseconds per leaf would exhaust the
lease before allowing for SQL, transport, metadata checks or confirmation.
Inventory size alone cannot establish that the job fits. A busy table or a slow
alias scan can hold an otherwise complete job. Measure the read-only preview
on each installation before scheduling any manual maintenance window.
All Google work and bulk original hashing finish before the database gate.
The fsynced journal in the existing submission directory contains hashes,
names and file identities only. Recovery rechecks every surviving byte and
allows only a prefix of the committed order to be absent. Changed identity,
extra names, busy locks, elapsed deadlines or uncertain ownership stop work.
Only HZ receives the small `strip_report.rawInterruptedWorkingFiles` receipt
after removal. A separate committed read must match before journal pruning.
Recovery of a confirmed receipt never removes working files again. Keep the
original plan and independently pinned release inputs until confirmation.
