# Restoring a reviewed native report for HZ attempt migration

An operator can replace a missing **working copy** for one of seven reviewed
closed executions. The immutable GCS generation remains authoritative. The
command cannot select a bucket, object, solver, generation, volume or host.
The release binds each job by a one-way digest of its worker and hub attempt
identities, receipts, assignment, native bundle and stop. A changed roster
requires a new review. There is no background job or API route.

Use a matching released checkout on the trusted controller and the matching
installed peers in the hub and HZ sweeper containers. SSH host key verification
and the host deployment locks apply. The private account file contains only
the expected hub workload identity. Metadata tokens stay inside the hub.
Keep the existing transfer gate enabled and the history watch stopped during
review and installation. This command never controls either service.

## Preview one execution

Set `JOB` to its reviewed execution UUID and `HUB_ACCOUNT_FILE` to the same
operator-managed identity pin used by the history controller. Run from the
matching repository root. Keep the receipt in the private operator record.

```bash
umask 077
operator=(node --import tsx apps/sweeper/src/hz-native-report-repair.ts)
scope=(--job "$JOB" --hub-account-file "$HUB_ACCOUNT_FILE")
"${operator[@]}" preview "${scope[@]}"
```

Preview uses the normal worker reader's authenticated registration check. It
requires the active settled history policy, closed promise, transfer fence,
eligible inline receipts, archive catalog and original evidence. The hub checks
the entire signed sequence against its own dispatch, receipt and acknowledged
stop. It verifies the configured bucket, original key, generation, owner metadata,
length, CRC32C and SHA-256 using its workload identity. Both peers validate every
member, up to 128 per gzip, 1 MiB packed, 16 MiB decoded and 2 MiB per reconstructed
report. If the stop is in a second bundle the operator also proves that generation
and its existing HZ copy. Only the missing primary gzip can be installed.

The worker uses the existing settled-point reader against verified in-memory
members, including the exact PostgreSQL evidence projection. Review the job,
attempts, stop, bundle, generation, checksums, byte count and proof hashes.
The `presentBefore` field records the initial state. An `already-present`
receipt proves that copy and requires no installation. The existing
[history controller](hz-attempt-history.md) only checks selection in `plan`
mode. Its `restore` operation returns an attempt to inline storage and
cannot replace a missing report.

## Install after approval

Supply the independently reviewed `planSha256` for this job while its state
is still `preview`. Do not automatically pipe preview output into apply.

```bash
"${operator[@]}" apply "${scope[@]}" --plan-sha256 "$REVIEWED_PLAN_SHA256"
```

Apply repeats preview, compares the full plan and takes the short worker
transfer and job fences. The standard volume writer verifies the exact
compressed bytes, fsyncs and links without replacement. A second full read and
source recheck are required for `installed-and-verified`. On any hold or
interruption, preserve the current files and use a new read-only preview to
reconcile possible installation. Never substitute a hub-origin report, repack,
force, delete or retry blindly.

After reviewing the receipts, the operations owner can resume the existing
pinned history service under its normal checks. Multiple processes reopen the
signed report during migration, so the verified bytes must remain available.
The operator changes no SQL rows, leases, permissions, report headers, archive
generations, settings or checkpoints. It never shortens a history. Leave the
working copy to the existing guarded volume lifecycle. With evidence fetch
disabled, its normal independent upstream recheck cannot pass and the file
will stay on HZ until separately authorized retirement is possible.
