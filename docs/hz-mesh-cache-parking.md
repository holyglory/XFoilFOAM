# HZ mesh-cache parking

## Solver disk admission

`--solver-admission` is a separate, bounded HZ operation for recovering ordinary solver disk admission. It never uses a PostgreSQL relation identity or a report-rewrite budget. It parks complete unused mesh entries on the independent HZ root disk, keeping a fully verified ZIP before releasing the original blocks. Solver results, active work, steady-solution seeds, cache capacity, scheduling policy, numerical acceptance and admission thresholds stay outside this operation.

Every phase reads a fresh guard from the exact running HZ worker and its mounted cache. The guard binds the worker container ID and start, the results volume, cache root, engine namespace and parking parent to their device, inode and total size. It also checks the installed reader/recovery implementation and active task keys. A changed deployment, namespace, filesystem or worker generation requires a new attestation and operator inspection; an old guard cannot authorize a different generation.

The measurement matches `/maintenance/disk`: total bytes are `f_frsize * f_blocks`, and available bytes are `f_frsize * f_bavail`. Strictly less than 95% used requires `total // 20 + 1` available bytes. When admission is blocked, the target release is that fresh shortfall plus an explicit margin. Use 8 GiB; the maximum margin is 12 GiB. If admission is already clear, even `prepare --all-attested` selects and copies nothing. If it clears during preparation, copying stops; if it clears before retirement, no new entries are retired.

The hard bounds are 24 GiB of original allocated blocks and original file bytes, 12,000 entries, at least 30 days since original manifest last use, and at least 48 GiB remaining on the independent root filesystem. Both byte limits apply, so sparse files cannot cause an unbounded copy. Smaller pages and larger reserves are allowed. A page that cannot cover the measured shortfall and margin fails before retirement. The operation has no opportunistic cache cleanup or warm-copy mode.

### Independent read-only attestation

Use these commands in the maintenance window authorized by the deployment owner. `RUN` may name a directory that does not exist yet, but its parent must exist on the independent HZ root filesystem. Attestation and planning create no run directory. `ATTESTATION` is a new local file; keep its original bytes, owned by the operator with mode 0600.

```bash
P=scripts/deploy/park-hz-engine-cache.py
RUN=/var/tmp/airfoils-hz-solver-admission-20261217
ATTESTATION=/private/operator/hz-solver-admission-20261217.json
page=(--solver-admission --ssh --run-dir "$RUN"
      --margin-bytes 8589934592 --parking-reserve-bytes 51539607552
      --max-bytes 25769803776 --max-entries 12000 --min-age-days 30)
(umask 077; set -o noclobber; python3 "$P" attest "${page[@]}" > "$ATTESTATION")
python3 "$P" plan "${page[@]}" --attestation "$ATTESTATION"
```

`attest` emits one JSON document on stdout for the operator to save privately. It opens the existing eviction lock read-only and refuses a busy, replaced or missing lock. It considers only complete SHA-256-named meshes in `engines/openfoam_opencfd_2606_numerics-2/mesh`; job directories, locks, temporary entries and the seed store are never candidates. Active/reachable keys and external open readers are excluded. Symlinks, hard links, special files, undeclared members, missing members and checksum or count mismatches fail closed. Every manifest-declared payload is read to EOF and checked against its actual byte size and SHA-256, including every `meshEvidence` sidecar. A fresh reader and deployment check follows the source read.

The JSON has kind `hz-solver-admission-attestation`, the fresh `guard`, the exact `limits`, and an `entries` array. Each entry contains its original `inventory`, `manifestSha256`, `memberCount`, `sourceBytes`, and a `membersSha256` binding the member inventory to that manifest. Aggregate entry/member counts, allocated blocks, payload bytes and completed source bytes must agree. Source byte counts include the original manifest as well as payloads. The separate `plan` and `prepare` actions consume this document through `--attestation`; they cannot manufacture the attestation as a side effect. They check its exact bounds and deployment binding and reauthenticate selected original contents and identities.

### Preparation, retirement and restoration

```bash
python3 "$P" prepare "${page[@]}" --attestation "$ATTESTATION"
# Optional instead: prepare the whole bounded attested page while admission is blocked.
# python3 "$P" prepare --all-attested "${page[@]}" --attestation "$ATTESTATION"
python3 "$P" park --solver-admission --ssh --run-dir "$RUN"
```

Ordinary preparation copies only the prefix needed for the current gap and margin. Explicit `--all-attested` prepares the whole bounded cold page to accommodate concurrent writes; retirement still takes only the freshly required prefix. Whole ZIP bytes and every member are verified on the independent device. Source identities and available space are checked during copying and the worker/reader guard is checked again before sealing. Repeated preparation preserves and reauthenticates its existing seal. Reuse the same flags and attestation when resuming; changed originals or a larger gap beyond the prepared page require a new selection, never wider unreviewed retirement.

`park` requires the explicit mode and the sealed run, without `--guard`. It rechecks archive hashes and every archived member, original contents and metadata, active keys, current available space, the independent reserve, and the original deployment binding. It then uses the existing deployment lock, eviction lock, Celery queue fence, bound master PID and independent recovery watchdog described below. No service is restarted. The final inode check and atomic renames keep the existing 12-second fence. A cleared guard releases no new meshes. An interrupted retirement whose admission guard has cleared must be restored rather than completed merely to release more space. A failed fresh space check leaves all unretired originals intact. `meetsRequiredBytes` reports the measured result; concurrent writers may still consume reclaimed space.

Restore with the existing verified path and an explicit results-volume reserve chosen by the maintenance owner:

```bash
python3 "$P" restore --solver-admission --ssh --run-dir "$RUN" --restore-reserve-bytes "$RESULTS_RESERVE"
# If reader recovery is outstanding, perform this first:
# python3 "$P" recover-readers --solver-admission --ssh --run-dir "$RUN"
```

Restoration verifies complete sealed ZIPs before rebuilding missing entries, checks every restored byte on the source device, and restores original modes, owners, extended attributes and nanosecond modification times, including original manifest last use. A genuine newer cache hit may retain its later last use. A regenerated conflicting mesh remains at its live name; the original ZIP and conflict receipt remain available. Retain the parking copy through normal reader verification. Restoring meshes consumes results-volume space and may close admission again; this operator does not change policy to hide that result.

Qualification must cover both modes through the existing two-filesystem parking journey: exact 95% boundary and distinct statvfs fields, fresh shortfall and margin, already-clear no-ops (including `--all-attested`), bounded cold selection, complete manifest/member proof, corruption and links, active keys and real open readers, changed worker/mount/namespace identity, concurrent growth, interrupted retirement, original timestamps, seed/result preservation, and normal-reader restoration.

## Report rewrite

This host operator copies a bounded set of cold mesh entries to the independent HZ root filesystem. It can then release their original ext4 blocks and restore their exact files. Every seed stays in the working cache. All mesh payloads, including evidence sidecars, have to pass independent readback. The cache retains its configured capacity and numerical recipes.

Use the matching HZ report-rewrite dry run and its independently verified mesh source attestation. The operator orders the eligible attested meshes by original manifest last use. It stops after covering the fresh PostgreSQL-device shortfall and the chosen extra margin. The entry and allocated-byte limits bound the page. A sufficient data volume selects zero entries. The parking filesystem needs its own configured reserve. Space on that device cannot fund PostgreSQL directly.

### Read-only plan

Run the checked-out script on the operator machine. `--ssh` streams the exact program and its worker-scope helper using the existing HZ identity. The default action is read-only. `GUARD` and `ATTESTATION` are local files. `RUN` identifies a new private directory under an existing HZ md3 directory.

```bash
P=scripts/deploy/park-hz-engine-cache.py
RUN=/var/tmp/airfoils-hz-mesh-parking-20261123
page=(--ssh --run-dir "$RUN" --guard "$GUARD" --attestation "$ATTESTATION"
      --margin-bytes "$EXTRA_MARGIN" --parking-reserve-bytes "$MD3_RESERVE"
      --max-bytes "$MAX_ALLOCATED" --max-entries "$MAX_ENTRIES" --min-age-days "$MIN_AGE")
python3 "$P" plan "${page[@]}"
```

The plan reports the source attestation SHA-256, chosen extents, data volume availability, independent parking ceiling, active task count, protected mesh keys, observed external handles and time for a complete second metadata check. Record the output with the rewrite dry run. A recently touched entry or a changed original requires a fresh selection.

### Coordinated execution and recovery

Start the following operations in the maintenance window announced by the deployment owner. Allow normal remote report delivery and promise reconciliation to complete before the rewrite owner takes its writer pause. Retirement and restoration take the existing HZ deployment lock. The safety copy can proceed while delivery and scientific ingestion continue. The two operators run successively.

1. Run `python3 "$P" prepare --all-attested "${page[@]}"` to copy the full bounded safety page. Omitting `--all-attested` copies the current required prefix. HZ rechecks the source identities, copies each selected mesh to a ZIP on md3, syncs it and reopens every member. It stores the complete ZIP SHA-256 and byte size in the private prepared receipt. Preparation uses a private copy lock and keeps every original in place. Repeating it reauthenticates and reuses the sealed ZIPs and preserves the original receipt. No science passes through the controller's SSH connection.
2. Obtain the current matching rewrite dry run. Run `python3 "$P" park --ssh --run-dir "$RUN" --guard "$GUARD"`. The operator recalculates the actual gap, reauthenticates the prepared ZIPs, and retires only a sufficient prefix of that page. An increased gap beyond the prepared extents returns an error. Check both `meetsRequiredBytes` and a new ordinary rewrite dry run. Net filesystem change includes concurrent writers.
3. Run the separate qualified HZ rewrite with its own source, space, identity, promise and control-plane guards. Its transaction, cancellation and exact writer restoration belong to that operator.
4. Run `python3 "$P" restore --ssh --run-dir "$RUN" --restore-reserve-bytes "$MD4_RESERVE"`. The operator builds each missing mesh privately on md4, reopens and hashes it, restores original modes, owners, xattrs and nanosecond modification times, and publishes the directory atomically. A later genuine cache hit can retain its newer last-use time. Regenerated conflicting entries stay at their live names. Their original checksum-verified ZIPs remain available, the receipt identifies conflicts, and other entries are restored. Keep the independent parking copy through final normal reader verification.

The source fence checks the actual installed mesh preparation and recovery functions. It derives a conservative set of reachable keys for each live task from the ordinary geometry, flow and mesher implementations, including finite-edge and alternate recovery meshes. The HZ Celery master deselects its one task queue. Its scheduled, reserved and active requests are checked again in that order. Existing jobs continue in their prefork processes. A selected reachable key, an unclassified task, an external open file, or an unknown results-volume consumer vetoes the switch. During the last inode check and atomic directory renames the operator stops only the bound Celery master, using its PID file descriptor. OpenFOAM processes, Node report delivery and the engine API continue running. The hard fence expires in 12 seconds. A separate watchdog restores the exact original queue binding on foreground failure.

A private hold on md4 keeps original directories across an interrupted switch. The prepared manifest, retirement intent and completed-switch receipt distinguish resumed work from an unrelated cache miss. Use the same run directory to retry or restore. If reader recovery is outstanding, run `python3 "$P" recover-readers --ssh --run-dir "$RUN"` first. Recovery checks the original engine and Celery process identity. Preserve all run files and both generations if they differ.

### Qualification

The `hz-cache-parking` check graph exercises two actual filesystems and the normal engine mesh reader, cache traffic during a lookup, replacement-generation preservation, archive corruption, interrupted directory moves, low space, real prefork admission and forced operator death. A disposable PostgreSQL 16 case rebuilds a real report-shaped table, compares every row fingerprint, and measures an incremental TOAST-shaped btree under interleaved value IDs and ascending chunk sequences.
