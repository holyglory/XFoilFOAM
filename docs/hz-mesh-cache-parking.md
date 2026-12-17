# HZ mesh-cache parking

## Solver disk admission

`--solver-admission` is a separate, bounded HZ operation for recovering ordinary solver disk admission. It never uses a PostgreSQL relation identity or a report-rewrite budget. It parks complete unused mesh entries on the independent HZ root disk, keeping a fully verified ZIP before releasing the original blocks. Solver results, active work, steady-solution seeds, cache capacity, scheduling policy, numerical acceptance and admission thresholds stay outside this operation.

Every phase reads a fresh guard from the exact running HZ worker and its mounted cache. The guard binds the worker container ID and start, the results volume, cache root, engine namespace and parking parent to their device, inode and total size. It also checks the installed reader/recovery implementation and active task keys. A changed deployment, namespace, filesystem or worker generation requires a new attestation and operator inspection; an old guard cannot authorize a different generation.

The measurement matches `/maintenance/disk`: total bytes are `f_frsize * f_blocks`, and available bytes are `f_frsize * f_bavail`. Strictly less than 95% used requires `total // 20 + 1` available bytes. When admission is blocked, the target release is that fresh shortfall plus an explicit margin. Use 8 GiB; the maximum margin is 12 GiB. If admission is already clear, even `prepare --all-attested` selects and copies nothing. If it clears during preparation, copying stops; if it clears before retirement, no new entries are retired.

The hard bounds are 60 GiB of original allocated blocks and original file bytes, 32,000 entries, at least 30 days since original manifest last use, and at least 48 GiB remaining on the independent root filesystem. Both byte limits apply, so sparse files cannot cause an unbounded copy. Smaller explicit pages and larger reserves are allowed. A page with no eligible meshes, or only a partial amount insufficient for the fresh shortfall and margin, refuses admission recovery before preparation or retirement. Nothing is omitted from a mesh to make it fit.

Only solver admission uses `ZIP_DEFLATED` at level 1. Its read-only attestation compresses every original byte with `zlib.compressobj(1, zlib.DEFLATED, -15)`, without storing the output, and records the exact compressed size, SHA-256 and CRC for each member. It proves the exact final ZIP size, including every local ZIP64 header, central-directory header and end record. Compression savings are never inferred from samples or ratios; incompressible data may expand. The independent space budget includes those measured ZIP bytes, 8 KiB per archive for allocation/directory overhead, four copies of the serialized inventory/proofs and seal/journal allowance, four copies of the guard, and a separate 64 MiB verification reserve, all above the 48 GiB floor. Insufficient space refuses the page. The report-rewrite path continues to use its original `ZIP_STORED` format and budget.

A page is also bounded to 1,024,000 members including original manifests and all evidence sidecars; an entry is never truncated to meet this bound. For example, 32,000 complete entries with seven members each require 224,000 member proofs. Proofing and archive readback stream in 1 MiB chunks, and decompression must match each original's exact size and SHA-256. A changed zlib build requires fresh proof; a different compression method or level cannot reuse it. These larger pages can take substantial read time. All compression and full-content verification happen before the live reader fence; its existing 90-second watchdog and 12-second stopped-master guard remain fixed. A page that cannot finish its final metadata checks and atomic moves within those guards must use a smaller explicit page, never a longer fence.

### Independent read-only attestation

Use these commands in the maintenance window authorized by the deployment owner. `RUN` may name a directory that does not exist yet, but its parent must exist on the independent HZ root filesystem. Attestation and planning create no run directory. `ATTESTATION` is a new local file; keep its original bytes, owned by the operator with mode 0600.

```bash
P=scripts/deploy/park-hz-engine-cache.py
RUN=/var/tmp/airfoils-hz-solver-admission-20261217
ATTESTATION=/private/operator/hz-solver-admission-20261217.json
page=(--solver-admission --ssh --run-dir "$RUN"
      --margin-bytes 8589934592 --parking-reserve-bytes 51539607552
      --max-bytes 64424509440 --max-entries 32000 --min-age-days 30)
(umask 077; set -o noclobber; python3 "$P" attest "${page[@]}" > "$ATTESTATION")
python3 "$P" plan --all-attested "${page[@]}" --attestation "$ATTESTATION"
```

Use the same selection for the read-only plan and for preparation. With `--all-attested` both check every mesh on the bounded page so a growing job can use spare coverage. Omit the option from both commands to check only the current shortfall and margin. The final move always checks fresh disk usage and takes only the required prefix.

`attest` emits one JSON document on stdout for the operator to save privately. It opens the existing eviction lock read-only and refuses a busy, replaced or missing lock. It considers only complete SHA-256-named meshes in `engines/openfoam_opencfd_2606_numerics-2/mesh`; job directories, locks, temporary entries and the seed store are never candidates. Active/reachable keys and external open readers are excluded. Symlinks, hard links, special files, undeclared members, missing members and checksum or count mismatches fail closed. Every manifest-declared payload is read to EOF and checked against its actual byte size and SHA-256, including every `meshEvidence` sidecar. A fresh reader and deployment check follows the source read.

The JSON has kind `hz-solver-admission-attestation`, the fresh `guard`, the exact `limits`, and an `entries` array. Each entry contains its original `inventory`, `manifestSha256`, `memberCount`, `sourceBytes`, and a `membersSha256` binding the member inventory to that manifest. `compression` binds the method, level, raw stream settings and zlib versions; `zipProofs` binds each entry to its complete compressed members, full header digest and final `zipBytes`. Aggregate entry/member counts, allocated blocks, payload bytes, completed source bytes, compressed ZIP bytes and the complete parking ceiling must agree. Source byte counts include the original manifest as well as payloads. The separate `plan` and `prepare` actions consume this document through `--attestation`; they cannot manufacture the attestation as a side effect. They check its exact bounds and deployment binding and recompute selected compressed proofs from the original bytes before creating a new run. Attestations made before compressed proof was available require a fresh read-only attestation.

### Preparation, retirement and restoration

```bash
python3 "$P" prepare "${page[@]}" --attestation "$ATTESTATION"
# Optional instead: prepare the whole bounded attested page while admission is blocked.
# python3 "$P" prepare --all-attested "${page[@]}" --attestation "$ATTESTATION"
python3 "$P" park --solver-admission --ssh --run-dir "$RUN"
```

Ordinary preparation copies only the prefix needed for the current gap and margin. Explicit `--all-attested` prepares the whole bounded cold page to accommodate concurrent writes; retirement still takes only the freshly required prefix. Whole ZIP bytes, every compressed member, every header and every decompressed original byte are verified on the independent device before sealing. A ZIP must match its exact preflight size and compressed byte hashes. Source identities and available space are checked during copying and the worker/reader guard is checked again before sealing. Repeated preparation preserves and reauthenticates its existing seal. Reuse the same flags and attestation when resuming; changed originals or a larger gap beyond the prepared page require a new selection, never wider unreviewed retirement.

`park` requires the explicit mode and the sealed run, without `--guard`. For a new retirement it verifies every prepared spare ZIP and every original in the bounded page, including full compressed and uncompressed bytes, before sizing the prefix. A page containing an active key or open reader refuses preflight. It then refreshes the deployment, readers and disk measurement, excludes newly active keys, and chooses only enough verified entries for that fresh shortfall plus margin. Growth during the long byte-verification pass can use those already verified spares. Growth beyond the verified eligible page refuses without retiring anything; an unproved extra can never be added. It rechecks the independent reserve and uses the existing deployment lock, eviction lock, Celery queue fence, bound master PID and independent recovery watchdog described below. No service is restarted. The final inode check and atomic renames keep the existing 12-second fence. The fenced prefix must still cover the latest gap before any move. A cleared guard releases no new meshes. An interrupted retirement whose admission guard has cleared must be restored rather than completed merely to release more space. A failed fresh space check leaves all unretired originals intact. `meetsRequiredBytes` reports the measured result; concurrent writers may still consume reclaimed space.

Restore with the existing verified path and an explicit results-volume reserve chosen by the maintenance owner:

```bash
python3 "$P" restore --solver-admission --ssh --run-dir "$RUN" --restore-reserve-bytes "$RESULTS_RESERVE"
# If reader recovery is outstanding, perform this first:
# python3 "$P" recover-readers --solver-admission --ssh --run-dir "$RUN"
```

Restoration verifies complete sealed ZIPs, exact headers and compressed sizes before rebuilding missing entries. It reads and hashes every decompressed original byte, reopens and checks every restored byte on the source device, and restores original modes, owners, extended attributes and nanosecond modification times, including original manifest last use. The original size bounds every member's expansion, and the results-volume reserve is checked before and during extraction. A genuine newer cache hit may retain its later last use. A regenerated conflicting mesh remains at its live name; the original ZIP and conflict receipt remain available. Retain the parking copy through normal reader verification. Restoring meshes consumes results-volume space and may close admission again; this operator does not change policy to hide that result.

Qualification must cover both modes through the existing two-filesystem parking journey: exact 95% boundary and distinct statvfs fields, fresh shortfall and margin, already-clear no-ops (including `--all-attested`), zero eligible and insufficient partial pages, the 60 GiB/32,000-entry/member limits, complete manifest/member proof, measured level-1 compression and incompressible expansion, exact local/central/ZIP64/end headers, insufficient independent space including seals and verification reserve, bounded decompression and full byte restoration, corruption and links, active keys and real open readers, changed worker/mount/namespace identity, growth during full-page verification and growth beyond it, interrupted retirement, original timestamps, seed/result preservation, normal-reader restoration, and unchanged `ZIP_STORED` report-rewrite behavior. Test execution belongs to the deployment owner's Coordinator candidate run; these instructions do not authorize equipment operations.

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
