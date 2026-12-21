# HZ closed-job duplicate storage maintenance

Run this operator from a committed checkout on the controller with the existing
`hz-solver2` SSH identity. It runs short-lived processes with `docker exec` in
the installed sweeper and gateway. The worker supplies a read-only witness of
its results volume and the exact device and inode of the job's execution lock.
The serving gateway, worker and sweeper keep running throughout. The operator
uses the existing hub download route and workloads' existing credentials.

## One job

Select one row from the operator's private inventory and use its stable job UUID and plan digest.

```bash
job=$(jq -er '.id' <<<"$candidate")
plan=$(jq -er '.plan' <<<"$candidate")
python3 scripts/deploy/hz-closed-job-maintenance.py proof "$job" "$plan"
```

A successful proof returns `status=proved`, `databaseReadOnly=true`,
`settled=false`, the current plan, and one fresh generation/size/SHA readback
per archive. The receipt includes the helper and deployed revisions, running
container IDs and images, and lock device/inode. Source or ownership drift,
a held execution or deployment lock, forensic bytes, unbound media, an
uncovered case or artifact, and a failed download all stop that job.

For a separately authorized removal, run the same operator with the exact
reviewed plan.

```bash
python3 scripts/deploy/hz-closed-job-maintenance.py reclaim "$job" "$plan"
```

The reclaim repeats the native preview and every full cloud read. It locks
the job row in PostgreSQL, rechecks the live ownership and the identical signed
receipt set, and holds that transaction while the native process applies the
plan under the engine's `.execute.lock`. A durable file intent precedes the
first unlink. Its completion precedes the PostgreSQL receipt. After a lost
reply, repeat the same job and plan. A matching committed receipt returns
`already-settled` with zero additional bytes. A refusal leaves the remaining
files available. Inspect its reason before retrying that job.

## Bounded batches

Use the operator's private `ready-candidates.jsonl` export. Each line carries
a stable job UUID and its verified plan SHA. Use the recorded SHA-256 for that private export. `batch` defaults to proof and processes at most eight
jobs serially. The next invocation takes the returned `nextOffset`. Save the
JSONL output on the controller.

```bash
umask 077
python3 scripts/deploy/hz-closed-job-maintenance.py batch "$inventory" \
  --sha256 "$inventory_sha256" \
  --offset 0 --limit 4 > proof-0.jsonl
```

Add `--apply` to run the separately authorized reclaim for those pinned rows.
Exit 1 reports one or more individual refusals. Each attempted row still emits
its own receipt. Exit 2 indicates a controller, host, package or transport
failure. Resume from the first row without a receipt using the same inventory.
The indicated bytes are gross logical file sizes. Filesystem allocation and
durable receipt overhead affect net volume space.

## Execution and custody

The SSH session holds the host's shared deployment lock during each job. It
pins the running Compose containers, verifies their common named results volume,
compares installed dependency hashes with reviewed source, and loads the
committed helper in memory in new processes. A nonce-bound MAC authenticates
both directions with the existing engine control-plane token. The token stays
inside the two services. Proof opens the existing lock read-only and acquires
an exclusive nonblocking flock. Reclaim invokes the installed engine retention
guard and checks that same worker lock identity inside the guard. The SQL
custody, per-artifact inventory, generation-pinned GCS download, file plan,
intent and replay checks are shared with the verified retention implementation.

The default sweeper continues using its installed retention backend. This
operator never retries a refusal through whole-job deletion or generic strip.
No migration, remote helper installation, new listener, or engine maintenance
window is needed for the matched HZ runtime.

### Automatic first attempts and backlog fairness (0268)

The automatic lane alternates a page of first attempts with a UUID backfill
page of up to 64 owners. A boolean in the same `sweeper_state` row commits the next turn
before planning or archive I/O, so restart, query timeout and proof rollback
cannot repeatedly displace backfill. An early first attempt leaves the UUID cursor
unchanged. If no first-attempt candidate exists, or its indexes are unavailable,
the same call falls back to backfill. There is no additional worker or lane.

Aged first attempts run serially, up to the configured per-tick maximum or
eight owners, whichever is smaller. A single slot normally takes the newest owner.
Larger pages interleave up to four oldest and four newest owners by ingestion
time and UUID, starting with the oldest and counting an overlap only once.
Each direction examines at most 4,096 indexed candidates. UUID backfill still
reaches owners outside both windows. After one configured strip interval, the
sweeper starts no additional first attempts that turn. All proofs on the page
share the existing 20-minute deadline.

On a dedicated remote solver with the default 30-minute minimum age, the
automatic sweeper also checks the latest 64 untried arrivals within that
interval. A completed single-angle FAST steady run with a closed registered
mirror may run early. Setting an explicit minimum age disables this preference.

Both turns can use spare slots for these jobs, oldest in the window first.
On a backfill turn the first eligible UUID owner goes first. On the other turn
the first batch leaves room for an aged owner when the limit exceeds one.
When both have work, up to four FAST attempts run serially between
historical attempts. If a FAST attempt encounters a hold, loses its lease
or fails readback, the sweeper starts no more FAST jobs that turn.
The combined page respects `SWEEPER_STRIP_MAX_PER_TICK` and stops starting
additional work after one configured strip interval. The sweeper never
interrupts an admitted restore to meet that interval. Only inspected UUID
rows advance the backfill cursor. A full UUID page without eligible work
still advances the cursor.

Early selection requires the worker lease, the matching terminal report and
assignment, a current solved point, settled transfers and completed archive
reclamation. The sweeper rechecks the handoff under the job lock and during
readback. A verified duplicate-file receipt only accounts for the matching
working files. Final directory removal independently checks custody, media
and the entire native inventory. After each successful FAST removal the
next selection may prefer another verified FAST job, up to four successes
before yielding to waiting large-job, transfer-progress and retry turns.
Recovery of an authorized removal keeps priority. A refusal ends the
preference and follows the existing retry schedule.

An aged terminal job needs an exact engine ID, no previous closed-files or
scan entry (including a SQL NULL report), no active ingestion lease and at
least one completed point reclaim. The sweeper rechecks these conditions
under the job lease before proof. Every job still needs all point
receipts, immutable archives, original media, continuation/checkpoint ownership,
native locks and post-removal verification. A partly reclaimed job can hold;
that durable hold removes it from first-attempt selection. Jobs with no ingestion
timestamp and all retries continue through the unchanged UUID backfill.

Migration `0268_closed_progressive_first_attempt` adds the turn and two partial
indexes. The normal migration runner prepares those indexes concurrently before
transactional DDL on populated databases; the explicit preparation mode is
`pnpm --filter @aerodb/db migrate --prepare-closed-first-attempt-indexes`.
Preparation and migration may be rerun. Selection requires usable indexes on
the actual resolved tables, including copied-schema installations. Deploying
this selector changes neither evidence authority nor native cleanup limits.

## Single restartable inventory run

After verified canaries, use a controller service with a fixed, committed
checkout as its working directory. Keep the original inventory and its digest.
Send the following command through the controller's existing supervisor.
The absolute state directory must be private to the operator.

```bash
python3 scripts/deploy/hz-closed-job-maintenance.py run-inventory "$inventory" \
  --sha256 "$inventory_sha256" --state "$private_state" \
  --runtime-proof "$verified_canary_receipt" --apply
```

Use a successful read-only canary verification from this helper as the runtime pin. A changed container image triggers a new read-only verification of that canary with the original dependency, plan and science fingerprints. A dependency mismatch stops before removal.

The operator processes one job at a time under an exclusive controller lock.
A job with a positive plan gets a fresh complete read of each object before
removal. A separate read-only process then verifies the durable filesystem
completion, reads the immutable point coefficients and payload signatures,
and restores every archived object again. A matching previously committed
plan goes straight to verification. An individual refused plan is recorded
as deferred. A transport failure or post-removal verification failure leaves
a pending receipt and stops the pass. Restart the identical command to resume.
A runtime source or authentication mismatch requires checking the installed
version before resuming.

For an individual canary, save the output of `proof` privately and pass
`--proof-receipt "$proof_file"` to `reclaim` to pin the earlier scientific
signature and container/lock identities. The read-only `verify JOB_UUID
PLAN_SHA256` command independently rechecks an already settled job.
`status.json` reports checked, verified and deferred counts, logical bytes,
unlinked file allocation, and allocation after accounting for receipt files
and directory blocks. Per-job receipts also record the volume's observed free
bytes. Concurrent solver writes can change that volume-wide measurement.

## Preserve local PNG media for one named job

The single-job commands support `--keep-media` for closed RANS jobs with
current, path-owned instantaneous PNG rows and a complete signed archive for
every attempt. The inventory-run and automatic selection use their existing
rules. The keep-set comprises the exact scaled files registered in PostgreSQL
and the original images declared by each matching engine result and archived
manifest. Uncovered media, a changed file, an unexpected link or directory,
a forensic package, an active writer or a live continuation refuses the job.

```sh
python3 scripts/deploy/hz-closed-job-maintenance.py proof --keep-media "$job" >"$private_proof"
plan=$(jq -er 'select(.status=="proved" and .databaseReadOnly and .plan.files>0 and .mediaSha256) | .plan.plan' "$private_proof")
python3 scripts/deploy/hz-closed-job-maintenance.py reclaim --keep-media \
  --proof-receipt "$private_proof" "$job" "$plan"
python3 scripts/deploy/hz-closed-job-maintenance.py verify --keep-media "$job" "$plan"
```

The proof pins the running read-only Node API container and the installed media and point-detail modules. It binds each image path, SHA-256 and length, the original media ID and
display metadata, and the working-file plan. It reads the stable media IDs,
legacy paths, engine file paths and point-detail links/legends. A
`reclaim` repeats the complete proof, including every pinned CFD archive,
takes the original SQL and engine locks, and removes only unreferenced,
hash-identical older saved fields and postprocessing files. It preserves the
latest restart fields and the job's shared mesh. The native peer inventories
the surviving images again before completing its durable receipt. A separate
read-only pass verifies the served bytes, point evidence and legends after
commit. The file allocation in the proof is gross; the completed receipt also
measures the filesystem allocation occupied by the durable controls.

## Follow a raw-file inventory with a media inventory

On the trusted controller, `scripts/deploy/hz-closed-job-media-queue.py CONFIG --sha256 DIGEST`
runs the two frozen operators in one supervised process. The private configuration
pins the original inventory, manifest, operator checkout and runtime proof,
and separately pins the media roster, keep-media checkout and successful media
canary verification. Individual media rows identify their exact job, expected
attempt count, media IDs and signed objects. Measured rows also carry the
native plan digest, file count, logical bytes and allocated bytes.

The controller can process one explicitly named, measured media job in a
vacant slot. It then runs the original inventory command against its existing
checkpoints. The remaining media jobs run only after every original row has
a terminal receipt. The media operator takes the original inventory lock,
requalifies its canary, and obtains a fresh proof and generation-pinned read
for each named job. A successful proof is persisted before applying its exact
plan. A lost response is recovered by a read-only verification of that plan.
Transport faults keep their pending receipts. Individual proof refusals are
recorded and the next media row can proceed. The same supervisor controls
quiescence and recovery for both inventories.

## Closed historical raw archives

Use `--historical-raw` for terminal jobs whose original registered solver stored the raw bundles under migration 0220. Use `--keep-media` as well when the job owns registered instantaneous images. Each terminal point must have a matching original archive or completed ordinary custody. An undeclared bundle, another case, unsettled delivery, conflicting owner or incomplete file proof holds the entire job.

The hub Node API serves the original owner's immutable receipt and generation. The HZ Node API authenticates the local gateway and binds the request to its exact report, attempt, directory, manifest and bundle. The HZ Python file-serving API needs both `airfoilfoam.api.main` and `airfoilfoam.historical_raw_restore` from the reviewed source. Reclaim verifies their installed digests and exercises the running gateway. The physical solver worker supplies its existing volume and lock witness.

```bash
operator=scripts/deploy/hz-closed-job-maintenance.py
python3 "$operator" proof "$job" --historical-raw >"$proof_receipt"
plan=$(jq -er 'select(.status=="proved" and .databaseReadOnly and .plan.files>0) | .plan.plan' "$proof_receipt")
python3 "$operator" reclaim "$job" "$plan" --historical-raw --proof-receipt "$proof_receipt"
```

The read-only proof bypasses the local copy at the original file URL and verifies the complete registered archive plus a manifest member when available. The worker's sync admission limit also applies to these reads. Under the job lock, the operator checks each candidate against the authenticated archive, creates the per-directory restore markers, and records the exact file plan before removal. The manifest, work directories, continuation inputs, retained media and core files keep their original paths. After removal the operator reopens the original file URLs and the HZ media download, and compares the scientific fingerprint and generation. The receipt reports net attributed allocated bytes separately from filesystem free-space changes caused by other work.

For cancelled historical working-file custody, preview remains fully read-only even when the source has no `.publication.lock`. Apply takes the existing execution lock, creates a missing publication lock with exclusive no-follow creation, records its exact identity for replay, and keeps the short final ownership fence through the unlink and receipt update. A lock race or identity change refuses the operation.

The native historical verifier runs in the sweeper container's pinned retention Python on the shared read-write named volume. It hashes the fixed `/app/src` verifier and its local dependencies before import; unavailable, changed, and refused proofs return bounded diagnostic codes.

### Reading a retired working file at its original URL

The HZ engine file route checks the live volume first. For a missing time field, postprocessing file, or solver log in a completed ordinary closed-file plan, the file gateway can reopen the exact member from its bound archive. The Node media route uses its existing engine fallback. The source job, file path, byte size and SHA-256 must all match the retired native inventory. The archived member is verified before the response starts. Native byte ranges use the same verified file.

A successful full after-read on the normal automatic sweep records a small `closedWorkingFileRead` entry alongside `closedProgressiveFiles`. It contains the verified file-list digest and immutable source identities. An older native peer that cannot supply the digest leaves read registration unavailable. For an existing completed ordinary plan, use the installed sweeper's explicit registration command under the shared deployment lock. Run one job at a time. Substitute the actual deployed sweeper container and the stored job ID and plan SHA-256.

```sh
flock --shared --nonblock /tmp/airfoils-pro-deploy.lock docker exec -w /app/apps/sweeper "$sweeper" node --import tsx src/closed-working-file-read-cli.ts --preview "$job" "$plan"
flock --shared --nonblock /tmp/airfoils-pro-deploy.lock docker exec -w /app/apps/sweeper "$sweeper" node --import tsx src/closed-working-file-read-cli.ts "$job" "$plan"
```

Preview uses a read-only database connection. Registration replays the actual completed native plan and restores every bound original through the ordinary registered worker. It compares the prior database receipt before recording the sibling entry. The old receipt and native files retain their identities. Registration can be retried after a capacity deferral.

One cold download at a time is admitted per gateway process. It verifies the compressed size, SHA-256 and CRC32C, the original tar identity, the entire signed manifest and the selected member. An unavailable generation, changed receipt or ambiguous source fails closed. Missing worker state stays visible until a registered source can serve it. Earlier out-of-window fields and processor partitions require independent exact custody before they can be retired. The historical raw-file gateway retains its separate ownership of original evidence paths.

### Qualify native crash-file cleanup

`scripts/deploy/solver_core_maintenance.py` handles only `core` or `core.<positive-pid>`
directly in `cases/<native-condition>/`, or one level below it in
`transient_a<N>/`, where N is a nonnegative integer index without leading zeroes.
This includes `cases/c1_u90/transient_a0/core.2514084` and
`cases/c0p1_u90/transient_a0/core.3833352`. It does not recurse into other scratch
or evidence directories, select `*.tmp`, or authorize removing a job directory.
Retained scientific evidence keeps its existing custody requirements.

For local regression without accessing crash dumps, run the governed
`progressive-report-archive` test with `checks: ["native-transient-cores"]` and
`tier: "development"`. It runs the existing
`tests/test_deployment_storage_prune.py` and `tests/test_closed_worker_report_operator.py`
suites with synthetic ELF bytes, including inspect, canary, release, automatic
discovery and stale-qualification refusal. The ordinary disposable-process ELF
fixture and its existing operational checks remain available without
`SOLVER_CORE_TEST_SYNTHETIC_ONLY=1`.

Operational qualification is separate and requires authorization on the target
host. The installed operator's `inspect`, `canary` and `release` modes require a
SHA-256-pinned, complete roster; `auto` uses bounded native discovery. A reversible
same-volume canary must restore the exact inode and bytes and preserve database,
native-file and gateway scientific readbacks before recording `qualified.json`.
That seal binds the project, volume device/inode and implementation digest.
Changed code or volume identity requires a fresh canary; release cannot reuse the
old seal. Locks, current database ownership, refreshed evidence references, parent
and file identities, mount checks, ELF validation, process observations and an
exclusive file lease still govern every release. This local test does not qualify
an installed operator or perform production cleanup.

### Copy and verify one closed MPI partition

`scripts/deploy/hz_processor_stage.py` stages exactly one named
`cases/<slug>/transient_a<N>` from `/data/airfoilfoam/jobs/<engineJobId>`.
It copies old processor fields and verifies the native level-10 archive, leaving
every original, restart field, solver result and completed ordinary plan intact.
This pilot grants no deletion, registration, scheduling or publication rights.
It performs no network, SQL, configuration lookup or service operation.

The operator must first pin the operative registered DB receipt, exact native
`--preview`, readback SHA-256 and scientific SHA-256 for that source. Hold the
existing shared deployment lock and independently recheck that custody and
preview immediately before and after staging. Choose a verified source without
unresolved continuation ownership. This script checks the local completed plan's
job, digest, ordered unique file identities, counts, byte total and exact case;
the caller's native preview authenticates the full plan preimage and eligibility.
Local markers alone do not prove registered ownership or a fresh cloud read.

Supply exact hashes of the existing
`closed_progressive_duplicate_files.intent.json`,
`closed_progressive_duplicate_files.complete.json`, `status.json` and
`request.json`. The script takes exclusive nonblocking locks on the preexisting
`.execute.lock` and then `.publication.lock`, matching the worker's execution
before publication order. It never creates or replaces either lock. A refusal
releases both. It checks matching `request.execution_id`, terminal status and
phase, matching terminal runtime with zero processes, and a terminal result when
present. Historical CPU token counts and cancellation files are allowed. Active,
partial or stale markers refuse staging. File, directory, lock and marker
identities are checked again after the genuine native `prepare` call.
The current worker opens its execution lock for writing before attempting its
flock. A concurrent redelivery can therefore change that file's metadata even
while this script holds the lock; the identity recheck refuses that candidate.

The operator must provision the plain directory
`/var/tmp/xfoilfoam-closed-hz-processor-stage`, owned by the operator with mode
0700. Select one fresh 32-character lowercase hexadecimal nonce. The entry point
creates exactly that child with exclusive creation; even an existing empty child
is refused. Run the reviewed HEAD entry point and matching HEAD companion in
the existing authorized HZ process, with bytecode writes disabled. The caller
coordinates execution and transport; the script has no SSH or installation path.

```sh
python3 -B scripts/deploy/hz_processor_stage.py \
  --instance-id "$instance" --solver-id "$solver" --engine-job-id "$job" \
  --plan-sha256 "$plan" --readback-sha256 "$readback_sha" \
  --scientific-sha256 "$science_sha" --case-path "$exact_case" --nonce "$nonce" \
  --intent-sha256 "$intent_sha" --complete-sha256 "$complete_sha" \
  --status-sha256 "$status_sha" --request-sha256 "$request_sha"
```

The importable equivalent is `stage(source, staging, expected_markers)`, where
`source` is the seven-key operator-verified manifest source, `staging` is the
fixed root plus nonce, and `expected_markers` maps those four exact filenames
to their SHA-256 hashes. The native packer enforces the unchanged strict member
allowlist, complete 2–16-rank coverage, common numeric times, U/p at every old
rank/time, no aliases or links, at most 50,000 files and 12 GiB per case. Time zero
and latest fields remain outside the copy. A refusal retains all partial staging
for operator inspection; there is no cleanup or retry into the same nonce.

On success stdout is canonical JSON with `scope`, `scopeSha256`, `scopeByteSize`
and the native archive/manifest metadata. Encode `scope` as UTF-8 JSON with sorted
keys, compact separators and a trailing newline; verify its SHA-256 against
`scopeSha256`. This is the exact independent scope accepted by
`hz_processor_custody.py`. The nonce directory retains `processor.tar.zst`, its
byte-identical native `evidence_manifest.json` sidecar and the `payload` mirror.
No scope metadata is added to the manifest or canonical CFD evidence.

For the HZ → VPS handoff, the operator transfers independent mode-0400 copies
of the pair to the custody helper's private `staging/<manifestSha256>/`, and pins
the returned canonical scope at `scopes/<scopeSha256>.json` with mode 0400. Use
the same independently verified seven source values with that helper: local
verification first, then explicit `--backup` for a fresh complete scratch restore,
then `--verify-existing` with its separately retained receipt SHA and exact
generation. The helper uses the separate `solver-working-hz-processor-times/v1`
namespace. A successful copy or receipt still grants no cleanup authority.

Verification to run on the exact integrated candidate: the existing
`check-closed-retention.sh engine` includes `tests/test_hz_processor_custody.py`.
Its added operator integration uses genuine native `prepare` through this entry
point, the actual custody helper and fake GCS transport, checking both full scratch
restores and unchanged originals. It also covers marker drift before and after
packing, wrong plans/jobs, held/missing/linked locks, active runtime, latest-time
aliases, incomplete partitions, staging reuse and redacted CLI refusals. An actual
registered-source HZ → VPS roundtrip remains the operator's separate live proof.

### Reopening one working file while the pool is busy

The installed HZ sweeper can restore a registered ordinary member to its original location on the shared results volume while numerical jobs continue. Use this when an existing client needs a particular missing path before the native gateway can switch. First preview and register the completed plan as described above. Use the real stored job ID, literal relative path, completed plan SHA, original member SHA and size, and exact decimal GCS generation.

```sh
scripts/deploy/restore-closed-working-file.sh "$revision" "$sweeper" verify "$job" "$relative" "$plan" "$member_sha" "$bytes" "$generation"
scripts/deploy/restore-closed-working-file.sh "$revision" "$sweeper" restore "$job" "$relative" "$plan" "$member_sha" "$bytes" "$generation"
```

Verification authenticates the complete archive and the selected member. Publication rechecks registered ownership, takes the closed job's execution lock, fsyncs the new file and links it into place without replacing an existing file. The separate restore receipt binds the exact name and bytes to the original plan and generation. A retry after interruption reuses that receipt and the unchanged owner. Ordinary completed-plan replay accounts for the restored allocation. Check the entire member through both the native and Node URLs against its original SHA. The regular file remains available to the incumbent gateway when the cloud is busy. This procedure adds allocated bytes and leaves the existing reclamation receipt intact.
