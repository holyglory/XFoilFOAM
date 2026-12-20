# Private raw interrupted-output custody

`scripts/deploy/raw_interrupted_forensic.py` is an operator library.
`scripts/deploy/raw_interrupted_operator.py` is its private manual trusted caller.
The capture/copy/restore path adds no source-discovery endpoint, database writer,
automation or cleanup operation. The separately invoked Hub acknowledgement
below writes only an immutable private custody anchor.
It preserves original bytes in a separately named `.raw-forensic.tar.gz` outer
envelope. It does not produce a canonical solver archive or migration 0263
package. Neither the envelope nor its receipt authorizes results, claims,
registration, acceptance, publication or deletion.

The operator must review the complete source and authenticated binding before
first use. There are no incident IDs, default scopes, revisions, buckets or accounts.
Only the existing SSH aliases `hz-solver2` (project `hz-solver2`) and
`airfoils.pro` (project `app`) are accepted; the server manifest must name them
explicitly. Existing SSH authentication and strict host-key checking apply.
The existing permissions and `security-assumptions.md` continue to apply.

## Trusted-driver interface

All JSON inputs use `canonical(value)` bytes. Independent `pins` contain
`scopeSha256` and `bindingSha256`; the latter hashes `canonical(scope.binding)`.
They must come from the driver's authenticated reads, not from an untrusted
request or from a cloud object being verified.

Scope has exactly `schemaVersion: 1`, `purpose: raw-interrupted-forensic-copy-v1`,
`binding`, and `selection`. Binding has exactly:

- `sourceInstanceId`, `registeredSolverId`, `engineJobId`, `engineSourceSha256`;
- `assignmentSignature`, `epochId`, `generationId`, `promiseId`;
- ordered `units`, each with `unitId`, `token`, `alpha`; and `completedCases`;
- `stop`: `simJobId`, `assignmentSignature`, `sequence`, `contentSignature`,
  `stoppedEngineJobId`. Both job IDs must name the exact source job.

Selection has exactly `kind`, `roots`, `unitId`. `whole-unreported-job` requires
zero completed cases, roots exactly `cases`, `meshes`, and a null unit ID.
`next-unreported-angle` requires the exact next ordered unit; its first root is
`cases/<case-slug>/transient_a<completedCases>`, followed only by explicitly
owned `meshes/<mesh-id>` roots or exact
`meshes/<mesh-id>/recipe-<64 lowercase hex>/constant/polyMesh` roots. The latter
select only the exact mesh dependency of an absolute native link. No published sibling case is included. The source
directory's basename must equal the exact engine job UUID. Only selected case
and mesh trees are read; links cannot add directories to the scope.

Every operation requires `authority(scope)`, a trusted Python context manager
which yields a zero-argument `recheck()` returning exactly `True`. Before doing
so, the driver must authenticate the registered source, immutable signed
assignment and ordered units, engine source/namespace, signed exact stop,
unpublished ownership and absence of live producers. It must hold the existing
DB/assignment and native execution/publication locks, exclude mounts/other
owners and server configuration/credentials from the complete selected source,
and prove the exact mesh dependency closure. The live caller holds existing
native execution/publication/submission locks while reading. It uses bounded
NOWAIT locks on the two target job rows only for the final identity handshake;
no database lock spans inventory, capture, restore or cloud I/O. Recheck repeats
the same binding and stopped-namespace checks. Nested verification reuses the
native locks. After sealing, authority is the independently pinned private
capture/review chain and complete snapshot; HZ locks are already released.
There is deliberately no JSON `authenticated` flag or unauthenticated CLI mode.

1. `inspect_source(job_root, scope_bytes, pins=..., authority=...)` returns exact
   inventory bytes. Review every entry independently; separately pin its SHA.
2. `encode(job_root, scope_bytes, inventory_bytes, destination, pins=...,
   inventory_sha256=..., authority=...)` repeats complete inventory/identity
   checks, creates the envelope exclusively, and fully restores it offline.
3. `copy_to_google(...)` additionally requires `cloud(scope)`. This trusted
   context must enforce the existing authenticated hub operator binding,
   registered-source fence, configured bucket and confirmed workload account,
   yielding the existing configured native `EvidenceObjectStore`. Reuse the
   existing SDK/configuration used by `backup-held-hz-evidence.py`; do not add
   credentials, roles or grants. The library checks that configured bucket and
   forensic prefix, writes create-only under its distinct `raw-interrupted/v2`
   subprefix, reads exact generations, and restores/authenticates every file
   before publishing the private proof. Save the returned receipt bytes and
   their SHA independently and immutably using the driver's existing mechanism.
4. `restore_from_google(receipt_bytes, receipt_sha256=..., scope_bytes=...,
   inventory_bytes=..., pins=..., inventory_sha256=..., destination=...,
   authority=..., cloud=...)` restores freshly without local archive/cache use.
   No identity, generation or scope is discovered from a latest object.

## Compressed envelope contract

New envelopes use `envelopeFormat: raw-interrupted-ustar-gzip-v2`: deterministic
USTAR inside one Python-standard-library gzip member, level 9, mtime 0, no
filename and a fixed header. No additional native library or pip installation
is needed. Original file and link-target bytes are unchanged. Compression is
outside the original members. An original
gzip/Zstandard/blob member is not unpacked or rewritten.

The approved padded USTAR length selects the writer. Below 64 MiB the original
serial writer remains in use. At or above 64 MiB, up to four compression threads
process fixed 1 MiB blocks of the same stream with at most eight outstanding.
Each raw DEFLATE block uses the previous 32 KiB of USTAR as its dictionary.
Only nonfinal logical blocks use a byte-aligning sync flush. The final block
ends the stream. Neither file, write nor SSH frame boundaries determine the
compression layout. The caller emits blocks in order and writes one CRC32 and
one modulo-2³² size trailer. On failure it cancels pending work and joins the
threads before leaving the source guard. The original command deadline applies.

The large writer can produce a different compressed digest from an older
writer for the same USTAR. Existing v2 objects keep their original receipts
and exact bytes. After a failed capture start a new review in a new operation
directory at the intended tool revision and independently pin the new capture.
Never resume a partial envelope or transfer a compressed pin between captures.

Independent capture pins contain `envelopeSha256`/`envelopeBytes` for the stored
gzip and `streamSha256`/`streamBytes` for the exact decompressed USTAR, plus
`envelopeFormat`, scope/inventory pins and the existing false authority flags.
`restore` and `copy_to_google` require both digest/length pairs explicitly.
The operator must review and independently pin the complete capture receipt,
which authenticates both pairs, before explicit cloud copy. Cloud receipts
have schemaVersion 2 and repeat all pins in their verification; Google metadata
also binds format and decompressed stream digest/length.

Before decoding, the approved inventory determines the exact TAR length,
including metadata, every header/member padding and final TAR record padding.
A claimed larger or smaller expansion refuses. Compressed input has a separate
bounded size. Decoding uses bounded zlib output chunks, one fixed-header gzip
member, verified CRC/ISIZE, exact SHA-256/64-bit length and end-of-file. It
rejects concatenated members (even an empty second member), trailing bytes
(including zeros), truncation, corrupt data/header/footer, uncompressed TAR,
and any expansion beyond the approved inventory. No auto-detection, general
decompression command or recovery bypass exists.

The complete decoded stream is authenticated and read back from private
controller/Hub scratch before the restore directory is created. The existing
TAR member authentication, owner-only writes, all-file readback, directory
identity and metadata-only link checks then run unchanged. Cloud copy completes
local verification before opening the SDK; fresh generation-pinned cloud
readback and each explicit restore repeat full gzip and TAR verification.

HZ emits bounded compressed frames through the existing private SSH/STDIO
channel; it creates no files and needs no advance compressed size. The host
relay and controller independently check chunk bounds and the completed stored
length/digest. Controller/Hub/archive sends open pinned files without following
symlinks. Hub validates capture format and inventory expansion bounds before
accepting bulk staging bytes. Every command retains its existing deadline and
ownership, stop, namespace, scientific and publication gates.

The v2 namespace and `.tar.gz` keys are separate from former v1 `.tar` keys.
Scope and inventory schemas remain version 1 because source identity and
selection have not changed. Review, capture, cloud and restore receipt kinds
are explicitly v2; no older receipt/object is silently relabeled or reused.
Generate fresh review/capture pins with the new committed driver. Runtime
receipts record the gzip format and actual zlib version; readback authenticates
stored bytes and never recompresses an existing object.

Restore requires a new owner-only directory outside solver jobs. Every regular
file is streamed, synced and read back with its size/hash checked. All empty
directories are restored. Every original internal symlink is authenticated in
the inventory and checked against the selected closure, but remains metadata:
restore never creates a symlink or writes through one. Unsafe/dangling links,
hardlinks, special files, traversal and private configuration names are refused.
An original absolute `constant/polyMesh` link is permitted only as unchanged
metadata: its prefix must be `/data/airfoilfoam/jobs/<this exact job UUID>/`,
its remainder must match `meshes/<id>/recipe-<64 lowercase hex>/constant/polyMesh`,
and the complete inventory must contain that target as a real selected directory.
The source must itself end in `/constant/polyMesh` inside `cases/`. No other
absolute, dot segment, sibling job/case, missing mesh or symlink target is allowed.
Neither capture nor restore dereferences it; restore still creates no symlinks.

## Manual operator contract

Run the committed driver from its exact checkout. Every command requires
`--repository`, `--tool-revision` (the checkout's exact HEAD), `--servers`,
`--servers-sha256`, and `--operation-dir`. Input JSON and receipts are private
owner-only regular files (0400/0600), in owner-only directories (0700).
Review creates a new operation directory below an existing private parent;
later commands reuse it. Failure never grants a receipt or overwrites a file.
An interrupted capture needs a new review/operation directory, not an overwrite.

The canonical server manifest has exactly:

```json
{"schemaVersion":1,"hz":{"alias":"hz-solver2","project":"hz-solver2","deploymentRevision":"<40 hex>","engineRevision":"<40 hex>","instanceId":"<registered source>","databaseName":"<existing DB>"},"hub":{"alias":"airfoils.pro","project":"app","deploymentRevision":"<40 hex>","engineRevision":"<40 hex>","instanceId":"<hub instance>","databaseName":"<existing DB>","bucket":"<configured bucket>","account":"<existing metadata workload account>"}}
```

`deploymentRevision` binds the installed Node sources and deployment marker;
`engineRevision` binds the installed Python sources. They can differ after an
ordinary control-plane-only deployment. `binding.engineSourceSha256` is SHA-256
of `canonical({module: sha256(sourceBytes), ...})` for the driver's fixed ENGINE
module list at the HZ engine revision, not the Git revision itself. These are
independent operator-reviewed inputs, never discovered from a cloud object or
accepted as an authentication flag. No secret, settings file or environment dump
belongs in this manifest or scope.

| Action | Additional independent inputs | Result |
| --- | --- | --- |
| `review` | `--scope`, `--scope-sha256`, `--binding-sha256`, `--terminal-report`, `--terminal-sha256` | Reviewable `scope.json`, full `inventory.json`, `review.json`; no cloud writes |
| `capture` | Same live inputs plus `--review-sha256`, `--inventory-sha256` | Exact immutable snapshot, complete controller restore, `capture.json` |
| `copy` | `--review-sha256`, `--capture-sha256` | Explicit create-only upload/readback through Hub; `cloud.json` |
| `restore` | Same pins plus `--cloud-sha256` | Fresh generation-pinned all-file restore in a new private Hub directory; new restore receipt |

Before `capture`, independently review ALL inventory entries and their sizes,
hashes, link targets and exact case/mesh closure. Compare the scope, binding,
inventory and review digests outside this tool. Before `copy`, independently
review and pin the sealed capture receipt and envelope. Before `restore`, pin
the returned cloud receipt independently. The driver prints only the receipt
filename and SHA; detailed identity and inventory remain in private files.
It has no unattended combined copy/restore/cleanup command.

HZ executes the reviewed helpers in memory with Python bytecode and Node/tsx
caches disabled. No helper, archive, journal, directory or lock file is created
there. The shared deployment lock and existing native locks are read-only,
nonblocking opens. Missing dispatch/acceptance receipts or locks refuse capture.
The actual recorded producer boot/PID namespace/UID must match the installed
worker. Strict process and open-FD scans must prove absence of producers;
inaccessible process inventory refuses. API/worker volume and job inode identity,
mount IDs and mount inventory must match, including same-device bind mounts.
Container, deployment, source and record identity are rechecked before success.
No mount, symlink, ownership, runtime or scientific record is repaired.

Both actual databases independently verify the registered source, signed
dispatch/authorization, ordered units, complete acknowledged report sequence and
the independently supplied full terminal report/stop signature. A normalized
header with missing report bytes cannot replace that report.
Hub alone proves the current epoch, the signed generation's exact campaign,
active/attention generation, active/attention/paused campaign and current plan
revision. HZ has no local campaign/generation/epoch requirement. Its proof uses
the installed `registeredWorkerArchiveOwner`, current authenticated upstream,
registered solver, closed promise, immutable authorized submission intent and
the same complete verified envelope. The controller explicitly pairs the
assignment identities and Hub owner; an optional non-null worker campaign ID
must match Hub. Divergent partial identities refuse. Both proofs and Hub owner
facts are pinned into the review and final NOWAIT recheck.

Existing prior
attempt IDs and point signatures must match across both instances; selected
unreported angles may have no result, attempt or evidence artifact. Active
leases, producers, deliveries, reclamation, conflicts or continuations refuse.
Only the two approved selections are accepted. At least one nonempty original
force-history file is required. A partial selection's mesh roots must be reached
through its actual internal link closure; unrelated mesh roots refuse.

### Interrupted URANS compression

The worker stall watchdog can write a failed status and result and then exit
before the final runtime heartbeat. The manual operator recognizes this one
case within `whole-unreported-job`. It requires a single signed angle, zero
completed cases, empty result polars and a recorded execution namespace with
the signed `terminal_result` fence. Both failed records must carry the exact
message `stalled in postprocessing — no progress for 20m`. Their lifecycle
and engine fields must match the independently verified terminal report.
The stale heartbeat must name postprocessing, have an empty process list and
precede failure by less than a minute. Check the start, phase, last progress,
heartbeat, failure and observed stop times in order. The worker PID must be
absent in the recorded namespace throughout the read. All ordinary process,
ownership, submission and lock checks still apply.

Review the one `a0/evidence` manifest and the one temporary Zstandard file
against independently recorded lengths and SHA-256 digests. The manifest
must identify the exact case, transient directory, worker and operating point.
Every file it declares, including frames excluded from the solver bundle,
must match a distinct inventoried regular file by path, size and digest.
Unlisted evidence, sibling angles, a completed archive or a second partial
refuses capture. The worker checks for one Zstandard frame with readable data
and premature EOF under bounded decoding. The decoder discards its output.
The forensic copy retains the original compressed bytes and filename.
Use the ordinary review, capture, copy, restore and separate acknowledgement
steps. The raw receipt cannot activate a result or authorize cleanup.

### Capture and cloud verification

The controller seals only after complete restore, final paired NOWAIT identity
checks, final source hashing and successful native/deployment lock release.
Cloud work then contacts Hub alone. Hub rechecks its registered-source binding
before/after transfer without holding SQL or deployment locks. Its configured
bucket must equal the manifest; both metadata and the native SDK's **actual**
Compute Engine credential must match the confirmed account. Key-file,
impersonation, credential override, account or bucket mismatch refuses.
The capture seal is also create-only and generation-pinned in the distinct raw
namespace, alongside the envelope and full-restore proof. Each explicit restore
freshly reads all three objects; controller and Hub upload files may be absent.

Allow controller space for the compressed envelope, a temporary verified TAR,
and full restore. Hub copy also retains its local verification while checking
fresh cloud bytes: allow about three times raw bytes plus two compressed
envelopes at peak, in addition to the unchanged archive capacity
reserve. Each command has the established 30-minute total deadline. A busy target
or transient identity change refuses; it never pauses other worker jobs or waits
under a database lock for a large cloud read.

The tests use synthetic trees, actual installed verifier functions against
isolated governed PostgreSQL schemas, and a fake private bucket. No test makes
live calls. Run the existing `progressive-archive-reclaim/native-reclaim`
Coordinator check from the assigned worktree. Live use and any later DB
acknowledgement and retirement remain separately authorized owner operations. Keep
source custody until that separate workflow proves it can safely release it.

The native adapter imports `get_settings`, `PolarRequest`, `JobStore` and
`_namespace_identity` from the exact per-server engine revision. The worker
image installs them in `/opt/airfoilfoam-venv`; the API image uses its own Python
installation. `importlib` locates their actual installed source files before
hashing; `/app/src` is not assumed to be the executing package. The fixed data
namespace remains `/data/airfoilfoam/jobs/<job>` and `submissions/<job>`. Native
owner boot/PID namespace/UID, request normalization/dispatch digest and runtime
process fields are read and rechecked, not reconstructed from a build label.
The bundle's `engineSourceSha256` is distinct from a stored solver runtime's
`application_source_sha256`, package/binary fingerprints and `source_revision`;
those scientific provenance fields remain unchanged.

Node runs the actual `/app/packages/{db,core,engine-client}/src` exports in the
installed sweeper through tsx, with working directory pinned to
`/app/apps/sweeper` and `TSX_TSCONFIG_PATH` fixed to its pinned `tsconfig.json`.
Starting Node with `--import tsx` from `/` cannot resolve the workspace preload.
The sweeper tsconfig and its root base config, sources, manifests and lockfile are hash-pinned
to the Node revision; Node binary/runtime and database-driver entry hashes enter
the owner proof together with the resolved tsx entry, package manifest and exact
lockfile version. Python remains isolated outside the application directory.
The limited `/opt/airfoilfoam-retention` Python environment in
the Node image is not used for raw capture or GCS. Actual Python SDK/package
versions enter the source/cloud runtime proof; API and worker versions need not
be equal, but each reviewed identity must remain exact throughout its command.

## Safe failure diagnostics

Host and engine Python bootstraps acknowledge hash-checked module startup before
the parent writes any request. Runtime readiness is separate: the owner waits
for the installed Node reader, and nested workers acknowledge their isolated
runtime before receiving scope/transfer input. Early child failure cannot be
mistaken for eligibility or successful capture. Module hashes, fixed roles,
private framing and the established deadline are required at every stage.
Host Python imports no solver/GCS SDK or zlib; engine imports remain checked.

Failures emit only `error: raw-preservation-error-v1`, a fixed `phase`, and a
fixed `reason`. Phases identify local input/package, host/engine bootstrap or
runtime, owner check/recheck, source open/inventory/capture/check/finalize,
capture verification, cloud binding/copy/restore, or receipt handling. Reasons
are bounded enums for invalid input/packet, integrity, missing dependency,
unavailable/mismatched runtime, ineligibility, contention, deadline, child
start/exit, closed transport, protocol, access, I/O or generic operation failure.
Owner startup distinguishes a wrong working directory, helper or installed
source mismatch, loader mismatch, runtime fingerprint failure, deployment-role
mismatch, unavailable database, wrong database and wrong schema. Each is a
fixed reason code; no expected or observed identity value is returned.
The host owner wrapper also distinguishes deployment-marker and container
identity mismatches from child startup and private-protocol failures. A safe
Node failure code survives that wrapper and the Python bootstrap unchanged.
Eligibility uses the fixed `owner-*` reasons exported by the pinned owner
module: row/assignment/promise, job identity/state/finish/lease/counts,
authorization/envelope/scope/registration/current campaign, terminal/stop proof,
selected scope, report history/acknowledgement/obligations, stored scientific
evidence, live claims/children, paired point receipts and final owner changes.
The code identifies the failed gate, without returning any actual or expected
field, identity, report or SQL value. Unclassified check failures remain
`owner-check-failed`; database contention/deadline codes keep their meanings.

The host deployment pointer is the sole namespace-specific symlink exception:
`/opt/airfoils-pro/app` must point directly to
`/opt/airfoils-pro/releases/<deploymentRevision>-<tree hash first 16 hex>`
(an exact `releases/<name>` relative target is also accepted). The marker's
existing four-field deployment manifest must confirm both hashes. Canonical
release paths, unchanged symlink/parent/release/file identities and the marker
bytes enter the deployment fingerprint, rechecked after responses and capture.
The shared regular-file reader still refuses symlink traversal, linked marker
files and identity changes. No caller path or alternate deployment root is
accepted. Existing reviews must be regenerated with this source identity.
Shared host topology checks sort complete Docker mount records by their unique
canonical destination. Inspection order may vary; every mount field, source,
access mode and all other container identity fields must still match exactly.
Malformed records and duplicate destinations refuse before comparison.
Unknown or extra diagnostic fields refuse as protocol errors. These are safe
categories, not underlying exception messages or claims that a retry is safe.

The local CLI prints one bounded JSON diagnostic on stderr and no failure
payload on stdout. SSH/Docker/Node/Python child stderr remains discarded.
Provider text, SQL, stack traces, credentials, caller paths, report/source
contents and request details never pass through these diagnostics. Failed
startup/eligibility/transfer still grants no receipt, cloud custody, publication
or cleanup authority. Use a new reviewed operation directory after a failed
review; do not overwrite partial artifacts or bypass a refusal.

## Separate manual Hub acknowledgement (0267)

`raw_interrupted_ack.py` and `raw-interrupted-ack.mjs` extend the same private
driver with three explicit actions. Migration 0267 must already be applied on
Hub. No route, principal, credential, grant or unattended task is added. This
follows `security-assumptions.md`: a closed promise stays closed; custody does
not publish science; credentials stay on their hosts; deletion needs its own
exact acknowledgement and fresh restore. These rows grant **no deletion,
registration into solver evidence, replay, scheduling or publication authority**.
They do not satisfy a retirement gate or change any existing cleanup path.

All three actions require a clean, exact `--repository` / `--tool-revision`,
independently reviewed current `--servers` / `--servers-sha256`, and an owner-only
`--operation-dir`. Explicit SHA inputs are lowercase SHA256; revisions are full
40-character Git object IDs. Use the existing isolated Python invocation and
the same SSH aliases, deployment/account/bucket checks and deadlines as above.

| Action | Additional independent inputs | Effect |
| --- | --- | --- |
| `ack-review` | `--historical-tool-revision`, `--historical-servers`, `--historical-servers-sha256`, `--capture-operation-dir`, `--review-sha256`, `--capture-sha256`, `--cloud-sha256`, `--manual-restore-file`, `--manual-restore-sha256`, `--terminal-report`, `--terminal-sha256`, `--operation-id`, `--actor`, `--reason` | Fresh source/paired-reader checks and all-file GCS restore; creates private `ack-review.json`; no database or cloud write |
| `acknowledge` | Same inputs, plus independent `--ack-review-sha256` and `--acknowledgement-sha256` | Repeats every check and inserts exactly one immutable Hub metadata row; writes private `acknowledgement.json` |
| `restore-acknowledgement` | `--acknowledgement-id`, `--acknowledgement-sha256` | Reads that exact Hub anchor and all three pinned Google generations into a new private Hub restore directory; no HZ contact or old operation files required |

`--manual-restore-file` accepts only the existing `restore-<32 lowercase hex>.json`
basename. Operator ID is an independently chosen UUID; actor and reason are
bounded printable accountability metadata, never credentials or force history.
The acknowledgement SHA is the hash of the preview's canonical `anchors` bytes,
separate from the hash of `ack-review.json`. Review the complete preview and pin
both before the explicit insertion action. An exact retry returns the same row;
a changed scope/document or reused archive generation refuses. UPDATE, DELETE
and TRUNCATE are rejected. Raw inventory, terminal payload, request and force
history never enter PostgreSQL: only the bounded scope, identities, immutable
Google references, reader/source hashes and complete-restore proof hashes do.

The historical tool package is reconstructed from independently pinned Git
objects, including its original file layout and per-server Node/engine source
manifests. The two supported v2 layouts pin the original seven files or all
nine files including both acknowledgement helpers. Use the actual capture
revision even if it matches the current tool revision. The full package SHA
must equal the original reviewed capture. Both the
actual historical signed-reader functions and the independently pinned installed
current reader recheck both databases. Historical dependencies come from those
authenticated source bytes, with installed dependency versions/entries checked
and fingerprinted; an unrelated environment-loading DB client is never supplied
as a fake historical dependency. The bridge excludes only the two runtime/code
fingerprint fields when comparing ownership. All signed assignment, campaign,
current epoch/generation, promise, ordered report, stop, result/points and selected
unreported ownership must agree exactly. Captured, fresh historical and fresh
current fingerprints remain separate anchors. Node deployments may differ;
native engine identity, stopped namespace, submission records and source bytes
must still equal the capture. Engine/source drift requires separate review.
The historical reader also reconstructs the complete original job-owner digest
with the captured hash context and requires exact equality. This comparison
does not claim the old runtime is executing: both fresh runtime proofs are
recorded independently. New or changed job metadata cannot hide behind a
control-plane fingerprint change. Private frames retain their existing byte,
depth and 65,536-node structural limits; oversized requests fail closed.

An old manually completed v2 restore is provenance, not authority to insert a
row. Both codec implementations freshly verify the capture seal, proof and
compressed archive from exact generations, authenticating encoded and decoded
lengths/hashes and every original file/link. Native source inventory is checked
before and after this bulk work. All source/native locks are released during
Google reads. Final rechecks use only the existing native locks, the HZ target
row and bounded NOWAIT Hub target/owner rows, with five-second statement/idle
limits; no SQL lock spans cloud or bulk file IO. No HZ file is written.

For `acknowledge`, the existing private Hub bridge keeps the checked terminal
in memory before the final native and HZ row locks. A fresh one-use handle
binds those bytes to the independent acknowledgement hash, source, assignment,
scope, owners and reader runtimes. Only the handle and reviewed metadata cross
the final private handoff. The peer consumes the handle first, hashes the bytes
and terminal components again, and runs both signed owner readers before an
insert. Closing the peer discards the stage. Handles and terminal bodies never
enter catalogue rows, receipts or diagnostic output.

One invocation makes at most five Hub registration attempts within the original
deadline. Only a PostgreSQL `55P03` row conflict at the Hub job NOWAIT lock or
the 0267 owner trigger can qualify. The same backend must confirm rollback
before any COMMIT attempt, and the session, HZ owner and native guards must all
confirm release. After 100–350 ms of interruptible jitter the driver rechecks
both historical and current owner pairs, the unchanged reviewed anchors and
the complete original native inventory, with a new handle. The invocation's
exact generation restore remains pinned throughout. Five confirmed conflicts
end with `hub-ack / ack-nowait-exhausted` and no acknowledgement receipt.
Generic busy, lock timeout, unknown or localized server diagnostics, changed
ownership, and any uncertain commit, rollback, transport or release stop the
command. Reconcile an uncertain outcome against the immutable Hub row before
another manual operation. A new tool revision requires a fresh `ack-review`.

For `ack-review` and `acknowledge`, Hub validates the complete inventory from
the pinned capture review against its digest, scope and envelope bounds. Each
invocation downloads the three exact generations afresh. Each reader performs
its own full restore and disk readback, then the verifier compares the restored
scope and inventory byte for byte with the review. This avoids a third full
decompression to discover metadata the operator has already supplied.

Future registered restore requires the trusted Git objects plus current server
and reader pins, the immutable row ID and its separately retained hash. It
reconstructs scope/inventory only after authenticating the entire strictly
bounded decompressed stream using the registered pins, then repeats both full
restores. Recovered metadata is parsed from a regular no-follow file descriptor
after rehashing the complete TAR, with its identity checked afterwards.
Controller receipts, prior restore files and HZ case data may be absent.
No latest-generation lookup or existing local copy supplies a missing proof.
Absolute/internal mesh links remain original metadata and are never materialized
or followed. For mixed completed/unfinished jobs, only the approved next angle
and its mesh dependencies are catalogued; delivered attempts retain their normal
identities and obligations. Whole-unreported custody creates no synthetic result.

The existing governed `progressive-archive-reclaim` schema/native checks cover
both selections with actual historical driver receipts, paired real PostgreSQL
schemas and the current private bootstrap, fake generation-pinned Google objects,
a delayed multi-megabyte terminal, concurrent owner locks, rollback and lost
reply handling, idempotent insertion, and restore after the old workspaces disappear.
No live operation, deployment or retirement is exercised by these checks.
