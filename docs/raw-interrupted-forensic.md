# Private raw interrupted-output custody

`scripts/deploy/raw_interrupted_forensic.py` is an operator library.
`scripts/deploy/raw_interrupted_operator.py` is its private manual trusted caller.
Neither adds a source-discovery endpoint, database writer, automation or cleanup operation.
It preserves original bytes in a separately named `.raw-forensic.tar` outer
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
   forensic prefix, writes create-only under its distinct `raw-interrupted/v1`
   subprefix, reads exact generations, and restores/authenticates every file
   before publishing the private proof. Save the returned receipt bytes and
   their SHA independently and immutably using the driver's existing mechanism.
4. `restore_from_google(receipt_bytes, receipt_sha256=..., scope_bytes=...,
   inventory_bytes=..., pins=..., inventory_sha256=..., destination=...,
   authority=..., cloud=...)` restores freshly without local archive/cache use.
   No identity, generation or scope is discovered from a latest object.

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

Allow controller space for the envelope plus full restore, and Hub space for
the envelope plus local verification and complete cloud readback/restore (about
four times raw bytes at peak), in addition to the unchanged archive capacity
reserve. Each command has the established 30-minute total deadline. A busy target
or transient identity change refuses; it never pauses other worker jobs or waits
under a database lock for a large cloud read.

The tests use synthetic trees, actual installed verifier functions against
isolated governed PostgreSQL schemas, and a fake private bucket. No test makes
live calls. Run the existing `progressive-archive-reclaim/native-reclaim`
Coordinator check from the assigned worktree. Live use and any later DB
acknowledgement/retirement remain separately authorized owner operations. Keep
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
installed sweeper through tsx. Sources, manifests and lockfile are hash-pinned
to the Node revision; Node binary/runtime and database-driver entry hashes enter
the owner proof. The limited `/opt/airfoilfoam-retention` Python environment in
the Node image is not used for raw capture or GCS. Actual Python SDK/package
versions enter the source/cloud runtime proof; API and worker versions need not
be equal, but each reviewed identity must remain exact throughout its command.
