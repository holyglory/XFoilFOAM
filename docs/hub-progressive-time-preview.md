# HUB progressive archived time-file preview

This source tool previews one explicit job:
`c29af5ef-e8db-4db0-9105-11cc23ab4c0e`. It has no apply, deletion, upload,
database update, strip marker or automatic scheduler integration. It does not
authorize a later removal. Ordinary stored results and their classifications
remain intact, including failed queued-source attempts and gap units.

The operator must use the reviewed source checkout and the existing HUB
database environment. Invoke from that checkout, supplying the exact existing
HUB worker container whose mounted job volume is being inspected:

```sh
corepack pnpm --filter @aerodb/sweeper exec tsx src/hub-progressive-time-preview-cli.ts \
  --job c29af5ef-e8db-4db0-9105-11cc23ab4c0e \
  --worker-container EXISTING_HUB_WORKER_CONTAINER
```

The CLI uses the ordinary configured database connection and Docker execs a
reviewed Python source program into that worker. It neither installs source
nor rebuilds/restarts the engine. Existing worker settings and Application
Default Credentials select its configured evidence bucket; no credential is
accepted on the command line or included in results. Keep the output private:
it contains native relative paths and archive/result identities.

The HUB worker at `fa203eb3` predates the native path mapper. The CLI reads
`scripts/deploy/preview-hub-progressive-time-duplicates.py` and the exact
`_full_strip_manifest_members` function from `src/airfoilfoam/retention.py`
in the same reviewed checkout. Both files must be present in any private
operator runtime. The CLI verifies a fixed SHA-256 over the program, a NUL
separator and the function before dispatch. The worker verifies the function
again before compiling it in a private module. No Python source is installed
and no module or search path is replaced.

The worker accepts only the complete reviewed reader file sets at `fa203eb3`
or `852182f7` (`__init__`, `config`, `evidence_runtime`, `evidence_store` and
`retention`, in that order). A changed program, mapper or reader set refuses
the preview before any archive download. Keep a refusal for review. Do not
recompute pins from a running worker to make a mismatch pass.

## Proof and bounds

The database connection defaults to read-only. Each short repeatable-read
preflight has a five-second statement deadline, 500 ms lock deadline and JIT
disabled. Abort is checked before and after each query, so cancellation stops
further selections after the in-flight bounded query. The one job is located
by primary key, then its eight attempts and
exact current archive owners are read through job/unit/attempt indexes. Each
archive member uses a parameterized artifact primary-key lookup. The actual
blob verification timestamp is `"verifiedAt"`.

Required ownership includes the complete recorded execution/request membership,
failed finished attempts, exact evidence/result-attempt links, terminal complete
history, unleased gap units, recorded namespace stop proof and local HUB role.
Pending work alone is permitted. A spent numerical recovery plan is permitted
using the ordinary admission consumption proof, including its material/no-start
exceptions. Unspent recovery, remaining ordinary/completion authority, any
checkpoint extension, pending review, publication/reviewed retry history,
media/render/repair consumers and exact continuation references cause refusal.
The initial pilot conservatively holds historical extension/publication/reviewed
retry records rather than guessing that they are spent.

The native program opens the existing `.execute.lock` read-only and takes the
same nonblocking flock as engine execution. A missing, busy or unsafe lock
refuses the preview. It creates no job-side lock, marker, receipt or history.
It requires terminal native request/status/result ownership and exact local
manifest/pointer bytes. The engine lock stays held through fresh GCS readback,
file measurements and acknowledgement of a second matching database snapshot.
No database transaction or table/row lock spans the cloud work.

For all eight archives, existing authenticated tooling freshly downloads the
exact bucket/key/generation, checks compressed bytes/CRC and full tar digest,
and verifies every included manifest member through EOF. The complete member
set must match the database's path/size/hash inventory. The source engine bundle
is separately bound to its blob and result attempt; the manifest is an archive
member. Neither is confused with the other.

Only positive numeric `time_directories/<time>/<field>` members mapped to their
exact recorded `cases/<case>/transient_aN/<time>/<field>` source are considered.
Each regular, singly linked local file must match original size/hash and contain
a native OpenFOAM field header. Processor paths, frames, bookkeeping, nested
uniform metadata, zero-time initialization and all unarchived files stay outside
the inventory. Symlinks and identity changes refuse verification. Allocated
bytes are measured as `st_blocks * 512`, separately from logical bytes. All
selected files and metadata are checked again before the native lock is released.

There is one sequential archive verification lane, a 15-minute whole-preview
deadline, at most eight archives and 20,000 members per archive. Temporary
verification downloads use private scratch and are cleaned up normally; job,
database and GCS objects are read-only. Nothing is decompressed into the job or
shared hydration cache. An abort, lost parent, refusal or error releases the
native lock. Output contains bounded error classes/codes, never raw provider
stderr or credential diagnostics.

The returned scope and inventory SHA-256 values bind exact database owners,
archive generations, mapped file bytes, inodes, timestamps and measured blocks.
They omit observation clocks and scratch paths so an unchanged second preview
has the same digests. Both success and refusal remain non-authorizing.
The recorded execution-stop signature is independently recomputed with the
same canonical hash used by settlement.

## Operator review and later activation

Only the current pilot ID is accepted by the CLI, database preflight and native
reader. Its eight current GCS archives do not establish the eligible file count
or byte total. The preview must measure both from verified local fields. A
three-attempt history still requires the bounded recovery check.

The earlier pilot `5754e2ff-fcfd-4e93-95df-f3346d90ddcb` remains
held. All eight units retained completion authority, so verification stopped
before GCS readback. Its earlier directory estimates of 4,501 MB of time files,
3,285 MB of uncovered processor files and 8.36 GB overall apply only to that
job. No eligible bytes were established. The first request for the current
pilot also stopped locally because the earlier operator allowed only the held
job. Neither disposition authorizes removal.

Review the returned per-file inventory and exact byte total. Exercise original
attempt/report readers and a fresh independent restore against the retained
GCS generations. A future apply path requires a separate reviewed change and
explicit authorization: exact file-reader/reference isolation, continuation and
admission fencing, fresh revalidation, interruption behavior and post-removal
original-reader proof must be established before deleting any file. This
read-only preview supplies no release token for that future operation.

For focused verification, select `types` and the `closed-job-database` case of
`closed-job-custody` in `progressive-report-archive`. The same journey runs in
`closed-progressive-retention` under `retention`. It covers both reader revisions
with migrated PostgreSQL and the local GCS transport fixture. It checks refusal
of the previous and arbitrary job IDs, completion and bounded recovery authority,
reader and mapper drift, a changed generation between metadata and download,
and corruption or missing members. Live bucket
performance, actual field-file allocation and operator reader observations
remain production-owner verification.
