# Registered worker original media custody

Original worker media and the hub's scaled presentation media may have different
hashes. This storage-only path retains the worker's actual bytes and immutable
source identity separately from public `result_media` and its storage bindings.

Apply migration `0262_registered_worker_original_media` on the hub before using
the API. It adds one immutable sync metadata table; it does not backfill data.
Objects use the existing hub evidence bucket and credentials, under
`worker-original-media/v1/sha256/<first-two-digest-characters>/<sha256>`.
Uploads use `ifGenerationMatch: 0`, private cache metadata, and full SHA-256/size
readback from the exact decimal Google generation. No cloud credentials are
needed on the worker.

The source document binds registered worker/instance, promise, assignment,
execution, report sequence/signature, point signature, original result/attempt,
media UUID, original path, case/AoA, MIME type, SHA-256 and size. The hub requires
the original signed report and retained point receipt, a closed execution with
no running attempt or ingest owner, and that exact assignment in the current
epoch and current plan of a retained ordinary campaign. Missing owners,
benchmark-only generations, cancelled/archived campaigns, obsolete epochs,
conflicting source metadata and lost acknowledged generations fail closed.
This follows the registered-worker and closed-promise boundaries in
`security-assumptions.md`.

## Worker calls

The exported functions in `apps/sweeper/src/original-media-custody-client.ts` are:

- `putWorkerOriginalMediaCustody(db, mediaRoot, executionId, mediaId)` reads the
  exact existing media row and its acknowledged point receipt, verifies the
  local file, transfers it, and returns a custody receipt. `mediaRoot` is the
  existing mounted data root containing `jobs/`; paths inside that root may not
  traverse symlinks. The registered worker's configured upstream and token are
  resolved server-side by the existing archive-owner protocol.
- `verifyWorkerOriginalMediaCustody(db, receipt)` creates a new random challenge,
  asks the hub to fully read the originally recorded generation, and checks the
  returned source, generation, content, challenge and fresh timestamp. The local
  row is rechecked before accepting the proof. The file itself is not needed for
  this cloud verification.

`apps/sweeper/src/original-media-custody-cli.ts` accepts one bounded private stdin
JSON request and outputs one JSON receipt. Its operations are:

```json
{"operation":"put","mediaRoot":"/existing/mounted/data/root","executionId":"EXACT_JOB_UUID","mediaId":"EXACT_MEDIA_UUID"}
```

```json
{"operation":"verify","receipt":{"version":1,"sourceSha256":"...","source":{},"object":{}}}
```

The second request must contain the complete prior receipt. Run using the
existing worker Node environment, for example
`node --import tsx apps/sweeper/src/original-media-custody-cli.ts` from its source
checkout. Keep receipts private: they contain original paths and cloud object
identities. The CLI sanitizes failures and does not print tokens or transport
errors. The CLI calls are per-media; the caller owns bounded job selection and progress.

Automatic retirement discovers small PNG acknowledgements in groups of at most
four, reduced for long source metadata. A missing collection route on an older
hub selects the existing single-source calls for the rest of that turn. Other
failures do not select a fallback. Replay uses its complete prior immutable
receipts directly. Both paths still challenge every original through the existing
per-object verifier, with unchanged source/object/generation, challenge and
freshness checks. The complete-roster barrier, two small-image read lanes,
exclusive large-image/video reads and serialized eight-file/1-GiB upload budget
are unchanged. Receipt discovery never substitutes for a fresh readback.

When a turn already discovers the complete roster before transfer (read-only
proof or the existing explicit small-PNG turn), metadata lookups group by the
complete signed-point binding before using the same four-item route. Original
input order is restored before uploads and fresh challenges; ordinary bounded
transfer turns keep their existing traversal. Uploads and fresh verification
load their source and authenticated transport owner together, then independently
reload the source after I/O. The late single-receipt authority check remains.

## Hub API and restoration

All endpoints use the existing registered remote-solver authentication and
`evidence_artifacts` push/fetch permissions:

- `PUT /api/sync/v1/progressive-executions/:executionId/original-media/:mediaId`
  accepts `application/octet-stream`, an exact `Content-Length`, and the
  `x-original-media-source` header containing canonical base64url UTF-8 JSON of
  `OriginalMediaSource`. One file is limited to 1 GiB. Upload staging requires
  its size plus 2 GiB free space. Body transfer and cloud readback each have a
  ten-minute ceiling. A conflicting existing receipt cannot be retargeted, and
  a missing recorded generation is never silently recreated.
- `POST .../:mediaId/upload/receipt` is the worker acknowledgement read. It
  uses push permission, requires the full canonical `x-original-media-source`
  header and exactly `{sourceSha256}`, and returns only the matching immutable
  receipt. It creates no object, returns no file data and refuses a missing
  receipt, mismatched source or mismatched source digest.
- `POST .../original-media/upload/receipts` discovers at most four exact sources
  for one execution through the same push authentication. Its strict body is
  `{sources:[{source,sourceSha256}]}`. Ordered items bind `sourceSha256` to either
  a `status:200` immutable `receipt`, or `status:409|503` without a receipt.
  Request and response bodies remain capped at 16 KiB. Only sources with the
  identical complete signed-point binding share current owner/report validation;
  every distinct point retains its own checks and locks. This operation neither
  returns original file bytes nor supplies fresh object proof. A mixed failure cannot authorize
  retirement. Only the normal create-only upload may adjudicate a 409.
- `POST .../:mediaId/upload/verify` is the worker's fresh proof call. It uses
  push permission, requires the full canonical source header and exactly
  `{sourceSha256,generation,challengeId}`, and returns the receipt plus the
  supplied challenge. The prior generation, exact source and signed report are
  checked before a full fresh generation-pinned cloud read on every call. The
  immutable stored receipt is not rewritten and no file data is returned.
- `POST .../:mediaId/verify` accepts exactly
  `{sourceSha256,generation,challengeId}` under fetch permission for existing
  fetch-side callers. It performs the same full fresh generation-pinned read;
  the worker uses `/upload/verify` instead when HZ has push permission only.
- `GET .../:mediaId` restores the verified original bytes. It resolves the
  source from the immutable hub binding and fully verifies a private staging
  file before sending it. The original source header, SHA-256 and generation
  accompany the download. It needs no local worker job, media row or file; the
  retained hub assignment and current registered worker must still qualify.
- `GET .../:mediaId/receipt` reads the existing immutable acknowledgement for
  the exact authenticated worker under fetch permission. It creates no object
  and supplies no fresh cloud proof; fetch-side retirement follows it with a
  new `/verify` challenge. The registered worker's read and crash-recovery
  paths use `/upload/receipt` and `/upload/verify`, so an HZ with
  `canPush=true` and `canFetch=false` still has the authenticated push contract
  without enabling downloads.

The custody API and its CLI only copy, verify and restore originals. A custody
receipt alone does not authorize cleanup. Retirement must cover every original
media row in its exact job inventory and obtain fresh proofs before any deletion.
The TypeScript
`retireClosedWorkerJob` consumer now performs those reads, matches raw native
media paths and scientific point identities, and sends the native peer the
exact `{receipt,challengeId,readback}` records. Scaled assets cannot replace raw
originals. It retains EP's failed-job re-verification path and requires accepted
selected local points for completed jobs, all science acknowledgements and
archive reclaims, released checkpoints, stable source rows and fresh hub
authority. Older manual ordinary receipts stay manual; their fresh proof and
native owner enter the separate retirement intent. Recovery pins the same media
sources/generations and challenges them again. Preview creates no retirement
intent or cloud copy. Missing acknowledgements, provisional points or changed
owners retain the originals.

Ordinary jobs whose registered rows select scaled renditions use two inventories.
The exact native replay and its saved plan/scientific/media aggregates supply the
unregistered native file hashes; hashes are not guessed from a rendition or
required to appear individually in legacy JSON. Each such original gets a
distinct aggregate-bound private artifact UUID and its own immutable custody
receipt and fresh challenge. No native `result_media` rows are invented, and no
registered UUID, storage key, selected bytes or existing GCS generation is
repointed. Mixed raw and selected rosters use the same path.

The private `ordinary-native-selected-media-v1` retirement packet carries native
and selected receipts separately, plus the exhaustive registered selected-row
inventory. The native peer requires all signed originals and every registered
selected rendition, verifies each file's own SHA/size/CRC and pinned object, and
includes both sets in its physical plan. Old helpers reject this distinct kind.
Both sets use the existing eight-file/1-GiB preparation turn by default. The
narrow ordinary dual-media path may use at most eight consecutive serial waves
when every missing native source is `image/png` and at most 256 KiB: 64 files and
16 MiB total in one invocation. Selected renditions, videos, larger images and
mixed native rosters keep the eight-file/1-GiB bound. The unregistered native
original roster is preflighted before transfer. Durable retirement authority pins
both receipt sets. Recovery only reads and freshly challenges those same sources
and generations; it cannot create missing custody or substitute another scale.
Missing native files, changed aggregate/owner/epoch, unknown paths, conflicting
refs or an unspent checkpoint continue to hold the job.

Completed RANS retirement additionally requires the exact selected result and
attempt IDs to belong to this execution and case, typed accepted/converged
flags, `openfoam.rans`, steady non-stalled output, and no solver error. Any
`needs_urans`, rejected, superseded or mismatched classification retains the
job. Classification rows and the acceptance fields are fenced along with the
existing ownership/checkpoint protections. RANS needs the same matched current
media, immutable archive acknowledgements, original-media receipts and fresh
generation-pinned readbacks as completed URANS. Job status alone grants nothing.

The native reader checks the original completed plan, restored RANS manifest,
steady solver path and exact boolean engine flags before planning removal.
Ordinary RANS proofs retain their existing format without a URANS regime tag;
no signed report, point, manifest or old receipt is rewritten. Conflicting
signed regime/method, convergence, selected identity or original-media metadata
remain blocked and require a separate evidence-resolution decision. Preview
still performs no local removal or upload. Failed RANS and provisional output
do not enter this extension.

The existing `retire-worker-job.ts --preview/--apply/--recover/--release` CLI
automatically uses this consumer; it needs no media paths, tokens or proof
overrides. The parent owns deployment, real Google/HZ validation and any bulk
transfer. `docs/worker-original-media-retirement-preflight.sql` is a proposed
exact-job read-only diagnostic for the parent; it does not prove remote custody.

Successful ordinary URANS retirement also recognizes one narrowly proven
foamToVTK export below its authenticated `transient_aN/VTK`. The complete tree
must contain exactly the series, one time-index VTM, its internal VTU, its
boundary VTM, and the airfoil/inlet/outlet VTP files. The internal VTU and series
must match the independently restored `vtk_window` members byte for byte.
Both indexes must name those exact files and repeat the same one of the two
observed patch orders: airfoil/inlet/outlet or inlet/outlet/airfoil. The internal
dataset must remain first. Other permutations and disagreement between the
indexes hold the case; every named patch still requires exact mesh topology.
Patch XML must agree on case time/index, contain valid finite arrays, and match
the points and polygon topology of all five authenticated static polyMesh
inputs. Every exported field must have a nonempty authenticated member at that
same exact saved time. The authenticated `uniform/time` dictionary independently
binds its time and index; the exact time must lie inside the retained window.
Settled URANS (`unsteady: false`) uses this same proof.
The saved value must be the exact `.18g` spelling of its finite double, and
the directory/header name must be its `.12g`, `.15g`, `.16g` or `.17g` spelling.
Series time must independently be the double's `.8g` or `.12g` value. XML TimeValue must
match that same saved double at its declared Float32/Float64 precision, and
collection comments must match `.6g`. There is no numeric tolerance.
Mesh neighbour lists may contain only the interior entries, or exactly one entry
per face with a nonnegative interior prefix and a complete `-1` boundary suffix.
The first boundary face must match all contiguous authenticated patch ranges;
owners must cover every face with valid cell labels. Interior sentinels, other
negative labels, mismatched counts, gaps, overlaps and incomplete suffixes hold.

Only those two unused indexes and three redundant boundary conversions become
derived scratch; the native fields and mesh remain backed by their unchanged
canonical bundle. The seven live path/size/SHA identities enter the physical
retirement plan, and v2 journals seal file content as well as inode metadata for
live and detached rechecks. Existing jobs and legacy journals retain v1 behavior;
old readers refuse v2 before removing anything. No manifest, media pointer,
archive generation, schema or permission changes.

Declarations, entities, processing instructions, extra XML comments and CDATA
are rejected before XML parsing; the parser also bounds depth and node count.
The data-only mesh/time reader does not evaluate OpenFOAM directives. The current
proof accepts ASCII mesh/time dictionaries and ASCII or uncompressed inline
base64 VTK arrays. Multiple transient frames, moving mesh, unknown fields, unsupported
encodings, missing/excluded inputs, mismatched identities or any extra export
file hold the job. Partial and legacy retirement gain no new authority.

Projected production inventories and XML prefixes alone do not prove these
conditions. If an actual export cannot satisfy them, preserve it. A possible
follow-up is separate immutable custody of the five noncanonical files, with
individual exact hashes/sizes, attempt/manifest ownership, pinned object
generations and fresh independent restore, without rewriting the canonical
evidence or calling a boundary conversion an original field.

### Completed marched RANS

The ordinary accepted RANS path verifies the base case shared by the angles.
It binds zone files to the case's own `constant/polyMesh` or its exact linked
mesh recipe. A `log.ransHold.<uuid>` and `system/ransHold/<uuid>/request.json`
must occur together in the same authenticated archive. Repeated copies must
agree. The native inventory checks the paths, sizes and hashes of these files
and their archived control dictionaries when sealing the job.

Each angle must add one internal VTU to the unchanged preceding frames. The
final series and all internal volumes must match their archived bytes. All
angles must bind the same static mesh. The normal full archive restore also
extracts each angle's exact `uniform/time` dictionary, bounded to 8 KiB. These
temporary bytes travel only to the native verifier, keyed by upload ID. They
leave the durable restore receipt unchanged. Each dictionary must match its
own manifest, saved iteration, frame index and series entry, even after the
ordinary cleanup removed earlier local copies. Any surviving field used by
the proof must match its own saved angle.

For each frame the two VTM indexes and three boundary VTPs use the derived
export checks above. These checks authenticate the index relationships,
time, mesh topology, finite arrays and same-time source field membership.
The canonical archive contains the native fields and internal VTU. It does
not contain a separate byte copy of the boundary conversion. Every live
export's exact bytes enter the v2 seal for the apply and recovery checks.
Missing proof, conflicting identities and extra exports hold the job.

## Focused validation

Explicit legacy closed-RANS adoption may inventory an unbundled selected
`default_v1_zoom2/v8` PNG only when the authoritative current DB keep-set pins
its unique media id, field, exact path, SHA/size and original signed attempt.
That read-only inventory grants no removal authority. Preview and apply require
every selected row's independent immutable receipt and fresh generation-pinned
cloud challenge, alongside all original receipts and scientific archive restores.
The native verifier derives the required selected roster independently from the
DB keep-set, so omitting or swapping a selected id/field or owner stays held.
A conflicting member at the same archive path cannot use this exception;
unknown files and other unbundled scale versions remain held. Manifests and
archive membership are never rewritten. Recovery uses the same pinned objects,
and the existing job, inspection and bounded transfer limits still apply.

This reader runs in the deployed `sweeper` container: `docker/Dockerfile.node`
copies `legacy_closed_rans.py` into `/app/src/airfoilfoam`, and `RetentionFiles`
starts `/opt/airfoilfoam-retention/bin/python` there. This path requires that
updated sweeper image; it does not require restarting the OpenFOAM `worker`.
An older reader continues to refuse unbundled selected media.

The governed `original-media-custody` graph uses a disposable PostgreSQL database,
the actual API over loopback HTTP, actual source/restore files and the real
worker client. It replaces only Google transport with a local fixture that
requires create-only uploads and exact generations above JavaScript's safe
integer range. It verifies all eight original images separately from public
scaled rows, strict replays, fresh challenges, restoration after source-file
removal, source/owner/epoch rejection, corrupt or truncated cloud reads and
lost-generation refusal. Its worker-client journey also runs with the hub role,
push permission enabled and fetch permission disabled, proving the worker's
receipt and verification calls use only the authenticated upload contract while
legacy receipt, verification and download calls remain forbidden. These checks
do not prove access to a live bucket or the real HZ deployment. The retirement
consumer is exercised with PostgreSQL,
the registered HTTP API and the native original-media verifier; the science
peer is isolated in that consumer fixture. The graph also runs EP's three
archive/re-verification integration cases and the native worker-retirement
cases, including accepted RANS preview/apply/recovery and rejection of untyped,
non-converged, stalled, unsteady, stale or mismatched RANS evidence. The consumer
fixture covers both RANS and URANS through the same PostgreSQL, HTTP and storage
boundary. No live cleanup is performed.

Retirement failure logs carry a compact `diagnostic` with a fixed phase and
class, optionally a bounded HTTP status, SQLSTATE and metadata-admission replay
count/wait. Phases distinguish source, receipt, upload, fresh verification,
checkpoint, archive replay, local ownership, authorization and native execution.
No error message, cause, query, path, source identity, URL or credential enters
this diagnostic. Manual CLI failures use fixed reason text; automatic logs keep
their existing retry bucket. The `workerRetirementRetry` document, intervals,
successful transfer counters and all custody/removal gates remain unchanged.
Batch receipt failures distinguish the actual `httpStatus` from an individual
`itemStatus`: `receipt-item-held`, HTTP 200 and item 503 can explain a hold even
when every observed HTTP response succeeded. No item failure is retried or
accepted as partial proof.

Both registered and native-original fresh verification use the same existing
read-only POST admission helper. Only the exact `sync_capacity_busy` response
with consistent bounded `Retry-After`, byte length and JSON metadata can replay
before admission. The existing eight-replay/30-second wait cap, same serialized
challenge/source/generation and same absolute signal remain authoritative. A
generic or post-admission 503, lost transport, authentication failure, changed
source or malformed proof stays held. PUT is always single-shot. A late 503
cannot be reclassified as pre-admission from its timing or status alone.
The Hub app logger emits `original_media_verify_failed` or
`original_media_receipt_failed` with only a fixed stage
(`receipt`, `source-prepare`, `cloud-readback`, `pool-acquire`, `owner-recheck`, `response`), a
fixed failure class and the existing allowlisted SQLSTATE/HTTP codes. It uses
the app logger rather than a request child logger. The public 409/503 response
and generic error body remain unchanged; this diagnostic grants no retry or
cleanup authority.
The eight-second owner recheck budget starts before pool acquisition and
includes ordinary retry delays. A pool wait that consumes it is labelled
`pool-acquire/timeout`. Each lock wait is capped at two seconds. Only the
original PostgreSQL lock timeout or deadlock error returned after rollback
can retry a pre-action check. Every attempt starts a new transaction, locks
the current epoch and campaign, checks the complete owner and repins the
signed report. A failed check evicts the shared proof. The in-flight request
can still recheck its frozen proof without another archive or Google read.

After three consecutive rolled-back `55P03` errors on the campaign lock
alone, a receipt or verification request with time left may pause once for
4.5–5 seconds outside the pool and try the affected point one last time.
Only that scheduled pause adds time, giving the group at most 13 seconds
including pool waits. Timer overruns consume the remaining budget. All
groups in a collection share the single pause. The request keeps its
admission slot and cancellation signal. No HTTP call, challenge, cloud
operation or write is replayed. PUT and restore receive no extra attempt.

Source preparation and Google reads precede the owner transaction and can
make total HTTP elapsed time longer. HZ's separate per-job advisory retention
lease spans the operation. Native detach remains separate from cloud reads.
