# Retiring cancelled work with historical custody aliases

`scripts/deploy/retire-cancelled-delivered-hz.py --include-historical-aliases`
is a manual opt-in for cancelled, ingested HZ and hub jobs whose attempts all
failed and are invalid for polars. It removes only the local execution workspace.
Historical custody, registered archives, attempts, cloud objects, and the
submission acceptance/cancellation records remain intact. Ordinary retirement,
diagnostic, historical-only, and quarantine operations keep their existing paths.

The operator supplies exact `[job UUID, assignment signature]` pairs as JSON.
Preview performs read-only database snapshots and reads cloud/local evidence;
it creates no publication lock or retirement journal:

```sh
python3 scripts/deploy/retire-cancelled-delivered-hz.py \
  --include-historical-aliases < aliases.pairs.json
```

For every eligible job the output's `ok` entry contains its plan hash, allocated
bytes, and file count. Review those results and create `aliases.reviewed.json`
containing only the corresponding `[job UUID, assignment signature, plan hash]`
triples. Use the preview's final `sha` value as `PREVIEW_SHA` below:

```sh
python3 scripts/deploy/retire-cancelled-delivered-hz.py \
  --include-historical-aliases --discard PREVIEW_SHA < aliases.reviewed.json
```

Both invocations repeat the complete proof. Completed-case, remote-receipt,
distinct-attempt, worker-receipt, and upload counts must form an exact
bijection. Every present historical row is exhaustively enumerated and
must match exactly one registered upload on the same job, signed point, solver,
source instance, promise, object generation, CRC32C, compression level,
stored/tar/manifest hashes and sizes, member count, bucket, and object key.
Its finite verification timestamp may be earlier than or equal to the bound
upload's finite verification timestamp; the timestamp ordering only permits
separate verification events and never replaces the live generation check.
The historical sequence may equal or precede the registered sequence.
Historical custody may cover every point or a nonempty subset. Any remaining
points must pass the ordinary registered archive proof, and the completed-case
count still has to cover every point exactly once. An unmatched historical row,
duplicate point, missing point, or unexplained local archive blocks the job.
HZ registration and upstream identity must match the signed assignment.
Children, media, active claims, quarantine, conflicts, missing custody, and
changed ownership block the operation.

Worker-side historical aliases have one additional exact class. Every linked
`remote_asset_references` row must be an uncached `evidence_artifact` reference
for the matching local engine bundle and attempt, with `application/zstd`, the
signed result and artifact IDs, the actual SHA/byte size, and exactly the
metadata keys `bucket`, `crc32c`, `source`, `authMode`, `objectKey`,
`generation`, `hubBaseUrl`, `brokeredUploadId`, and `registeredSolverId`.
`hubBaseUrl` must end at the exact `/api/sync/v1` path. Its download URL must be
the exact `hubBaseUrl/evidence-uploads/<brokeredUploadId>/download` URL produced
from that origin, with no second sync prefix, subpath, query, fragment,
credential, or origin change. The row's download URL and metadata are checked
against the signed receipt and the fresh GCS generation read; duplicate or
path-only aliases reject the job.
References found through a shared result ID may be retained only when they are
outside the selected job directory and independently bound to a different
terminal job, attempt, engine bundle, and signed archive receipt. The complete
external reference set is included in the repeat snapshot and final row locks;
an alias into the selected directory or an incomplete sibling binding keeps
the job held.
The worker promise must be expired with its expiry timestamp settled. A pending
archive reclaim is eligible only after this complete proof and the final locked
postproof; its acknowledgement is atomic with the worker retirement record, and
the reference rows are never removed or edited.

Alongside the usual completed native-reclaim ACK directories, exactly one to
three evidence folders may retain `engine_evidence.tar.zst`,
`evidence_manifest.json`, `openfoam`, and `time_directories`. Each archive streams
to EOF through the existing pinned verifier; every bundled and unpacked member
must authenticate, and cloud generation metadata must match. Unknown outputs,
extra archives, links in raw evidence, missing members, and corrupt/truncated
archives keep the job. A pre-existing `.publication.lock` also blocks this mode.

Cloud reads and byte hashing run outside database transactions. Native locks
protect the workspace during verification. Apply then rechecks both databases
under the existing referenced-key and NOWAIT barriers, with a five-second final
gate. It rechecks file identities and removes only the prepared list of paths.
The worker's deadline also fits inside the hub's remaining grant, charging the
entire authorization round trip against that window; expiry blocks removal.
The worker records the exact removal before its journal is acknowledged.

A `held` entry identifies a proof gap; it is not permission to retry through an
orphan/conflict path or weaken a guard. Interrupted or uncertain removal keeps
its journal/stage/publication fence for separate inspection, and this mode
refuses to reinterpret those survivors as a fresh proof. No cleanup or cloud
operation is scheduled automatically by this extension.
