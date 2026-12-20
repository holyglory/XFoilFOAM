# Private raw interrupted-output custody

`scripts/deploy/raw_interrupted_forensic.py` is an operator library, without a
CLI, source-discovery endpoint, database writer, automation or cleanup operation.
It preserves original bytes in a separately named `.raw-forensic.tar` outer
envelope. It does not produce a canonical solver archive or migration 0263
package. Neither the envelope nor its receipt authorizes results, claims,
registration, acceptance, publication or deletion.

The operator must review the complete source and authenticated binding before
first use. There are no incident IDs, default scopes, hosts, aliases or accounts.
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
owned `meshes/<mesh-id>` roots. No published sibling case is included. The source
directory's basename must equal the exact engine job UUID. Only selected case
and mesh trees are read; links cannot add directories to the scope.

Every operation requires `authority(scope)`, a trusted Python context manager
which yields a zero-argument `recheck()` returning exactly `True`. Before doing
so, the driver must authenticate the registered source, immutable signed
assignment and ordered units, engine source/namespace, signed exact stop,
unpublished ownership and absence of live producers. It must hold the existing
DB/assignment and native execution/publication locks, exclude mounts/other
owners and server configuration/credentials from the complete selected source,
and prove the exact mesh dependency closure. Recheck repeats the same binding
and stopped-namespace checks. Nested verification reuses these held locks.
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

The driver still owns real source authentication, locking and account checks;
this library supplies none of that live authority. Its tests use only synthetic
trees and a fake private bucket. Real source verification, cloud use, any DB
acknowledgement and any later retirement require separate owner review. Keep
source custody until that separate workflow proves it can safely release it.
