# Current progressive model publication

This is a display check for the catalogue and public polar series. Admission,
credit, acquisition, donor selection, settlement, historical replay and the
fit policy refresh keep the full live requested-order proof. A failed
certificate never changes CFD, attempts, classifications or immutable fits.

## Coordinated delivery

Apply migration 0281 before 0282. Install both before updating readers.
0282 installs invalidation and certification on new selections, with no
scan or rewrite of existing models. Writers of the previous release picking
a new fit go through the same database trigger. The old reader still has
to use the original full proof. In particular a reader older than 0281
cannot enforce wall decisions. Retire that reader before applying wall
withdrawals. Do not remove the triggers under a running new reader.

Use the reviewed Node workspace on the hub to populate the existing
selection in pages. The migration alone leaves the cache cold. New readers
serve the genuine selected NeuralFoil prediction while its model lacks
proof. For continuous composite availability, warm before switching readers
and repeat after coordinated corrections. Never take the epoch from a
previous run. Compare it to the current campaign epoch.

```sh
cd packages/db
node --import tsx src/review-progressive-publications.ts --epoch="$EPOCH" --warm --limit=32 --pages=16
node --import tsx src/review-progressive-publications.ts --epoch="$EPOCH" --warm --limit=32 --pages=16 --after="$NEXT"
node --import tsx src/review-progressive-publications.ts --epoch="$EPOCH" --preview --limit=32
node --import tsx src/review-progressive-publications.ts --epoch="$EPOCH" --requeue="$REVIEW" --limit=32
```

Each JSON line records one completed transaction. Start without a cursor.
Continue a pass with its own last `next` prediction ID until null. A new
selection can appear behind a cursor. A new warm pass from the start skips
intact verdicts. Use `--refresh` in place of `--warm` to recheck selected
models even if already reviewed. Each page covers at most 64 models and 512
members, with an independent lock and statement budget. Warm and refresh
accept 1–64 pages per invocation. Resolve a busy or incompatible page
before advancing. An interrupted command may have committed the last page.
Recheck from the last confirmed cursor.

Review only after warming. The preview covers held, current, geometry-
compatible ready models with no lease and an ordinary generation scope.
Each refit decision is one page. Inspect its epoch, exact prediction and
model IDs, source versions, reasons and contributor counts. Repeat the
same limit and optional `--after` with that page's `review` SHA-256 to
enqueue exactly those fits. A changed page, lease or verdict stops the
transaction. Get a fresh preview after any ambiguous response. Do not
reuse a warm cursor for a refit pass. A pending policy refresh is already
scheduled. A gap requires separate review. Neither is reset here.

Refitting clears only the selected ready fit pointer and queues the normal
bounded fitter. Its prior model remains immutable. No solver retry, new
scientific credit or campaign activation is requested. Monitor held rows
and the ordinary fit backlog. A missing proof alone cannot enqueue work.
A member absent from contributors may have contributed a history or direct
observation. It must satisfy the same full exclusion contract as before.

## Consistency

The publication key combines the immutable model and a SHA-256 of the live
checker rendered with its witnesses. The insert trigger derives the policy,
verdict and dependencies itself. A future policy change requires a new
migration and recheck. Keep the rendering parity test. The public query
still verifies the live prediction, selected pointer and geometry receipt.

Revocation uses a reverse index on the exact dependencies. A transaction
changing a source holds shared row locks on its key slots while removing
affected certificates, even on a previously empty cache. Publication tries
the corresponding exclusive row locks without waiting, changes their
version, rechecks dependency identity and proves the predicate in fresh
statement snapshots. A busy proof stays absent. Slot collisions can defer
a check without revoking unrelated models. Only read-committed publications
can create a certificate. A concurrent repeatable-read writer with a stale
snapshot must fail serialization instead of missing a newly installed row.
PostgreSQL statement snapshots define visibility. A successful public
lookup never writes a proof or performs the archive traversal.
