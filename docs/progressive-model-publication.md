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

## Crossed wall backstop (0284)

Deploy the database change before the matching readers and writers. Drain
older publication and fitter code during the cutover. Rolling a reader
back below 0284 loses the point and history guards. Keep the negative
evidence and the triggers installed. No campaign, retry or scheduling
authority is created by this change.

`result_wall_withdrawals` remains the original signed review inventory.
`result_wall_holds` records its exact attempts and independently identified
siblings. A sibling requires the same airfoil UUID and all three mesh
artifacts at the exact OpenFOAM paths in one verified archive belonging
to that attempt. Every SHA-256 and byte count must agree. Neither a shared
result ID nor a similar filename proves that identity. Matching uses the
verified logical members across storage generations. A later supersession
or removed link cannot lift the hold. Stored classifications, attempted
work, selections and histories remain available as historical evidence.

The migration checks the old and new rendered policy hashes and removes
affected publication certificates through the 0282 dependency index. The
new reader explicitly accepts surviving 0282 proofs only for this exact
upgrade. A refresh issues current proofs. When a hold appears, a prior
model with an exclusion-only input may pass a fresh check. An affected
contributor, usable observation or history cannot. An absent certificate
serves the real prior until checked.

For one **known current prediction ID**, use the configured hub sweeper
container with its normal engine and archive readers. Start with warm.
An allowed verdict needs no fit. For a held verdict inspect the preview
IDs, source version, evidence counts and review digest before applying.

```sh
cd apps/sweeper
node --import tsx src/refit-reviewed-wall.ts --epoch="$EPOCH" --prediction="$PREDICTION" --warm
node --import tsx src/refit-reviewed-wall.ts --epoch="$EPOCH" --prediction="$PREDICTION" --preview
node --import tsx src/refit-reviewed-wall.ts --epoch="$EPOCH" --prediction="$PREDICTION" --apply="$REVIEW"
```

Only an unleased ready selection with a failed current certificate,
a crossed-wall input and a matching full live review can be requeued.
The exact source version must still be pending and unclaimed after
requeue. The normal enabled hub fitter uses one 180-second lease, its
existing 120-second request timeout, current campaign scope and real
history revalidation. A concurrent claimant retains its lease. Failed
attempts consume the ordinary bounded fit allowance. A pending, leased
or exhausted item cannot be reset with this command.

Count only `verified: true` as a confirmed replacement. This requires a
different immutable model selected on the same prediction and source
version, live geometry and publication proof, and retention of every
held member as an exclusion. The fit may have no CFD contributors.
Neither a stored fit nor a successful review grants solver credit.
After interruption check the exact prediction, fit lease and current
certificate before deciding on any further operation.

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
