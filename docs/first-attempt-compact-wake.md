# Reviewed first-attempt compact wake

This controller feature stays closed by default. Each fresh list needs separate
review on an eligible paused stage-two campaign. Migrations 0286 and 0287
create no work, policy, grant or window. This document grants no production or launch authority.
The parent/operator owns deployment, actual R105 runtime verification and live
approval. The stock worker and its engine request contract stay unchanged.

Each list contains 1–48 distinct physical polars, with one already nominated
0° point each. Inputs are exact standard air at 288.15 K and 101325 Pa, 30 m/s,
chord 0.5, 1 or 2 m, original finite-edge coordinates and the reviewed smooth
y+40 84/52/40 FAST grid. Only its mesher changes to
`blockmesh-cgrid-fast-wake-v1`. Existing source revisions remain immutable.
Every job is one cold, serial steady `simpleFoam` point within its original
900-second allowance and 1500 iterations, including the bounded native hold.

The operator must explicitly select `capacity`. It must be at least one and
no greater than the list size, current registered CPU capacity/budget and
registered promise capacity. The review pins it; no implicit capacity is used.
Unsettled claims, including claims awaiting a start, consume that capacity.
Registration, build or capability changes refuse the reviewed window. Parent
verification of the actual serving worker remains distinct from those logical
registration checks. No old paid credit or build-transition exception applies.

## Prepare a private scope

Use the existing authorized HUB environment and server-side credentials. Do not
put credentials in scope files, arguments, retained receipts or this repository.
Run the dedicated scripts from `apps/sweeper`. Set `umask 077` and retain outputs
in a private directory outside tracked source. Do not run these commands against
production without the parent's separate live authority.

Create a UTF-8 JSON scope file using current, exact IDs and an explicit capacity:

```json
{
  "campaignId": "CURRENT_CAMPAIGN_UUID",
  "epochId": "CURRENT_EPOCH_UUID",
  "generationId": "CURRENT_GENERATION_UUID",
  "planRevisionId": "CURRENT_PLAN_REVISION_UUID",
  "scopeSignature": "CURRENT_64_HEX_SCOPE_SIGNATURE",
  "solverId": "REGISTERED_SOLVER_UUID",
  "expiresAt": "ABSOLUTE_UTC_WITH_MILLISECONDS",
  "unitIds": ["CURRENT_NOMINATED_ZERO_DEGREE_UNIT_UUID"],
  "capacity": 1
}
```

The capitalized strings above describe required values; they are not executable
inputs. Use a future expiry within 24 hours and preserve it throughout review.
Do not derive IDs from rounded labels, study names or old results. Do not edit
the physical setup or use a different geometry to make a unit eligible.

The metadata preview refuses prior CFD work, attempts (including no-start),
charged time, results, raw attempts, recovery authority, claims, alternate
recipes or reusable evidence at the exact physical target and 0° across all
generations and campaigns. Closed history or debt at another angle remains
untouched and does not disqualify an independent fresh zero. No cross-angle
credit, budget or authority is borrowed. Any conflicting live lease, promise
or in-flight FAST/precise work anywhere on the polar still holds admission.
Stage-one predictions are prerequisites, not CFD attempt debt.
Missing or dirty nominations refuse; this tool does not repair or create them.
Use the existing separately reviewed planner maintenance if necessary, then
create a new preview. Never alter counters or delete history to qualify.

## Review and activate the exact list

```bash
node --import tsx src/first-wake-operator-cli.ts preview \
  --scope-file "$SCOPE_FILE" > "$PRIVATE_DIR/list-preview.json"
```

Independently review every ordered member's target, source snapshot/recipe,
nomination signature, derived recipe, 900-second allowance, worker registration,
build, capability signature, expiry and explicit capacity. Retain the complete
receipt. Take `result.reviewSha256` directly from that receipt; never hash
reprinted JSON. A preview is not authority and does not request solver work.

```bash
node --import tsx src/first-wake-operator-cli.ts activate \
  --scope-file "$SCOPE_FILE" --review-sha256 "$REVIEW_SHA256" \
  > "$PRIVATE_DIR/activation.json"
```

Activation rechecks the exact scope under admission/campaign/unit/page/worker
locks and compares the digest. It does not open a window or resume scheduling.
An exact replay may report `activated:false`. Each generation gets one root
list. Plain preview refuses a second root. Migration 0287 preserves the original
root and digest and allows at most one explicitly linked successor per review.
Each target, work item and unit can receive only one first-attempt grant.
Paid wake records and their acceptance rules stay separate.

## Review a disjoint follow-up in the same generation

After the previous list has been explicitly disabled, drained and closed, retain
its review hash and closure receipt. Confirm its final counts with the observer.
A disabled list without a closed window, expiry alone, an unresolved assignment,
a missing delivery or an unverified archive blocks a successor. Stop and reconcile
the original records if anything is missing. An uncredited terminal failure stays
uncredited. Unused grants, attempts, targets, work and time cannot be reassigned.

A failed, stopped case with **zero solved points** can settle only with one
signed `hard_solver` attempt, its version 2 diagnostic receipt, matching measured
time and charge, and a cancelled promise with no result. The HUB operator must
restore the complete generation-pinned remote report bundle from its configured
evidence bucket for review, activation and opening. It verifies every report
through the end of the archive and binds those identities into the predecessor
proof. For an earlier running report, it also accepts the exact status summary
produced by the database after settlement. It recreates that summary from the
authenticated original and checks every field. The terminal report still
requires the complete compact header. A change during review requires a fresh
preview. A compact header alone cannot establish failure. Missing, changed or
unreadable reports block the follow-up. Every solved point, including a rejected
one, still requires its original solver archive and delivery receipt.

Obtain separate approval for a new private scope file and new output directory.
Keep the same campaign, current epoch, generation, plan, scope signature and
registered worker identity, build and capabilities. Select 1–48 fresh nominated
targets and choose a new explicit capacity and expiry. Set `PREDECESSOR_SHA256`
to the immediately preceding **review** digest. Keep it separate from the
window digest and the new review digest.

```bash
node --import tsx src/first-wake-operator-cli.ts preview \
  --scope-file "$SCOPE_FILE" --predecessor-review-sha256 "$PREDECESSOR_SHA256" \
  > "$PRIVATE_DIR/list-preview.json"
```

Check every new member as for the initial list. Compare
`result.review.predecessor` with the exact previous review, window ID, plan
digest, disable and closure times, and claimed count. The proof digest binds the
settled outcomes and evidence to this review. Keep the entire receipt. Only after
independent review set `REVIEW_SHA256` to **this preview's** `result.reviewSha256`.

```bash
node --import tsx src/first-wake-operator-cli.ts activate \
  --scope-file "$SCOPE_FILE" --predecessor-review-sha256 "$PREDECESSOR_SHA256" \
  --review-sha256 "$REVIEW_SHA256" > "$PRIVATE_DIR/activation.json"
```

After closure a gateway-only heartbeat can retain the previous drain timestamp.
It must be at or after disable, with fresh idle telemetry and no open work.
An active probe must report a positive drain matching the current sample.
Activation requests no job.
Wait for the registered worker's fresh positive wake probe and measured drain,
then follow the separate opening, observation, withdrawal and closure steps below
using only the **new** review hash and its own window. Each opening rechecks
the previous receipt. A conflicting active FAST authorization on this worker
blocks a follow-up until resolved by its own operator. Never select a predecessor
automatically, skip a closed list or use an earlier digest to work around a
refusal. Replaying a matching activation only reports its existing state.
It cannot restore disabled authority.

## Separately review and open the paused window

Keep the campaign paused. Require a current authenticated heartbeat, fresh
positive serving-worker wake readiness, an idle drained worker and no prior
unended window, outstanding promise or unstopped assignment.

```bash
node --import tsx src/first-wake-operator-cli.ts preview-open \
  --scope-file "$SCOPE_FILE" --review-sha256 "$REVIEW_SHA256" \
  > "$PRIVATE_DIR/window-preview.json"
```

Review the exact plan and capacity, and retain `result.planSha256` as
`WINDOW_SHA256`. Only a separate approved opening may spend this digest:

```bash
node --import tsx src/first-wake-operator-cli.ts open \
  --scope-file "$SCOPE_FILE" --review-sha256 "$REVIEW_SHA256" \
  --window-sha256 "$WINDOW_SHA256" > "$PRIVATE_DIR/window-open.json"
```

Retain `result.id` as `WINDOW_ID`. Opening rechecks every clean nomination and
is single-use even after explicit closure. The existing registered worker's
controller uses its unchanged dedicated-window protocol. Its admission and
start still require current measured serving-pool readiness. A wrong worker,
build, scope, token, recipe or window refuses. A miss cannot fall through to an
ordinary, paid, compressible or precise job. A first-attempt grant cannot become
an automatic ordinary retry after a failure or after closing this window.

## Observe without mutation

Use the separate observer; never use the operator or a launch test as a monitor:

```bash
node --import tsx src/first-wake-observer-cli.ts \
  --solver-id "$SOLVER_ID" --review-sha256 "$REVIEW_SHA256" \
  > "$PRIVATE_DIR/observation.json"
```

It uses a database connection with read-only transactions and has no scheduler,
retry or activation path. It records exact member/recipe/attempt/window IDs,
signed assignment and stop signatures, charged seconds, stored evidence IDs,
the immutable binding and the actual `fastRansCreditSql` verdict. An observation
is not permission or an independent physical accuracy certificate. Keep all
failures, cancellations, omitted starts and their costs in the denominator.

The observer checks the unchanged HUB role, then reads the database HUB setting
and immutable review in one read-only REPEATABLE READ snapshot. Its connection
keeps `default_transaction_read_only=on`; writer/operator guards retain their locks.
Invalid arguments exit 2. Other refusals exit 1 with a fixed role, configuration,
database, absent-review or invalid-evidence category on stderr; failed reads never
become an empty observation. Check the named prerequisite without changing grants
or credentials. Exception details, SQL, connection URLs and argument values are
never included in these diagnostics.

Only the existing signed report ingestion, complete verified current archives,
native 200-sample force/log hold, physical stop, settlement and final publication
proof can earn CFD credit. No synthetic evidence or accepted flag is inserted
by these scripts. Rejected evidence stays retained and excluded from credit.
Missing or changed archives/guards/signatures stay uncredited.

## Withdraw and close

```bash
node --import tsx src/first-wake-operator-cli.ts disable \
  --scope-file "$SCOPE_FILE" --review-sha256 "$REVIEW_SHA256" \
  > "$PRIVATE_DIR/disable.json"
```

Disable closes unused authority and new starts. It does not erase an issued
token or its obligations to stop, report, archive and settle. Observe until all
issued attempts are terminal and deliveries/start obligations are closed. Follow
the existing authorized worker pause/drain procedure; require a fresh
authenticated disabled-worker sample after disable with the exact wake probe,
zero execution occupancy and no active promises or unfinished deliveries.

```bash
node --import tsx src/first-wake-operator-cli.ts close \
  --scope-file "$SCOPE_FILE" --review-sha256 "$REVIEW_SHA256" \
  --window-id "$WINDOW_ID" > "$PRIVATE_DIR/closure.json"
```

Until explicit closure, even an expired/disabled window continues to fence its
worker. Closure cannot activate another list, resume a campaign or change a
precise/running scheduler. Any subsequent live work needs its own authority.

After interruption or an unconfirmed mutation, retain the original arguments
and receipts and reconcile the exact review, grants, claims, disables and
window. Do not assume rollback or regenerate a list to bypass a refusal. Preview
or opening refusal requires a fresh inspection of the changed fact; it never
justifies editing immutable proof, weakening acceptance or changing the engine.
