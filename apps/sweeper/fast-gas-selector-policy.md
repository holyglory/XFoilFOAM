# Paused FAST gas selector review

The selector is off by default. It requires migration `0273_fast_gas_selector_pilot`,
a matching controller, and independent v1 capability on the OpenCFD 2606
numerics-2 gateway and its serving workers. Use the existing HUB operator
environment in `apps/sweeper`. Keep the campaign paused and the research
hold in force. Only an authorized operator may perform either approval.

## Review a list

Each plan can receive one immutable list of one to eight distinct units on
one registered solver. Use the same lowercase UUIDs, order and UTC expiry
with milliseconds throughout. The expiry must be within 24 hours.

```bash
scope=(
  --campaign-id "$CAMPAIGN_ID" --epoch-id "$EPOCH_ID"
  --generation-id "$GENERATION_ID" --plan-revision-id "$PLAN_REVISION_ID"
  --solver-id "$SOLVER_ID" --expires-at "$EXPIRES_AT"
  --unit-id "$FIRST_UNIT_ID" --unit-id "$SECOND_UNIT_ID"
)
node --import tsx src/fast-gas-selector-policy-cli.ts preview "${scope[@]}"
```

Check every entry of `result.review.units` against the requested target,
angle, source digest, original and execution recipes, speed and pass.
Only current, clean, unattempted Stage 2 nominations qualify. The original
air model, 288.15 K, 101325 Pa, 90 or 166 m/s, subsonic cohort, wall policy
and 84/52/40 blockMesh grid stay fixed. The two tip coordinates must match
exactly. A vertical segment connecting two different trailing-edge heights
also disqualifies a contour, in either traversal direction.

Keep the private receipt. Use its exact `result.reviewSha256` for approval.

```bash
node --import tsx src/fast-gas-selector-policy-cli.ts activate "${scope[@]}" --review-sha256 "$REVIEW_SHA256"
```

Check `result.enabled`. This reserves the units and requests the pool probe.
A separate exclusive window is required for claims and starts.

## Review the dedicated window

Wait for the registered worker to report a fresh drain and both capabilities.
Choose an absolute UTC deadline no later than the review expiry. The selector
window cannot include a wake or finite-edge tail digest.

```bash
window=(
  --solver "$SOLVER_ID" --until "$WINDOW_UNTIL"
  --policy paused-fast-pilot-only-v3 --gas-review-sha256 "$REVIEW_SHA256"
)
node --import tsx ../../packages/db/src/registered-short-work-only-cli.ts preview "${window[@]}"
```

Check the returned plan, registration, list and deadline. Enabling this
exact plan can dispatch real jobs immediately if all ordinary gates allow it.

```bash
node --import tsx ../../packages/db/src/registered-short-work-only-cli.ts enable "${window[@]}" --expect-sha256 "$PLAN_SHA256"
```

A claim spends its grant even if the case fails. The pilot allows a single
cold trajectory, at most 2300 iterations and 900 cumulative solver seconds.
Only a direct initial enthalpy refusal may select segmented-normal-20 before
solving. A positive point requires the native hold, numerical stamp, log,
final force segment and the signed selection digest matching the same current
archive. Rejected observations remain evidence.

## Withdraw unused grants

```bash
node --import tsx src/fast-gas-selector-policy-cli.ts disable "${scope[@]}" --review-sha256 "$REVIEW_SHA256"
node --import tsx ../../packages/db/src/registered-short-work-only-cli.ts status --solver "$SOLVER_ID"
```

Disable closes new claims and start authorizations. It does not recall a
previously issued authorization, erase evidence or permit a second list.
Reconcile an uncertain response against the original receipt, the
`progressive_fast_gas_selector_*` rows and the exact window. Exhaustion,
disable and expiry leave the worker exclusive until an operator explicitly
ends that window. Ending it can expose ordinary work and requires separate
authority. The campaign stays paused.
