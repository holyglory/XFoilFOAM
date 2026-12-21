# Reviewed steady FAST wake retries

Use the one-shot HUB command from `apps/sweeper`. Keep the research campaign
paused pending separate approval. This command never resumes a campaign,
submits a job, or publishes evidence. Changing a policy clears the affected
FAST readiness lists and wakes the ordinary planner. On a running campaign
that can make a retry eligible immediately.

## Before review

- Verify migration `0271_fast_wake_pilot`, the matching DB policy and claim
  code, and the registered worker's support for `blockmesh-cgrid-fast-wake-v1`.
  Mesh recovery v3 and solver budget v2 alone also exist on older engines.
  An ordinary Node deployment leaves the OpenFOAM worker unchanged.
- Use the existing HUB environment and database. Preview and activation need
  the configured `AIRFOILFOAM_EVIDENCE_BUCKET` and the existing archive reader
  identity. No credentials, report bytes, or alternate stores go on the command line.
- Select one to eight distinct failed units from the same current FAST
  campaign, epoch, generation, plan revision and registered solver. The DB
  checks the signed cold steady failure, physical stop, finite trailing edge,
  remaining ordinary budget, ownership and current eligibility. A selected
  retry changes only the mesher for that attempt. It stays steady
  `simpleFoam` with no transient fallback. Successful angles, original
  attempts, precise recipes and acceptance gates stay intact.

## Preview

Use lowercase UUIDs. Repeat `--unit-id` once per unit in the intended review
order. Use the same absolute UTC expiry with milliseconds throughout, for
example `2026-12-21T02:00:00.000Z`. The database requires an expiry in the
future within 24 hours for a new grant.

```bash
scope=(
  --campaign-id "$CAMPAIGN_ID" --epoch-id "$EPOCH_ID"
  --generation-id "$GENERATION_ID" --plan-revision-id "$PLAN_REVISION_ID"
  --solver-id "$SOLVER_ID" --expires-at "$EXPIRES_AT"
  --unit-id "$FIRST_FAILED_UNIT_ID" --unit-id "$SECOND_FAILED_UNIT_ID"
)
node --import tsx src/fast-wake-policy-cli.ts preview "${scope[@]}"
```

Inspect `result.review.scope`, the mesher, and every ordered unit's target,
angle, parent, history digest, recipe and remaining seconds. Retain the
private JSON receipt. Only after independent review use the exact
`result.reviewSha256` as `REVIEW_SHA256`. Never compute it from reprinted JSON.

## Activate

```bash
node --import tsx src/fast-wake-policy-cli.ts activate "${scope[@]}" --review-sha256 "$REVIEW_SHA256"
```

Check `result.activated` and `result.enabled`. An exact replay can report
`activated: false`. An enabled policy does not prove a grant is unspent or
that any job ran. Each grant admits at most one retry on the pinned solver.
Ordinary admission, current pass, freshness and capacity gates still apply.

## Disable

```bash
node --import tsx src/fast-wake-policy-cli.ts disable "${scope[@]}" --review-sha256 "$REVIEW_SHA256"
```

Use the original receipt even after expiry or during an archive outage.
Confirm `result.enabled` is false. A prior disable can return `disabled: false`.
Disable and expiry close unused authority. They neither revoke an issued
attempt nor allow another grant for the same unit.

Exit 2 indicates invalid arguments. On exit 1, interruption or a missing
receipt, keep the hold and reconcile the exact digest in
`progressive_fast_wake_policies`, `progressive_fast_wake_disables`,
`progressive_fast_wake_grants` and `progressive_fast_wake_claims` on the HUB
before another operation. Never assume a lost response means rollback.
