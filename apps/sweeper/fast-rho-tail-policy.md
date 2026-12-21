# Reviewed FAST rhoSimpleFoam iteration ceiling

This HUB-only pilot is off until a reviewed list is activated. It permits
one cold steady attempt per listed unit. Each plan can receive a single
list of one to eight distinct units on one registered solver. Use the
ordinary operator environment in `apps/sweeper`. Keep the research hold
in place. Activation wakes the planner and can enable claims immediately
on an active campaign. The command does not start, resume or publish a job.

## Eligible work

- Require migration `0272_fast_rho_tail_pilot`, the matching controller,
  the engine and its archived rho hold validator. Verify the selected
  OpenCFD 2606 numerics-2 gateway and worker pool implement
  `fast_rho_tail_version: 1`. The authenticated worker probe runs on
  demand after activation. Missing or stale support prevents a pilot claim.
- Select unattempted, clean, currently nominated Stage 2 units from one
  adopted regular campaign, epoch, plan and generation. No retries,
  no-starts, extensions, existing results, competing obligations, checkpoint
  resumes, fills or maintenance-window work qualify.
- Require the reviewed air model at 288.15 K and 101325 Pa, 90 or 166 m/s
  below Mach 0.5, finite trailing edge and the original FAST grid and
  steady `rhoSimpleFoam` selection. The new execution recipe
  `openfoam-fast-rho-tail-v1` raises the iteration ceiling from 1500 to 2300.
  It keeps the original early stop, U and p relaxation of 0.30 and the
  single 900-second cumulative solver allocation. The base unit recipe and
  original preset revision stay unchanged. One angle uses the marched
  path with no prior field seed or upwind restart.

## Review and controls

Use lowercase UUIDs and the same absolute UTC expiry with milliseconds for
every command. A new review must expire within 24 hours. Repeat the unit
argument in review order.

```bash
scope=(
  --campaign-id "$CAMPAIGN_ID" --epoch-id "$EPOCH_ID"
  --generation-id "$GENERATION_ID" --plan-revision-id "$PLAN_REVISION_ID"
  --solver-id "$SOLVER_ID" --expires-at "$EXPIRES_AT"
  --unit-id "$FIRST_UNIT_ID" --unit-id "$SECOND_UNIT_ID"
)
node --import tsx src/fast-rho-tail-policy-cli.ts preview "${scope[@]}"
```

Check every `result.review.units` entry for the exact target, angle, speed,
pass, source digest, recipe IDs and remaining seconds. Retain the private
receipt. Use its exact `result.reviewSha256` for the reviewed scope.

```bash
node --import tsx src/fast-rho-tail-policy-cli.ts activate "${scope[@]}" --review-sha256 "$REVIEW_SHA256"
```

Check `result.enabled`. An exact replay can return `activated: false`.
A changed source or nomination cannot spend the original authority.
Expiry or disable returns unused units to normal admission. Neither
revokes issued attempts nor allows a replacement list for the same plan.

```bash
node --import tsx src/fast-rho-tail-policy-cli.ts disable "${scope[@]}" --review-sha256 "$REVIEW_SHA256"
```

Confirm `result.enabled` is false. Use the original receipt even after
expiry. If a response is missing, reconcile the exact HUB rows in
`progressive_fast_rho_tail_policies`, `progressive_fast_rho_tail_grants`,
`progressive_fast_rho_tail_claims` and `progressive_fast_rho_tail_disables`
before another action. Never infer rollback from a lost response.

## Reading the result

An issued claim is spent even if the run fails. Only real accepted steady
evidence with the current archive, the matching execution and the native
200-sample hold and rho guard can earn FAST credit. Pressure limiting
anywhere in the run, initialization fallback, upwind fallback, final-window
k or omega bounding, or missing proof disqualifies a success. Rejected
observations remain attempt history. The ordinary pass and precise gates
remain in force.
