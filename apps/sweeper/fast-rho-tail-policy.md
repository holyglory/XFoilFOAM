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

## Separate paused research cohort

Migration `0275_paused_fast_rho_cohort` adds one optional cohort per plan.
It indexes `progressive_work(target_id,id)` for the cross-generation
ownership check. Allow for the write lock during index creation.
Use matching hub API and sweeper controllers and the reviewed worker with
the dedicated admission fence, staged re-enable and authenticated drain
probe. Check both installations before use. Keep the campaign paused.
The [dedicated worker procedure](../../docs/progressive-polars.md) still
applies, including the original scheduler state, safety holds and idle
verification. Never switch controllers back while this window is unended.

Use the ended v3 window that spent the original tail list on this registered
solver, epoch, campaign, plan and generation. Every original tail member
must still have accepted FAST credit, stopped execution and current archive.
The new receipt pins that proof. Select 1–96 new clean, current low FAST
nominations, one per physical target, from the existing planner. Supply
their exact unit UUIDs in the reviewed order. A dirty page or missing proof
is a hold. The cohort has no enrollment, refresh, fill or retry mechanism.
Wake and gas-selector grants cannot be included. The finite-edge air,
mesh, solver, projection, 2300-iteration limit and evidence rules above
apply unchanged. Each execution pays one CPU slot for one cold angle with
900 solver seconds. Registration, promise, CPU and scheduler limits still
bound concurrency.

From `apps/sweeper`, set `UNIT_IDS` to the approved ordered Bash array.
Keep the exact scope and both receipts private. Use absolute UTC instants
with milliseconds, within 24 hours, with `WINDOW_UNTIL` no later than
`EXPIRES_AT`.

```bash
operator=(node --import tsx src/fast-rho-cohort-cli.ts)
scope=(--campaign-id "$CAMPAIGN_ID" --epoch-id "$EPOCH_ID"
       --generation-id "$GENERATION_ID" --plan-revision-id "$PLAN_REVISION_ID"
       --scope-signature "$SCOPE_SIGNATURE" --solver-id "$SOLVER_ID"
       --pilot-window-id "$ENDED_V3_WINDOW" --expires-at "$EXPIRES_AT")
for id in "${UNIT_IDS[@]}"; do scope+=(--unit-id "$id"); done
"${operator[@]}" preview "${scope[@]}"
```

Check `result.review.header`, including solver identity and prior receipt,
and every ordered `result.review.units` entry. Pin `result.reviewSha256`
as `REVIEW_SHA256`. Activation only reserves these units and requests the
serving-pool probe. Confirm `result.enabled` and wait for fresh authenticated
worker readiness and a disabled, idle heartbeat before window approval.

```bash
"${operator[@]}" activate "${scope[@]}" --review-sha256 "$REVIEW_SHA256"
window=(node --import tsx ../../packages/db/src/registered-short-work-only-cli.ts)
binding=(--solver "$SOLVER_ID" --until "$WINDOW_UNTIL"
         --policy paused-fast-rho-cohort-v4 --cohort-review-sha256 "$REVIEW_SHA256")
"${window[@]}" preview "${binding[@]}"
```

Review the second receipt's `plan`, including capacity and expiry. Pin
`planSha256` as `PLAN_SHA256`. Opening can immediately admit assignments.
Read `WINDOW_ID` from enable. Require the exact plan, `current` and
`pilot_hold` before any separately authorized worker-only re-enable.

```bash
"${window[@]}" enable "${binding[@]}" --expect-sha256 "$PLAN_SHA256"
"${window[@]}" verify-pilot --solver "$SOLVER_ID" --window "$WINDOW_ID" --expect-sha256 "$PLAN_SHA256"
```

For withdrawal, expiry, exhaustion or emergency stop, keep ordinary work
fenced. Stop further admission through the existing authorized worker
controls. Disable the cohort even after expiry. Follow the established
cancellation procedure for any already authorized work that must stop.
Neither expiry nor withdrawal recalls an issued authorization. Preserve
every terminal report and account for each spent attempt, including failures.

```bash
"${operator[@]}" disable "${scope[@]}" --review-sha256 "$REVIEW_SHA256"
"${window[@]}" status --solver "$SOLVER_ID"
```

Reconcile uncertain responses against the exact review in
`progressive_fast_rho_cohorts`, `progressive_fast_rho_cohort_disables`
and `progressive_fast_rho_cohort_members` by `review_sha256`. Check
`position`, `window_id` and `attempt_token` against stopped jobs and
the signed evidence. A blank token is unused. There is no replacement
approval. If a window opened, wait for the fresh post-disable worker
drain with zero reservations, active angles, jobs and promises. Require
all settlements and exact stops or proven pre-start withdrawals. Then
explicitly end the exact window and verify `ended_at` and no `pilot_hold`.

```bash
"${window[@]}" end --solver "$SOLVER_ID" --window "$WINDOW_ID"
"${window[@]}" status --solver "$SOLVER_ID"
```

No command here resumes the campaign, changes capacity or restores a
service. Any such action requires separate authority.
