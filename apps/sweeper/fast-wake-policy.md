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

## Two paid failures and a deferred targeted plan

The optional `--history two-paid-hard-v1` mode is reserved for **one list of
one to eight distinct polars in total**. It requires migration
`0278_fast_wake_paid_history`. Expiry, disable and a different worker do
not renew that opportunity. Omit the option for the original one-parent
policy. The new list cannot share a window with another recipe.

### Read-only parent review

Keep the campaign paused. Use the same current deployment, registered solver,
HUB archive readers and scope arguments as above. Pick an ordered list of
unit UUIDs from the actual pending grid. Local study labels and outcomes
are never inputs. For a bounded metadata extract supply the selected UUIDs
as a PostgreSQL array in the psql variable `units`, for example with
`psql -X -v ON_ERROR_STOP=1 -v units="{${FIRST_FAILED_UNIT_ID},${SECOND_FAILED_UNIT_ID}}"`.
The SELECT is also suitable for a pre-migration metadata check.

```sql
BEGIN READ ONLY;
SET LOCAL statement_timeout = '5s';
SET LOCAL jit = off;
WITH input AS MATERIALIZED (
  SELECT id, ord FROM unnest(:'units'::uuid[]) WITH ORDINALITY AS i(id,ord)
  WHERE cardinality(:'units'::uuid[]) BETWEEN 1 AND 8
), chosen AS MATERIALIZED (
  SELECT i.ord, u.id, u.work_id, u.aoa_deg, u.state, u.attempts, u.active_seconds,
         u.active_budget_seconds, u.error, w.target_id, g.id AS generation_id,
         g.campaign_id, g.epoch_id, g.plan_revision_id, g.scope_signature
  FROM input i JOIN progressive_cfd_units u ON u.id=i.id
  JOIN progressive_work w ON w.id=u.work_id AND w.stage=2
  JOIN progressive_generations g ON g.id=w.generation_id AND g.status='active'
  JOIN sim_campaigns c ON c.id=g.campaign_id AND c.status='paused'
    AND c.current_plan_revision_id=g.plan_revision_id
  JOIN calculation_epochs e ON e.id=g.epoch_id AND e.current
)
SELECT u.*, u.active_budget_seconds-u.active_seconds AS remaining,
       a.token, a.sim_job_id, a.execution_recipe_id, a.outcome, a.active_seconds AS charge,
       a.started_at, a.finished_at, d.solver_id, d.content_signature AS assignment_sha,
       s.proof_signature AS stop_sha, s.proof->>'ownership_basis' AS basis,
       p.id AS deferred_id, p.parent_attempt_token, p.parent_job_id,
       p.diagnostic_point_content_signature, p.diagnostic_signature,
       p.ordinal, p.scope, p.reason, p.recipe#>>'{selection,solver}' AS deferred_solver,
       EXISTS (SELECT FROM progressive_cfd_recovery_claims rc WHERE rc.recovery_plan_id=p.id) AS claimed,
       page.dirty, page.checked_at, page.credited, u.id=ANY(page.ready_ids) AS nominated
FROM chosen u JOIN progressive_cfd_attempts a ON a.unit_id=u.id
LEFT JOIN progressive_remote_dispatches d ON d.sim_job_id=a.sim_job_id
LEFT JOIN progressive_cfd_execution_stops s ON s.sim_job_id=a.sim_job_id
LEFT JOIN progressive_cfd_recovery_plans p ON p.unit_id=u.id
LEFT JOIN progressive_fast_pass_targets page ON page.work_id=u.work_id
ORDER BY u.ord,a.started_at,a.token LIMIT 17;
ROLLBACK;
```

Expect exactly two paid, stopped, failed assignments of the same stock recipe
per distinct work ID. The sole unclaimed targeted `hard_solver` plan must
point to the second job and token. Stop for missing, extra or conflicting
rows. This extract cannot establish authenticity or authorize a claim.

From `apps/sweeper`, use the `scope` array above with the exact selected
UUIDs and a fresh expiry. Run the signed preflight before authorizing any
change.

```bash
scope+=(--history two-paid-hard-v1)
node --import tsx src/fast-wake-policy-cli.ts preview "${scope[@]}"
```

Use the R101 reader for this preview. Earlier CLI versions do not support
this history option. The preview reads both signed histories through the existing
retention readers. It verifies the original two-angle assignments and
diagnostics, including intermediate promotion markers, cold fallback,
physical identity, ownership, stop, and the precise deferred plan proof.
Only the existing stage-two no-measurement completion slot qualifies.
Review both job IDs, tokens, assignment and stop hashes, diagnostic hashes,
plan ID, exact charges, history digest and unrounded remaining budget in
each unit and its `deferred` object. Do not copy raw reports or credentials.
An unavailable source or a refusal requires investigation. A clean signed
preview by itself does not mean that a worker may start.

### Separate admission and closeout

Following explicit operator approval, use the same scope and review digest
for activation or disable. Activation invalidates the affected pages. Use
the [paused refresh](paused-fast-pass-refresh.md) with the exact work IDs
and generation signature. Review its own preview before applying it.
Never replace or displace fresh nominations. Recheck the extract for every
member, with zero credits, a new check time, `dirty=false` and
`nominated=true`. No usable window exists on partial coverage.

Only the existing paused V3 procedure can issue work. With a fresh drained,
disabled registered worker and a window expiry no later than the review
expiry, request its independent read-only preview.

```bash
node --import tsx ../../packages/db/src/registered-short-work-only-cli.ts preview \
  --solver "$SOLVER_ID" --until "$WINDOW_UNTIL" \
  --policy paused-fast-pilot-only-v3 --wake-review-sha256 "$REVIEW_SHA256"
```

The existing independent window authorization, worker fence, resume,
stop and drain checks still apply. The cold `simpleFoam` attempt changes
only the mesher and spends at most 900 seconds minus both paid charges.
The original plan stays unclaimed. After a wake claim it cannot be consumed,
even on rejection, cancellation, expiry or later credit loss. Missing stop
or custody remains unresolved. Count only the new certified current archive
through normal FAST credit. Check the original two attempts and plan remain
unchanged, exactly one wake claim exists for each spent unit and no
recovery claim exists. A gap requires independent review.
