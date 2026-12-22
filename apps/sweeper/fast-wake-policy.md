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

Only stage-two 30 m/s cold steady `simpleFoam` failures on the sealed
`openfoam-fast-wall-v2` stock mesh qualify. The target must have a finite
trailing edge and its angle must lie outside the inclusive 0° to 5°
promotion interval. Both original two-case jobs must have completed and
failed with exact stops. Check the charged times without rounding.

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

### Signed parent screen before R101

With the preceding R100f controller, inspect one candidate at a time
from the configured HUB `apps/sweeper` directory. Use the existing HUB
database, evidence bucket and readers. Supply the selected unit UUID,
the two job UUIDs in chronological order from the extract and the
registered solver UUID. Use a fresh process for each pair. The standard
HUB role check briefly takes a shared settings lock. The process ends
the read-only metadata transaction before reading any archive.

```bash
node --import tsx --input-type=module - "$UNIT_ID" "$FIRST_JOB" "$SECOND_JOB" "$SOLVER_ID" <<'JS'
import {createClient} from '@aerodb/db'
import {assertProgressiveStorageEvidenceRecoveryRole as role,
  assertProgressiveStorageEvidenceRecoveryHost as host} from '@aerodb/db/progressive-storage-recovery-scope'
import {readTargetedDiagnosticState as read} from '@aerodb/db/progressive-targeted-diagnostic-state'
import {diagnosticExecution as execution,
  prepareTargetedDiagnosticSources as sources} from '@aerodb/db/progressive-targeted-diagnostic-source'
import {installProgressiveRetentionReader as attempts} from '@aerodb/db/progressive-remote-retention'
import {installProgressiveReportArchiveReader as reports} from '@aerodb/db/progressive-report-reader'
import {ProgressiveReportArchiveStore} from './src/progressive-report-archive-store.ts'
import {sweeperAttemptArchiveReader} from './src/attempt-evidence-consumer-reader.ts'
const args = process.argv.slice(2), [unit, first, second, solver] = args
const check = ok => { if (!ok) throw Error() }
let client, phase = 'scope'
try {
  role()
  const bucket = process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim()
  check(bucket && process.env.DATABASE_URL?.trim() && args.length === 4 &&
    new Set(args).size === 4 && args.every(x => /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(x)))
  client = createClient({max:1,connection:{application_name:'paid-history-screen',
    statement_timeout:'20s',lock_timeout:'3s'}})
  const {db} = client
  await host(db)
  const store = new ProgressiveReportArchiveStore(bucket)
  attempts(sweeperAttemptArchiveReader())
  reports({
    read(id) {
      check(id.sourceKind === 'remote' && id.bucket === bucket)
      return store.read(id)
    },
    visitRemoteJsonl:store.visitRemoteJsonl.bind(store),
    visitRemoteSharedResult:store.visitRemoteSharedResult.bind(store)
  })
  phase = 'history'
  const state = await db.transaction(tx => read(tx,second,false),
    {isolationLevel:'repeatable read',accessMode:'read only'})
  const rows = state.attempts.filter(a => a.unit_id === unit)
  const plans = state.plans.filter(p => p.unit_id === unit)
  const plan = plans[0], row = state.units.find(r => r.unit.id === unit)
  check(state.campaign.status === 'paused' && rows.length === 2 &&
    rows[0].sim_job_id === first && rows[1].sim_job_id === second &&
    rows[0].execution_recipe_id === rows[1].execution_recipe_id && row.retry_available &&
    row.unit.active_seconds === rows[0].active_seconds + rows[1].active_seconds &&
    row.unit.active_budget_seconds === 900 && row.unit.active_seconds < 900 &&
    !state.claims.length && plans.length === 1 && plan.ordinal === 1 && plan.scope === 'targeted' &&
    plan.reason === 'hard_solver' && plan.parent_attempt_token === rows[1].token &&
    plan.parent_job_id === second && plan.recipe.selection.solver === 'pimpleFoam')
  const proofs = []
  for (const [i,a] of rows.entries()) {
    const id = a.sim_job_id
    phase = id + '/owner'
    const e = execution(state,id)
    check(a.active_seconds > 0 && e.job.status === 'failed' && e.job.engine_state === 'failed' &&
      e.job.total_cases === 2 && e.job.completed_cases === 2 && e.dispatch.solver_id === solver &&
      e.envelope.request.speeds[0] === 30 && e.envelope.request.solver.flow_solver_family === 'simpleFoam' &&
      e.envelope.request.mesh.mesher === 'blockmesh-cgrid' &&
      e.stop.proof.ownership_basis === 'recorded_execution_namespace' &&
      e.envelope.scope.units.find(u => u.token === a.token)?.activeBudgetSeconds ===
        (i === 0 ? 900 : 900 - rows[0].active_seconds))
    phase = id + '/signed-source'
    let mesh
    const [proof] = await sources(db,state,id,[a],(p,v) => {
      phase = id + '/cold-fallback'
      check(p.first_order_fallback === true && p.failure_disposition === 'hard_solver' &&
        p.converged === false && p.unsteady === false && p.fidelity === 'rans' &&
        p.method_key === 'openfoam.rans' && p.solver_active_seconds > 0 && Number.isInteger(v) && v >= 3)
      mesh = v
    })
    phase = id + '/signature'
    check(mesh && proof.failureKind === 'hard_solver' && (i === 0 ||
      (proof.signature === plan.diagnostic_signature &&
       proof.pointContentSignature === plan.diagnostic_point_content_signature)))
    proofs.push({id,mesh,seconds:a.active_seconds,assignment:e.envelope.contentSignature,
      stop:e.stop.proof_signature,point:proof.pointContentSignature,diagnostic:proof.signature})
  }
  console.log(JSON.stringify({unit,solver,plan:plan.id,remaining:900-row.unit.active_seconds,proofs}))
} catch {
  console.error(JSON.stringify({screen:'refused',phase}))
  process.exitCode = 1
} finally {
  if (client) await client.sql.end({timeout:5})
}
JS
```

A refusal, missing source or missing output holds that candidate. Retain
only the private summary and compare the IDs, charges and hashes to the
extract. Both proofs are necessary. The R101 preview must also check
siblings, intermediate reports, promotion exclusions, the exact new
mesh, current scope and competing authorities. The screen creates no
review digest, nomination or permission to run.

### Signed grant review on R101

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

## R103 successor cohorts for paid 30 m/s failures

Migration `0280_paid_wake_successors` enables a separately reviewed HUB
operator path after R102 migration `0279_fast_pass_momentum_dictionary`.
It creates no grants. Keep the campaign paused. Neither an
untried angle nor a private study can enter this path. Fresh angles need
their own matched accuracy and risk study and a separate authorization.
The ordinary 90 m/s policy, 166 m/s work and precise work remain separate.

The first predecessor must be the single R101 `two-paid-hard-v1` review
with all eight positions successful. A subsequent predecessor must be the
previous `two-paid-hard-v2` cohort. Each can sponsor at most one list.
An expired, disabled or partially spent successor never frees that earlier
approval. A partial cohort cannot sponsor a new one. Twelve successes on a
reviewed list of twelve can sponsor up to sixteen. Twelve on a list of
sixteen cannot sponsor a new group, even after expiry or withdrawal. An activation consumes
the link even if no jobs eventually run. Review any interruption separately.

### Counting remaining paid candidates

The maximum of sixteen is a ceiling. Never pad a list with fresh angles or
a second unit on the same polar. One review spends its predecessor even if
the window later closes short. After a successful list of twelve, use that
new window as the predecessor for a separately reviewed list of at most
sixteen eligible units. Continue only on full current credit for the prior
list. No paid successor can be inferred from a private trial.

For a bounded read-only shortlist, use the exact paused generation, epoch,
plan, campaign, scope signature and registered solver. In psql start with
`after_target` set to the empty string. Page by the returned target cursor.
The six other psql variables are `generation`, `campaign`, `epoch`, `plan`,
`signature` and `solver`. Stop on an unexpected scope, changed ownership,
or a timeout. Page results describe individual observations. A page may
contain zero candidates. Only a short grid page ends the scan.

Run [the read-only screen](../../docs/paid-wake-candidates.sql) in
psql with those seven variables. Require `scope_current=true`. Keep the
returned work and unit UUID pairs private. The cursor advances through
up to 128 targets per page, including other speeds.

`possible_polars` is an upper bound for pending unspent paid-history work on this page.
Only the official preview authenticates both signed sweeps, including the
sibling, and the unclaimed plan against the new scope. Keep one selected
unit per polar. Existing nominations, current quota, worker readiness and
the independent window checks still decide whether any job can start.

### Preview on the HUB

1. Keep the worker disabled and check the previous operator receipts, including
   the authenticated post-disable drain and explicit window end. Retain the
   window UUID, plan and review digests. Recheck all previous credits under
   R102, including R101 trials. Each requires the physical, attempt-specific
   `openfoam/system/fvSchemes` member from the current verified archive.
   Its ID, size and digest enter the predecessor proof. A missing or
   mismatched member or declared fallback holds the entire next list.
   Check the same worker, registration,
   capability contract, current epoch, plan, generation and scope. No other
   window may be open.
2. Use the bounded read-only parent extract above in groups of at most eight.
   Review the exact eligible list in order, one unit per distinct target.
   Verify dirty pages at zero credit, room for each nomination and the
   current global low-speed quota before activation. A paused refresh
   **preview** can check the grid. Applying it before activation may fill
   the quota. Preserve all existing fresh nominations.
3. Supply 1–16 new unit UUIDs in `UNIT_IDS`, at most twice the size of the
   successful predecessor. Do not fill spare places with substitutions.
   Set a fresh absolute UTC expiry with milliseconds within 24 hours.
   From `apps/sweeper` run the read-only operator preview.

```bash
wake=(node --import tsx src/fast-wake-policy-cli.ts)
scope=(--campaign-id "${CAMPAIGN_ID:?}" --epoch-id "${EPOCH_ID:?}"
       --generation-id "${GENERATION_ID:?}" --plan-revision-id "${PLAN_REVISION_ID:?}"
       --solver-id "${SOLVER_ID:?}" --expires-at "${WAKE_UNTIL:?}"
       --history two-paid-hard-v2 --scope-signature "${SCOPE_SIGNATURE:?}"
       --predecessor-window-id "${PREDECESSOR_WINDOW_ID:?}")
for id in "${UNIT_IDS[@]}"; do scope+=(--unit-id "$id"); done
"${wake[@]}" preview "${scope[@]}"
```

Check every `review.units` position as for R101. Verify
`review.predecessor.reviewSha256`, `verifiedMembers`, `workerSha256`,
`proofSha256` and `maxInFlight=4`. The proof binds the disabled, ended
window to the signed single-angle executions, exact tokens and allocations,
physical stops, evidence receipts, current verified archive generations and
the campaign's actual FAST credit predicate. Each must have an exact start
authorization and terminal stop, with a matching build and application
digest across all preceding members. No borrowed credit or later reclassification
can stand in for the issued attempt. Both paid parent failures must
still have full, unambiguous original sweep coverage. A physical receipt,
raw attempt or artifact on the other original angle holds that candidate.
The targeted unclaimed recovery remains intact.

### Activation and closure

Only after a distinct operator review, use the new preview digest once.
Keep this exact scope array for disable.

```bash
"${wake[@]}" activate "${scope[@]}" --review-sha256 "${REVIEW_SHA256:?}"
```

Apply separately reviewed [paused refreshes](paused-fast-pass-refresh.md)
in pages of at most eight work IDs. Recheck all positions before the
independent V3 window procedure above. Hold on any missing or changed
nomination. The HUB reconstructs the predecessor at activation and opening.
Use the same worker, only this wake review, one cold steady angle per job
and the existing worker fence. The remaining budget is 900 seconds less
both original charges. Never start the unclaimed URANS plan through this
window.

Four outstanding attempts include claimed jobs awaiting a start. The
first failed, expired or cancelled attempt disables further admission,
including a never-start. Already running jobs retain their stop, report
and settlement obligations. On any adverse result stop HZ admission and
investigate. Keep automatic retries and alternate windows off.

Stop HZ admission at completion or withdrawal. Confirm disable even if the
first adverse settlement has already disabled the list.

```bash
"${wake[@]}" disable "${scope[@]}" --review-sha256 "${REVIEW_SHA256:?}"
```

Require all claims settled, an authenticated disabled worker drain sampled
after disable, the exact wake probe and zero unfinished deliveries or starts.
End the V3 window explicitly. Check current credit through
`fastRansCreditSql` for every selected unit and preserve all eight earlier
credits and their underlying evidence. A successful close does not activate
a new list, ordinary scheduling or another solver family.
