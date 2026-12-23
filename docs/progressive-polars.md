# Progressive campaign polars

Status: approved implementation contract, September 6, 2026. This document does
not assert implementation or deployment readiness. Durable outstanding outcomes
and verification live in the configured completion-ledger database.

## Preliminary local inspection

The coordinator deployment `progressive-preview@worktree` provides an isolated
AG24 and AG25 detail pages plus a two-profile comparison. It imports the
repository's trusted coordinates and air property data, then calculates six actual
NeuralFoil curves per profile at explicitly selected
preview conditions: 30/90/166 m/s, chord 0.1/1 m, 288.15 K and 101325 Pa, with
angles −5 through 20 degrees and fully turbulent transition assumptions. These
are preview conditions, not an export of the production campaign database.

Start or refresh it with `devcoordinator2 deployment apply --name progressive-preview`.
Read the allocated web port with `devcoordinator2 deployment status --name progressive-preview`
and open `/airfoils/ag24` or `/compare?airfoil=ag24&airfoil=ag25` on that local
origin. AG25 is added after campaign creation and enrolled through the same
automatic profile-enrollment path used for later catalog additions. The isolated API cannot connect to
the production solver or object bucket. Its separate AG24 CFD campaign now uses
the persistent private preview engine for real fast and precise refinement.
The page is preliminary; final layout/performance verification, scientific
validation and production readiness remain separate outstanding outcomes.

Comparison preserves selected profiles in the URL, including an explicitly
cleared selection. Matching uses the exact physical-condition key, not rounded
Reynolds or Mach labels. Each profile uses its own cached best available curve
and the summary from that same curve. Curve samples are optional and are not
presented as completed CFD runs. Missing profiles and ambiguous matching targets
remain unavailable rather than being replaced with another profile or setup.

`progressive-engine@worktree` serves the persistent private CFD preview.
Finite controller verification defaults to `progressive-test-engine@worktree`,
with its own local gateway, Redis, worker, result/cache volumes and network.
Both use repository AG24 geometry,
local result/cache volumes and no production credentials or object bucket. Apply
it through the coordinator, not direct host Docker commands. The finite canaries
exercise subsonic, transonic, Mach-2 and Mach-3 dictionaries and actual force output;
their short startup histories are not converged polar validation and are never
published as campaign results. Inspect the deployment's current state before
using its allocated gateway port; a declared surface is not proof it started.
The independent `local-steady-check` surface exercises the native five-field
steady detector with must-certify and must-reject fixtures before its bounded
supersonic trial. None of these numerical fixtures becomes catalog geometry
or public solver evidence. Do not reset the persistent preview engine as if it
were still disposable verification state.

## User-visible outcome

### Prompt refinement without starving preliminary caches

The existing fitting service alternates a current-campaign CFD-evidence turn
with an unrestricted oldest-first turn. Evidence from a cancelled or superseded
plan cannot take the priority turn; it may still be processed normally by the
oldest-first path. An empty priority turn falls back immediately, without
waiting for another solver report. The global stop and remote-worker role gates
remain unchanged. Fit requests run as a bounded concurrent batch in the existing
service process; `AIRFOILFOAM_PROGRESSIVE_FIT_CONCURRENCY` overrides the batch
size, otherwise the worker CPU budget is used, capped at 16.

This is publication ordering, not a change to the campaign stage barrier or
scientific acceptance. Fast RANS iteration histories and unsteady histories can
refine preliminary curves during stage 2; they do not have to wait for the
precise stage. Eligibility for a fresh validation cohort must be measured from
current, source-linked model evidence rather than inferred from queue counts.

### Optional related-history covariance

The fitting engine supports an opt-in `lineage_conflict_probability` policy
field, with values greater than zero and no greater than 0.05. It holds out
related observations together, distinguishes shared errors from within-history
disagreement, and retains every original window in the joint fit. Model version
`progressive-polar-gp-v4` records the exact source groups and added uncertainty;
stored CFD coefficients and acceptance classifications remain unchanged.

The field is absent from production request-builder defaults. When absent or
null, historical v2/v3 identities and numerical replay are preserved. Requesting
it requires `calibration_status: unvalidated`; a statistical tail threshold is
not physical validation. Engine API and database-cache tests cover response
identity, source conservation, tamper rejection and unchanged-policy replay.
Activation, public explanation of its effects and independent physical
validation remain separate unfinished work. See
`docs/sparse-polar-fitting-study.md` for the measured limits and comparisons.

### Supplemental prediction repair

Missing NeuralFoil predictions may be retried after their original campaign stage
has advanced. The explicit operator command is
`pnpm --filter @aerodb/sweeper predictions:repair <campaign-uuid> <maximum-count>`
(1–256 repairs). It refuses an engine without `neuralfoil_geometry_fit_version=2`.
Deploy the verified prediction implementation before running it; this command does
not rebuild an engine or relax its maintenance prerequisites.

Repair receipts and their attempts are separate from original campaign work.
The original gap, attempts, generation stage, CFD units, and CFD ownership remain
unchanged. A successful repair validates the same sealed physical target, angle
grid, numerical recipe, model provenance, and geometry limits as initial baseline
ingestion. It inserts a real prediction and queues a fitted-curve refresh, allowing
compatible existing CFD evidence to refine it without rerunning the campaign.
Existing predictions are not replaced. Paused/cancelled or obsolete scopes cannot
start repairs; failures and expired leases remain recorded with bounded retries.

The geometry fallback retains every original contour vertex and adds only points
on existing straight segments, at most 0.01 chord apart and 8192 fit points. It is
used only after the native eight-weight fit fails the unchanged geometry limits.
The same validated representation is used for inference and its method is stored
in prediction provenance. This is not a geometry correction or an aerodynamic
accuracy certificate; unsuitable profiles remain unavailable.

### Steady FAST passes across the whole campaign

Decision `n4a7a559d2dc46cff` sets the order for new ordinary campaigns and
existing campaigns that adopt `steady-fast-passes-v1`. A polar here means one
airfoil at one exact physical condition. NeuralFoil runs first. A prediction
that fails the geometry checks stays missing. The CFD stages still cover that
polar. Keep the two speed groups separate throughout the campaign.

1. For Mach below 1, obtain two accepted steady FAST angles per polar. Wait for
   every polar to reach two before starting the third pass. Then add one angle
   per polar per pass until every requested angle has a verified FAST result.
2. Solve the subsonic precise grid with the original RANS and URANS settings.
3. Only after all subsonic precise obligations succeed, repeat the FAST passes
   for Mach 1 and above. Finish with precise work for that group.

Each pass stops at the size of the individual requested grid. A single-angle
polar needs one result. New grids start near 20% and 50% of their angle span,
then fill the uncovered third near 80%. On the grid from −5° to 20° in 1°
steps, the first choices are 0°, 7° and 15°. Later passes favor the largest
distance to a covered angle, measured in degrees even on irregular grids.
Retain previous angles and account for work already issued. A failed trial
can leave room for a different unused angle in that pass. It still leaves a
gap at its own angle for the final pass.

Apply the minimum across all current generations of the same campaign plan
and calculation epoch. A new profile can bring the campaign back to an
earlier pass. Recheck scope and membership before issuing more work. Honor
existing leases through reporting and settlement, including precise work
issued before adoption. Keep the numerical identity and evidence of every
previous calculation. Isolated benchmarks are outside this policy.

Count an angle once after the exact steady FAST execution has stopped and
its accepted result and archive have been verified. Reused evidence must
pass the same checks through its recorded origin. Recheck affected counts
when ownership, evidence or classification changes. A queued job, an
inconclusive attempt, a transient fallback or a point sampled from a fitted
curve cannot complete a FAST angle. If a target has no valid steady recipe
or no remaining admissible steady solution, the full FAST pass stays open.
In particular, an existing physical-time Mach 3 recipe cannot count as
steady FAST by changing its label.

A stored RANS diagnosis does not admit a FAST URANS replacement. Under this
policy, numerical and material-domain diagnosis readers retain the failed
evidence without creating a transient recovery plan. Settlement leaves the
diagnosed angle as a gap, including a rejected first-attempt compact-wake point.
An existing immutable recovery plan remains recorded but cannot admit new work.
Replaying settlement may close a false pending admission only for the latest,
unclaimed, stopped attempt in the current scope; it cannot take an issued lease.
Neither this hold nor a fitted contribution supplies steady FAST credit or
opens precise work. Existing requests issued before policy adoption keep their
original contract and still require independently verified evidence.

Each new compatible observation queues a refit of the whole combined
curve. A usable provisional history can influence the fit while its angle
remains open. Conflicting evidence can increase uncertainty. Keep the curve
preliminary until it has the required matched full-polar validation.

For pass number `k`, sum `max(0, min(k, requested) - verified)` over the
polars in that speed group. Use the accepted angle rate to estimate time
remaining. Overlap between CFD evidence, fitted samples and solved angles
makes adding those counts invalid. Report zero throughput as a stalled
forecast. If a historical rate is useful, give its date range and mark the
result as conditional. For later stages include the time waiting for all
earlier stages.

#### Adopt an existing campaign

After deploying the migration and controller on the hub and workers, preview
the current campaign, epoch and plan revision. Check the returned target and
angle counts, generation identities and high-speed count before applying the
reviewed digest. Use the hub database for both commands.

```sh
pnpm --filter @aerodb/db exec tsx src/adopt-progressive-fast-passes.ts CAMPAIGN_UUID EPOCH_UUID PLAN_REVISION_UUID --dry-run
pnpm --filter @aerodb/db exec tsx src/adopt-progressive-fast-passes.ts CAMPAIGN_UUID EPOCH_UUID PLAN_REVISION_UUID --apply REVIEW_SHA256
```

If enrollment, the plan or epoch has changed, let the scope settle and
preview again. Repeating an unchanged adoption preserves progress. Check
the live claim stream on both hosts, verify that accepted historical FAST
points still count, and compare the reported pass with the per-polar counts.

### Dedicated registered worker for reviewed FAST studies

Keep the campaign paused. The hub's global scheduler, sync permissions and
admission gates must still permit remote work. First review and activate the
exact gas tail or compact wake grants for the same worker, campaign, epoch,
plan and active generation. Allow the paused FAST pages to refresh. The
worker and hub must both support the V3 fence. Keep the worker process,
assignment intake, engine, transfer and heartbeat running throughout.

1. Read the worker's authenticated `GET /api/admin/sweeper`. Record the
   original enable state and capacity. Stop if a safety fence or another
   operator hold is present. For this drain only, use the worker's existing
   authenticated `PATCH /api/admin/sweeper` with only `{"enabled":false}`.
   Read back disabled and unchanged capacity. Leave the hub scheduler on.
2. Wait for old work to settle. The worker still refreshes the selected
   engine pool and sends authenticated heartbeats while disabled. Require a
   fresh `fastPilotDrainedAt` matching the idle health sample, zero reservations,
   no live jobs or legacy promise mirrors, and no active hub promises. A
   worker may briefly lease an already ingested job to stage older reports.
   The heartbeat, active queue and drain check exclude that lease only while
   it is current, the original state matches both status and result in the
   latest acknowledged, archived and staged report, and the same assignment
   has a verified stop in its recorded execution namespace and delivered
   attempts. Completed and failed jobs require `terminal_result`. Cancelled
   jobs require `cancel_marker`. Missing proof, a fresh claim,
   an expired lease or an outstanding delivery keeps the job visible as active.
   CPU reservations independently block drain even with zero active jobs.
   Historical staging, delivery and reconciliation continue during the drain.
3. If the hub has a paused-before-submission cancellation with a running
   attempt, leave the campaign paused. The normal authenticated
   `progressive-expired-assignment-recovery` service processes expired
   assignments four at a time, obtains a real worker cancellation fence,
   and delivers it for settlement. Check for the matching stop and terminal
   attempts before retrying preview. Pending-only manual recovery cannot be
   applied to an already cancelled job. Never reset a solver for this check.

Inspect exceptions on the hub with the exact registered solver ID. This is
diagnostic only. Missing mirrors, elapsed leases and null engine IDs cannot
prove that a dispatch never ran.

```sql
SELECT d.sim_job_id, d.promise_id, j.status, j.engine_state, j.engine_job_id,
       j.request_payload ? 'remoteStartAuthorization' AS authorization_present,
       j.error, p.status AS promise_status,
       p.response_payload#>>'{remoteCancellation,disposition}' AS disposition,
       p.response_payload->'authoritativeLeaseLoss' AS lease_loss,
       s.engine_job_id AS stopped_id,
       (SELECT count(*) FROM progressive_cfd_attempts a
         WHERE a.sim_job_id=d.sim_job_id AND a.outcome='running') AS running_attempts
FROM progressive_remote_dispatches d
JOIN sim_jobs j ON j.id=d.sim_job_id
JOIN sync_sweep_promises p ON p.id=d.promise_id
LEFT JOIN progressive_cfd_execution_stops s ON s.sim_job_id=d.sim_job_id
WHERE d.solver_id=:'solver_id'::uuid
  AND (s.engine_job_id IS DISTINCT FROM d.sim_job_id::text
       OR j.engine_job_id IS DISTINCT FROM s.engine_job_id
       OR EXISTS (SELECT FROM progressive_cfd_attempts a
         WHERE a.sim_job_id=d.sim_job_id AND a.outcome='running'));
```

The only stop-free case is a positively closed pre-authorization withdrawal.
Preview and fresh enable verify the original sealed scope, matching operator
release and authoritative lease loss from the existing stale-HZ recovery,
closed points, matching finished failed attempts, and no authorization,
engine ID, submission, work or evidence. Any uncertain ownership, conflicting
identity or outstanding settlement holds the study. This read-only check
neither issues a stop nor changes retry accounting.

Use the hub operator with one reviewed hash per family. Omit the option for
an unused family. The absolute UTC deadline must fit within both the grant
expiries and 24 hours.

```bash
operator=(node --import tsx packages/db/src/registered-short-work-only-cli.ts)
scope=(--solver "$solver_id" --until "$until_utc" --policy paused-fast-pilot-only-v3
       --rho-review-sha256 "$rho_review" --wake-review-sha256 "$wake_review")
"${operator[@]}" preview "${scope[@]}"
# Review the complete returned plan and pin its planSha256.
"${operator[@]}" enable "${scope[@]}" --expect-sha256 "$plan_sha256"
"${operator[@]}" status --solver "$solver_id"
# Set window_id from enable. Require current and pilot_hold, and the same plan.
"${operator[@]}" verify-pilot --solver "$solver_id" --window "$window_id" --expect-sha256 "$plan_sha256"
```

Only after this readback, with the original scheduler enabled and no new
manual or safety stop, explicitly resume **the worker only** via authenticated
`PATCH /api/admin/sweeper` with only `{"enabled":true}` and read back its
unchanged capacity. A prior manual pause needs its own release. Do not send
a capacity patch or clear a safety fence. A resumed worker no longer attests
idle. The hub may already have assigned its first reviewed job. Each dedicated
worker admission tick reads the current fence on its authenticated heartbeat.
Missing or malformed responses hold new work. With V3 active, ordinary local,
legacy and recovery submissions stay excluded. The hub checks the exact
window again at authorization and replay. The worker rechecks the scheduler
under its submission lock, including immediately before calling the engine.
The worker never enables itself.

Only one reviewed angle per job may start at its existing subsonic FAST pass.
The window never creates a grant or changes a solver setting. A missing,
disabled, stale or exhausted review cannot fall back to an ordinary job.
Expiry prevents new starts and leaves `pilot_hold` true. Existing executions
keep their evidence and stop obligations. Close any unspent approvals with
their original policy operator before restoring ordinary service. Only an
explicit `"${operator[@]}" end --solver "$solver_id" --window "$window_id"`
releases the worker. Pause worker admission again before ending exclusivity,
verify settlement and restore only the explicitly authorized operating state.
Campaign resume is independent and requires its own
authorization.

### Earlier subsonic priority without steady FAST passes

Decision `subsonic-through-precise-priority-20261002` (`ncf57defef73ae0e3`) permits
an existing campaign to adopt `subsonic-through-precise-v1`. NeuralFoil settles
first for the entire generation. Its low cohort then advances through fast and
precise CFD while higher-speed fast work may remain pending. Low means a finite,
nonnegative Mach value below 1; exactly Mach 1, missing, malformed and negative
Mach values belong to the high cohort and cannot be treated as subsonic.

For campaigns using this earlier policy alone, a low target whose own FAST
scope is settled may begin its precise grid while other low-Mach targets
continue FAST work. Higher speeds still wait until all low precise work
has finished.

New claims prioritize eligible initial FAST anchors that have never been
attempted, before new precise work or budget extensions. This gives untouched
targets their first CFD coverage. When eligible subsonic initial FAST retries
and ordinary precise jobs compete for the next batch, the scheduler alternates
between them. It records one turn for the first successful claim in a batch.
All angles in that batch use the same target and recipe. If the preferred stage
has no eligible work, the other stage can run immediately. A rolled-back offer
preserves the turn. The calculation epoch and campaign plan revision scope the
record so that new plans start with their own ordering.

Within ordinary low-Mach precise turns, batches alternate between the usual
precise work and steady cases explicitly requeued by the completion-retry
operator after one attempt spent at least 3,600 solver seconds and left budget
available. The current recipe must select `simpleFoam` or `rhoSimpleFoam`.
If either class has no eligible case, the other can take the turn immediately.
Material recovery and checkpoint extensions keep their priority. A pinned
short-work offer or a same-target batch fill does not consume this class turn.

Registered workers with an effective CPU budget of exactly 96 may use fresh
worker-reported headroom of one or two slots for a narrow steady preference.
It applies only after the ordinary selector wins a subsonic-through-precise
campaign's ordinary low-Mach precise class, and only when its winning unit is
an untried, uncharged physical-time allocation with no explicit rank request.
On the existing alternating completion-opportunity turn, a fitting untried
`simpleFoam` or `rhoSimpleFoam` batch in that same generation may take its place.
The resolved recovery recipe and time coordinate, original scheduling request,
whole homogeneous launch, current epoch, ownership and all admission guards
must match. Explicit rank requests are preserved; they must fit the vacancy.
No FAST, retry, material, checkpoint or long-measured repair priority changes.

The preference reuses the completion selector's 64-scope discovery and at most
three exact probes, after either the bounded-prefix or full ordinary selector.
Steady opportunities may contain one angle; the existing 512-angle discovery
limit remains. Publication-recovery grants keep ordinary recovery selection.
The R74 path adds no full scan, mutex, migration or numerical setting. The next ordinary
precise turn retains ordinary selection, so a steady backlog cannot consume
every transient opportunity. A bounded miss keeps ordinary completion/fallback
behavior. Missing/stale headroom, three or more free slots, another effective
worker budget, and scoped short-work windows retain their existing behavior.
Steady work is not assumed to be short: existing budgets, deadlines, batch
limits, barriers, capability checks and the final exact slot reservation remain
authoritative. No existing assignment is resized or reclassified.

R75 narrows that vacancy preference to corroborated live reservations: each
signed dispatch counts once, including pending assignments, rather than once
per angle. Its effective worker capacity must be 96, worker-reported headroom
must be fresh and exactly one or two slots, and live steady reservations must
be below eight. Unknown solver/engine/pool/rank identity, disagreement with
worker occupancy, or issued work awaiting start disables the preference.
Only a complete fitting steady launch is selected; explicit ranks are kept.

On the existing ordinary subsonic stage-3 completion opportunity, a first
unclaimed ordinal-1 `hard_solver` or `needs_urans` plan may also yield once.
The original campaign, generation, epoch, current plan, FAST barriers, measured
repair turn, material and checkpoint priorities are resolved first. Publication
recovery, a due retry, any retry timestamp on the winner, an existing recovery
claim, or an outstanding diversion debt vetoes this exception. Ordinary first
recovery plans have no latest-start-deadline field; `retry_after` is an earliest
eligibility time and is never interpreted as permission to miss a deadline.
No issued request or scientific contract is edited by a preference.

Migration 0269 stores one guarded receipt per deferred recovery plan and at most
one unresolved debt per registered solver. The receipt pins the signed steady
job, exact deferred unit/plan, measured charge and corroborated occupancy.
It commits only with the normal dispatch. An exact recovery claim discharges
the debt in PostgreSQL, including claims made by an older writer. Other workers
or old completion-cursor writes cannot renew this plan's diversion. Ended epoch
or plan ownership may resolve an obsolete debt but never erase its receipt.
A miss keeps the recovery offer and its completion cursor; a rollback preserves
all leases, claims, receipts and turns. The 64-scope and three-probe limits stay
unchanged. Code rollback restores R74 selection; the additive debt trigger stays
compatible and does not change an issued assignment, budget or result.

Every current generation's low precise work must close successfully before a
new high CFD claim is issued. Under the older subsonic-priority policy without
steady FAST passes, a fast gap can advance into precise recovery; a
precise gap keeps the high cohort waiting. In-flight, locked, deferred or
unsupported low work also holds high admission. Pending profile-enrollment scope
requests hold high admission until their new immutable targets and inherited
cohort cursors have been recorded. Cancelled generations and superseded plans
do not create current obligations.

The policy, cohort cursors and indexed target-to-cohort membership are execution
metadata. Adoption does not replace generations, change target membership,
physical identity, setup snapshots, recipes, budgets, attempts, results or the
calculation epoch. The campaign row lock serializes adoption with new claims and
enrollment; existing issued ownership remains valid. Local dispatch, runtime
accounting, evidence ingestion, remote start and continuation, reports, settlement
and recovery use the same effective cohort stage. Initial coverage and adaptive
fast barriers apply to that cohort. Generation stage remains the earliest cohort
stage and generation status remains the aggregate; the existing admin progress
stage reports the active low stage while it has unfinished precise obligations.
Campaigns without the policy retain their global stage ordering.

Admission reads a materialized frontier from indexed cohort state, once per
claim statement, without scanning target JSON or individual precise units for
each candidate. Cohort initialization and coverage readiness are also materialized
once per selection statement. No additional worker or admission capacity is added.
CFD claims reuse that frontier to skip forbidden high-speed fallback scans, while
campaigns without this policy retain their low-before-high fallback.

After deploying the parent-reviewed coherent candidate and its migration on the
hub, preview and then adopt the policy with the finite operator command:

```sh
pnpm --filter @aerodb/db exec tsx src/adopt-progressive-subsonic-priority.ts CAMPAIGN_UUID --dry-run
pnpm --filter @aerodb/db exec tsx src/adopt-progressive-subsonic-priority.ts CAMPAIGN_UUID --apply
```

The default is a transactionally rolled-back dry run. Apply is idempotent and
preserves a paused campaign and all active ownership. Lock waits are bounded at
five seconds and individual statements at thirty seconds; timeout rolls back
adoption. A worker restart or epoch reset is unnecessary. Verify new low fast
then low precise claims on the hub and remote solver before treating production
activation as complete. Deployment and activation are separate from source proof.
An explicitly approved solver-domain reset preserves the campaign execution
policy as configuration and discards cohort cursors and membership with the
generations; their replacement generations inherit the retained priority.

The governed `progressive` graph's `cfd-cohort` check extends the isolated
campaign-profile-enrollment database journey with Mach 0.5, 1 and 2, stored
prediction fixtures, exact attempt ownership, restart, concurrent claims, new
profile enrollment, remote continuation and a bounded admission-frontier EXPLAIN.
Accepted and rejected scheduling fixtures are confined to its disposable database;
they are controller acceptance evidence, not newly calculated aerodynamic results.

Public Detail and Compare put curves first. Points are opt-in. Method comparison
and a "Why this curve" disclosure explain the actual prediction, contributing
evidence, uncertainty, unresolved regions and convergence status. A location on an
estimated curve is not a solver result and cannot open nonexistent field media.
Ranking and exported metrics use the same versioned composite cache.

The public curve read model supplies per-method summaries from the exact cached
samples. Extrema refer to the stored angle range, not a certified stall boundary;
maximum lift/drag uses positive lift. Zero-lift drag requires one unambiguous
crossing and zero-angle moment requires an exact sample or bracket. Missing,
ambiguous or invalid values stay null, without extrapolated or sentinel defaults.
Detail keeps the summary tied to the selected condition and primary method.
Comparison joins physical conditions through a separate versioned value identity
that excludes only airfoil identity and coordinate geometry, not material, flow,
reference dimensions, boundary inputs, transition assumptions or sweep branch.

## Evidence and identities

CFD-only curves and opt-in CFD points apply the same source-contour preservation
rule as progressive estimates. The requested catalog geometry and any linked
immutable progressive target are checked by exact attempt identity. Evidence for
a finite trailing edge requires the engine's numeric mesh-recovery contract 3 or
later; an absent, malformed or older contract cannot support that curve. This
contract concerns input-coordinate preservation, not physical accuracy or mesh
convergence. Other acceptance checks still apply.

CFD fits use `evidence-lowess-v8` so older caches cannot bypass this rule. Rebuild
existing fits through `backfill:polar-cache`; until refreshed, their metrics remain
unavailable. Reclassification may retire the selected public generation, but the
immutable attempts, coefficients and artifacts remain in Point History and its
exact-attempt evidence viewer. Do not restore a rejected generation merely to
make a chart nonempty.

Remote execution uses the same versioned physical-case request as local execution.
The hub composes the request before assignment; workers do not select a numerical
method, change the angle list, replace mesh settings or enlarge the remaining time
allocation. A content fingerprint binds that complete request to its campaign
generation, physical target, execution UUID, per-unit attempt tokens, registered
worker and promise. The fingerprint detects changed content; existing authenticated
solver ownership, not the fingerprint alone, authorizes delivery.

Dispatch is separately owned execution metadata. Expired or cancelled promises do
not release the worker's reserved CPU slots until the exact execution has a stored
physical-stop acknowledgement. The hub's local queue, submission recovery,
reconciliation and disk cleanup must not operate on an execution assigned to
another worker. Legacy remote claims cannot schedule campaign presets, later
revisions of those presets or progressive execution variants around the ordered
controller; ordinary standalone preset claims retain their existing access and
capacity policy.

The active-promise count excludes a physically stopped dispatch only when both its
solver ownership and exact engine execution identity match. Missing dispatches,
foreign dispatch ownership and a stop for another execution cannot release that
promise's place. The count uses direct joins rather than a nested historical scan;
its original lease-expiry, ownership and capacity-lock rules remain unchanged.

If job preparation finds that an exact result cell is already owned, the entire
preparation transaction rolls back before scheduling a retry. Only its still-pending
units in the same current scope receive a one-minute deferral. No job, solve attempt,
compute charge or claim survives the failed preparation, and the original cell and
its evidence stay unchanged. Both local and remote admission continue with other
eligible targets within their existing bounded passes. Paused, cancelled, replaced
or newly claimed scopes cannot be deferred by an obsolete preparation. Expiry permits
a fresh ownership check, not permission to take another execution's result cell.

Assignment discovery is paged and authenticated with the registered worker's
existing credential. Fetching an assignment returns the exact sealed request and
the actual promise/receipt state; it is not permission to restart expired work.
Expired assignments remain discoverable until their exact physical stop has been
acknowledged. Discovery never creates solved points or changes execution status.
The active intake feed retains its existing population and durable cursor. A
separate authenticated `expiredPending=true` scan recovers at most four expired,
unbound dispatches per page, with expired exact zero-work case ownership and no
received reports, runtime or result evidence. Alongside pending jobs it can
discover a job cancelled by a campaign pause before submission. This requires
the current paused plan and pause event, the original assignment and expired
attempt leases, and no start authorization. Earlier attempts retain all their
charges. A signed never-started stop releases the lease through ordinary
settlement, which may leave a gap if the retry budget is spent. The campaign
stays paused. The independent worker loop
checks one candidate at a time without delaying active intake or submission; its
scan may safely restart after a worker restart. A refusal advances the scan and
is retried on the next cycle. An already submitted worker execution remains on
its ordinary observation path. Recovery persists the original assignment before
asking the exact engine route for its real cancellation fence and recording the
zero-case report. Only authenticated report delivery and normal hub settlement
can release ownership; discovery and local absence cannot prove a stop.
When intake defers a replacement because a previous progressive promise still
owns its cells, the rolled-back attempt identifies that exact prior promise.
The independent recovery loop uses the existing registered terminal-mirror
reconciler for one named conflict per pass. It keeps the normal two-page/two-source
verification bound and a 15-second request/launch budget, without capacity waits.
Verified scan progress survives HTTP failure; overlapping reconciliation shares
one in-flight owner. When intake and the background scan contend, the current
owner yields the next turn to the other loop for up to ten seconds. Intake
rotates a missed turn on its ordinary five-second poll. A check that actually
runs without progress retains the one-minute backoff. All terminal report,
delivery, custody and hub receipt checks
still apply before release. Intake retries normally after reconciliation.

The named terminal-mirror CLI also accepts the separate operator flag
`--failed-continuation-receipts` with one promise UUID and `--preview` or `--apply`.
It cannot run in background passes or combine with failed-render or diagnostic
modes. This lane covers only a stopped, failed, one-angle full-URANS continuation
at -5 degrees for `c0p1_u90`, `c0p05_u90`, `c0p5_u90` or `c0p5_u30`. The exact
child case ends in `_am5`; its sole retained finite attempt reports the exact
missing child `transient` path, infrastructure failure, RANS fidelity, no
convergence or unsteadiness, and zero solver-active seconds. Histories, physical
artifacts, media, accepted points and unknown point shapes exclude this lane.
The 43,200-second continuation override and the separately sealed remaining
case allocation must match their respective original request fields.

Both worker and hub independently authenticate the live registered owner, sealed
assignment, sole terminal report, physical stop and existing version-1 retained
attempt receipt at the same sequence. They compare the complete original point
and its stored projection, source identities and receipt bytes. A cold hub report
must pass the existing original-member signature and generation verification;
the worker original and attempt remain available in full. Existing read limits
remain in force. Resolving the predecessor's identity proves neither checkpoint
usability nor physical startup work, and does not require the predecessor and
child to share a worker.

The authenticated assignment query `failedContinuationReceipts=1` returns
`terminalReceipt.failedContinuationSetSignature` only after that proof. Its
`failed-continuation-receipts` hash domain binds the assignment, continuation
source descriptor, report, stop and full existing receipt; it cannot substitute
a render or diagnostic signature.
The worker compares this independently computed hash and rechecks ownership,
leases, sibling work, competing valid/accepted candidates and artifact absence
before the existing mirror closure. Under the confirmed boundaries in
[`security-assumptions.md`](../security-assumptions.md), this changes scheduling
metadata only: it never
creates an archive or point, marks ingestion complete, frees storage, changes
scientific classification, grants a retry or changes a budget.

The same two operator flags can also prove a version-1 retained attempt delivered
under its original lease when the attempt is a genuinely failed queued RANS
calculation. The hub alone authenticates its progressive evidence and attempt
rows, measured paid seconds, full original application digest and receipt time
against the attempt lease deadline at PostgreSQL timestamp precision. The
remote-solver worker independently authenticates its full local attempt against
the original signed report and assignment; hub receipt IDs remain distinct from
the worker IDs in the receipt's remote fields. Both sides bind the same point,
signed assignment token, full application digest, original solver-active seconds
and exact ISO receipt time before comparing receipt-set signatures. Neither
side permits a current, selected or accepted result. The worker rechecks the
unchanged owner, receipt, attempt and result-cell row versions, including both
`xmin` and `ctid`, before closure. A physical stop acknowledgement and receipt
admission are separate events; an ordinary receipt must meet its attempt lease,
without being reclassified as storage-only. Storage-only receipts keep their
existing stricter custody proof; this lane does not create, archive,
select, classify, retry or clean up anything. Header and body bounds remain in
force, so an over-limit rejected-render history stays rejected.

A separate authenticated start check verifies the current epoch, campaign stage,
exact case leases, request, worker identity, admission state and existing transfer
permissions. Its first authorization has a fixed deadline, bounded by the case and
promise leases and at most two minutes. Replays do not extend that deadline. This
records permission to submit the exact execution UUID, not proof that OpenFOAM has
started; actual engine status and physical-stop evidence remain separate.

The start response includes the hub's current database clock. Workers derive the
remaining authorization window from that clock and their local monotonic request
start, rather than granting the original full window again after a replay or
assuming that the two servers' wall clocks agree. A separate, compact continuation
read checks whether an already assigned execution still belongs to the current
campaign. An expired start window alone does not stop existing computation, and a
continuation response never authorizes a new submission.

Workers commit an immutable submission intent through the existing global CPU
admission gate before contacting the engine. A second pass through that same gate
rechecks capacity and the unchanged request immediately before submission. Lost
engine responses retain CPU ownership and reconcile only the original execution
UUID; they do not allocate another attempt. A missing result file is not the same
as a missing engine job and must not trigger cancellation of a healthy run.

Storage forecasting keeps existing local work separate from queued requests and
unassigned capacity. Known, unsubmitted, unreserved local requests use the same
per-case growth estimates as active work, including the full transient allowance
when fallback is enabled. A highest-cost-per-slot fractional bound covers any
whole-job selection within the available capacity; it is a forecast, not a CPU
reservation or permission to start. Original physical conditions are unchanged.
Unknown queued shapes keep the job/slot fallback, unassigned slots retain 30 GiB
each, and the 20 GiB system floor and emergency limits remain independent.
Missing slot identity fails closed. An incomplete queue read (over 4,096 eligible
rows) retains the previous standby forecast rather than using a cheap partial
subset. The query excludes geometry, dispatched remote work, uncertain engine
ownership and durable CPU reservations. Actual admission still rechecks its normal
ownership, priority, capacity, campaign and storage gates.

Dedicated `remote-solver` deployments have a separate, guarded whole-job
fallback when only the fleet standby envelope prevents admission. The fleet
forecast above, including known queued forecasts, is unchanged. The fallback
considers one candidate serially per pass in the existing recovery and assignment
order; a disk refusal ends that pass rather than searching for cheaper work.
Hub deployments and local admission lanes cannot use this fallback.

The engine submission boundary holds the existing global admission lock through
fresh exposure queries, disk measurement, final authorization/request checks and
engine acceptance. It prices every local active job and durable CPU reservation
across owners, including reservations that survive `failed`, `done` or `cancelled`
status, and retains packaging headroom for stopped work awaiting ingestion.
Both active and queued scope reads must be complete within 4,096 rows each.
Unknown queued or active exposure, ambiguous ownership, continuations without an
exact fresh shape, and incomplete reads deny the fallback. Queued siblings remain
future work only because every start must cross this same serialized boundary.

Required free bytes are the system floor plus all other active/in-flight growth
plus the candidate's **entire** `queuedJobReserve`; CPU slots never divide that
job's cost. An existing submitting reservation counts the candidate once. Usage
must be strictly below the configured maximum and free bytes must strictly exceed
the requirement. Exposure is read before sampling free space. Queries and lock
acquisition have five-second limits, the pre-submit gate has a twenty-second wait
budget, and disk probes have a five-second budget. A timeout denies admission;
an unfinished probe keeps its owner until it settles. A normal fleet batch cannot
switch silently to repeated fallback starts. Lost responses and commit failures
retain progressive reservations for the existing physical-stop proof path. A
remote legacy transport failure retains cancellation ownership; absent an engine
identity, it remains unresolved rather than pretending that no work started.

For example, 158 GiB free with 178.5 GiB active growth and a 20 GiB floor permits
zero starts even before adding a candidate. Usage of 95.3% independently refuses
admission at the 95% limit. This fallback does not justify a start in that snapshot.

Assigned worker jobs have their own observation and cancellation path. Ordinary
orphan recovery and retention cannot clear their ownership. A worker releases its
local reservation only after recording a verified stop proof; the hub independently
retains its assignment reservation until it acknowledges that exact physical stop.
Cancellation before engine registration can carry a real zero-case engine status
with a verified never-started fence; it must not invent the requested case count or
any solver evidence.

A verified never-started cancellation is classified from the exact attempt's
measured compute time, not the unit's accumulated time from earlier attempts.
Such cancellations do not consume an ordinary solver attempt; earlier physical
work and the shared active-time budget remain unchanged. Submission failures have
a separate ceiling of two proven never-started attempts; incomplete attempt
history cannot justify another retry. Explicit recovery of a
previously misclassified gap requires the latest exact cancelled execution, no
case evidence, and the current campaign generation and stage. It cannot reopen
obsolete work, supersede another attempt, or replenish an exhausted budget.

Terminal-gap recovery selects only rows on which its existing guarded transition
can act before applying the per-pass limit. Already-eligible pending rows and
exhausted gaps must not repeatedly hide later recoverable cases. Requeueing keeps
the original terminal reason when bounded completion-retry eligibility depends on
it; a display-only retry message must not make an admitted case ineligible again.
The subsequent normal claim still enforces the same attempt count, remaining
active-time budget, accepted-history exclusions and execution ownership.

Legacy campaigns without steady FAST passes may reuse the same immutable
fast-stage numerical recovery plan after
such a verified never-started cancellation. Each attempt retains its own immutable
claim; the plan is not restricted to one lifetime claim. The retry keeps the exact
recipe, parent execution owner and remaining compute allocation, while old claims
and evidence stay unchanged. The existing attempt and no-start ceilings still
decide whether another execution is permitted.

Precise verification retains its allowance when the claimed verification was
provably cancelled before starting, with zero measured compute and no evidence.
A started, unproven or evidence-bearing claim consumes that allowance. The stored
attempt counter permits four records to accommodate the existing three physical
allocations plus one retryable zero-work cancellation; it does not grant a fourth
physical attempt. A second proven zero-work cancellation ends the retry chain.
The separate publication-correction grant stays unit-scoped and immutable when
its allocated attempt never starts; no duplicate grant is created.

Workers persist ordered immutable reports before delivery. A lost response retries
the same sequence and bytes; only the hub's matching execution, sequence and content
signature acknowledge that local outbox row.

Hub report selection reserves room for terminal reports even below the high-backlog
threshold. That reserve must fit inside the report and per-campaign work budgets,
so continuous live reports cannot indefinitely hide a completed execution. Unused
reserved capacity remains available to other eligible work. Reconciliation counts
include only settlements actually returned by the normal controller, independently
of reports applied or indexed.

Worker-control publication uses the connection already held by its control call.
It must not borrow a second connection through the task producer pool: concurrent
control calls can otherwise hold every connection while waiting for another.
The ordinary task publisher, pool size, command routing, cancellation fences and
exact namespace-backed stop-proof requirements remain unchanged. The isolated
`control-rpc` check exercises concurrent cancellation and independent health
requests against Redis, then inspects and cancels a genuinely busy CFD case.

After acknowledgement, evidence staging alternates active-priority and backlog
passes. Active passes choose the newest eligible exact terminal report from an
unexpired active promise, then the newest eligible ordinary active report. The
fallback chooses the oldest eligible exact terminal report, including reports
from active promises, then follows FIFO order for the remaining backlog. New
histories can reach polar refinement while older reports continue to make
progress. Report publication order, ownership checks, retry delays and live
import leases are unchanged. Identical
evidence may be reused from another acknowledged report in either sequence
direction only after its exact content, projected fields and execution identity
match; changed evidence still requires its own import and immutable attempt.

A repeated terminal report preserves any live evidence-import lease and records
the latest terminal state to restore afterward. Import completion and failure
cleanup both restore that stored state instead of an earlier in-memory status.
An expired import lease remains recoverable, and foreign execution identities
still fail before projection. A stop report is not permission to interrupt the
importer's ownership while it is saving the same execution's evidence.

Both ends retain unconverged attempts
and stop evidence in reports, reject regressions, and keep receipt storage separate
from canonical evidence ingestion. Pausing new computation does not discard or
prevent final report delivery; the existing transfer-maintenance pause still stops
new transfers. Changing the configured upstream cannot redirect an old report.
An independent notification-driven service delivers these reports even while an
archive upload is blocked. Settings changes wake a paused delivery service; failed
publications retry the same immutable outbox entry rather than waiting for another
solver observation. Shutdown observes the in-flight bounded publication.

Assignment intake pages through the whole registered worker queue with a durable
cursor; failed imports remain retryable on subsequent passes. Intake preserves the
hub request, and the worker scheduler submits it through the shared CPU gate rather
than replanning its angles. Hub preparation uses fresh observed gateway capabilities
and remains independent of local CPU saturation. Recovery selection stays with the
worker that owned its parent execution; local recovery cannot claim remote parents.

Independent mirrored-lease heartbeats use the existing reconciliation concurrency
and a 15-second budget for launching each selected batch. Started requests keep
their own existing 15-second HTTP timeout; deferred renewals remain unchanged.
A stalled endpoint cannot turn 100 requests into 100 sequential timeouts, and a
healthy backlog is not labeled an outage merely because the launch budget expires.
All started work is observed, including bounded authoritative cancellation, before
the first input-order failure is reported. Candidate selection, lease ownership,
expiry validation and cancellation rules are unchanged.

The separate report projector records measured active time and exact physical stops
without turning raw report coefficients into accepted evidence. Terminal jobs await
artifact ingestion, and cancellation cannot be undone by an older running report.
Worker evidence staging uses the existing immutable-attempt importer only after
the hub acknowledges the exact report. A durable ingest lease retains the previous
job state across a process restart, including cancellation. Immutable receipts bind
each staged attempt to its report and exact physical-case content signature;
interrupted staging can replay without duplicating the attempt. This path bypasses
the old worker-owned recovery scheduler. The hub archive broker checks progressive
uploads against the same reported case and manifest checksum/size before issuing
an upload session. These checks do not substitute for canonical point publication.
An independent notification-driven service stages acknowledged worker reports and
sends compact point identities and report signatures without waiting for the bulk
transfer loop. It wakes on acknowledgement, staged evidence, maintenance settings
and durable retry changes, and waits until a stored retry or ingest-lease deadline
when necessary. Failure self-notifications cannot bypass its error backoff. The hub derives values,
method provenance and histories from its exact stored report, not from coefficient
values supplied in that delivery. Its immutable retained-attempt receipt permits
idempotent retries but neither fulfills a promise nor authorizes local cleanup.
Unconverged evidence remains distinct from accepted points. The full archive path
carries the same source proof; a prior compact receipt must not suppress later
publication when the complete evidence passes the still-current execution gates.
After an assignment expires, the worker can retain an original converged point or
a finite nonconverged measurement that has recorded solver time and a manifest.
The registered retention route authenticates the original report and records a
storage-only receipt. The worker keeps its source through archive verification.
The maintenance pass revisits a bounded page of closed-scope delivery refusals,
checks the registered start and stop for each source, and leaves actual content
conflicts available for review.

Remote settlement can recover an empty canonical point selection only from the
exact final-report point, a non-storage-only receipt, and authenticated archive
custody after physical stopping. It rechecks classification and review under the
normal revision/compatibility cache locks, then selects the point and refreshes
its CFD curves in the same transaction. Existing selections remain unchanged.
This publication step precedes campaign/job settlement locks so it follows the
same lock order as the import path; repeating it cannot duplicate solver evidence.
Existing receipts may replay after cancellation without reopening that execution.
New compact evidence from a closed assignment uses the separate registered-worker
`retained-progressive-evidence` endpoint. It requires the exact immutable dispatch
and report, a terminal execution with no running attempt or live import owner,
and both a persisted stop acknowledgement and a validated final report. Its
immutable `storage_only` receipt cannot select a canonical point, fulfill a promise,
or reopen campaign work. This legacy closed-assignment path does not create a
current campaign CFD contribution or change a curve.
The normal archive broker can then verify and store that exact retained source;
existing signed custody and fresh generation-pinned readback still gate local
deletion. Workers may retry an old inactive-promise refusal once through this
path only after authenticated lease loss and acknowledged stopping. Explicit
import conflicts, foreign ownership and storage-path refusals remain blocked.

A separate current-scope admission path retains a selected, genuinely failed
physical attempt after authenticated stopping without requiring every sibling
angle to have produced evidence. Failure of the physical calculation is distinct
from the scheduling attempt's state: the original scheduling owner may still be
waiting for ingestion. This path requires the exact report and manifest identity,
current epoch, campaign plan and numerical recipe, latest original selected owner,
and no competing ingestion owner. It never converts an omitted angle into an
attempt or changes a sibling's ownership. A scheduling promise may remain active
while this transfer finishes; retiring it must not be a prerequisite for retaining
the evidence needed to settle it.

Such failed physical evidence remains nonaccepted and receives a storage-only
receipt. An independently checked link to its original current-scope attempt can
make an informative history available to the composite estimator under the
existing history-quality rules. The receipt itself is not an acceptance decision:
divergent, corrupt, nonphysical and startup-only histories remain excluded, and
accepted CFD curves and canonical selections remain unchanged. Required archive
custody must complete before settlement or local deletion. Legacy closed-scope
retention remains separate and cannot acquire this current-scope link by falling
through a failed ownership check.

Reported failures containing no coefficients, retained histories, media or raw
artifacts use a distinct immutable diagnostic acknowledgement rather than an
invented CFD result. The acknowledgement binds the authenticated report and exact
point signature; material-domain acknowledgements retain their version-1 identity,
while infrastructure and hard-solver diagnostics carry a version-2 failure kind.
When every source for a settled sibling is an authenticated metadata-only failure,
that sibling must not block a different, exactly selected accepted point from its
normal publication checks. This exception never covers an omitted angle or a
sibling with coefficients, histories or artifacts, and never accepts the diagnostic
itself. Changed ownership, recipe, plan or physical target still closes the scope.
An already-issued raw-attempt receipt remains the original receipt on replay.
Unattempted angles receive neither diagnostic acknowledgements nor solver rows.
Existing parked nonmaterial scope conflicts still require the exact-source,
manifest-pinned replay operation; recognizing a diagnostic is not permission to
clear arbitrary conflicts or retry physical evidence automatically.
An explicit import-conflict response is not a successful retained-attempt receipt
or a transient transport failure. The compact worker records valid remote conflict
IDs and the original HTTP status, including HTTP 200 conflict responses, then stops
automatic retries for that exact point. Malformed references and missing receipts
remain retryable. The hub's preserved conflict and immutable reports remain the
review sources; recording a conflict never accepts or replaces solver evidence.
If the authenticated hub explicitly rejects an inactive promise, its local mirror
may leave active priority only after every associated execution has an acknowledged
exact stop report and no CPU reservation. The current solver identity, credential
and upstream must still match. Only active/expired promise metadata and active
promise points become cancelled; fulfilled points, jobs, reports and result
evidence remain unchanged. Generic conflicts, missing stop proof, foreign execution
identity and transport errors cannot cause this scheduling update.
Both compact and full-result imports persist the hub's retained-attempt receipt
before recording archive custody. A replay keeps the original receipt's report
sequence, which must resolve to an acknowledged local association for the exact
same attempt and point content. Archive custody verifies its own signed source
sequence independently; another report containing the same point does not rewrite
that immutable source or substitute a different attempt.
Interrupted worker staging retains its actual attempt evidence and prior job state,
defers that exact report with a durable retry deadline, and permits other eligible
reports to be staged. The selected sequence is passed through the claim boundary;
the stager must not rediscover an earlier deferred report. Successful staging
clears only its own retry record.

Replaying artifact metadata keeps the existing 64-item transaction boundary and
deterministic artifact/result locks. Nonstructural artifacts already present may
reuse a bounded exact association lookup instead of repeating individual no-op
inserts and reads. The same full ownership, provenance, hash, size, MIME, URL and
metadata comparison applies to both paths. Missing or changed associations still
take the normal registration or refusal path. Current archives additionally
require the exact member path; a metadata match without an archive is not proof of
custody. Manifests and bundles retain their structural validation and cleanup
obligations, and report staging is acknowledged only after all required work.

### Operator recovery of storage-only campaign evidence

Recovery is an explicit hub operator action. Set
`AIRFOILFOAM_DEPLOYMENT_ROLE=hub` and connect to the configured hub database;
the operation also refuses a database configured as a remote solver. Supply the
exact campaign, current epoch, selected generation and current plan-revision IDs,
in that order. These four IDs pin the recovery scope; recheck them after a plan
or epoch change rather than substituting a new identity into an old request.

```bash
AIRFOILFOAM_DEPLOYMENT_ROLE=hub corepack pnpm --filter @aerodb/db \
  recover:progressive-storage-evidence CAMPAIGN_UUID EPOCH_UUID \
  GENERATION_UUID PLAN_REVISION_UUID --dry-run --limit=32
```

Dry-run is the default and rolls back changes. The default limit is 32 receipts
per invocation; `--limit=1..128` bounds each batch. Use `--apply` only after review
of the dry-run and its exact evidence. Each job has its own rollback boundary.
The CLI restricts both modes to pinned targets with Mach greater than or equal
to zero and below one. High-Mach receipts stay retained outside that scope;
their UUID ordering or recovery errors cannot consume the low-Mach batch limit.
Original storage-only receipts, result payloads and canonical result pointers
remain unchanged; closed promises are never reopened or fulfilled by recovery.

Selection and link counts describe bookkeeping, not scientifically accepted CFD
or a recoverable fraction of a previously measured backlog. Linking requires the
exact local result-attempt identity, latest unit ownership, verified stop and final
report, and the existing manifest/archive custody proof. Missing proof, live or
newer ownership, closed scope, conflicts and waiting fits are not completion.
Physical comparisons use the attempt's immutable execution revision, with the
existing integer Reynolds representation. Optional reported Mach is checked
when present; absent Mach comes from the pinned flow state. Nullable or shared
display-cell values are not execution identity, and no tolerance is introduced.
The normal fitting trigger queues a refresh after a new link. Repeated invocation
of the same scope resumes settlement of already-linked terminal attempts after
fitting, including `--limit=1` continuation when another angle is already complete.
Only selected recovery attempts may settle. Rejected evidence remains rejected;
linking alone cannot make it accepted or complete.

The staging selector uses ordered acknowledged-report metadata. Active-priority
passes first select the newest eligible exact terminal report from an unexpired
active promise, then the newest eligible ordinary active report. If no active
candidate exists, or during a backlog pass, the fallback chooses the oldest
eligible exact terminal report, including reports from active, expired, cancelled
or fulfilled promises, then follows FIFO order for the remaining backlog.
Both paths share the same
source ownership, transfer-pause, acknowledgement, retry and ingest-lease checks,
and the selected report still passes full immutable-source verification.
Selection uses indexed acknowledged-report and exact terminal metadata; active
terminal-first ordering may still sort eligible active candidates. The selector
preserves history and does not sample a truncated candidate list.

Evidence processing uses independently configurable staging and delivery lanes;
the source default is four of each, while the production compose configuration
sets 16 staging lanes and 8 delivery lanes for the remote solver. The
lane count is bounded from one to
32 so a deployment cannot create an unbounded evidence fan-out.
Each staging slot alternates current-work and backlog priority; selection and
acquisition of its durable import lease share a short transaction so slots claim
different jobs. Each delivery lane acquires a short-lived durable point claim in
the same selection transaction, so lanes cannot send the same point concurrently
and an abandoned claim becomes retryable after its expiry. A free slot does not
wait for another import or network delivery. Delivery can see only committed
staging receipts and wakes on the evidence notification channel. Staging and
delivery wait on their own retry deadlines, so a delivery backlog cannot make an
idle staging slot spin. Failure in one operation does not cancel its safe
siblings, and shutdown waits for all started operations.
Within each delivery priority lane, due retries precede untouched sources.
Their existing retry deadlines still apply, and conflicts remain excluded;
continuous new results cannot indefinitely postpone a recoverable transfer.

A cumulative report can reuse already staged point attempts only when every source
matches an earlier acknowledged report, its immutable association, complete point
signature, projected engine/setup context, coefficients and stored evidence payload.
Original source warnings must match; an existing appended released-cell quarantine
warning remains unchanged. Missing, new or ambiguous sources use normal ingestion.
Reuse records only the new report receipt and associations under the same ingest
lease. It never modifies solver coefficients, accepted status, artifacts or existing
receipts, and a lost lease cannot publish the new receipt.
Artifact replay acquires the same transaction-scoped artifact locks in batches of
at most 64 with one database request per batch. The existing JavaScript key order
is carried into SQL as explicit ordinals; artifact locks still precede result
locks. Metadata, manifest-member, ownership and archive checks remain unchanged.
This reduces repeated database requests, not the evidence required for completion.
An older worker's late failure cannot recreate a retry after a replacement has
already staged that report. Archive references prefer the source report already
acknowledged by the hub, even if an earlier report is staged later.

When a worker report repeats earlier angles, the worker authenticates their
signed point content and stored attempts. Artifacts already recorded on the
worker volume can be reused. New angles still go through full ingestion.
Archives awaiting a cleanup acknowledgement keep their existing verification.

After a precise batch physically completes, the hub can add an accepted angle
to its public polar while other angles in the final report are transferring.
The final signed point, verified archive, reviewed classification and original
solver recipe must agree. If every original unit still holds its expired lease,
the hub checks the original promise and result owner again before publishing
into an empty result slot. Unresolved angles keep their own campaign state
and budget. Whole-batch settlement still checks all expected sources.

Transient compact-delivery failures receive a durable retry deadline; an exact
source conflict remains blocked instead of repeatedly occupying the transfer loop.
Other eligible sources can continue. A successful exact replay clears its own
failure record, not unrelated delivery failures.

The hub also returns a separately signed progressive archive-custody receipt after
the exact source attempt, generation-pinned verified blob, current archive and all
manifest-member associations are present. It names the source report, remote and
canonical attempt identities, and immutable archive identity. Unlike an accepted
point binding, it does not certify coefficients or fulfill the promise. Compact
deliveries without an archive return no custody receipt. Receipt verification uses
the existing registered-solver credential with a distinct receipt kind and signing
domain. Local deletion still requires the separate fresh generation-pinned restore
proof; receiving custody alone does not invoke cleanup.
The existing remote reclamation service discovers previously stored progressive
custody in a separate durable outbox. It excludes legacy accepted-point bindings,
requires a physically stopped terminal job without live continuation ownership,
authenticates the original source and custody, and registers the exact proxyable
remote archive reference. Only a fresh generation-pinned download read to EOF
with matching size and SHA-256 permits the native job-locked, manifest-checked
cleanup. Native acknowledgement and deletion intent make interrupted cleanup
restart-safe. Failed verification keeps local bytes and a bounded retry deadline;
successful reclamation never changes coefficients, classifications or promises.
Reclamation has one lifecycle-managed service, not a controller-tick trigger.
It continues immediately after a useful bounded batch, listens for archive changes,
and uses durable retry deadlines with bounded idle backoff for legacy work.
The eight-claim limit and fair legacy/progressive allocation remain unchanged;
shutdown waits for owned cleanup rather than abandoning it.
The worker verifies custody against its acknowledged source and prior compact hub
receipt, then stores it immutably and idempotently. Accepted-archive delivery uses
this record as a separate step before its existing fulfillment checks; cancelled
execution state is not changed by retaining a receipt.
After credential rotation, an exact receipt may be authenticated with the current
credential without replacing its original stored signature. Changed archive or
canonical identities remain conflicts.

Closed scheduling leases permit archive admission only for a previously retained
exact progressive source, original registered owner, physical case and manifest.
This does not admit an unacknowledged attempt or reactivate work. It can retain an
older attempt without changing an already fulfilled promise's selected generation.
Credential revocation and upload-capability expiry remain effective. See decision
`progressive-late-archive-custody-2026-09-07`.

Rejected or noncurrent worker attempts have a separate archive-only delivery path.
It claims an already acknowledged source, streams its actual local archive through
the existing broker, and persists signed custody without requiring accepted
coefficients or renewing the scheduling promise. Claims and bounded retry deadlines
are durable per source, so an unavailable archive does not repeatedly monopolize
the transfer pass. Existing accepted-current delivery remains on its fulfillment
path. Neither path treats archive custody alone as authority to delete local bytes.
Archive-only requests explicitly suppress canonical-point selection and promise
fulfillment even when the retained attempt's coefficients are eligible. The hub
requires a prior exact-source receipt and the real manifest plus brokered archive
for that mode; a later ordinary accepted publication can reuse the bound archive.
Disabling new remote computation does not strand retained-source archives; the
separate transfer-maintenance pause still prevents new archive claims.

Stored-media repair resolves chord and speed from the exact immutable setup
revision shared by the result and its source attempt. An unpublished display row
may still have empty physical fields; that must not prevent rendering the evidence
needed for publication. Missing or invalid setup values, foreign revisions and
conflicting present display values fail before rendering. Repair never fills a
canonical row just to bypass this check, and generated media does not turn invalid
CFD into an accepted polar point.
An imported manifest without its own evidence-base metadata may use the exact
current archive's owned bundle only when the manifest checksum, size, member link
and source ownership agree. Conflicting metadata, unsafe paths or missing archive
proof remain unavailable; immutable imported artifacts are not rewritten.
After verified media makes a stopped precise attempt acceptable, an exact
post-repair transaction may publish its unowned pending cell and complete the
matching current stage-3 gap or an unclaimed first completion retry. Pending
closure requires the exact existing retry marker, one finished failed attempt,
unspent original budget, and no recovery plan, budget extension or publication
recovery. It never creates a gap or claims another calculation. It rechecks the source, manifest, recipe, current
epoch and plan, latest attempt, physical stop and absence of newer ownership.
A durable evidence-reuse receipt records the recovery; the failed attempt history
and accumulated compute budget remain unchanged. Blocked or interrupted
publication leaves downstream repair finalization open for a later retry.
Remote publication also authenticates the exact registered signed point receipt,
locks its sender and settled promise, and verifies the original FULL transient
request. Historical URANS retains its actual transient provenance and immutable
setup, even when the older sealed recipe selected a steady solver; this is reuse
of the original evidence, never credit for a newly requested steady calculation.
Active promises, foreign owners, later attempts and stale selections block closure.
If a shared color scale changes before that publication finishes, discovery may
reopen the existing exact accepted repair for stale media. This exception requires
an unowned pending cell, an unfinished repair, the same current stage-3 source and
verified archive; it revalidates repair and cell ownership under locks. It does not
adopt unrelated accepted history or bypass the normal publication checks.

Migration 0193 repairs the exact recorded-history state in which both quarantine
tables and their dedicated guards are missing. It validates an intact schema
without replacing it and refuses unexpected partial or altered definitions.
Restoring schema objects does not recover lost incident history or establish
historical clearance; recovery still requires independently authenticated current
archive bytes and the normal exact-evidence checks.

Every received report now records a sealed source inventory, including an explicit
empty inventory when nothing was calculated. Exact duplicates listed as both points
and attempts share a source hash; different raw generations remain distinct, even
at the same angle and case name. Earlier sources remain inventoried when later
reports omit them. The index contains identities only, not replacement coefficients
or acceptance decisions. Existing reports are backfilled one at a time through
validated progress reconciliation without replaying an already applied running
state over a terminal job. Completion checks the historical set rather than only
the final report: every source needs an exact raw-evidence receipt, and every
declared manifest needs its verified archive and authenticated member set. Sources
without a declared archive remain raw evidence, not fabricated archive receipts.
An inventory alone does not prove retention. See decision
`progressive-remote-evidence-inventory-2026-09-07`.

Physical stop releases CPU ownership independently of evidence delivery. The worker
continues observing a stopped execution until it reads terminal output (or has an
exact never-started cancellation fence), rereading after the producer stop fence
to avoid freezing an earlier partial snapshot. Terminal result content then stays
immutable; new observation timestamps reuse the existing report. A later report
cannot replace or remove final result content. See decision
`progressive-remote-final-report-2026-09-07`.

The hub reconciles stopped executions after their progress reports have been applied.
It waits for historical raw evidence, declared archives, and separate publication
of accepted final points before recording terminal ingestion and settling units.
Stored early-RANS promotion metadata is recovered from the original report even
when the final report omits it; the normal exact-scope recovery planner validates
the trigger, attempted angles and intentionally unattempted remainder. Settlement
is idempotent, waits for pending fast fits where necessary, and does not invent
attempt rows for omitted angles. Reports replayed after terminal ingestion cannot
reopen the job. Cancelled or obsolete campaign scope releases its stopped units
without claiming that outstanding evidence was received.

Real archive transport and restore-before-reclamation, actual original-worker mesh
availability and two-host runtime proof remain integration work. Focused isolated
checks cover source identity, retry and cancellation, unconverged-evidence retention,
independent report delivery and evidence-to-stage settlement; these are not a
claim that remote production solving is enabled. See decision
`progressive-evidence-first-delivery-2026-09-07`.

Keep canonical physical setup, numerical recipes, execution policy, predictions,
observations and published model versions in separately owned records. Immutable
CFD evidence retains its exact mesh/numerical compatibility identity. Fusion has
a separate physical target: geometry and profile, flow state, reference geometry,
boundary/transition assumptions and hysteresis branch must match. Only explicitly
related fast and precise recipes contribute to that target.

Actual NeuralFoil output is stored as prediction data with package versions,
weight checksums, geometry-fit error, operating inputs and transition assumptions.
It is not OpenFOAM evidence. NeuralFoil analysis confidence is not a calibrated
aerodynamic standard error. Error-model calibration and its validation evidence
must remain explicit. Unvalidated models may be inspected as preliminary estimates
but cannot satisfy final numerical/uncertainty validation.

The progressive model combines a prior, a fast-method discrepancy and a
precise-method discrepancy. One independent anchor supports a regularized global
offset; two distinct angles support a slope correction; further points support
local changes. Drag is modeled in log space. Unsupported regions remain uncertain;
contradictions increase uncertainty rather than forcing an apparently exact fit.

When sparse fast-only anchors reverse the NeuralFoil low-angle lift trend, the
fit remains stored for method comparison but the public primary curve stays on
NeuralFoil. The publication state records the conflict and keeps the curve
preliminary until a matched full-polar reference is supplied; a precise anchor
or a source-preserving full-polar reference can replace that fallback through a
new fit generation.

Multiple real URANS histories across angles contribute jointly through disjoint
physical-time blocks. Weight irregular samples by elapsed time; account for
temporal correlation, drift and shared continuation lineage. More saved frames do
not automatically mean more independent information. RANS iterations are weak
numerical evidence, not physical periods. Statistical certification, numerical
convergence and eligibility to inform an estimate are independent classifications.
Divergent, corrupt, nonphysical, mismatched and startup-only data are excluded.

The engine exposes bounded joint fitting at `/predictions/progressive-polar`.
Fitted curves are persisted separately from solver results, together with exact
prediction and attempt references, source and model signatures, uncertainty
policy, and a replay manifest. The manifest references immutable raw histories
rather than copying their samples into every model revision. Excluded attempts
without measurements carry null coefficients, never replacement zero values.
New or removed source evidence, changed review verdicts, classifications and
stored history interpretations invalidate the current cache and any older fit
lease; the public reader falls back to the stored NeuralFoil curve until a fresh
fit is published. Replayed receipts, review-note edits and classification timestamp
refreshes do not invalidate an unchanged model.

The event-driven progressive service builds fit requests directly from stored
evidence. It avoids fitting an unchanged NeuralFoil-only prior, respects the global
stop gate, and does not run on a remote-solver instance. Overlapping histories
from one execution lineage are represented once, with excluded attempts retained
in the explanation. Actual retained histories are reduced into a bounded number
of time-weighted blocks; numerical iterations never become independent shedding
periods. Correlation time is used only when a stored interpretation supplies it.

The initial covariance and numerical-noise policy is explicitly unvalidated and
content-versioned. Its error floors are working assumptions, not measured solver
accuracy or a conversion of NeuralFoil confidence into physical uncertainty.
Displayed intervals remain conditional on that policy. A changed policy queues
replacement models rather than silently treating an older fit as current.
An assumptions-only refresh retains a separate reference to the last model whose
evidence is unchanged, together with the requested replacement policy. Public
curves and catalog metrics use that same model, with its original timestamp and
provenance, until replacement commits atomically. Internal stage admission still
requires a ready fit. Repeated requests for the same pending policy do not reset
bounded retries; a different policy supersedes the earlier lease explicitly.
Any source-evidence, classification, review, or interpretation change clears this
display reference immediately, as does a source-integrity failure. Ordinary
pending work never inherits a model through this policy-only path.
The optional version-3 estimator contract accepts `uncertified_fast_bias_std` in
Cl, log(Cd), and Cm units. It adds numerical-bias variance before the existing
method-noise floors for eligible, unaccepted, uncertified fast observations only.
Accepted CFD, precise observations, excluded evidence, and certified statistical
observations retain their existing treatment. Source acceptance is a separate
`accepted_cfd` field and must agree with stored classification; it is never inferred
from a stable force mean or a display label. The production request builder does
not enable this option, so requests without it retain the version-2 model and
legacy signatures, including old manifests that have no acceptance field.
Version 3 remains explicitly unvalidated; the current low-Mach transfer study is
not permission to apply it to all angles, numerical recipes, compressible flow,
or Mach-3 targets.
The offline held-out evaluator accepts the same history reduction policy and
bounded joint histories as live fitting. Version-2 measurements retain the
contributing time windows and rejected sources alongside coverage and interval
width. Accepted-CFD references must declare their evidence and lineage identities;
references cannot reuse a fitting result, attempt, lineage or history artifact,
including across evaluation cases. These checks establish separation of declared
sources, not statistical independence or a physical accuracy certificate.
The file loader authenticates reference artifact bytes; a source-specific loader
must still establish that reference numbers and history samples match those bytes.
Existing point-only experimental inputs remain supported. Every measurement
remains explicitly unvalidated until the separate calibration work is complete.
Main-loop activation, shared Compare/ranking/export integration and real CFD
deployment are verified separately from these offline measurements.

`scripts.materials.measure_retained_polar` rehydrates a checksum-pinned stored
fit manifest from its exact retained attempt histories. Before measuring anything,
it reproduces the stored request signature, fit signature, contributors and curves.
Accepted-reference comparisons remove the reference job and all attempts from
its unit lineage. Reports retain prior-only and remaining-evidence measurements,
including worse errors and wider intervals. Shared initialization ancestry,
reference numerical error and population-wide accuracy are not established by
this retrospective check. Its isolated output includes the original source
bytes and never changes campaign data or the production uncertainty policy.

The current model also returns a versioned next-point acquisition estimate.
It integrates conditional covariance reduction over the requested angle grid,
with trapezoidal weights for irregular spacing and equal relative contributions
from lift, log drag and pitching moment. A separate supported-angle envelope
term accounts for extending coverage. These are model-based estimates under
fixed current hyperparameters, not measured improvements in aerodynamic accuracy.
Every new real observation refits the model before another adaptive decision.

For campaigns still using adaptive FAST selection, the stage controller
waits until every initial fast anchor in the finite generation has settled
and every bound engine execution has a physical-stop
receipt. Adaptive decisions retain the exact model and measured cost evidence;
cost uses the upper median of cumulative durations, counted once per execution
attempt rather than once per history update. Temporary fit work cannot silently
close the stage or block another ready campaign. Terminal fitting gaps remain
explicit and allow the precise stage to proceed.

Precise-stage closure requires the entire sealed requested angle list to be
settled. Gaps produce an attention state, not a completed polar. Campaign
completion is reconciled separately after pending profile-expansion requests
settle, so a completed generation cannot strand its campaign. Paused campaigns
remain paused; cancelled campaigns and obsolete calculation epochs do not
advance. These paths pass database integration checks, but live CFD admission
and production deployment are not yet activated.

Claims which expire before any engine job is bound are recovered separately.
They can retry once without inventing solver time or evidence; exhausting those
bounded claims leaves explicit gaps. Expired claims already bound to jobs are
never reclaimed by this path. An evidence-free fast gap does not wait forever
for a fit which requires CFD evidence. The service includes unbound lease expiry
in its next wakeup while preserving the normal scheduling stop controls.

## Numerical methods and priorities

OpenCFD 2606 remains the pinned CFD distribution. Fast versus precise is numerical
fidelity, not a synonym for RANS versus URANS. Non-reacting air through Mach 3 is
in scope; adding support does not silently add new conditions to existing campaigns.

- Low Mach, with adequate local sonic margin: `simpleFoam`, with bounded
  `pimpleFoam` fallback where actual unsteadiness requires it.
- Compressible subsonic/transonic flow below Mach 1.2: `rhoSimpleFoam`, appropriate
  transonic settings and `rhoPimpleFoam` fallback. Shock-related fallback must be
  diagnosed, not selected from iteration count alone.
- Mach 1.2 through 3: `rhoCentralFoam`, with suitable energy/thermodynamic models,
  shock-compatible discretization, mesh and time-step control. Newly materialized
  fast recipes use local pseudo-time RANS, first-order upwind reconstruction,
  a wall-function target y+ of 40 and at most 5000 iterations within the same
  900-second per-anchor allocation. Precise work retains physical-time integration
  and its requested mesh. The requested y+ is not a measured wall-resolution result.

Primary pressure-based RANS does not become accepted merely because SIMPLE stops
at its first residual convergence. Within the original iteration cap and shared
active-time allocation, the producer can continue in 200-iteration segments until
the existing raw Cl/Cd/Cm hold test certifies stability. It changes complete
dictionaries atomically between stopped solver processes, retains each segment's
settings and native log, and restores the original setup afterward. Forced-URANS
initialization and density-based calculations do not use this continuation.
Missing hold proof leaves the attempt provisional; it also excludes those fields
from accepted warm-start donors. Mesh reuse is unchanged.

Local-steady density recipes may explicitly set `localTimeStepSmoothing` on the
solver profile. This finite numerical value lies between zero and one; omission
or null preserves the historical inverse-step smoothing coefficient of 0.02.
The fast recipe, immutable execution snapshot and generated `numericalExecution.json`
record the value. Non-default values have a separate numerical compatibility
identity, while omitted, null and explicit 0.02 remain physically/numerically
compatible with the legacy default. This is not a material or boundary condition.
Profile copies preserve the setting without modifying the source profile.

An explicit value travels as `solver.local_time_step_smoothing` with
`expected_local_time_step_version: 1`. Hub and remote admission wait for that
capability without consuming an attempt; the client rechecks it before submitting,
and the API and worker reject mismatches before CFD. Before a new dispatch, the
gateway also requires matching numerical-capability replies from every worker
currently serving the exact engine pool. An old, missing or mismatched worker
cannot authorize the new setting merely because the gateway is up to date.
This check precedes durable registration and dispatch; an already registered
idempotent replay does not require currently available workers. Physical-time and other
solver recipes do not inherit this local-steady setting, including URANS recovery.
The option alone does not change existing sealed campaign recipes. It does not
increase the Courant ceiling, iteration/time allocation, thermodynamic bounds or
convergence tolerance, and numerical convergence is not physical validation.

New campaigns record an explicit fast local-step policy: the selected profile's
value, or 0.2 when it is unspecified. Existing campaigns do not receive this
default silently. The operator command
`adopt-progressive-local-time-step CAMPAIGN_UUID 0.2 --dry-run` previews an
append-only policy record; `--apply` requires admissions paused and affected
attempts physically stopped and settled. It changes no generation, completed
calculation, evidence, prediction, curve, attempt count or time budget. Unrelated
low-Mach work and unsteady recovery remain untouched.

Each future eligible fast density-solver attempt pins the exact policy record
when leased. Job materialization reads that immutable claim rather than the
latest policy, so a later policy change cannot retarget an older request.
Numerical recovery derives from the actual executed recipe and removes this
local-steady setting before physical-time URANS. Normal plan edits inherit the
policy; selecting a different solver profile resolves its explicit value or the
new-campaign default. Later profile enrollment, including completed campaigns,
uses the policy without replaying previously completed work. Cancelled/archived
campaigns cannot adopt a new policy, and adopting on a paused campaign does not
resume it. Numerical policies are preserved configuration during a solver reset;
individual execution claims remain disposable solver data.

Every density-based cold angle clears only mutable time, processor and
postprocessing directories before writing its own initial state. The shared mesh,
previous angle archives and raw logs survive; pressure-based warm marching is
unchanged. Parallel local-steady iteration counts come from the conserved-field
residual coordinate, not the preparation/reconstruction program's `Time` lines.

The isolated local-step test graphs prepare owner-writable output directories
before the native deployments run. Compose must not create those host paths as a
different user. Source-mounted native verification fingerprints the loaded source
tree separately from its base image and authenticates every archived manifest
member; its solver histories remain private diagnostics, never campaign results.

Potential-flow initialization supplies only a proposal for the initial velocity, not
compressible CFD evidence. Its complete finite vector field must fit the selected
gas's available stagnation enthalpy above the material's minimum temperature.
An inadmissible proposal is retained with its checksum and measured peak, while
the exact original freestream velocity is restored. Pressure, temperature and
material properties remain unchanged. The producer does not clip velocities or
extend the gas model's temperature range. This necessary energy check does not
certify convergence or aerodynamic accuracy.

Pressure-based initialization runs in a separate temporary case, with a fixed
inlet velocity and gradient outlet used only for the auxiliary potential solve.
Only an admissible internal velocity field is transferred back atomically; the
physical CFD velocity boundary entries, pressure, temperature and material remain
unchanged. A failed native command remains a failure, not a successful fallback.
Every cold attempt has its own directory under `pressure_initialization`, with
the proposed/applied velocities, original physical fields, auxiliary dictionaries,
raw log and receipt. The case-level receipt is a latest-attempt index; immutable
older receipts remain in their attempt directories. Verified legacy receipts are
preserved before advancing that index. Corrupt or unrelated earlier evidence is
not silently replaced.

The native `pressure-init-reproduction` deployment replays the checksum-pinned
LWK 79-100 production request in an isolated, non-uploading workspace. The fixture
adds only a trailing newline to the retained JSON export. Its diagnostic can use
50 or 1500 CFD iterations and continues to the second angle after rejected CFD;
that diagnostic choice does not change production promotion or acceptance rules.
Successful initialization or a converged diagnostic case is not an airfoil
accuracy or uncertainty-calibration certificate.

Local pseudo-time advances individual cells with numerical steps to seek a steady
solution; its iteration coordinate is never a physical URANS history. The sealed
recipe and derived solver snapshot identify the time coordinate, and local/remote
job composition rejects a mismatched wave. Accepted local-steady CFD requires a
native version-2 certificate corroborated by 100 consecutive normalized update
residuals for density, momentum, total energy, k and omega. A force plateau or
bounded oscillating mean alone cannot certify this mode. Nonconverged informative
iteration histories may only contribute to the separately labeled estimate.
An explicitly diagnosed unsteady recovery changes the immutable time coordinate
to physical time rather than relabeling local iterations as seconds.

Cold density-based local-steady attempts use at most 50 initial updates with
local Courant capped at 0.25 before returning to the requested effective limit.
This is part of the same iteration and active-time allocation, not an extra
calculation budget. Seeded starts, already smaller limits and physical-time
calculations are unchanged. Stage settings and raw logs are retained, and complete
control dictionaries are replaced only between stopped solver processes.
Continuation requires the exact saved iteration and restart fields; missing or
incompatible state cannot silently restart the allocation. Startup success alone
does not satisfy any CFD acceptance criterion.

The real high-Mach controller check demonstrates a prior followed by two-angle
refinement from unconverged numerical histories, not aerodynamic accuracy or
accepted Mach-3 CFD. Mesh/model validation and uncertainty calibration remain
necessary. Density-based upwind requests now select upwind reconstruction for
all density, velocity and thermal fields, including conservative retries.

Mach, density, energy and force normalization come from the same physical gas
state. Keep fully turbulent SST targets compatible with forced-transition priors;
natural-transition assumptions are separate targets. Unsupported roughness is not
silently replaced with a smooth-wall baseline. AeroSandbox compressibility
corrections are low-fidelity priors, not validated shock solutions.

The material-to-request adapter uses the explicit material-owned gas model when
selected, preserving it in immutable setup snapshots. It supports sourced NASA7
heat capacity and independent polynomial viscosity/conductivity. Without that
model, the legacy adapter remains a calorically perfect approximation derived from
reference density and sound speed; it rejects tabulated viscosity rather than
silently fitting or extrapolating it. The seeded Air record is not automatically
replaced by the audit model. Production model installation and physical validation
remain separate from the implemented persistence and request contract.
Compressible request validation also checks that the declared NASA7 upper
temperature can contain the freestream enthalpy plus its kinetic energy. It uses
the supplied variable-heat-capacity enthalpy, not a constant ambient gamma, and
rejects an insufficient material range before case staging. This adiabatic
stagnation preflight does not prove that local expansions or numerical excursions
remain inside the lower/upper material bounds during a calculation; live-domain
validation remains required. The physical relation is documented by NASA Glenn's
Conservation of Energy guide:
https://www1.grc.nasa.gov/beginners-guide-to-aeronautics/conservation-of-energy/.

The pinned OpenCFD 2606 source registers Sutherland transport with JANAF calorics,
perfect-gas density and sensible internal energy. Its JANAF temperature limiter
warns and clamps outside the declared range; selecting that model alone would not
prove that a Mach-3 trajectory remained within its validated material range.
The explicit engine request contract accepts sourced NASA7 coefficient sets
with Sutherland or polynomial transport, uses temperature-dependent heat capacity
for sound speed, and writes the matching JANAF dictionary. The worker registers
the polynomial/JANAF combination through the pinned OpenCFD templates. Input
validation checks both polynomial
branches, including interior minima, and refuses temperatures outside their bounds.
The declared join tolerance checks heat capacity, enthalpy and entropy continuity;
it is a numerical input constraint, not a claimed error bound on real air data.
Material persistence, source-fitted properties and live JANAF-clamp rejection are
connected and exercised by isolated native and controller checks; this is not
physical Mach-3 polar validation or production rollout. See
[the material model and its verification limits](air-material-model.md).
Analytic test coefficients are isolated fixtures and are never installed as catalog data.
The exact source contracts are
[psiThermos.C](https://gitlab.com/openfoam/core/openfoam/-/blob/481094fdf34f11ed6d0d603ee59a858a0124236d/src/thermophysicalModels/basic/psiThermo/psiThermos.C)
and [janafThermoI.H](https://gitlab.com/openfoam/core/openfoam/-/blob/481094fdf34f11ed6d0d603ee59a858a0124236d/src/thermophysicalModels/specie/thermo/janaf/janafThermoI.H).

Every polar receives two separated initial fast anchors before already-covered
polars receive extra anchors: near predicted zero lift and best lift/drag, snapped
to the requested grid. Additional anchors maximize normalized integrated
uncertainty reduction per measured compute cost. Initial defaults are at most
eight angles, a five-percent marginal-gain stopping threshold, and fifteen minutes
of active solver time per anchor across an initial attempt and one diagnosed retry.
One additional fifteen-minute same-case continuation may be admitted only when a
preliminary URANS attempt stopped at the wall budget with an exact saved case and
force history. The continuation is a separate immutable attempt, uses the live
URANS recovery capability, and remains subject to the existing certification and
informative-history gates. Flat, material-domain, numerical-recovery-exhausted,
and no-case evidence never receives this extension. Bounded failures close the
fast pass with explicit gaps, allowing precise work.

A validated material-domain failure remains rejected evidence and never becomes
a polar point. When the failed recipe is exactly `rhoSimpleFoam`, the controller
may admit one targeted recovery for that same airfoil, condition and angle using
`rhoPimpleFoam` (preliminary fidelity in stage 2, full fidelity in stage 3).
The original failure and its checksum remain immutable; the retry is allowed
only after the execution stop is proven and only real, independently valid
evidence can settle the unit. A second material-domain failure stays a gap.

The engine's `case_solver_budget_seconds` limits cumulative solver-command wall
time for one chord/speed/angle within a job, including initialization and retries.
Meshing, media and MPI decomposition/reconstruction do not consume that allowance.
`solver_active_seconds` reports measured cumulative time, not an estimated cost;
repeated snapshots of the same case must be reconciled by their cumulative value,
not summed. Durable cross-job budget reconciliation and stop acknowledgement remain
part of controller integration, not an inference from a lease timeout.

Allocation contract version two additionally supports `case_solver_allocations`:
one exact chord/speed/angle and remaining active-time limit for every requested
case. It is mutually exclusive with the shared scalar budget. Both API and worker
check `expected_solver_budget_version` before CFD; missing or mismatched capability
holds progressive admission without spending a case attempt. Historical uniform
request/evidence decoding remains available but does not authorize an unproven
engine to run the campaign. A capable worker can march a partly spent
retry beside a fresh sibling without shortening either allocation. Initialization
and recovery share each case's own cumulative counter, and live/final evidence
must acknowledge that exact allocation. Separate immutable recovery plans preserve
the original numerical recipe, exact parent execution and diagnostic evidence.
Only a structured hard RANS failure at inclusive zero through five degrees in a
continuous request promotes that original angle list to preliminary URANS.
Other eligible failures remain targeted; infrastructure and deterministic mesh
failures never establish an unsteady diagnosis. Omitted angles have no invented
RANS evidence, and all replacement requests retain the original mesh settings.

Compute policy `progressive-compute-v2` keeps fast work and ordinary retries limited
to two submissions. A current campaign may receive one additional,
budget-bounded completion retry for a terminal no-evidence, non-informative
fast, or unresolved precise cell. It applies only to those exact gap reasons,
preserves all prior attempts, and never turns missing evidence into a success.
Older sealed policies cannot acquire any other new submission.
During precise
work, an accepted preliminary URANS result from original-sweep recovery may
authorize exactly one third submission for full URANS verification. That separate
immutable plan does not add solver time: all three submissions share the original
physical-case allocation. Rejected preliminary evidence, exhausted allocations
and unsupported recovery remain explicit gaps. Preliminary URANS alone cannot
complete the precise stage. Controller fixtures cover this sequence; actual
engine/controller recovery, scientific validation and distributed execution are
still required before production readiness.

Engine cancellation now distinguishes an accepted cancellation request from a
verified execution stop. A worker-side stop proof requires a durable cancellation
marker or terminal result, the original process namespace, an available exclusive job-execution lock,
and a readable process inventory with no remaining job children. The API accepts
only the final, post-revocation reaper's exact-job proof. Missing, older or
unreadable evidence leaves `execution_stopped` false; sending a signal alone is
not completion. Cancelled redelivery does not restart work or replace its recorded
owner. Naturally completed jobs use `/jobs/{id}/execution-stop-proof` to inspect
their worker without cancelling or changing their results.

A newly queued job also has an explicit never-started marker. Before physical
work begins, the worker records its actual namespace and consumes that marker.
Cancellation before the first worker starts can therefore use the exact
never-started marker, exclusive execution lock, pending/cancelled status and empty
strict process inventory instead of inventing a previous execution owner.
The proof identifies this distinct basis. Missing markers, wrong job identities,
running status, terminal-result substitution, unknown namespaces or remaining
children still refuse a stop proof; cancelled broker redelivery cannot launch work.

Progressive requests allocate one UUID before submission and retain the exact
transport request. Gateway registration serializes dispatch with cancellation;
identical replay cannot enqueue again, and changed content cannot reuse that UUID.
Dispatch and cancellation receipts survive ordinary job-directory retention in a
separate submission registry. The explicit solver-domain reset clears that
registry together with the other disposable runtime state.

Interrupted submissions retain their unit and result ownership across sweeper
restart. After the submission grace period and lease expiry, recovery fences that
exact UUID, including a request that never reached the gateway. No-start proof
permits one bounded retry without inventing CFD attempts or elapsed solver time;
any retained solver attempt contradicts that proof. A started execution remains
bound until its final histories are ingested. Missing cancellation acknowledgement,
unavailable process inventory and mismatched identities never release units.
This recovery is integrated into reconciliation. Startup runs the event-driven
baseline, fitting and stage service alongside controller reconciliation. Both
services share shutdown ownership, and either service failing or exiting early
stops and awaits its peer before the database closes. The controller tick now
fills local capacity exclusively through progressive CFD admission, preserving
hazard, disk, engine-health and capability checks. It does not fall back to old
automatic campaign or continuous-polar admissions when progressive work is not
ready. Assigned remote jobs have a dedicated admission branch; existing standalone
remote work retains its own non-campaign path. Remote reconciliation and transfer
maintenance remain live. Full remote artifact ingestion and real-engine verification
of bounded precise recovery are still unfinished.
Explicit administrator point-correction requests retain their separate targeted
lane and share the same CPU capacity; this does not reopen automatic legacy
campaign or continuous-polar scheduling.
Transient CFD is claimed only when the gateway reports the exact pinned unsteady
contract. Unknown or mismatched capability leaves those finite attempts untouched
while compatible steady targets can still use available CPU slots.

The progressive admission entry point now composes and reserves a whole fast or
precise polar under the existing scheduler lock, then submits its stable UUID
through the ordinary serialized hazard gate. It shares the same CPU capacity
calculation as the controller and checks paused, disk-blocked and remote-only
states before claiming. Unavailable composition rolls back without consuming a
finite attempt. An ambiguous dispatch retains its reserved slots. Campaign jobs
without the progressive execution contract cannot fall back to legacy admission.

Bound progressive jobs reserve their actual CPU allocation until the exact engine
execution has a persisted physical-stop acknowledgement, even if a coarse job or
attempt status says cancelled, failed or done. That proof releases CPU capacity,
not evidence ownership: terminal histories must still be ingested before the units
settle. Legacy jobs retain their existing reservation rules. Progressive failures
and cancellations never enter legacy missing-job retries or cancellation handlers.
An unexpected acknowledged engine identity remains quarantined with its reservation;
the controller must not poll, cancel or ingest an unrelated execution to clear it.
Status/result identity mismatches likewise cannot establish completed evidence.
Cancelling a generation finishes only unbound claims immediately. Bound attempts
remain owned until stopped, including submissions with no acknowledgement yet;
obsolete scope bypasses the normal submission grace period to obtain that proof.
A replacement generation cannot start the same campaign/physical target while
any earlier generation still owns an unacknowledged physical execution.

Each measured case outcome can now acknowledge the versioned per-physical-case
budget actually enforced by the engine. The controller verifies its exact limit
against the immutable request and remaining allocation before persisting it with
the evidence receipt. Exhausting that guarded angle blocks further work on the
angle without cancelling its siblings. Missing guard evidence retains conservative
whole-job cancellation; obsolete campaign ownership still cancels regardless of a
guard. Neither guard acknowledgement nor a fitted curve replaces the final
whole-job stop and ingestion requirements. Nonblocking elapsed-time snapshots now
pass through the worker heartbeat and exact-job status API with their original
observation time. The controller stores them separately from solver evidence,
checks the physical case and budget allocation, rejects changed replays and
decreasing counters, and combines runtime and final durations by cumulative
maximum rather than addition. A progress-only case never becomes a polar point.
Runtime guard acknowledgement protects sibling execution at the case limit while
final ownership release still waits for physical stop and evidence ingestion.
Production admission and distributed runtime verification remain unfinished.

Stop acknowledgements are persisted immutably against the exact epoch, engine job
and unit tokens. Unit settlement waits for both this proof and terminal ingestion.

### Explicit recovery after a late hub stop acknowledgement

The operator command `apps/sweeper/src/progressive-worker-late-stop-recovery-cli.ts`
stores exact historical URANS originals when their previous retained-storage
request reached the hub before its physical-stop acknowledgement. It is separate
from ordinary outbox replay and automatic retry. Its only eligible failure text is
exactly:

```text
Stopped progressive storage delivery failed (409): Stopped storage requires closed ownership and its exact stop acknowledgement
```

Use one manifest per execution, with 1..8 exact points. The SD7062/SD7003 recovery
requires two separate manifests for the six originals, bound to their actual
signed final reports (844 or 1188); obtain each execution's association from its
retained records rather than guessing which final report belongs to it. Manifest
fields are:

For operator predictability, use one point per command when archive delivery is
also progressing. The two-minute deadline is shared by the whole command, its
report reads, revalidation and retained-storage sends; it is not a separate
budget for each point. A long archive upload can therefore occupy that shared
window while its durable claim remains active. Wait for that archive progress or
retry deadline, then perform a fresh exact dry-run instead of starting another
late-stop command against the same execution.

```json
{
  "version": 1,
  "executionId": "EXECUTION_UUID",
  "promiseId": "ORIGINAL_PROMISE_UUID",
  "assignmentSignature": "ASSIGNMENT_SHA256",
  "finalReport": {
    "sequence": null,
    "reportContentSignature": "FINAL_REPORT_SHA256"
  },
  "points": [{
    "resultId": "ORIGINAL_WORKER_RESULT_UUID",
    "resultAttemptId": "ORIGINAL_WORKER_ATTEMPT_UUID",
    "pointContentSignature": "POINT_SHA256",
    "failedReport": {
      "sequence": null,
      "reportContentSignature": "ORIGINAL_FAILED_REPORT_SHA256"
    }
  }]
}
```

Replace the uppercase strings and both null sequence placeholders with the exact
stored identities and integer sequences. The failed sequence must be the
sequence actually recorded in the delivery failure, even when it differs from
the final sequence. Both sequences must have acknowledged, staged associations
to the same original result attempt and point signature. Both complete signed
reports must contain the same physical point, engine identity, mesh version and
evidence. Missing associations cause refusal; a later sequence alone proves
nothing. Stored attempts must already be done, solved, valid, converged URANS
with finite coefficients. This command never changes those classifications.

Run the command in the registered worker environment:

```sh
pnpm --filter @aerodb/sweeper exec tsx src/progressive-worker-late-stop-recovery-cli.ts --manifest /operator/late-stop.json --dry-run
```

Dry-run is the default and creates no delivery claim, receipt or requeue. It uses
the existing authenticated archive broker and the registered assignment GET with
`lateStopStorageSequences` to authenticate the failed and final hub reports, the
exact final stop proof, and the hub stop row's actual `acknowledged_at`. That
timestamp must be strictly later than every selected failure's `updated_at`;
worker report receipt time and proof `observed_at` cannot substitute for it.
Timestamp comparison retains database microseconds. Both owners must be closed
and their promise cancelled, transfers unpaused, and worker registration and
original submission authorization intact. Active ingestion/delivery/archive
claims, active unit leases or settlement ownership, foreign ownership and
pending import conflicts refuse inspection. Existing stopped-storage ownership
rules still govern admission; later owners and published selections are never
updated by this operation.

The stop writer stores the signed `stopProof.observed_at` text directly as a
PostgreSQL `timestamptz`; it must not pass through JavaScript `Date`, which
would discard sub-millisecond digits. Existing rows written by the old writer
may use the narrowly versioned `legacy-js-date-ms-v1` projection: after the
dispatch, stop proof and exact final signed report have authenticated, inspection
and admission accept the stored value only when it equals
`date_trunc('milliseconds', signed stopProof.observed_at)`. The signed proof
must contain four to six fractional digits for this legacy branch. This is a
deterministic historical projection, not a tolerance. In every case the
acknowledgement must be greater than or equal to the original signed
`observed_at` at PostgreSQL microsecond precision, and must be no later than the
current clock; comparing it only with a projected row is invalid. Stop rows are
immutable, so new writes preserve full precision without a schema migration.

Save exactly the returned `manifest` as the apply manifest, including its
`dryRun.inspectedAt` and `dryRun.manifestSignature`, and inspect the selection
before applying:

```sh
pnpm --filter @aerodb/sweeper exec tsx src/progressive-worker-late-stop-recovery-cli.ts --manifest /operator/late-stop-inspected.json --apply
```

The inspection expires after five minutes. Apply recomputes its exact state
signature, then revalidates ownership, both report associations, original
storage, failure timestamp/count, empty conflict IDs and authenticated hub stop
before every send. Active ingestion, delivery, archive and reclaim claims still
refuse the operation. A refusal before the retained POST is invoked restores the
exact original 409 failure row, including its count and timestamp, so it consumes
no storage send attempt. Once the POST is invoked, or when its outcome is
uncertain, the durable spent marker remains and must be resolved through receipt
history. The existing failure count must remain below five. Each send consumes
one attempt while keeping the original failure sequence and conflict state; there
is no generic requeue or promise/claim mutation. Only
`POST /api/sync/v1/retained-progressive-evidence` receives the pinned final source.
The existing retained admission and worker receipt recorder remain responsible
for accepting and storing it, and the response must contain the exact
`storageOnly: true` receipt with no import conflicts. Ordinary `/polars` delivery,
publication, selected CFD evidence and aerodynamic acceptance are unchanged.

A malformed receipt, cancellation, deadline or POST uncertainty stops the
remaining points and leaves the attempted failure durably spent without a forced
receipt. A definite refusal before POST invocation restores only the in-process
reservation's exact original row; a compare-and-swap mismatch leaves the spent
marker unchanged. The entire operation has a two-minute deadline. Earlier
authenticated receipts may already be stored when a later point is blocked;
inspect the per-point outcomes and actual receipt history. An uncertain exchange
may have stored evidence on the hub without returning a receipt, so never edit
failure text or insert acknowledgements to force another replay. Resolve it
through authenticated receipt history. These boundaries preserve the confirmed registered-owner,
immutable-evidence and historical-storage assumptions in
[security-assumptions.md](../security-assumptions.md).

### Terminal ingestion and settlement

The normal reconciliation pass performs these stop checks even while scheduling is
paused. Progressive jobs use a separate ingestion path: cancelled final histories
are retained after a physical-stop proof, omitted angles stay absent, and the legacy
RANS-to-URANS handoff cannot launch replacement work from that ingestion. A terminal
job status without a completed ingestion stamp cannot complete current-scope units.
The terminal selector also revisits closed-promise, un-ingested executions with
retained storage-only evidence. Their dispatch must match the original request,
their exact execution must have stopped, all reports must be applied, and every
reported source must have either its diagnostic receipt or physical archive.
Normal settlement still checks retention and preserves newer owners. After the
job receives its ingestion stamp, this recovery branch no longer selects it;
retained failed evidence never becomes accepted CFD through queue settlement.
Within the existing cohort and campaign precedence, the settlement selector
reserves two positions for these fully retained, unowned closed jobs after six
ordinary candidates. Unused positions return to the ordinary ordered backlog.
The 128-candidate bound and actual per-pass limits remain unchanged, so unfinished
imports cannot consume every settlement turn while archived jobs wait indefinitely.
Progressive workers publish through their dedicated compact-evidence and archive
services, never the legacy accepted-result publisher. A terminal worker report
may precede local point staging; that temporary absence is not an empty solve and
must not cancel the promise or create a legacy blocked-delivery receipt.
Compact evidence publication alternates a current, unexpired-promise priority
pass with a backlog pass. Staging chooses the newest eligible exact terminal
report before the newest ordinary active report; its fallback chooses the oldest
eligible exact terminal report, including active promises, before the remaining
FIFO backlog. Each pass attempts both
staging and delivery even if one fails; existing retry deadlines, exact-report
ownership and conflict checks remain unchanged. This is publication order, not
permission to accept a cancelled promise or change campaign-stage priorities.
The hub can recover an angle lost to that legacy publication race once, using
the authenticated cancellation reason and immutable final report it already
holds. `node --import tsx packages/db/src/recover-progressive-publication.ts
CAMPAIGN_UUID --dry-run` reports aggregate eligibility without exporting private
execution inventories; `--apply` records the correction and requeues eligible
fast-stage gaps. The normal controller creates a new execution and consumes an
immutable recovery claim. Original promises, attempts, recipes, measured time
and remaining budgets are unchanged. The one corrective attempt may exceed the
ordinary attempt-count limit, never the remaining-time budget; numerical recovery
plans and obsolete, finished, paused or cancelled campaign work are not reopened.
Total attempt counters retain the correction. The ordinary retry allowance
subtracts the one consumed corrective claim, so a publication repair does not
silently remove an otherwise available numerical or infrastructure retry.

Authenticated admins can inspect retained report metadata through
`GET /api/admin/retained-reports`. It searches profile names/slugs and campaigns,
uses lossless microsecond keyset pagination, and defaults to reports with source
records not yet received as point evidence. `includeDelivered=true` includes the
other retained reports. This is a read model over immutable reports, not a source
of accepted polar points. An exact execution, sequence and signature identify
the download; it revalidates the dispatch, report and inventory and returns the
stored canonical JSON with its content hash. Neither list nor download contacts
an engine, generates media, reactivates a promise or changes solver evidence.
If an exact remote promise was cancelled before all reported evidence arrived,
verified physical stop and drained final reports may close its scheduling attempt
as cancelled and its unfinished anchors as explicit gaps. This does not mark the
job ingested or accept its missing values: reports, existing evidence, delivery
conflicts and remote archives remain retained. Active, expired and fulfilled
promises still wait for normal evidence ingestion; missing archives alone do not
qualify for this cancellation path.
An explicit numerical-policy adoption does not hide the old curve's contributors.
Their exact stored evidence remains publicly reachable only through the immutable
adoption receipt to a current-epoch, current-plan, non-cancelled successor with
the same physical target. Ordinary cancelled generations and cancelled campaigns
do not acquire this exception; scientific acceptance is unchanged.
Under measured storage pressure, the worker's existing retention service can
strip optional restart copies from an exact stopped execution. It authenticates
the immutable worker report and refuses live continuations and ingestion owners.
The engine then verifies every local archive before stripping any shared mesh or
case state, under its producer lock. All archives, raw evidence, stored media and
unresolved delivery records remain; this operation is never whole-job deletion.
Transient retrieval failures remain retryable and do not consume a running job's
completed-case publication counter.
Informative fitted evidence may complete a fast anchor, but precise work requires
accepted stored RANS or full-URANS evidence; an estimated curve alone cannot complete
it. Diagnosed infrastructure failures and immutable numerical recovery plans may
receive bounded retries with measured budget remaining. Exhausted, uninformative
and unresolved cases remain explicit gaps rather
than invented successful points. Adaptive stage advancement, main-loop activation
and distributed-runtime verification remain controller work.

Compressible requests carry an explicit gas law, pressure/temperature state,
solver family and pinned turbulent Prandtl. Density and viscosity must agree with
that state. The runtime selects pressure-based or density-based commands without
changing the shared engine dialect. Density-based runs skip pseudo-steady and
incompressible potential-flow initialization. These routing contracts have focused
regression coverage; real numerical canaries and Mach-3 accuracy validation remain
separate readiness requirements.

The isolated `progressive-numerics` development deployment executes AG24 integration
smokes at Mach 0.72, 0.9, 2 and 3 using the real OpenCFD runtime. Its numerical
containers have no network, broker or production credentials; a separate read-only
artifact server exposes the retained case directories. Every invocation creates a
new directory rather than overwriting an earlier failed run. Mesh checks use the
production quality gate, retain anisotropy warnings and refuse incomplete verdicts.
Receipts record measured solver time, finite force-sample counts and mesh diagnostics,
and explicitly state that converged polars have not been validated. The transient
smokes integrate only one microsecond: passing them establishes executable dictionary
compatibility, not settled flow, shock accuracy or a publishable polar. These checks
do not replace the representative physical validation described below.

Precise work covers every original requested angle, prioritized by missing data,
uncertainty, stall and drag rise. A steady solution need not become URANS.
Distinguish periodic, stationary aperiodic and drifting behavior. The initial
twelve-hour ceiling is finite; continuation requires measured quality progress.
Exhaustion remains unresolved work, not successful campaign completion. Reuse
compatible meshes and warm starts. Benchmark physical cores versus SMT/MPI by
useful throughput rather than assuming nominal thread count means equal capacity.
Where the older adaptive policy permits a fast-stage transient fallback,
it uses four solver processes by default. An operator benchmark may set
`SWEEPER_PROGRESSIVE_FAST_SOLVER_PROCESSES` to a
value from one through eight; the setting is capped at eight, applies only when
the immutable setup does not specify a process count, and leaves
precise-stage jobs unchanged. A separate benchmark may set
`SWEEPER_PROGRESSIVE_PRECISE_SOLVER_PROCESSES` from one through eight; it is
also capped at eight and applies only when the immutable setup does not specify
a process count. Precise transient jobs also default to four processes.
The `progressive-cfd-v1` contract always marches one shared-mesh lane with
warm starts and `case_concurrency=1`. The legacy
`SWEEPER_PROGRESSIVE_PRECISE_CASE_CONCURRENCY` benchmark override is ignored;
it cannot enable parallel lanes. The CPU reservation and short-work cost use
the process count for that one lane. Process-count settings affect only newly
admitted jobs. Compare
accepted points per hour, solver seconds per accepted point, CPU utilization,
and failure dispositions before adopting a higher value.

The backend also exposes an opt-in `progressiveFastV2BenchmarkRecipes` helper
from `@aerodb/db`. It accepts one immutable setup snapshot and an optional
curvature value, and it only succeeds when the snapshot Mach number is in the
existing low cohort (`0 <= Mach < 1`). It returns the current NeuralFoil and
precise recipes unchanged while applying a smaller mesh, fewer fast iterations,
looser fast tolerance, and upwind momentum to the benchmark fast recipe. The
fast recipe carries `publication: "benchmark_only"`; evidence from that recipe
is excluded from fitted public polar inputs, so it cannot silently replace a
published curve. The normal `progressiveRecipes` and campaign materialization
path continue to select the current fast recipe.

An isolated benchmark runner can invoke it as follows:

```ts
import { progressiveFastV2BenchmarkRecipes } from "@aerodb/db";

const recipes = progressiveFastV2BenchmarkRecipes(snapshot, curvature);
```

For a concrete isolated launch, select no more than 32 profiles and conditions
from an existing campaign. The command creates a separate idempotent benchmark
campaign with two benchmark-only generations: current fast and fast-v2. It
requires reusable NeuralFoil baselines, creates stage 1 and stage 2 work only,
and refuses any precise stage or precise job:

```sh
corepack pnpm --filter @aerodb/db benchmark:fast-v2 -- \
  --launch \
  --benchmark-id low-mach-fast-v2-2026-01 \
  --source-campaign-id CAMPAIGN_UUID \
  --profile-id PROFILE_UUID_1 --profile-id PROFILE_UUID_2 \
  --condition-id CONDITION_UUID_1 --condition-id CONDITION_UUID_2 \
  --output /tmp/low-mach-fast-v2-launch.json
```

It reads the source snapshots and angle intent, rejects Mach 1 or higher, and
does not alter the source campaign or its precise jobs. The output includes the
new benchmark campaign id and a live report. Poll the real stored active
seconds, accepted evidence rate, and coefficient deltas later with:

```sh
corepack pnpm --filter @aerodb/db benchmark:fast-v2 -- \
  --report \
  --benchmark-campaign-id BENCHMARK_CAMPAIGN_UUID \
  --output /tmp/low-mach-fast-v2-report.json
```

The report separates cumulative active-time cost, including failed retries, from
paired first-pass cost at the exact same physical target, angle, purpose and solver
regime. Initial and adaptive points are reported separately. First-pass timing
uses each unit's earliest attempt and requires terminal retained evidence; failed
attempts remain included, and its cost ratio is not an equal-accuracy speedup or
wall-clock throughput.
The subset with eligible evidence on both sides has a separate paired cost ratio.
Coefficient differences use only eligible retained evidence at the exact same
target and angle, with stable result/attempt ids; convergence or agreement between
recipes does not certify physical accuracy. Failed, unfinished, missing and
uninitialized work remains explicit. Partial pairs may be inspected, but a final
comparison stays unavailable or inconclusive until both variants finish with
matching coverage and eligible evidence; no interpolation or fabricated aggregate
fills a gap. Imported scalar elapsed totals cannot establish paired timing.
Both benchmark generations are excluded from public polar fitting, and report
files are created with exclusive mode so an existing artifact is never overwritten.

## Catalog growth and lifecycle

Database-owned enrollment detects public/admin uploads, bulk imports, sync and
direct SQL insertions. It is restart-safe and idempotent. New profiles join finite
sealed expansion batches without rerunning old results or continually resetting
an in-flight stage. Materialize from campaign intent, not whichever solver points
survived a reset. Preserve original intentional profile exclusions.

Active and attention campaigns expand. Completed campaigns reopen only additional
work. Paused campaigns acquire pending scope but stay paused. Cancelled and
archived campaigns neither schedule nor reactivate automatically; they catch up
after explicit reactivation. Unarchiving does not itself un-cancel or unpause.

## Reset and rollout

Stop both hosts' admission and result writers before the reset. Restore-test a
configuration-only export outside GCS, retaining geometry, campaign identity,
membership, conditions, original targets, plan/lifecycle history, reusable setup,
authentication, remote registration and connection credentials.

Delete old solver rows, artifacts, caches, recovery work, deliveries/promises,
queues, live cases and old solver database backups. Delete all live and noncurrent
objects in the dedicated GCS bucket without changing bucket/IAM/soft-delete policy.
Soft-deleted generations expire according to that retained policy. Generation
fences reject delayed old results. Append reset/replan history and reset execution
counters without pretending the historical campaign request never existed.

For a cleared solver domain, `packages/db/src/prepare-progressive-reset-cli.ts`
reads an exact campaign id, expected plan revision, material id, sourced gas model
and source reference from standard input. Run `--rehearse` to execute the entire
transaction and roll it back, then `--apply` against the same unchanged target.
It requires disabled admission and no existing solver data or campaign requests.
It appends an unchanged campaign plan with reset provenance, resolves new material
snapshots without altering historical revisions, and restores requested angles
using the existing symmetry rules. Changed operating or numerical setup values
require an explicit replan rather than being silently adopted.

Deploy the same tested pushed-master revision to the VPS and hz-solver2 using the
canonical deployment wrappers. Restore their deployment roles and verified capacity,
prove real distributed work, incremental evidence ingestion and public curve updates,
and do not call the implementation complete based on unit tests alone.

### Lossless report storage rollout and recovery

This procedure preserves report history, solver results, signatures, sequence,
acknowledgements and source inventories. Migration `0198` adds shared immutable
result payloads; its storage switch defaults to disabled, so applying the schema
leaves existing writers inline. Upgrade and prove every full-result reader on
both hosts before activation, including worker publication, hub ingestion,
terminal settlement, evidence downloads and the separately owned
restart-retention reader. Keep cheap status/identity predicates on raw envelopes.
The [storage design and caller audit](progressive-report-payload-storage.md)
lists the exact reader integration boundary.

After retaining that reader/deployment proof, explicitly enable the typed switch:

```bash
corepack pnpm --filter @aerodb/db backfill:progressive-report-payloads --apply --enable-writes --readers-ready --stats-only
corepack pnpm --filter @aerodb/db backfill:progressive-report-payloads --table=worker --verify-execution=EXECUTION_UUID --rows=16
```

Use `--table=remote` on the hub. `--verify-execution` checks bounded recent full
reports against their immutable execution envelope and original transport
signature; a zero-row sample is not verification. It never substitutes the stored
compact result header for the full result.

Review a dry run (the default), then convert bounded transactions:

```bash
corepack pnpm --filter @aerodb/db backfill:progressive-report-payloads --table=worker --rows=16
corepack pnpm --filter @aerodb/db backfill:progressive-report-payloads --table=worker --apply --rows=16 --batches=100 --max-bytes=67108864
```

Each receipt contains exact SQL equality/digest proofs and `resumeAfter`. Resume
using `--after-worker=UUID:SEQUENCE` or `--after-remote=UUID:SEQUENCE`. A locked
row is skipped without advancing the cursor past that hole; retry the printed
cursor after the lock clears. Rows and logical input bytes both bound each
transaction. Oversized rows refuse the batch rather than disappear from it.

The command prints bounded before/after logical payload/envelope bytes and real
`pg_total_relation_size` measurements. For an explicitly scheduled full audit:

```bash
corepack pnpm --filter @aerodb/db backfill:progressive-report-payloads --stats-only --full-stats
```

Retain before/after outputs and batch proofs. `inline_result_reports=0` on both
tables proves all eligible historical bodies were converted; null and absent
root results intentionally remain inline. UPDATE can free pages for PostgreSQL
reuse without returning disk space to the OS. Any guarded offline compaction is
a separate parent operation. This procedure issues no report/payload DELETE and
never automatically runs VACUUM FULL.

Disabling normalization alone leaves existing normalized rows dependent on the
new readers. To prepare an old-reader rollback, keep the new readers installed,
disable normalization, and restore exact inline bodies in bounded transactions:

```bash
corepack pnpm --filter @aerodb/db backfill:progressive-report-payloads --apply --disable-writes
corepack pnpm --filter @aerodb/db backfill:progressive-report-payloads --restore-inline --rows=16
corepack pnpm --filter @aerodb/db backfill:progressive-report-payloads --restore-inline --apply --rows=16 --batches=100
corepack pnpm --filter @aerodb/db backfill:progressive-report-payloads --prove-inline
```

Reverse batches use the same per-table cursors and logical-byte limits. The
guard permits only exact reconstructed equality, clears only the reference, and
preserves payload rows and every report identity/timestamp/acknowledgement.
`--prove-inline` counts references in both canonical tables without loading
payload bodies; it succeeds only with normalization disabled and both counts
zero. Only `oldReaderRollbackSafe=true` permits old readers. Otherwise retain the
new readers and continue restoration, allowing space for expanded inline bodies.

## Verification

Mesh recovery version 3 keeps the source contour under rigid chord alignment and
normalization; neither preparation nor resampling collapses a finite trailing
edge. Sharp-edge C-grid topologies refuse these contours before mesh execution.
The existing bounded recovery path selects the Cartesian mesher, retains both
trailing-edge vertices and their base face, and still requires the ordinary mesh
quality and immutable-evidence gates. Actual mesher identity and its versioned
cache key remain distinct from the originally requested topology.

The isolated `trailing-edge-reproduction` surface replays the retained SG6051
request at Re 204560 and Mach 0.0881466. The original C-grid reproduces the two
wrong production lift values; Cartesian controls with pinched and source-preserved
contours separate mesher effects from endpoint changes. Its `production-fixed`
variant uses normal product geometry preparation and recovery without overriding
either function. These two-angle calculations establish a regression boundary,
not complete-polar accuracy or calibrated uncertainty. Existing production
evidence, fit refresh and campaign correction remain separate rollout work.

Progressive publication uses versioned, immutable source-geometry verification
receipts without changing stored fitted models or solver attempts. A finite
trailing edge requires CFD evidence from mesh-recovery contract 3 or later.
Older or unverified evidence stays in history but cannot correct the prediction.
Public Detail, Browse/Search/Compare metrics and adaptive selection share this
gate. Missing or incompatible verification falls back to the real cached
prediction, including while a replacement fit is pending; an unsafe old fit is
not served as a stale curve during policy refresh. This checks the known geometry
compatibility contract, not complete aerodynamic accuracy or calibrated error.

A canonical binding that arrives after completed progressive-custody cleanup may
acknowledge that completed cleanup without another deletion. The original job,
case, upload and remote generation must match, the retained manifest and immutable
intent/completion receipt must validate, and every cleanup path must remain absent.
The old acknowledgement is retained unchanged and this cross-receipt replay reports
zero newly freed bytes. Incomplete cleanup, conflicting identity and repopulated
paths remain explicit refusals; this is not authorization to remove retained jobs.

OpenCFD VTK exports use native `-poly-decomp` for both all-time and latest-time
output so meshes containing polyhedra alongside standard cells remain readable
by the media renderer. This changes the derived VTK representation, not the
original solver mesh or field evidence. The isolated `mixed-cell-export`
Coordinator deployment reproduces the undecomposed reader failure and checks
both export paths, pressure/velocity rendering, and unchanged original-file
hashes. Its synthetic two-cell fixture is never campaign evidence. A passing
fixture does not replace guarded engine rollout and real-case verification.

New pressure-based fast and precise subsonic recipes use curvature-guarded wall-function spacing.
The original profile coordinates are aligned and normalized using the same
geometry convention as the native solver. A maximum concave curvature no greater
than 2.5 per chord, measured over a 0.025-chord arc window, permits a wall target
of yPlus 40. Strongly concave or unmeasurable profiles retain the requested
spacing. The measured selection is stored in each immutable pressure-based
recipe, with distinct recipe IDs and the actual mesh target. Density-based
recipes at Mach 1.2 and above remain unchanged. This preliminary throughput
policy remains unvalidated for aerodynamic accuracy. Existing sealed
generations are not rewritten by this change and require explicit adoption.

For an active campaign at any progressive stage, pause the campaign and global
new solver admission, then let its bound jobs stop and settle through the
normal controller. Resume the campaign while global admission remains paused.
Run
`pnpm --filter @aerodb/db exec node --import tsx src/adopt-progressive-wall-policy.ts CAMPAIGN_UUID --dry-run`
to rehearse the transactional upgrade, then use `--apply` for the same campaign.
The default is a rollback-only dry run. Restore the previous admission state
afterward. The operation retains the campaign plan, predictions, results and
old sealed recipes, appends a successor generation, and records an idempotent
adoption receipt. Compatible existing NeuralFoil predictions are linked after
exact content and setup validation, without inventing a new solver attempt;
only missing baselines require calculation before the fast stage can begin.
It refuses paused, cancelled or archived campaigns and any old execution that
has not been physically stopped and settled. A settled precise-stage generation
may be replaced by the append-only successor as well; no old generation is
changed in place. Completed campaigns adopt new defaults when new profiles are
enrolled; this command does not restart their finished work.

Windowed URANS histories carry `source_start_time`, the first recorded source
coefficient time before startup discard or period selection. The retained `t`
array still describes only its original selected window. Uncertified-history
startup age is measured from that recorded origin, never from an assumed zero
or the first already-trimmed sample. The reduction starts at the later of the
producer's window start and the required post-startup elapsed time; an earlier
window prefix does not discard an otherwise informative suffix. The suffix must
still contain enough real samples. An unknown legacy origin is omitted from
serialization and retains the conservative existing fallback. An invalid origin
cannot contribute evidence. This metadata does not certify convergence or relax
the retained-coefficient and physical-window checks.

After a solver-domain reset, restore requested angles from the preserved campaign
intent with `restoreProgressiveCampaignRequests` before resuming scheduling.
Creating a calculation epoch alone does not reconstruct `sim_campaign_points`.
Request restoration requires stopped scheduling and no new solver evidence;
it leaves the current plan and physical setup unchanged and respects explicit
paused, cancelled and archived states. The legacy completion probe must defer
to a non-cancelled progressive generation for the current epoch and campaign
plan. An empty legacy request table is not evidence that progressive work has
finished.

Validate numerical recipes on representative low-Mach airfoils, RAE 2822 transonic
cases, a Mach-2 wedge, a viscous supersonic airfoil and Mach-3 cases. Perform mesh and
time-step studies on these representative recipes, not on every production cell.
Validate uncertainty with held-out whole profiles and conditions. Keep numerical
verification separate from physical-model validation. Exercise real public
wide/narrow UI journeys, method/evidence controls, lifecycle expansion, stale
delivery rejection, saturated queue responsiveness and recovery after restart.

The complete progressive release check composes both declared targets:
`devcoordinator2 test start . --target progressive --target public-metrics --tier release`.
Coordinator gives the catalog scale target its own PostgreSQL instance while
scheduling both graphs together. The shared progressive database runs the small
catalog correctness cases; only `public-metrics` enables `RUN_CATALOG_SCALE=1`
for the 32,000-curve benchmark. Do not insert or analyze that large fixture in
the database used by concurrent campaign tests. Keep the three-second catalog
budget and existing campaign-test timeouts unchanged. A progressive-only run
does not prove the full-size catalog requirement.

`scripts/materials/validate_polar_uncertainty.py` evaluates a fixed model policy
against supplied held-out references. Its version-1 input records the policy-fit
profile and condition identities, the holdout axis, and cases containing the
actual prior, sparse observations, reference coefficients and source-artifact
path/checksum. The source loader must establish that numeric rows represent that
artifact; a matching file hash alone does not establish scientific validity.
The evaluator verifies bytes, rejects policy-fitting group overlap and reference
reuse in anchors, and compares only exact computed angles. Missing coefficients
stay unavailable. Reports include per-case point and angle-weighted coverage,
errors, widths, equal-case aggregates and reproducible input/model signatures.
Run it with `python -m scripts.materials.validate_polar_uncertainty --input
evaluation.json --output measurement.json`. Existing reports are never overwritten.
This holdout concerns discrepancy-policy fitting, not unknown surrogate-training
membership. The output remains an unvalidated measurement with no acceptance
verdict; neither successful execution nor good synthetic-fixture coverage changes
public uncertainty labels or stopping thresholds.

The exploratory UIUC prior evaluation uses the checksum-pinned original Volume 1
archive, including its as-tested `.dap` coordinates for E387(A), S1223 and SD8020.
`python -m scripts.materials.evaluate_uiuc_prior --archive volume01.zip --output
new-report.json` runs real NeuralFoil predictions at each drag run's exact
Reynolds number and angles. It explicitly assumes Mach 0, `n_crit=9`, free
transition and nominally smooth clean surfaces; these are not claimed measured
tunnel inputs. The discrepancy policy is not tuned on those profiles and no
experimental point is used as an anchor, so this measures only the initial prior,
not multi-fidelity or compressible calibration.

`scripts.materials.inventory_uiuc_references` inventories exact as-tested geometry
matches before inspecting prediction errors. The family study in
`scripts.materials.uiuc_family_calibration` writes its fixed protocol before
running predictions: 19 calibration families and seven held-out families, with
the three previously inspected pilot families excluded from validation. The
candidate uses each family's maximum standardized lift/log-drag error and the
finite-sample 95% rank, not an interpolated percentile. Fewer than 19 valid
calibration families cannot produce a finite 95% scale. Single-angle branches
are explicitly excluded from curve evaluation; source exclusions are retained.
Run with `--archive volume01.zip --output new-study-directory`.

The initial study covered 122 runs and 1,304 measured rows; 15 single-angle
branches were excluded. Its scale of 1.2743 widened the existing intervals.
Both the original and widened intervals covered all 339 held-out rows in 36
runs across seven families. Thus this candidate did not improve observed
held-out coverage or prediction errors, and is not adopted into production.
Family exchangeability is unestablished and seven evaluation families are not
a calibration certificate. Sparse-CFD refinement, prospective condition holdout and
compressible accuracy remain separate validation requirements.

The NPL R&M 3635 fixture retains published zero-incidence pressure-drag data for
10%-thick biconvex and double-wedge sections. Its Reynolds numbers are dimensionless
and based on the 0.0254 m chord; the reported 288 K is stagnation temperature,
not freestream static temperature. Table 2 is on printed page 14, PDF page 15.
The loader authenticates every transcribed value and provenance field, and can
verify the retained primary PDF when supplied. Merely loading the transcription
does not claim that the PDF bytes were checked.

This is an out-of-scope comparison, not the campaign's physical validation case:
the source concerns laminar low-density continuum or transitional flow, pressure
drag excludes skin friction, and its high-speed rows exceed Mach 3. Matching the
Mach and chord-Reynolds row alone does not establish physical compatibility with
the fully turbulent campaign. The helper always reports `campaign_compatible:
false` and never produces an accuracy certificate or campaign evidence.

`scripts.materials.uiuc_condition_validation` evaluates the same archive with
retrospective leave-one-Reynolds-group-out folds. Analyst-defined centers of
40k, 60k, 100k, 150k, 200k, 250k and 300k, each within 5%, keep nearby measured
conditions together across profiles and sweep branches. Grouping never changes
the actual Reynolds used for prediction or its exact physical identity. Values
outside these declared groups are refused. Each fold retains its exact fitting
and evaluation condition identities, source hashes, errors and interval coverage.
Run with `--archive volume01.zip --output new-study-directory`.

The first condition study evaluates all 122 eligible runs and 1,304 rows once
across seven folds, with the same 15 explicit single-angle exclusions. Each fold
has only six calibration groups, so no finite 95% conformal scale is available.
The archive was already used in previous studies: these diagnostics are not an
untouched prospective holdout, do not validate sparse CFD corrections, and do
not change the public model or its unvalidated calibration status.

Data attribution is **UIUC Low-Speed Airfoil Test program, Summary of Low-Speed
Airfoil Data, Volume 1**. Preserve the original archive and its GPL data license,
manifesto, copyright notice and source-use terms with any data distribution.
The source-format loader keeps each recorded run and sweep direction distinct.
Volume 1's moment column is computational correction input, not experimental
moment data, and remains excluded; spanwise drag samples are not automatically
treated as measurement standard errors. Source documentation and distribution
terms are available at https://m-selig.ae.illinois.edu/pd.html.

The RAE 2822 reference in `tests/fixtures/rae2822` preserves the original NASA
Study 1 geometry and measured pressure bytes. Its loader checks hashes and the
documented lower-surface and negative-Cp plotting signs. The condition is Mach
0.729 at 2.31 degrees, not the similarly named nominal Mach-0.725 case. The source
Reynolds number and the value resolved from the selected material are reported
separately; no measurement uncertainty is invented.

The pinned NACA 0012 source in `tests/fixtures/naca0012` retains the original
NASA-linked TMR geometry and Ladson force files. Its 53 published rows are three
separate 80-, 120-, and 180-grit tripped runs at reported Mach 0.15 and Reynolds
6 million. `scripts.materials.naca0012_reference` verifies source bytes, columns,
angles and coordinate orientation without creating catalog or solver rows.
The geometry is the modified TMR benchmark, not as-tested geometry; trip location,
equivalent roughness and measurement uncertainty are unavailable.

The governed `naca0012-prior-comparison` target records its protocol before real
NeuralFoil prediction. It predicts the exact union of measured angles using an
explicit smooth, leading-edge-transition model approximation, then compares each
grit run separately. It reports coefficient errors, not a calibrated coverage
claim. The initial whole-range lift RMSE is 0.088–0.141 and drag RMSE is
0.060–0.098 across the three runs, including their near-stall measurements.
These geometry, trip and dimensionality limitations make the comparison
ineligible for exact-target calibration. No production uncertainty policy changes.
Original reports remain immutable; another study requires a new output directory.

Run `rae-reference` through the coordinator before the isolated `rae-fast`,
`rae-precise`, `rae-refined` or experimental `rae-transonic` deployments. These
use separate native jobs so a failed case cannot terminate another deployment.
The original `rae-verification` deployment serves retained first-pass artifacts
only. Reports distinguish convergence, time-budget exhaustion, material-domain
failure and pressure-comparison error. A completed measurement command is not
an aerodynamic accuracy certificate. Experimental transonic pressure correction
changes only a newly generated benchmark dictionary before any solver starts;
it does not change the production recipe.

The reference driver accepts an explicit `--processes` count within the worker
CPU budget; serial remains the default. Parallel runs retain reconstructed fields
even after a bounded timeout and report solver and overall elapsed time separately.
Four ranks improved elapsed time for the measured coarse case, not necessarily
CPU efficiency or fine-grid throughput.
The legacy `--wall-functions` benchmark option selects target yPlus40 spacing
instead of yPlus1; both use the same blended wall boundary types. Reports retain
the requested mesh settings and measured yPlus rather than claiming that the
option switches wall functions on or off.

`--mapped-donor` authenticates a retained converged source before interpolating
its volume fields into a new finer mesh. Physical setup and numerical settings
must match except for the declared resolution and iteration/tolerance changes.
Mapped fields are initial conditions at coordinate zero, never completed CFD.

The isolated `--local-time-pressure` experiment uses `rhoPimpleFoam` with
`localEuler`; its clock is numerical iteration, not physical URANS time.
`--resume-local-pressure` resumes only compatible, authenticated experimental
state in a separate case, preserving the source, exact mesh and latest fields,
and accumulated solver cost. It does not weaken the converged-donor gate.
Native linear residuals and a passing force-stability check are insufficient
for this experimental method's steady acceptance: reports remain uncertified.
The measured coarse continuation reduced force drift but retained substantial
pressure error, so these options are not production recipe defaults.

Progressive archive delivery uses its own notification-driven service. It drains
exact retained sources independently of legacy transfer housekeeping, reusing
the existing claims, oldest-due ordering, custody verification, transfer pause
and persisted retry deadlines. It does not create additional CFD jobs or relax
the remote promise cap.

Archive selection filters narrow receipt identities before reading full solver
histories and job requests. Exact source, manifest and upstream ownership checks
still precede a claim, and a locked candidate cannot prevent another eligible
archive from being selected. Future retry and claim deadlines use the same
eligibility checks. This keeps an expanding completed-results catalog from
dominating every archive-transfer pass without changing evidence acceptance.

### Effective steady momentum order

For a pressure-based steady SIMPLE run the immutable execution request
(`sim_jobs.request_payload.engineRequest.solver`) names the requested family
and momentum scheme. A later angle can inherit a dictionary from an earlier
cold fallback even when its own fallback flag is false. Compare the exact
attempt’s current verified GCS archive member `openfoam/system/fvSchemes` to
the witnessed full dictionary length and SHA-256 for that family. The
`rhoSimpleFoam` witnesses include the energy terms. Neither an initializer
dictionary nor a different angle, setup revision or selected result can
substitute. New dictionary variants require independent byte verification.

A deliberate upwind request may match. A declared first-order fallback,
a different effective scheme or an unverified dictionary cannot supply
requested-order credit, canonical selection, a donor or a fit observation
or history. Preserve the raw attempt and its provenance. Retain the excluded
member in a refit with a reason, null coefficients and no contribution.
Existing models that used it cannot be replayed as current evidence.
The decision follows the attempt, so a later valid solve of the same
angle remains eligible.

Check the warm endpoint independently. The final solver iteration, last
force row, saved field directory and its `uniform/time` value must agree.
Require `U` and `p`, plus `T` for compressible flow. A force plateau and
a matching scheme cannot validate stale fields. Keep such an archive for
diagnosis and withhold the attempt as a seed. Historical dictionary review
does not check field bytes or certify an endpoint.

Migration 0279 invalidates affected FAST projections when the exact
dictionary link changes. It performs no historical repair. Before relying
on previously computed FAST totals, review existing credits against the
updated witness, resolve missing member links from authenticated archives
and refresh affected projections. A matching hash on an unlinked artifact
alone does not prove which dictionary was executed.

#### Reviewing a crossed physical wall

The hub operation in migration 0281 uses two reviewed, read-only wall
audits. Use a release containing the new schema and reader together.
The schema creates an empty immutable withdrawal ledger. Installation
alone changes no results, campaign stages or schedules. Keep the affected
campaign paused and closed sources unleased during review and apply.

The first input covers 1,145 selected attempts. The second covers 494
additional contributors, including multiple attempts on the same unit.
Use the original owner rosters, not the derived `units.ndjson`. Keep the
two `audit.json` files in different directories. Each contains the verified
unit stream. Exact SHA-256 pins in `wall-audit-seals.ts` bind the audits,
rosters, streams, retrieval receipts and independent order review. Neither
a profile name nor a source-contour finding selects any evidence.

The audits prove strict self-intersections on both layers of the closed
airfoil wall. For a shared witness the reader requires all three original
`openfoam/constant/polyMesh/{points,faces,boundary}` member hashes and lengths
to match the directly verified representative. It independently checks
the current GCS archive, generation, manifest and complete job, stop,
attempt, receipt and unit identity on the hub for **each** affected
attempt. There is no live cloud fetch. Missing proof or changed ownership
stops the entire operation.

In a private directory keep the review outside the source tree. Run the
following from the repository root with the five absolute input paths
and the private review file path set by the operator.

```sh
umask 077
set -- "$AUDIT114" "$ROSTER114" "$AUDIT115" "$ROSTER115" "$ORDER115"
node --import tsx packages/db/src/withdraw-crossed-walls.ts --preview "$@" > "$REVIEW"
```

Review the complete plan, selection, prior reasons, affected caches and
prediction IDs before authorizing any apply. Expect 245 exact attempts on
81 targets, including 156 former credits and 89 additional contributors.
The five precise order overlaps are independently checked against the
executed dictionary. Preserve any previous rejection. If the order review
ran first, an already withdrawn exact gap gets only the additional wall
receipt. With the wall review first, both reasons are recorded together.
Exclude those five from further order work. An independent order operation
needs a fresh preview for any changed targets.

Provide the separately reviewed `signature` printed in the manifest.
Use the same inputs and reviewed file.

```sh
node --import tsx packages/db/src/withdraw-crossed-walls.ts --apply "$@" "$REVIEW" "$SIGNATURE"
```

Apply recomputes the plan under the admission fence and commits all
withdrawals in one transaction. Drift requires a new review. A replay
of a complete matching operation reports `unchanged`. It never rewrites
a sibling selection. Retain the review and private inputs for audit.

The receipt permanently excludes the attempt from accepted CFD,
FAST and precise credit, fit observations and histories. The original
evidence, interpretation history, archives and charged execution time
remain available. Only a proven current completion can become a gap.
The operation grants no retry, allocation or stage advance. Normal
FAST invalidation still requires fresh credit checks. Retire current
revision and compatibility caches for affected selections and refit
each affected prediction through the normal queue, including policy
fallbacks. Until the refit is available, a missing cached estimate stays
unavailable. The fit may retain an actual NeuralFoil baseline. A target
with no prediction gets no invented prediction or work.

#### Reviewing a stale steady field endpoint

A matching momentum order says nothing about when the fields were written.
For a closed stage-3 steady march with a matched linearUpwind dictionary,
review one to four exact hub attempts using the same selection keys as the
order review below. This operation has its own manifest and cannot authorize
a retry. Missing clocks, incomplete ownership and ambiguous final generations
stop the review without changing the historical classification.

Prepare a private UTF-8 JSON object keyed by each selected `resultAttemptId`.
Each value has five strings containing exact original file contents including
all line endings. Recover these from the authenticated current archive. Never
store them in release logs or paste the logs into a review manifest.

| Key | Original archive member |
| --- | --- |
| `manifest` | `evidence_manifest.json` |
| `control` | `openfoam/system/controlDict` |
| `clock` | `time_directories/<saved>/uniform/time` |
| `force` | `openfoam/postProcessing/forceCoeffs1/<latest-start>/coefficient.dat` |
| `log` | `openfoam/logs/<case>/log.a<index>` using the zero-based index in the executed request's angle list |

The operator reads up to 32 MiB of member input, with up to 8 MiB per file
and 1 MiB per manifest. It verifies the current archive, member links, bytes,
job, case, angle, runtime and physical owner on both invocations. It requires
one saved field time strictly inside the latest segment, a unit timestep,
a completed solver log and continuous force rows through the control end.
Earlier numbered generations are distinct from the final segment.

```sh
node --import tsx packages/db/src/recover-steady-momentum.ts --preview-fields selection.json members.json
node --import tsx packages/db/src/recover-steady-momentum.ts --apply-fields reviewed-manifest.json members.json
```

Preview is read-only. Review the saved and final iterations, affected unit,
pointers and fits. Save only its `manifest` for a separately authorized apply.
The correction records `rans-stale-terminal-fields` on that attempt, retires
its current projections and invalidates affected fits for normal refitting.
It retains the original force data, fields, interpretations, media and paid
time. Before apply the scheme reader has no such finding. After apply even
classification refresh, model replay and donor selection must respect it.
Keep any resulting gap closed pending separate corrected-engine, FAST
coverage and remaining-budget review.

#### Reviewing a historical order mismatch

Use the hub DB operator from the repository root. Start with one closed
campaign, epoch, generation and plan scope. Review a small list manually
against the original archive receipts. The tool has no discovery or
batch expansion mode. It never writes a result-wide review verdict.

Before promotion, the candidate's `--preview` can run against the R101
schema with a read-only connection. Migration 0279 adds invalidation triggers
only. Keep the campaign paused and the selected work unleased. Review each
attempt in a separate batch if a unit occurs more than once. A proposed
`gapUnitId` identifies a withdrawal consequence. It grants no allocation
and does not establish eligibility to reopen. Recheck the manifest against
current state before any separately authorized repair.

The [two-paid FAST wake review](../apps/sweeper/fast-wake-policy.md)
authenticates two stopped cold failures. Those receipts do not provide
FAST credit. The resulting third attempt must independently satisfy the
requested order and every existing acceptance check. Its rejection leaves
the allocation spent.

```sh
node --import tsx packages/db/src/recover-steady-momentum.ts --preview selection.json
node --import tsx packages/db/src/recover-steady-momentum.ts --apply reviewed-manifest.json
node --import tsx packages/db/src/recover-steady-momentum.ts --prepare-reopen preparation.json verified-engines.json
```

1. Provide `campaignId`, `epochId`, `generationId`, `planRevisionId` and
   `attempts`. Select 1–16 distinct units and results. Each item must supply
   `unitId`, `resultAttemptId`, `resultId`, `simJobId`, the original progressive
   receipt's `evidenceSignature`, the current `archiveId` and `blobId`, and the
   physical member's `dictionaryId` and `dictionarySha256`. Preview is read-only.
   It verifies the recorded assignment, stop, owner, current archive and
   original evidence. It requires a proven linearUpwind request and upwind
   execution. Missing links, unknown digests and independent force ambiguity
   require separate investigation. It performs no cloud restore.
2. Save the exact `manifest` from preview. Review the current selection,
   affected fits and any precise gap individually. Apply only that document.
   A serializable transaction checks the original producer and derived state
   again. It withdraws the exact classification and any selection it still
   owns, retires affected current caches and queues normal progressive refits.
   A later valid selection survives. The original source, receipts, completed
   attempt accounting and historical models are retained. Verify the rebuilt
   fit excludes the affected member and has no corresponding contributor.
3. Preparation is a separate **read-only** eligibility assessment. Provide
   the same four scope IDs, the original `withdrawal` manifest, `units`
   with exact `unitId`, `attemptToken`, `resultAttemptId`, and both
   `correctedEngines` as in `MomentumReopenSelection`. Require a fresh
   independent readback of the actual engines on both hosts, as specified by
   `MomentumEngineVerification` with
   `repair` equal to `steady-march-restores-requested-order-v1`. A Node release
   alone is insufficient. The assessment requires the activated FAST barrier
   and complete current speed band, a previously accepted precise completion,
   no intervening work, all stop and archive proofs, and remaining original
   attempt and time budgets. Its digest grants no authority. The tool never
   reopens work, grants retries, starts a solver or changes scheduling.
   Ambiguous force generation approvals cannot be used for this repair.

#### Withdrawing one reused precise credit

Use a separate Hub review when a stopped precise attempt later completed
its own unit through an evidence reuse receipt. A skip in the direct
operator or a failed job is insufficient proof. Start from the approved
source and the unique recorded reuse edge. Keep the campaign paused and
all dedicated windows ended, even ones that expired.

```sh
node --import tsx packages/db/src/recover-steady-momentum.ts --preview-reuse selection.json
node --import tsx packages/db/src/recover-steady-momentum.ts --apply-reuse reviewed-manifest.json
```

The selection has the same four scope IDs and exactly one item in
`attempts` as above. Add one `reuse` object with the following fields.

- Copy `successorUnitId`, `sourceAttemptToken`, `sourceGenerationId` and
  `sourceExecutionRecipeId` from the exact reuse receipt. The source and
  credited unit must be identical and in the active current generation.
- Pin `targetId` and the numeric `aoaDeg` of the precise work.
- Supply the verified archive's `archiveSha256`, numeric `archiveBytes`,
  decimal string `generation` and `crc32c`. Keep the dictionary member
  pins in the original attempt. Preview requires an undisclosed
  `simpleFoam` order mismatch and refuses independent force ambiguity.

Review the one proposed gap, selection and fit impacts. Pass only the
returned `manifest` to apply. Apply rechecks the producer, receipt,
accounting, reservations, stop and current selection under the admission
and publication locks. A second consumer, pending scope change, live
transfer or changed ownership blocks repair. No cloud reads are made.
Recheck the rebuilt fit for a single ineligible observation with no
coefficients, history or contribution from the withdrawn attempt. The
raw point, paid attempt outcome, reuse receipt, archived files and
historical models remain intact. This manifest cannot prepare a retry,
promote work or change the campaign pause or FAST pilot state.

### Source-preserving precise execution

The source-preserving adapter uses OpenCFD 2606 numerical revision 2 and the
separate `openfoam-opencfd-2606-numerics-2` execution route. Revision 1 remains a
historical database identity; the corrected adapter rejects revision-1 execution
requests rather than silently changing their numerical method. Historical wire
records that omitted a numerical revision retain their original revision-1
interpretation. Foundation 14 is unchanged.

Registration alone leaves the new pool disabled and does not rewrite profiles,
campaigns, snapshots, jobs or evidence. Activation requires a coordinated campaign
and worker transition: close new admission, settle old ownership, create immutable
successor setup revisions, verify the exact new worker/route, then restore the
recorded admission state. Unchanged physical targets can retain real NeuralFoil
predictions; CFD compatibility remains separate across numerical revisions.

`packages/db/src/adopt-progressive-numerics.ts CAMPAIGN_UUID SOURCE_PLAN_UUID`
rehearses the campaign transition in a transaction that is rolled back by
default; `--apply` commits it. Both paths require paused admission and fully
stopped, settled prior execution. A stale source plan is refused. The transition
copies exact immutable setup values into revision-2 successors, preserves kept
condition angles and the campaign's local-step policy, and retains original
solver evidence unchanged. Repeating the same committed transition is a no-op.
Completed campaigns reopen for the new numerical work; paused campaigns stay
paused, and cancelled or archived campaigns are not changed. Normal catalog
enrollment uses the successor conditions when later profiles arrive.

The explicit `--defer-stopped-evidence` option separates already-stopped
execution from archive uploads or derived polar fitting still in progress. It requires paused admission,
the exact recorded physical stop, immutable dispatch scope, fully applied report
inventories and no active ingestion lease for remote archive waits. Already
ingested terminal results may also hand off their unfinished fitting work after
exact physical-stop proof. It only supersedes scheduling scope;
it does not mark evidence complete, delete archives or change stored results.
Normal obsolete-execution settlement releases the old jobs and promises while
the existing stopped-storage path retains outstanding evidence. The new plan
records the number of handed-off jobs. Worker activation still waits for old
scheduling ownership to settle; active calculations are never exempted.

After all eligible campaigns have successors, run
`packages/db/src/prepare-numerics-defaults.ts --dry-run`, then `--apply` while
admission remains paused. This changes reusable solver profiles for future
requests, not their immutable submitted snapshots. Migration 0165 changes the
default implementation for newly created profiles without activating a pool.
Cancelled and archived campaigns remain untouched; explicit reactivation after
the worker transition creates their successors through normal reconciliation.

Production control-plane deployment retains numerical revision 1 until an
explicit engine transition. On an already-completed OpenCFD 2606 installation,
use the canonical hub or remote rebuild script with `--numerics-2 BUILD_ID`.
It refuses unprepared campaigns, profiles or running revision-1 jobs, and
requires paused admission. Build identity, numerical revision, queue and gateway
allowlist change atomically in the deployment environment. Every expected live
worker must then report the exact corrected source digest, build and execution
route before the prior pool-enabled state is transferred to revision 2 and the
writers resume. Unknown or mismatched workers leave admission closed. Restore
the separately recorded global admission state only after both hosts pass.

Subsequent maintenance of revision 2 retains these worker checks and restores
the recorded pool state. It never silently executes historical revision-1 jobs
with the corrected adapter. The pre-2606 cutover and its rollback remain separate
historical workflows, not substitutes for this numerical transition.

Source-preserving finite-edge meshing retains the real trailing-edge endpoints
as explicit Cartesian surface features. Shared mesh files use 17-digit ASCII
coordinates; this precision participates in mesh and downstream seed identities
so previously rounded meshes are not silently reused. The native quality gate
remains unchanged. Preserving the input contour alone is not proof of the
generated wall geometry: the isolated precise Mach-3 comparison also measures
the resulting boundary endpoints.

Compressible physical-time attempts always receive explicit field-output and
maximum-timestep values. When no measured cadence is available, the controller
uses its existing period-acquisition cadence and bounded initial timestep;
explicit caller values are preserved. These corrections permit execution but
do not certify the resulting flow. The retained precise Mach-3 cold-start and
developed-initial-guess comparisons still fail their material or reconstructed
density checks and remain diagnostic evidence, not accepted polar data.

Density-based momentum and energy diffusion solvers require at least one
iteration, while retaining their existing tolerances and sweep counts. A global
residual below tolerance can otherwise skip a locally important update in very
small wall cells. In the retained fine-mesh comparison, requiring the update
removes the observed viscous-energy failure through the diagnostic budget, but
does not complete the requested transient horizon. Cold-start and alternative
reconstruction studies remain separate: this correction alone does not establish
a stable precise Mach-3 polar.

### Frozen history-weighting transfer study

The September 22 study freezes seven previously unused compressible profiles at
Mach 0.4877444 and twenty separate low-speed controls. The selection uses stored
model identity, an included fast-method history, and an accepted reference from
another job and unit. All sixty earlier study profiles are excluded, and exact
geometry overlap is checked against their retained sources. No coefficient error
is used to select a profile. The stored fit must reproduce before measurement;
invalid cases remain reported and cannot be replaced to improve the result.

The existing candidate adds a numerical-bias allowance to uncertified fast
observations, without changing their coefficients or accepted classifications.
Its multipliers remain `[1, 1, 1]`, chosen before this transfer study. Each
reference's entire job and unit lineage are excluded from its prediction.

| Cohort                      | Mean absolute Cl error, baseline → candidate | Mean absolute Cd error, baseline → candidate | Mean absolute Cm error, baseline → candidate |
| --------------------------- | -------------------------------------------- | -------------------------------------------- | -------------------------------------------- |
| Seven compressible profiles | 0.08711 → 0.08896                            | 0.01897 → 0.00615                            | 0.02477 → 0.02341                            |
| Twenty low-speed controls   | 0.10328 → 0.09385                            | 0.03174 → 0.00657                            | 0.03156 → 0.02105                            |

With the unchanged 1.96 interval multiplier, all seven compressible and twenty
control profiles fall inside the candidate intervals, compared with six and
sixteen for the baseline. These candidate intervals are generally wider. The
earlier frozen multiplier 1.6591635087577563 is also reported separately; it is
not recalibrated on these cases and is not installed as a public policy.

These are errors against accepted CFD, not experimental truth. The seven-profile
compressible group is too small for population calibration; independent
initialization ancestry and reference error are not established. Positive-angle
histories, transonic/Mach-3 flow and precise-stage transfer remain unvalidated.
Production weighting and `calibration_status` are unchanged.

`devcoordinator2 test start --test history-transfer --tier development` reproduces
the frozen study when its private, checksum-pinned inputs are present. The
`frozen-history-transfer` artifact retains every selected source and the report.
Existing study directories are immutable; a repeated study needs a new output
directory through the measurement command's `--destination` argument.
The initial complete run is `t20260922T212652Z-143a98`; its artifact SHA-256 is
`7d53eba427e7137c68612103a31c97c4889981bd657af809d4420c36ba0c619d`.
