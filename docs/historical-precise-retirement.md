# Retiring a historical precise dispatch without discarding measured work

Use the existing cancellation, signed stopped-report, settlement and bounded
completion-retry paths. No new scheduler, campaign generation, numerical recipe,
budget extension or migration is required for this operation. The rollout owner
performs production actions and may qualify one canary before considering another.

## Current evidence and canary decision

The 2026-11-28 17:45 audit identified 33 stage-3 initial batches whose sealed
`precise-evidence-driven-flow-v1` choice was `simpleFoam`/`rhoSimpleFoam`, but whose
historical requests and processes used `pimpleFoam`/`rhoPimpleFoam`.

Read-only hub and worker observations at 18:04–18:05 UTC found all 33 still running.
All 33 had physical solver children, measured current-case time and a live force
history. None of those current cases was in its published result snapshot. This
does not prove that no independent checkpoint exists; it means **no safe immediate
live canary was established**. An old completed angle's archive cannot protect the
different angle currently running. Do not cancel one of these cases on this sample.

The concrete existing-path witness is AH80136 execution
`bb335844-b753-4871-97f2-33a66271cabe`. Read-back at 18:09 UTC found its native
namespace stop proof, terminal ingestion and cancelled promise. Its -5° unit retains
43,204.22292963974 active seconds against 43,200 and remains exhausted. The seven
other units are pending under their original `rhoSimpleFoam` recipes. The -4° unit
retains 49.92203319258988 seconds, leaving 43,150.07796680741; the other six retain
zero. There are no successor attempts yet. This is a stopped-path witness, not a
new live canary or a new result.

The read-only JSON observations are retained outside the checkout at
`/home/holyglory/.local/state/airfoils-pro/historical-precise-retirement-20261128/`.
They are timestamped evidence; they do not authorize a later cancellation.

## Before a cancellation

1. Pin one execution UUID, campaign, current epoch/generation/plan, target, original
   assignment signature, promise and exact unit/attempt IDs. Reverify the stored
   envelope with `verifyProgressiveRemoteExecution`, and compare its request to the
   original stored request. Do not change or reseal that envelope.
2. Confirm stage 3, initial precise work, subsonic flow and the versioned steady
   selection. Verify the mismatch against both the actual engine request and the
   physical solver. A legacy recipe, `continue_from`, checkpoint ownership or an
   approved numerical recovery plan is a negative control, not a retirement target.
   Any genuine transient diagnosis keeps its own approved path.
3. Check accepted classifications and current result pointers across the exact
   physical/numerical target, including earlier attempts. Check unrevoked review
   verdicts and active recovery/publication ownership. Exclude every accepted or
   reviewed source from the retry set. The completion-retry helper protects accepted
   histories; it is not a substitute for this explicit scientific review check.
4. Establish preservation for the case that could actually be interrupted:
   authenticate the complete immutable source/archive and its exact case, request,
   manifest members and retained history, or obtain a producer-fenced proof that
   the next exact case has not started. A complete previous angle is insufficient.
   A sampled zero runtime, idle process list or `completed_cases` increment is not
   an atomic next-case fence: the march can start before cancellation reaches it.
5. If the current history is not already safely preserved and there is no such
   fence, leave the live job alone. The existing cancel endpoint is immediate and
   has no “stop after archived angle” precondition. Wait for the native terminal
   stop and settlement, as demonstrated by AH80136. Do not hot-patch a running
   worker, change dictionaries, freeze processes or fabricate a failure to create
   a cancellation window.

## Execute through the existing owner

Only after the preceding checks pass, the parent can call the authenticated
`POST /api/admin/jobs/<exact-job-uuid>/cancel` once. This uses
`claimSimJobCancellation`, shared by the API and sweeper, and leaves progressive
unit ownership in place. For a remote dispatch the response intentionally reports
`remoteCancellationPending`; it does not establish physical stop. The registered
worker follows the normal cancellation obligation for its original engine route.

If the engine is already terminal, observe and settle it normally; there is no
need to cancel a completed calculation just to manufacture an operator action.

Require the exact engine's `execution-stop-proof`: matching job identity,
`execution_stopped`, `producer_stopped` and `namespace_verified` all true, empty
`remaining`, null `error`, and a valid durable fence. A never-started proof is
invalid if there is measured solver time or stored case evidence. A failed or
missing proof keeps ownership reserved. Neither promise expiry nor an HTTP success
releases it.

The worker's `observeProgressiveRemoteJob` rereads status and result after the
producer stop fence, including a later version of the *same case*. Let its signed
report delivery, raw archive custody, accepted-point publication and hub settlement
complete. `ingestedAt`, terminal attempts and the original promise disposition
must agree. Do not retire the promise independently or submit a competing job.

## Resubmit only the unfinished bounded set

The normal settlement and maintenance paths may already requeue eligible omitted
angles, as in AH80136. Leave pending or newly claimed units with that controller.
Stored physical failures can remain gaps and require the existing explicit bounded
completion retry. For that case, collect the exact remaining eligible **unit IDs**,
verify the count immediately before execution and use the existing command from
the hub's `packages/db` directory:

```sh
node --import tsx src/recover-progressive-completion-retries.ts \
  CAMPAIGN_UUID EXACT_COUNT UNIT_UUID_1 UNIT_UUID_2
```

Replace all arguments with the retained identities. Always supply unit IDs for
this operation; do not use its broader campaign/count-only mode. The helper locks
the current epoch/admission/campaign and exact units, checks all historical stops,
active promises, current plan, latest attempt, accepted history, retry count and
remaining budget, and rolls back the entire set if eligibility changes. It changes
pending work, not solver seconds, evidence or existing recipes. It has no standalone
dry-run flag; do not describe invoking it as read-only.

Allow `claimProgressiveCfdBatch` and normal composition/registered admission to
create the successor. Check its original steady selection and steady time
coordinate, unchanged physical inputs and precision settings, and exact remaining
per-case allocation. Existing recovery plans have priority; never replace one
with an initial steady request simply to improve throughput. Exhausted angles stay
gaps and receive no fabricated result or fresh time allowance.

## One-canary acceptance

- The original signed envelope, attempts, source archives, classifications,
  review verdicts and accepted result IDs remain unchanged and reachable.
- Report replay is idempotent and conserves later same-case result content. No
  omitted angle becomes a fabricated solver attempt or infrastructure failure.
- Unit cumulative time equals its retained prior time plus measured successor
  time. The new request's per-case allocation is the remaining budget, never the
  original full allowance after a measured attempt.
- Physical stop precedes old lease retirement and new admission. There is exactly
  one current execution owner for each selected angle.
- The successor actually runs the sealed steady solver, and ordinary evidence,
  convergence, credible shedding/cycle and publication checks decide its outcome.
  A queue entry, short runtime or successful process exit is not accepted CFD.
- Recheck the exact affected result and all selected siblings before expanding.
  Retain any refused or incomplete canary as evidence and leave the outcome open.

## Verification boundary

`exact-completion-retry` is the existing focused governed graph, extended on base `5d3273ce`.
It exercises the shared cancellation boundary, missing-stop refusal, later
same-case stopped results, exact bounded completion retries, retained accepted
and rejected evidence, active lease/plan/epoch controls, sealed steady and legacy
transient dispatches, genuine full-URANS checkpoint continuation, and precise turn
selection without resetting measured time. Native stop/API tests cover real
filesystem locks and cancellation metadata. Engine responses in the database
integration fixtures are controlled test data; these checks do not claim a new
physical CFD result or a production rollout. Production mutation, worker staging,
migration0242 and a future live canary remain with the parent.
