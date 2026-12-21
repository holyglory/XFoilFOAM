# Ordinary compact FAST rollout v1

The default is off. Migration 0277 creates empty authorization, disable and
usage tables. No worker, deployment, heartbeat or successful V5 trial activates
this policy. Keep it off pending independent review. There is no global setting,
new scheduler, extra CPU reservation or pilot window in this path.

The submitting controller must implement the ordinary route and export
`FAST_RHO_ROLLOUT_SUBMISSION_VERSION = 1` from `progressive-remote-submission.ts`.
Until that integration is present the worker advertises no ordinary rollout
support, even with an otherwise suitable V5 engine. The export requires the
verified assignment, a fresh ordinary fence for the same registered solver,
no pilot window, the engine preflight with `expectedRolloutEngineBuild` from
the assignment and a successful matching HUB start. An unmarked V2 request
still requires the dedicated pilot window.

## Operator boundary

Use the HUB sweeper command with the normal operator database and role.
Review the exact paused campaign and active generation after the V5 owner has
disabled the cohort, verified settlement and ended the window. Every member
must have its single real stopped execution, signed assignment and receipt,
current brokered archive generation and strict FAST RANS credit. The gateway
build, actual runtime build and application source hash must match the reviewed
V5 experiment. The registration, credential generation, installed controller
protocol and numerical pool must also match. Older pilot-only controllers
cannot advertise the ordinary protocol.

From `apps/sweeper` use the following template. All values come from the
reviewed closeout and the operator's bounded decision. There are no inferred
unit lists or defaults for limits.

```bash
scope=(
  --campaign-id "$campaign" --epoch-id "$epoch" --generation-id "$generation"
  --plan-revision-id "$plan" --scope-signature "$signature" --solver-id "$solver"
  --pilot-window-id "$closed_v5" --engine-build "$engine_build"
  --application-sha256 "$application_sha256" --expires-at "$utc_expiry"
  --max-attempts "$attempts" --max-successes "$successes" --max-in-flight "$in_flight"
)
node --import tsx src/fast-rho-rollout-cli.ts preview "${scope[@]}"
```

Read the entire review. Confirm the worker instance, control build, capacity,
credential version, runtime, predecessor receipt and evidence digest. A separate
explicit decision supplies `review_sha256` to activate the identical scope.
Use the same arguments and digest to inspect or permanently withdraw that decision.

```bash
node --import tsx src/fast-rho-rollout-cli.ts activate "${scope[@]}" --review-sha256 "$review_sha256"
node --import tsx src/fast-rho-rollout-cli.ts inspect "${scope[@]}" --review-sha256 "$review_sha256"
node --import tsx src/fast-rho-rollout-cli.ts disable "${scope[@]}" --review-sha256 "$review_sha256"
```

The commands do not resume campaigns or change scheduler, worker, sync or pilot
settings. Preview and activation require a current paused plan and no conflicting
window. Inspect and disable use the exact stored identity even after a plan
change or expiry. Inspect lists unit, work, target, recipe, quota, attempt token,
dispatch signature, stop signature and outcome for each use. A repeated activate
returns `activated=false` and never refreshes a deadline or restores a withdrawn
decision. An ambiguous operator response calls for inspection before any action.

## Bounds and execution

One authorization per plan. Expiry is an absolute UTC instant with milliseconds,
at most 24 hours away. Choose 1–96 attempts, 1–attempts successes, and 1–8
in flight up to the success limit. Every admitted unit reserves a possible
success. A failed, cancelled or expired attempt, including a no-start, closes
the authorization permanently. Already started cases keep their original
ownership, deadlines and settlement. Disabling cannot retract a start token
already returned. The authorization expires by the earliest of policy, promise,
lease or 900 seconds, and the worker's single-use preflight lasts at most
60 seconds. A new or repeated start request after withdrawal is refused.
No member gets a second attempt.

The unchanged ordinary selector chooses the current low-speed FAST quota and
unit first. Only the registered solver may specialize an unattempted clean
90 m/s smooth y+40 finite-edge rhoSimpleFoam nomination. The original source,
geometry, exact V5 fluid/mesh/solver checks, conflicting results, promises,
siblings, prior reviews, grants, repairs, retries and continuations are checked
under the claim locks. No restricted window, local job, preferred selection,
fill or high-speed/precise work can take this path. If no rollout is available,
only independently admissible ordinary work can proceed.

The claim transaction stores one immutable receipt. Its digest and the policy
digest travel in the assignment signature outside the unchanged
`openfoam-fast-rho-tail-v2` engine request. Admission, composition, dispatch
and start bind the same cold single unit, 900 s, one slot and 2300-iteration
ceiling. A controller must see a fresh ordinary fence, recheck the selected
gateway build and the authenticated all-worker V2/projection probe, and obtain
the exact HUB start authorization. The native pool probe attests numerical
support. The worker runtime recorded on the original result supplies independent
build and application identity for settlement and credit.

All [compact science and archive requirements](fast-rho-compact-wake.md)
remain in force, including the final pressure, temperature and velocity files.
A rejection remains evidence. An absent, divergent or unverified runtime,
stop, hold or archive cannot produce a credited point.
