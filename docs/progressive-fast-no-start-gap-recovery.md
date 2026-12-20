# FAST no-start gap recovery

Two authenticated `never_started_cancellation_fence` attempts are a bounded
submission failure. They do not consume measured solver time, but the same
unit cannot receive another ordinary claim. Settlement and admission therefore
use the same complete-history predicate. A pending FAST unit left behind by an
older settlement path must be moved to an honest `gap` before the stage
advancer can release its precise work.

The operator command is deliberately exact-only and defaults to a read-only
preview. Supply the current campaign UUID, the exact count, the mode, and the
reviewed FAST unit UUIDs in the same list:

```sh
pnpm --filter @aerodb/db recover:progressive-fast-no-start-gaps \
  CAMPAIGN_UUID COUNT --dry-run UNIT_UUID...
```

Run `--apply` only after inspecting the matching dry-run list:

```sh
pnpm --filter @aerodb/db recover:progressive-fast-no-start-gaps \
  CAMPAIGN_UUID COUNT --apply UNIT_UUID...
```

The list is bounded to 128 unique IDs. The transaction takes the existing
progressive admission lock, locks the current campaign and exact unit rows,
and fails closed unless every supplied ID still matches the current epoch,
active generation and plan, stage-2 initial FAST scope, pending state, exact
two no-start history, authenticated terminal stop proofs, no accepted evidence,
and no live ownership or recovery grant. The only numerical plan admitted is
one unclaimed ordinal-1 `needs_urans` plan attached to the latest terminal
attempt. Ordinary no-start gaps have no recovery plan. Material, precise
verification, budget-extension, publication, diagnostic-review, reuse,
ambiguous-RANS and other protected records are refused.

This v1 scope admits exactly two no-start cancellations and one failed unit
from an authenticated terminal parent stopped under
`recorded_execution_namespace`. The parent may remain `failed/failed`, or may
be `done/completed` only when its completion proof is also present: the job has
a finished timestamp, a positive bounded completed-case count, a `total_cases`
value equal to the signed unit count, a persisted completed result, and
retained member evidence or runtime. Three no-start cancellations remain
outside this authorization. Every job's immutable
`progressive.targetId` must equal the work target, with matching epoch,
generation, stage, execution identity and exact unit/token authorization.
Each no-start must remain cancelled with zero charged work, no positive or
running runtime observation, and no solver evidence, result attempt or artifact.
A genuine parent may retain measured runtime: its authenticated observation
must precede its exact terminal stop, match its original allocation and have
already been credited to the attempt. The cumulative attempt charges must
match the unit total within the existing runtime-accounting roundoff bound.
Every stored evidence-time receipt must also fit within its attempt's charge;
positive charges require a retained runtime observation or measured evidence.
No runtime, warning, evidence or charge is removed or rewritten by recovery.

Apply changes only the unit state to `gap` and clears scheduling lease fields;
it preserves attempts, active time, stop proofs, evidence, classifications,
errors and recovery plans. It never marks work successful, creates an attempt,
changes a recipe or allowance, or publishes evidence. The normal stage service
must run afterward; its existing subsonic-through-precise policy remains the
authority for admitting precise work.
