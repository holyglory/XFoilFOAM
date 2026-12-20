# Closing FAST gaps after exhausted recovery submissions

This separate operator closes reviewed stage-2 initial FAST units whose one
immutable numerical recovery plan has exactly two authenticated never-started
cancellations. It changes only `pending` to `gap` and clears `retry_after`.
It does not accept a point, publish a result, grant a retry, create an attempt,
change settings or budgets, consume a claim, or advance work or campaign stages.
All evidence, original errors, measured charges, plans and claims remain intact.
The existing v1 no-start operator and normal settlement/admission are unchanged.

The scope is one current campaign and generation, with 1–128 explicit unique
reviewed unit UUIDs. It requires exactly three historical attempts: the failed
original attempt in its terminal `done/completed`, ingested job, followed by two
cancelled, ingested jobs stopped under `never_started_cancellation_fence`.
The original producer must have a signed `recorded_execution_namespace` stop.
Every positive parent charge must have authenticated measured evidence or runtime
and already be included in the unit total. Neither cancellation may have work,
runtime activity, raw results, diagnostic receipts, physical evidence or artifacts,
including those belonging to another member of its job.

Only one ordinal-1 `needs_urans/targeted`, `hard_solver/targeted` or
`hard_solver/original_sweep` plan is eligible. Its exclusive original raw
diagnostic or retained remote diagnostic authority, recipe and exact two claims
are reverified. Raw receipts use the established original-attempt digest check;
remote diagnostics use the existing complete retained-source comparators. A
whole-sweep hard failure remains bound to its original requested angles and
inclusive 0–5 degree trigger; targeted evidence cannot authorize a sibling angle.

Every original job member and every work-group member is inspected. An
unreviewed member must already be `complete` or `gap`, with no outstanding owner
or unsettled execution. A pending, blocked, cancelled or leased member outside
the roster holds the group. A mixed preview reports held groups and separately
proved eligible IDs, but supplies no apply hash: review a new exact complete
subset and preview it again. The operator never expands an allowlist itself.
The work membership is bounded to 512 per group and 2,048 across the operation;
the existing diagnostic reader's job, history and report ceilings also apply.

```sh
pnpm --filter @aerodb/sweeper settle:progressive-fast-exhausted-claims \
  CAMPAIGN_UUID GENERATION_UUID COUNT --dry-run UNIT_UUID...
```

Review the exact IDs, effect and non-null `scopeSignature`. Apply is a separate
invocation with that exact proof hash and the same reviewed selection:

```sh
pnpm --filter @aerodb/sweeper settle:progressive-fast-exhausted-claims \
  CAMPAIGN_UUID GENERATION_UUID COUNT --apply REVIEWED_SHA256 UNIT_UUID...
```

The proof hash binds the selection, current epoch/plan/generation/targets, whole
membership, budgets, histories, signed launches and recipes, native stops,
runtime, diagnostic authority, claims and report/ingestion state. External report
and archive authentication finishes before the final transaction. That transaction
takes the existing admission and scoped row/publisher locks, rechecks the entire
snapshot, and updates all reviewed units atomically. Drift, unknown ownership,
active promises/ingestion, pending reports or archive tails, conflicts,
checkpoints, independent grants, reviews and competing recoveries refuse apply.
The existing 3-second lock and 20-second statement bounds are retained. Even a
benign change to a pinned tuple requires a new separately reviewed preview.

This operator alone retries a refused admission try-lock for at most 15 seconds,
in fresh, empty final transactions. Each refusal is rolled back before a
250 ms abortable pause. Epoch then admission are checked before the heavy
snapshot; the ordinary proof's 3-second lock/20-second statement limits resume
after acquisition. No archive is downloaded again and no source is repinned.
Savepoints, SQL errors, failed rollback/commit, changed proof and unknown outcomes
are never retried. Exhaustion emits the fixed `admission-busy` incomplete code;
no unit update was entered. Other failures retain their existing sealed codes.

Campaign name or other unselected presentation metadata does not change the
proof. Campaign status and current plan do. Work, generation, target, scope,
revision, unit, job, history, recipe and report tuple versions are pinned: even a benign
update of one of those tuples requires a new separately reviewed preview.

After apply, the ordinary stage service decides whether the FAST target and all
other required work have settled. Other pending units and normal campaign,
subsonic, fitting and precise-admission gates remain barriers. Fully ingested
remote executions take the existing replay path, which does not re-enter plan
creation. The operator makes no tombstone that could suppress future genuinely
new material evidence or independently authorized work. Repeating an old apply
fails; inspect current state rather than treating replay as a new authorization.

Run this dedicated command in the existing HUB runtime with deployment role
`hub`, the configured HUB database (`remote_solver_enabled=false`), evidence
bucket and existing workload authentication. It starts no service and contacts no
solver. The former DB-only entry point refuses before connecting: database
packages do not own cloud readers. The sweeper installs the real generation-pinned
report store and original-attempt store, with no alternate source or credential
flag. Both JSONL and shared-result report formats keep their native verification.
The operation has a five-minute deadline, existing per-report read limits and
20-second SQL/3-second lock bounds. SIGINT/SIGTERM abort preparation; cancellation
is checked around the guarded update, and pending work is joined before adapters
and connections close. A lost response can leave the outcome unknown: inspect
unit state and obtain a new reviewed preview rather than replaying automatically.

Archived raw-attempt digests still require the existing completed shortening
event, original application SHA and matching native history projection. Mixed
remote histories additionally hydrate cold attempts through the real HUB attempt
reader before the transaction. Missing/corrupt objects, wrong generations,
ambiguous claims, stale signatures and incomplete groups continue to refuse.
