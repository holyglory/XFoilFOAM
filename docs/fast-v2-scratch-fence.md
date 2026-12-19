# Fence for disposal of the retired Fast-v2 benchmark

This fence permits deletion of obsolete HZ scratch without keeping a Hub
transaction open during SSH, file inspection, or removal. It belongs only to
benchmark `low-mach-fast-v2-20261031-a`, original campaign
`745a31d2-ea7c-4784-84d5-c1a06613fbbf`, and its pinned immutable ownership proof.
It does not alter scientific results or provide a general campaign reset.

The retained ownership rules already prevent campaign recreation and changes
to the retained plans and generations. They do not prevent new dependencies
on the jobs/results or reopening an exhausted media repair. Therefore a
read-only preview alone cannot authorize later removal.

## Installation

Migration `0262_retired_fast_v2_scratch_fence.sql` creates two small private
tables and the guard functions. It does **not** install triggers on shared
tables inside the migration transaction. The operator's separate
`--install-fence-guards` action installs one relation at a time in autocommit
statements, with a 100 ms lock timeout. A busy relation returns its own hold;
other relations can finish. Repeating installation preserves current guards.
No source campaign, solver heartbeat, engine service, or native file is changed.

The guards cover exclusive identities, their foreign-key consumers (including
composite foreign keys), named execution identities, continuation envelopes,
and job-directory storage paths. Shared physical targets, airfoils, numerical
recipes, setup revisions, epochs and solver registrations are not fence keys.
Guard readiness checks the current catalogue and exact trigger arguments;
an added consumer or disabled/outdated guard blocks adoption until reviewed.

## Preparation and adoption

1. Preview the entire signed roster and preserve every hold. The Hub checks
   the original proof and current graph. HZ checks its own terminal jobs,
   signed submissions, dependencies and native contents. No database rows or
   native files change during preview; cloud credentials and backup readback
   are unnecessary for this expressly disposable data.
2. On reviewed discard, prepare the exact Hub keys and receipt in a short
   transaction. The receipt binds the proof, operator source, HZ plan and
   identity arrays. Scientific rows stay unchanged. HZ later prepares its own
   keys only for eligible jobs, preserving held jobs and their extra results.
3. After the keys commit, record a transaction-ID visibility frontier. Adoption
   uses transaction IDs, not wall-clock order, to detect old snapshots. It
   conservatively refuses unfinished writers and prepared transactions and
   requires sufficient database visibility to inspect them. This is a hold,
   not a pause or lock on those writers. Retry after their normal completion.
4. Lock the one private receipt row and recheck the complete scope using fresh
   read-committed statements. Every matching mutation takes a shared lock on
   that same private row. Old snapshots cannot bypass adoption; writers with
   an old snapshot are refused, and pre-publication transactions must finish.
5. Commit the active receipt before remote or filesystem work. Thereafter
   matching inserts, updates and deletes are refused, including explicit
   recovery and newly attached foreign-key consumers. Ordinary media pollers
   skip prepared/retired result identities so a historical repair cannot
   fail an otherwise useful live batch. Shared/current work remains writable.

The Hub validates new UUID consumers against the original retained inventory.
New consumers outside that inventory are holds. Existing archive/member/media
relationships have explicit ownership rules, and active upload/reclaim claims
remain holds. Catalogue installation never licenses a new live reference.

Receipts and identity keys cannot be reset, widened, or deleted through the
normal workflow. A partial HZ discard retains the same receipt and plan. Keep
the exact reviewed operator source until that discard is finished; changing
its source requires a new review, not overriding the stored fence.

## Scope and evidence

Stage-1 work must be complete; stage-2 work may be complete or gap. Work, units
and attempt tokens must exactly match the proof. Claims must be absent and
attempts finished. An exhausted media repair is disposable only when it is an
exact retained result/attempt, blocked at 3 of 3 attempts with the exact missing
reference-chord error, no claim token/expiry, no selected recovery receipt, and
no downstream finalization. It is not relabeled done or repaired.

The local acceptance suite uses two isolated PostgreSQL schemas and native
directories, replacing transport only. It exercises real SQL, per-table guard
installation, reference races, old snapshots, explicit recovery refusals,
unrelated writes, the actual TypeScript media selector, file removal and
interrupted replay. It does not execute production SSH or cloud requests.

## Renumbering during integration

Keep `0262` on this isolated branch. The integration owner intends to rename
it to `0264`. Rename the SQL file and update its journal `idx` and `tag`; ensure
`when` is later than the combined branch's preceding migration so an existing
database will apply it. Update the operator's migration help/refusal text and
the documentation links/references. No SQL object name or test fixture uses
the migration number. Preserve the benchmark/proof/generation pins. Generate
a fresh preview after integration: source edits change the reviewed plan.
