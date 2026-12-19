# Remove obsolete Fast-v2 HZ scratch

Use `scripts/deploy/retire-finished-fast-v2-hz-scratch.py` only for the pinned
retired benchmark `low-mach-fast-v2-20261031-a`. Its original ownership proof
has 62 Hub jobs, 61 signed HZ assignments, 54 canonical attempts, 51 results,
51 archives/blobs and 3,523 evidence artifacts. Job-owned and current-attempt
results each account for only 12 rows; neither subset replaces the full census.
The operator preserves those scientific rows and the current source campaign.

This procedure removes disposable native calculation directories. It does not
require a GCS backup, cloud credentials, archive readback, solver restart,
campaign-wide pause, or a scheduler lock. It does not perform a full solver
domain reset. Read the [fence design](fast-v2-scratch-fence.md) before adoption.

## Prepare the operator and guards

Apply migration `0262_retired_fast_v2_scratch_fence.sql` through the normal
database migration workflow on both hosts. During integration this branch's
migration is intended to become **0264**; see the renumbering note below.
No engine service recreation is needed for the SQL guard installation itself.
Before preparing/adopting a fence, integrate the matching
`packages/db/src/media-repair.ts` selector changes into the active Node control
plane. They prevent old repairs from failing a shared polling batch. Passive
guard installation alone leaves the identity table empty and changes no jobs.

Use the reviewed operator source together with its unchanged, hash-pinned
`retire-obsolete-hz-generation.py` helper. The existing operator transport owns
the Hub/HZ host and container identities; there is no arbitrary host/path flag.

Supply `signed-pairs.json`, a JSON array containing all 61 original
`[job UUID, content signature]` pairs. Keep the unmatched signed job in that
roster. Do not invent a signature for the separate unsigned Hub-only job.

```bash
python3 scripts/deploy/retire-finished-fast-v2-hz-scratch.py \
  --install-fence-guards < signed-pairs.json > guard-installation.json
```

This explicit action installs passive guards one table per short autocommit
statement. It never removes scratch or prepares an active disposal fence.
Review both hosts' receipts. `status: held` includes busy relation identities;
retry installation after their ordinary transactions finish. Completed tables
are idempotent and do not need another DDL mutation. Shared tables are never
locked together across installation or remote work.

## Preview and discard

```bash
python3 scripts/deploy/retire-finished-fast-v2-hz-scratch.py \
  < signed-pairs.json > fast-v2-preview.json
```

Preview is read-only. Review `jobs`, `held`, `applyBlocked` and `backupRequired`.
The latter is false for this obsolete data. The measured completed stage-1
work, terminal gap/complete units and finished attempts are valid retirement
states. Only the exact exhausted/unclaimed missing-chord media repair shape
gets the obsolete-benchmark exception; it remains blocked, not repaired/done.

Keep the complete `reviewed` array, including held jobs. Its `sha` binds the
signed roster and exact filesystem plan. After reviewing that result:

```bash
jq '.reviewed' fast-v2-preview.json > fast-v2-reviewed.json
reviewed_sha=$(jq -er '.sha' fast-v2-preview.json)
python3 scripts/deploy/retire-finished-fast-v2-hz-scratch.py \
  --discard "$reviewed_sha" < fast-v2-reviewed.json > fast-v2-discard.json
```

Discard rechecks the preview, commits a durable Hub fence, and then adopts the
eligible HZ identities. Adoption can hold while an old snapshot, unfinished
writer or prepared transaction remains. It does not lock or cancel that work.
Once it finishes normally, retry the same reviewed command. A changed plan or
source is refused; generate/review a fresh preview only if no earlier adoption
has bound that plan. Never reset a prepared/active receipt to force a new plan.

Each eligible native owner keeps its external submission lock and accepted
marker, so a late submission cannot recreate it. The operator seals a local
file inventory, publishes the retirement intent, atomically detaches the exact
directory, checks surviving files/readers, removes it and records a tombstone.
The inventory is metadata, not a backup, and is removed after completion.

An interruption after detach leaves a sealed stage and intent. Retry with the
same operator source, reviewed array and SHA. Added/replaced files, changed
owners, new readers or an unauthenticated historical stage remain held. Never
delete the stage or its inventory manually to make the check pass.

## Read the result

`retired` means native scratch was removed and its tombstone persisted.
`already-retired` and `absent` are idempotent observations. A submitted SSH
command is not completion evidence; inspect the returned per-job result.

Every selected signed job appears in either `jobs` or `held`. Extra unique
results/attempts, foreign continuations, shared files, redirected roots,
unknown files, forensic markers, ambiguous claims and live ownership remain
separate holds. Independent eligible jobs can finish without removing those
held directories. The unmatched completed job
`e508e695-8ae9-4885-9b5e-2c980a1aea78` remains held because its unique worker
evidence is outside the retained Hub attempt census. The unsigned Hub-only job
is independently proved and is never sent to HZ as a deletion target.

The result does not mark repairs successful or change solver evidence,
coefficients, acceptance, profiles, promises or job statuses. No partial run
is published as solved evidence.

## Integration numbering

This checkout intentionally retains **0262**. When integrating as **0264**,
rename the SQL file and update its journal `idx`, `tag`, and ordering timestamp
`when`. Update the operator's migration help/refusal strings and both documents
that mention the old number. SQL object names and test fixtures are independent
of that number. Keep the original benchmark/proof/generation pins. Renumber
before production preview/adoption, since any operator source edit changes the
plan digest. No production action is performed by the local acceptance tests.
