# Paid FAST evidence classification and re-evaluation

A completed valid raw point must receive a scientific verdict before remote
settlement decides whether its paid claim succeeded. The settlement lane now
asks the existing bounded classifier first and waits if a valid final point
still has no verdict. Archive custody and all scientific requirements remain
mandatory. Rejected evidence stays rejected; missing classification never
stands in for rejection. A temporary rejection solely for an unverified
momentum scheme also waits while that technical proof remains unavailable;
a confirmed scheme mismatch remains a rejection. The independent fallback can revisit ingested
stage-2 evidence under the same exact, latest, unowned, pointer-less cell guards
already used for precise steady evidence.

For live investigation, run [the read-only SQL screen](paid-fast-classification-diagnosis.sql)
with an exact private JSON array of 1–32 raw attempt IDs. It returns labeled
claim, unit, classification, cell, scope, archive and ownership observations.
It does not certify the contents of an archive or interpret the solver hold.
Review every supplied ID and preserve missing rows as unresolved. In particular,
completed units, newer claims, occupied cells and closed work are separate
blockers; they are not automatically reopened or recredited.

An already ingested paid claim that failed solely while its verdict was absent
can be re-evaluated with one finite HUB operator. It accepts exactly one existing
execution, unit, spent claim token and raw result-attempt ID. It requires the
current paused campaign, current epoch and plan, active stage-2 generation,
latest third claim, the original single-use gap reason, no owner, an empty
canonical cell, a completed job, a disabled grant and its ended original pilot
window. It cannot consume another grant or open a window.

```sh
pnpm --filter @aerodb/sweeper recheck:paid-fast-evidence \
  EXECUTION_UUID UNIT_UUID CLAIM_TOKEN RAW_ATTEMPT_UUID --dry-run
```

The preview authenticates the signed final report and exact point receipt,
complete archive custody, original application digest, physical setup and
geometry, stop proof and archive members. It runs the normal classifier and
tentatively resolves the mutable claim and unit inside a transaction. The
**unchanged full production FAST credit predicate** must then pass; this includes
the archived final hold, requested momentum scheme, unambiguous forces, exact
recipe, runtime and paid-grant ownership, review and report-progress rules.
The normal cache and canonical-result publication path must also select that
same stored raw attempt. Any refusal rolls everything back. Preview always
rolls back, including classifications and cache writes; it is not an SQL
`READ ONLY` transaction.

After reviewing a successful preview, an authorized operator can repeat it
with the returned `reviewSha256`:

```sh
pnpm --filter @aerodb/sweeper recheck:paid-fast-evidence \
  EXECUTION_UUID UNIT_UUID CLAIM_TOKEN RAW_ATTEMPT_UUID --apply REVIEWED_SHA256
```

Apply repeats the proof under the existing admission and campaign locks and
refuses a changed review pin. It corrects only the mutable scheduling outcome
and publishes the already stored evidence. It does not change raw solver
attempts, signed reports, archives, spent grants, budgets, charged time,
recipes, recovery plans or windows. It starts no jobs and creates no attempts.
Repeating an already applied selection is refused without another change.
The CLI uses the existing HUB database, bucket and workload identity, with
bounded SQL, archive reads and a two-minute cancellation signal.

This command is a local implementation candidate. Running it on production,
deployment and any live write require the owner's operational authorization.
Read-only observations and passing isolated tests do not establish that a live
point has been recovered. Preserve the private case inventory outside source
control; no production case identifiers belong in this document.
