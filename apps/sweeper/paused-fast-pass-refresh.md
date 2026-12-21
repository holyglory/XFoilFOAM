# Refresh FAST nominations on a paused campaign

Run this one-off operator command on the HUB from `apps/sweeper` after regular
FAST pass adoption. Keep the campaign paused. Use the current epoch, plan,
generation and its sealed `scope_signature`. Supply 1–8 distinct Stage 2
**work** UUIDs in review order. Only dirty subsonic pages at the current
frontier with an existing initial template qualify. Every work item must
fit in the same planner turn (2,048 grid angles and 52 complete positions
in total). A held, missing or busy page refuses the whole request.

Set `EXPIRES_AT` to an absolute UTC time with milliseconds within the next
ten minutes. Preserve every argument for the second command.

```bash
scope=(
  --campaign-id "$CAMPAIGN_ID" --epoch-id "$EPOCH_ID"
  --generation-id "$GENERATION_ID" --plan-revision-id "$PLAN_REVISION_ID"
  --scope-signature "$SCOPE_SIGNATURE" --expires-at "$EXPIRES_AT"
  --work-id "$WORK_ID"
)
node --import tsx src/paused-fast-pass-refresh-cli.ts preview "${scope[@]}"
```

Preview takes the planner locks and changes no campaign data. Check every
entry in `result.review.targets` against the approved work, physical target,
source revision, original recipe, exact angles, pass quota and verified credit.
The planner decides the entire page. A null unit ID means that apply would
create an adaptive position. A page may also have no eligible nominations.
Never substitute a study label, ordinal or template UUID for a unit ID.

Only after approval, use the exact `result.reviewSha256` from that preview.

```bash
node --import tsx src/paused-fast-pass-refresh-cli.ts apply "${scope[@]}" --review-sha256 "$REVIEW_SHA256"
```

Apply recomputes the review, inserts any approved adaptive units and publishes
only the reviewed pages in one transaction. Normal database change notifications
remain in effect. The command leaves the campaign paused and never creates
a grant, attempt or dispatch. If confirmation is lost, inspect the exact
pages and their unit rows before another review. A clean page rejects replay.

Use `result.nominations` to match work, target, exact angle and original
recipe to the issued unit UUID. For a gas trial, use the separate
[FAST rho tail preview](fast-rho-tail-policy.md) to verify the current
nomination and all pilot conditions. The refresh digest authorizes no pilot.
