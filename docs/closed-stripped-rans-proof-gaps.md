# Closed RANS jobs after an older case strip

The older generic case strip does not authorize removal of everything left in
the job directory. `stripped_at`, `.stripped.json`, the old byte counts, an
acknowledged stop, and a `closedProgressiveScan` reason are not a current
inventory of those remaining files. Do not clear the timestamp or manufacture
`closedProgressiveFiles` / `closedWorkingFileRead` receipts to admit the job.

This source investigation did not read a production job, credentials, or private
evidence. It establishes gaps in the current supported proof path, not whether
any particular production archive or original-media receipt is missing. The
reported 13,602 jobs and 40.3 GB have not been independently measured here.

## Proof required before enabling deletion

| Boundary | Current gap | Required proof or repair |
| --- | --- | --- |
| Prior case strip | Ordinary planning, registration and retirement require an unstripped job and an exact completed ordinary working-file plan. The older generic report supplies neither. | Add a distinct, explicitly bounded adoption path that preserves the original timestamp/report, binds the actual remaining file inventory, and obtains a fresh native owner and plan. Do not relabel the old operation as verified ordinary reclamation. |
| All RANS attempts | An eight-attempt, six-accepted fixture with 48 PNGs can include two image-free RANS attempts. Both `pointImages` and the native result/manifest reader require images for RANS when inspecting media. Retirement also refuses failed RANS attempts. The real cohort's distribution and classifications remain unverified. | Define an explicit proof for rejected, image-free RANS attempts. Authenticate each attempt's signed manifest, steady method, classification and exact owner; retain every attempt and exclude rejected attempts from accepted results. Never omit attempts or call them URANS. |
| Complete archive recovery | A stored receipt or object-level read is insufficient for the remaining dictionaries, fields and logs. | Reopen every exact signed archive generation and stream it to completion through the native all-member restore. Match member hashes/sizes, manifest, archive inventory and scientific identity; repeat ownership checks afterward. Missing, changed, excluded or unowned members must hold the job. |
| Original media | Solver bundles and scaled display images do not establish custody of original PNGs/MP4s. | Obtain the independent original-media receipt and fresh challenge/readback for every original, bound to its media id, attempt, report, assignment, byte size, checksum and immutable generation. Preserve the existing create-only preparation and refusal rules. |
| Remaining dictionaries and other originals | The ordinary duplicate plan deliberately keeps restart dictionaries, mesh and latest fields. Full retirement also recognizes a finite scratch vocabulary; a familiar filename alone is not proof that changed legacy bytes are archived. | For the new adoption path, map each remaining original to an authenticated archive member and compare its actual bytes, or retain it. Never extend the scratch vocabulary merely to dispose of a leftover. |
| Historical raw custody | `historicalRawFiles` belongs to a separate registered custody and restore-route contract. Ordinary registration/retirement explicitly exclude it. | Resolve the complete historical receipt set and original member routes separately. Preserve its provenance; do not ignore the field or reinterpret it as an ordinary brokered working-file receipt. |
| Execution and continuation ownership | Cancelled local status, completed engine status and hub completion do not replace all owner checks. | Reaffirm the registered assignment/current hub authority and checkpoint release. Fence ingestion/delivery claims, children, CFD attempts, URANS/precalc/verification continuations, repair/recovery work, references and quarantines, then recheck under database/native execution and publication locks immediately before mutation. |

No deletion eligibility or production behavior is changed by this investigation.
The parent retains the operational decision and must obtain the actual evidence
above before applying any future adoption path.

## Verification

The existing PostgreSQL integration suite now reproduces the eight-attempt,
six-accepted, 48-original-media shape with signed archive receipts. It checks
ordinary preview, automatic selection and retirement preview/apply, including a
prior `historicalRawFiles` entry. Refusal must preserve job metadata, attempts,
results, media, archive receipts and hub receipts without native/network work.

The existing native retirement fixture restores eight real archives and retains
48 original PNGs plus 48 distinct scaled PNGs. Its mixed RANS case has the older
strip marker and no invented ordinary completion. The current media contract
must refuse it, an omitted failed-attempt inventory, a partial keep-set and a
false URANS tag without changing files, receipts or submission fences.
An otherwise supported accepted-RANS retirement also refuses a prior generic
strip marker, even with its ordinary completion and original-media proofs.

Run the existing governed `original-media-custody` graph's `retirement-compat`,
`native-originals` and `types` checks. The nearest existing positive retirement,
changed-generation, corrupt/missing archive, original-media and owner refusal
cases run alongside these regressions. These are isolated fixture boundaries,
not evidence that the production cohort is deletable.

## Explicit adoption of complete converged RANS survivors

The manual `retire-worker-job` entry point has a separate legacy path. It is not
called by retention ticks, automatic selection, or ordinary retirement. The
ordinary refusal above remains in force. No production cohort is admitted by
its old timestamp, report, byte counts, marker path, or scan reason.

Use the existing registered worker environment and one exact job UUID:

```sh
pnpm --filter @aerodb/sweeper exec tsx src/retire-worker-job.ts --legacy-rans-preview UUID
pnpm --filter @aerodb/sweeper exec tsx src/retire-worker-job.ts --legacy-rans-prepare UUID
pnpm --filter @aerodb/sweeper exec tsx src/retire-worker-job.ts --legacy-rans-prepare-preview UUID
pnpm --filter @aerodb/sweeper exec tsx src/retire-worker-job.ts --legacy-rans-apply UUID PLAN
pnpm --filter @aerodb/sweeper exec tsx src/retire-worker-job.ts --legacy-rans-recover UUID PLAN
```

For a manually reviewed legacy cohort, use the exact-list commands as a
two-step operator action. The scope file is canonical JSON with this shape:

```json
{"version":1,"kind":"legacy-rans-exact-list-scope","jobs":["UUID-1","UUID-2"]}
```

The ordered list must contain one through eight distinct UUIDs. Compute its
SHA-256 over that canonical JSON and run preparation with the pinned hash:

```sh
pnpm --filter @aerodb/sweeper exec tsx src/retire-worker-job.ts \
  --legacy-rans-list-prepare SCOPE.json SCOPE_SHA256 > PREPARED.json
```

Preparation calls the existing `--legacy-rans-prepare-preview` operation once
per UUID, in file order, with one job active at a time. Every item must return
a fresh planned receipt. The output contains the full preview identity and a
per-job timing summary. Review the output and its `reviewSha256`, then apply
only that exact artifact:

```sh
pnpm --filter @aerodb/sweeper exec tsx src/retire-worker-job.ts \
  --legacy-rans-list-apply PREPARED.json SCOPE_SHA256 REVIEW_SHA256
```

Apply verifies the ordered scope, each prepared plan and the reviewed hash
before it starts. It then invokes the existing single-job apply operation one
at a time. Each job independently repeats current ownership, challenge,
archive, media and fence checks. A held, missing, changed, non-cancelled or
uncertain job stops the list and leaves that job in place. Earlier successful
jobs retain their independent receipts. There is no discovery, daemon, native
multi-job packet, automatic retry or automatic recovery. Preparation never
creates retirement authorization. The existing single-job commands retain
their behavior.

Preview performs no uploads or local writes. Preparation is optional when every
original already has custody. It uses the existing create-only original-media
upload gate. On the first explicit prepare-only turn, the existing small-PNG
preflight may use up to eight serialized waves (64 files total and 16 MiB per
invocation) when every transfer candidate, including native originals and
selected v8 renditions, is a PNG no larger than 256 KiB. Mixed, large or
non-PNG candidates retain the ordinary eight-file boundary, and preview, apply
and recover retain their current behavior. A budget hold leaves completed
uploads acknowledged without granting retirement. Repeat preparation explicitly,
then obtain a successful preview. Apply requires the
exact preview plan and repeats archive restoration, scientific comparison,
original-media challenges, and current owner/checkpoint checks.

`--legacy-rans-prepare-preview UUID` combines one bounded preparation turn and
the full native preview for that exact job. It shares one cancellable read
session and the existing closed-worker retention lease, with a read-only local
database connection. Missing custody uses the same create-only uploads and
small-PNG limits as prepare; an incomplete turn returns a budget hold without
a plan. On completion it returns the same planned receipt and digest as a
standalone preview with unchanged inventory and custody generations. Fresh
challenges and timestamps are verified but do not change the digest. The final
owner, checkpoint, local state and reference checks still run. It writes no
local metadata or retirement authorization and never detaches or removes the
job. An existing retirement authorization refuses this combined action; use
the separate explicit apply or recover command. Apply and recover keep their
current full verification behavior.

The supported scope is an ingested, locally cancelled, engine-completed
registered execution with a cancelled/expired local promise: every attempt must
be current, done, converged steady RANS with `valid_for_polar=true`, no error or
stall, exact archive and retained-hub receipts, and all eight original PNG fields.
The explicit legacy path also admits `needs_urans` only when the separate result
and attempt classifications agree on that state, classifier version, physical
identity and owner, with no supersession. Pairs may independently be `accepted`
or `needs_urans`; an all-`needs_urans` job is supported. Existing accepted combined
classification records retain their compatibility, but a lone or combined
`needs_urans` record never grants authority. A disagreement or an unknown/rejected
state holds the whole job. The classifications are bound and rechecked without
changing them, signed solver points, or public polar eligibility. A provisional
classification never grants accepted-CFD publication or ordinary retirement.
The existing
delivery, ingestion, child-job, checkpoint, continuation, repair, recovery,
reference and quarantine holds still apply. Failed, stalled, URANS, historical-raw,
or ambiguous inventories remain held. The bounded implementation permits up to
32 such attempts; the focused fixtures exercise two and eight.

The native reader inventories actual survivors under the execution and
publication locks. It authenticates every manifest and reclaim ledger, matches
the complete native scientific points with their signed identities, and restores
every pinned archive through the existing all-member verifier. Remaining solver
files must match exact bytes at the versioned generator's archive paths,
including pressure-initialization dictionaries and originals. A scratch basename
never grants custody. Distinct old scaled PNGs without exact archive coverage
hold the whole directory in place; they are neither discarded nor treated as
original-media receipts. Unknown files, links and shared files also hold it.

Authorization is stored only under `strip_report.legacyClosedRansRetirement`.
It retains the original report and exact timestamp, a distinct
`legacy-closed-rans-inventory`, native owner, archive readback identity and
original-media receipts. Existing report keys and `stripped_at` are preserved.
Neither ordinary completion/read receipts nor a missing `.stripped.json` are
created or relabelled. Short commit/removal transactions use target row locks,
not table locks, and perform no remote reads.

Removal uses the existing external submission fence, atomic detach and crash
journal. Recovery can finish only the exact authorized detached tree. If a crash
occurred before detach, recovery refuses; a fresh preview and apply must reprove
the still-present tree. A new or changed file in a detached tree blocks recovery.

The existing governed `original-media-custody` graph covers this path through
`retirement-compat`, `native-originals` and `types`. Its fixture boundaries do
not establish that any production job is eligible; deployment and operational
application remain separate actions.

The eight-attempt journey also previews paired provisional and mixed
accepted/provisional jobs, removes an all-provisional job without relabeling
scientific rows, and holds a classification change during archive readback.
Failed/image-free mixtures and ordinary admission remain negative controls.
