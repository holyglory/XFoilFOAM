# Paid wake successors across worker builds

Changed worker builds remain refused. There is no transition flag, approved
build-pair list, evidence import, activation or extra retry allowance in this
change. The existing same-build review, activation and opening predicates and
their immutable digests remain the authority.

A refused operator `preview` can report a version-1 diagnostic containing only
fixed field names and booleans: whether a current binding exists, whether its
wake gateway is present, whether it has a build, and which bound identity
fields differ. This is diagnostic information, never an equivalence or credit
certificate. Activation and disable failures retain the existing unconfirmed
message because an operator must reconcile a possibly committed mutation.
Unknown errors never disclose their text or data through this diagnostic.

## Feasibility boundary

`steadyMaintenanceBinding` authenticates a current registration, advertised
build and logical capability contract. `EngineIdentity` deliberately excludes
source and image provenance. `EngineRuntimeIdentity` carries those separate
facts after a worker accepts or produces an execution. The current wake probe
does not bind all serving workers' image and application source digests into
the pilot window. A build-label match cannot establish an exact runtime-image
match. An operator-provided hash or a dictionary comparison cannot fill that
gap by itself.

The R99-to-R105 source comparison also includes the shared RANS hold and case
builder paths. An apparently equivalent dictionary generator does not prove
equivalent cold execution or acceptance. Authenticated original archives prove
custody of the previous evidence, not execution on the rebuilt worker.

Consequently an exception inside `verifyWakePredecessor`, or substituting the
new worker hash for the previous one, cannot meet the requested proof boundary.
A safe compact transition is unavailable with the current runtime admission
contract and the supplied old-build evidence. Keep the refusal; use the
existing targeted recovery workflow under its ordinary allocation and owner
authority, or retain the exact genuine prior runtime for an ordinary
same-build review. Neither alternative is authorized to launch by this change.

## Requirements for a separately reviewed version-1 transition

These are requirements for a future explicit implementation, not a supported
request format or an approval. No transition may be enabled from this document.

1. Authenticate all twelve immutable predecessor credits through the existing
   signed assignment, exact start, physical-stop, charged-time, accepted-CFD,
   current archive generation and member checks. Preserve their original
   runtime/source identities, charges, review and window hashes. Recheck these
   facts at activation and opening. No replacement results or extra credits.
2. Independently verify the old and new wake dictionaries for each of those
   twelve exact physical inputs. Include the effective schemes, solution and
   hold controls and initial conditions, rather than only a hash of the source
   generator. Read archived material as data; never execute archive content.
3. Require a real matched cold acceptance return with exact target, geometry,
   mesh, angle, initial state, physical and numerical inputs, original budget,
   complete native logs, final hold/field/archive evidence and the actual
   acceptance verdict. Account for all matched members and failures. Reusing an
   old result, a synthetic receipt, generated dictionaries, or an aggregate
   pass count cannot prove this requirement.
4. Bind the exact old/new build pair, source revisions, application source
   digests, runtime image digests, solver binaries/package and architecture,
   unchanged registered worker/credential/capacity and active logical contract.
   The serving runtime must acknowledge the exact expected pins before a
   transition can open or start. A different build, image, contract, worker,
   campaign, epoch, plan, generation or predecessor must refuse.
5. Require an explicit operator binding to the independently reviewed source
   and complete evidence pins in version control. The immutable proof digest
   and binding digest must enter the successor review and window digest.
   Preview, activation, opening and start must consume the same exact proof;
   no environment flag, self-attested approval or implicit fallback.
6. Preserve the old same-build branch byte-for-byte in meaning and preserve
   all paid-history, distinct-untried-unit, remaining-budget, in-flight,
   adverse-result, disable, expiry and immutable-ownership gates. Do not
   reclassify prior evidence or change fresh, standard, 90 m/s, 166 m/s or
   precise work. Use existing immutable JSON storage if it suffices; no
   migration is currently needed.

Missing, stale, ambiguous, changed or unauthenticated proof refuses the
transition without granting work. A separately implemented runtime proof must
be reviewed before any new transition API or production authorization exists.
