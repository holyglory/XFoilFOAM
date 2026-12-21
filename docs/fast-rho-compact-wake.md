# Compact wake V1 for FAST gas tail V2

This is an engine capability. It does not activate a campaign or authorize a
grant. The Hub must verify the selected campaign, worker, current stage 2
assignment and single-use grant before passing the exact sealed request to
the private gateway. Keep activation withheld pending independent matched
holdout and safety review.

## Request and pool

Use explicit integer `solver.fast_rho_tail_version=2` for
`openfoam-fast-rho-tail-v2`. Omitting the marker preserves ordinary execution.
V1 stays on its original path. No selector, wake override, continuation,
allocation change or retry is part of this option. Both gateway inventories
and every serving worker must confirm `fast_rho_tail_version=1`,
`fast_rho_tail_v2_version=2` and `fast_gas_projection_version=1` for OpenCFD
2606. The existing authenticated, uncached worker check accepts
`GET /capabilities/fast-rho-tail-workers?version=2`. The unversioned probe
still tests V1 alone. A caller must check the additional V2 field explicitly.
Submission repeats the pool proof. A worker also verifies the persisted
request, execution identity, fresh directory and serial pressure monitor.

Only one cold finite-edge angle at exactly 90 m/s is eligible. Keep the
original dry air at 288.15 K and 101325 Pa with the reviewed NASA7 heat
capacity and polynomial transport. Keep the smooth y+40 wall, SST intensity
0.001 and viscosity ratio 10. The case retains static freestream, the
potential initialization, 0.30 pressure and velocity relaxation, and the
existing steady numerical settings. One serial 900-second cumulative
allowance covers initialization and one trajectory including its original
hold continuation within 2,300 iterations. No upwind restart or alternate
mesh is allowed.

## Same geometry as the private compact comparison

The input mesh remains `blockmesh-cgrid` with 84 surface, 52 radial and 40
wake divisions, radius 15 chords, wake length 12 chords and span 0.1 chord.
Resolve the first wall height on that original recipe. The internal mesher
`blockmesh-cgrid-finite-compact-v1` uses cache version
`finite-edge-compact-v1`. Its cold directory and evidence record the actual
mesh key. No caller can select the internal mesher directly, including via
an alternate mesh slot.

The assembly is the compact arm from compact99c, using the existing native
compact generator. It keeps the airfoil coordinates, physical trailing-edge
face, upstream blocks and first wall spacing. It redistributes the outer
downstream cuts, widens the wake core after the first column and combines
rows as axial cells grow. Every join must close. Only the airfoil wall,
inlet, outlet and empty front/back patches may remain. Require a fresh
successful checkMesh, original generated dictionary, exact mesh identity
and complete archive. No aspect-ratio exception qualifies.

## Evidence

A positive `fast_rho_tail_hold_guard` carries version 2 and the V1 window,
log and force fields. It adds `mesh_manifest_sha256`, `final_u_sha256`,
`final_t_sha256`, `final_p_sha256`, `max_local_mach` and `sonic_cells=0`.
Match those hashes to this attempt's archived mesh manifest and the final
integer iteration's U, T and p members. The solver stamp records the recipe
and actual mesher and cache version. The startup decision retains the
existing projection format. A native hold needs the full 200-sample force
window, final airfoil y+, a successful field export, no pressure limiting
anywhere, no material failure and no final-window turbulence bounds.
Recompute Mach at every stored cell from its three velocity components
and temperature-dependent sound speed. Refuse sonic flow, missing or
changed evidence and incompatible identities. A diagnostic attempt remains
distinct from a proven hold. A V1-only reader must reject V2.
