# hz-solver2 OpenCFD 2606 cutover

This runbook upgrades only the dedicated remote solver `hz-solver2`. It does
not run the production hub's campaign-successor transition and it does not
copy the hub's GCS credentials. The hub remains authoritative for catalog,
promises, accepted result identity, and final GCS evidence. The remote solver
keeps its complete `tar.zst` evidence on the existing Docker volume until the
hub acknowledges the corresponding delivery.

## Persistent deployment profile

Install the remote-solver values from `.env.remote-solver.example` into the
existing owner-only `/opt/airfoils-pro/state/.env.deploy`; preserve every
unrelated secret already in that file. Install
`scripts/deploy/docker-compose.remote-solver.yml.example` as
`/opt/airfoils-pro/state/docker-compose.remote-solver.yml`. The state file is
external to versioned releases on purpose.

The exact invariants are:

- `AIRFOILFOAM_DEPLOYMENT_ROLE=remote-solver`
- `COMPOSE_PROJECT_NAME=hz-solver2`
- both the base deployment Compose file and the external remote-solver
  override are used for every Compose operation
- worker CPU budget, case concurrency, Celery concurrency, and container CPU
  limit share one validated capacity value. The original cutover used
  64 slots. The R100g handoff requires the current 96-slot profile
- evidence bucket is empty, object prefix is `solver-evidence/v1`, compression
  is Zstandard level 10, and remote-only is explicitly false
- the existing `results`, `engine_runtime`, and `pgdata` volumes remain mounted

Do not put `GOOGLE_APPLICATION_CREDENTIALS`, a service-account key, the hub's
bucket name, or any other GCS credential on this server.

Before promotion, validate the state without printing the expanded Compose
configuration (it contains secrets):

```bash
cd /opt/airfoils-pro/app
python3 scripts/deploy/deployment-env-preflight.py \
  --app-dir /opt/airfoils-pro/app \
  --state-dir /opt/airfoils-pro/state \
  --env-file /opt/airfoils-pro/state/.env.deploy

docker compose \
  --env-file /opt/airfoils-pro/state/.env.deploy \
  -p hz-solver2 \
  -f /opt/airfoils-pro/app/docker-compose.deploy.yml \
  -f /opt/airfoils-pro/state/docker-compose.remote-solver.yml \
  config --format json \
  | python3 scripts/deploy/validate-remote-solver-compose.py \
      --expected-cpu-slots 96
```

Promote the control-plane source through the existing atomic release workflow.
An ordinary `vps-redeploy.sh` deployment deliberately rebuilds only the Node
control plane and leaves the live 2406 API/worker untouched.

## R100g to the reviewed R105 controller

This is an operator procedure for the already completed 2606 installation on
`hz-solver2`. Keep V7 on the present worker until its owner finishes it.
Do not overlap this change with a live pilot, another deployment or reserved
research. The control change keeps the R99 gateway and worker running.
Installing the later engine and commissioning a finite D study are separate
decisions. Neither operation grants solver work.

### Confirm the exact pair

* Obtain the qualified source and operator receipts and the successful HUB
  rollout and health checks for the reviewed full revision. Confirm the
  actual HUB/HZ pairing, returned research reservations and the one approved
  maintenance window. Keep the campaign paused, HZ dispatch off at 96
  slots, all pilot windows ended, all grants inactive and ordinary rollout
  absent. Preserve the protected HUB job and all stored attempts and media.
  Reconcile authorized wall and order withdrawals against current receipts
  before freezing the baseline. Historical acceptance counts can change.
* Use the established paired observations. Recheck the registered solver,
  permissions, runtime and mounts, execution pool, heartbeat, zero active
  HZ jobs, reservations, transfers and owners, queue and process checks,
  storage headroom, reader state and absence of an earlier intent. Confirm
  the completed cutover and certified evidence contract. Leave sync enabled.
* The active application symlink must still resolve to the verified R100g
  release `da79019a412dee0d94ad2c54fc980c1e02f0b7cd`, deployment tree
  `c37b94c4338e4be13c5c38a4b2447113c0015126bdb2a2dfd850bf4c6c8e98dc`.
  Match the full running sweeper container ID against the operator's current
  receipt. Its image must be
  `sha256:968687f099611aa3176ade383ee92a318d0ac3be6887bd9708730d720f4a49ef`
  with engine build `hz-fast-pilots-227d643ac93d-20261221`. Verify its
  Compose image reference is the sweeper tag the build will update.
* Pin the destination commit and the **deployment manifest** `sourceTreeSha256`
  independently from the approved offline package. Compare the package and
  staged bytes with that receipt. Independently record the candidate writer
  SHA-256 by running the following read-only command from the verified offline
  source root. The Git tree object ID and a digest reported
  solely by the stage cannot replace these pins. Stop if anything differs.

```bash
python3 -IB -c 'import runpy; print(runpy.run_path("scripts/deploy/hz-control-transfer.py")["successor_source"]()[0])'
```

Use the reviewed, durable single-service channel with its own immutable
intent, invocation ID and log. Its command payload for this transition is
shown below. Supply the actual approved values privately. Do not copy these
variables into the permanent deployment environment or start twice.

```bash
env STAGING_DIR="${verified_stage:?}/source" APP_DIR=/opt/airfoils-pro/app \
  DEPLOY_OPENFOAM_SERVICES=0 EXPECTED_SOURCE_REVISION="${reviewed_sha:?}" \
  HZ_CONTROL_TRANSFER_FROM=da79019a412dee0d94ad2c54fc980c1e02f0b7cd \
  HZ_CONTROL_TRANSFER_CUTOVER="$reviewed_sha" \
  HZ_CONTROL_TRANSFER_TARGET_TREE_SHA256="${reviewed_tree_sha256:?}" \
  HZ_CONTROL_TRANSFER_TARGET_WRITER_SHA256="${reviewed_writer_sha256:?}" \
  HZ_CONTROL_SWEEPER_ID="${original_sweeper_id:?}" \
  HZ_CONTROL_TRANSFER_TIMEOUT_SECONDS=300 \
  /bin/bash "$verified_stage/source/scripts/deploy/promote-and-redeploy.sh"
```

### Verify the transition and recover only a proven state

The original R99 handoff and version 1 intents retain their original
eight-file checks. R100g and R104 share those eight files.
The explicit successor path also binds four retention files in the exact
order in `SUCCESSOR_FILES` in `hz-control-transfer.py`. Each contributes its
relative path, NUL, raw bytes and NUL to SHA-256. The predecessor has
`fbd7a0c5c10cb7e754fc901808c65e9f5d787f9037dbf10a4016a68d02add966`.
The driver verifies the separate destination fingerprint against the
approved candidate tree at every step. A target file change needs a new review.
The R105 journal runs from the original 0277 boundary through
`0283_paused_fast_finite_d` and `0284_exact_crossed_wall_holds`. Check the
timestamps and SQL hashes for the complete suffix. The historical staging
selector and cold preparation helper are covered by the full deployment
manifest, outside the 12-file writer digest. Re-pin the exact revision and
manifest after any merge, even when the writer digest is unchanged.

Under the common lock, promotion verifies the old tree and writer before
switching the pointer. The new sweeper image carries the non-secret
`io.xfoilfoam.hz-control.release` label with the target revision and tree.
Before pausing, the driver checks the label on the built image and records
its content ID with the two source identities, exact original container,
owner, prior pause and PostgreSQL transaction ID in a version 2 intent.
It repeats the drain and stopped-writer checks, checks the migration journal
and tag before startup, then confirms the new running container, image,
label, engine build and actual writer files before restoring transfers.

* A lost reply can follow a committed operation. Inspect the exact service,
  invocation, log, pointer, application, database, marker and containers.
  The pointer can advance before the transfer pause. Never replay a start,
  clear an intent manually, retag an image or change a transfer flag by hand.
* Pre-migration recovery can restart only the original container and image
  with the original 0277 journal boundary. A surviving named migrator or
  earlier unconfirmed database transaction holds rollback. After migration require the
  verified destination suffix and a different container on the recorded
  image. An unexpected suffix, unknown transaction or changed writer holds
  recovery. No database or application downgrade is performed.
* A surviving marker requires independent review and separate authorization.
  Preserve the exact bytes of `/opt/airfoils-pro/state/hz-control-transfer.json`.
  With the same reviewed revision, tree and **original** container ID, use
  the promoted target's reconciliation mode once. It restores only the
  recorded prior transfer state. Use the original procedure for v1 markers.

```bash
cd /opt/airfoils-pro/app
env DEPLOY_OPENFOAM_SERVICES=0 \
  HZ_CONTROL_TRANSFER_FROM=da79019a412dee0d94ad2c54fc980c1e02f0b7cd \
  HZ_CONTROL_TRANSFER_CUTOVER="${reviewed_sha:?}" \
  HZ_CONTROL_TRANSFER_TARGET_TREE_SHA256="${reviewed_tree_sha256:?}" \
  HZ_CONTROL_TRANSFER_TARGET_WRITER_SHA256="${reviewed_writer_sha256:?}" \
  HZ_CONTROL_SWEEPER_ID="${original_sweeper_id:?}" \
  HZ_CONTROL_TRANSFER_RECONCILE="${reviewed_marker_sha256:?}" \
  /bin/bash scripts/deploy/vps-redeploy.sh --reconcile-hz-transfer
```

Require a verified service result, absent marker, restored transfer state,
unchanged protected containers, no new work and fresh paired health and
custody checks before handback. The release label is evidence of build
identity only. This adds no new principal, credentials or permissions. The ownership, server-side credentials, access, archive
verification and fresh restore requirements in
[security-assumptions.md](../security-assumptions.md) still apply.

### Later R105 engine maintenance for a separately commissioned D

Only after explicit engine-maintenance approval, verify the promoted R105
revision and tree, the successful control closeout, no pending marker or
drain, the expected engine application digest and the current 2606 numerics-2
pool. Repeat the real current idle, research, queue, process, full delivery
and owner checks. Record exact pre-change pool, transfer and writer states.
Use a fresh shell and the reviewed unique build ID.

Finite D defaults to disabled. The control handoff must leave the HZ
profile intact. For a separately approved D engine installation, include
the reviewed external HZ Compose override in the maintenance plan and
verify that the effective environment of **both** `api` and `worker`
contains `AIRFOILFOAM_ENABLE_FAST_FINITE_D=true`. The base Compose file
does not forward that setting from `.env.deploy`. Keep HUB unchanged.
If either service lacks the opt-in, hold commissioning. Require the exact
reviewed engine build and application digest, the gateway capability and
a fresh authenticated v1 worker probe before any D window. These checks
grant no work.

```bash
cd /opt/airfoils-pro/app
scripts/deploy/rebuild-remote-solver-engine.sh "${reviewed_engine_build:?}"
```

The completed-state path quiesces transfers, stops writers, closes pools
and checks safety before and after the build and again before recreation.
It installs the engine and Node runtime, verifies the application digest,
health, stored volume and worker limits, then restores pool, writer and
transfer state. Preserve existing promise leases. A failure requires
review under the existing complete-state procedure. Do not use the initial
2406 cutover, a raw Compose restart, the gateway-only recipe or an old
rollback receipt. Verify the new worker and gateway build, numerics-2,
96 slots, nofile 65536/524288, permissions, heartbeat, zero new admissions
and the exact D capability and proof contract on both sides. Leave HZ
dispatch off and the campaign paused for the separate owner decision.

## Post-engine R105 to a reviewed sweeper successor

This HZ-only operation replaces the sweeper and applies migration 0285. The
R105 gateway, worker, Node API, web, media repair, storage and database
containers stay in place. Leave all leases, grants, dispatch, solver pools,
credentials, external Compose, engine build and case directories alone.
R99 and R100g still use their own v1 and v2 procedures.

### Prepare a new release and a single operator window

* Require completed integration, independent source and operator receipts,
  the matching healthy HUB rollout, a current custody record and explicit
  activation for the exact final commit. HUB observation is read-only.
  The original 965bdabbd228 package lacks this entry point. Regenerate
  the package, stage and guards after **every** merge. Pin the full SHA,
  deployment manifest `sourceTreeSha256` and ordered 12-file SHA-256
  independently, using the offline command in **Confirm the exact pair**.
  Only the reviewed destination can change. Keep the 0284 prefix, the
  migration runner and the exact 0285 migration unchanged.
* The predecessor is `795ee7f105d2ee84be540fddd40f7cab8ca56f66`,
  tree `4766b4db147fa058a5c66d69c3824c86dc0161a53d5ef8695417719d6cafaf1c`,
  writer `b8113b9b6e8500d4ea941474a3dd417190155c813bf6de591b9284daf8634bab`.
  Check the **post-maintenance** sweeper ID below and image
  `sha256:1c1faec825d276ea22442ba3d02e68592dc1f0919cc1ae0ded907327cb13d0d3`,
  generated tag `hz-solver2-sweeper` and the eight protected services.
  Keep build `hz-fast-finite-d-795ee7f105d2-20261222`, finite D enabled
  on both engine services, complete 2606 numerics-2 and 96 slots.
  Compare the authoritative env and external override with the private
  reviewed file digests and verify their ownership, mode and immutable
  rollback backup. Do not derive expected pins from the installation.
* Obtain exclusive use of all slots after every trial has returned. Keep the
  campaign paused, HZ dispatch off, all authorities closed and the protected
  HUB work intact. Reconcile all 19 historical mirrors, their cancelled HUB
  counterparts, zero actual reservations and every one of the 83 D136
  execution IDs against custody receipts. The prior 79 directories present
  and four absent only identify a baseline. Observe directory metadata
  read-only. Verify no owners, jobs, solver children, repairs, transfers,
  competing deployment, unresolved drain or intent. Confirm space, volumes,
  auth, permissions and fresh engine and worker capability checks.
* Use a new verified root-only stage
  `/opt/airfoils-pro/hz-r106-<first 12 SHA characters>.<suffix>/source`
  with a six to twelve character alphanumeric, underscore or hyphen suffix.
  Check that the release path is unused. Take two complete fresh paired
  HUB/HZ reads immediately before acting, within the owner's time window.
  Any busy or incomplete snapshot holds the operation.

### Invoke once through the reviewed service

Use the approved private channel with a clean shell and manager environment.
Check that `airfoils-hz-r106-<first 12 SHA characters>-<suffix>.service`
is unused, with no invocation, PID or timestamps. Create exactly one
exclusive root-owned mode 0600 `intent.json` and `promotion.log` inside
`$verified_stage`, alongside `source/`. Fsync both files and their parent. Record the
actual invocation ID. Use `Type=exec`, `RemainAfterExit=yes`,
`RuntimeMaxSec=1800`, `TimeoutStopSec=180` and append output to that log.
The approved operator supplies the following command as the unit payload.
The deployment scripts neither submit a service nor grant authorization.

```bash
env STAGING_DIR="${verified_stage:?}/source" APP_DIR=/opt/airfoils-pro/app \
  DEPLOY_OPENFOAM_SERVICES=0 EXPECTED_SOURCE_REVISION="${reviewed_sha:?}" \
  HZ_CONTROL_TRANSFER_FROM=795ee7f105d2ee84be540fddd40f7cab8ca56f66 \
  HZ_CONTROL_TRANSFER_CUTOVER="$reviewed_sha" \
  HZ_CONTROL_TRANSFER_TARGET_TREE_SHA256="${reviewed_tree_sha256:?}" \
  HZ_CONTROL_TRANSFER_TARGET_WRITER_SHA256="${reviewed_writer_sha256:?}" \
  HZ_CONTROL_SWEEPER_ID=88649592c6d9e9db4da4287cd216a97592890dad878a6cfae71e709101696237 \
  HZ_CONTROL_ENV_SHA256="${reviewed_env_sha256:?}" \
  HZ_CONTROL_OVERRIDE_SHA256="${reviewed_override_sha256:?}" \
  HZ_CONTROL_TRANSFER_TIMEOUT_SECONDS=300 \
  /bin/bash "$verified_stage/source/scripts/deploy/promote-and-redeploy.sh"
```

Under the standard deployment lock, the driver verifies both source trees
and compares the merged Compose profiles in memory. It builds only the
sweeper, verifies the immutable image, release label and installed source
files, then writes a private v3 transfer marker before committing the pause.
Two consecutive clear transfer observations are required before stopping
the exact original writer. Active media repairs block migration. A
PostgreSQL share lock on `result_media_repairs` fences new claims while
`hz-solver2-migrate-<full SHA>` runs the candidate sweeper's
`node --import tsx packages/db/src/migrate.ts` without dependencies or seed.
It uses the original eight stamp/hash pairs through 0284 and checks all
nine through 0285 before starting the replacement. The 16 online indexes,
both report columns, new constraints, valid index, function bodies and
enabled triggers must match. Only a stable, healthy replacement with a
completed tick can restore transfers on 0285.

### Interruption and handback

Do not resubmit, retag, recreate, edit a marker, change a pause manually or
downgrade the database. A lost reply can follow a commit. Inspect the same
invocation, private log and intent, stage, pointer, v3 marker, database
transaction, journal and container identities. Before a confirmed migration
the error path can restart only the original container after proving the old
schema, no named migration client and no uncertain transaction. An unknown
or changed state requires review. A failed preflight can leave a new
release directory with the original pointer. A later failure can leave
the pointer on the new release while the writer is still R105.

After separate authorization for a surviving marker and an already running
verified writer, use the same `env` arguments above, including the original
stage, original sweeper ID and every pin. Replace only the final command
line with the following lines. Reconciliation checks the exact marker bytes
and restores only the prior transfer state. It cannot start a service or
run a migration.

```bash
  HZ_CONTROL_TRANSFER_RECONCILE="${reviewed_marker_sha256:?}" \
  /bin/bash /opt/airfoils-pro/app/scripts/deploy/vps-redeploy.sh --reconcile-hz-transfer
```

Require the original service exit and log receipt, absent transfer marker,
restored pause, unchanged settings and protected services, fresh completed
tick and registered HUB heartbeat. Repeat the paired observations, direct
authenticated HZ engine and finite-D worker v1 checks, HUB capability and
zero-reservation checks, plus D136 and mirror custody. Stop on any drift.
Keep the campaign paused and return ownership before any new work.

### Rechecking the guard offline

Run each parameter of `tests/test_hz_sweeper_successor.py` in its own empty
Coordinator PostgreSQL 16 case database with `HZ_SWEEPER_DISPOSABLE_DB=1`
and an offline workspace install. Stagger the initial R105 schema loads
on a shared PostgreSQL server to avoid exhausting the server's lock table.
The tests execute the actual promotion scripts, source probes and both
release migrators. Host fixtures supply Docker, Compose and HTTP responses.
Keep the earlier `control_plane_deploy_hz` cases in
`tests/test_deploy_sweeper_state.py` for v1 and v2 coverage.
These checks do not qualify a production image or a live operator window.

## Drain and cut over

Let the remote solver continue claiming, solving, and delivering work until a
natural idle boundary. Do not turn `remoteSolverEnabled` off to create that
boundary: disabling it is an authority-release action that cancels mirrored
promises. The cutover script samples the boundary twice and fails closed if a
new claim wins the race.

Its idle gate requires all of the following to be zero or absent:

- pending/submitted/running/ingesting local jobs
- active remote promises
- unacknowledged result deliveries and promise cancellations
- queued, reserved, scheduled, or active Celery work
- live OpenFOAM, meshing, decomposition, reconstruction, conversion, or
  post-processing child processes

Run the dedicated workflow with one immutable build ID:

```bash
cd /opt/airfoils-pro/app
sudo scripts/deploy/rebuild-remote-solver-engine.sh \
  hz-solver2-opencfd2606-YYYYMMDD-N
```

The script holds the shared deployment lock, verifies the promoted source and
the configured CPU profile, records and scratch-restores a custom-format
PostgreSQL backup, retains exact 2406 image rollback tags, disables both
OpenCFD pools, builds the target images, and recreates only `api`, `worker`, and
`node-api`. Scheduler containers are recreated stopped during the proof.

The volume canary then proves:

- the official OpenCFD 2606 runtime and exact adapter identity
- a two-angle serial RANS march with one reused mesh
- a two-rank MPI RANS solve
- forced preliminary URANS without invented shedding evidence
- exact manifest, stored-bundle, and uncompressed-tar hashes and byte sizes
- download and post-strip field extents/default/custom rendering forced through
  verified extraction of the retained local archive

Only after the private receipt and recovery-bound attestation are durable does
the script install the terminal marker and restore the prior scheduler/media
writer state. A failed or interrupted run leaves both execution pools disabled
and the writers stopped. Re-run the same build ID; the phase marker either
resumes the build/recreate or re-proves the retained receipt without submitting
replacement canary work.

For a live remote-solver campaign, use the explicit drain mode instead of
waiting for the scheduler to become idle by chance:

```bash
cd /opt/airfoils-pro/app
sudo scripts/deploy/rebuild-remote-solver-engine.sh \
  --drain hz-solver2-opencfd2606-YYYYMMDD-N
```

Drain mode records the exact pool, writer, and transfer-fence state, raises the
remote transfer fence so HZ cannot mirror another assignment, and closes the
OpenCFD pools. Existing engine cases are allowed to finish. Terminal worker
reports and their case/evidence bytes remain on the remote volume; queued
publication and evidence staging resume after the rebuilt worker is healthy.
The durable drain marker makes interruption restartable and keeps admission
closed until the same build ID resumes the operation. The script restores the
captured pool, writer, and transfer-fence state only after the engine identity,
volume contract, and worker limits pass verification.

## Post-cutover verification

Archive upload concurrency is separate from solver CPU capacity. Set
`REMOTE_EVIDENCE_MAX_ACTIVE_UPLOADS_PER_SOLVER` in each host's private
deployment environment when changing the default eight archive lanes. The
remote sweeper accepts an integer from 1 through 32; its value must not exceed
the upstream hub's broker limit. The production Compose file passes the value
to `node-api` and `sweeper`, not to the OpenFOAM workers. Deploy the hub first,
verify the value inside `app-node-api-1`, then deploy the remote control plane
and verify it inside `hz-solver2-sweeper-1`. A changed `.env.deploy` alone does
not prove container configuration. The separate 64 GiB active-byte quota and
archive identity/verification checks remain unchanged.

Use the same two Compose files for every check:

```bash
docker compose \
  --env-file /opt/airfoils-pro/state/.env.deploy \
  -p hz-solver2 \
  -f /opt/airfoils-pro/app/docker-compose.deploy.yml \
  -f /opt/airfoils-pro/state/docker-compose.remote-solver.yml \
  ps

curl -fsS http://127.0.0.1:8000/health
curl -fsS http://127.0.0.1:8000/queue

docker compose \
  --env-file /opt/airfoils-pro/state/.env.deploy \
  -p hz-solver2 \
  -f /opt/airfoils-pro/app/docker-compose.deploy.yml \
  -f /opt/airfoils-pro/state/docker-compose.remote-solver.yml \
  exec -T worker sh -lc \
  'nproc; env | grep -E "^AIRFOILFOAM_(WORKER_CPU_BUDGET|CASE_CONCURRENCY|CELERY_CONCURRENCY)="'

docker inspect hz-solver2-worker-1 \
  --format '{{.HostConfig.NanoCpus}}'
```

For the current 96-slot profile all three settings must be 96 and
`NanoCpus` must be `96000000000`. `nproc` must be at least 96. It can
report broader host affinity, so check the quota independently. The hub
decides promise size. The worker may use the slots across independent
jobs, cases and MPI ranks.
Continuous utilization also requires the production hub to expose eligible
gaps and `remoteSolverEnabled` plus the sweeper to remain running.

For a capacity change, first disable remote solving and let its normal
authority-release outbox reach zero active promises, jobs, deliveries, and
cancellations. Stop the worker before changing the three capacity values and
the external Compose override. Clear the dedicated Redis database, including
unacknowledged restoration state, while the worker is stopped. Do not run
`compose up worker`: a changed CPU limit makes Compose recreate it outside the
guarded workflow. Run `rebuild-remote-solver-engine.sh` so it exclusively owns
the final worker recreate, then update the remote database CPU budget, restore
the OpenCFD 2606 pool after a clean database reset, and re-enable remote
solving. Verify the live container ID changed only in the guarded recreate,
the broker was empty before worker start, and the hub heartbeat reports the
new reserved-slot and capacity values.

Confirm that the sweeper is running, its remote-solver status is not disabled
or error, promises continue to arrive, completed jobs create durable delivery
rows, and those rows reach `delivered` or `superseded`. Generic retention will
not strip a remote job before that job-level acknowledgement.

## Rollback boundary

Before any volume-canary receipt exists and before any local OpenCFD 2606
simulation job/evidence exists, the explicit rollback path is:

```bash
sudo /opt/airfoils-pro/app/scripts/deploy/rebuild-remote-solver-engine.sh \
  --rollback
```

It uses the retained image IDs and generated private rollback Compose override,
restores the prior build/engine/pool state, and leaves the database, migrations,
named volumes, and backup files intact. Once a canary receipt exists, rollback
is refused: re-run the exact target build ID and finish its attestation so
verified 2606 evidence is not abandoned.

## Refresh the closed-archive file gateway

Use this mode of `rebuild-remote-solver-engine.sh` for an already attested remote solver on OpenCFD 2606 numerics revision 2. Deploy and test the registered hub and worker Node readers first. Capture a genuine 0220 receipt, its original evidence directory and a manifest member from the stock read-only file plan in a private JSON file on the HZ host. The canary contains `directory`, `receipt` and `member`; the member carries `path`, `byteSize` and `sha256`. Existing server credentials authenticate the requests.

```bash
scripts/deploy/rebuild-remote-solver-engine.sh --historical-raw-gateway prepare "$original_build"
scripts/deploy/rebuild-remote-solver-engine.sh --historical-raw-gateway install "$original_build" "$private_canary"
```

Prepare closes the original execution pools to new assignments, captures their previous state, and returns. Existing workers continue solving. The sweeper and evidence transfers retain their previous settings, and the deployment lock is free between invocations. Install reports a deferral while any genuine drain condition remains. Call it again after the remaining work settles. Active promise leases retain their upstream identities.

The install requires two empty drain samples, stops the captured writers after active transfers settle, and applies the ordinary process, queue, database and Redis guards before and after building and immediately before replacement. It derives the gateway from its exact running image without network access at build time. It verifies the two changed modules, the remainder of the installed application and the original worker's numerical fingerprint. It replaces only the Compose file-serving API. The original worker container, build ID, numerical revision and solver source must match throughout.

Before reopening intake the serving gateway must return a whole cloud archive and the selected native member at the exact generation and SHA through their original file URLs. The driver restores the prior transfer fence, writer states and pool selection. The stock historical raw reclaimer then performs its own fresh proof before physical release.

```bash
scripts/deploy/rebuild-remote-solver-engine.sh --historical-raw-gateway recover "$original_build"
```

Recovery can cancel a prepared drain while jobs are still running. A failed image switch restores the original gateway only after the same live-work checks pass. Its rollback image has a stopped, networkless Docker reference until restoration. If the API is unavailable, the original worker runs the installed queue inspector against the live broker. A previously verified gateway completes the writer restoration without a second switch. The operator refuses a downgrade if any database completion or local file retirement already depends on the new gateway.

A drain prepared by the original gateway workflow can be resumed with the same `prepare` command after the updated workflow ships. While the drain is in its captured phase, the operator authenticates the earlier service identities, installed gateway sources, registered numerical worker, still-closed pools, and original writer and transfer states. It binds the effective running configuration and the canonical gateway Compose hash. It publishes the exact original journal, sealed replacement, and their transition receipt before atomically replacing the current capture. A retry authenticates that same receipt. A replaced service, unrecognized source, changed Compose specification or later image phase refuses adoption.

### Preferring one short existing batch at a vacancy

Run the scheduling command on the hub sweeper. Select the registered solver, its advertised pool, and the stable work ID of a complete subsonic target. The preview reads the existing execution revision and reports the ordinary admission weight, solver-process setting, remaining angles, active-solver seconds and attempt counts. A null solver-process setting uses the installed engine default. Those seconds exclude meshing, packaging and delivery.

```sh
pnpm --filter @aerodb/sweeper short-work-window preview \
  --solver "$solver_id" --work "$work_id" --pool "$pool_key" \
  --max-active-seconds "$batch_seconds"

pnpm --filter @aerodb/sweeper short-work-window enable \
  --solver "$solver_id" --work "$work_id" --pool "$pool_key" --slots "$slots" \
  --max-active-seconds "$batch_seconds" --expect-sha256 "$plan_sha256" --until "$utc_deadline"
```

Pass `--slots` to require a particular ordinary admission weight. Use the digest returned by the preview and an absolute UTC deadline within one hour. The hub checks the original campaign and worker gates at a real vacancy. It can offer one whole serially marched batch with the pinned numerical revision, angles and per-angle budgets. A changed group falls back to ordinary selection. While the window is active, an outstanding live assignment gets its opportunity to start before another offer is prepared. The worker obtains its usual signed start permit and CPU reservation.

```sh
pnpm --filter @aerodb/sweeper short-work-window status --solver "$solver_id"
pnpm --filter @aerodb/sweeper short-work-window end --solver "$solver_id" --window "$window_id"
```

Status includes the absolute expiry and the issued job ID. Expiry or an explicit end returns selection to ordinary scheduling. Any job already issued follows its original contract. Use the complete-state gateway procedure above for a separately timed installation.

### Admitting only short targeted FAST recoveries during a window

Use the existing hub-side registered short-work-only operator with the explicit
`subsonic-fast-targeted-only-v1` policy on both preview and enable. The preview
signs the same registration, limits and absolute expiry as the original
`subsonic-fast-whole-group-v1` policy, with the selected policy literal included
in its digest. It does not reserve work or authorize a worker to start.

```sh
node --import tsx packages/db/src/registered-short-work-only-cli.ts preview \
  --solver "$solver_id" --until "$utc_deadline" --policy subsonic-fast-targeted-only-v1

node --import tsx packages/db/src/registered-short-work-only-cli.ts enable \
  --solver "$solver_id" --until "$utc_deadline" --expect-sha256 "$plan_sha256" \
  --policy subsonic-fast-targeted-only-v1
```

Run from the repository root in the configured hub environment. Use the exact
preview digest and an absolute UTC deadline ending in `Z`, within seven days.
End any existing short-work preference or short-work-only window first. An
activation replay cannot extend or reopen its original window, and a digest
from one policy cannot activate the other. The policy option is accepted only
for preview and enable; unknown policies, duplicate policy options and mixed
action options are rejected.

This policy admits only a complete remaining stage-2 recovery group with one
to four cases, all at `0 <= Mach < 1`. Every case must have its current immutable
targeted plan, the same stopped terminal parent owned by this registered
solver, and the same effective numerical recipe. Original campaign, stage,
capability, retry, history and budget gates still apply. The sum of each case's
positive remaining active-solver allocation must be at most 3600 seconds.
Workers without per-case budget support also require equal allocations. These
seconds exclude meshing, packaging and evidence transfer, so this is not a
one-hour wall-clock guarantee.

For the temporary rho-only variant, pass
`--policy subsonic-fast-targeted-rho-only-v1` on both preview and enable instead.
It has identical full-group gates, with one additional restriction: every
current effective recovery plan must already select exactly `rhoPimpleFoam`.
The operator never converts a solver or changes its recipe. `simpleFoam`,
`pimpleFoam`, `rhoSimpleFoam` and `rhoCentralFoam` groups wait; ordinary work
cannot fill the gap. Selection, ordinary batch revalidation and final dispatch
recheck every remaining sibling, including already claimed cases. Final
dispatch also requires the sealed request to select `rhoPimpleFoam`. The new
literal is included in the preview digest; existing signed windows and the
original and general targeted policies retain their behavior. Quick recipes,
precise settings, remaining budgets, grants and accepted results are unchanged.

The group waits if any remaining sibling is ordinary, blocked, deferred,
exhausted, foreign, or has a different recipe or parent. Checkpoint extensions
and continued jobs are excluded. The operator neither trims a group nor falls
through to ordinary work. Final dispatch rechecks the complete group, current
plan claims, parent ownership and sealed execution recipe under the existing
binding locks. Workers still obtain their normal registered start permits and
CPU reservations; no new recovery allowance or evidence acceptance is granted.

```sh
node --import tsx packages/db/src/registered-short-work-only-cli.ts status --solver "$solver_id"
node --import tsx packages/db/src/registered-short-work-only-cli.ts end --solver "$solver_id" --window "$window_id"
```

Expiry or end restores ordinary selection. Existing assignments, results and
settings retain their original identities. Omitting `--policy` keeps the
original whole-group policy and its digest unchanged; the separate one-shot
short-work preference retains its existing behavior.

### Filling vacancies with fresh steady work before solver maintenance

The separate `subsonic-steady-maintenance-v2` policy limits **new assignments
on one registered solver**. Use the same private hub operator from the
repository root. Choose an absolute UTC deadline ending in `Z`, at most 24
hours away. Start with a brief trial, for example 30 minutes. Review the
returned worker identity, capability digest, capacity, policy, deadline and
limits before enabling that exact plan.

```sh
node --import tsx packages/db/src/registered-short-work-only-cli.ts preview \
  --solver "$solver_id" --until "$utc_deadline" --policy subsonic-steady-maintenance-v2
node --import tsx packages/db/src/registered-short-work-only-cli.ts enable \
  --solver "$solver_id" --until "$utc_deadline" --policy subsonic-steady-maintenance-v2 \
  --expect-sha256 "$plan_sha256"
node --import tsx packages/db/src/registered-short-work-only-cli.ts status --solver "$solver_id"
node --import tsx packages/db/src/registered-short-work-only-cli.ts end --solver "$solver_id" --window "$window_id"
```

Within the usual campaign priority, eligible untouched initial FAST anchors
come first. Regular precise angles need their own target's FAST units settled.
Only fresh `simpleFoam` or `rhoSimpleFoam` work at `0 <= Mach < 1` qualifies.
At most four angles share one marched execution. Each retains its original
allocation, up to 900 active solver seconds for FAST or 43,200 for precise.
The three FAST-only policies retain their separate 3,600-second group limit.
Steady solves can take hours. The deadline ends the selection restriction and
does not stop a job or bound the time to idle.

No retry, recovery, continuation, extension or transient fallback can fill
an empty slot during the window. The solver can therefore sit idle. Selection
and final binding still require current registration, worker capabilities,
campaign and lease authority, the original recipe and normal capacity checks.
End other preferences first. A stale or changed worker waits. End the exact
window and preview again if its binding changes. End or expiry restores
ordinary admission. Already issued assignments continue under their original
contracts. This operation never drains, upgrades or restarts the engine.
The separate guarded maintenance procedure still applies.

### Bounded activation of the original working-file reader

Deploy the Node control plane with its registered file adapter and verify the read registration for an exact completed HZ job. The current file gateway must still serve its local originals throughout preparation. A control-plane-only promotion leaves the running native gateway and numerical workers in place.

Use one private canary file with the existing historical `directory`, `receipt` and `member` fields. Add a `workingFile` object for a separate ordinary execution containing `job`, `path`, `planSha256`, `generation` as a decimal string, `byteSize` and `sha256`. Select a known missing native path with an independently verified archive member. Protect the canary file with mode 0600.

```sh
scripts/deploy/rebuild-remote-solver-engine.sh --historical-raw-gateway try-install "$original_build" "$private_canary"
```

This entry point checks the foreground worker, queue, database ownership, Redis and transfers while admission is open. It returns promptly when work is present. A vacancy that disappears during the subsequent guarded checks restores the prior controls. Installation uses the historical gateway's existing deployment lock, exact original worker and image identities, rollback holder and canonical API-only switch. A previously captured, unselected historical target is eligible for an atomic source transition only when its original gateway, worker and configuration still match. The predecessor journal and its binding evidence are retained. A separate active drain keeps its own recovery owner.

The post-switch canary checks both historical coverage and the working member through the original native file and Node media URLs. The native response must have the expected generation and completed plan, with no local file at that path. Gateway startup or readback failure enters the existing guarded recovery. After interruption use the same operator's `recover` action with its recorded build ID and check the original pool, transfer and service states. Keep every additional candidate file until its own source proof and both normal URL checks have completed under the actual serving version.
