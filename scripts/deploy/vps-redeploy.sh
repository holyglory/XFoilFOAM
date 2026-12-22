#!/usr/bin/env bash
set -Eeuo pipefail

DEPLOY_SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

APP_DIR="${APP_DIR:-/opt/airfoils-pro/app}"
AIRFOILS_PRO_STATE_DIR="${AIRFOILS_PRO_STATE_DIR:-/opt/airfoils-pro/state}"
ENV_FILE="${ENV_FILE:-$AIRFOILS_PRO_STATE_DIR/.env.deploy}"
COMPOSE_FILE="${COMPOSE_FILE:-$APP_DIR/docker-compose.deploy.yml}"
COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-}"
COMPOSE_OVERRIDE_FILE="${COMPOSE_OVERRIDE_FILE:-}"
PUBLIC_ORIGIN="${PUBLIC_ORIGIN:-https://airfoils.pro}"
LOCK_FILE="${LOCK_FILE:-/tmp/airfoils-pro-deploy.lock}"
DEPLOY_LOCK_HELD="${DEPLOY_LOCK_HELD:-0}"
DEPLOYMENT_MANIFEST_FILE="${DEPLOYMENT_MANIFEST_FILE:-$APP_DIR/.deployment-source.json}"
DEPLOY_SOURCE_REVISION="${DEPLOY_SOURCE_REVISION:-}"
DEPLOY_SOURCE_TREE_SHA256="${DEPLOY_SOURCE_TREE_SHA256:-}"
OPENCFD2606_CANARY_RECEIPT_FILE="${OPENCFD2606_CANARY_RECEIPT_FILE:-$AIRFOILS_PRO_STATE_DIR/openfoam-2606-canary-receipt.pending.json}"
DEPLOY_SWEEPER_INITIAL_STATE=""
DEPLOY_SWEEPER_QUIESCED=0
DEPLOY_SWEEPER_RESTORED=0
DEPLOY_MIGRATION_COMPLETED=0
DEPLOY_MEDIA_WAS_RUNNING=0
HZ_HANDOFF_ARMED=0
HZ_REPLACEMENT_ATTEMPTED=0
HZ_SWEEPER_ONLY=0
if [[ "${HZ_CONTROL_TRANSFER_FROM:-}" == 795ee7f105d2ee84be540fddd40f7cab8ca56f66 ]]; then
  HZ_SWEEPER_ONLY=1
  [[ "$AIRFOILS_PRO_STATE_DIR" == */opt/airfoils-pro/state &&
     "$LOCK_FILE" == "${AIRFOILS_PRO_STATE_DIR%/opt/airfoils-pro/state}/tmp/airfoils-pro-deploy.lock" &&
     ! -L "$LOCK_FILE" ]] || exit 12
elif [[ -n "${HZ_CONTROL_ENV_SHA256:-}" || -n "${HZ_CONTROL_OVERRIDE_SHA256:-}" ]]; then
  echo "The R105 file pins require the exact HZ sweeper-only predecessor." >&2
  exit 12
fi
HZ_HANDOFF_FILE="$AIRFOILS_PRO_STATE_DIR/hz-control-transfer.json"

cd "$APP_DIR"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "Missing deployment env file: $ENV_FILE" >&2
  exit 2
fi
python3 "$DEPLOY_SCRIPT_DIR/deployment-env-preflight.py" \
  --app-dir "$APP_DIR" --state-dir "$AIRFOILS_PRO_STATE_DIR" --env-file "$ENV_FILE" \
  >/dev/null || exit 2
# shellcheck source=scripts/deploy/deployment-compose-profile.sh
source "$DEPLOY_SCRIPT_DIR/deployment-compose-profile.sh"
configure_deployment_compose_profile || exit $?

if docker compose version >/dev/null 2>&1; then
  COMPOSE=(docker compose)
else
  COMPOSE=(docker-compose)
fi

compose() {
  "${COMPOSE[@]}" --env-file "$ENV_FILE" -p "$COMPOSE_PROJECT_NAME" "${COMPOSE_FILE_ARGS[@]}" "$@"
}

acquire_deploy_lock() {
  if [[ "$DEPLOY_LOCK_HELD" == "1" ]]; then
    local inherited_target expected_target
    inherited_target="$(readlink -f "/proc/$$/fd/9" 2>/dev/null || true)"
    expected_target="$(readlink -f "$LOCK_FILE" 2>/dev/null || true)"
    if [[ -z "$inherited_target" || -z "$expected_target" || "$inherited_target" != "$expected_target" ]]; then
      echo "DEPLOY_LOCK_HELD=1 requires inherited descriptor 9 for the configured deployment lock." >&2
      return 9
    fi
    flock -n 9 || {
      echo "The inherited deployment lock is not held by this promotion transaction." >&2
      return 9
    }
    return 0
  fi
  if [[ "$DEPLOY_LOCK_HELD" != "0" ]]; then
    echo "DEPLOY_LOCK_HELD must be either 0 or the promotion-only value 1." >&2
    return 9
  fi
  exec 9>>"$LOCK_FILE"
  flock -n 9 || {
    echo "Another Airfoils.Pro deploy is already running." >&2
    return 9
  }
}

verify_deployment_source() {
  local tool fields revision tree_sha file_count
  tool="$APP_DIR/scripts/deploy/deployment-source-manifest.py"
  if [[ ! -f "$tool" || ! -f "$DEPLOYMENT_MANIFEST_FILE" ]]; then
    echo "Deployment source manifest or verifier is missing; refusing to trust stale repository metadata." >&2
    return 2
  fi
  fields="$(python3 "$tool" --verify --root "$APP_DIR" --manifest "$DEPLOYMENT_MANIFEST_FILE")" || return 2
  IFS=$'\t' read -r revision tree_sha file_count <<<"$fields"
  if [[ -n "$DEPLOY_SOURCE_REVISION" && "$revision" != "$DEPLOY_SOURCE_REVISION" ]]; then
    echo "Promoted source revision changed before deploy: expected $DEPLOY_SOURCE_REVISION, found $revision" >&2
    return 2
  fi
  if [[ -n "$DEPLOY_SOURCE_TREE_SHA256" && "$tree_sha" != "$DEPLOY_SOURCE_TREE_SHA256" ]]; then
    echo "Promoted source hash changed before deploy: expected $DEPLOY_SOURCE_TREE_SHA256, found $tree_sha" >&2
    return 2
  fi
  DEPLOY_SOURCE_REVISION="$revision"
  DEPLOY_SOURCE_TREE_SHA256="$tree_sha"
  echo "Verified deployment source: revision=$revision sha256=$tree_sha files=$file_count"
}

read_deploy_env_var() {
  local key="$1"
  awk -F= -v key="$key" '$1 == key { sub(/^[^=]*=/, ""); print; exit }' "$ENV_FILE"
}

validate_no_pending_engine_cutover() {
  if [[ "$DEPLOYMENT_ROLE" == "remote-solver" ]]; then
    python3 "$DEPLOY_SCRIPT_DIR/remote-solver2606-cutover-state.py" \
      --env-file "$ENV_FILE" \
      --receipt-file "$AIRFOILS_PRO_STATE_DIR/remote-solver-2606-canary-receipt.json" \
      --attestation-file "$AIRFOILS_PRO_STATE_DIR/remote-solver-2606-attestation.json" \
      --current-source-revision "$DEPLOY_SOURCE_REVISION" \
      --current-source-tree-sha256 "$DEPLOY_SOURCE_TREE_SHA256" \
      --require-state non-pending \
      >/dev/null
    return
  fi
  python3 "$DEPLOY_SCRIPT_DIR/opencfd2606_cutover_state.py" \
    --env-file "$ENV_FILE" \
    --receipt-file "$OPENCFD2606_CANARY_RECEIPT_FILE" \
    --current-source-revision "$DEPLOY_SOURCE_REVISION" \
    --current-source-tree-sha256 "$DEPLOY_SOURCE_TREE_SHA256" \
    --require-state non-pending \
    >/dev/null
}

validate_certified_evidence_contract() {
  if [[ "$DEPLOYMENT_ROLE" == "remote-solver" ]]; then
    echo "Remote-solver role uses its separate volume-retention attestation; canonical hub GCS certification is not consulted."
    return 0
  fi
  local marker complete attestation current marker_required=false
  marker="$(read_deploy_env_var OPENCFD2606_CERTIFIED_EVIDENCE_CONTRACT_SHA256 || true)"
  complete="$(read_deploy_env_var OPENCFD2606_CUTOVER_COMPLETE || true)"
  attestation="$(read_deploy_env_var OPENCFD2606_CANARY_ATTESTATION_ID || true)"
  if [[ "$complete" == "1" || -n "$attestation" ]]; then
    marker_required=true
  fi
  if [[ -z "$marker" ]]; then
    if [[ "$marker_required" == "true" ]]; then
      echo "The certified OpenCFD v2606 evidence-contract marker is missing; refusing the control-plane deploy." >&2
      return 14
    fi
    echo "No certified OpenCFD v2606 evidence contract exists yet (initial pre-cutover state)."
    return 0
  fi
  if [[ ! "$marker" =~ ^[0-9a-f]{64}$ ]]; then
    echo "OPENCFD2606_CERTIFIED_EVIDENCE_CONTRACT_SHA256 is malformed; refusing the control-plane deploy." >&2
    return 14
  fi
  if ! current="$(python3 "$DEPLOY_SCRIPT_DIR/evidence-contract.py" --env-file "$ENV_FILE" 2>&1)"; then
    echo "Could not derive the current evidence-storage contract:" >&2
    echo "$current" >&2
    return 14
  fi
  if [[ "$current" != "$marker" ]]; then
    echo "The current bucket/prefix/Zstandard/remote-only evidence contract differs from the OpenCFD v2606 certified contract; refusing the control-plane deploy." >&2
    echo "certified=$marker current=$current" >&2
    return 14
  fi
  echo "Certified OpenCFD v2606 evidence contract matches: $marker"
}

capture_sweeper_state() {
  local running_ids
  if ! running_ids="$(compose ps --status running -q sweeper)"; then
    echo "Could not determine whether the sweeper is running; refusing deploy." >&2
    return 12
  fi
  if [[ -n "$running_ids" ]]; then
    printf 'running\n'
  else
    printf 'stopped\n'
  fi
}

hz_transfer() {
  python3 -IB "$DEPLOY_SCRIPT_DIR/hz-control-transfer.py" "$1" "$AIRFOILS_PRO_STATE_DIR" \
    "$DEPLOY_SOURCE_REVISION" "$DEPLOY_SOURCE_TREE_SHA256" "$HZ_CONTROL_SWEEPER_ID" \
    "$HZ_HANDOFF_BUILD" "$LOCK_FILE" "${COMPOSE[@]}" --env-file "$ENV_FILE" \
    -p "$COMPOSE_PROJECT_NAME" "${COMPOSE_FILE_ARGS[@]}"
}

check_hz_request() {
  local drain
  drain="$(read_deploy_env_var REMOTE_SOLVER2606_DRAIN_PENDING)"
  HZ_HANDOFF_BUILD="$(read_deploy_env_var AIRFOILFOAM_BUILD_ID)"
  if [[ "$DEPLOYMENT_ROLE" != remote-solver || "$COMPOSE_PROJECT_NAME" != hz-solver2 ||
        "${HZ_CONTROL_TRANSFER_CUTOVER:-}" != "$DEPLOY_SOURCE_REVISION" ||
        ! "${HZ_CONTROL_SWEEPER_ID:-}" =~ ^[0-9a-f]{64}$ ||
        "$(read_deploy_env_var REMOTE_SOLVER2606_CUTOVER_COMPLETE)" != 1 ||
        ( -n "$drain" && "$drain" != 0 ) || "${DEPLOY_OPENFOAM_SERVICES:-0}" != 0 ||
        -z "$HZ_HANDOFF_BUILD" || "$HZ_HANDOFF_BUILD" != "$(read_deploy_env_var ENGINE_EXPECTED_BUILD_ID)" ||
        "$ENV_FILE" != "$AIRFOILS_PRO_STATE_DIR/.env.deploy" ]]; then
    echo "Expected a source-pinned, complete HZ control-only handoff." >&2
    return 12
  fi
}

restore_hz_transfer() {
  local action=restore-original
  if ((DEPLOY_MIGRATION_COMPLETED)); then action=restore-replacement; fi
  HZ_HANDOFF_ARMED=0
  hz_transfer "$action" || {
    echo "HZ transfer restoration unconfirmed. Keep the intent for reviewed reconciliation." >&2
    return 12
  }
}

restore_sweeper_state() {
  local initial_state="$1"
  if [[ "$initial_state" == "running" ]]; then
    echo "Restoring the previously running sweeper..."
    if [[ -n "${HZ_CONTROL_TRANSFER_FROM:-}" ]]; then
      HZ_REPLACEMENT_ATTEMPTED=1
      hz_transfer replacement || return 12
    fi
    if ((HZ_SWEEPER_ONLY)); then
      compose up -d --no-deps --no-build --pull never sweeper
    else
      compose up -d --no-deps sweeper
    fi
  else
    echo "Preserving the intentionally stopped sweeper..."
    # Recreate the stopped container so its image/config are current without
    # opening even a brief scheduling or reconciliation window.
    compose up --no-start --no-deps --force-recreate sweeper
  fi
}

restore_sweeper_on_error() {
  local exit_code=$?
  trap - EXIT
  if ((HZ_SWEEPER_ONLY && (DEPLOY_MIGRATION_COMPLETED || HZ_REPLACEMENT_ATTEMPTED))); then
    # Once replacement starts, a lost reply, failed health check or restore
    # is a hold for the same invocation, never an implicit retry or unpause.
    exit "${exit_code}"
  fi
  if ((DEPLOY_SWEEPER_QUIESCED && !DEPLOY_SWEEPER_RESTORED)); then
    echo "Deployment failed after writer quiescence; restoring sweeper state..." >&2
    if (( !DEPLOY_MIGRATION_COMPLETED )); then
      if [[ "$DEPLOY_SWEEPER_INITIAL_STATE" == "running" ]]; then
        # A failed client can have committed migrations. Never start the
        # predecessor against an uncertain schema or a different container.
        if [[ -n "${HZ_CONTROL_TRANSFER_FROM:-}" ]]; then
          hz_transfer rollback || exit 12
        fi
        if ((HZ_SWEEPER_ONLY)); then
          docker start "$HZ_CONTROL_SWEEPER_ID" >/dev/null || exit 12
        else
          compose start sweeper || exit_code=1
        fi
      fi
      if ((DEPLOY_MEDIA_WAS_RUNNING)); then
        compose start media-repair || exit_code=1
      fi
    elif ((HZ_REPLACEMENT_ATTEMPTED)); then
      # A failed proof or lost response from Compose is a hold. Never
      # reissue the replacement from the EXIT trap or unpause it here.
      exit 12
    elif ! restore_sweeper_state "$DEPLOY_SWEEPER_INITIAL_STATE"; then
      echo "Could not restore the sweeper's pre-deploy state." >&2
      if ((HZ_REPLACEMENT_ATTEMPTED)); then exit 12; fi
      exit_code=1
    fi
  fi
  if ((HZ_HANDOFF_ARMED)) && [[ -e "$HZ_HANDOFF_FILE" || -L "$HZ_HANDOFF_FILE" ]]; then
    restore_hz_transfer || exit_code=12
  fi
  exit "$exit_code"
}

ensure_postgres_shared_memory() {
  local current_size required_size
  required_size=1073741824
  current_size="$(docker inspect --format '{{.HostConfig.ShmSize}}' "${COMPOSE_PROJECT_NAME}-postgres-1" 2>/dev/null || printf '0')"
  if [[ "$current_size" =~ ^[0-9]+$ ]] && (( current_size >= required_size )); then
    echo "Postgres shared memory is already ${current_size} bytes."
    return 0
  fi
  if [[ -n "${HZ_CONTROL_TRANSFER_CUTOVER:-}" ]]; then
    echo "HZ control handoff requires the existing database to stay running." >&2
    return 12
  fi
  echo "Recreating postgres with ${required_size}-byte shared memory; the pgdata volume is preserved."
  compose up -d --no-deps --force-recreate postgres
  for _ in {1..60}; do
    if compose exec -T postgres pg_isready -U "$(read_deploy_env_var POSTGRES_USER || printf aerodb)" -d "$(read_deploy_env_var POSTGRES_DB || printf aerodb)" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "Postgres did not become ready after the shared-memory recreation." >&2
  return 12
}

known_engine_worker_services() {
  compose --profile '*' config --services | awk '$0 == "worker" || $0 ~ /^worker-/'
}

openfoam_processes() {
  local services service running output
  services="$(known_engine_worker_services 2>/dev/null || true)"
  while IFS= read -r service; do
    [[ -n "$service" ]] || continue
    running="$(compose --profile '*' ps --status running -q "$service" 2>/dev/null || true)"
    [[ -n "$running" ]] || continue
    output="$(compose --profile '*' exec -T "$service" sh -lc 'pgrep -af "[s]impleFoam|[p]impleFoam|[p]otentialFoam|[s]nappyHexMesh|[s]urfaceFeatureExtract|[b]lockMesh|[c]heckMesh|[d]ecomposePar|[r]econstructPar|[r]enumberMesh|[m]apFields|[p]ostProcess|[f]oamToVTK|[f]oamRun|[f]oamJob" || true' 2>/dev/null || true)"
    if [[ -n "$output" ]]; then
      while IFS= read -r line; do
        printf '%s: %s\n' "$service" "$line"
      done <<<"$output"
    fi
  done <<<"$services"
}

wait_http() {
  local label="$1"
  local url="$2"
  local attempts="${3:-60}"
  local i
  for ((i = 1; i <= attempts; i++)); do
    if curl -fsS --max-time 5 "$url" >/dev/null; then
      echo "$label is healthy"
      return 0
    fi
    sleep 2
  done
  echo "$label did not become healthy at $url" >&2
  return 1
}

wait_for_stable_background_service() {
  local service="$1"
  local label="$2"
  local attempts="${3:-15}"
  local required_stable_checks="${4:-3}"
  local i running_ids previous_ids="" stable_checks=0
  for ((i = 1; i <= attempts; i++)); do
    if ! running_ids="$(compose ps --status running -q "$service")"; then
      echo "Could not inspect $label while verifying the deployed background services." >&2
      return 1
    fi
    if [[ -n "$running_ids" && "$running_ids" == "$previous_ids" ]]; then
      stable_checks=$((stable_checks + 1))
    elif [[ -n "$running_ids" ]]; then
      previous_ids="$running_ids"
      stable_checks=1
    else
      previous_ids=""
      stable_checks=0
    fi
    if ((stable_checks >= required_stable_checks)); then
      if ((HZ_SWEEPER_ONLY)); then export HZ_STABLE_SWEEPER_ID="$running_ids"; fi
      echo "$label remained running after deployment."
      return 0
    fi
    sleep 2
  done
  echo "$label did not remain running after deployment; refusing to report success." >&2
  compose ps "$service" >&2 || true
  return 1
}

install_storage_cleanup_timer() {
  local installer="$DEPLOY_SCRIPT_DIR/install-docker-storage-prune-timer.sh"
  if [[ ! -x "$installer" ]]; then
    echo "Deployment-host cleanup installer is missing or not executable: $installer" >&2
    return 2
  fi
  # The deploy lock deliberately makes an immediate cleanup invocation a
  # no-op. Install/refresh the persistent timer here; the post-deploy operator
  # or the next scheduled tick performs reclamation outside this transaction.
  if [[ "$(id -u)" -eq 0 ]]; then
    RUN_INITIAL_CLEANUP=0 "$installer" >/dev/null
  elif sudo -n true 2>/dev/null; then
    sudo -n env RUN_INITIAL_CLEANUP=0 "$installer" >/dev/null
  else
    echo "Production deploy user cannot install the required storage cleanup timer." >&2
    return 2
  fi
  systemctl is-enabled --quiet airfoils-docker-storage-prune.timer
  systemctl is-active --quiet airfoils-docker-storage-prune.timer
  echo "Deployment-host storage cleanup timer is installed and active."
}

deploy_hz_sweeper_only() {
  [[ "$DEPLOY_SWEEPER_INITIAL_STATE" == running ]] || exit 12
  compose build --build-arg "HZ_CONTROL_RELEASE=$DEPLOY_SOURCE_REVISION:$DEPLOY_SOURCE_TREE_SHA256" sweeper
  HZ_HANDOFF_ARMED=1
  trap 'exit 143' TERM
  trap 'exit 130' INT
  trap 'exit 129' HUP
  hz_transfer arm
  DEPLOY_SWEEPER_QUIESCED=1
  compose stop sweeper
  hz_transfer stopped
  # 0285 is additive. Fence repair claims in PostgreSQL for this migration
  # instead of stopping the unrelated long-running media service.
  hz_transfer migrate
  DEPLOY_MIGRATION_COMPLETED=1
  restore_sweeper_state running
  DEPLOY_SWEEPER_RESTORED=1
  wait_for_stable_background_service sweeper "sweeper"
  restore_hz_transfer
  echo "HZ sweeper-only transfer verified. Engine and other services left in place."
}

main() {
  acquire_deploy_lock || exit $?
  verify_deployment_source || exit $?
  validate_no_pending_engine_cutover || exit $?
  # This precedes scheduler inspection, image builds, migrations, and service
  # restarts. The initial pre-2606 deploy may be markerless; a completed or
  # attested cutover may never drift from the certified storage destination.
  validate_certified_evidence_contract || exit $?

  if [[ -n "${HZ_CONTROL_TRANSFER_CUTOVER:-}" || -n "${HZ_CONTROL_SWEEPER_ID:-}" ||
        -n "${HZ_CONTROL_TRANSFER_FROM:-}" || -n "${HZ_CONTROL_TRANSFER_TARGET_TREE_SHA256:-}" ||
        -n "${HZ_CONTROL_TRANSFER_TARGET_WRITER_SHA256:-}" ||
        -n "${HZ_CONTROL_TRANSFER_RECONCILE:-}" || "${1:-}" == --*hz-transfer* ]]; then
    check_hz_request || exit $?
    if [[ "${1:-}" == --reconcile-hz-transfer && "$#" == 1 && "${HZ_CONTROL_TRANSFER_RECONCILE:-}" =~ ^[a-f0-9]{64}$ ]]; then
      if ((HZ_SWEEPER_ONLY)); then wait_for_stable_background_service sweeper "sweeper"; fi
      hz_transfer reconcile
      return
    fi
    [[ -z "${HZ_CONTROL_TRANSFER_RECONCILE:-}" ]] || exit 12
    if [[ -n "${HZ_CONTROL_TRANSFER_FROM:-}" && "$DEPLOY_LOCK_HELD" != 1 ]]; then
      echo "HZ successor transfer requires guarded source promotion." >&2
      exit 12
    fi
    hz_transfer preflight
    ensure_postgres_shared_memory
    if [[ "${1:-}" == --preflight-hz-transfer && "$#" == 1 ]]; then return; fi
    [[ "$#" == 0 ]] || exit 12
  elif [[ "$DEPLOYMENT_ROLE" == remote-solver && ( -e "$HZ_HANDOFF_FILE" || -L "$HZ_HANDOFF_FILE" ) ]]; then
    echo "Unresolved HZ transfer intent. Reconcile before another deployment." >&2
    exit 12
  fi

  echo "Airfoils.Pro deploy starting in $APP_DIR"
  echo "Deployment role: $DEPLOYMENT_ROLE"
  echo "Compose project: $COMPOSE_PROJECT_NAME"
  if [[ -n "$COMPOSE_OVERRIDE_FILE" ]]; then
    echo "Compose override: $COMPOSE_OVERRIDE_FILE"
  fi

  DEPLOY_SWEEPER_INITIAL_STATE="$(capture_sweeper_state)"
  if ((HZ_SWEEPER_ONLY)); then
    trap restore_sweeper_on_error EXIT
    deploy_hz_sweeper_only
    return
  fi
  if compose config --services | grep -Fxq media-repair; then
    media_running_ids="$(compose ps --status running -q media-repair)"
    if [[ -n "$media_running_ids" ]]; then DEPLOY_MEDIA_WAS_RUNNING=1; fi
  fi
  echo "Sweeper state before deploy: $DEPLOY_SWEEPER_INITIAL_STATE"
  trap restore_sweeper_on_error EXIT

  if [[ "${DEPLOY_OPENFOAM_SERVICES:-0}" == "1" ]]; then
    echo "Refusing DEPLOY_OPENFOAM_SERVICES=1 in the control-plane deploy." >&2
    echo "Use scripts/deploy/rebuild-engine.sh <build-id>; it owns the queue/process idle guards and coordinated build-id cutover." >&2
    exit 12
  fi

  local before_openfoam
  if [[ -n "${HZ_CONTROL_TRANSFER_CUTOVER:-}" ]]; then
    # The separately reviewed paired preflight owns the engine observations.
    echo "HZ transfer-only handoff leaves engine services untouched."
  else
    before_openfoam="$(openfoam_processes)"
    if [[ -n "$before_openfoam" ]]; then
      echo "OpenFOAM solver processes are active in an engine worker container:"
      echo "$before_openfoam"
      echo "Default deploy will not restart the engine gateway or workers, so these processes are left alone."
    else
      echo "No active OpenFOAM solver processes detected in configured engine workers."
    fi
  fi

  # Compose interpolation validates the deployment config. Never persist this
  # expanded output: it contains database and session secrets from ENV_FILE.
  compose config >/dev/null

  echo "Building control-plane images..."
  local -a release_args=()
  if [[ -n "${HZ_CONTROL_TRANSFER_FROM:-}" ]]; then
    release_args=(--build-arg "HZ_CONTROL_RELEASE=$DEPLOY_SOURCE_REVISION:$DEPLOY_SOURCE_TREE_SHA256")
  fi
  compose build "${release_args[@]}" node-api web sweeper media-repair
  if [[ -n "${HZ_CONTROL_TRANSFER_CUTOVER:-}" ]]; then
    [[ "$DEPLOY_SWEEPER_INITIAL_STATE" == running ]] || exit 12
    HZ_HANDOFF_ARMED=1
    trap 'exit 143' TERM
    trap 'exit 130' INT
    trap 'exit 129' HUP
    hz_transfer arm
  fi

  # The node-api runs database migrations during startup.  Stop the old
  # scheduler and media-repair writers before that cutover so an older writer
  # cannot ingest evidence into a newly migrated schema between the migration
  # commit and restoring control-plane services. This stops only Node control
  # plane scheduling/derived media work; the engine gateway, all engine workers,
  # and live OpenFOAM child processes remain untouched.
  echo "Quiescing old control-plane writers before database migration..."
  DEPLOY_SWEEPER_QUIESCED=1
  compose stop sweeper
  if ((HZ_HANDOFF_ARMED)); then hz_transfer stopped; fi
  # A missing service name is possible only while first introducing this
  # worker. Distinguish that harmless absence from a real stop failure: an old
  # media writer must never remain live across the node-api schema migration.
  if compose config --services | grep -Fxq media-repair; then
    compose stop media-repair
  else
    echo "media-repair is not configured in this deployment source; no writer to stop."
  fi

  ensure_postgres_shared_memory

  # `node-api` mounts `results` read-only and `sync_imports` at a nested
  # path. Fresh result volumes therefore need the nested mountpoint created
  # before Docker can attach the writable volume there.
  echo "Initializing the nested sync-imports mountpoint..."
  compose up --no-deps storage-init

  echo "Applying database migrations before replacing the serving API..."
  local -a migration_args=()
  if [[ -n "${HZ_CONTROL_TRANSFER_FROM:-}" ]]; then
    migration_args=(--name "hz-solver2-migrate-$DEPLOY_SOURCE_REVISION")
  fi
  compose run --rm --no-deps "${migration_args[@]}" node-api node --import tsx packages/db/src/migrate.ts
  DEPLOY_MIGRATION_COMPLETED=1

  echo "Restarting node-api only..."
  compose up -d --no-deps node-api
  wait_http "node-api" "http://127.0.0.1:4000/health" 90

  echo "Restarting web..."
  compose up -d --no-deps web
  restore_sweeper_state "$DEPLOY_SWEEPER_INITIAL_STATE"
  DEPLOY_SWEEPER_RESTORED=1
  echo "Starting durable media repair worker..."
  compose up -d --no-deps media-repair
  wait_http "web" "http://127.0.0.1:3100/health" 90
  if [[ "$DEPLOY_SWEEPER_INITIAL_STATE" == "running" ]]; then
    wait_for_stable_background_service sweeper "sweeper"
  fi
  wait_for_stable_background_service media-repair "media-repair"
  if ((HZ_HANDOFF_ARMED)); then restore_hz_transfer; fi

  install_storage_cleanup_timer

  echo "Skipping engine gateway/worker redeploy. Engine maintenance is available only through scripts/deploy/rebuild-engine.sh."

  echo "Container status:"
  compose ps

  if [[ "$DEPLOYMENT_ROLE" == "hub" ]]; then
    echo "Public checks:"
    curl -fsS --max-time 10 "$PUBLIC_ORIGIN/api/admin/me" >/dev/null
    curl -fsS --max-time 30 "$PUBLIC_ORIGIN/" >/dev/null
    echo "Public web/API checks passed."
  else
    echo "Remote-solver local control-plane checks passed; no hub URL was mutated or used as a deployment health proxy."
  fi

  echo "Airfoils.Pro deploy finished."
}

main "$@"
