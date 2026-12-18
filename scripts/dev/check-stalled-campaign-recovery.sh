#!/usr/bin/env bash
set -euo pipefail

: "${DEVCOORDINATOR_RUN_ID:?Run through the declared Coordinator graph}"
: "${DEVCOORDINATOR_DIAGNOSTICS_DIR:?Coordinator diagnostics directory required}"
campaign_profile=${1:?Expected a declared recovery check profile}
shift
if (( $# != 0 )); then
  echo 'Recovery check profiles do not accept additional commands' >&2
  exit 2
fi
# The managed execution snapshot need not carry the original Git common dir or
# a virtualenv. Reuse this project's approved environment, but import only the
# captured source below (not its older editable-install checkout).
campaign_python=/home/projects/xfoilfoam/repos/xfoilfoam/primary/.venv/bin/python
test -x "$campaign_python"
export PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$PWD/src${PYTHONPATH:+:$PYTHONPATH}"
export XFOILFOAM_PYTHON="$campaign_python" AIRFOILFOAM_RETENTION_PYTHON="$campaign_python"
"$campaign_python" - <<'PY'
import importlib.util
from pathlib import Path
import sys

environment = Path("/home/projects/xfoilfoam/repos/xfoilfoam/primary/.venv").resolve()
source = (Path.cwd() / "src").resolve()
spec = importlib.util.find_spec("airfoilfoam")
if Path(sys.prefix).resolve() != environment or spec is None or spec.origin is None:
    raise SystemExit("The approved Python environment is unavailable")
if not Path(spec.origin).resolve().is_relative_to(source):
    raise SystemExit("Python engine imports must resolve from the captured checkout")
PY

case "$campaign_profile" in
  campaign)
    campaign_pattern='preserves candidate-prefix eligibility|completion-aware precise|alternates measured operator-requeued steady repairs|gives required low initial FAST retries|keeps a reserved low initial FAST retry batch|prioritizes untouched initial fast anchors|inherits priority on new-profile enrollment|claims multiple precise units in order|ingests native NUL failure diagnostics|polls long-unpolled and incremental jobs|budget continuation checkpoint authority|uses the effective stage for remote|admits one exact saved-case FAST continuation|continues one bounded precise full-URANS case|reopens only settled FAST budget gaps|refuses FAST budget extension|reconciles budget stops without releasing work|progressive remote dispatch composes only after authenticated capabilities|prefers one complete registered short-work group|progressive durable stage transitions|closes settled fast anchors without a NeuralFoil prior|progressive remote dispatch pins one exact request and holds CPU through promise expiry until physical stop|composes a sequential stage-2 marched multi-AoA remote execution|excludes ambiguous RANS forces from fits and settlement before reclassification'
    campaign_pattern+='|withdraws ambiguous RANS force generations'
    campaign_pattern+='|settles a rejected retired-scale callback before a fresh V2 withdrawal and ordinary RANS retry \((current|pre-5b0fb88d) inputs\)$'
    campaign_pattern+='|registered targeted short-work-only:'
    campaign_pattern+='|retains transient cases without spending attempts until the exact engine contract is available'
    set -- @aerodb/db test/campaign-profile-enrollment.test.ts -t "$campaign_pattern"
    ;;
  ordinary-original)
    # This worker fixture commits. Pin the exact Coordinator case clone before
    # migration/seed, even if a different case also supplied a valid PG URL.
    "$campaign_python" - <<'PY'
import hashlib
import os
import re

env = os.environ
run = env["DEVCOORDINATOR_RUN_ID"]
check = b"backend-integration"
# Coordinator case_environment_key, followed by DatabasePool::prepare.
key = hashlib.sha256(len(check).to_bytes(8, "big") + check + b"ordinary-original").hexdigest()[:32]
database = "dc2_case_" + hashlib.sha256(f"{run}:case-{key}".encode()).hexdigest()[:32]
port = env.get("PGPORT", "")
if (not re.fullmatch(r"t[0-9]{8}T[0-9]{6}Z-[0-9a-f]{6}", run)
        or env.get("DEVCOORDINATOR_CHECK_NAME") != check.decode()
        or env.get("NODE_ENV") != "test" or env.get("PGHOST") != "127.0.0.1"
        or not re.fullmatch(r"[1-9][0-9]{0,4}", port) or int(port) > 65535
        or port in {"5432", "5544"} or env.get("PGUSER") != "aerodb"
        or env.get("PGDATABASE") != database or not env.get("PGPASSWORD")
        or env.get("DATABASE_URL") != f"postgresql://aerodb:{env['PGPASSWORD']}@127.0.0.1:{port}/{database}"):
    raise SystemExit("Ordinary restore requires its own Coordinator PostgreSQL case clone")
PY
    export ORDINARY_ORIGINAL_CASE="${DEVCOORDINATOR_RUN_ID}:${PGPORT}:${PGDATABASE}"
    set -- @aerodb/sweeper test/ordinary-original-recovery.test.ts
    ;;
  stage-selection)
    set -- @aerodb/db test/progressive-fast-v2-cohorts.test.ts
    ;;
  settlement)
    # Full file: retain cold-history, independent-obligation and active-priority cases.
    set -- @aerodb/db test/progressive-delivery-selection.test.ts
    ;;
  unused-checkpoint)
    set -- @aerodb/db test/progressive-unused-checkpoint-rearm.test.ts
    ;;
  diagnostics)
    set -- @aerodb/sweeper test/native-failure-diagnostic.test.ts test/reconcile-budget.test.ts test/progressive-terminal-mirror.test.ts
    ;;
  authority)
    set -- @aerodb/sweeper test/progressive-cfd-jobs.test.ts test/progressive-remote-admission.test.ts test/admission-predicate-transitions.test.ts test/closed-progressive-retention.test.ts test/progressive-parallel-admission.test.ts test/result-interpretations-rans-hold.test.ts
    ;;
  force-core)
    set -- @aerodb/core test/rans-hold-certificate-contract.test.ts
    ;;
  force-cache)
    set -- @aerodb/db test/polar-cache-atomicity.test.ts
    ;;
  force-fit)
    set -- @aerodb/db test/progressive-fit-archived-evidence.test.ts
    ;;
  force-precalc)
    set -- @aerodb/db test/precalc-continuation-progress.test.ts \
      -t 'accepts the exact numbered retained coefficient dialect|does not restart from malformed coefficient member'
    ;;
  registered-retention)
    set -- @aerodb/sweeper test/legacy-report-storage-custody-worker.test.ts -t 'native report custody, durable storage and normal readers'
    ;;
  restart-retention)
    set -- @aerodb/sweeper test/progressive-restart-retention.test.ts test/registered-retention-owner.test.ts
    ;;
  media)
    set -- @aerodb/sweeper test/media-repair.test.ts test/media-repair-worker-policy.test.ts
    ;;
  transfer-close)
    set -- @aerodb/sweeper test/remote-evidence-upload.test.ts test/owned-readable.test.ts test/report-archive-broker-client.test.ts test/remote-solver-validation.test.ts \
      -t 'uploads exact tar.zst|resumes at the exact committed byte|rejects redirects and never follows|closes a live file|closes an early completed request|closes every early 308|closes the failed range|closes an unconsumed terminal|joins a pending open|keeps a source read error|closes the inner file|closes its pinned FileHandle|persists a failed point delivery and retries only undelivered results'
    ;;
  media-uploads)
    set -- @aerodb/sweeper test/retention.test.ts test/media-object-store.test.ts -t 'media upload discovery|result media object storage'
    ;;
  engine)
    # Private evidence stays outside the captured source. An explicit path is
    # authoritative, including when invalid: the replay must fail, not skip.
    if [[ -z "${XFOILFOAM_URANS_OBSERVATION_EVIDENCE_DIR:-}" && -n "${HOME:-}" ]]; then
      campaign_observation_dir="$HOME/.local/state/airfoils-pro/urans-observation-validation"
      if [[ -d "$campaign_observation_dir" ]]; then
        export XFOILFOAM_URANS_OBSERVATION_EVIDENCE_DIR="$campaign_observation_dir"
      fi
    fi
    set -- tests/test_continuation.py tests/test_compressible_case.py tests/test_compressible_execution.py tests/test_march_guard.py tests/test_solver_budget.py tests/test_rans_hold_continuation.py tests/test_no_shedding_urans.py \
      tests/test_archive_reduction.py tests/test_frame_track.py::test_continuation_budget_stop_grades_retained_periods_honestly \
      tests/test_divergence_watchdog.py tests/test_media_grind_guardrails.py tests/test_ladder_gate_regression.py
    ;;
  engine-evidence)
    set -- tests/test_retention.py tests/test_evidence_archive_verify_api.py tests/test_retained_polar_measurement.py
    ;;
  recovery-operations)
    set -- tests/test_ordinary_original_recovery.py tests/test_historical_original_recovery.py tests/test_deployment_storage_prune.py
    ;;
  driver)
    set -- scripts/dev/test_stalled_campaign_coverage.py
    ;;
  *)
    echo "Unknown recovery check profile: $campaign_profile" >&2
    exit 2
    ;;
esac

# Only these profiles materialize archives through the real Python restore
# guard. DB-only and wire-protocol fixtures keep their original scratch.
campaign_scratch=()
case "$campaign_profile" in
  engine|engine-evidence|recovery-operations|authority)
    campaign_scratch=("$campaign_python" scripts/dev/run-test-scratch.py --tmpfs-fallback --)
    ;;
esac

campaign_status=0
case "$campaign_profile" in
  driver|engine|engine-evidence|recovery-operations)
    "${campaign_scratch[@]}" \
      "$campaign_python" -m pytest -q "$@" \
      --junitxml="$DEVCOORDINATOR_DIAGNOSTICS_DIR/report.xml" || campaign_status=$?
    ;;
  force-core)
    /bin/bash scripts/dev/run-vitest-with-diagnostics.sh "$@" \
      --testTimeout 120000 --hookTimeout 120000 || campaign_status=$?
    ;;
  *)
    # Registered dispatch and rejected-render diagnostics create independent
    # hub/worker databases using the run's disposable PostgreSQL container.
    # Other profiles each use an isolated case clone of the same version.
    : "${DATABASE_URL:?Isolated case PostgreSQL required}"
    : "${PGHOST:?Coordinator PostgreSQL host required}"
    : "${PGPORT:?Coordinator PostgreSQL port required}"
    : "${PGUSER:?Coordinator PostgreSQL user required}"
    : "${PGPASSWORD:?Coordinator PostgreSQL password required}"
    : "${PGDATABASE:?Coordinator PostgreSQL database required}"
    "$campaign_python" - "$campaign_profile" <<'PY'
import os
import re
import sys
from urllib.parse import unquote, urlsplit

connection = urlsplit(os.environ["DATABASE_URL"])
if (connection.scheme not in {"postgres", "postgresql"}
        or connection.hostname != os.environ["PGHOST"]
        or (connection.port or 5432) != int(os.environ["PGPORT"])
        or unquote(connection.username or "") != os.environ["PGUSER"]
        or unquote(connection.password or "") != os.environ["PGPASSWORD"]
        or unquote(connection.path.removeprefix("/")) != os.environ["PGDATABASE"]):
    raise SystemExit("DATABASE_URL must name the Coordinator case PostgreSQL fixture")

if sys.argv[1] in {"campaign", "diagnostics"}:
    expected_check = "registered-campaign" if sys.argv[1] == "campaign" else "backend-integration"
    port = os.environ["PGPORT"]
    if (not re.fullmatch(r"t[0-9]{8}T[0-9]{6}Z-[0-9a-f]{6}", os.environ.get("DEVCOORDINATOR_RUN_ID", ""))
            or os.environ.get("DEVCOORDINATOR_CHECK_NAME") != expected_check
            or os.environ.get("NODE_ENV") != "test"
            or os.environ["PGHOST"] != "127.0.0.1" or os.environ["PGUSER"] != "aerodb"
            or os.environ["PGDATABASE"] != "aerodb" or not os.environ["PGPASSWORD"]
            or not re.fullmatch(r"[1-9][0-9]{0,4}", port) or int(port) > 65535
            or port in {"5432", "5544"}):
        raise SystemExit("Registered hub/worker copies require the Coordinator run PostgreSQL fixture")
PY
    export PROGRESSIVE_REPORT_ARCHIVE_DISPOSABLE_DB=1
    if [[ "$campaign_profile" == campaign ]]; then
      # The dispatch suite migrates and seeds its own enrollment DB.
      unset CAMPAIGN_ENROLLMENT_CASE_DB
    else
      /usr/bin/corepack pnpm --filter @aerodb/db migrate
      /usr/bin/corepack pnpm --filter @aerodb/db seed
    fi
    # A cold case may still own transaction-level advisory locks when the
    # Vitest 5s default expires. Let real PostgreSQL setup and rollback finish
    # before the next test. Explicit test budgets and the outer case limit stay.
    "${campaign_scratch[@]}" \
      /bin/bash scripts/dev/run-vitest-with-diagnostics.sh "$@" \
      --testTimeout 120000 --hookTimeout 120000 || campaign_status=$?
    ;;
esac

if [[ "$campaign_profile" == driver ]]; then
  exit "$campaign_status"
fi

campaign_coverage_status=0
"$campaign_python" scripts/dev/verify-stalled-campaign-coverage.py "$campaign_profile" \
  "$DEVCOORDINATOR_DIAGNOSTICS_DIR/report.xml" || campaign_coverage_status=$?
if (( campaign_status != 0 )); then
  exit "$campaign_status"
fi
exit "$campaign_coverage_status"
