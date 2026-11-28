#!/usr/bin/env bash
set -euo pipefail

: "${DEVCOORDINATOR_DIAGNOSTICS_DIR:?Run through the declared Coordinator check}"

case "${1:-}" in
  database)
    exec /usr/bin/corepack pnpm --filter @aerodb/db exec vitest run \
      test/campaign-profile-enrollment.test.ts \
      -t 'bounded completion retry eligibility|bounded progressive numerical recovery|progressive remote dispatch pins one exact request and holds CPU|alternates measured operator-requeued steady repairs|ingests cancelled final attempt histories|requires a persisted exact physical stop|keeps the sealed .* solver on hub and remote replay|continues one bounded precise full-URANS case|retains exact stopped failed attempts without canonical publication' \
      --reporter=default --reporter=junit \
      --outputFile.junit="$DEVCOORDINATOR_DIAGNOSTICS_DIR/report.xml"
    ;;
  native)
    export PYTHONDONTWRITEBYTECODE=1
    exec /home/holyglory/.local/bin/uv run --frozen --extra dev --python /usr/bin/python3 \
      -m pytest tests/test_execution_stop.py tests/test_api.py tests/test_multi_engine.py \
      -q -k 'cancel or stop' --junitxml="$DEVCOORDINATOR_DIAGNOSTICS_DIR/native.xml"
    ;;
  *)
    echo 'Expected database or native verification mode' >&2
    exit 2
    ;;
esac
