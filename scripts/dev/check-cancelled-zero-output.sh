#!/bin/sh
set -eu
. ./scripts/dev/retention-python.sh
export AIRFOILFOAM_RETENTION_PYTHON="$python" PYTHONPATH="$PWD/src" PYTHONDONTWRITEBYTECODE=1
corepack pnpm install --offline --frozen-lockfile --ignore-scripts
corepack pnpm --filter @aerodb/db migrate
corepack pnpm --filter @aerodb/db seed
"$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- "$python" -m pytest tests/test_retention.py \
  -k 'cancelled_workspace_requires_no_results or started_zero_output_cancellation or sweeper_retention_imports_only_docker_copy_sources' -q \
  --junitxml="${DEVCOORDINATOR_DIAGNOSTICS_DIR:?}/native.xml"
exec "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- \
  /bin/bash scripts/dev/run-vitest-with-diagnostics.sh @aerodb/sweeper test/closed-progressive-retention.test.ts \
  -t 'retires a started zero-output cancellation'
