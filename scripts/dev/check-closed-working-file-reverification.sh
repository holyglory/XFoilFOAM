#!/bin/sh
set -eu
python="$PWD/.venv/bin/python"
if [ ! -x "$python" ]; then
  common=$(git rev-parse --path-format=absolute --git-common-dir)
  python="${common%/*}/.venv/bin/python"
fi
test -x "$python"
export AIRFOILFOAM_RETENTION_PYTHON="$python" PYTHONPATH="$PWD/src" PYTHONDONTWRITEBYTECODE=1
if [ "${1:-}" = native-logs ]; then
  exec "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- \
    "$python" -m pytest -o tmp_path_retention_policy=failed tests/test_retention.py \
    -k 'worker_retirement or sweeper_retention_imports_only_docker_copy_sources' -q
fi
exec "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- \
  corepack pnpm --filter @aerodb/sweeper exec vitest run --no-file-parallelism \
  test/closed-progressive-retention.test.ts -t 'reverifies historical working-file|runs the default sweeper past eight held jobs|keeps closed stripped RANS evidence'
