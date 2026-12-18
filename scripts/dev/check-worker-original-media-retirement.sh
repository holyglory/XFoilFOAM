#!/bin/sh
set -eu
python="$PWD/.venv/bin/python"
if [ ! -x "$python" ]; then
  common=$(git rev-parse --path-format=absolute --git-common-dir)
  python="${common%/*}/.venv/bin/python"
fi
test -x "$python"
export PYTHONPATH="$PWD/src" PYTHONDONTWRITEBYTECODE=1
exec "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- \
  "$python" -m pytest -o tmp_path_retention_policy=failed tests/test_retention.py \
  -k 'worker_retirement' \
  -q --junitxml="${DEVCOORDINATOR_DIAGNOSTICS_DIR:?}/report.xml"
