#!/bin/sh
set -eu
# This scoped proof uses this isolated checkout's interpreter and sources only.
python="$PWD/.venv/bin/python"
test -x "$python"
export PYTHONPATH="$PWD/src" PYTHONDONTWRITEBYTECODE=1
exec "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- \
  "$python" -m pytest -o tmp_path_retention_policy=failed tests/test_retention.py \
  -k 'cancelled_discard or cancelled_v1 or cancelled_compare_diagnostic_is_bounded_and_body_free or cancelled_v1_compacted_worker_report_requires_exact_original_and_custody' -q \
  --junitxml="${DEVCOORDINATOR_DIAGNOSTICS_DIR:?}/report.xml"
