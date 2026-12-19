#!/bin/sh
set -eu
# This scoped proof uses this isolated checkout's interpreter and sources only.
# Keep every explicit cancelled-retirement mode in the same disposable DB
# journey, without pulling unrelated retention families into its deadline.
python="$PWD/.venv/bin/python"
test -x "$python"
export PYTHONPATH="$PWD/src" PYTHONDONTWRITEBYTECODE=1
filter="${1:-cancelled_discard or cancelled_v1 or cancelled_historical or cancelled_forensic or cancelled_workspace or retire_before_registration or started_zero_output_cancellation or cancelled_compare_diagnostic_is_bounded_and_body_free or cancelled_v1_compacted_worker_report_requires_exact_original_and_custody}"
if [ "$#" -gt 0 ]; then shift; fi
exec "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- \
  "$python" -m pytest -o tmp_path_retention_policy=failed \
  tests/test_retention.py tests/test_hz_processor_custody.py \
  -k "$filter" -q "$@" \
  --junitxml="${DEVCOORDINATOR_DIAGNOSTICS_DIR:?}/report.xml"
