#!/bin/sh
set -eu
# This scoped proof uses the staged-module interpreter and this checkout's sources.
# Keep every explicit cancelled-retirement mode in the same disposable DB
# journey, without pulling unrelated retention families into its deadline.
. ./scripts/dev/retention-python.sh
export PYTHONPATH="$PWD/src" PYTHONDONTWRITEBYTECODE=1
filter="${1:-cancelled_discard or cancelled_v1 or cancelled_historical or cancelled_forensic or cancelled_workspace or retire_before_registration or started_zero_output_cancellation or cancelled_compare_diagnostic_is_bounded_and_body_free or cancelled_v1_compacted_worker_report_requires_exact_original_and_custody}"
if [ "$#" -gt 0 ]; then shift; fi
case "$filter" in
  diagnostic-copies)
    filter='cancelled_v1_multiple_catalogs or cancelled_v1_single_catalog or cancelled_v1_staged_infrastructure or cancelled_v1_split_scope or cancelled_v1_repeated_ or cancelled_v1_compacted_ or cancelled_v1_late_receipt or cancelled_v1_sparse_cumulative or cancelled_v1_released_warning or cancelled_v1_unstaged or cancelled_v1_middle or cancelled_v1_v2 or cancelled_v1_disjoint or cancelled_v1_overlap or cancelled_v1_cloud_wrapper or cancelled_compare_diagnostic_is_bounded_and_body_free or cancelled_diagnostic_marks_extra_copy'
    ;;
esac
exec "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- \
  "$python" -m pytest -o tmp_path_retention_policy=failed \
  tests/test_retention.py tests/test_hz_processor_custody.py \
  -k "$filter" -q "$@" \
  --junitxml="${DEVCOORDINATOR_DIAGNOSTICS_DIR:?}/report.xml"
