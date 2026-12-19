#!/bin/sh
set -eu
# Local installed interpreter only; never fall back to another checkout.
export PYTHONPATH="$PWD/src" PYTHONDONTWRITEBYTECODE=1
exec .venv/bin/python scripts/dev/run-test-scratch.py --tmpfs-fallback -- \
  .venv/bin/python -m pytest -o tmp_path_retention_policy=failed \
  tests/test_hz_processor_custody.py tests/test_retention.py \
  -k 'cancelled_forensic or cancelled_discard or cancelled_v1_v2' -q \
  --junitxml="${DEVCOORDINATOR_DIAGNOSTICS_DIR:?}/report.xml"
