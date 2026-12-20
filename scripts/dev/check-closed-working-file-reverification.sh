#!/bin/sh
set -eu
usage() {
  echo "Usage: $0 [native-logs|working|rans|dual]" >&2
  exit 2
}
[ "$#" -le 1 ] || usage
working='reverifies historical working-file|runs the default sweeper past eight held jobs'
legacy='keeps closed stripped RANS evidence'
exact_list='keeps exact-list legacy RANS review identities ordered, sequential and fail-closed'
case "${1-all}" in
  all) [ "$#" -eq 0 ] || usage; pattern="$working|$legacy|$exact_list"; minimum=20 ;;
  working) pattern="$working"; minimum=10 ;;
  rans) pattern="$legacy(?!.*dual v8 true)|$exact_list"; minimum=6 ;;
  dual) pattern="$legacy.*dual v8 true"; minimum=4 ;;
  native-logs) ;;
  *) usage ;;
esac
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
report="${DEVCOORDINATOR_DIAGNOSTICS_DIR:?}/retirement-${1-all}.json"
"$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- \
  corepack pnpm --filter @aerodb/sweeper exec vitest run --no-file-parallelism \
  test/closed-progressive-retention.test.ts -t "$pattern" \
  --reporter=default --reporter=json --outputFile.json="$report"
# Vitest can find the file but skip every row under a name filter. Count
# actual passes, including each parameterized row, and allow additional cases.
"$python" - "$report" "$minimum" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as report:
    passed = json.load(report)["numPassedTests"]
if passed < int(sys.argv[2]):
    raise SystemExit(f"Only {passed} retirement checks passed, expected at least {sys.argv[2]}")
PY
