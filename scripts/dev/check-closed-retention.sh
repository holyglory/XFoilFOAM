#!/bin/sh
set -eu
case "$1" in
  historical)
    # Match the engine check's interpreter fallback; import this checkout's sources.
    python="$PWD/.venv/bin/python"
    if [ ! -x "$python" ]; then
      common=$(git rev-parse --path-format=absolute --git-common-dir)
      python="${common%/*}/.venv/bin/python"
    fi
    test -x "$python"
    PYTHONPATH="$PWD/src" PYTHONDONTWRITEBYTECODE=1 exec "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- "$python" -m pytest -o tmp_path_retention_policy=failed tests/test_retention.py -k cancelled_historical -q --junitxml="${DEVCOORDINATOR_DIAGNOSTICS_DIR:?}/report.xml" ;;
  workspace) exec corepack pnpm install --offline --frozen-lockfile --ignore-scripts ;;
  schema|seed)
    action="$1"
    if [ "$action" = schema ]; then action=migrate; fi
    exec corepack pnpm --filter @aerodb/db "$action" ;;
  types)
    exec corepack pnpm --filter @aerodb/sweeper --filter @aerodb/api --filter @aerodb/engine-client typecheck ;;
  node|engine|custody|retirement)
    # Worktrees can use the repository's installed interpreter; always import this checkout's sources.
    python="$PWD/.venv/bin/python"
    if [ ! -x "$python" ]; then
      common=$(git rev-parse --path-format=absolute --git-common-dir)
      python="${common%/*}/.venv/bin/python"
    fi
    test -x "$python"
    export AIRFOILFOAM_RETENTION_PYTHON="$python" PYTHONPATH="$PWD/src" PYTHONDONTWRITEBYTECODE=1
    if [ "$1" = retirement ]; then exec "$python" scripts/dev/isolated-retirement.py; fi
    if [ "$1" = engine ]; then exec "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- "$python" -m pytest -o tmp_path_retention_policy=failed tests/test_retention.py tests/test_hz_processor_custody.py apps/sweeper/test/test_processor_working_file_probe.py -q; fi
    if [ "$1" = custody ]; then
      # Coordinator admits each workload separately with its own diagnostics.
      # Native proof needs no database; API and sweeper each get a case clone.
      case "${2:-sweeper}" in
        native)
          exec "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- "$python" -m pytest -o tmp_path_retention_policy=failed tests/test_hz_processor_custody.py apps/sweeper/test/test_processor_working_file_probe.py -q --junitxml="${DEVCOORDINATOR_DIAGNOSTICS_DIR:?}/report.xml" ;;
        api|sweeper) ;;
        *) exit 2 ;;
      esac
      corepack pnpm --filter @aerodb/db migrate
      corepack pnpm --filter @aerodb/db seed
      if [ "${2:-sweeper}" = api ]; then
        exec "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- bash scripts/dev/run-vitest-with-diagnostics.sh @aerodb/api --no-file-parallelism test/processor-working-file-source.test.ts test/processor-working-file-journey.test.ts
      fi
      exec "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- bash scripts/dev/run-vitest-with-diagnostics.sh @aerodb/sweeper --no-file-parallelism test/retention.test.ts test/closed-progressive-retention.test.ts test/processor-working-file-probe.test.ts test/registered-retention-owner.test.ts
    fi
    # The sibling engine check owns native pytest coverage in this graph.
    "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- corepack pnpm --filter @aerodb/sweeper exec vitest run --no-file-parallelism test/retention.test.ts test/closed-progressive-retention.test.ts test/processor-working-file-probe.test.ts test/registered-retention-owner.test.ts
    "$python" scripts/dev/run-test-scratch.py --tmpfs-fallback -- corepack pnpm --filter @aerodb/api exec vitest run --no-file-parallelism test/processor-working-file-source.test.ts test/processor-working-file-journey.test.ts
    exec corepack pnpm --filter @aerodb/db exec vitest run test/campaign-profile-enrollment.test.ts -t "delivers an exact physical case beside a retained terminal material diagnostic" ;;
  *) exit 2 ;;
esac
