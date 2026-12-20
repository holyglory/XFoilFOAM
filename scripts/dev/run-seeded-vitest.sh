#!/usr/bin/env bash
set -euo pipefail

# These graph cases each get their own empty PostgreSQL database.
/usr/bin/corepack pnpm --filter @aerodb/db migrate
/usr/bin/corepack pnpm --filter @aerodb/db seed
exec /bin/bash scripts/dev/run-vitest-with-diagnostics.sh "$@"
