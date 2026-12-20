// Cloud transports belong to the HUB sweeper, never to the database package.
// Keep old reviewed invocations actionable without opening a DB connection.
throw new Error("Use pnpm --filter @aerodb/sweeper settle:progressive-fast-exhausted-claims with the same arguments on the configured HUB; the DB-only command cannot authenticate archived sources.");
