import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { readMigrationFiles } from "drizzle-orm/migrator";
import { PgDialect } from "drizzle-orm/pg-core";
import { PostgresJsSession } from "drizzle-orm/postgres-js";
import { migrate } from "drizzle-orm/postgres-js/migrator";
import { createClient } from "./client";
import { prepareMigrationSession } from "./migration-session";
import { prepareSolverEvidenceOwnerIndexes } from "./solver-evidence-owner-indexes";
import {
  prepareClosedProgressiveFirstAttemptIndexes,
  preparePreciseCandidateIndex,
  prepareProgressiveArchiveSelectionIndexes,
  prepareProgressiveUnresolvedPreciseIndex,
  prepareRecentMediaIngestionIndex,
  prepareRetentionDirectoryIndexes,
} from "./online-partial-indexes";
import { prepareReportPayloadReferenceIndexes } from "./report-payload-reference-indexes";

const here = dirname(fileURLToPath(import.meta.url));
const { db, sql } = createClient({ max: 1 });
const config = { migrationsFolder: resolve(here, "../migrations") };

try {
  if (process.argv.includes("--prepare-evidence-owner-indexes")) {
    console.log(JSON.stringify(await prepareSolverEvidenceOwnerIndexes(sql)));
  } else if (process.argv.includes("--prepare-report-payload-indexes")) {
    console.log(
      JSON.stringify(await prepareReportPayloadReferenceIndexes(sql)),
    );
  } else if (process.argv.includes("--prepare-worker-archive-indexes")) {
    console.log(
      JSON.stringify(await prepareProgressiveArchiveSelectionIndexes(sql)),
    );
  } else if (process.argv.includes("--prepare-unresolved-precise-index")) {
    console.log(
      JSON.stringify(await prepareProgressiveUnresolvedPreciseIndex(sql)),
    );
  } else if (process.argv.includes("--prepare-retention-directory-indexes")) {
    console.log(JSON.stringify(await prepareRetentionDirectoryIndexes(sql)));
  } else if (process.argv.includes("--prepare-recent-media-index")) {
    console.log(JSON.stringify(await prepareRecentMediaIngestionIndex(sql)));
  } else if (process.argv.includes("--prepare-closed-first-attempt-indexes")) {
    console.log(JSON.stringify(await prepareClosedProgressiveFirstAttemptIndexes(sql)));
  } else {
    await prepareClosedProgressiveFirstAttemptIndexes(sql);
    await prepareRecentMediaIngestionIndex(sql);
    await prepareRetentionDirectoryIndexes(sql);
    await prepareProgressiveUnresolvedPreciseIndex(sql);
    // A pre-0198 installation may already have populated reports. Commit
    // their ordinary versioned column/FK migration before concurrent DDL.
    const [legacy] = await sql`SELECT EXISTS(SELECT FROM pg_catalog.pg_class c
      WHERE c.oid IN (to_regclass('public.progressive_worker_reports'),to_regclass('public.progressive_remote_reports'))
        AND NOT EXISTS(SELECT FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid
          AND a.attname='result_payload_hash' AND NOT a.attisdropped)) AS missing_columns`;
    if (legacy.missing_columns) {
      await prepareMigrationSession(sql);
      const through0198 = readMigrationFiles(config).filter(
        (m) => m.folderMillis <= 1794902400000,
      );
      // PgDialect.migrate takes a schema-free session. Wrap the same single-connection
      // pool so the prefix inherits the connection settings prepared above.
      const dialect = new PgDialect();
      const session = new PostgresJsSession<
        typeof sql,
        Record<string, never>,
        Record<string, never>
      >(sql, dialect, undefined);
      await dialect.migrate(through0198, session, config);
    }
    await prepareSolverEvidenceOwnerIndexes(sql);
    await prepareReportPayloadReferenceIndexes(sql);
    await preparePreciseCandidateIndex(sql);
    await prepareProgressiveArchiveSelectionIndexes(sql);
    await prepareMigrationSession(sql);
    await migrate(db, config);
    console.log("✓ migrations applied");
  }
} finally {
  await sql.end();
}
