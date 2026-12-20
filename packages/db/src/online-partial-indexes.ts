import type postgres from "postgres";
import type { Sql } from "./client";

export interface NonNullIndex {
  table: string;
  column: string;
  name: string;
}
type IndexAction = { name: string; action: "existing" | "created" | "rebuilt" };

async function inspect(
  session: postgres.ReservedSql,
  name: string,
  definition: string,
) {
  const [index] =
    await session`SELECT CASE WHEN c.relkind='i' THEN pg_catalog.pg_get_indexdef(c.oid) END AS definition,
      i.indisvalid AND i.indisready AND i.indislive AS usable,
      i.indisreplident OR i.indisclustered OR i.indisexclusion OR EXISTS
        (SELECT FROM pg_catalog.pg_constraint k WHERE k.conindid=c.oid) AS protected
    FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_index i ON i.indexrelid=c.oid
    WHERE c.relnamespace='public'::regnamespace AND c.relname=${name}`;
  if (index && (index.definition !== definition || index.protected))
    throw new Error(
      `Existing public.${name} differs from required index definition`,
    );
  return index;
}

type PartialIndex = {
  table: string;
  name: string;
  columns: readonly (string | { jobDirectory: string })[];
  include?: readonly string[];
  predicate?: string;
};

export function prepareNonNullIndexes(
  sql: Sql,
  migration: number,
  specs: readonly NonNullIndex[],
) {
  const indexes = specs.map(({ table, name, column }) => ({
    table,
    name,
    columns: [column],
    predicate: `(${column} IS NOT NULL)`,
  }));
  return preparePartialIndexes(sql, migration, indexes);
}

export function preparePreciseCandidateIndex(sql: Sql) {
  return preparePartialIndexes(sql, 226, [
    {
      table: "result_attempts",
      name: "result_attempts_precise_candidate_idx",
      columns: ["id", "result_id", "sim_job_id"],
      predicate:
        "((status = 'done'::result_status) AND valid_for_polar AND " +
        "((regime = 'rans'::regime) OR ((evidence_payload ->> 'fidelity'::text) = 'urans_full'::text)))",
    },
  ]);
}

export function prepareProgressiveArchiveSelectionIndexes(sql: Sql) {
  return preparePartialIndexes(sql, 244, [
    {
      table: "result_attempts",
      name: "result_attempts_archive_manifest_idx",
      columns: ["sim_job_id", "id"],
      predicate: `(evidence_payload @> '{"evidence_artifacts": [{"kind": "manifest"}]}'::jsonb)`,
    },
    {
      table: "progressive_worker_hub_receipts",
      name: "progressive_worker_hub_archive_candidates_idx",
      columns: ["sim_job_id", "point_content_signature"],
      include: ["result_attempt_id", "delivered_at"],
    },
  ]);
}

export function prepareProgressiveUnresolvedPreciseIndex(sql: Sql) {
  return preparePartialIndexes(sql, 251, [
    {
      table: "progressive_cfd_units",
      name: "progressive_cfd_units_unresolved_precise_idx",
      columns: ["work_id", "id"],
      predicate:
        "((state = 'gap'::text) AND (error = 'precise evidence remains unresolved'::text) AND " +
        "(lease_token IS NULL) AND (lease_owner IS NULL) AND (lease_until IS NULL))",
    },
  ]);
}

export function prepareRecentMediaIngestionIndex(sql: Sql) {
  return preparePartialIndexes(sql, 257, [
    {
      table: "sim_jobs",
      name: "sim_jobs_recent_media_ingestion_idx",
      columns: ["ingestedAt", "id"],
      predicate: '("ingestedAt" IS NOT NULL)',
    },
  ]);
}

// Match PostgreSQL's deparsed predicate, shared by online preparation and the
// bounded selector. These keys describe untried work, never preservation proof.
export const CLOSED_PROGRESSIVE_FIRST_ATTEMPT_PREDICATE =
  `((stripped_at IS NULL) AND ("ingestedAt" IS NOT NULL) AND (engine_job_id = (id)::text) AND ` +
  `(request_payload ? 'remoteProgressiveExecution'::text) AND ` +
  `(NOT (COALESCE(strip_report, '{}'::jsonb) ?| ARRAY['closedProgressiveFiles'::text, 'closedProgressiveScan'::text])))`;

export function prepareClosedProgressiveFirstAttemptIndexes(sql: Sql) {
  return preparePartialIndexes(sql, 268, [
    {
      table: "sim_jobs",
      name: "sim_jobs_closed_progressive_first_attempt_idx",
      columns: ["ingestedAt", "id"],
      predicate: CLOSED_PROGRESSIVE_FIRST_ATTEMPT_PREDICATE,
    },
    {
      table: "progressive_worker_archive_reclaims",
      name: "progressive_worker_archive_reclaims_completed_owner_idx",
      columns: ["sim_job_id"],
      predicate: "(completed_at IS NOT NULL)",
    },
  ]);
}

export function prepareRetentionDirectoryIndexes(sql: Sql) {
  return preparePartialIndexes(sql, 252, [
    {
      table: "solver_evidence_artifacts",
      name: "solver_evidence_artifacts_path_job_idx",
      columns: [{ jobDirectory: "storage_key" }],
      predicate:
        "(starts_with(storage_key, 'jobs/'::text) AND " +
        "(engine_job_id IS DISTINCT FROM split_part(storage_key, '/'::text, 2)))",
    },
    {
      table: "result_media",
      name: "result_media_path_job_idx",
      columns: [{ jobDirectory: "storage_key" }],
      predicate: "starts_with(storage_key, 'jobs/'::text)",
    },
    {
      table: "field_render_cache",
      name: "field_render_cache_path_job_idx",
      columns: [{ jobDirectory: "storage_key" }],
      predicate: "starts_with(storage_key, 'jobs/'::text)",
    },
    {
      table: "remote_asset_references",
      name: "remote_asset_references_local_path_job_idx",
      columns: [{ jobDirectory: "local_storage_key" }],
      predicate: "starts_with(local_storage_key, 'jobs/'::text)",
    },
    {
      table: "remote_asset_references",
      name: "remote_asset_references_cached_path_job_idx",
      columns: [{ jobDirectory: "cached_storage_key" }],
      predicate: "starts_with(cached_storage_key, 'jobs/'::text)",
    },
  ]);
}

/** Use one autocommit backend, including the family lock. Only repair an
 * invalid index whose complete catalog definition belongs to this family. */
async function preparePartialIndexes(
  sql: Sql,
  migration: number,
  specs: readonly PartialIndex[],
) {
  const session = await sql.reserve();
  const indexes: IndexAction[] = [];
  let locked = false,
    tablePresent = false;
  try {
    await session`SELECT pg_advisory_lock(${migration}::int,1)`;
    locked = true;
    for (const { table, columns, name, predicate, include = [] } of specs) {
      // Only this fixed legacy spelling requires quoting. Never accept
      // supplied SQL fragments or relax validation for other identifiers.
      const identifiers = columns.filter((column) => column !== "ingestedAt")
        .map((column) => typeof column === "string" ? column : column.jobDirectory);
      if (
        ![table, ...identifiers, ...include, name].every((s) =>
          /^[a-z][a-z0-9_]{0,62}$/.test(s),
        )
      )
        throw new Error("Invalid migration index identifier");
      const target = "public." + table;
      const [catalog] =
        await session`SELECT to_regclass(${target}) IS NOT NULL AS present`;
      if (!catalog.present) continue;
      tablePresent = true;
      // Only this fixed expression is supported; its column still passes the
      // identifier guard above. Never accept arbitrary expression SQL.
      const keys = columns.map((column) =>
        typeof column === "string"
          ? column === "ingestedAt" ? '"ingestedAt"' : column
          : `split_part(${column.jobDirectory}, '/'::text, 2)`,
      );
      const suffix =
        ` ON ${target} USING btree (${keys.join(", ")})` +
        (include.length ? ` INCLUDE (${include.join(", ")})` : "") +
        (predicate === undefined ? "" : ` WHERE ${predicate}`);
      const expected = "CREATE INDEX " + name + suffix;
      const index = await inspect(session, name, expected);
      if (index?.usable) {
        indexes.push({ name, action: "existing" });
        continue;
      }
      const [work] =
        await session`SELECT EXISTS(SELECT FROM pg_catalog.pg_stat_progress_create_index WHERE relid=to_regclass(${target})) AS active`;
      if (work.active)
        throw new Error(`Index maintenance is still active on ${target}`);
      if (index) await session.unsafe("DROP INDEX CONCURRENTLY public." + name);
      await session.unsafe("CREATE INDEX CONCURRENTLY " + name + suffix);
      if (!(await inspect(session, name, expected))?.usable)
        throw new Error(`Index public.${name} did not become usable`);
      indexes.push({ name, action: index ? "rebuilt" : "created" });
    }
    return { tablePresent, indexes };
  } finally {
    try {
      if (locked) await session`SELECT pg_advisory_unlock(${migration}::int,1)`;
    } finally {
      session.release();
    }
  }
}
