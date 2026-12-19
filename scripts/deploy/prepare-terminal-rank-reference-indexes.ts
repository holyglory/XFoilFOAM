/** Run explicitly with node --import tsx and --apply before migration 0261 on
 * a populated installation. --plan prints source-owned DDL without connecting.
 * One reserved autocommit session; no migration-history or solver-data writes.
 * Preflight the entire family before any public DDL. Each concurrent build
 * still scans its source heap twice and maintains expressions on future writes;
 * on a 10M-row installation this is explicit maintenance, never startup work.
 */
import {
  rankIndexBuildWindow,
  terminalRankReferenceIndexes,
  type TerminalRankIndex,
} from "../../apps/sweeper/src/terminal-rank-reference-contracts";

const migration = 261;
const args = process.argv.slice(2);
if (args.length !== 1 || !["--plan", "--apply"].includes(args[0]!))
  throw Error("Expected --plan or explicit --apply for migration 0261 indexes");
const definition = (spec: TerminalRankIndex, concurrent = false,
  target = `public.${spec.table}`, name = spec.name) =>
  `CREATE INDEX${concurrent ? " CONCURRENTLY" : ""} ${name} ON ${target} USING btree ((${spec.key}))` +
  (spec.predicate === undefined ? "" : ` WHERE ${spec.predicate}`);

for (const spec of terminalRankReferenceIndexes) {
  if (![spec.name, spec.table].every(value => /^[a-z][a-z0-9_]{0,62}$/.test(value)))
    throw Error("Invalid source-owned index identifier");
}

if (args[0] === "--plan") {
  console.log(JSON.stringify({migration, statements: terminalRankReferenceIndexes.map(spec => definition(spec, true))}));
} else {
  void prepareIndexes().catch(error => {
    console.error(error);
    process.exitCode = 1;
  });
}

// scripts/ belongs to the CommonJS root package. Keep awaits inside the entry
// function so the documented node --import tsx command can load this file.
async function prepareIndexes() {
  const { createClient } = await import("../../packages/db/src/client");
  const client = createClient({max: 1, connection: {application_name: "terminal-rank-index-preparer-0261"}});
  try {
    const session = await client.sql.reserve();
    let locked = false;
    try {
      const buildIndex = await rankIndexBuildWindow(session);
      await session`SELECT set_config('search_path','pg_catalog, public',false),
        set_config('lock_timeout',CASE WHEN current_setting('lock_timeout')::interval > interval '0'
          AND current_setting('lock_timeout')::interval < interval '5 seconds'
          THEN current_setting('lock_timeout') ELSE '5s' END,false),
        set_config('statement_timeout',CASE WHEN current_setting('statement_timeout')::interval > interval '0'
          AND current_setting('statement_timeout')::interval < interval '30 minutes'
          THEN current_setting('statement_timeout') ELSE '30min' END,false)`;
      const [lease] = await session`SELECT pg_try_advisory_lock(${migration}::int,1) AS locked`;
      if (lease?.locked !== true) throw Error("Migration 0261 index preparation or migration is already active");
      locked = true;

      type CatalogIndex = {oid: string; table_oid: string | null; relkind: string;
        live: boolean | null; usable: boolean | null; protected: boolean | null; signature: unknown};
      const inspect = async (name: string, temporary = false) => {
        const [index] = await session<CatalogIndex[]>`SELECT c.oid::text AS oid,c.relkind,
          i.indrelid::text AS table_oid,i.indislive AS live,
          i.indisvalid AND i.indisready AND i.indislive AS usable,
          i.indisreplident OR i.indisclustered OR i.indisexclusion OR EXISTS
            (SELECT FROM pg_catalog.pg_constraint k WHERE k.conindid=c.oid) AS protected,
          CASE WHEN c.relkind='i' THEN jsonb_build_array(am.amname,i.indnatts,i.indnkeyatts,
            i.indisunique,i.indnullsnotdistinct,i.indisprimary,i.indisexclusion,i.indimmediate,
            i.indcollation::text,i.indclass::text,i.indoption::text,
            pg_catalog.pg_get_indexdef(c.oid,1,false),
            pg_catalog.pg_get_expr(i.indpred,i.indrelid,false),c.reloptions) END AS signature
          FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_index i ON i.indexrelid=c.oid
          LEFT JOIN pg_catalog.pg_am am ON am.oid=c.relam
          WHERE c.relnamespace=CASE WHEN ${temporary} THEN pg_my_temp_schema() ELSE 'public'::regnamespace END
            AND c.relname=${name}`;
        return index;
      };
      const source = async (spec: TerminalRankIndex) => {
        const [table] = await session`SELECT c.oid::text AS oid FROM pg_catalog.pg_class c
          WHERE c.oid=to_regclass(${"public." + spec.table}) AND c.relkind='r' AND c.relpersistence='p'
            AND NOT EXISTS(SELECT FROM pg_catalog.pg_inherits h WHERE h.inhparent=c.oid OR h.inhrelid=c.oid)`;
        if (typeof table?.oid !== "string")
          throw Error(`public.${spec.table} must be an ordinary permanent heap with its prerequisite schema`);
        return table.oid;
      };
      const matching = (spec: TerminalRankIndex, index: CatalogIndex | undefined,
        expected: CatalogIndex, tableOid: string) => {
        if (index && (index.relkind !== "i" || index.table_oid !== tableOid || index.protected !== false ||
            index.live !== true || JSON.stringify(index.signature) !== JSON.stringify(expected.signature)))
          throw Error(`Existing public.${spec.name} differs from its source-owned definition or is protected/dropping`);
        return index;
      };
      const idle = async (spec: TerminalRankIndex) => {
        const [work] = await session`SELECT EXISTS(SELECT FROM pg_catalog.pg_stat_progress_create_index
          WHERE pid<>pg_backend_pid() AND (relid=to_regclass(${"public." + spec.table}) OR relid IS NULL)) AS active`;
        if (work?.active !== false)
          throw Error(`Index maintenance is active or unresolved on public.${spec.table}`);
      };
      const prepared: Array<{spec: TerminalRankIndex; tableOid: string;
        expected: CatalogIndex; originalOid?: string}> = [];
      for (const spec of terminalRankReferenceIndexes) {
        const tableOid = await source(spec);
        // Compile the actual expressions on an empty LIKE heap. PostgreSQL
        // checks immutability and supplies canonical expressions, operator
        // classes, collations, sort options and predicates. No heuristic SQL
        // normalizer can erase grouping, quoted names or literal differences.
        await session.unsafe(`CREATE TEMP TABLE terminal_rank_reference_expected (LIKE public.${spec.table})`);
        await session.unsafe(definition(spec, false, "pg_temp.terminal_rank_reference_expected", "terminal_rank_reference_expected_idx"));
        const expected = await inspect("terminal_rank_reference_expected_idx", true);
        if (!expected?.usable) throw Error(`Could not compile the index contract for public.${spec.name}`);
        const index = matching(spec, await inspect(spec.name), expected, tableOid);
        await session.unsafe("DROP TABLE pg_temp.terminal_rank_reference_expected");
        if (!index?.usable) await idle(spec);
        prepared.push({spec, tableOid, expected, originalOid: index?.oid});
      }
      const indexes: Array<{name: string; action: "existing" | "created" | "rebuilt"}> = [];
      for (const {spec, tableOid, expected, originalOid} of prepared) {
        if (await source(spec) !== tableOid) throw Error(`public.${spec.table} changed during preparation`);
        const index = matching(spec, await inspect(spec.name), expected, tableOid);
        if (index?.usable) {
          indexes.push({name: spec.name, action: "existing"});
          continue;
        }
        await idle(spec);
        // Only a matching, unprotected invalid member observed in preflight
        // is repairable. Never drop another session's newly appeared index.
        if (index && index.oid !== originalOid) throw Error(`public.${spec.name} changed during preparation`);
        if (index) await session.unsafe("DROP INDEX CONCURRENTLY public." + spec.name);
        await buildIndex(() => session.unsafe(definition(spec, true)));
        if (matching(spec, await inspect(spec.name), expected, tableOid)?.usable !== true)
          throw Error(`Index public.${spec.name} did not become usable`);
        indexes.push({name: spec.name, action: index ? "rebuilt" : "created"});
      }
      console.log(JSON.stringify({migration, indexes}));
    } finally {
      try { if (locked) await session`SELECT pg_advisory_unlock(${migration}::int,1)`; }
      finally { session.release(); }
    }
  } finally {
    await client.sql.end();
  }
}
