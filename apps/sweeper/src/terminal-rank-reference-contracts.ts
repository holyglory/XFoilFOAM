import type { Sql } from "@aerodb/db";

type IndexSession = Awaited<ReturnType<Sql["reserve"]>>;

/** Snapshot waits after validation can easily outlast preflight. Preserve
 * stricter operator caps, including subsecond settings, on the same connection. */
export async function rankIndexBuildWindow(session: IndexSession) {
  const [limit] = await session`SELECT CASE
    WHEN current_setting('lock_timeout')::interval > interval '0'
      AND current_setting('lock_timeout')::interval < interval '60 seconds'
    THEN current_setting('lock_timeout') ELSE '60s' END AS concurrent_wait`;
  return async <T>(build: () => Promise<T>): Promise<T> => {
    const [prior] = await session`SELECT current_setting('lock_timeout') AS timeout`;
    await session`SELECT set_config('lock_timeout',${limit!.concurrent_wait},false)`;
    try {
      return await build();
    } finally {
      await session`SELECT set_config('lock_timeout',${prior!.timeout},false)`;
    }
  };
}

/** Local read authority, rather than arbitrary strings in retained evidence.
 * VolumeMediaStore and the engine file gateway read these stored paths;
 * routes.ts also passes a manifest's evidenceBase to the explicit renderer.
 * Reports, coefficient histories, archive-member names, object-store keys and
 * materialization receipts are authenticated by the existing owner proof.
 * They do not independently authorize a local file read.
 */
export const terminalRankPathReaders = [
  { table: "result_media", paths: { storage_key: "storage_key", engine_url: "engine_url" } },
  { table: "solver_evidence_artifacts", paths: {
    storage_key: "storage_key", engine_url: "engine_url", evidence_base: "metadata ->> 'evidenceBase'",
  } },
  { table: "field_render_cache", paths: { storage_key: "storage_key", engine_url: "engine_url" } },
  { table: "remote_asset_references", paths: {
    local_storage_key: "local_storage_key", cached_storage_key: "cached_storage_key",
    remote_download_url: "remote_download_url", remote_render_url: "remote_render_url",
  } },
  { table: "solver_evidence_orphan_quarantines", paths: { evidence_path: "evidence_path" } },
  { table: "solver_evidence_incomplete_quarantines", paths: { evidence_path: "evidence_path" } },
] as const;

export const terminalRankRegistrationPredicate =
  "strip_report ?| ARRAY['closedProcessorFileRead'::text, 'closedWorkingFileRead'::text, 'processorRegistered'::text]";

export type TerminalRankIndex = { table: string; name: string; key: string; predicate?: string };

/** Fixed scalar expressions/associative OR only. Preserve literal contents
 * and quoted identifier identity; a column named "(id)" is not the id key.
 * Installation uses PostgreSQL-parsed signatures instead of this reader helper.
 */
export const normalizedTerminalRankIndexExpression = (value: string) => value.split(/('(?:''|[^'])*'|"(?:""|[^"])*")/g)
  .map(part => part.startsWith("'") ? part : part.startsWith('"')
    ? /^"[a-z_][a-z0-9_]*"$/.test(part) ? part.slice(1,-1) : part
    : part.replace(/::text\[\]|::text\b|[\s()]/g, "")).join("");

// The immutable 16-byte UUID representation gives these partial inventories
// an order that a full primary-key scan with a residual filter cannot supply.
// The predicate alone decides membership, including rows with a null id.
const inventoryKey = "uuid_send(id)";

/** A path into a processor directory contains the literal processor component
 * or an escape. Index only those scalar path fields, including foreign and
 * dangling owners. Never serialize a payload/metadata document to find paths.
 * Canonical jobs/<id>/ lookups additionally retain migration 0252's indexes.
 */
export const terminalRankInventoryIndexes = [
  ...terminalRankPathReaders.map(({ table, paths }) => ({
    table, key: inventoryKey, name: `${table}_rank_read_path_idx`,
    predicate: Object.values(paths).map(path => `(${path}) ~ '(processor|%)'::text`).join(" OR "),
  })),
  { table: "sim_jobs", name: "sim_jobs_rank_registrations_idx", key: inventoryKey, predicate: terminalRankRegistrationPredicate },
] as const;

export const terminalRankReferenceIndexes: readonly TerminalRankIndex[] = [
  ...terminalRankInventoryIndexes,
  ...["engineRequest", "remoteProgressiveExecution"].map((kind, i) => {
    const source = `request_payload #>> '{${kind === "engineRequest" ? "engineRequest" : "remoteProgressiveExecution,request"},continue_from,engine_job_id}'::text[]`;
    // Both terminal-rank entry points require a canonical 36-byte UUID. This
    // expression preserves every possible exact match without putting an
    // arbitrarily wide JSON string in a btree (including on future writes).
    // The reader uses this same key expression for its equality lookup.
    const key = `CASE WHEN octet_length(${source}) <= 36 THEN ${source} ELSE NULL::text END`;
    return {table:"sim_jobs",name:`sim_jobs_rank_continuation_${i}_idx`,key,predicate:`(${key}) IS NOT NULL`};
  }),
  ...[
  { table: "result_attempts", name: "result_attempts_rank_engine_job_idx", key: "engine_job_id" },
  { table: "remote_asset_references", name: "remote_asset_references_rank_local_row_idx", key: "local_row_id" },
  // Both quarantine tables already have UNIQUE (engine_job_id,evidence_path),
  // plus UNIQUE (source_artifact_id) / UNIQUE (blob_id), respectively. Reuse
  // these full leading keys instead of scanning and indexing them again.
  { table: "attempt_evidence_storage_events", name: "attempt_evidence_events_rank_archive_idx", key: "archive_id" },
  { table: "progressive_cfd_budget_extensions", name: "progressive_budget_extensions_rank_engine_idx", key: "source_engine_job_id" },
  { table: "sim_urans_requests", name: "sim_urans_requests_rank_job_idx", key: "sim_job_id" },
  { table: "sim_urans_requests", name: "sim_urans_requests_rank_source_result_idx", key: "continue_from_result_id" },
  { table: "sim_urans_verify_queue", name: "sim_urans_verify_rank_precalc_result_idx", key: "precalc_result_id" },
  { table: "sim_urans_verify_queue", name: "sim_urans_verify_rank_verify_result_idx", key: "verify_result_id" },
  { table: "sim_urans_verify_queue", name: "sim_urans_verify_rank_latest_attempt_idx", key: "latest_result_attempt_id" },
  { table: "result_interpretation_recovery_actions", name: "result_interpretation_recovery_rank_result_idx", key: "result_id" },
  { table: "result_interpretation_recovery_actions", name: "result_interpretation_recovery_rank_archive_idx", key: "source_archive_id" },
  { table: "legacy_urans_archive_gap_recovery_actions", name: "legacy_urans_recovery_rank_result_idx", key: "result_id" },
  { table: "progressive_cfd_recovery_plans", name: "progressive_recovery_rank_parent_idx", key: "parent_job_id" },
  { table: "progressive_cfd_recovery_plans", name: "progressive_recovery_rank_attempt_idx", key: "diagnostic_attempt_id" },
  // Equality readers already prove IS NOT NULL. Avoid millions of inert NULL
  // entries without changing their lookup or bounded-read proof.
  ].map(spec => ({ ...spec, predicate: `${spec.key} IS NOT NULL` })),
] as const;

/** Exact FK tuples from the versioned schema. These are associations to
 * scientific identities, not additional path authorities. Real local readers
 * and mutable custody/recovery sources are separately enumerated and fenced
 * by retention. A new tuple (even on a known table) is deliberately unknown.
 * Never apply these public-schema contracts to a foreign/temporary relation.
 */
const foreignOwnerContracts: Record<string, readonly string[]> = {
  sim_jobs: [
    "results:sim_job_id", "result_attempts:sim_job_id", "solver_evidence_artifacts:sim_job_id", "sim_jobs:parent_job_id",
    "solver_evidence_orphan_quarantines:sim_job_id", "solver_evidence_incomplete_quarantines:sim_job_id",
    "solver_cutover_continuation_checks:sim_job_id", "sim_urans_verify_queue:sim_job_id", "sim_urans_requests:sim_job_id",
    "sim_ladder_submit_retries:latest_sim_job_id", "sim_precalc_obligations:latest_sim_job_id",
    "sim_precalc_obligation_attempts:sim_job_id", "sim_solver_incidents:sim_job_id", "sim_rans_polar_promotions:parent_job_id",
    "sync_remote_result_deliveries:sim_job_id", "sync_remote_hub_binding_receipts:sim_job_id",
    "progressive_cfd_attempts:sim_job_id", "progressive_ingestion_ownership_recoveries:sim_job_id",
    "progressive_publication_recoveries:sim_job_id", "progressive_cfd_recovery_plans:parent_job_id",
    "progressive_cfd_execution_stops:sim_job_id", "progressive_remote_dispatches:sim_job_id",
    "progressive_worker_submission_intents:sim_job_id", "progressive_worker_reports:sim_job_id",
    "progressive_worker_report_conflicts:sim_job_id", "progressive_worker_delivery_points:sim_job_id",
    "progressive_ambiguous_rans_retry_authorizations:source_job_id", "progressive_unused_start_extension_receipts:failed_job_id",
    "progressive_unused_material_claims:source_execution_id", "progressive_cancelled_runtime_charges:source_execution_id",
    // R58's immutable callback/contour receipts grant no local-file read.
    "rejected_media_callback_receipts:job_id", "retained_attempt_contours:sim_job_id", "retained_contour_sources:sim_job_id",
  ],
  results: [
    "result_attempts:result_id", "sim_result_submit_retries:result_id", "result_field_extents:result_id",
    "result_evidence_field_inventory:result_id", "result_media:result_id", "result_media_repairs:result_id",
    "result_media_recovery_receipts:result_id", "solver_evidence_artifacts:result_id", "force_history:result_id",
    "result_attempt_mesh_identities:result_id", "result_interpretations:result_id", "result_interpretation_cycles:result_id",
    "result_interpretation_backfill_items:result_id", "result_canonical_selections:result_id",
    "result_interpretation_recovery_actions:result_id", "legacy_urans_archive_gap_recovery_actions:result_id",
    "field_render_cache:result_id", "solver_history_archives:result_id", "result_history_archives:result_id",
    "result_history_subtree_refs:result_id", "result_classifications:result_id", "result_classifications:superseded_by_result_id",
    "polar_compatibility_fit_members:result_id", "solver_cutover_continuation_checks:evidence_result_id",
    "sim_campaign_points:result_id", "sim_campaign_lane_steps:solved_result_id", "sim_urans_verify_queue:precalc_result_id",
    "sim_urans_verify_queue:verify_result_id", "sim_urans_requests:continue_from_result_id", "point_correction_runs:source_result_id",
    "sim_precalc_obligations:source_result_id", "sim_solver_incidents:result_id", "sync_sweep_promise_points:result_id",
    "sync_remote_result_deliveries:result_id", "sync_remote_hub_binding_receipts:result_id",
    "sync_brokered_evidence_uploads:canonical_result_id", "remote_asset_references:result_id", "result_review_verdicts:result_id",
    "progressive_ambiguous_rans_retry_authorizations:result_id",
    "rejected_media_callback_receipts:result_id", "retained_attempt_contours:result_id", "retained_contour_sources:result_id",
  ],
  result_attempts: [
    "solver_evidence_artifacts:result_attempt_id", "result_classifications:result_attempt_id", "sim_campaign_points:result_attempt_id",
    "sync_sweep_promise_points:result_attempt_id", "sync_remote_result_deliveries:result_attempt_id",
    "remote_asset_references:result_attempt_id", "sim_precalc_obligations:source_result_attempt_id",
    "sim_solver_incidents:result_attempt_id", "sim_urans_verify_queue:latest_result_attempt_id",
    "sim_rans_polar_promotions:trigger_result_attempt_id", "sync_remote_hub_binding_receipts:result_attempt_id",
    "sync_brokered_evidence_uploads:canonical_result_attempt_id", "sim_precalc_obligation_attempts:result_attempt_id",
    "attempt_evidence_archives:result_attempt_id", "attempt_evidence_storage_events:result_attempt_id",
    "attempt_evidence_history_projections:result_attempt_id", "solver_history_archives:result_attempt_id",
    "progressive_cfd_budget_extensions:source_result_attempt_id", "progressive_cfd_recovery_plans:diagnostic_attempt_id",
    "progressive_cfd_evidence:result_attempt_id", "progressive_cfd_evidence_reuses:source_result_attempt_id",
    "progressive_cfd_stage_decisions:cost_evidence_id", "progressive_remote_evidence_receipts:result_attempt_id",
    "progressive_worker_evidence_attempts:result_attempt_id", "progressive_worker_delivery_diagnostics:result_attempt_id",
    "progressive_polar_model_evidence:result_attempt_id", "progressive_ambiguous_rans_retry_authorizations:source_result_attempt_id",
  ],
  "result_attempts/id,result_id": [
    "results:current_result_attempt_id,id", "result_field_extents:result_attempt_id,result_id",
    "result_evidence_field_inventory:result_attempt_id,result_id", "result_media:result_attempt_id,result_id",
    "result_media_repairs:result_attempt_id,result_id", "result_media_recovery_receipts:result_attempt_id,result_id",
    "solver_evidence_artifacts:result_attempt_id,result_id", "solver_evidence_archives:result_attempt_id,result_id",
    "result_attempt_mesh_identities:result_attempt_id,result_id", "result_interpretations:result_attempt_id,result_id",
    "result_interpretation_backfill_items:result_attempt_id,result_id", "result_canonical_selections:result_attempt_id,result_id",
    "result_interpretation_recovery_actions:result_attempt_id,result_id", "legacy_urans_archive_gap_recovery_actions:result_attempt_id,result_id",
    "force_history:result_attempt_id,result_id", "solver_history_archives:result_attempt_id,result_id",
    "result_history_archives:result_attempt_id,result_id", "attempt_evidence_archives:result_attempt_id,result_id",
    "result_classifications:result_attempt_id,result_id", "sim_campaign_points:result_attempt_id,result_id",
    "sim_urans_verify_queue:precalc_result_attempt_id,precalc_result_id",
    "sim_urans_requests:continue_from_result_attempt_id,continue_from_result_id",
    "point_correction_runs:source_result_attempt_id,source_result_id", "sim_precalc_obligations:source_result_attempt_id,source_result_id",
    "sim_solver_incidents:result_attempt_id,result_id", "sync_sweep_promise_points:result_attempt_id,result_id",
    "sync_remote_result_deliveries:result_attempt_id,result_id", "sync_remote_hub_binding_receipts:result_attempt_id,result_id",
    "sync_brokered_evidence_uploads:canonical_result_attempt_id,canonical_result_id", "remote_asset_references:result_attempt_id,result_id",
    "result_history_subtree_refs:source_attempt_id,result_id", "result_attempt_ingest_completions:result_attempt_id,result_id",
    "rejected_media_callback_receipts:result_attempt_id,result_id",
    "retained_attempt_contours:result_attempt_id,result_id", "retained_contour_sources:result_attempt_id,result_id",
  ],
  result_media: ["result_media_storage_bindings:result_media_id", "result_media_storage_uploads:result_media_id"],
  result_media_blobs: ["result_media_storage_bindings:blob_id"],
  solver_evidence_artifacts: ["solver_evidence_artifact_members:artifact_id", "solver_evidence_orphan_quarantines:source_artifact_id",
    "sync_brokered_evidence_uploads:canonical_artifact_id"],
  "solver_evidence_artifacts/id,result_attempt_id,result_id": [
    "solver_evidence_archives:source_artifact_id,result_attempt_id,result_id",
    "retained_attempt_contours:manifest_artifact_id,result_attempt_id,result_id",
    "retained_contour_sources:manifest_artifact_id,result_attempt_id,result_id",
  ],
  solver_evidence_archives: ["solver_evidence_artifact_members:archive_id"],
  "solver_evidence_archives/id,result_attempt_id": ["solver_evidence_archives:superseded_by_archive_id,result_attempt_id",
    "result_attempt_mesh_identities:source_archive_id,result_attempt_id", "result_interpretations:source_archive_id,result_attempt_id",
    "result_interpretation_backfill_items:source_archive_id,result_attempt_id", "result_interpretation_recovery_actions:source_archive_id,result_attempt_id",
    "retained_attempt_contours:archive_id,result_attempt_id", "retained_contour_sources:archive_id,result_attempt_id"],
  solver_evidence_blobs: ["solver_evidence_archives:blob_id", "solver_evidence_orphan_quarantines:blob_id", "solver_evidence_incomplete_quarantines:blob_id"],
  attempt_evidence_archives: ["attempt_evidence_storage_events:archive_id", "attempt_evidence_history_projections:archive_id"],
};

export function knownTerminalRankForeignOwner(fk: {
  owner_schema: string; owner_table: string; target: string; local_keys: string[]; target_keys: string[];
}) {
  const key = fk.target + (fk.target_keys.join(",") === "id" ? "" : "/" + fk.target_keys.join(","));
  return fk.owner_schema === "public" && foreignOwnerContracts[key]?.includes(fk.owner_table + ":" + fk.local_keys.join(",")) === true;
}
