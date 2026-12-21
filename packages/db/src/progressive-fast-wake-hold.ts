import { RANS_HOLD_CERTIFICATE_VERSION, RANS_HOLD_REQUIRED_SAMPLES } from "@aerodb/core/polar-fit";
import { sql, type SQL } from "drizzle-orm";
import { FAST_WAKE_MESHER_V1 } from "../../engine-client/src/fast-wake";
import { GAS_PROJECTION_FIELDS, GAS_REPLACED_STOCK, GAS_STOCK_PASS, GAS_TAIL_PASS } from "../../engine-client/src/fast-wake-hold";

/** Rebind the signed guard to this attempt's verified archive. The engine
 * checks the actual log and coefficient bytes. Registration authenticates
 * the member set. A prior generation, another point's log or the initial
 * segment of a continued hold must never stand in for the final window.
 * Custody passes the archive it just authenticated, including for storage
 * only. Independent scientific readers must find the bound upload and its
 * non-storage receipt for the same current object generation themselves. */
export function fastWakeArchivedHoldSql(raw: SQL, archiveId?: string): SQL {
  return archivedHoldSql(raw, "wake", archiveId);
}

export function fastRhoTailArchivedHoldSql(raw: SQL, archiveId?: string): SQL {
  return archivedHoldSql(raw, "rho", archiveId);
}

export function fastGasSelectorArchivedHoldSql(raw: SQL, archiveId?: string): SQL {
  return archivedHoldSql(raw, "gas", archiveId);
}

// Rebind the signed, selected cold start to this exact verified archive.
// In particular, a legacy stock hold without the subsonic receipt is not
// evidence of a safe projection. A rejected stock tree cannot substitute.
function gasProjectionSql(raw: SQL, selector: boolean): SQL {
  const replacement = selector
    ? sql`${raw}.evidence_payload#>>'{fast_gas_selector_hold_guard,selected}'='segmented'` : sql`false`;
  const pass = selector ? GAS_STOCK_PASS : GAS_TAIL_PASS;
  const other = selector ? GAS_TAIL_PASS : GAS_STOCK_PASS;
  const artifacts = sql`${raw}.evidence_payload->'evidence_artifacts'`;
  return sql`EXISTS (
    WITH inputs AS MATERIALIZED (
      SELECT item,substr(item->>'path',length('a0/evidence/')+1) AS path
      FROM jsonb_array_elements(CASE WHEN jsonb_typeof(${artifacts})='array'
        THEN ${artifacts} ELSE '[]'::jsonb END) item
      WHERE starts_with(item->>'path','a0/evidence/openfoam/pressure_initialization/')
         OR item->>'path'='a0/evidence/' || ${GAS_REPLACED_STOCK}::text
    ), selected AS (
      SELECT 'openfoam/pressure_initialization/' || ${raw}.engine_case_slug || '/' ||
        min(split_part(path,'/',4)) || '/' AS prefix
      FROM inputs WHERE path<>${GAS_REPLACED_STOCK}
      HAVING count(DISTINCT split_part(path,'/',4))=1
        AND bool_and(split_part(path,'/',4) ~ '^attempt-[0-9a-f]{32}$'
          AND split_part(path,'/',3)=${raw}.engine_case_slug)
    )
    SELECT FROM selected
    WHERE NOT EXISTS (SELECT FROM inputs WHERE path IN (selected.prefix || 'stock-sonic-refusal-v1.json',
      selected.prefix || 'rho-tail-sonic-refusal-v1.json', selected.prefix || ${other},
      CASE WHEN ${replacement} THEN selected.prefix || ${pass} ELSE ${GAS_REPLACED_STOCK} END))
      AND NOT EXISTS (
        SELECT FROM (
          SELECT selected.prefix || name AS path,'dictionary' AS role
          FROM unnest(${sql.param([...GAS_PROJECTION_FIELDS])}::text[]) name
          UNION ALL SELECT selected.prefix || 'log.potentialFoam','log'
          UNION ALL SELECT selected.prefix || 'pressure-initialization.json','quality_evidence'
          UNION ALL SELECT CASE WHEN ${replacement} THEN ${GAS_REPLACED_STOCK}
            ELSE selected.prefix || ${pass} END,'quality_evidence'
        ) required
        WHERE (SELECT count(*) FROM inputs WHERE inputs.path=required.path)<>1
          OR NOT EXISTS (
            SELECT FROM inputs
            JOIN solver_evidence_artifact_members m ON m.archive_id=custody.id AND m.member_path=inputs.path
            JOIN solver_evidence_artifacts a ON a.id=m.artifact_id AND a.result_id=${raw}.result_id
              AND a.result_attempt_id=${raw}.id AND a.role=required.role
              AND a.kind::text=CASE WHEN required.role='quality_evidence' THEN 'field_data' ELSE required.role END
              AND a.sha256 ~ '^[0-9a-f]{64}$' AND a.byte_size BETWEEN 1 AND 9007199254740991
            WHERE inputs.path=required.path AND item @> jsonb_build_object(
              'kind',a.kind,'role',a.role,'sha256',a.sha256,'byte_size',a.byte_size)
          )
      )
  )`;
}

function archivedHoldSql(raw: SQL, pilot: "wake" | "rho" | "gas", archiveId?: string): SQL {
  const rho = pilot !== "wake";
  const gas = pilot === "gas";
  const guard = gas ? sql`'fast_gas_selector_hold_guard'` :
    rho ? sql`'fast_rho_tail_hold_guard'` : sql`'fast_wake_hold_guard'`;
  const start = sql`${raw}.iterations::bigint - ${RANS_HOLD_REQUIRED_SAMPLES - 1}::int`;
  const last = sql`'openfoam/postProcessing/forceCoeffs1/' ||
    (${raw}.iterations::bigint - ${RANS_HOLD_REQUIRED_SAMPLES}::int)::text || '/coefficient.dat'`;
  return sql`EXISTS (
    SELECT FROM solver_evidence_archives custody
    JOIN solver_evidence_blobs blob ON blob.id=custody.blob_id AND blob."verifiedAt" IS NOT NULL
      AND blob.backend='gcs' AND blob.compression='zstd' AND blob.mime_type='application/zstd'
    JOIN solver_evidence_artifact_members manifest ON manifest.archive_id=custody.id
      AND manifest.member_path='evidence_manifest.json'
    JOIN solver_evidence_artifacts document ON document.id=manifest.artifact_id AND document.kind='manifest'
    JOIN solver_evidence_artifact_members log ON log.archive_id=custody.id
      AND log.member_path='openfoam/logs/' || ${raw}.engine_case_slug || '/log.a0'
    JOIN solver_evidence_artifacts stdout ON stdout.id=log.artifact_id
      AND stdout.kind='log' AND stdout.role='log'
    JOIN LATERAL (
      SELECT member_path,artifact_id FROM solver_evidence_artifact_members m
      WHERE m.archive_id=custody.id AND m.member_path IN
        ('openfoam/postProcessing/forceCoeffs1/0/coefficient.dat', ${last})
      ORDER BY (m.member_path=${last}) DESC LIMIT 1
    ) segment ON true
    JOIN solver_evidence_artifacts force_file ON force_file.id=segment.artifact_id
      AND force_file.kind='force_coefficients' AND force_file.role='force_coefficients'
    ${gas ? sql`JOIN solver_evidence_artifact_members decision ON decision.archive_id=custody.id
      AND decision.member_path='openfoam/fast_gas_selector/selection.json'
    JOIN solver_evidence_artifacts selection ON selection.id=decision.artifact_id
      AND selection.kind='field_data' AND selection.role='quality_evidence'
      AND selection.result_attempt_id=${raw}.id AND selection.result_id=${raw}.result_id
      AND selection.byte_size BETWEEN 1 AND 9007199254740991 AND selection.sha256 ~ '^[0-9a-f]{64}$'` : sql``}
    WHERE custody.result_attempt_id=${raw}.id AND custody.result_id=${raw}.result_id AND custody.state='current'
      ${archiveId === undefined ? sql`AND EXISTS (
        SELECT FROM sync_brokered_evidence_uploads bound
        JOIN progressive_remote_dispatches owner ON owner.sim_job_id=${raw}.sim_job_id
          AND owner.solver_id=bound.solver_id AND owner.promise_id=bound.promise_id
          AND ${gas ? sql`owner.envelope#>'{request,solver,fast_gas_selector_version}'='1'::jsonb
            AND NOT (owner.envelope#>'{request,solver}' ? 'fast_rho_tail_version')`
            : sql`NOT (owner.envelope#>'{request,solver}' ? 'fast_gas_selector_version')`}
          AND ${rho ? sql`${gas ? sql`` : sql`owner.envelope#>'{request,solver,fast_rho_tail_version}'='1'::jsonb AND`}
            owner.envelope->'request' @> '{
            "mesh":{"mesher":"blockmesh-cgrid"},
            "solver":{"flow_solver_family":"rhoSimpleFoam","n_iterations":2300,
              "force_transient":false,"transient_fallback":false},
            "expected_mesh_recovery_version":3,"expected_solver_budget_version":2,
            "resources":{"case_solver_budget_seconds":900}
          }'::jsonb` : sql`owner.envelope#>>'{request,mesh,mesher}'=${FAST_WAKE_MESHER_V1}
            AND NOT (owner.envelope#>'{request,solver}' ? 'fast_rho_tail_version')`}
        JOIN progressive_remote_evidence_receipts receipt ON receipt.sim_job_id=owner.sim_job_id
          AND receipt.result_attempt_id=custody.result_attempt_id AND NOT receipt.storage_only
          AND receipt.remote_result_id=bound.remote_result_id AND receipt.remote_result_attempt_id=bound.remote_result_attempt_id
        WHERE bound.canonical_artifact_id=custody.source_artifact_id AND bound.state='bound'
          AND bound.verified_at IS NOT NULL AND bound.bound_at IS NOT NULL
          AND bound.canonical_result_attempt_id=custody.result_attempt_id AND bound.canonical_result_id=custody.result_id
          AND bound.engine_job_id=${raw}.engine_job_id AND bound.engine_case_slug=${raw}.engine_case_slug
          AND bound.aoa_deg=${raw}.aoa_deg AND bound.manifest_sha256=document.sha256 AND bound.manifest_byte_size=document.byte_size
          AND bound.bucket=blob.bucket AND bound.object_key=blob.object_key AND bound.generation=blob.generation
          AND bound.stored_sha256=blob.sha256 AND bound.stored_byte_size=blob.byte_size AND bound.crc32c=blob.crc32c
          AND bound.tar_sha256=blob.uncompressed_tar_sha256 AND bound.tar_byte_size=blob.uncompressed_tar_byte_size
      )` : sql`AND custody.id=${archiveId}::uuid`}
      AND document.result_attempt_id=${raw}.id AND document.result_id=${raw}.result_id
      AND stdout.result_attempt_id=${raw}.id AND stdout.result_id=${raw}.result_id
      AND force_file.result_attempt_id=${raw}.id AND force_file.result_id=${raw}.result_id
      AND stdout.byte_size>0 AND force_file.byte_size>0 AND document.byte_size>0
      AND stdout.sha256 ~ '^[0-9a-f]{64}$' AND force_file.sha256 ~ '^[0-9a-f]{64}$'
      AND ${raw}.iterations BETWEEN 200 AND ${rho ? sql`2300` : sql`1500`} AND NOT ${raw}.first_order_fallback
      ${rho ? sql`AND NOT (${raw}.evidence_payload ? 'fast_wake_hold_guard')
        AND ${gasProjectionSql(raw, gas)}
        AND ${raw}.evidence_payload @> '{"solver_budget":{"version":1,"scope":"physical_case_v1","limit_seconds":900,"exhausted":false}}'::jsonb
        AND EXISTS (
          SELECT FROM solver_evidence_artifact_members member
          JOIN solver_evidence_artifacts stamp ON stamp.id=member.artifact_id
          WHERE member.archive_id=custody.id AND member.member_path='openfoam/constant/numericalExecution.json'
            AND stamp.kind='dictionary' AND stamp.role='dictionary'
            AND stamp.result_attempt_id=${raw}.id AND stamp.result_id=${raw}.result_id
            AND stamp.byte_size>0 AND stamp.sha256 ~ '^[0-9a-f]{64}$'
            AND ${raw}.evidence_payload->'evidence_artifacts' @> jsonb_build_array(
              jsonb_build_object('kind','dictionary','role','dictionary','path','a0/evidence/' || member.member_path,
                'sha256',stamp.sha256,'byte_size',stamp.byte_size))
        )` : sql`AND NOT (${raw}.evidence_payload ? 'fast_rho_tail_hold_guard')`}
      ${gas ? sql`AND NOT (${raw}.evidence_payload ? 'fast_rho_tail_hold_guard')
        AND ${raw}.evidence_payload->${guard}->>'selected' IN ('stock','segmented')
        AND ${raw}.evidence_payload->'evidence_artifacts' @> jsonb_build_array(
          jsonb_build_object('kind','field_data','role','quality_evidence','path','a0/evidence/' || decision.member_path,
            'sha256',selection.sha256,'byte_size',selection.byte_size))`
        : sql`AND NOT (${raw}.evidence_payload ? 'fast_gas_selector_hold_guard')`}
      AND ${raw}.evidence_payload->${guard}=jsonb_build_object(
        'version',1,'sample_count',200,'start_iteration',${start},'end_iteration',${raw}.iterations,
        'k_bound_iterations',0,'omega_bound_iterations',0,'pressure_limited_iterations',0,
        'log_sha256',stdout.sha256,'coefficient_sha256',force_file.sha256
        ${gas ? sql`,'selected',${raw}.evidence_payload->${guard}->>'selected','selection_sha256',selection.sha256` : sql``})
      AND ${raw}.evidence_payload @> jsonb_build_object(
        'case_slug',${raw}.engine_case_slug,'iterations',${raw}.iterations,'first_order_fallback',false,
        'mesh_recovery_version',3,'failure_disposition','none','method_key','openfoam.rans','fidelity','rans',
        'converged',true,'unsteady',false,'cl',${raw}.cl,'cd',${raw}.cd,'cm',${raw}.cm,
        'rans_hold_certificate',jsonb_build_object(
          'reducer_version',${RANS_HOLD_CERTIFICATE_VERSION}::text,'certified',true,
          'required_sample_count',200,'sample_count',200,'start_iteration',${start},'end_iteration',${raw}.iterations,
          'relative_tolerance',0.0025,'absolute_floor',0.001,
          'cl',jsonb_build_object('mean',${raw}.cl),'cd',jsonb_build_object('mean',${raw}.cd),
          'cm',jsonb_build_object('mean',${raw}.cm)),
        'evidence_artifacts',jsonb_build_array(
          jsonb_build_object('kind','manifest','path','a0/evidence/evidence_manifest.json',
            'sha256',document.sha256,'byte_size',document.byte_size),
          jsonb_build_object('kind','log','role','log','path','a0/evidence/' || log.member_path,
            'sha256',stdout.sha256,'byte_size',stdout.byte_size),
          jsonb_build_object('kind','force_coefficients','role','force_coefficients','path','a0/evidence/' || segment.member_path,
            'sha256',force_file.sha256,'byte_size',force_file.byte_size)))
  )`;
}
