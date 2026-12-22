import { RANS_HOLD_CERTIFICATE_VERSION, RANS_HOLD_REQUIRED_SAMPLES } from "@aerodb/core/polar-fit";
import { sql, type SQL } from "drizzle-orm";
import { FAST_WAKE_MESHER_V1 } from "../../engine-client/src/fast-wake";
import { FINITE_D_DICTIONARIES, FINITE_D_STARTUP, GAS_PROJECTION_FIELDS, GAS_REPLACED_STOCK, GAS_STOCK_PASS, GAS_TAIL_PASS,
  GAS_V2_STOCK_PASS, GAS_V2_SEGMENTED_PASS, GAS_V2_ENTHALPY, GAS_V2_SONIC } from "../../engine-client/src/fast-wake-hold";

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

export function fastFiniteDArchivedHoldSql(raw: SQL, archiveId?: string): SQL {
  return sql`(${archivedHoldSql(raw, "finite", archiveId)} AND EXISTS (
    SELECT FROM solver_runtime_builds runtime
    JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=${raw}.sim_job_id
    JOIN sim_jobs job ON job.id=dispatch.sim_job_id
    WHERE runtime.id=${raw}.solver_runtime_build_id
      AND dispatch.envelope->'fastFiniteD'=job.request_payload->'fastFiniteD'
      AND runtime.build_id=dispatch.envelope#>>'{fastFiniteD,engineBuild}'
      AND runtime.application_source_sha256=dispatch.envelope#>>'{fastFiniteD,applicationSha256}'
      AND runtime.application_source_sha256 ~ '^[0-9a-f]{64}$'
      AND dispatch.envelope->'request'=job.request_payload->'engineRequest'
      AND dispatch.envelope->'scope'=job.request_payload->'progressive'
      AND dispatch.envelope->'request' @> '{"speeds":[166],"aoa":{"angles":[0]},
        "solver":{"fast_finite_d_version":1,"n_iterations":2300,
        "compressible_startup":"uniform_freestream","compressible_transonic":false}}'::jsonb
      AND NOT (dispatch.envelope#>'{request,solver}' ?| ARRAY['fast_rho_tail_version','fast_gas_selector_version'])
      AND NOT (dispatch.envelope ? 'fastRhoRollout') AND NOT (job.request_payload ? 'fastRhoRollout')
  ))`;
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

// V2 binds both starts to a single current archive. Only metadata of the
// exact attempt is needed. Keep this arm behind CASE, including on FAST pages
// whose ordinary points never carry a selector proof.
function selectorV2ProjectionSql(raw: SQL, guard: SQL): SQL {
  const artifacts = sql`${raw}.evidence_payload->'evidence_artifacts'`;
  const stock = "openfoam/fast_gas_selector/stock/";
  const unchanged = GAS_PROJECTION_FIELDS.filter(name => name === "U.freestream" || name.startsWith("original/"));
  return sql`EXISTS (
    WITH inputs AS MATERIALIZED (
      SELECT item,substr(item->>'path',length('a0/evidence/')+1) AS path
      FROM jsonb_array_elements(CASE WHEN jsonb_typeof(${artifacts})='array'
        THEN ${artifacts} ELSE '[]'::jsonb END) item
      WHERE starts_with(item->>'path','a0/evidence/openfoam/')
    ), identity AS (
      SELECT ${guard}->>'selected'='segmented' AS replaced, ${guard}->>'trigger' AS trigger,
        ${guard}->>'stock_decision_sha256' AS original_sha, ${guard}->>'selected_gate_sha256' AS selected_sha,
        min(split_part(path,'/',4)) FILTER (WHERE starts_with(path,'openfoam/pressure_initialization/')) AS chosen,
        min(split_part(path,'/',5)) FILTER (WHERE starts_with(path,${stock} || 'pressure_initialization/')) AS original
      FROM inputs HAVING count(*)=count(DISTINCT path)
    ), roots AS (
      SELECT *, 'openfoam/pressure_initialization/' || ${raw}.engine_case_slug || '/' || chosen || '/' AS selected_prefix,
        ${stock} || 'pressure_initialization/' || original || '/' AS stock_prefix
      FROM identity
      WHERE chosen ~ '^attempt-[0-9a-f]{32}$' AND (
        (NOT replaced AND trigger='none' AND original_sha=selected_sha)
        OR (replaced AND trigger IN ('enthalpy','stock_sonic') AND original_sha<>selected_sha
          AND original ~ '^attempt-[0-9a-f]{32}$' AND original<>chosen))
    ), starts AS (
      SELECT 'openfoam/' AS base,selected_prefix AS prefix,selected_sha AS digest,
        CASE WHEN replaced THEN ${GAS_V2_SEGMENTED_PASS}::text ELSE ${GAS_V2_STOCK_PASS}::text END AS receipt FROM roots
      UNION ALL SELECT ${stock},stock_prefix,original_sha,
        CASE WHEN trigger='enthalpy' THEN ${GAS_V2_ENTHALPY}::text ELSE ${GAS_V2_SONIC}::text END FROM roots WHERE replaced
    ), required AS (
      SELECT prefix || field AS path,'dictionary' AS role,NULL::text AS digest FROM starts,
        unnest(${sql.param([...GAS_PROJECTION_FIELDS])}::text[]) field
      UNION ALL SELECT prefix || 'log.potentialFoam','log',NULL FROM starts
      UNION ALL SELECT prefix || 'pressure-initialization.json','quality_evidence',NULL FROM starts
      UNION ALL SELECT prefix || receipt,'quality_evidence',digest FROM starts
      UNION ALL SELECT base || 'constant/numericalExecution.json','dictionary',NULL FROM starts
      UNION ALL SELECT base || 'mesh_evidence/manifest.json','mesh_evidence',NULL FROM starts
      UNION ALL SELECT base || 'mesh_evidence/logs/log.checkMesh','mesh_evidence',NULL FROM starts
      UNION ALL SELECT base || 'constant/polyMesh/' || part,'mesh',NULL FROM starts,
        unnest(ARRAY['boundary','faces','neighbour','owner','points']) part
      UNION ALL SELECT ${stock} || 'pressure-initialization.json','quality_evidence',NULL FROM roots WHERE replaced
      UNION ALL SELECT ${stock} || '0/U','dictionary',NULL FROM roots WHERE replaced
    ), verified AS MATERIALIZED (
      SELECT r.path, a.sha256, a.byte_size FROM required r
      JOIN inputs i ON i.path=r.path OR (r.role='mesh' AND i.path=r.path || '.gz')
      JOIN solver_evidence_artifact_members m ON m.archive_id=custody.id AND m.member_path=i.path
      JOIN solver_evidence_artifacts a ON a.id=m.artifact_id AND a.result_id=${raw}.result_id
        AND a.result_attempt_id=${raw}.id AND a.role=r.role
        AND a.kind::text=CASE r.role WHEN 'quality_evidence' THEN 'field_data' WHEN 'mesh_evidence' THEN 'mesh' ELSE r.role END
        AND a.sha256 ~ '^[0-9a-f]{64}$' AND a.byte_size BETWEEN 1 AND 9007199254740991
      WHERE (r.digest IS NULL OR a.sha256=r.digest) AND i.item @> jsonb_build_object(
        'kind',CASE WHEN r.role='mesh_evidence' THEN 'mesh_evidence' ELSE a.kind::text END,
        'role',a.role,'sha256',a.sha256,'byte_size',a.byte_size)
    ), proof AS (
      SELECT jsonb_object_agg(path,jsonb_build_array(sha256,byte_size)) AS files
      FROM verified HAVING count(*)=count(DISTINCT path) AND count(*)=(SELECT count(*) FROM required)
    )
    SELECT FROM roots,proof WHERE selected_sha ~ '^[0-9a-f]{64}$' AND original_sha ~ '^[0-9a-f]{64}$'
      AND NOT EXISTS (SELECT FROM inputs WHERE starts_with(path,'openfoam/fast_gas_selector/')
        AND path<>'openfoam/fast_gas_selector/selection.json' AND NOT (replaced AND starts_with(path,${stock})))
      AND NOT EXISTS (SELECT FROM starts JOIN inputs ON starts_with(path,base || 'pressure_initialization/')
        WHERE NOT starts_with(path,prefix) OR (right(path,5)='.json' AND path NOT IN
          (prefix || 'pressure-initialization.json',prefix || receipt)))
      AND NOT EXISTS (SELECT FROM required r JOIN inputs i ON i.path=r.path || '.gz'
        JOIN inputs plain ON plain.path=r.path WHERE r.role='mesh')
      AND files->(selected_prefix || 'U.freestream')<>files->(selected_prefix || 'U.applied')
      AND (NOT replaced OR (
        files->'openfoam/mesh_evidence/manifest.json'->>0<>files->(${stock} || 'mesh_evidence/manifest.json')->>0
        AND files->(${stock} || 'pressure-initialization.json')=files->(stock_prefix || 'pressure-initialization.json')
        AND files->(${stock} || '0/U')=files->(stock_prefix || 'U.applied')
        AND (files->(stock_prefix || 'U.freestream')=files->(stock_prefix || 'U.applied'))=(trigger='enthalpy')
        AND NOT EXISTS (SELECT FROM unnest(${sql.param(unchanged)}::text[]) field
          WHERE files->(selected_prefix || field) IS DISTINCT FROM files->(stock_prefix || field))
      ))
  )`;
}

// A compact tail has one cold grid, projection and final integer field set.
// The signed engine verifier checked the bytes and Mach. Rejoin each pin to
// this archive and result attempt, including the role-to-catalog conversion.
// Keep this work behind the V2 arm so ordinary credit never scans its inputs.
function compactTailSql(raw: SQL, guard: SQL, finite = false): SQL {
  const artifacts = sql`${raw}.evidence_payload->'evidence_artifacts'`;
  return sql`EXISTS (
    WITH inputs AS MATERIALIZED (
      SELECT item,substr(item->>'path',length('a0/evidence/')+1) AS path
      FROM jsonb_array_elements(CASE WHEN jsonb_typeof(${artifacts})='array'
        THEN ${artifacts} ELSE '[]'::jsonb END) item
      WHERE starts_with(item->>'path','a0/evidence/')
    ), scope AS (
      SELECT 'openfoam/pressure_initialization/' || ${raw}.engine_case_slug || '/' ||
          min(split_part(path,'/',4)) FILTER (WHERE starts_with(path,'openfoam/pressure_initialization/')) || '/' AS prefix,
        'openfoam/logs/' || ${raw}.engine_case_slug || '/pressure-initialization.json' AS init,
        'time_directories/' || ${raw}.iterations::text || '/' AS final_dir,
        'VTK/' || ${raw}.engine_case_slug || '_' || ${raw}.iterations::text || '/internal.vtu' AS vtk,
        min(path) FILTER (WHERE path LIKE 'openfoam/postProcessing/yPlus/%/yPlus.dat') AS yplus
      FROM inputs
      HAVING count(*)=count(DISTINCT path)
        AND count(*) FILTER (WHERE path LIKE 'openfoam/postProcessing/yPlus/%/yPlus.dat')=1
    ), required AS (
      ${finite ? sql`SELECT 'openfoam/' || key AS path, 'dictionary' AS role, value AS digest
        FROM jsonb_each_text(${JSON.stringify(FINITE_D_DICTIONARIES)}::jsonb)
        UNION ALL SELECT 'openfoam/' || ${FINITE_D_STARTUP}::text,'quality_evidence',${guard}->>'startup_sha256'`
      : sql`SELECT prefix || field AS path,'dictionary' AS role,NULL::text AS digest FROM scope,
        unnest(${sql.param([...GAS_PROJECTION_FIELDS])}::text[]) field
      UNION ALL SELECT prefix || 'log.potentialFoam','log',NULL FROM scope
      UNION ALL SELECT prefix || 'pressure-initialization.json','quality_evidence',NULL FROM scope
      UNION ALL SELECT prefix || ${GAS_TAIL_PASS},'quality_evidence',NULL FROM scope
      UNION ALL SELECT init,'quality_evidence',NULL FROM scope
      UNION ALL SELECT 'openfoam/constant/thermophysicalProperties','dictionary',NULL`}
      UNION ALL SELECT 'openfoam/mesh_evidence/manifest.json','mesh_evidence',${guard}->>'mesh_manifest_sha256'
      UNION ALL SELECT 'openfoam/mesh_evidence/' || name,'mesh_evidence',NULL FROM
        unnest(ARRAY['system/blockMeshDict','logs/log.blockMesh','logs/log.checkMesh']) name
      UNION ALL SELECT 'openfoam/constant/polyMesh/' || part,'mesh',NULL FROM
        unnest(ARRAY['boundary','faces','neighbour','owner','points']) part
      UNION ALL SELECT yplus,'y_plus',NULL FROM scope
      UNION ALL SELECT vtk,'vtk_window',NULL FROM scope
      UNION ALL SELECT final_dir || 'U','time_directory',${guard}->>'final_u_sha256' FROM scope
      UNION ALL SELECT final_dir || 'T','time_directory',${guard}->>'final_t_sha256' FROM scope
      UNION ALL SELECT final_dir || 'p','time_directory',${guard}->>'final_p_sha256' FROM scope
    ), verified AS (
      SELECT r.path, a.sha256, a.byte_size FROM required r
      JOIN inputs i ON i.path=r.path OR (r.role='mesh' AND i.path=r.path || '.gz')
      JOIN solver_evidence_artifact_members m ON m.archive_id=custody.id AND m.member_path=i.path
      JOIN solver_evidence_artifacts a ON a.id=m.artifact_id AND a.result_id=${raw}.result_id
        AND a.result_attempt_id=${raw}.id AND a.role=r.role
        AND a.kind::text=CASE WHEN r.role IN ('quality_evidence','y_plus') THEN 'field_data'
          WHEN r.role='mesh_evidence' THEN 'mesh' ELSE r.role END
        AND a.sha256 ~ '^[0-9a-f]{64}$' AND a.byte_size BETWEEN 1 AND 9007199254740991
      WHERE (r.digest IS NULL OR a.sha256=r.digest) AND i.item @> jsonb_build_object(
        'kind',CASE WHEN r.role='mesh_evidence' THEN 'mesh_evidence' ELSE a.kind::text END,
        'role',a.role,'sha256',a.sha256,'byte_size',a.byte_size)
    ), proof AS (
      SELECT jsonb_object_agg(path,jsonb_build_array(sha256,byte_size)) AS files
      FROM verified HAVING count(*)=count(DISTINCT path) AND count(*)=(SELECT count(*) FROM required)
    )
    SELECT FROM scope,proof WHERE ${finite ? sql`${guard}->>'startup_sha256' ~ '^[0-9a-f]{64}$'
        AND files->'openfoam/fast_finite_d/U.freestream'<>files->'openfoam/fast_finite_d/0/U'
        AND NOT EXISTS (SELECT FROM inputs WHERE starts_with(path,'openfoam/pressure_initialization/')
          OR path LIKE '%/pressure-initialization.json' OR path LIKE '%/log.potentialFoam'
          OR (starts_with(path,'openfoam/fast_finite_d/') AND NOT (files ? path)))`
      : sql`split_part(prefix,'/',4) ~ '^attempt-[0-9a-f]{32}$'
        AND files->init=files->(prefix || 'pressure-initialization.json')
        AND files->'openfoam/constant/thermophysicalProperties'=files->(prefix || 'original/constant/thermophysicalProperties')
        AND files->(prefix || 'U.freestream')<>files->(prefix || 'U.applied')`}
      AND CASE WHEN yplus ~ '^openfoam/postProcessing/yPlus/(0|[1-9][0-9]{0,3})/yPlus[.]dat$'
        THEN split_part(yplus,'/',4)::int<=${raw}.iterations ELSE false END
      AND jsonb_typeof(${raw}.evidence_payload->'n_cells')='number'
      AND ${raw}.evidence_payload->>'n_cells' ~ '^[1-9][0-9]{0,15}$'
      AND ${raw}.evidence_payload->'n_cells'<='9007199254740991'::jsonb
      AND jsonb_typeof(${guard}->'max_local_mach')='number'
      AND ${guard}->'max_local_mach'>'0'::jsonb AND ${guard}->'max_local_mach'<'0.999999999999'::jsonb
      AND ${guard}->>'mesh_manifest_sha256' ~ '^[0-9a-f]{64}$'
      AND ${guard}->>'final_u_sha256' ~ '^[0-9a-f]{64}$'
      AND ${guard}->>'final_t_sha256' ~ '^[0-9a-f]{64}$'
      AND ${guard}->>'final_p_sha256' ~ '^[0-9a-f]{64}$'
      AND NOT EXISTS (SELECT FROM inputs WHERE starts_with(path,'openfoam/fast_gas_selector/')
        OR (starts_with(path,'time_directories/') AND NOT starts_with(path,final_dir))
        OR (path LIKE '%/internal.vtu' AND path<>vtk)
        OR (starts_with(path,'openfoam/pressure_initialization/') AND (NOT starts_with(path,prefix)
          OR (right(path,5)='.json' AND path NOT IN (prefix || 'pressure-initialization.json',prefix || ${GAS_TAIL_PASS})))))
      AND NOT EXISTS (SELECT FROM required r JOIN inputs i ON i.path=r.path || '.gz'
        JOIN inputs plain ON plain.path=r.path WHERE r.role='mesh')
  )`;
}

function archivedHoldSql(raw: SQL, pilot: "wake" | "rho" | "gas" | "finite", archiveId?: string): SQL {
  const rho = pilot !== "wake";
  const gas = pilot === "gas";
  const finite = pilot === "finite";
  const guard = finite ? sql`'fast_finite_d_hold_guard'` : gas ? sql`'fast_gas_selector_hold_guard'` :
    rho ? sql`'fast_rho_tail_hold_guard'` : sql`'fast_wake_hold_guard'`;
  const proof = sql`${raw}.evidence_payload->${guard}`;
  const version = rho ? sql`${proof}->'version'` : sql`'1'::jsonb`;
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
          AND ${gas ? sql`owner.envelope#>'{request,solver,fast_gas_selector_version}'=${version}
            AND NOT (owner.envelope#>'{request,solver}' ? 'fast_rho_tail_version')`
            : sql`NOT (owner.envelope#>'{request,solver}' ? 'fast_gas_selector_version')`}
          AND ${finite ? sql`owner.envelope#>'{request,solver,fast_finite_d_version}'='1'::jsonb
            AND owner.envelope#>'{request,speeds}'='[166]'::jsonb AND owner.envelope#>'{request,aoa,angles}'='[0]'::jsonb
            AND owner.envelope#>'{request,mesh,target_y_plus}'='40'::jsonb
            AND owner.envelope#>>'{request,solver,compressible_startup}'='uniform_freestream'
            AND owner.envelope#>'{request,solver,compressible_transonic}'='false'::jsonb
            AND NOT (owner.envelope#>'{request,solver}' ? 'fast_rho_tail_version')`
            : sql`NOT (owner.envelope#>'{request,solver}' ? 'fast_finite_d_version')`}
          AND ${rho ? sql`${gas || finite ? sql`` : sql`owner.envelope#>'{request,solver,fast_rho_tail_version}'=${version}
            AND (${version}='1'::jsonb OR (owner.envelope#>'{request,speeds}'='[90]'::jsonb
              AND owner.envelope#>'{request,mesh,target_y_plus}'='40'::jsonb)) AND`}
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
        AND ${finite ? sql`${version}='1'::jsonb AND ${raw}.aoa_deg=0
          AND NOT (${raw}.evidence_payload ? 'fast_rho_tail_hold_guard') AND ${compactTailSql(raw,proof,true)}`
          : gas ? sql`CASE ${version}
          WHEN '1'::jsonb THEN ${gasProjectionSql(raw,true)}
          WHEN '2'::jsonb THEN ${selectorV2ProjectionSql(raw,proof)}
          ELSE false END` : sql`CASE ${version}
          WHEN '1'::jsonb THEN ${gasProjectionSql(raw,false)}
          WHEN '2'::jsonb THEN ${compactTailSql(raw,proof)}
          ELSE false END`}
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
      ${finite ? sql`` : sql`AND NOT (${raw}.evidence_payload ? 'fast_finite_d_hold_guard')`}
      AND ${proof}=(jsonb_build_object(
        'version',${version},'sample_count',200,'start_iteration',${start},'end_iteration',${raw}.iterations,
        'k_bound_iterations',0,'omega_bound_iterations',0,'pressure_limited_iterations',0,
        'log_sha256',stdout.sha256,'coefficient_sha256',force_file.sha256
        ${gas ? sql`,'selected',${raw}.evidence_payload->${guard}->>'selected','selection_sha256',selection.sha256` : sql``})
        ${gas ? sql`|| CASE WHEN ${version}='2'::jsonb THEN jsonb_build_object(
          'trigger',${proof}->>'trigger','stock_decision_sha256',${proof}->>'stock_decision_sha256',
          'selected_gate_sha256',${proof}->>'selected_gate_sha256') ELSE '{}'::jsonb END` :
          rho ? sql`|| CASE WHEN ${version}=${finite ? sql`'1'::jsonb` : sql`'2'::jsonb`} THEN jsonb_build_object(
            ${finite ? sql`'startup_sha256',${proof}->>'startup_sha256',` : sql``}
            'mesh_manifest_sha256',${proof}->>'mesh_manifest_sha256',
            'final_u_sha256',${proof}->>'final_u_sha256','final_t_sha256',${proof}->>'final_t_sha256',
            'final_p_sha256',${proof}->>'final_p_sha256','max_local_mach',${proof}->'max_local_mach',
            'sonic_cells',0) ELSE '{}'::jsonb END` : sql``})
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
