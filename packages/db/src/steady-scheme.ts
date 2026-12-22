import { CROSSED_WALL_REASON } from "@aerodb/core/polar-fit";
import { sql, type SQL, type SQLWrapper } from "drizzle-orm";
import type { DB } from "./client";

export const STALE_RANS_FIELDS = "rans-stale-terminal-fields" as const;

export type SteadySchemeStatus =
  | "crossed_wall"
  | "stale_fields"
  | "matched"
  | "declared_fallback"
  | "mismatch"
  | "unverified"
  | "not_applicable";

export function steadySchemeExclusion(status: SteadySchemeStatus): string | undefined {
  switch (status) {
    case "matched":
    case "not_applicable":
      return undefined;
    case "crossed_wall":
      return CROSSED_WALL_REASON;
    case "stale_fields":
      return STALE_RANS_FIELDS;
    case "declared_fallback":
      return "rans-declared-first-order-fallback";
    case "mismatch":
      return "rans-momentum-scheme-mismatch";
    default:
      return "rans-unverified-momentum-scheme";
  }
}

// Witnessed complete OpenFOAM dictionaries, including the coupled energy
// entries on rhoSimpleFoam. A changed generator needs an independent witness.
// Do not infer the order from the byte count, a march neighbour or a filename.
const dictionaries = sql`(VALUES
  ('simpleFoam','linearUpwind',1386,'134ada53a61513d991946f7e548e1de8c8bf82e8ec3a14bea0367d39737b145e'),
  ('simpleFoam','upwind',1372,'2f372f6296f60f1ad91e242fac0402af1f5d8ef36b7c235588a262b6d9763cde'),
  ('rhoSimpleFoam','linearUpwind',1666,'167be2b16c6ae8830a357a20a0f4e760b6192f94e516f1fdb99cc23f40fd552c'),
  ('rhoSimpleFoam','upwind',1610,'9e0f41ea07301e17a2d3b29473a31acacda9dd764aa01bb93b36362d8cd59256')
) AS witness(family, momentum, bytes, digest)`;

/** Negative-only identity gate for diagnostic reads that do not require a
 * particular RANS momentum scheme. Never follow a result-level sibling. */
export function crossedWallSql(attempt: string | SQLWrapper): SQL<boolean> {
  return sql<boolean>`EXISTS (SELECT FROM result_wall_holds held WHERE held.id=${attempt}::uuid)`;
}

/** Exact executed attempt. The setup revision may represent another order
 * (e.g. an explicit numerical recovery). Never follow results.current_* or
 * use an initializer's nested fvSchemes. One current archive and one member
 * at this path are enforced by the archive and member unique indexes. */
export function steadySchemeStatusSql(resultAttemptId: string | SQLWrapper): SQL<SteadySchemeStatus> {
  return effectiveSchemeSql(resultAttemptId, true);
}

function effectiveSchemeSql(resultAttemptId: string | SQLWrapper, honorDisclosure: boolean): SQL<SteadySchemeStatus> {
  const solver = sql`scheme_job.solver`;
  return sql<SteadySchemeStatus>`COALESCE((
    SELECT CASE
      -- The forensic dictionary reader proves its own reason even when
      -- the same attempt has an independent permanent publication hold.
      ${honorDisclosure ? sql`WHEN EXISTS (SELECT FROM result_wall_holds wall
        WHERE wall.id=scheme_raw.id) THEN 'crossed_wall'` : sql``}
      WHEN scheme_raw.regime IS DISTINCT FROM 'rans' OR scheme_raw.unsteady
        OR scheme_raw.evidence_payload->>'fidelity' IN ('urans_precalc','urans_full')
        THEN 'not_applicable'
      -- Only the separately proved, attempt-specific endpoint withdrawal is
      -- durable here. A missing historical clock is never a negative finding.
      ${honorDisclosure ? sql`WHEN EXISTS (
        SELECT FROM result_classifications field_review
        WHERE field_review.result_attempt_id=scheme_raw.id AND field_review.state='rejected'
          AND ${STALE_RANS_FIELDS}=ANY(field_review.reasons)
      ) THEN 'stale_fields'` : sql``}
      WHEN ${honorDisclosure ? sql`scheme_raw.first_order_fallback OR scheme_raw.evidence_payload->'first_order_fallback'='true'::jsonb`
        : sql`false`}
        THEN 'declared_fallback'
      -- Pre-contract evidence has no requested momentum order. Density-based
      -- reconstruction and transient schemes have separate physical gates.
      WHEN (scheme_job.has_request IS NOT TRUE AND scheme_raw.solver_runtime_build_id IS NULL)
        OR (${solver})->>'flow_solver_family' IN ('rhoCentralFoam','rhoPimpleFoam')
        THEN 'not_applicable'
      WHEN (${solver})->>'momentum_scheme' IN ('linearUpwind','upwind') THEN (
        SELECT CASE WHEN witness.momentum=(${solver})->>'momentum_scheme' THEN 'matched' ELSE 'mismatch' END
        FROM solver_evidence_archives scheme_ar
        JOIN solver_evidence_blobs scheme_blob ON scheme_blob.id=scheme_ar.blob_id
          AND scheme_blob."verifiedAt" IS NOT NULL AND scheme_blob.backend='gcs' AND scheme_blob.compression='zstd'
          AND scheme_blob.mime_type='application/zstd' AND btrim(scheme_blob.bucket)<>''
          AND scheme_blob.generation ~ '^[1-9][0-9]{0,19}$' AND scheme_blob.byte_size>0
          AND scheme_blob.sha256 ~ '^[0-9a-f]{64}$'
        JOIN solver_evidence_artifact_members scheme_member ON scheme_member.archive_id=scheme_ar.id
          AND scheme_member.member_path='openfoam/system/fvSchemes'
        JOIN solver_evidence_artifacts scheme_dict ON scheme_dict.id=scheme_member.artifact_id
          AND scheme_dict.result_attempt_id=scheme_ar.result_attempt_id AND scheme_dict.result_id=scheme_ar.result_id
          AND scheme_dict.kind='dictionary' AND scheme_dict.role='dictionary'
        JOIN ${dictionaries} ON witness.family=(${solver})->>'flow_solver_family'
          AND witness.digest=scheme_dict.sha256 AND witness.bytes=scheme_dict.byte_size
        WHERE scheme_ar.result_attempt_id=scheme_raw.id AND scheme_ar.result_id=scheme_raw.result_id
          AND scheme_ar.state='current' AND scheme_dict.sim_job_id=scheme_job.id
          AND scheme_dict.airfoil_id=scheme_raw.airfoil_id AND scheme_dict.aoa_deg=scheme_raw.aoa_deg
          AND scheme_job.engine_job_id=scheme_raw.engine_job_id AND scheme_job.airfoil_id=scheme_raw.airfoil_id
          AND scheme_dict.engine_job_id=scheme_raw.engine_job_id
          AND scheme_dict.engine_case_slug=scheme_raw.engine_case_slug
          AND scheme_dict.solver_implementation_id=scheme_raw.solver_implementation_id
          AND scheme_dict.solver_runtime_build_id=scheme_raw.solver_runtime_build_id
          AND scheme_dict.method_key=scheme_raw.method_key AND scheme_raw.method_key='openfoam.rans'
      )
    END
    FROM result_attempts scheme_raw
    -- Read only this execution. Materialize its small solver object once
    -- instead of inflating the whole request at each comparison.
    LEFT JOIN LATERAL (
      SELECT job.id, job.engine_job_id, job.airfoil_id, job.request_payload ? 'engineRequest' AS has_request,
        job.request_payload#>'{engineRequest,solver}' AS solver
      FROM sim_jobs job WHERE job.id=scheme_raw.sim_job_id OFFSET 0
    ) scheme_job ON true
    WHERE scheme_raw.id=${resultAttemptId}::uuid
  ),'unverified')`;
}

export type ReviewedMomentumAttempt = {
  resultAttemptId: string;
  resultId: string;
  simJobId: string;
  evidenceSignature: string;
  unitId: string;
  archiveId: string;
  blobId: string;
  dictionaryId: string;
  dictionarySha256: string;
};


// Negative authority is stricter than a hold. Access is by exact archive,
// blob and artifact keys, never by role, parent job or matching bytes alone.
// Reprove the order independently of whether the fallback was disclosed.
export async function readReviewedSteadyArchive(
  db: DB, entry: ReviewedMomentumAttempt, lock: boolean, expected: "matched" | "mismatch",
) {
  const [proof] = await db.execute(sql`SELECT
      j.request_payload#>>'{engineRequest,solver,flow_solver_family}' AS family,
      a.first_order_fallback AS declared, b.sha256 AS archive_sha256,
      b.generation, b.byte_size AS archive_bytes, b.crc32c,
      build.build_id, build.application_source_sha256, build.source_revision,
      m.sha256 AS manifest_sha256, m.byte_size AS manifest_bytes
    FROM result_attempts a
    JOIN sim_jobs j ON j.id=a.sim_job_id
    JOIN solver_runtime_builds build ON build.id=a.solver_runtime_build_id
    JOIN solver_evidence_archives ar ON ar.result_attempt_id=a.id AND ar.result_id=a.result_id
      AND ar.id=${entry.archiveId}::uuid AND ar.state='current'
    JOIN solver_evidence_blobs b ON b.id=ar.blob_id AND b.id=${entry.blobId}::uuid
    JOIN solver_evidence_artifacts bundle ON bundle.id=ar.source_artifact_id
      AND bundle.result_attempt_id=a.id AND bundle.result_id=a.result_id AND bundle.kind='engine_bundle'
      AND bundle.engine_job_id=a.engine_job_id AND bundle.engine_case_slug=a.engine_case_slug
      AND bundle.sim_job_id=a.sim_job_id AND bundle.sha256=b.sha256 AND bundle.byte_size=b.byte_size
    JOIN solver_evidence_artifact_members member ON member.archive_id=ar.id
      AND member.member_path='openfoam/system/fvSchemes' AND member.artifact_id=${entry.dictionaryId}::uuid
    JOIN solver_evidence_artifacts d ON d.id=member.artifact_id AND d.sha256=${entry.dictionarySha256}
    JOIN solver_evidence_artifact_members manifest ON manifest.archive_id=ar.id AND manifest.member_path='evidence_manifest.json'
    JOIN solver_evidence_artifacts m ON m.id=manifest.artifact_id AND m.result_attempt_id=a.id
      AND m.result_id=a.result_id AND m.sim_job_id=a.sim_job_id AND m.engine_case_slug=a.engine_case_slug
      AND m.engine_job_id=a.engine_job_id AND m.kind='manifest' AND m.byte_size>0 AND m.sha256 ~ '^[0-9a-f]{64}$'
    WHERE a.id=${entry.resultAttemptId}::uuid AND a.result_id=${entry.resultId}::uuid
      AND j.id=${entry.simJobId}::uuid AND j.request_payload#>>'{engineRequest,solver,momentum_scheme}'='linearUpwind'
      AND b.crc32c ~ '^[A-Za-z0-9+/]{6}==$'
      AND ${effectiveSchemeSql(sql`a.id`, false)}=${expected}
      AND (a.evidence_payload->'first_order_fallback' IS NULL OR
        a.evidence_payload->'first_order_fallback'=to_jsonb(a.first_order_fallback))
    ${lock ? sql`FOR SHARE OF build,ar,b,bundle,member,d,manifest,m` : sql``}`);
  return proof ?? null;
}

export async function inspectArchivedMomentumMismatch(
  db: DB, entry: ReviewedMomentumAttempt, lock: boolean,
) {
  const proof = await readReviewedSteadyArchive(db, entry, lock, "mismatch");
  if (!proof) return null;
  return {
    family: String(proof.family), requested: "linearUpwind" as const, effective: "upwind" as const,
    declared: proof.declared === true, archiveSha256: String(proof.archive_sha256),
    archiveBytes: Number(proof.archive_bytes), generation: String(proof.generation), crc32c: String(proof.crc32c),
    manifestSha256: String(proof.manifest_sha256), manifestBytes: Number(proof.manifest_bytes),
    buildId: String(proof.build_id), applicationSourceSha256: proof.application_source_sha256 == null ? null : String(proof.application_source_sha256),
    reason: steadySchemeExclusion(proof.declared ? "declared_fallback" : "mismatch")!,
  };
}

export function requestedOrderEligibleSql(resultAttemptId: string | SQLWrapper): SQL<boolean> {
  return sql<boolean>`(${steadySchemeStatusSql(resultAttemptId)} IN ('matched','not_applicable'))`;
}

/** A corrected immutable fit keeps every member. A stale fit cannot be used
 * for display, acquisition, donor credit or replay until the affected member
 * is expressly excluded from the direct observations, histories and output.
 * Probe only this model's indexed membership (at most 256 source attempts).
 * The request and response are inspected only on an affected member. */
export function requestedOrderModelSql(alias = "model"): SQL<boolean> {
  const model = sql.identifier(alias);
  return sql<boolean>`NOT EXISTS (
    SELECT FROM progressive_polar_model_evidence scheme_input
    WHERE scheme_input.model_id=${model}.id
    AND CASE ${steadySchemeStatusSql(sql`scheme_input.result_attempt_id`)}
      WHEN 'matched' THEN false
      WHEN 'not_applicable' THEN false
      ELSE (
        (SELECT count(*)=1 AND bool_and(observation->'eligible'='false'::jsonb
            AND observation->'coefficients'='null'::jsonb AND observation->'standard_error'='null'::jsonb
            AND observation->>'exclusion_reason' IN ('rans-declared-first-order-fallback',
              'rans-momentum-scheme-mismatch','rans-unverified-momentum-scheme','ambiguous-rans-force-generation',
              ${STALE_RANS_FIELDS},${CROSSED_WALL_REASON}))
          FROM jsonb_array_elements(${model}.request->'observations') observation
          WHERE observation->>'attempt_id'=scheme_input.result_attempt_id::text) IS NOT TRUE
        OR EXISTS (SELECT FROM jsonb_array_elements(${model}.request->'histories') history
          WHERE history#>>'{observation,attempt_id}'=scheme_input.result_attempt_id::text)
        OR EXISTS (SELECT FROM jsonb_array_elements(${model}.response#>'{estimate,contributors}') contribution
          WHERE contribution->>'attempt_id'=scheme_input.result_attempt_id::text)
      )
    END
  )`;
}
