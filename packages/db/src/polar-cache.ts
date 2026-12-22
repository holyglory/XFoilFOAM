import {
  buildPolarFit,
  canonicalAoa,
  classifyPolarEvidence,
  hasCertifiedSelectedArchiveInterpretation,
  type FrameTrackEvidence,
  mirrorClassifiedEvidence,
  type RansHoldCertificateEvidence,
  type SelectedArchiveInterpretationEvidence,
  type SteadyHistoryEvidence,
  type UransCycleCertificateEvidence,
  POLAR_CLASSIFIER_VERSION,
  POLAR_FIT_VERSION,
  type PolarEvidenceClassification,
  type PolarEvidencePoint,
  type Point,
} from "@aerodb/core";
import { and, eq, inArray, isNotNull, or, sql, type SQL } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { createHash } from "node:crypto";

import { requestedOrderEligibleSql, STALE_RANS_FIELDS, steadySchemeExclusion, steadySchemeStatusSql, type SteadySchemeStatus } from "./steady-scheme";
import type { DB } from "./client";
import { attemptEvidenceHasForceHistorySql } from "./attempt-evidence-consumers";
import {
  progressiveParentRevisionIds,
  supersedeProgressivePriorEvidence,
} from "./progressive-cfd-numerical-recovery";
import { activeReviewVerdicts } from "./review-verdicts";
import { solverGeometryCompatibility } from "./solver-evidence-geometry";
import {
  airfoils,
  polarCompatibilityFitSets,
  polarFitPoints,
  polarFitSets,
  resultCanonicalSelections,
  resultAttempts,
  resultClassifications,
  resultInterpretations,
  resultMedia,
  results,
  simulationPresetRevisions,
  solverEvidenceArchives,
  solverEvidenceBlobs,
} from "./schema";
import {
  ensureRevisionMethodCompatibilityHash,
  POLAR_COMPATIBILITY_VERSION,
  refreshPolarCompatibilityCache,
  resolveRevisionMethodCompatibilityHash,
} from "./polar-compatibility-cache";
import { resolveSolverIncidentsForAcceptedResultsInTransaction } from "./solver-incidents";
export * from "./polar-compatibility-cache";

type EvidenceWithDbIds = PolarEvidencePoint & {
  resultId?: string | null;
  resultAttemptId?: string | null;
  currentGenerationAttemptId?: string | null;
  simJobId?: string | null;
  engineJobId?: string | null;
  updatedAt?: Date | null;
};

// These aliases make the result-level read model prove the entire selection
// chain in one query: result -> current selection -> interpretation -> current
// archive.  The raw attempt remains the immutable provenance source for every
// other field; only certified archive-reduced coefficients may override its
// display summary.
const currentResultInterpretation = alias(
  resultInterpretations,
  "current_result_interpretation",
);
const currentResultCanonicalSelection = alias(
  resultCanonicalSelections,
  "current_result_canonical_selection",
);
const currentInterpretationArchive = alias(
  solverEvidenceArchives,
  "current_interpretation_archive",
);
const currentInterpretationBlob = alias(
  solverEvidenceBlobs,
  "current_interpretation_blob",
);

export interface PolarCacheRefreshResult {
  airfoilId: string;
  simulationPresetRevisionId: string;
  needsUransAoas: number[];
  hardRejectedAoas: number[];
  lowAoaFailure: boolean;
  fitSetId: string | null;
  fitStatus: string;
}

/** Deterministic transaction-observation hooks used only by DB regressions. */
export interface PolarCacheRefreshHooks {
  /** Runs under the revision advisory lock, before any evidence snapshot is
   * loaded. Writers use this to CAS-promote one exact attempt and rebuild the
   * classifications/fit in the same commit as that pointer transition. */
  beforeEvidenceLoad?: (tx: DB) => Promise<void>;
  /** Runs after immutable attempt evidence has been classified, while the
   * revision advisory lock is still held, and before canonical result
   * evidence is loaded. Exact-generation writers use it to CAS-select an
   * eligible attempt so result classification and fit see that pointer in
   * the same transaction. */
  afterAttemptClassifications?: (tx: DB) => Promise<void>;
  afterFitPointsDeleted?: () => Promise<void>;
}

/** Attempt force history is immutable evidence inside the exact attempt
 * payload. Accept both engine snake_case and normalized camelCase envelopes,
 * but fail closed on placeholders, JSON null, or empty coefficient arrays. */
function hasAttemptForceHistory(
  payload: SQL,
  attempt: SQL,
  projection: SQL,
): SQL<boolean> {
  return attemptEvidenceHasForceHistorySql(payload, attempt, projection);
}

/** Project only the force-file ambiguity bit from the immutable attempt
 * payload. History arrays may be shortened into attempt projections, but the
 * artifact paths remain in the compact payload; the aggregate read never
 * returns the artifact list. Keep this SQL shape in parity with the pure core
 * helper, including both artifact key dialects and both engine filenames. */
function hasAmbiguousRansForceGenerationSql(payload: SQL): SQL<boolean> {
  const snakeArtifacts = sql`${payload}->'evidence_artifacts'`;
  const camelArtifacts = sql`${payload}->'evidenceArtifacts'`;
  return sql<boolean>`EXISTS (
    WITH artifact_arrays AS (
      SELECT ${snakeArtifacts} AS artifacts
      WHERE jsonb_typeof(${snakeArtifacts}) = 'array'
      UNION ALL
      SELECT ${camelArtifacts} AS artifacts
      WHERE jsonb_typeof(${camelArtifacts}) = 'array'
    ), force_paths AS (
      SELECT
        COALESCE(btrim(matches[1], '/'), '') AS case_key,
        matches[2] AS start_text,
        CASE
          WHEN length(matches[2]) <= 64
            AND (
              matches[7] IS NULL
              OR (
                length(matches[7]) <= 4
                AND (
                  CASE WHEN length(matches[7]) <= 4
                    THEN matches[7]::integer ELSE 9999 END
              ) BETWEEN -230 AND 230
              )
            )
          THEN matches[2]::double precision
        END AS start_value,
        matches[9] AS dialect,
        matches[11] AS generation_text,
        CASE WHEN matches[11] IS NULL THEN NULL
          ELSE COALESCE(NULLIF(ltrim(matches[11], '0'), ''), '0')
        END AS generation_key,
        matches[11] IS NOT NULL AS numbered
      FROM artifact_arrays
      CROSS JOIN LATERAL jsonb_array_elements(artifact_arrays.artifacts) artifact
      CROSS JOIN LATERAL regexp_match(
        CASE
          WHEN length(COALESCE(artifact->>'path', '')) <= 4096
            AND COALESCE(artifact->>'path', '') NOT LIKE '/%'
            AND COALESCE(artifact->>'path', '') NOT LIKE '%//%'
          THEN artifact->>'path'
        END,
        '^(.*[/])?postProcessing/forceCoeffs1/((([0-9]+)([.][0-9]*)?|[.][0-9]+)([eE]([+-]?[0-9]+))?)/((coefficient|forceCoeffs)(_([0-9]+))?[.]dat)$'
      ) matches
      WHERE jsonb_typeof(artifact) = 'object'
        AND (artifact->>'kind' = 'force_coefficients'
          OR artifact->>'role' = 'force_coefficients')
        AND length(matches[8]) <= 128
    ), finite_force_paths AS (
      SELECT *
      FROM force_paths
      WHERE start_value IS NOT NULL
        AND start_value >= 0
        AND start_value < 'Infinity'::double precision
    ), latest AS (
      SELECT case_key, max(start_value) AS start_value
      FROM finite_force_paths
      GROUP BY case_key
      HAVING count(*) > 1
    )
    SELECT 1
    FROM finite_force_paths candidate
    JOIN latest
      ON latest.case_key = candidate.case_key
     AND latest.start_value = candidate.start_value
    GROUP BY candidate.case_key
    HAVING min(candidate.start_text) <> max(candidate.start_text)
       OR min(candidate.dialect) <> max(candidate.dialect)
       OR bool_or(candidate.numbered) <> bool_and(candidate.numbered)
       -- Repeated artifacts are harmless. Different spellings of the same
       -- numbered generation collapse to fewer distinct numeric keys.
       OR count(DISTINCT candidate.generation_text) > count(DISTINCT candidate.generation_key)
    LIMIT 1
  )`;
}

function toEvidence(row: {
  id?: string | null;
  attemptId?: string | null;
  currentGenerationAttemptId?: string | null;
  aoaDeg: number;
  cl: number | null;
  cd: number | null;
  cm: number | null;
  clCd: number | null;
  status: string;
  source: string;
  regime: "rans" | "urans" | null;
  converged: boolean;
  stalled: boolean;
  unsteady?: boolean | null;
  error: string | null;
  failureDisposition?: string | null;
  finalResidual: number | null;
  iterations: number | null;
  firstOrderFallback: boolean | null;
  steadySchemeStatus: SteadySchemeStatus | null;
  validForPolar?: boolean | null;
  sourceGeometryCompatible?: boolean;
  ambiguousRansForceGeneration?: boolean | null;
  meshRecoveryVersion?: unknown;
  hasForceHistory?: boolean | null;
  hasVideo?: boolean | null;
  frameTrack?: unknown;
  uransCycleCertificate?: unknown;
  uransCycleCertificatePresent?: boolean;
  noSheddingCertificate?: unknown;
  noSheddingCertificatePresent?: boolean;
  aperiodicMeanCertificate?: unknown;
  aperiodicMeanCertificatePresent?: boolean;
  ransHoldCertificate?: unknown;
  ransHoldCertificatePresent?: boolean;
  selectedArchiveInterpretationCurrent?: boolean;
  selectedArchiveInterpretationId?: string | null;
  selectedArchiveInterpretationSource?: string | null;
  selectedArchiveInterpretationState?: string | null;
  selectedArchiveInterpretationRegime?: string | null;
  selectedArchiveInterpretationSourceArchiveId?: string | null;
  selectedArchiveInterpretationInputEvidenceSignature?: string | null;
  fidelity?: string | null;
  steadyHistory?: unknown;
  qualityWarnings?: string[] | null;
  simJobId?: string | null;
  engineJobId?: string | null;
  updatedAt?: Date | null;
}): EvidenceWithDbIds {
  return {
    id: row.id ?? null,
    resultId: row.id ?? null,
    attemptId: row.attemptId ?? null,
    resultAttemptId: row.attemptId ?? null,
    currentGenerationAttemptId: row.currentGenerationAttemptId ?? null,
    a: row.aoaDeg,
    cl: row.cl,
    cd: row.cd,
    cm: row.cm,
    ld: row.clCd,
    status: row.status,
    source: row.source,
    regime: row.regime,
    converged: row.converged,
    stalled: row.stalled,
    unsteady: row.unsteady ?? false,
    error: row.error,
    failureDisposition:
      row.failureDisposition === "none" ||
      row.failureDisposition === "hard_solver" ||
      row.failureDisposition === "deterministic_mesh" ||
      row.failureDisposition === "material_domain" ||
      row.failureDisposition === "infrastructure"
        ? row.failureDisposition
        : null,
    finalResidual: row.finalResidual,
    iterations: row.iterations,
    firstOrderFallback: row.firstOrderFallback,
    steadySchemeExclusion: row.steadySchemeStatus ? steadySchemeExclusion(row.steadySchemeStatus) : undefined,
    validForPolar: row.validForPolar,
    sourceGeometryCompatible: row.sourceGeometryCompatible,
    ambiguousRansForceGeneration: row.ambiguousRansForceGeneration ?? false,
    hasForceHistory: row.hasForceHistory ?? false,
    hasVideo: row.hasVideo ?? false,
    // Raw jsonb passthrough: null/undefined = legacy pre-contract evidence →
    // the classifier's frame-track gate is not applied (no mass-reject).
    frameTrack: (row.frameTrack ?? null) as FrameTrackEvidence | null,
    // Preserve an absent legacy key separately from an explicit JSON null:
    // the former is historical evidence, while the latter is a current
    // shedding producer that failed to ship a required certificate.
    uransCycleCertificate: row.uransCycleCertificatePresent
      ? (row.uransCycleCertificate as UransCycleCertificateEvidence | null)
      : undefined,
    noSheddingCertificate: row.noSheddingCertificatePresent
      ? row.noSheddingCertificate
      : undefined,
    aperiodicMeanCertificate: row.aperiodicMeanCertificatePresent
      ? row.aperiodicMeanCertificate
      : undefined,
    // RANS hold proof uses the same three-way distinction: absent is legacy;
    // explicit JSON null is a current engine's deliberate lack of proof and
    // must route the point to targeted URANS rather than look historical.
    ransHoldCertificate: row.ransHoldCertificatePresent
      ? (row.ransHoldCertificate as RansHoldCertificateEvidence | null)
      : undefined,
    // The SQL projection sets this only when the current selection, result,
    // exact current attempt, accepted archive interpretation, and current
    // archive all agree.  Preserve the proof object rather than a boolean so
    // core repeats its structural fail-closed validation before it can waive
    // stale engine-side URANS metadata gates.
    selectedArchiveInterpretation: row.selectedArchiveInterpretationCurrent
      ? ({
          id: row.selectedArchiveInterpretationId,
          source: row.selectedArchiveInterpretationSource,
          state: row.selectedArchiveInterpretationState,
          regime: row.selectedArchiveInterpretationRegime,
          sourceArchiveId: row.selectedArchiveInterpretationSourceArchiveId,
          inputEvidenceSignature:
            row.selectedArchiveInterpretationInputEvidenceSignature,
        } satisfies SelectedArchiveInterpretationEvidence)
      : null,
    // Fidelity ladder (v4): tier string drives the fidelity-aware period bar;
    // steady_history.mean_stable === true accepts oscillating-steady rows.
    fidelity: row.fidelity ?? null,
    steadyHistory: (row.steadyHistory ?? null) as SteadyHistoryEvidence | null,
    qualityWarnings: row.qualityWarnings ?? null,
    simJobId: row.simJobId ?? null,
    engineJobId: row.engineJobId ?? null,
    updatedAt: row.updatedAt ?? null,
  };
}

async function sourceAwareEvidence(
  db: DB,
  airfoilId: string,
  points: readonly Point[],
  rows: Parameters<typeof toEvidence>[0][],
): Promise<EvidenceWithDbIds[]> {
  const attempts = rows.flatMap((row) => {
    const attemptId = row.attemptId ?? row.currentGenerationAttemptId;
    return attemptId
      ? [
          {
            attemptId,
            source: row.source,
            meshRecoveryVersion: row.meshRecoveryVersion,
          },
        ]
      : [];
  });
  const compatibility = await solverGeometryCompatibility(
    db,
    airfoilId,
    points,
    attempts,
  );
  return rows.map((row) =>
    toEvidence({
      ...row,
      sourceGeometryCompatible:
        row.source !== "solved" ||
        compatibility.get(
          row.attemptId ?? row.currentGenerationAttemptId ?? "",
        ) === true,
    }),
  );
}

async function loadResultEvidence(
  db: DB,
  airfoilId: string,
  simulationPresetRevisionId: string,
  points: readonly Point[],
): Promise<EvidenceWithDbIds[]> {
  const currentAttemptForce = hasAttemptForceHistory(
    sql.raw('"current_attempt"."evidence_payload"'),
    sql.raw('"current_attempt"'),
    sql`current_attempt_projection.projection`,
  );
  const currentAttemptAmbiguousForcePayload =
    hasAmbiguousRansForceGenerationSql(
      sql.raw('"result_attempts"."evidence_payload"'),
    );
  // A selected archive interpretation is usable only when all ownership
  // links agree *and* its archive is still the current generation for this
  // exact attempt.  If any link changes (including archive supersession), the
  // result falls back to raw attempt evidence until a new reduction is staged
  // and explicitly selected.
  const selectedArchiveProjection = sql<boolean>`(
    ${currentResultInterpretation.id} IS NOT NULL
    AND ${currentResultInterpretation.state} = 'accepted'
    AND ${currentResultInterpretation.source} = 'archive_backfill'
    AND ${currentResultInterpretation.regime} IN ('periodic', 'steady_equivalent')
    AND ${currentResultInterpretation.sourceArchiveId} IS NOT NULL
    AND ${currentResultCanonicalSelection.id} IS NOT NULL
    AND ${currentResultCanonicalSelection.resultInterpretationId} = ${currentResultInterpretation.id}
    AND ${currentInterpretationArchive.id} IS NOT NULL
    AND ${currentInterpretationArchive.state} = 'current'
    AND ${currentInterpretationBlob.id} IS NOT NULL
    AND ${currentInterpretationBlob.backend} = 'gcs'
    AND ${currentInterpretationBlob.compression} = 'zstd'
    AND ${currentInterpretationBlob.mimeType} = 'application/zstd'
    AND btrim(COALESCE(${currentInterpretationBlob.bucket}, '')) <> ''
    AND ${currentInterpretationBlob.generation} ~ '^[1-9][0-9]{0,19}$'
    AND ${currentInterpretationBlob.verifiedAt} IS NOT NULL
  )`;
  const rows = await db
    .select({
      id: results.id,
      currentGenerationAttemptId: results.currentResultAttemptId,
      meshRecoveryVersion: sql<unknown>`${resultAttempts.evidencePayload}->'mesh_recovery_version'`,
      selectedArchiveInterpretationCurrent: selectedArchiveProjection,
      selectedArchiveInterpretationId: currentResultInterpretation.id,
      selectedArchiveInterpretationSource: currentResultInterpretation.source,
      selectedArchiveInterpretationState: currentResultInterpretation.state,
      selectedArchiveInterpretationRegime: currentResultInterpretation.regime,
      selectedArchiveInterpretationSourceArchiveId:
        currentResultInterpretation.sourceArchiveId,
      selectedArchiveInterpretationInputEvidenceSignature:
        currentResultInterpretation.inputEvidenceSignature,
      // The canonical results row is a mutable projection. Under an explicit
      // current-attempt pointer every classifier input and provenance value
      // comes from that immutable attempt, never from a mixed generation.
      // AoA remains the canonical cell key when the pointer is absent, but no
      // solver evidence is read from the mutable result projection.  A null
      // pointer is explicitly unavailable/repairable (DecisionHistory 0053),
      // so the synthetic pending/null shape below fails classification closed.
      aoaDeg: sql<number>`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.aoaDeg} ELSE ${results.aoaDeg} END`,
      cl: sql<number | null>`CASE
        WHEN ${selectedArchiveProjection} THEN ${currentResultInterpretation.cl}
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.cl}
        ELSE NULL
      END`,
      cd: sql<number | null>`CASE
        WHEN ${selectedArchiveProjection} THEN ${currentResultInterpretation.cd}
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.cd}
        ELSE NULL
      END`,
      cm: sql<number | null>`CASE
        WHEN ${selectedArchiveProjection} THEN ${currentResultInterpretation.cm}
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.cm}
        ELSE NULL
      END`,
      clCd: sql<number | null>`CASE
        WHEN ${selectedArchiveProjection} THEN ${currentResultInterpretation.clCd}
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.clCd}
        ELSE NULL
      END`,
      status: sql<string>`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.status} ELSE 'pending' END`,
      source: sql<string>`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.source} ELSE 'queued' END`,
      regime: sql<
        "rans" | "urans" | null
      >`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.regime} ELSE NULL END`,
      converged: sql<boolean>`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.converged} ELSE FALSE END`,
      stalled: sql<boolean>`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.stalled} ELSE FALSE END`,
      unsteady: sql<boolean>`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.unsteady} ELSE FALSE END`,
      error: sql<
        string | null
      >`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.error} ELSE NULL END`,
      failureDisposition: sql<string | null>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.evidencePayload} ->> 'failure_disposition'
        ELSE NULL
      END`,
      finalResidual: sql<
        number | null
      >`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.finalResidual} ELSE NULL END`,
      iterations: sql<
        number | null
      >`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.iterations} ELSE NULL END`,
      steadySchemeStatus: sql<SteadySchemeStatus | null>`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL
        THEN ${steadySchemeStatusSql(results.currentResultAttemptId)} END`,
      firstOrderFallback: sql<
        boolean | null
      >`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.firstOrderFallback} ELSE NULL END`,
      validForPolar: sql<
        boolean | null
      >`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.validForPolar} ELSE NULL END`,
      ambiguousRansForceGeneration: sql<boolean>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL
          AND ${resultAttempts.regime} = 'rans'
          AND COALESCE(${resultAttempts.evidencePayload}->>'fidelity', 'rans')
            NOT IN ('urans_precalc', 'urans_full')
        THEN ${currentAttemptAmbiguousForcePayload}
        ELSE FALSE
      END`,
      simJobId: sql<
        string | null
      >`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.simJobId} ELSE NULL END`,
      updatedAt: sql<Date | null>`CASE WHEN ${results.currentResultAttemptId} IS NOT NULL THEN COALESCE(${resultAttempts.solvedAt}, ${resultAttempts.createdAt}) ELSE NULL END`,
      // A current attempt pointer is an evidence-generation fence. Once set,
      // result-level classification reads force/video from that exact attempt
      // only; artifacts from an older solve of the same canonical result must
      // not make the replacement look complete. Pointer-less rows fail closed;
      // unscoped legacy artifacts remain historical/admin evidence only.
      hasForceHistory: sql<boolean>`CASE
        -- An accepted archive interpretation can only be selected after the
        -- reducer authenticated its exact raw force history.  This is real
        -- archive evidence, not a synthetic browser-side substitute.
        WHEN ${selectedArchiveProjection} THEN TRUE
        WHEN "results"."current_result_attempt_id" IS NOT NULL THEN EXISTS (
          SELECT 1
          FROM ${resultAttempts} current_attempt
          LEFT JOIN attempt_evidence_history_projections current_attempt_projection
            ON current_attempt_projection.result_attempt_id=current_attempt.id
              AND current_attempt_projection.archive_id=current_attempt.evidence_archive_id
          WHERE current_attempt.id = "results"."current_result_attempt_id"
            AND current_attempt.result_id = "results"."id"
            AND ${currentAttemptForce}
        )
        ELSE FALSE
      END`,
      hasVideo: sql<boolean>`CASE
        WHEN "results"."current_result_attempt_id" IS NOT NULL THEN EXISTS (
          SELECT 1 FROM ${resultMedia} media
          WHERE media.result_id = "results"."id"
            AND media.result_attempt_id = "results"."current_result_attempt_id"
            -- Operator diagnostic renders never satisfy solver acceptance.
            AND media.render_profile_key NOT LIKE 'attempt-media:%'
            AND media.kind = 'video'
            AND media.role = 'instantaneous'
            AND media.mime_type LIKE 'video/%'
            AND media.sha256 ~ '^[0-9a-fA-F]{64}$'
            AND media.byte_size > 0
            AND length(trim(media.storage_key)) > 0
        )
        ELSE FALSE
      END`,
      frameTrack: sql<unknown>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN COALESCE(
          NULLIF(${resultAttempts.evidencePayload} -> 'frame_track', 'null'::jsonb),
          ${resultAttempts.evidencePayload} -> 'frameTrack'
        )
        ELSE NULL
      END`,
      uransCycleCertificatePresent: sql<boolean>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN (
          ${resultAttempts.evidencePayload} ? 'urans_cycle_certificate'
          OR ${resultAttempts.evidencePayload} ? 'uransCycleCertificate'
        )
        ELSE FALSE
      END`,
      uransCycleCertificate: sql<unknown>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN COALESCE(
          ${resultAttempts.evidencePayload} -> 'urans_cycle_certificate',
          ${resultAttempts.evidencePayload} -> 'uransCycleCertificate'
        )
        ELSE NULL
      END`,
      noSheddingCertificatePresent: sql<boolean>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN (
          ${resultAttempts.evidencePayload} ? 'no_shedding_certificate'
          OR ${resultAttempts.evidencePayload} ? 'noSheddingCertificate'
        )
        ELSE FALSE
      END`,
      noSheddingCertificate: sql<unknown>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN COALESCE(
          ${resultAttempts.evidencePayload} -> 'no_shedding_certificate',
          ${resultAttempts.evidencePayload} -> 'noSheddingCertificate'
        )
        ELSE NULL
      END`,
      aperiodicMeanCertificatePresent: sql<boolean>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN (
          ${resultAttempts.evidencePayload} ? 'aperiodic_mean_certificate'
          OR ${resultAttempts.evidencePayload} ? 'aperiodicMeanCertificate'
        )
        ELSE FALSE
      END`,
      aperiodicMeanCertificate: sql<unknown>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN COALESCE(
          ${resultAttempts.evidencePayload} -> 'aperiodic_mean_certificate',
          ${resultAttempts.evidencePayload} -> 'aperiodicMeanCertificate'
        )
        ELSE NULL
      END`,
      ransHoldCertificatePresent: sql<boolean>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN (
          ${resultAttempts.evidencePayload} ? 'rans_hold_certificate'
          OR ${resultAttempts.evidencePayload} ? 'ransHoldCertificate'
        )
        ELSE FALSE
      END`,
      ransHoldCertificate: sql<unknown>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN COALESCE(
          ${resultAttempts.evidencePayload} -> 'rans_hold_certificate',
          ${resultAttempts.evidencePayload} -> 'ransHoldCertificate'
        )
        ELSE NULL
      END`,
      fidelity: sql<string | null>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.evidencePayload} ->> 'fidelity'
        ELSE NULL
      END`,
      steadyHistory: sql<unknown>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN COALESCE(
          NULLIF(${resultAttempts.evidencePayload} -> 'steady_history', 'null'::jsonb),
          ${resultAttempts.evidencePayload} -> 'steadyHistory'
        )
        ELSE NULL
      END`,
      qualityWarnings: sql<string[] | null>`CASE
        WHEN ${results.currentResultAttemptId} IS NOT NULL THEN ${resultAttempts.qualityWarnings}
        ELSE NULL
      END`,
    })
    .from(results)
    .leftJoin(
      resultAttempts,
      and(
        eq(resultAttempts.id, results.currentResultAttemptId),
        eq(resultAttempts.resultId, results.id),
      ),
    )
    .leftJoin(
      currentResultInterpretation,
      and(
        eq(
          currentResultInterpretation.id,
          results.currentResultInterpretationId,
        ),
        eq(currentResultInterpretation.resultId, results.id),
        eq(
          currentResultInterpretation.resultAttemptId,
          results.currentResultAttemptId,
        ),
      ),
    )
    .leftJoin(
      currentResultCanonicalSelection,
      and(
        eq(
          currentResultCanonicalSelection.id,
          results.currentCanonicalSelectionId,
        ),
        eq(currentResultCanonicalSelection.resultId, results.id),
        eq(
          currentResultCanonicalSelection.resultAttemptId,
          results.currentResultAttemptId,
        ),
      ),
    )
    .leftJoin(
      currentInterpretationArchive,
      and(
        eq(
          currentInterpretationArchive.id,
          currentResultInterpretation.sourceArchiveId,
        ),
        eq(currentInterpretationArchive.resultId, results.id),
        eq(
          currentInterpretationArchive.resultAttemptId,
          results.currentResultAttemptId,
        ),
        eq(currentInterpretationArchive.state, "current"),
      ),
    )
    .leftJoin(
      currentInterpretationBlob,
      eq(currentInterpretationBlob.id, currentInterpretationArchive.blobId),
    )
    .where(
      and(
        eq(results.airfoilId, airfoilId),
        eq(results.simulationPresetRevisionId, simulationPresetRevisionId),
      ),
    );
  return sourceAwareEvidence(db, airfoilId, points, rows);
}

async function loadAttemptEvidence(
  db: DB,
  airfoilId: string,
  simulationPresetRevisionId: string,
  points: readonly Point[],
  simJobId?: string,
  rowLimit?: number,
): Promise<EvidenceWithDbIds[]> {
  const exactAttemptForce = hasAttemptForceHistory(
    sql.raw('"result_attempts"."evidence_payload"'),
    sql.raw('"result_attempts"'),
    sql`attempt_history_projection.projection`,
  );
  const ambiguousAttemptForcePayload = hasAmbiguousRansForceGenerationSql(
    sql.raw('"result_attempts"."evidence_payload"'),
  );
  const query = db
    .select({
      id: resultAttempts.resultId,
      attemptId: resultAttempts.id,
      meshRecoveryVersion: sql<unknown>`${resultAttempts.evidencePayload}->'mesh_recovery_version'`,
      aoaDeg: resultAttempts.aoaDeg,
      cl: resultAttempts.cl,
      cd: resultAttempts.cd,
      cm: resultAttempts.cm,
      clCd: resultAttempts.clCd,
      status: resultAttempts.status,
      source: resultAttempts.source,
      regime: resultAttempts.regime,
      converged: resultAttempts.converged,
      stalled: resultAttempts.stalled,
      unsteady: resultAttempts.unsteady,
      error: resultAttempts.error,
      failureDisposition: sql<
        string | null
      >`${resultAttempts.evidencePayload} ->> 'failure_disposition'`,
      finalResidual: resultAttempts.finalResidual,
      iterations: resultAttempts.iterations,
      firstOrderFallback: resultAttempts.firstOrderFallback,
      steadySchemeStatus: steadySchemeStatusSql(resultAttempts.id),
      validForPolar: resultAttempts.validForPolar,
      ambiguousRansForceGeneration: sql<boolean>`CASE
        WHEN ${resultAttempts.regime} = 'rans'
          AND COALESCE(${resultAttempts.evidencePayload}->>'fidelity', 'rans')
            NOT IN ('urans_precalc', 'urans_full')
        THEN ${ambiguousAttemptForcePayload}
        ELSE FALSE
      END`,
      simJobId: resultAttempts.simJobId,
      engineJobId: resultAttempts.engineJobId,
      updatedAt: sql<Date>`COALESCE(${resultAttempts.solvedAt}, ${resultAttempts.createdAt})`,
      hasForceHistory: exactAttemptForce,
      hasVideo: sql<boolean>`exists (
        select 1 from ${resultMedia} media
        where media.result_id = "result_attempts"."result_id"
          and media.result_attempt_id = "result_attempts"."id"
          and media.render_profile_key NOT LIKE 'attempt-media:%'
          and media.kind = 'video'
          and media.role = 'instantaneous'
          and media.mime_type LIKE 'video/%'
          and media.sha256 ~ '^[0-9a-fA-F]{64}$'
          and media.byte_size > 0
          and length(trim(media.storage_key)) > 0
      )`,
      // Attempts keep the whole engine PolarPoint as evidence_payload; the
      // frame_track key inside it feeds the same stationarity gate. JSON null
      // and key-absent both surface as SQL NULL → legacy gate.
      frameTrack: sql<unknown>`COALESCE(
        NULLIF("result_attempts"."evidence_payload" -> 'frame_track', 'null'::jsonb),
        "result_attempts"."evidence_payload" -> 'frameTrack'
      )`,
      uransCycleCertificatePresent: sql<boolean>`(
        "result_attempts"."evidence_payload" ? 'urans_cycle_certificate'
        OR "result_attempts"."evidence_payload" ? 'uransCycleCertificate'
      )`,
      uransCycleCertificate: sql<unknown>`COALESCE(
        "result_attempts"."evidence_payload" -> 'urans_cycle_certificate',
        "result_attempts"."evidence_payload" -> 'uransCycleCertificate'
      )`,
      noSheddingCertificatePresent: sql<boolean>`(
        "result_attempts"."evidence_payload" ? 'no_shedding_certificate'
        OR "result_attempts"."evidence_payload" ? 'noSheddingCertificate'
      )`,
      noSheddingCertificate: sql<unknown>`COALESCE(
        "result_attempts"."evidence_payload" -> 'no_shedding_certificate',
        "result_attempts"."evidence_payload" -> 'noSheddingCertificate'
      )`,
      aperiodicMeanCertificatePresent: sql<boolean>`(
        "result_attempts"."evidence_payload" ? 'aperiodic_mean_certificate'
        OR "result_attempts"."evidence_payload" ? 'aperiodicMeanCertificate'
      )`,
      aperiodicMeanCertificate: sql<unknown>`COALESCE(
        "result_attempts"."evidence_payload" -> 'aperiodic_mean_certificate',
        "result_attempts"."evidence_payload" -> 'aperiodicMeanCertificate'
      )`,
      ransHoldCertificatePresent: sql<boolean>`(
        "result_attempts"."evidence_payload" ? 'rans_hold_certificate'
        OR "result_attempts"."evidence_payload" ? 'ransHoldCertificate'
      )`,
      ransHoldCertificate: sql<unknown>`COALESCE(
        "result_attempts"."evidence_payload" -> 'rans_hold_certificate',
        "result_attempts"."evidence_payload" -> 'ransHoldCertificate'
      )`,
      // Ladder evidence lives inside the same verbatim engine PolarPoint.
      fidelity: sql<
        string | null
      >`"result_attempts"."evidence_payload" ->> 'fidelity'`,
      steadyHistory: sql<unknown>`COALESCE(
        NULLIF("result_attempts"."evidence_payload" -> 'steady_history', 'null'::jsonb),
        "result_attempts"."evidence_payload" -> 'steadyHistory'
      )`,
      qualityWarnings: resultAttempts.qualityWarnings,
    })
    .from(resultAttempts)
    .leftJoin(
      sql`attempt_evidence_history_projections attempt_history_projection`,
      sql`attempt_history_projection.result_attempt_id=${resultAttempts.id}
        AND attempt_history_projection.archive_id=${resultAttempts}.evidence_archive_id`,
    )
    .where(
      and(
        eq(resultAttempts.airfoilId, airfoilId),
        eq(
          resultAttempts.simulationPresetRevisionId,
          simulationPresetRevisionId,
        ),
        simJobId ? eq(resultAttempts.simJobId, simJobId) : undefined,
      ),
    );
  const rows = await (rowLimit === undefined ? query : query.limit(rowLimit));
  return sourceAwareEvidence(db, airfoilId, points, rows);
}

/** Read-only bounded inputs for the cold-storage dependency verifier. This is
 * the same source projection used by job-scoped production classification. */
export async function readPolarAttemptEvidenceForConsumerProof(
  db: DB,
  airfoilId: string,
  revisionId: string,
  simJobId: string,
): Promise<EvidenceWithDbIds[]> {
  const [airfoil] = await db
    .select({ points: airfoils.points })
    .from(airfoils)
    .where(eq(airfoils.id, airfoilId))
    .limit(1);
  if (!airfoil)
    throw new Error("Attempt scientific source geometry is missing");
  const rows = await loadAttemptEvidence(
    db,
    airfoilId,
    revisionId,
    airfoil.points,
    simJobId,
    257,
  );
  if (rows.length > 256)
    throw new Error(
      "Attempt scientific dependency proof exceeds its bounded source job",
    );
  return rows;
}

export async function refreshPolarClassificationsForJob(
  db: DB,
  airfoilId: string,
  simulationPresetRevisionId: string,
  simJobId: string,
): Promise<PolarEvidenceClassification[]> {
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    const [airfoil] = await tx
      .select({ points: airfoils.points })
      .from(airfoils)
      .where(eq(airfoils.id, airfoilId))
      .limit(1);
    const evidence = await loadAttemptEvidence(
      tx,
      airfoilId,
      simulationPresetRevisionId,
      airfoil?.points ?? [],
      simJobId,
    );
    const classified = classifyPolarEvidence(evidence);
    for (const classification of classified.classifications)
      await upsertClassification(
        tx,
        classification,
        airfoilId,
        simulationPresetRevisionId,
      );
    return classified.classifications;
  });
}

async function upsertClassification(
  db: DB,
  c: PolarEvidenceClassification,
  airfoilId: string,
  simulationPresetRevisionId: string,
): Promise<void> {
  const evidence = c.evidence as EvidenceWithDbIds;
  const values = {
    resultId: evidence.resultAttemptId ? null : (evidence.resultId ?? null),
    resultAttemptId: evidence.resultAttemptId ?? null,
    airfoilId,
    simulationPresetRevisionId,
    aoaDeg: evidence.a,
    regime: evidence.regime,
    classifierVersion: POLAR_CLASSIFIER_VERSION,
    state: c.state,
    region: c.region,
    confidence: c.confidence,
    reasons: c.reasons,
    supersededByResultId: null,
  };
  // The conflict UPDATE must rewrite EVERY verdict-scoped column, regime and
  // classifierVersion included: a results row re-solved under a different
  // regime keeps its classification row, and an in-place update that skips
  // regime leaves 'rans' stamped on an accepted URANS verdict (prod row
  // 3db79ff8, 2026-07-05).
  if (values.resultAttemptId) {
    await db
      .insert(resultClassifications)
      .values(values)
      .onConflictDoUpdate({
        target: resultClassifications.resultAttemptId,
        // A classifier computed before a reviewed endpoint or wall withdrawal must not
        // overwrite that decision when its upsert finally acquires the row.
        setWhere: sql`(${resultClassifications.state}='rejected'
          AND (${STALE_RANS_FIELDS}=ANY(${resultClassifications.reasons})
            OR EXISTS (SELECT FROM result_wall_withdrawals w
              WHERE w.result_attempt_id="result_classifications"."result_attempt_id"))) IS NOT TRUE`,
        set: {
          regime: values.regime,
          classifierVersion: values.classifierVersion,
          state: values.state,
          region: values.region,
          confidence: values.confidence,
          reasons: values.reasons,
          supersededByResultId: null,
        },
      });
    return;
  }
  if (!values.resultId) return;
  await db
    .insert(resultClassifications)
    .values(values)
    .onConflictDoUpdate({
      target: resultClassifications.resultId,
      // Preserve the original reasons only while this withdrawn cell has
      // no replacement. A new selected generation owns its own projection.
      setWhere: sql`NOT EXISTS (SELECT FROM result_wall_withdrawals w JOIN results r ON r.id=w.result_id
        WHERE w.result_id="result_classifications"."result_id" AND r.current_result_attempt_id IS NULL)`,
      set: {
        regime: values.regime,
        classifierVersion: values.classifierVersion,
        state: values.state,
        region: values.region,
        confidence: values.confidence,
        reasons: values.reasons,
        supersededByResultId: null,
      },
    });
}

/**
 * A canonical result projection may never upgrade the verdict of its selected
 * immutable attempt. Attempt classification is intentionally scoped to the
 * physical solver job that produced the evidence, while result classification
 * also evaluates the assembled public polar. The latter can add a conservative
 * downgrade, but it must not erase a job-local `needs_urans` verdict merely
 * because the rejected sibling that caused it has been withdrawn from the
 * public projection.
 */
function preserveSelectedAttemptDowngrades(
  resultClassificationsForFit: PolarEvidenceClassification[],
  attemptClassificationById: ReadonlyMap<string, PolarEvidenceClassification>,
): void {
  for (const resultClassification of resultClassificationsForFit) {
    const resultEvidence = resultClassification.evidence as EvidenceWithDbIds;
    const selectedAttemptId = resultEvidence.currentGenerationAttemptId;
    if (!selectedAttemptId || resultClassification.state !== "accepted") {
      continue;
    }
    // A currently selected archive reduction is deliberately the one narrow
    // exception to the raw-attempt downgrade rule below.  The archive reducer
    // has re-audited that exact attempt's immutable fields and the result
    // projection proved its selection/current-archive chain.  Retaining a
    // historical `needs_urans` verdict here would make the selected values
    // unreachable and force a needless rerun.
    if (hasCertifiedSelectedArchiveInterpretation(resultEvidence)) {
      continue;
    }
    const selectedAttemptClassification =
      attemptClassificationById.get(selectedAttemptId);
    if (selectedAttemptClassification?.state !== "needs_urans") continue;

    resultClassification.state = "needs_urans";
    resultClassification.region = selectedAttemptClassification.region;
    resultClassification.confidence = selectedAttemptClassification.confidence;
    resultClassification.reasons = [
      ...new Set([
        ...resultClassification.reasons,
        ...selectedAttemptClassification.reasons,
      ]),
    ];
  }
}

function signatureFor(
  classifications: PolarEvidenceClassification[],
  symmetryMirrored: boolean,
): string {
  const payload = classifications
    .filter((c) => {
      const e = c.evidence as EvidenceWithDbIds;
      return Boolean(e.resultId) && !e.resultAttemptId;
    })
    .map((c) => {
      const e = c.evidence as EvidenceWithDbIds;
      return [
        e.resultId,
        e.currentGenerationAttemptId ?? "",
        e.selectedArchiveInterpretation?.id ?? "",
        e.selectedArchiveInterpretation?.inputEvidenceSignature ?? "",
        e.a,
        e.regime,
        c.state,
        e.cl,
        e.cd,
        e.cm,
        e.updatedAt?.toISOString?.() ?? "",
      ].join(":");
    })
    .sort()
    .join("|");
  // Toggling airfoils.isSymmetric must refresh fit sets even when the real
  // evidence rows are unchanged (spec §9.2), so mirroring marks the signature.
  return createHash("sha256")
    .update(symmetryMirrored ? `${payload}|sym:1` : payload)
    .digest("hex");
}

async function supersedeRansWithAcceptedUrans(
  db: DB,
  airfoilId: string,
  simulationPresetRevisionId: string,
): Promise<void> {
  const uransRows = await db
    .select({
      resultId: resultClassifications.resultId,
      aoaDeg: resultClassifications.aoaDeg,
    })
    .from(resultClassifications)
    .where(
      and(
        eq(resultClassifications.airfoilId, airfoilId),
        eq(
          resultClassifications.simulationPresetRevisionId,
          simulationPresetRevisionId,
        ),
        eq(resultClassifications.regime, "urans"),
        eq(resultClassifications.state, "accepted"),
      ),
    );
  for (const row of uransRows) {
    if (!row.resultId) continue;
    await db
      .update(resultClassifications)
      .set({
        state: "superseded_by_urans",
        region: "post_stall",
        confidence: 1,
        supersededByResultId: row.resultId,
        reasons: sql`array(select distinct unnest(${resultClassifications.reasons} || ARRAY['urans-replacement']::text[]))`,
      })
      .where(
        and(
          eq(resultClassifications.airfoilId, airfoilId),
          eq(
            resultClassifications.simulationPresetRevisionId,
            simulationPresetRevisionId,
          ),
          eq(resultClassifications.aoaDeg, row.aoaDeg),
          eq(resultClassifications.regime, "rans"),
          inArray(resultClassifications.state, ["accepted", "needs_urans"]),
        ),
      );
  }
}

/** Fidelity ladder (contract 4): once a cell's results row holds an ACCEPTED
 *  full-fidelity URANS verification, the surviving precalc ATTEMPT evidence at
 *  the same angle is marked superseded_by_urans pointing at the verified row.
 *  Runs after every classification upsert pass (same re-assert discipline as
 *  supersedeRansWithAcceptedUrans — the upsert rewrites attempt verdicts each
 *  refresh, so the supersession must be re-derived each refresh too). */
async function supersedePrecalcWithVerifiedUrans(
  db: DB,
  airfoilId: string,
  simulationPresetRevisionId: string,
): Promise<void> {
  await db.execute(sql`
    UPDATE result_classifications rc
    SET state = 'superseded_by_urans',
        superseded_by_result_id = r.id,
        reasons = array(SELECT DISTINCT unnest(rc.reasons || ARRAY['urans-verify-replacement']::text[])),
        "updatedAt" = now()
    FROM results r
    JOIN result_classifications vrc ON vrc.result_id = r.id
    LEFT JOIN result_attempts current_attempt
      ON current_attempt.id = r.current_result_attempt_id
     AND current_attempt.result_id = r.id
    CROSS JOIN result_attempts precalc_attempt
    WHERE r.airfoil_id = ${airfoilId}
      AND r.simulation_preset_revision_id = ${simulationPresetRevisionId}
      AND r.current_result_attempt_id IS NOT NULL
      AND current_attempt.regime = 'urans'
      AND current_attempt.evidence_payload ->> 'fidelity' = 'urans_full'
      AND vrc.state = 'accepted'
      AND rc.result_attempt_id IS NOT NULL
      AND precalc_attempt.id = rc.result_attempt_id
      AND precalc_attempt.result_id = r.id
      AND precalc_attempt.id <> current_attempt.id
      AND precalc_attempt.evidence_payload ->> 'fidelity' = 'urans_precalc'
      AND rc.airfoil_id = ${airfoilId}
      AND rc.simulation_preset_revision_id = ${simulationPresetRevisionId}
      AND rc.aoa_deg = current_attempt.aoa_deg
      AND rc.regime = 'urans'
      AND rc.state IN ('accepted', 'needs_urans')
  `);
}

/** Enforce the exact-generation publication invariant after every attempt
 * classification pass. Promotion hooks run first so a newly accepted attempt
 * can replace a previously selected generation using its observed-pointer
 * CAS. Any pointer still lacking its own accepted/provisional verdict is then
 * removed before result evidence or fitted read models are published.
 *
 * Cache retirement and pointer clearing share the revision-locked transaction;
 * readers therefore observe either the previous complete generation or the
 * rebuilt fail-closed generation, never a rejected pointer with a current fit.
 */
async function retireInvalidSelectedAttempts(
  db: DB,
  airfoilId: string,
  simulationPresetRevisionId: string,
  compatibilityHash: string | null,
): Promise<number> {
  // The normal path requires a current attempt classification.  A selected
  // archive backfill is the deliberate exception: it has re-reduced the exact
  // attempt from its current authenticated archive, and therefore must not be
  // cleared merely because the original engine summary lacked a clean-cycle
  // certificate.  Keep the archive identity/currentness checks here as well
  // as in the read model so cache retirement cannot race the projection.
  // Drizzle strips interpolated column qualifiers in a single-table SELECT
  // projection. Keep every correlated outer reference explicit so these shared
  // predicates bind to the same result in both the locked read and UPDATE.
  const acceptedCurrentArchiveInterpretation = sql`EXISTS (
    SELECT 1
    FROM ${resultCanonicalSelections} selected_interpretation_selection
    JOIN ${resultInterpretations} selected_interpretation
      ON selected_interpretation.id = selected_interpretation_selection.result_interpretation_id
     AND selected_interpretation.result_id = "results"."id"
     AND selected_interpretation.result_attempt_id = "results"."current_result_attempt_id"
    JOIN ${solverEvidenceArchives} selected_archive
      ON selected_archive.id = selected_interpretation.source_archive_id
     AND selected_archive.result_id = "results"."id"
     AND selected_archive.result_attempt_id = "results"."current_result_attempt_id"
     AND selected_archive.state = 'current'
    JOIN ${solverEvidenceBlobs} selected_archive_blob
      ON selected_archive_blob.id = selected_archive.blob_id
    WHERE selected_interpretation_selection.id = "results"."current_canonical_selection_id"
      AND selected_interpretation_selection.result_id = "results"."id"
      AND selected_interpretation_selection.result_attempt_id = "results"."current_result_attempt_id"
      AND selected_interpretation_selection.result_interpretation_id = "results"."current_result_interpretation_id"
      AND selected_interpretation.state = 'accepted'
      AND selected_interpretation.source = 'archive_backfill'
      AND selected_interpretation.regime IN ('periodic', 'steady_equivalent')
      AND selected_archive_blob.backend = 'gcs'
      AND selected_archive_blob.compression = 'zstd'
      AND selected_archive_blob.mime_type = 'application/zstd'
      AND btrim(COALESCE(selected_archive_blob.bucket, '')) <> ''
      AND selected_archive_blob.generation ~ '^[1-9][0-9]{0,19}$'
      AND selected_archive_blob."verifiedAt" IS NOT NULL
  )`;
  const eligibleExactClassification = sql`(
    ${acceptedCurrentArchiveInterpretation}
    OR EXISTS (
    SELECT 1
    FROM ${resultClassifications} selected_classification
    JOIN ${resultAttempts} selected_attempt
      ON selected_attempt.id = selected_classification.result_attempt_id
     AND selected_attempt.result_id = "results"."id"
    WHERE selected_classification.result_attempt_id = "results"."current_result_attempt_id"
      AND selected_attempt.airfoil_id = "results"."airfoil_id"
      AND selected_attempt.simulation_preset_revision_id = "results"."simulation_preset_revision_id"
      AND selected_attempt.aoa_deg = "results"."aoa_deg"
      AND selected_classification.airfoil_id = "results"."airfoil_id"
      AND selected_classification.simulation_preset_revision_id = "results"."simulation_preset_revision_id"
      AND selected_classification.aoa_deg = selected_attempt.aoa_deg
      AND selected_classification.regime IS NOT DISTINCT FROM selected_attempt.regime
      AND selected_classification.state IN ('accepted', 'needs_urans')
      AND ${requestedOrderEligibleSql(sql`selected_attempt.id`)}
      AND EXISTS (
        SELECT 1
        FROM solver_evidence_artifacts selected_manifest
        WHERE selected_manifest.result_id = "results"."id"
          AND selected_manifest.result_attempt_id = selected_attempt.id
          AND selected_manifest.kind = 'manifest'
        HAVING count(*) = 1
          AND bool_and(
            selected_manifest.airfoil_id = "results"."airfoil_id"
            AND selected_manifest.aoa_deg IS NOT DISTINCT FROM selected_attempt.aoa_deg
            AND selected_manifest.sim_job_id IS NOT DISTINCT FROM selected_attempt.sim_job_id
            AND selected_manifest.engine_job_id IS NOT DISTINCT FROM selected_attempt.engine_job_id
            AND selected_manifest.engine_case_slug IS NOT DISTINCT FROM selected_attempt.engine_case_slug
            AND selected_manifest.sha256 ~ '^[0-9a-fA-F]{64}$'
            AND selected_manifest.byte_size > 0
            AND length(trim(selected_manifest.storage_key)) > 0
            AND length(trim(selected_manifest.mime_type)) > 0
          )
      )
    )
  )`;
  // The attempt and its optional ledger projection must be withdrawn as one
  // exact selection. A pair belonging to another generation is a conflict,
  // never authority to clear that pair or to repair a pointer-null stale row.
  const withdrawableSelection = sql<boolean>`(
    ("results"."current_result_interpretation_id" IS NULL
      AND "results"."current_canonical_selection_id" IS NULL)
    OR EXISTS (
      SELECT 1
      FROM ${resultCanonicalSelections} retiring_selection
      JOIN ${resultInterpretations} retiring_interpretation
        ON retiring_interpretation.id = retiring_selection.result_interpretation_id
       AND retiring_interpretation.result_id = "results"."id"
       AND retiring_interpretation.result_attempt_id = "results"."current_result_attempt_id"
      WHERE retiring_selection.id = "results"."current_canonical_selection_id"
        AND retiring_selection.result_id = "results"."id"
        AND retiring_selection.result_attempt_id = "results"."current_result_attempt_id"
        AND retiring_selection.result_interpretation_id = "results"."current_result_interpretation_id"
    )
  )`;
  const invalidSelected = await db
    .select({
      id: results.id,
      currentResultAttemptId: results.currentResultAttemptId,
      currentResultInterpretationId: results.currentResultInterpretationId,
      currentCanonicalSelectionId: results.currentCanonicalSelectionId,
      withdrawableSelection,
    })
    .from(results)
    .where(
      and(
        eq(results.airfoilId, airfoilId),
        eq(results.simulationPresetRevisionId, simulationPresetRevisionId),
        isNotNull(results.currentResultAttemptId),
        sql`NOT (${eligibleExactClassification})`,
      ),
    )
    .orderBy(results.id)
    .for("update");
  if (!invalidSelected.length) return 0;
  const conflict = invalidSelected.find((row) => !row.withdrawableSelection);
  if (conflict) {
    throw new Error(
      `Cannot retire invalid selected attempt: conflicting interpretation/selection pair (${conflict.id})`,
    );
  }

  // Retire every current version for the affected revision/hash before the
  // pointer is removed. The normal refresh below creates the replacement fit;
  // compatibility aggregation is rebuilt only from committed exact pointers.
  await db
    .update(polarFitSets)
    .set({ isCurrent: false })
    .where(
      and(
        eq(polarFitSets.airfoilId, airfoilId),
        eq(polarFitSets.simulationPresetRevisionId, simulationPresetRevisionId),
        eq(polarFitSets.isCurrent, true),
      ),
    );
  if (compatibilityHash) {
    await db
      .update(polarCompatibilityFitSets)
      .set({ isCurrent: false })
      .where(
        and(
          eq(polarCompatibilityFitSets.airfoilId, airfoilId),
          eq(polarCompatibilityFitSets.compatibilityHash, compatibilityHash),
          eq(polarCompatibilityFitSets.isCurrent, true),
        ),
      );
  }

  const cleared = await db
    .update(results)
    .set({
      currentResultAttemptId: null,
      currentResultInterpretationId: null,
      currentCanonicalSelectionId: null,
      updatedAt: new Date(),
    })
    .where(
      and(
        or(
          ...invalidSelected.map((row) =>
            and(
              eq(results.id, row.id),
              sql`"results"."current_result_attempt_id" IS NOT DISTINCT FROM ${row.currentResultAttemptId}::uuid`,
              sql`"results"."current_result_interpretation_id" IS NOT DISTINCT FROM ${row.currentResultInterpretationId}::uuid`,
              sql`"results"."current_canonical_selection_id" IS NOT DISTINCT FROM ${row.currentCanonicalSelectionId}::uuid`,
            ),
          ),
        ),
        withdrawableSelection,
        sql`NOT (${eligibleExactClassification})`,
      ),
    )
    .returning({ id: results.id });
  if (cleared.length !== invalidSelected.length) {
    throw new Error(
      "Selected result projection changed during invalid attempt retirement",
    );
  }
  return cleared.length;
}

async function storeFit(
  db: DB,
  airfoilId: string,
  simulationPresetRevisionId: string,
  classifications: PolarEvidenceClassification[],
  symmetric: boolean,
  hooks?: PolarCacheRefreshHooks,
): Promise<{ fitSetId: string | null; status: string }> {
  const [revision] = await db
    .select({
      reynolds: simulationPresetRevisions.reynolds,
      mach: simulationPresetRevisions.mach,
    })
    .from(simulationPresetRevisions)
    .where(eq(simulationPresetRevisions.id, simulationPresetRevisionId))
    .limit(1);
  // Symmetric airfoils mirror accepted/needs_urans +α evidence onto the negative
  // side at fit-assembly time only (spec §9.2) — result_classifications rows stay
  // real solves. A real solve at the mirrored α always wins over a mirror copy.
  let fitInput = classifications;
  if (symmetric) {
    const realUsableAoas = new Set(
      classifications
        .filter((c) => c.state === "accepted" || c.state === "needs_urans")
        .map((c) => canonicalAoa(c.evidence.a)),
    );
    const mirrored = mirrorClassifiedEvidence(classifications).filter(
      (m) => !realUsableAoas.has(canonicalAoa(m.evidence.a)),
    );
    fitInput = [...classifications, ...mirrored];
  }
  const fit = buildPolarFit(fitInput);
  const metrics = fit.metrics;
  const aoas = fit.points.map((p) => p.a);
  const evidenceSignature = signatureFor(classifications, symmetric);
  // Stored point counts stay real-solve-only (they feed Browse polarCount and
  // ranking tie-breaks); mirrored copies only widen fit points/metrics.
  const acceptedPointCount = classifications.filter(
    (c) => c.state === "accepted",
  ).length;
  const provisionalPointCount = classifications.filter(
    (c) => c.state === "needs_urans",
  ).length;
  const rejectedPointCount = classifications.filter(
    (c) => c.state === "rejected" || c.state === "superseded_by_urans",
  ).length;
  // Retire EVERY current row for the pair, not just same-version rows: a
  // POLAR_FIT_VERSION bump refreshes lazily, and leaving the prior-version
  // row co-current makes single-current readers (detail fitByRevision map,
  // catalog metrics) nondeterministic between the stale and fresh fit.
  await db
    .update(polarFitSets)
    .set({ isCurrent: false })
    .where(
      and(
        eq(polarFitSets.airfoilId, airfoilId),
        eq(polarFitSets.simulationPresetRevisionId, simulationPresetRevisionId),
        eq(polarFitSets.isCurrent, true),
      ),
    );
  const [fitSet] = await db
    .insert(polarFitSets)
    .values({
      airfoilId,
      simulationPresetRevisionId,
      fitVersion: POLAR_FIT_VERSION,
      evidenceSignature,
      status: fit.status,
      confidence: fit.confidence,
      acceptedPointCount,
      provisionalPointCount,
      rejectedPointCount,
      reynolds: revision?.reynolds ?? null,
      mach: revision?.mach ?? null,
      ldmax: metrics?.ldmax ?? null,
      alphaLdmax: metrics?.aLd ?? null,
      alphaLdmaxFine: metrics?.alphaLdmaxFine ?? null,
      alphaClZeroFine: metrics?.alphaClZeroFine ?? null,
      alphaClmaxFine: metrics?.alphaClmaxFine ?? null,
      clmax: metrics?.clmax ?? null,
      alphaClmax: metrics?.aStall ?? null,
      cdmin: metrics?.cdmin ?? null,
      clAtCdmin: metrics?.clCd ?? null,
      cd0: metrics?.cd0 ?? null,
      cm0: metrics?.cm0 ?? null,
      aoaMin: aoas.length ? Math.min(...aoas) : null,
      aoaMax: aoas.length ? Math.max(...aoas) : null,
      isCurrent: true,
    })
    .onConflictDoUpdate({
      target: [
        polarFitSets.airfoilId,
        polarFitSets.simulationPresetRevisionId,
        polarFitSets.fitVersion,
        polarFitSets.evidenceSignature,
      ],
      set: {
        status: fit.status,
        confidence: fit.confidence,
        acceptedPointCount,
        provisionalPointCount,
        rejectedPointCount,
        reynolds: revision?.reynolds ?? null,
        mach: revision?.mach ?? null,
        ldmax: metrics?.ldmax ?? null,
        alphaLdmax: metrics?.aLd ?? null,
        alphaLdmaxFine: metrics?.alphaLdmaxFine ?? null,
        alphaClZeroFine: metrics?.alphaClZeroFine ?? null,
        alphaClmaxFine: metrics?.alphaClmaxFine ?? null,
        clmax: metrics?.clmax ?? null,
        alphaClmax: metrics?.aStall ?? null,
        cdmin: metrics?.cdmin ?? null,
        clAtCdmin: metrics?.clCd ?? null,
        cd0: metrics?.cd0 ?? null,
        cm0: metrics?.cm0 ?? null,
        aoaMin: aoas.length ? Math.min(...aoas) : null,
        aoaMax: aoas.length ? Math.max(...aoas) : null,
        isCurrent: true,
      },
    })
    .returning({ id: polarFitSets.id, status: polarFitSets.status });

  if (!fitSet) return { fitSetId: null, status: "insufficient" };
  await db.delete(polarFitPoints).where(eq(polarFitPoints.fitSetId, fitSet.id));
  await hooks?.afterFitPointsDeleted?.();
  if (fit.points.length) {
    await db.insert(polarFitPoints).values(
      fit.points.map((p) => ({
        fitSetId: fitSet.id,
        aoaDeg: p.a,
        cl: p.cl,
        cd: p.cd,
        cm: p.cm,
        clCd: p.ld,
      })),
    );
  }
  return { fitSetId: fitSet.id, status: fit.status };
}

export async function refreshPolarCacheForRevision(
  db: DB,
  airfoilId: string,
  simulationPresetRevisionId: string,
  hooks?: PolarCacheRefreshHooks,
  visited: ReadonlySet<string> = new Set(),
): Promise<PolarCacheRefreshResult> {
  if (visited.has(simulationPresetRevisionId))
    throw new Error(
      "Progressive polar cache recovery ancestry contains a cycle",
    );
  const ancestry = new Set(visited).add(simulationPresetRevisionId);
  const refreshed = await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    const compatibilityHash = await resolveRevisionMethodCompatibilityHash(
      tx,
      simulationPresetRevisionId,
    );
    // Global lock order is compatibility aggregate -> revision -> result rows.
    // The post-commit compatibility rebuild also starts with the aggregate
    // lock; taking revision first here can deadlock when a concurrent refresh
    // holds a result-row update while the prior rebuild inserts FK members.
    if (compatibilityHash) {
      await tx.execute(
        sql`SELECT pg_advisory_xact_lock(hashtextextended(${`polar-compatibility:${POLAR_COMPATIBILITY_VERSION}:${airfoilId}:${compatibilityHash}`}, 0))`,
      );
    }
    await tx.execute(
      sql`SELECT pg_advisory_xact_lock(hashtextextended(${`polar-revision:${airfoilId}:${simulationPresetRevisionId}`}, 0))`,
    );
    const persistedCompatibilityHash =
      await ensureRevisionMethodCompatibilityHash(
        tx,
        simulationPresetRevisionId,
      );
    if (persistedCompatibilityHash !== compatibilityHash) {
      throw new Error(
        `revision method compatibility hash changed while acquiring ordered polar locks (${simulationPresetRevisionId})`,
      );
    }
    await hooks?.beforeEvidenceLoad?.(tx);
    const [airfoilRow] = await tx
      .select({ isSymmetric: airfoils.isSymmetric, points: airfoils.points })
      .from(airfoils)
      .where(eq(airfoils.id, airfoilId))
      .limit(1);
    const symmetric = airfoilRow?.isSymmetric ?? false;
    const attemptEvidence = await loadAttemptEvidence(
      tx,
      airfoilId,
      simulationPresetRevisionId,
      airfoilRow?.points ?? [],
    );
    const attemptEvidenceByJob = new Map<string, EvidenceWithDbIds[]>();
    for (const evidence of attemptEvidence) {
      // Attempt classification is scoped to the physical solver job/sweep that
      // produced it.  Retention sets sim_job_id NULL, and remote attempts are
      // intentionally unbound locally, so collapsing every such row into one
      // "unscoped" sweep lets an unrelated low-AoA failure downgrade all other
      // historical/remote attempts.  The immutable engine job is the durable
      // fallback; a truly legacy attempt with neither id is isolated by its own
      // attempt id rather than guessed into a shared sweep.
      const key = evidence.simJobId
        ? `sim:${evidence.simJobId}`
        : evidence.engineJobId
          ? `engine:${evidence.engineJobId}`
          : `attempt:${evidence.resultAttemptId ?? evidence.resultId ?? "unknown"}`;
      const bucket = attemptEvidenceByJob.get(key);
      if (bucket) {
        bucket.push(evidence);
      } else {
        attemptEvidenceByJob.set(key, [evidence]);
      }
    }
    const attemptClassifiedGroups = [...attemptEvidenceByJob.values()].map(
      (group) => classifyPolarEvidence(group),
    );
    const attemptClassifications = attemptClassifiedGroups.flatMap(
      (group) => group.classifications,
    );
    const attemptClassificationById = new Map(
      attemptClassifications.flatMap((classification) => {
        const evidence = classification.evidence as EvidenceWithDbIds;
        return evidence.resultAttemptId
          ? ([[evidence.resultAttemptId, classification]] as const)
          : [];
      }),
    );

    for (const c of attemptClassifications) {
      await upsertClassification(tx, c, airfoilId, simulationPresetRevisionId);
    }
    await hooks?.afterAttemptClassifications?.(tx);

    // Promotion hooks must run first because they compare against the pointer
    // observed while staging/importing. Once a valid replacement had that
    // opportunity, withdraw every still-selected ineligible generation before
    // loading the canonical result projection.
    await retireInvalidSelectedAttempts(
      tx,
      airfoilId,
      simulationPresetRevisionId,
      compatibilityHash,
    );

    // Canonical result evidence is intentionally loaded only after the exact
    // generation-selection hook. Result classification and fit therefore
    // observe the selected pointer from the same revision-locked transaction,
    // never a pre-promotion snapshot.
    let resultEvidence = await loadResultEvidence(
      tx,
      airfoilId,
      simulationPresetRevisionId,
      airfoilRow?.points ?? [],
    );
    // Result rows can assemble the current public polar from several solver
    // jobs. The alternate low-angle branch detector is meaningful only within
    // one immutable marched attempt group, so it runs above on attempts and is
    // propagated through preserveSelectedAttemptDowngrades below. Keep the
    // established composite post-stall assessment for result-level fitting.
    let resultClassified = classifyPolarEvidence(resultEvidence, {
      detectLowAngleAttachedBranch: false,
    });
    preserveSelectedAttemptDowngrades(
      resultClassified.classifications,
      attemptClassificationById,
    );
    for (const c of resultClassified.classifications) {
      await upsertClassification(tx, c, airfoilId, simulationPresetRevisionId);
    }
    await supersedeRansWithAcceptedUrans(
      tx,
      airfoilId,
      simulationPresetRevisionId,
    );
    await supersedePrecalcWithVerifiedUrans(
      tx,
      airfoilId,
      simulationPresetRevisionId,
    );
    await supersedeProgressivePriorEvidence(
      tx,
      airfoilId,
      simulationPresetRevisionId,
    );

    // Supersession normally targets historical RANS/PRECALC attempts, not the
    // selected URANS/full generation that proves the replacement. Reassert the
    // same invariant after those derived writes anyway, so a future change to
    // supersession cannot leave a newly ineligible exact pointer published.
    const supersededPointerCount = await retireInvalidSelectedAttempts(
      tx,
      airfoilId,
      simulationPresetRevisionId,
      compatibilityHash,
    );
    if (supersededPointerCount > 0) {
      // The first snapshot intentionally let supersession observe the selected
      // generation. Once invalid pointers are retired, rebuild result-level
      // classifications from the final pointer-null projection before fitting.
      resultEvidence = await loadResultEvidence(
        tx,
        airfoilId,
        simulationPresetRevisionId,
        airfoilRow?.points ?? [],
      );
      resultClassified = classifyPolarEvidence(resultEvidence, {
        detectLowAngleAttachedBranch: false,
      });
      preserveSelectedAttemptDowngrades(
        resultClassified.classifications,
        attemptClassificationById,
      );
      for (const c of resultClassified.classifications) {
        await upsertClassification(
          tx,
          c,
          airfoilId,
          simulationPresetRevisionId,
        );
      }
    }

    const resultEvidenceById = new Map(
      resultEvidence
        .filter((evidence) => evidence.resultId)
        .map((evidence) => [evidence.resultId!, evidence]),
    );
    const freshResultClassifications = await tx
      .select({
        resultId: resultClassifications.resultId,
        state: resultClassifications.state,
        region: resultClassifications.region,
        confidence: resultClassifications.confidence,
        reasons: resultClassifications.reasons,
      })
      .from(resultClassifications)
      .where(
        and(
          eq(resultClassifications.airfoilId, airfoilId),
          eq(
            resultClassifications.simulationPresetRevisionId,
            simulationPresetRevisionId,
          ),
          isNotNull(resultClassifications.resultId),
        ),
      );
    await resolveSolverIncidentsForAcceptedResultsInTransaction(
      tx,
      freshResultClassifications
        .filter((row) => row.state === "accepted" && row.resultId)
        .map((row) => row.resultId!),
    );
    const activeVerdicts = await activeReviewVerdicts(
      tx,
      freshResultClassifications
        .map((row) => row.resultId)
        .filter((id): id is string => Boolean(id)),
    );
    const fitClassifications: PolarEvidenceClassification[] =
      freshResultClassifications
        .map((row): PolarEvidenceClassification | null => {
          const evidence = row.resultId
            ? resultEvidenceById.get(row.resultId)
            : undefined;
          if (!evidence) return null;
          return {
            evidence,
            state: row.state,
            region: row.region,
            confidence: row.confidence,
            reasons: row.reasons,
          };
        })
        .filter(
          (classification): classification is PolarEvidenceClassification =>
            classification !== null,
        )
        .filter((classification) => {
          const evidence = classification.evidence as EvidenceWithDbIds;
          return (
            activeVerdicts.get(evidence.resultId ?? "")?.verdict !== "exclude"
          );
        });
    const storedFit = await storeFit(
      tx,
      airfoilId,
      simulationPresetRevisionId,
      fitClassifications,
      symmetric,
      hooks,
    );
    if (compatibilityHash) {
      // Publication is two-phase by design: make stale aggregate data
      // unavailable in the same commit as pointer/classification/revision-fit
      // promotion, then rebuild the aggregate from committed state below.
      // The aggregate lock was acquired before the revision lock above, so a
      // concurrent compatibility rebuild cannot republish the old projection
      // in this pointer-commit window.
      await tx
        .update(polarCompatibilityFitSets)
        .set({ isCurrent: false })
        .where(
          and(
            eq(polarCompatibilityFitSets.airfoilId, airfoilId),
            eq(
              polarCompatibilityFitSets.compatibilityVersion,
              POLAR_COMPATIBILITY_VERSION,
            ),
            eq(polarCompatibilityFitSets.compatibilityHash, compatibilityHash),
            eq(polarCompatibilityFitSets.isCurrent, true),
          ),
        );
    }
    const attemptNeeds = attemptClassifiedGroups.flatMap(
      (group) => group.needsUransAoas,
    );
    const resultNeeds = resultClassified.needsUransAoas;
    const attemptRejected = attemptClassifiedGroups.flatMap(
      (group) => group.hardRejectedAoas,
    );
    const resultRejected = resultClassified.hardRejectedAoas;

    return {
      compatibilityHash,
      result: {
        airfoilId,
        simulationPresetRevisionId,
        needsUransAoas: [...new Set([...attemptNeeds, ...resultNeeds])].sort(
          (a, b) => a - b,
        ),
        hardRejectedAoas: [
          ...new Set([...attemptRejected, ...resultRejected]),
        ].sort((a, b) => a - b),
        lowAoaFailure:
          attemptClassifiedGroups.some((group) => group.lowAoaFailure) ||
          resultClassified.lowAoaFailure,
        fitSetId: storedFit.fitSetId,
        fitStatus: storedFit.status,
      },
    };
  });
  // Compatibility aggregation owns a separate lock/transaction and must read
  // only committed revision classification + fit state.  Keeping it outside
  // the revision transaction avoids a pseudo-nested transaction on the same
  // connection and preserves clear lock ordering.
  if (refreshed.compatibilityHash) {
    await refreshPolarCompatibilityCache(
      db,
      airfoilId,
      refreshed.compatibilityHash,
    );
  }
  for (const parent of await progressiveParentRevisionIds(
    db,
    airfoilId,
    simulationPresetRevisionId,
  ))
    await refreshPolarCacheForRevision(
      db,
      airfoilId,
      parent,
      undefined,
      ancestry,
    );
  return refreshed.result;
}

// This cache reports evidence-derived classification facts; it is not retry
// scope authority. Conditional whole-polar preliminary URANS (2026-07-12) is
// decided only from exact job-local attempt provenance plus the immutable
// requested sweep scope in apps/sweeper/src/retry-plan.ts. Do not revive the
// removed sparse/tiny-polar or revision-wide promotion heuristics here.
