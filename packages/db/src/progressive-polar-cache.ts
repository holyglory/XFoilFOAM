import { randomUUID } from "node:crypto";
import { hasAmbiguousRansForceGeneration } from "@aerodb/core";
import { sql, type SQL } from "drizzle-orm";
import type {
  ProgressiveCoefficientVector,
  ProgressivePolarFitRequest,
  ProgressivePolarHistory,
  ProgressivePolarFitResponse,
  ProgressivePolarObservation,
} from "../../engine-client/src/progressive-polar";
import {
  analysisContentHash,
  canonicalAnalysisJson,
  type AnalysisPhysical,
} from "./analysis-target";
import type { DB } from "./client";
import type { AttemptEvidenceArchiveReader } from "./attempt-evidence-reader";
import { MAX_ATTEMPT_EVIDENCE_BYTES } from "./attempt-evidence-storage";
import {
  assertAttemptSourcePins,
  loadAttemptSourcePins,
  prepareAttemptSources,
  type AttemptSourcePin,
  type PreparedAttemptSource,
} from "./attempt-receipt-source";
import { validatePolarConflictDiagnostics } from "./progressive-polar-conflicts";
import {
  progressiveEvidencePreservesGeometry,
  SOURCE_GEOMETRY_POLICY_VERSION,
} from "./progressive-evidence-geometry";
import { PROGRESSIVE_BENCHMARK_PUBLICATION } from "./progressive-recipe-policy";

import { requestedOrderModelSql, steadySchemeExclusion, steadySchemeStatusSql, type SteadySchemeStatus } from "./steady-scheme";

export interface ProgressiveFitEvidence {
  steadySchemeExclusion?: string;
  attemptToken: string;
  resultAttemptId: string;
  resultId: string;
  lineageId: string;
  alpha: number;
  stage: 2 | 3;
  signature: string;
  payload: Record<string, unknown>;
  classification: { state: string; reasons: string[]; version: string } | null;
  review: { id: string; verdict: string } | null;
  interpretation: {
    id: string;
    state: string;
    regime: string;
    signature: string;
    window: Record<string, unknown>;
    maxIatSeconds: number | null;
  } | null;
  createdAt: string;
}

export interface ProgressiveFitSource {
  predictionId: string;
  targetId: string;
  epochId: string;
  physical: AnalysisPhysical;
  prediction: Record<string, unknown>;
  evidence: ProgressiveFitEvidence[];
  /** Outside the scientific signature. Only used to rebind authenticated bodies at commit. */
  archivedOriginals?: ReadonlyMap<string, FitOriginal>;
  signature: string;
}

export interface ProgressiveFitLease {
  predictionId: string;
  sourceVersion: number;
  token: string;
  owner: string;
  source: ProgressiveFitSource;
}

class ProgressiveFitSourceError extends Error {}

/** The claimed unit has already been returned to its normal bounded retry path. */
export class ProgressiveFitPreparationError extends Error {}

export const PROGRESSIVE_FIT_HISTORY_SAMPLE_LIMIT = 32768;
export const PROGRESSIVE_FIT_MIN_RETAINED_HISTORY_SAMPLES = 4;
export const PROGRESSIVE_FIT_HISTORY_OVERFLOW_ERROR =
  "Joint fit requires a larger bounded history reduction batch";

export type ProgressiveFitWireHistory = ProgressivePolarHistory & {
  sample_offset?: number;
};

export interface ProgressiveFitHistoryDerivation {
  history: ProgressiveFitWireHistory;
  fullCoordinate: number[];
  fullCoefficients: ProgressiveCoefficientVector[];
  sampleCount: number;
  sampleOffset: number | null;
}

type FitOriginal = Pick<PreparedAttemptSource, "pin" | "payload">;
type FitRead =
  | { reader?: AttemptEvidenceArchiveReader }
  | { prepared: ReadonlyMap<string, FitOriginal> };
interface FitAttemptRow extends Record<string, unknown> {
  result_attempt_id: string;
  result_id: string;
  sim_job_id: string | null;
  attempt_token: string;
  evidence_signature: string;
  evidence_archive_id: string | null;
  evidence_storage_event_id: string | null;
  steady_scheme_status: SteadySchemeStatus;
  evidence_payload: Record<string, unknown> | null;
}

const fitAttemptColumns = sql`receipt.attempt_token, receipt.result_attempt_id, receipt.evidence_signature,
  ${steadySchemeStatusSql(sql`result_attempt.id`)} AS steady_scheme_status,
  result_attempt.result_id, result_attempt.sim_job_id, result_attempt.evidence_archive_id, result_attempt.evidence_storage_event_id,
  CASE WHEN result_attempt.evidence_archive_id IS NULL THEN result_attempt.evidence_payload END AS evidence_payload`;

function assertFitOwner(
  row: FitAttemptRow,
  pin: AttemptSourcePin | undefined,
): asserts pin is AttemptSourcePin {
  if (
    !pin ||
    pin.attemptId !== row.result_attempt_id ||
    pin.resultId !== row.result_id ||
    pin.simJobId !== row.sim_job_id ||
    pin.archiveId !== row.evidence_archive_id ||
    pin.storageEventId !== row.evidence_storage_event_id ||
    pin.cfdAttemptToken !== row.attempt_token ||
    pin.cfdEvidenceSignature !== row.evidence_signature ||
    pin.applicationSha256 !== row.evidence_signature
  )
    throw new Error(
      "Archived fit source binding changed; prepare the fit again",
    );
}

async function archivedFitOriginals(
  db: DB,
  rows: FitAttemptRow[],
  read: FitRead,
): Promise<ReadonlyMap<string, FitOriginal>> {
  const cold = rows.filter((row) => row.evidence_archive_id !== null);
  if ("prepared" in read) {
    if (cold.length !== read.prepared.size)
      throw new Error("Fit source storage changed during calculation");
    for (const row of cold)
      assertFitOwner(row, read.prepared.get(row.result_attempt_id)?.pin);
    if (cold.length)
      await assertAttemptSourcePins(
        db,
        [...read.prepared.values()].map((item) => item.pin),
      );
    return read.prepared;
  }
  const originals = new Map<string, FitOriginal>();
  if (!cold.length) return originals;
  if (!read.reader || "rollback" in db)
    throw new Error(
      "A cold fit requires an archive reader outside a database transaction",
    );
  const pins = await loadAttemptSourcePins(
    db,
    cold.map((row) => row.result_attempt_id),
  );
  const reader = read.reader;
  let batch: AttemptSourcePin[] = [];
  let bytes = 0;
  async function flush() {
    const prepared = await prepareAttemptSources(db, reader, batch);
    // Release the full PostgreSQL text after each batch. The fitter uses the authenticated parsed body.
    for (const [id, { pin, payload }] of prepared)
      originals.set(id, { pin, payload });
    batch = [];
    bytes = 0;
  }
  for (const row of cold) {
    const pin = pins.get(row.result_attempt_id);
    assertFitOwner(row, pin);
    const size = pin.sourceByteSize;
    if (size === null || size <= 0 || size > MAX_ATTEMPT_EVIDENCE_BYTES)
      throw new Error("Invalid archived fit source size");
    if (batch.length === 32 || bytes + size > MAX_ATTEMPT_EVIDENCE_BYTES)
      await flush();
    batch.push(pin);
    bytes += size;
  }
  await flush();
  await assertAttemptSourcePins(db, [...originals.values()].map(item => item.pin), { lock: false });
  return originals;
}

function originalFitPayload(
  row: FitAttemptRow,
  originals: ReadonlyMap<string, FitOriginal>,
) {
  const payload =
    row.evidence_archive_id === null
      ? row.evidence_payload
      : originals.get(row.result_attempt_id)?.payload;
  if (
    !row.result_id ||
    !payload ||
    analysisContentHash(payload) !== row.evidence_signature
  )
    throw new ProgressiveFitSourceError(
      "Progressive fit source differs from its immutable evidence receipt",
    );
  return payload;
}

/** Read the same current scientific source used for a normal fit, without claiming fit work. */
export function readProgressiveFitSource(
  db: DB,
  predictionId: string,
  reader?: AttemptEvidenceArchiveReader,
) {
  return sourceForPrediction(db, predictionId, { reader });
}

async function sourceForPrediction(
  db: DB,
  predictionId: string,
  read: FitRead,
): Promise<ProgressiveFitSource> {
  const [prediction] = await db.execute(sql`
    SELECT prediction.target_id, prediction.epoch_id, prediction.payload, target.physical
    FROM neuralfoil_predictions prediction JOIN polar_analysis_targets target ON target.id = prediction.target_id
    JOIN calculation_epochs epoch ON epoch.id = prediction.epoch_id AND epoch.current
    WHERE prediction.id = ${predictionId}
  `);
  if (!prediction)
    throw new ProgressiveFitSourceError(
      "Progressive fit has no current prediction source",
    );
  const records = await db.execute<FitAttemptRow>(sql`
    SELECT ${fitAttemptColumns}, unit.id AS lineage_id, unit.aoa_deg, work.stage,
      result_attempt."createdAt" AS evidence_created_at,
      CASE WHEN classification.id IS NOT NULL THEN jsonb_build_object('state', classification.state,
        'reasons', classification.reasons, 'version', classification.classifier_version) END AS classification,
      review.payload AS review, interpretation.payload AS interpretation
    FROM progressive_cfd_evidence receipt JOIN progressive_cfd_attempts attempt ON attempt.token = receipt.attempt_token
    JOIN progressive_cfd_units unit ON unit.id = attempt.unit_id JOIN progressive_work work ON work.id = unit.work_id
    JOIN progressive_generations generation ON generation.id = work.generation_id
    JOIN progressive_generation_targets scope ON scope.generation_id = generation.id AND scope.target_id = work.target_id
    JOIN result_attempts result_attempt ON result_attempt.id = receipt.result_attempt_id
    LEFT JOIN result_classifications classification ON classification.result_attempt_id = result_attempt.id
    LEFT JOIN LATERAL (SELECT jsonb_build_object('id', verdict.id, 'verdict', verdict.verdict) AS payload
      FROM result_review_verdicts verdict WHERE verdict.result_id = result_attempt.result_id AND verdict."revokedAt" IS NULL
      ORDER BY verdict."createdAt" DESC, verdict.id DESC LIMIT 1) review ON true
    LEFT JOIN LATERAL (SELECT jsonb_build_object('id', interpretation.id, 'state', interpretation.state,
      'regime', interpretation.regime, 'signature', interpretation.input_evidence_signature,
      'window', interpretation.selected_window, 'maxIatSeconds', interpretation.max_iat_seconds) AS payload
      FROM result_interpretations interpretation WHERE interpretation.result_attempt_id = result_attempt.id
      ORDER BY interpretation."createdAt" DESC, interpretation.id DESC LIMIT 1) interpretation ON true
    WHERE work.target_id = ${prediction.target_id} AND generation.epoch_id = ${prediction.epoch_id}
      AND generation.benchmark_only = false
      AND (work.stage = 2 AND scope.recipes->'fast'->>'publication' = ${PROGRESSIVE_BENCHMARK_PUBLICATION}) IS NOT TRUE
    ORDER BY receipt.result_attempt_id LIMIT 257
  `);
  if (records.length > 256)
    throw new ProgressiveFitSourceError(
      "Progressive fit source exceeds its bounded evidence batch",
    );
  const archivedOriginals = await archivedFitOriginals(db, records, read);
  const evidence = records.map((row): ProgressiveFitEvidence => {
    const payload = originalFitPayload(row, archivedOriginals);
    const exclusion = steadySchemeExclusion(row.steady_scheme_status);
    return {
      ...(exclusion ? { steadySchemeExclusion: exclusion } : {}),
      attemptToken: String(row.attempt_token),
      resultAttemptId: String(row.result_attempt_id),
      resultId: String(row.result_id),
      lineageId: String(row.lineage_id),
      alpha: Number(row.aoa_deg),
      stage: Number(row.stage) as 2 | 3,
      signature: String(row.evidence_signature),
      payload,
      classification:
        row.classification as ProgressiveFitEvidence["classification"],
      review: row.review as ProgressiveFitEvidence["review"],
      interpretation:
        row.interpretation as ProgressiveFitEvidence["interpretation"],
      createdAt:
        row.evidence_created_at instanceof Date
          ? row.evidence_created_at.toISOString()
          : new Date(String(row.evidence_created_at)).toISOString(),
    };
  });
  const source = {
    predictionId,
    targetId: String(prediction.target_id),
    epochId: String(prediction.epoch_id),
    physical: prediction.physical as AnalysisPhysical,
    prediction: prediction.payload as Record<string, unknown>,
    evidence,
  };
  return {
    ...source,
    ...(archivedOriginals.size ? { archivedOriginals } : {}),
    signature: analysisContentHash({
      predictionId,
      evidence: evidence.map(({ payload, ...identity }) => identity),
    }),
  };
}

type StoredHistory = Omit<
  ProgressiveFitWireHistory,
  "coordinate" | "coefficients"
> & { sample_count: number };
type FitManifest = Omit<ProgressivePolarFitRequest, "histories"> & {
  kind: string;
  histories: StoredHistory[];
};

/** Rebuild the immutable model's request using its own membership, policy and verdicts.
 * Later reviews or a newer selected attempt belong to a new fit. This lookup has no write lease. */
export async function readHistoricalProgressiveFit(
  db: DB,
  modelId: string,
  reader?: AttemptEvidenceArchiveReader,
) {
  const [model] =
    await db.execute(sql`SELECT prediction_id, source_signature, request, response,
      ${requestedOrderModelSql()} AS requested_order
    FROM progressive_polar_models model WHERE id = ${modelId}`);
  if (!model) throw new Error("Stored progressive fit is missing");
  if (!model.requested_order) throw new Error("Stored progressive fit uses an excluded momentum scheme");
  const { kind, histories, ...manifest } = model.request as FitManifest;
  if (
    kind !== "progressive-fit-replay-manifest-v1" ||
    manifest.prior.prediction_id !== model.prediction_id
  )
    throw new Error(
      "Stored progressive fit manifest differs from its prediction",
    );
  const rows = await db.execute<FitAttemptRow>(sql`
    SELECT ${fitAttemptColumns} FROM progressive_polar_model_evidence member
    JOIN progressive_cfd_evidence receipt ON receipt.attempt_token = member.attempt_token AND receipt.result_attempt_id = member.result_attempt_id
    JOIN result_attempts result_attempt ON result_attempt.id = member.result_attempt_id
    WHERE member.model_id = ${modelId} ORDER BY member.result_attempt_id LIMIT 257
  `);
  const observations = [
    ...manifest.observations,
    ...histories.map((history) => history.observation),
  ];
  const expected = new Map(
    observations.map((observation) => [
      observation.attempt_id,
      observation.result_id,
    ]),
  );
  if (
    rows.length > 256 ||
    rows.length !== expected.size ||
    rows.some((row) => expected.get(row.result_attempt_id) !== row.result_id)
  )
    throw new Error("Stored progressive fit evidence membership changed");
  const originals = await archivedFitOriginals(db, rows, { reader });
  const bodies = new Map(
    rows.map((row) => [
      row.result_attempt_id,
      originalFitPayload(row, originals),
    ]),
  );
  const request: ProgressivePolarFitRequest = {
    ...manifest,
    histories: (() => {
      const inputs = histories.map(({ sample_count, ...history }) => ({
        history: history as ProgressiveFitWireHistory,
        payload: bodies.get(history.observation.attempt_id)!,
        sampleCount: sample_count,
      }));
      const derivations = deriveProgressiveFitHistories(inputs);
      return derivations.map((derivation, index) => {
        if (derivation.sampleCount !== inputs[index].sampleCount)
          throw new Error("Stored progressive fit history length changed");
        return derivation.history;
      });
    })(),
  };
  const response = model.response as ProgressivePolarFitResponse;
  const sourceSignature = String(model.source_signature);
  if (
    analysisContentHash({ source: sourceSignature, request, response }) !==
    modelId
  )
    throw new Error("Historical fit differs from its immutable model identity");
  return { request, response, sourceSignature };
}

/** Independent of the request builder and the cached geometry proof. Repeating
 * the same source filter at claim and commit cannot detect a dropped receipt.
 * Include excluded attempts. A reuse refers to its original receipt. Both
 * sides are unique on the key pair. One extra row makes overflow fail closed. */
function exactFitMembership(predictionId: SQL, modelId: SQL): SQL<boolean> {
  return sql<boolean>`(
    WITH expected AS (
      SELECT receipt.attempt_token, receipt.result_attempt_id
      FROM neuralfoil_predictions prior
      JOIN progressive_generation_targets scope ON scope.target_id=prior.target_id
      JOIN progressive_generations generation ON generation.id=scope.generation_id
        AND generation.epoch_id=prior.epoch_id AND NOT generation.benchmark_only
      JOIN progressive_work source_work ON source_work.generation_id=scope.generation_id
        AND source_work.target_id=scope.target_id
      JOIN progressive_cfd_units unit ON unit.work_id=source_work.id
      JOIN progressive_cfd_attempts attempt ON attempt.unit_id=unit.id
      JOIN progressive_cfd_evidence receipt ON receipt.attempt_token=attempt.token
      WHERE prior.id=${predictionId}
        AND (source_work.stage<>2 OR scope.recipes->'fast'->>'publication' IS DISTINCT FROM ${PROGRESSIVE_BENCHMARK_PUBLICATION})
      LIMIT 257
    ), recorded AS (
      SELECT attempt_token, result_attempt_id FROM progressive_polar_model_evidence
      WHERE model_id=${modelId} LIMIT 257
    )
    SELECT count(*) <= 256
      AND count(expected.attempt_token) = count(*)
      AND count(recorded.attempt_token) = count(*)
    FROM expected FULL JOIN recorded USING (attempt_token, result_attempt_id)
  )`;
}

export async function invalidateProgressiveFitPolicy(
  db: DB,
  policyId: string,
  options: { preserveCurrent?: boolean } = {},
): Promise<number> {
  if (!policyId.trim())
    throw new Error("A fit policy must have a stable identity");
  // Only test a model that would actually be retained for display. Ordinary
  // startup (preserveCurrent=false) and the idle claim path do no such scan.
  const fallback = options.preserveCurrent === false
    ? sql`(NULL, NULL)`
    : sql`(SELECT model.id, ${policyId}::text
        WHERE verification.source_geometry_compatible AND model.prediction_id=prediction.id
          AND ${requestedOrderModelSql()}
          AND ${exactFitMembership(sql`prediction.id`, sql`model.id`)})`;
  const updated = await db.execute(sql`
    UPDATE progressive_polar_fit_work work SET source_version = work.source_version + 1,
      state = 'pending', lease_token = NULL, lease_owner = NULL, lease_until = NULL,
      (policy_refresh_model_id, policy_refresh_policy_id) = ${fallback},
      model_id = NULL,
      attempts = 0, error = NULL, updated_at = clock_timestamp()
    FROM progressive_polar_models model
    LEFT JOIN progressive_polar_geometry_verifications verification
      ON verification.model_id = model.id AND verification.policy_version = ${SOURCE_GEOMETRY_POLICY_VERSION},
      neuralfoil_predictions prediction, calculation_epochs epoch
    WHERE coalesce(work.model_id, work.policy_refresh_model_id) = model.id AND prediction.id = work.prediction_id
      AND epoch.id = prediction.epoch_id AND epoch.current AND (
        (work.state = 'ready' AND model.response->'estimate'->>'policy_id' IS DISTINCT FROM ${policyId})
        OR (work.policy_refresh_model_id IS NOT NULL AND work.policy_refresh_policy_id IS DISTINCT FROM ${policyId})
      )
    RETURNING work.prediction_id
  `);
  return updated.length;
}

export async function claimProgressivePolarFit(
  db: DB,
  input: {
    owner: string;
    leaseSeconds: number;
    predictionId?: string;
    reviewedRefit?: { epoch: string; version: number };
    requireCfdEvidence?: boolean;
    currentCampaignEvidenceOnly?: boolean;
    requireSweeperEnabled?: boolean;
    archiveReader?: AttemptEvidenceArchiveReader;
  },
): Promise<ProgressiveFitLease | null> {
  if (
    !input.owner.trim() ||
    !Number.isInteger(input.leaseSeconds) ||
    input.leaseSeconds < 10 ||
    input.leaseSeconds > 3600
  )
    throw new Error("Invalid bounded progressive fit lease");
  const claim = await db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const [epoch] = await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
    );
    if (!epoch) throw new Error("Calculation epoch is missing");
    if (input.reviewedRefit && (!input.predictionId || input.reviewedRefit.epoch !== epoch.id ||
      !input.requireSweeperEnabled || !input.requireCfdEvidence || !input.currentCampaignEvidenceOnly))
      throw new Error("Reviewed fit scope changed");
    // Keep evidence admission behind lease eligibility. SQL predicate order alone
    // does not prevent receipt/reuse scans when every fit is ready or leased.
    // Recheck the live work row below when locking observes a concurrent lease.
    const [work] = await connection.execute(sql`
      WITH candidates AS MATERIALIZED (
        SELECT work.prediction_id, prediction.target_id
        FROM progressive_polar_fit_work work
        JOIN neuralfoil_predictions prediction ON prediction.id = work.prediction_id
        WHERE prediction.epoch_id = ${epoch.id}
          AND (NOT ${input.requireSweeperEnabled ?? false} OR (
            EXISTS (SELECT 1 FROM sweeper_state WHERE id = 1 AND enabled)
            AND NOT EXISTS (SELECT 1 FROM sync_api_settings WHERE remote_solver_enabled)))
          AND ${input.predictionId ? sql`prediction.id = ${input.predictionId}` : sql`true`}
          AND EXISTS (SELECT 1 FROM progressive_generation_targets scope JOIN progressive_generations generation ON generation.id = scope.generation_id
            WHERE scope.target_id = prediction.target_id AND generation.epoch_id = prediction.epoch_id)
          AND (work.state = 'pending'
            OR (work.state = 'leased' AND work.lease_until <= clock_timestamp())
            OR (work.state = 'ready' AND work.model_id IS NULL))
      )
      SELECT work.prediction_id, work.source_version, work.attempts
      FROM candidates prediction
      JOIN progressive_polar_fit_work work ON work.prediction_id = prediction.prediction_id
      WHERE ${input.reviewedRefit ? sql`work.source_version=${input.reviewedRefit.version}
          AND work.state='pending' AND work.attempts=0 AND work.lease_token IS NULL
          AND work.lease_owner IS NULL AND work.lease_until IS NULL AND work.model_id IS NULL
          AND work.policy_refresh_model_id IS NULL AND` : sql``}
        (work.state = 'pending'
        OR (work.state = 'leased' AND work.lease_until <= clock_timestamp())
        OR (work.state = 'ready' AND work.model_id IS NULL))
      ${
        input.requireCfdEvidence || input.currentCampaignEvidenceOnly
          ? sql`AND ((
        SELECT 1 FROM progressive_cfd_evidence receipt
        JOIN progressive_cfd_attempts attempt ON attempt.token=receipt.attempt_token
        JOIN progressive_cfd_units unit ON unit.id=attempt.unit_id
        JOIN progressive_work source_work ON source_work.id=unit.work_id
        JOIN progressive_generations generation ON generation.id=source_work.generation_id
        JOIN progressive_generation_targets source_scope
          ON source_scope.generation_id=generation.id AND source_scope.target_id=source_work.target_id
        ${
          input.currentCampaignEvidenceOnly
            ? sql`JOIN sim_campaigns campaign ON campaign.id=generation.campaign_id
          AND campaign.current_plan_revision_id=generation.plan_revision_id
          AND campaign.status IN ('active','attention','paused','completed')`
            : sql``
        }
        WHERE source_work.target_id=prediction.target_id
          AND generation.epoch_id=${epoch.id}
          AND generation.benchmark_only = false
          AND (source_work.stage=2 AND source_scope.recipes->'fast'->>'publication' = ${PROGRESSIVE_BENCHMARK_PUBLICATION}) IS NOT TRUE
          ${input.currentCampaignEvidenceOnly ? sql`AND generation.status<>'cancelled'` : sql``}
        LIMIT 1
      ) = 1 OR prediction.target_id IN (
        SELECT successor_work.target_id
        FROM progressive_cfd_evidence_reuses reuse
        JOIN progressive_cfd_attempts source_attempt ON source_attempt.token=reuse.source_attempt_token
        JOIN progressive_cfd_units source_unit ON source_unit.id=source_attempt.unit_id
        JOIN progressive_work source_work ON source_work.id=source_unit.work_id
        JOIN progressive_generations source_generation ON source_generation.id=source_work.generation_id
        JOIN progressive_generation_targets source_scope
          ON source_scope.generation_id=source_generation.id AND source_scope.target_id=source_work.target_id
        JOIN progressive_cfd_units successor ON successor.id=reuse.successor_unit_id
        JOIN progressive_work successor_work ON successor_work.id=successor.work_id
        JOIN progressive_generations successor_generation
          ON successor_generation.id=successor_work.generation_id
        JOIN sim_campaigns successor_campaign
          ON successor_campaign.id=successor_generation.campaign_id
        WHERE successor_generation.epoch_id=${epoch.id}
          AND successor_generation.status<>'cancelled'
          AND successor_generation.benchmark_only = false
          AND source_generation.benchmark_only = false
          AND (source_work.stage=2 AND source_scope.recipes->'fast'->>'publication' = ${PROGRESSIVE_BENCHMARK_PUBLICATION}) IS NOT TRUE
          ${
            input.currentCampaignEvidenceOnly
              ? sql`AND successor_campaign.current_plan_revision_id=successor_generation.plan_revision_id
            AND successor_campaign.status IN ('active','attention','paused','completed')`
              : sql``
          }
      ))`
          : sql``
      }
      ORDER BY work.updated_at, work.prediction_id LIMIT 1 FOR UPDATE OF work SKIP LOCKED
    `);
    if (!work) return null;
    if (Number(work.attempts) >= 3) {
      await connection.execute(sql`
        UPDATE progressive_polar_fit_work SET state = 'gap', error = 'bounded fit delivery attempts exhausted',
          lease_token = NULL, lease_owner = NULL, lease_until = NULL WHERE prediction_id = ${work.prediction_id}
      `);
      return null;
    }
    const token = randomUUID();
    await connection.execute(sql`
      UPDATE progressive_polar_fit_work SET state = 'leased', lease_token = ${token}, lease_owner = ${input.owner},
        lease_until = clock_timestamp() + ${input.leaseSeconds} * interval '1 second', attempts = attempts + 1,
        error = NULL WHERE prediction_id = ${work.prediction_id}
    `);
    return {
      predictionId: String(work.prediction_id),
      sourceVersion: Number(work.source_version),
      token,
      owner: input.owner,
    };
  });
  if (!claim) return null;
  try {
    const source = await readProgressiveFitSource(db, claim.predictionId, input.archiveReader);
    return { ...claim, source };
  } catch (error) {
    if (error instanceof ProgressiveFitSourceError) {
      await db.execute(sql`
        UPDATE progressive_polar_fit_work SET state = 'gap', error = ${error.message},
          policy_refresh_model_id = NULL, policy_refresh_policy_id = NULL,
          lease_token = NULL, lease_owner = NULL, lease_until = NULL
        WHERE prediction_id = ${claim.predictionId} AND state = 'leased' AND lease_token = ${claim.token}
          AND lease_owner = ${claim.owner} AND source_version = ${claim.sourceVersion}
      `);
      return null;
    }
    await failProgressivePolarFit(db, claim, String(error));
    throw new ProgressiveFitPreparationError(String(error), { cause: error });
  }
}

function sameJson(left: unknown, right: unknown): boolean {
  return canonicalAnalysisJson(left) === canonicalAnalysisJson(right);
}

function objectRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function exactFullHistorySamples(
  payload: Record<string, unknown>,
  history: ProgressiveFitWireHistory,
) {
  const physical = history.coordinate_kind === "physical_time";
  if (history.coordinate_kind !== "physical_time" && history.coordinate_kind !== "iteration")
    throw new Error("Polar history has an unknown coordinate kind");
  const raw = objectRecord(payload[physical ? "force_history" : "steady_history"]);
  const coordinateValue = raw?.[physical ? "t" : "iterations"];
  const channels = raw ? [raw.cl, raw.cd, raw.cm] : [];
  if (
    !raw ||
    !Array.isArray(coordinateValue) ||
    channels.length !== 3 ||
    !channels.every(Array.isArray) ||
    (channels as unknown[][]).some(
      (channel) => channel.length !== coordinateValue.length,
    ) ||
    coordinateValue.length < PROGRESSIVE_FIT_MIN_RETAINED_HISTORY_SAMPLES
  )
    throw new Error("Polar history has no exact stored coefficient samples");
  const rawChannels = channels as unknown[][];
  const coordinate = coordinateValue.map((value) =>
    typeof value === "number" ? value : Number.NaN,
  );
  if (
    !coordinate.every(Number.isFinite) ||
    coordinate.some((value, index) => index > 0 && value <= coordinate[index - 1])
  )
    throw new Error("Polar history coordinates are not ordered exact samples");
  const coefficients = coordinate.map((_, index) => {
    const row = rawChannels.map((channel) =>
      typeof channel[index] === "number" ? channel[index] : Number.NaN,
    );
    if (!row.every(Number.isFinite))
      throw new Error("Polar history coefficients are not exact finite samples");
    return row as ProgressiveCoefficientVector;
  });
  if (history.artifact_sha256 !== analysisContentHash(raw))
    throw new Error("Polar history samples differ from their immutable source");

  let windowStart: number | null = null;
  if (!physical) {
    const window = objectRecord(raw.window);
    const start = window?.start_iter;
    const end = window?.end_iter;
    if (
      typeof start !== "number" ||
      !Number.isFinite(start) ||
      typeof end !== "number" ||
      !Number.isFinite(end) ||
      end < start ||
      start < coordinate[0] ||
      end > coordinate.at(-1)! ||
      history.informative_start !== start
    )
      throw new Error("Steady history window differs from its immutable payload");
    windowStart = start;
  }
  return { coordinate, coefficients, windowStart };
}

/** Derive the only bounded wire representation permitted for a joint fit.
 * Full source arrays are always hashed and validated before a steady suffix
 * may be selected. URANS histories remain complete; steady histories retain
 * the last sample at or before the immutable start and at least four samples. */
export function deriveProgressiveFitHistories(
  inputs: ReadonlyArray<{
    history: ProgressiveFitWireHistory;
    payload: Record<string, unknown>;
  }>,
): ProgressiveFitHistoryDerivation[] {
  const full = inputs.map(({ history, payload }) => ({
    history,
    payload,
    samples: exactFullHistorySamples(payload, history),
  }));
  const fullCount = full.reduce(
    (total, item) => total + item.samples.coordinate.length,
    0,
  );
  const overBudget = fullCount > PROGRESSIVE_FIT_HISTORY_SAMPLE_LIMIT;
  const derivations = full.map(({ history, samples }) => {
    const requestedOffset = history.sample_offset;
    if (
      requestedOffset !== undefined &&
      (!Number.isInteger(requestedOffset) || requestedOffset < 0)
    )
      throw new Error("Invalid progressive fit history sample offset");

    let offset = 0;
    if (overBudget && history.coordinate_kind === "iteration") {
      let lastAtOrBeforeStart = 0;
      while (
        lastAtOrBeforeStart + 1 < samples.coordinate.length &&
        samples.coordinate[lastAtOrBeforeStart + 1] <= samples.windowStart!
      )
        lastAtOrBeforeStart++;
      offset = Math.min(
        lastAtOrBeforeStart,
        samples.coordinate.length - PROGRESSIVE_FIT_MIN_RETAINED_HISTORY_SAMPLES,
      );
    }
    if (requestedOffset !== undefined && requestedOffset !== (offset || undefined))
      throw new Error("Progressive fit history sample offset is not canonical");
    if (!overBudget && requestedOffset !== undefined)
      throw new Error("Progressive fit history sample offset is not permitted under budget");
    if (overBudget && history.coordinate_kind === "physical_time" && requestedOffset !== undefined)
      throw new Error("Progressive fit history sample offset applies only to steady history");

    const { coordinate: _coordinate, coefficients: _coefficients, sample_offset: _sampleOffset, ...metadata } = history;
    const wire: ProgressiveFitWireHistory = {
      ...metadata,
      coordinate: samples.coordinate.slice(offset),
      coefficients: samples.coefficients.slice(offset),
      ...(offset ? { sample_offset: offset } : {}),
    };
    return {
      history: wire,
      fullCoordinate: samples.coordinate,
      fullCoefficients: samples.coefficients,
      sampleCount: samples.coordinate.length,
      sampleOffset: offset || null,
    };
  });
  if (
    derivations.reduce((total, item) => total + item.history.coordinate.length, 0) >
    PROGRESSIVE_FIT_HISTORY_SAMPLE_LIMIT
  )
    throw new Error(PROGRESSIVE_FIT_HISTORY_OVERFLOW_ERROR);
  return derivations;
}

function exactObservation(
  source: ProgressiveFitSource,
  observation: ProgressivePolarObservation,
): ProgressiveFitEvidence {
  const row = source.evidence.find(
    (item) => item.resultAttemptId === observation.attempt_id,
  );
  if (
    !row ||
    observation.result_id !== row.resultId ||
    observation.lineage_id !== row.lineageId ||
    observation.target_signature !== source.targetId ||
    observation.branch !== source.physical.branch ||
    observation.alpha !== row.alpha ||
    observation.method !==
      (row.stage === 2 ? "openfoam_fast" : "openfoam_precise")
  )
    throw new Error(
      "Polar observation differs from its exact physical evidence source",
    );
  if (row.steadySchemeExclusion &&
      (observation.eligible !== false || (observation.exclusion_reason !== row.steadySchemeExclusion &&
        !(observation.exclusion_reason === "ambiguous-rans-force-generation" && hasAmbiguousRansForceGeneration(row.payload))) ||
        observation.coefficients != null || observation.standard_error != null))
    throw new Error(`Polar observation overstates its evidence eligibility: ${row.steadySchemeExclusion}`);
  if (
    observation.eligible &&
    row.payload.unsteady !== true &&
    !["urans_precalc", "urans_full"].includes(String(row.payload.fidelity)) &&
    hasAmbiguousRansForceGeneration(row.payload)
  )
    throw new Error(
      "Polar observation overstates its evidence eligibility: ambiguous-rans-force-generation",
    );
  if (
    observation.eligible &&
    (observation.exclusion_reason ||
      !progressiveEvidencePreservesGeometry(source.physical, row.payload) ||
      ["exclude", "defer"].includes(row.review?.verdict ?? "") ||
      row.classification?.state === "superseded_by_urans" ||
      row.classification?.reasons.some((reason) =>
        ["non-physical-coefficients", "non-positive-drag"].includes(reason),
      ) ||
      ["infrastructure", "deterministic_mesh", "material_domain"].includes(
        String(row.payload.failure_disposition),
      ) ||
      (observation.numerical_convergence === "converged" &&
        row.payload.converged !== true))
  )
    throw new Error("Polar observation overstates its evidence eligibility");
  if (
    observation.accepted_cfd != null &&
    observation.accepted_cfd !== (row.classification?.state === "accepted")
  )
    throw new Error("Polar observation changes its recorded CFD acceptance");
  return row;
}

function validateFitInput(
  source: ProgressiveFitSource,
  request: ProgressivePolarFitRequest,
) {
  if (
    request.policy.uncertified_fast_bias_std != null &&
    [
      ...request.observations,
      ...request.histories.map((history) => history.observation),
    ].some(
      (observation) =>
        observation.eligible && typeof observation.accepted_cfd !== "boolean",
    )
  )
    throw new Error("Bias policy requires exact source acceptance metadata");
  const accounted = new Set([
    ...request.observations.map((row) => row.attempt_id),
    ...request.histories.map((row) => row.observation.attempt_id),
  ]);
  if (source.evidence.some((row) => !accounted.has(row.resultAttemptId)))
    throw new Error(
      "Polar fit must account for every source attempt or explain its exclusion",
    );
  if (
    request.prior.prediction_id !== source.predictionId ||
    request.prior.target_signature !== source.targetId ||
    request.prior.branch !== source.physical.branch ||
    !sameJson(request.prior.alpha, source.prediction.alpha) ||
    !sameJson(request.prior.coefficients, source.prediction.coefficients) ||
    !sameJson(request.prior.provenance, {
      model: source.prediction.model,
      geometry_fit: source.prediction.geometry_fit,
      geometry_provenance: source.prediction.geometry_provenance,
    })
  )
    throw new Error(
      "Polar fit prior differs from the stored NeuralFoil prediction",
    );
  for (const observation of request.observations) {
    const evidence = exactObservation(source, observation);
    if (
      observation.eligible &&
      !sameJson(observation.coefficients, [
        evidence.payload.cl,
        evidence.payload.cd,
        evidence.payload.cm,
      ])
    )
      throw new Error(
        "Polar point values differ from their immutable evidence",
      );
  }
  const historyInputs: Array<{
    history: ProgressiveFitWireHistory;
    payload: Record<string, unknown>;
  }> = [];
  for (const history of request.histories) {
    const evidence = exactObservation(source, history.observation);
    if (evidence.steadySchemeExclusion)
      throw new Error("Polar history cannot use an excluded momentum scheme");
    if (
      history.correlation_time !== null &&
      (history.correlation_time !== evidence.interpretation?.maxIatSeconds ||
        history.correlation_evidence_id !== evidence.interpretation.id)
    )
      throw new Error(
        "History correlation time has no matching stored interpretation evidence",
      );
    historyInputs.push({
      history: history as ProgressiveFitWireHistory,
      payload: evidence.payload,
    });
  }
  const derivations = deriveProgressiveFitHistories(historyInputs);
  request.histories.forEach((history, index) => {
    if (!sameJson(history, derivations[index].history))
      throw new Error("Polar history samples differ from their immutable source");
  });
  return derivations;
}

function validateFitOutput(
  request: ProgressivePolarFitRequest,
  response: ProgressivePolarFitResponse,
) {
  const estimate = response.estimate;
  if (
    response.epoch_id !== request.epoch_id ||
    response.lease_token !== request.lease_token ||
    !/^[a-f0-9]{64}$/.test(response.request_signature) ||
    !/^[a-f0-9]{64}$/.test(estimate.signature) ||
    estimate.version !==
      (request.policy.lineage_conflict_probability != null
        ? "progressive-polar-gp-v4"
        : request.policy.uncertified_fast_bias_std == null
          ? "progressive-polar-gp-v2"
          : "progressive-polar-gp-v3") ||
    estimate.kind !== "estimate" ||
    estimate.target_signature !== request.prior.target_signature ||
    estimate.branch !== request.prior.branch ||
    estimate.prior_prediction_id !== request.prior.prediction_id ||
    estimate.policy_id !== request.policy.policy_id ||
    estimate.calibration_status !== request.policy.calibration_status ||
    estimate.validation_id !== (request.policy.validation_id ?? null) ||
    !sameJson(estimate.alpha, request.prior.alpha) ||
    estimate.interval.interpretation !== "conditional_model_uncertainty" ||
    estimate.interval.probability !== 0.95
  )
    throw new Error("Fitted polar response differs from its exact request");
  const observationIds = new Set<string>();
  const observedAngles = new Set<number>();
  for (const contributor of estimate.contributors) {
    if (observationIds.has(contributor.observation_id))
      throw new Error("Fitted polar contains duplicate contributors");
    observationIds.add(contributor.observation_id);
    const direct = request.observations.find(
      (row) => row.observation_id === contributor.observation_id,
    );
    const history = request.histories.find(
      (row) =>
        row.observation.attempt_id === contributor.attempt_id &&
        row.observation.method === contributor.method &&
        (row.coordinate_kind === "iteration"
          ? contributor.window == null
          : contributor.window &&
            contributor.window[0] >= row.informative_start &&
            contributor.window[1] > contributor.window[0] &&
            row.coordinate.includes(contributor.window[0]) &&
            row.coordinate.includes(contributor.window[1])),
    );
    const original = direct ?? history?.observation;
    if (
      !original?.eligible ||
      original.result_id !== contributor.result_id ||
      original.attempt_id !== contributor.attempt_id ||
      original.method !== contributor.method ||
      original.numerical_convergence !== contributor.numerical_convergence ||
      contributor.statistical_certification !==
        (history?.coordinate_kind === "iteration"
          ? "numerical_iterations_only"
          : original.statistical_certification)
    )
      throw new Error("Fitted polar contributor has no exact eligible source");
    observedAngles.add(original.alpha);
  }
  validatePolarConflictDiagnostics(request, estimate);
  const acquisition = estimate.acquisition;
  const hasEvidence = estimate.contributors.length > 0;
  if (
    !acquisition ||
    acquisition.version !== "fixed-posterior-coverage-v1" ||
    acquisition.method !== "openfoam_fast" ||
    acquisition.noise_assumption !==
      "policy_floor_or_median_fast_observation" ||
    acquisition.status !== (hasEvidence ? "available" : "no_eligible_cfd") ||
    !Array.isArray(acquisition.candidates) ||
    !sameJson(
      acquisition.candidates.map((candidate) => candidate.alpha),
      hasEvidence
        ? estimate.alpha.filter((alpha) => !observedAngles.has(alpha))
        : [],
    ) ||
    (hasEvidence
      ? !Array.isArray(acquisition.prospective_noise_std) ||
        acquisition.prospective_noise_std.length !== 3 ||
        acquisition.prospective_noise_std.some(
          (value, index) =>
            !Number.isFinite(value) ||
            value < request.policy.fast_noise_floor[index],
        )
      : acquisition.prospective_noise_std !== null)
  )
    throw new Error(
      "Fitted polar has an incompatible acquisition scope or noise policy",
    );
  for (const candidate of acquisition.candidates) {
    const parts = [
      candidate.covariance_reduction_fraction,
      candidate.coverage_reduction_fraction,
    ];
    if (
      parts.some(
        (part) =>
          !Array.isArray(part) ||
          part.length !== 3 ||
          part.some(
            (value) => !Number.isFinite(value) || value < 0 || value > 1,
          ),
      ) ||
      !Number.isFinite(candidate.integrated_variance_reduction_fraction)
    )
      throw new Error(
        "Fitted polar has invalid acquisition uncertainty reductions",
      );
    const sums = parts[0].map((value, index) => value + parts[1][index]);
    if (
      sums.some((value) => value > 1 + 1e-8) ||
      Math.abs(
        candidate.integrated_variance_reduction_fraction -
          sums.reduce((total, value) => total + value, 0) / 3,
      ) > 1e-8
    )
      throw new Error(
        "Acquisition score does not match its whole-curve components",
      );
  }
  const methods = new Set(estimate.contributors.map((row) => row.method));
  const best = methods.has("openfoam_precise")
    ? "openfoam_precise"
    : methods.has("openfoam_fast")
      ? "openfoam_fast"
      : "neuralfoil";
  const neuralfoilFallback =
    estimate.publication?.primary_method === "neuralfoil" &&
    estimate.publication.status === "preliminary" &&
    estimate.publication.reason === "conflicting_sparse_fast_cfd_trend" &&
    estimate.publication.matched_full_polar_reference === false;
  if (
    (estimate.best_method !== best && !neuralfoilFallback) ||
    !estimate.curves.composite ||
    !sameJson(
      Object.keys(estimate.curves).sort(),
      ["composite", ...methods].sort(),
    )
  )
    throw new Error("Fitted polar overstates its contributing methods");
  for (const curve of Object.values(estimate.curves)) {
    for (const matrix of [curve.coefficients, curve.lower, curve.upper]) {
      if (
        matrix.length !== estimate.alpha.length ||
        matrix.some(
          (row) =>
            row.length !== 3 || !row.every(Number.isFinite) || row[1] <= 0,
        )
      )
        throw new Error(
          "Fitted polar contains invalid coefficients or uncertainty bounds",
        );
    }
    if (
      curve.coefficients.some((row, angle) =>
        row.some(
          (value, channel) =>
            curve.lower[angle][channel] > value ||
            curve.upper[angle][channel] < value,
        ),
      )
    )
      throw new Error(
        "Fitted polar uncertainty does not contain its central curve",
      );
  }
}

export async function storeProgressivePolarFit(
  db: DB,
  lease: ProgressiveFitLease,
  request: ProgressivePolarFitRequest,
  response: ProgressivePolarFitResponse,
): Promise<string> {
  if (
    request.epoch_id !== lease.source.epochId ||
    request.lease_token !== lease.token
  )
    throw new Error("Fitted polar delivery changed its lease identity");
  validateFitInput(lease.source, request);
  validateFitOutput(request, response);
  const id = analysisContentHash({
    source: lease.source.signature,
    request,
    response,
  });
  const membership = exactFitMembership(sql`${lease.predictionId}`, sql`${id}`);
  const stored = await db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const [epoch] = await connection.execute(
      sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`,
    );
    if (epoch?.id !== lease.source.epochId)
      throw new Error("Obsolete fitted polar calculation epoch");
    const [work] = await connection.execute(sql`
      SELECT *, lease_until > clock_timestamp() AS lease_live FROM progressive_polar_fit_work WHERE prediction_id = ${lease.predictionId} FOR UPDATE
    `);
    if (work?.state === "ready" && work.model_id === id) {
      const [proof] = await connection.execute(sql`SELECT ${membership} AS complete,
        ${requestedOrderModelSql()} AS requested_order
        FROM progressive_polar_models model WHERE model.id=${id}`);
      if (proof?.requested_order !== true)
        throw new Error("Cannot replay a fitted polar with an excluded momentum scheme");
      if (proof.complete === true) return id;
      // Old writers could omit ordinary FAST rows whose publication flag
      // was absent. Retire only this locked pointer, preserving its history.
      await connection.execute(sql`
        UPDATE progressive_polar_fit_work SET state='pending', source_version=source_version+1,
          model_id=NULL, policy_refresh_model_id=NULL, policy_refresh_policy_id=NULL,
          lease_token=NULL, lease_owner=NULL, lease_until=NULL, attempts=0, error=NULL, updated_at=clock_timestamp()
        WHERE prediction_id=${lease.predictionId} AND model_id=${id} AND state='ready'
      `);
      return null;
    }
    if (
      !work ||
      work.state !== "leased" ||
      work.lease_token !== lease.token ||
      work.lease_owner !== lease.owner ||
      Number(work.source_version) !== lease.sourceVersion ||
      !work.lease_live
    )
      throw new Error("Obsolete or expired fitted polar lease");
    if (
      work.policy_refresh_policy_id != null &&
      work.policy_refresh_policy_id !== request.policy.policy_id
    )
      throw new Error("Fitted polar does not use its requested refresh policy");
    const current = await sourceForPrediction(connection, lease.predictionId, {
      prepared: lease.source.archivedOriginals ?? new Map(),
    });
    if (current.signature !== lease.source.signature)
      throw new Error("Fitted polar evidence changed during calculation");
    const validatedHistories = validateFitInput(current, request);
    const manifest = {
      kind: "progressive-fit-replay-manifest-v1",
      ...request,
      histories: validatedHistories.map(
        ({ history, sampleCount }) => {
          const {
            coordinate: _coordinate,
            coefficients: _coefficients,
            sample_offset: sampleOffset,
            ...metadata
          } = history;
          return {
            ...metadata,
            sample_count: sampleCount,
            ...(sampleOffset === undefined
              ? {}
              : { sample_offset: sampleOffset }),
          };
        },
      ),
    };
    await connection.execute(sql`
      INSERT INTO progressive_polar_models(id, prediction_id, source_signature, request, response)
      VALUES (${id}, ${lease.predictionId}, ${current.signature}, ${canonicalAnalysisJson(manifest)}::jsonb, ${canonicalAnalysisJson(response)}::jsonb)
      ON CONFLICT (id) DO NOTHING
    `);
    await connection.execute(sql`INSERT INTO progressive_polar_geometry_verifications(model_id,policy_version,source_geometry_compatible)
      VALUES(${id},${SOURCE_GEOMETRY_POLICY_VERSION},true) ON CONFLICT (model_id,policy_version) DO NOTHING`);
    const [verification] =
      await connection.execute(sql`SELECT source_geometry_compatible FROM progressive_polar_geometry_verifications
      WHERE model_id=${id} AND policy_version=${SOURCE_GEOMETRY_POLICY_VERSION}`);
    if (verification?.source_geometry_compatible !== true)
      throw new Error("Fitted polar lacks source-geometry verification");
    for (const evidence of current.evidence) {
      await connection.execute(sql`
        INSERT INTO progressive_polar_model_evidence(model_id, attempt_token, result_attempt_id)
        VALUES (${id}, ${evidence.attemptToken}, ${evidence.resultAttemptId}) ON CONFLICT DO NOTHING
      `);
    }
    const [published] = await connection.execute(sql`
      UPDATE progressive_polar_fit_work SET state = 'ready', model_id = ${id},
        policy_refresh_model_id = NULL, policy_refresh_policy_id = NULL, error = NULL,
        lease_token = NULL, lease_owner = NULL, lease_until = NULL, updated_at = clock_timestamp()
      WHERE prediction_id = ${lease.predictionId} AND ${membership}
      RETURNING prediction_id
    `);
    if (!published)
      throw new Error("Fitted polar membership differs from current CFD receipts");
    return id;
  });
  // Report the replay failure after committing the withdrawal.
  if (!stored)
    throw new Error("Requeued a fitted polar with obsolete CFD membership");
  return stored;
}

export async function failProgressivePolarFit(
  db: DB,
  lease: Omit<ProgressiveFitLease, "source">,
  error: string,
): Promise<boolean> {
  const changed = await db.execute(sql`
    UPDATE progressive_polar_fit_work SET state = CASE WHEN attempts < 3 THEN 'pending' ELSE 'gap' END,
      error = ${error.slice(0, 4000)}, lease_token = NULL, lease_owner = NULL, lease_until = NULL, updated_at = clock_timestamp()
    WHERE prediction_id = ${lease.predictionId} AND state = 'leased' AND lease_token = ${lease.token}
      AND lease_owner = ${lease.owner} AND source_version = ${lease.sourceVersion}
    RETURNING prediction_id
  `);
  return changed.length > 0;
}
