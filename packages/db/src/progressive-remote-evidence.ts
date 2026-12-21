import {
  freezeProgressiveReport,
  recheckRemoteReportMember,
  resolveStoredProgressiveReport,
  verifiedProgressiveReportMember,
} from "./progressive-report-reader";
import { sql } from "drizzle-orm";
import { AsyncLocalStorage } from "node:async_hooks";
import type { DB } from "./client";
import { analysisContentHash } from "./analysis-target";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";
import {
  resolveProgressiveReportedPoint,
  resolveValidatedProgressivePoint,
  progressiveReportedPointSourceSets,
  type progressiveReportedPointSources,
  validateStoredProgressiveReport,
  type ProgressiveRemoteReport,
} from "./progressive-remote-report";
import { progressiveRemotePointProjection } from "./progressive-remote-point-projection";
import { assertFastPilotPoint } from "../../engine-client/src/fast-wake-hold";

export interface ProgressiveRemoteEvidenceReference {
  sequence: number;
  reportContentSignature: string;
  pointContentSignature: string;
}

export class ProgressiveRemoteEvidenceConflict extends Error {}

// Only the server prepares these reference objects. The HTTP caller supplies
// identifiers, never the reusable authenticated body. The database rechecks
// dispatch ownership and the immutable sequence/signature on every use.
type EvidenceInput = {
  solverId: string;
  promiseId: string;
  engineJobId: string;
  aoaDeg: number;
  engineCaseSlug: string | null;
  progressiveEvidence?: ProgressiveRemoteEvidenceReference;
};
type PointSource = ReturnType<typeof resolveProgressiveReportedPoint> & {
  envelope: ReturnType<typeof verifyProgressiveRemoteExecution>;
  report: ProgressiveRemoteReport;
};
type VerifiedMember = NonNullable<
  ReturnType<typeof verifiedProgressiveReportMember>
>;
interface PreparedSource {
  source: PointSource;
  validated: Awaited<ReturnType<typeof validateStoredProgressiveReport>>;
  signature: string;
  applicationSha256: string;
  storage: { member?: VerifiedMember; version: string };
}
export interface PreparedEvidenceReportProof {
  readonly report: Readonly<
    Pick<ProgressiveRemoteReport, "executionId" | "sequence">
  >;
  readonly signature: string;
  readonly storage: Readonly<{
    member?: Readonly<{
      bundleId: string;
      identity: Readonly<VerifiedMember["identity"]>;
    }>;
    version: string;
  }>;
}
const preparedReports = new WeakMap<
  ProgressiveRemoteEvidenceReference,
  PreparedSource
>();

type PreparedBody = Pick<PreparedSource, "validated" | "storage">;
const preparationBodies = new AsyncLocalStorage<{ open: boolean; bodies: Map<string, PreparedBody> }>();

/** One retention preparation only. These are authenticated bytes, never cached
 * ownership: every receipt still checks its current dispatch, point and pin. */
export async function withSharedProgressiveRemoteEvidencePreparation<T>(action: () => Promise<T>) {
  const scope = { open: true, bodies: new Map<string, PreparedBody>() };
  try { return await preparationBodies.run(scope, action); }
  finally { scope.open = false; scope.bodies.clear(); }
}

/** Only the private prepared-reference map can supply this validation. */
export function preparedProgressiveRemoteEvidenceValidation(reference: ProgressiveRemoteEvidenceReference) {
  return preparedReports.get(reference)?.validated;
}

function freezeAssignment(value: unknown): void {
  if (!value || typeof value !== "object" || Object.isFrozen(value)) return;
  for (const child of Object.values(value)) freezeAssignment(child);
  Object.freeze(value);
}

function evidenceIdentity(input: EvidenceInput) {
  return [input.solverId, input.promiseId, input.engineJobId, input.aoaDeg, input.engineCaseSlug,
    input.progressiveEvidence?.sequence, input.progressiveEvidence?.reportContentSignature,
    input.progressiveEvidence?.pointContentSignature];
}

export function freezePreparedProgressiveReportSources(report: ProgressiveRemoteReport) {
  freezeProgressiveReport(report);
  const sets = report.result ? progressiveReportedPointSourceSets(report.result) : undefined;
  if (sets) {
    for (const sources of Object.values(sets)) {
      for (const source of sources) Object.freeze(source);
      Object.freeze(sources);
    }
    Object.freeze(sets);
  }
  return sets;
}

/** Release the decoded body and retain only its validated storage identity.
 * This is proof of immutable bytes, never permission to use those bytes. */
export function takePreparedEvidenceReportProof(
  reference: ProgressiveRemoteEvidenceReference,
): PreparedEvidenceReportProof {
  const prepared = preparedReports.get(reference);
  if (!prepared)
    throw new ProgressiveRemoteEvidenceConflict("No prepared report proof");
  preparedReports.delete(reference);
  const member = prepared.storage.member;
  return Object.freeze({
    report: Object.freeze({
      executionId: prepared.source.report.executionId,
      sequence: prepared.source.report.sequence,
    }),
    signature: prepared.signature,
    storage: Object.freeze({
      version: prepared.storage.version,
      ...(member
        ? {
            member: Object.freeze({
              bundleId: member.bundleId,
              identity: Object.freeze({ ...member.identity }),
            }),
          }
        : {}),
    }),
  });
}

// Replacements of a warm report (including normalization or archival) must
// prepare again. A normalized result is itself immutable and content-addressed.
const rowVersion = sql`concat(tableoid::text, '/', xmin::text, '/', ctid::text)`;

/** Recheck the small storage identity; writable settlement pins it until commit. */
export async function pinPreparedProgressiveRemoteReport(
  db: DB,
  report: Pick<ProgressiveRemoteReport, "executionId" | "sequence">,
  signature: string,
  version: string,
  member?: VerifiedMember,
) {
  // Retention also authenticates sources in read-only preflight transactions.
  // Keep the exact row/member checks there, and retain locks for writable use.
  const [access] = await db.execute(sql`SELECT current_setting('transaction_read_only') AS read_only`);
  const [row] = await db.execute(sql`SELECT 1 FROM progressive_remote_reports
    WHERE sim_job_id=${report.executionId}::uuid AND sequence=${report.sequence}
      AND content_signature=${signature} AND ${rowVersion}=${version}
      ${access?.read_only === "on" ? sql`` : sql`FOR SHARE`}`);
  if (!row) return false;
  if (!member) return true;
  // In writable use the locked report pins its archive pointer; the immutable
  // bundle/member rows supply the exact generation and byte identity.
  return recheckRemoteReportMember(db, member);
}

async function stillStored(db: DB, prepared: PreparedSource) {
  return pinPreparedProgressiveRemoteReport(db, prepared.source.report, prepared.signature,
    prepared.storage.version, prepared.storage.member);
}

type PreparedReportRead = (db: DB, executionId: string, reference: ProgressiveRemoteEvidenceReference) => Promise<{
  report: ProgressiveRemoteReport;
  sources: ReturnType<typeof progressiveReportedPointSources>;
} | undefined>;
const preparedReportReads = new AsyncLocalStorage<PreparedReportRead>();

/** Only an outer server operation supplies already authenticated frozen bodies. */
export function withPreparedProgressiveRemoteEvidenceReports<T>(read: PreparedReportRead, action: () => Promise<T>) {
  return preparedReportReads.run(read, action);
}

export function recheckPreparedEvidenceReport(db: DB, reference: ProgressiveRemoteEvidenceReference) {
  const prepared = preparedReports.get(reference);
  return prepared ? stillStored(db, prepared) : Promise.resolve(false);
}

export function preparedProgressiveRemoteEvidenceApplicationSha256(
  reference: ProgressiveRemoteEvidenceReference | undefined,
) {
  return reference ? preparedReports.get(reference)?.applicationSha256 : undefined;
}

export function prepareProgressiveRemoteEvidence(db: DB, input: EvidenceInput) {
  if (input.progressiveEvidence)
    preparedReports.delete(input.progressiveEvidence);
  return resolveEvidence(db, input, true);
}

export function resolveProgressiveRemoteEvidence(db: DB, input: EvidenceInput) {
  return resolveEvidence(db, input, false);
}

async function resolveEvidence(
  db: DB,
  input: EvidenceInput,
  prepare: boolean,
): Promise<PointSource | null> {
  const scope = prepare ? preparationBodies.getStore() : undefined;
  const originalReference = input.progressiveEvidence;
  const originalIdentity = scope ? evidenceIdentity(input) : undefined;
  const [assigned] = await db.execute(sql`
    SELECT promise.request_payload, dispatch.sim_job_id, dispatch.solver_id,
      dispatch.content_signature, dispatch.envelope, solver.revoked_at
    FROM sync_sweep_promises promise LEFT JOIN progressive_remote_dispatches dispatch ON dispatch.promise_id = promise.id
    LEFT JOIN registered_remote_solvers solver ON solver.id = dispatch.solver_id
    WHERE promise.id = ${input.promiseId}::uuid
  `);
  if (!assigned?.sim_job_id) {
    if (
      input.progressiveEvidence ||
      (assigned?.request_payload as Record<string, unknown> | null)
        ?.executionContract === "progressive-cfd-v1"
    )
      throw new ProgressiveRemoteEvidenceConflict(
        "Progressive evidence has no exact stored dispatch",
      );
    return null;
  }
  const reference = input.progressiveEvidence;
  if (
    !reference ||
    !Number.isSafeInteger(reference.sequence) ||
    reference.sequence < 1 ||
    !/^[a-f0-9]{64}$/.test(reference.reportContentSignature) ||
    !/^[a-f0-9]{64}$/.test(reference.pointContentSignature)
  )
    throw new ProgressiveRemoteEvidenceConflict(
      "Progressive evidence requires its exact report and point signatures",
    );
  if (
    assigned.solver_id !== input.solverId ||
    assigned.sim_job_id !== input.engineJobId ||
    assigned.revoked_at !== null
  )
    throw new ProgressiveRemoteEvidenceConflict(
      "Progressive evidence sender does not own this execution",
    );
  const envelope = verifyProgressiveRemoteExecution(assigned.envelope, {
    solverId: input.solverId,
    promiseId: input.promiseId,
    executionId: input.engineJobId,
    contentSignature: String(assigned.content_signature),
  });
  const prepared = preparedReports.get(reference);
  if (prepared) {
    const { source } = prepared;
    if (
      source.report.assignmentSignature !== envelope.contentSignature ||
      source.report.solverId !== input.solverId ||
      source.report.promiseId !== input.promiseId ||
      source.report.executionId !== input.engineJobId ||
      source.report.sequence !== reference.sequence ||
      prepared.signature !== reference.reportContentSignature ||
      source.contentSignature !== reference.pointContentSignature ||
      source.point.aoa_deg !== input.aoaDeg ||
      (source.point.case_slug ?? null) !== input.engineCaseSlug ||
      !(await stillStored(db, prepared))
    )
      throw new ProgressiveRemoteEvidenceConflict(
        "Prepared point owner or exact signed report source changed",
      );
    assertFastPilotPoint(envelope.request, envelope.scope, source.point, source.report.result?.mesh_recovery_version);
    return { ...source, envelope };
  }
  const operation = !prepare && await preparedReportReads.getStore()?.(db, input.engineJobId, reference);
  if (operation) {
    const report = operation.report;
    const candidates = operation.sources.filter(({ polar, point }) =>
      polar.speed === envelope.request.speeds![0] && polar.chord === envelope.request.chord_lengths![0] &&
      point.aoa_deg === input.aoaDeg && (point.case_slug ?? null) === input.engineCaseSlug);
    if (candidates.length !== 1)
      throw new ProgressiveRemoteEvidenceConflict("Reported point is missing or has competing source generations");
    const [source] = candidates;
    if (report.assignmentSignature !== envelope.contentSignature || report.solverId !== input.solverId ||
        report.promiseId !== input.promiseId || report.executionId !== input.engineJobId ||
        report.sequence !== reference.sequence || source.contentSignature !== reference.pointContentSignature)
      throw new ProgressiveRemoteEvidenceConflict("Prepared point owner or exact signed report source changed");
    assertFastPilotPoint(envelope.request, envelope.scope, source.point, report.result?.mesh_recovery_version);
    return { ...source, envelope, report };
  }
  if (scope && !scope.open) throw new ProgressiveRemoteEvidenceConflict("Report preparation scope has ended");
  const bodyKey = `${input.engineJobId}:${reference.sequence}:${reference.reportContentSignature}:${envelope.contentSignature}`;
  const shared = scope?.bodies.get(bodyKey);
  let validated: PreparedSource["validated"];
  let storage: PreparedSource["storage"];
  let storedSignature: unknown;
  if (shared) {
    // Keep the existing read cancellation guard on a cache hit as well. This
    // is the complete, private frozen body, not a header or caller substitute.
    await resolveStoredProgressiveReport(db, "remote", { report: shared.validated.report }, input.engineJobId);
    if (!(await pinPreparedProgressiveRemoteReport(db, shared.validated.report, shared.validated.contentSignature,
      shared.storage.version, shared.storage.member)))
      throw new ProgressiveRemoteEvidenceConflict("Shared signed report source changed during preparation");
    validated = shared.validated;
    storage = shared.storage;
    storedSignature = validated.contentSignature;
  } else {
    const [stored] =
      await db.execute(sql`SELECT resolve_progressive_report(to_jsonb(progressive_remote_reports.*)) AS report,
      content_signature, ${rowVersion} AS source_version FROM progressive_remote_reports
      WHERE sim_job_id = ${input.engineJobId}::uuid AND sequence = ${reference.sequence}`);
    if (!stored)
      throw new ProgressiveRemoteEvidenceConflict(
        "Progressive evidence report has not reached the hub",
      );
    const report = await resolveStoredProgressiveReport(
      db,
      "remote",
      stored,
      input.engineJobId,
      prepare
        ? {
            solverId: envelope.solverId,
            promiseId: envelope.promiseId,
            assignmentSignature: envelope.contentSignature,
          }
        : undefined,
    );
    validated = await validateStoredProgressiveReport(report, envelope);
    storage = { member: verifiedProgressiveReportMember(report), version: String(stored.source_version) };
    storedSignature = stored.content_signature;
  }
  if (
    validated.report.sequence !== reference.sequence ||
    validated.contentSignature !== storedSignature ||
    validated.contentSignature !== reference.reportContentSignature ||
    !validated.report.result
  )
    throw new ProgressiveRemoteEvidenceConflict(
      "Progressive evidence differs from the stored report",
    );
  let source: ReturnType<typeof resolveProgressiveReportedPoint>;
  try {
    source = await resolveValidatedProgressivePoint(validated.report.result, {
      alpha: input.aoaDeg,
      caseSlug: input.engineCaseSlug,
      speed: envelope.request.speeds![0],
      chord: envelope.request.chord_lengths![0],
    });
  } catch (error) {
    throw new ProgressiveRemoteEvidenceConflict(
      error instanceof Error ? error.message : String(error),
    );
  }
  if (source.contentSignature !== reference.pointContentSignature)
    throw new ProgressiveRemoteEvidenceConflict(
      "Progressive evidence differs from the exact reported point",
    );
  const selected = { ...source, envelope, report: validated.report };
  if (prepare) {
    const candidate: PreparedSource = {
      source: { ...selected },
      validated,
      signature: validated.contentSignature,
      applicationSha256: analysisContentHash(
        progressiveRemotePointProjection(selected).evidencePayload,
      ),
      storage,
    };
    if (scope) {
      // Async point hashing may yield after the first owner read. Recheck the
      // exact dispatch before accepting either a direct or shared preparation.
      const [owner] = await db.execute(sql`SELECT 1 FROM sync_sweep_promises promise
        JOIN progressive_remote_dispatches dispatch ON dispatch.promise_id = promise.id
        JOIN registered_remote_solvers solver ON solver.id = dispatch.solver_id AND solver.revoked_at IS NULL
        WHERE promise.id = ${input.promiseId}::uuid AND dispatch.sim_job_id = ${input.engineJobId}::uuid
          AND dispatch.solver_id = ${input.solverId}::uuid AND dispatch.content_signature = ${envelope.contentSignature}
          AND dispatch.envelope = ${JSON.stringify(envelope)}::jsonb`);
      if (!owner || !scope.open)
        throw new ProgressiveRemoteEvidenceConflict("Prepared report current dispatch ownership changed");
      await resolveStoredProgressiveReport(db, "remote", { report: validated.report }, input.engineJobId);
    }
    if (!(await stillStored(db, candidate)))
      throw new ProgressiveRemoteEvidenceConflict(
        "Signed report changed during preparation",
      );
    if (scope) await resolveStoredProgressiveReport(db, "remote", { report: validated.report }, input.engineJobId);
    if (originalIdentity && (input.progressiveEvidence !== originalReference ||
        evidenceIdentity(input).some((value, index) => value !== originalIdentity[index])))
      throw new ProgressiveRemoteEvidenceConflict("Prepared point input identity changed during verification");
    freezeProgressiveReport(validated.report);
    if (scope && !shared) freezePreparedProgressiveReportSources(validated.report);
    freezeAssignment(envelope);
    Object.freeze(validated);
    Object.freeze(storage);
    Object.freeze(candidate.source);
    Object.freeze(selected);
    if (scope && !shared && scope.bodies.size >= 2048)
      throw new ProgressiveRemoteEvidenceConflict("Shared preparation exceeds its bounded source inventory");
    preparedReports.set(reference, candidate);
    if (scope && !shared) scope.bodies.set(bodyKey, { validated, storage });
  }
  return selected;
}

export function assertProgressiveReportedManifest(
  source: Pick<PointSource, "point">,
  input: { manifestSha256: string; manifestByteSize: number },
) {
  const manifests =
    source.point.evidence_artifacts?.filter(
      (artifact) => artifact.kind === "manifest",
    ) ?? [];
  if (
    !manifests.some(
      (manifest) =>
        manifest.sha256.toLowerCase() === input.manifestSha256 &&
        manifest.byte_size === input.manifestByteSize,
    )
  )
    throw new ProgressiveRemoteEvidenceConflict(
      "Progressive archive manifest differs from its reported source evidence",
    );
}
