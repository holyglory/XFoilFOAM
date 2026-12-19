import { createHash } from "node:crypto";

import { sql } from "drizzle-orm";

import type { DB } from "./client";
import { verifyProgressiveRemoteExecution } from "./progressive-remote-execution";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const SHA256 = /^[0-9a-f]{64}$/;
const CRC32C = /^[A-Za-z0-9+/]{6}==$/;
const GENERATION = /^[1-9][0-9]{0,19}$/;
const SOURCE_INSTANCE = /^[A-Za-z0-9._:-]{1,200}$/;
const CASE_SLUG = /^[A-Za-z0-9._-]+$/;
const BUCKET = /^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$/;
const EMPTY_MEMBER_SET_SHA256 =
  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const OBJECT_PREFIX = "solver-evidence-partial/v1/sha256/";
const PROOF_OBJECT_PREFIX = "solver-evidence-partial/v1/proofs/sha256/";
/** Matches hz_cancelled_forensic.py MAX_JSON. The DB stores only this size and
 * the detached object's identity; it never stores the proof JSON payload. */
export const MAX_DETACHED_PROOF_BYTES = 64 * 1024 ** 2;
const MAX_GCS_GENERATION = 18_446_744_073_709_551_615n;

export interface CancelledHzInterruptedScope {
  engineJobId: string;
  engineCaseSlug: string;
  evidencePath: string;
  hzJobStatus: "cancelled";
  engineState: "failed";
  hubJobStatus: "failed";
  requestedAngleCount: number;
  deliveredAngleCount: number;
}

export interface InterruptedPackageObject {
  sha256: string;
  byteSize: number;
  crc32c: string;
  bucket: string;
  key: string;
  generation: string;
}

export interface InterruptedPackageProofObject {
  bucket: string;
  key: string;
  generation: string;
  crc32c: string;
}

export interface InterruptedPackageVerification {
  mode: string;
  restoredMemberCount: number;
  generationPinned: true;
  allMembersRestored: true;
}

export interface InterruptedPackageProvenance {
  codec: "hz_cancelled_forensic";
  codecVersion: 1;
  operationId: string;
  actor: string;
  reason: string;
  sourceInstanceId: string;
}

/** The DB row intentionally contains hashes and bounded metadata only. The
 * detached Python proof and the raw zstd envelope are authenticated in GCS. */
export interface InterruptedPackageRegistration {
  simJobId: string;
  engineJobId: string;
  dispatchEpochId: string;
  dispatchGenerationId: string;
  promiseId: string;
  registeredSolverId: string;
  sourceInstanceId: string;
  engineCaseSlug: string;
  scopeCasesPath: string;
  interruptedAoaDeg: number;
  deliveredCaseCount: number;
  dispatchSignature: string;
  scope: CancelledHzInterruptedScope;
  scopeSha256: string;
  proofSha256: string;
  proofByteSize: number;
  proofObject: InterruptedPackageProofObject;
  originalManifestSha256: string;
  originalManifestByteSize: number;
  truncatedOriginalSha256: string;
  truncatedOriginalByteSize: number;
  declaredMemberSetSha256: string;
  declaredMemberCount: number;
  retainedMemberSetSha256: string;
  retainedMemberCount: number;
  missingMemberSetSha256: string;
  missingMemberCount: number;
  siblingDerivedMemberCount: number;
  packageMemberSetSha256: string;
  packageMemberCount: number;
  object: InterruptedPackageObject;
  verification: InterruptedPackageVerification;
  provenance: InterruptedPackageProvenance;
}

export interface InterruptedPackageAcknowledgement {
  id: string;
  registration: InterruptedPackageRegistration;
  verifiedAt: Date;
  createdAt: Date;
}

export class InterruptedPackageCustodyConflict extends Error {}

type StoredInterruptedPackage = Record<string, unknown>;

function fail(message: string): never {
  throw new InterruptedPackageCustodyConflict(message);
}

function exactKeys(value: object, keys: readonly string[]): boolean {
  const actual = Object.keys(value).sort();
  const expected = [...keys].sort();
  return (
    actual.length === expected.length &&
    actual.every((key, index) => key === expected[index])
  );
}

function canonicalJson(value: unknown): string {
  if (value === null || typeof value === "boolean" || typeof value === "string")
    return JSON.stringify(value);
  if (typeof value === "number" && Number.isFinite(value))
    return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (typeof value === "object" && value !== null)
    return `{${Object.entries(value)
      .sort(([left], [right]) => left.localeCompare(right, "en"))
      .map(([key, item]) => `${JSON.stringify(key)}:${canonicalJson(item)}`)
      .join(",")}}`;
  throw new Error("Interrupted package identity requires finite JSON values");
}

/** Matches hz_cancelled_forensic.py's sorted compact JSON plus newline. */
export function cancelledHzScopeSha256(
  scope: CancelledHzInterruptedScope,
): string {
  return createHash("sha256")
    .update(`${canonicalJson(scope)}\n`)
    .digest("hex");
}

function positiveSafeInteger(value: unknown, label: string): number {
  if (!Number.isSafeInteger(value) || Number(value) <= 0)
    fail(`${label} must be a positive safe integer`);
  return Number(value);
}

function nonNegativeSafeInteger(value: unknown, label: string): number {
  if (!Number.isSafeInteger(value) || Number(value) < 0)
    fail(`${label} must be a non-negative safe integer`);
  return Number(value);
}

function hash(value: unknown, label: string): string {
  if (typeof value !== "string" || !SHA256.test(value))
    fail(`${label} must be a lowercase SHA-256 hash`);
  return value;
}

function uuid(value: unknown, label: string): string {
  if (typeof value !== "string" || !UUID.test(value))
    fail(`${label} must be a canonical UUID`);
  return value;
}

function validateScope(input: InterruptedPackageRegistration): void {
  const { scope } = input;
  if (
    !exactKeys(scope, [
      "engineJobId",
      "engineCaseSlug",
      "evidencePath",
      "hzJobStatus",
      "engineState",
      "hubJobStatus",
      "requestedAngleCount",
      "deliveredAngleCount",
    ]) ||
    scope.hzJobStatus !== "cancelled" ||
    scope.engineState !== "failed" ||
    scope.hubJobStatus !== "failed"
  )
    fail("cancelled HZ scope shape or terminal statuses differ");
  uuid(scope.engineJobId, "scope.engineJobId");
  if (scope.engineJobId !== input.engineJobId)
    fail("scope engine job differs from the registered execution");
  if (
    typeof scope.engineCaseSlug !== "string" ||
    !CASE_SLUG.test(scope.engineCaseSlug) ||
    scope.engineCaseSlug !== input.engineCaseSlug
  )
    fail("scope case slug differs from the registered case");
  const requested = positiveSafeInteger(
    scope.requestedAngleCount,
    "scope.requestedAngleCount",
  );
  const delivered = nonNegativeSafeInteger(
    scope.deliveredAngleCount,
    "scope.deliveredAngleCount",
  );
  if (delivered >= requested || delivered !== input.deliveredCaseCount)
    fail("scope delivered case count is not the next unpublished case");
  const expectedPath = `cases/${scope.engineCaseSlug}/a${delivered}/evidence`;
  if (
    scope.evidencePath !== expectedPath ||
    input.scopeCasesPath !== expectedPath
  )
    fail("scope cases path is not the exact next evidence path");
  if (input.scopeSha256 !== cancelledHzScopeSha256(scope))
    fail("scope SHA-256 does not match the canonical codec scope");
}

function validateRegistration(input: InterruptedPackageRegistration): void {
  uuid(input.simJobId, "simJobId");
  uuid(input.engineJobId, "engineJobId");
  uuid(input.dispatchEpochId, "dispatchEpochId");
  uuid(input.dispatchGenerationId, "dispatchGenerationId");
  uuid(input.promiseId, "promiseId");
  uuid(input.registeredSolverId, "registeredSolverId");
  if (input.simJobId !== input.engineJobId)
    fail("sim job and engine execution identities differ");
  if (
    typeof input.sourceInstanceId !== "string" ||
    !SOURCE_INSTANCE.test(input.sourceInstanceId)
  )
    fail("source instance identity is invalid");
  if (
    typeof input.engineCaseSlug !== "string" ||
    !CASE_SLUG.test(input.engineCaseSlug) ||
    input.engineCaseSlug.length > 512
  )
    fail("engine case slug is invalid");
  if (
    typeof input.scopeCasesPath !== "string" ||
    !/^cases\/[A-Za-z0-9._-]+\/a[0-9]+\/evidence$/.test(input.scopeCasesPath)
  )
    fail("scope cases path is invalid");
  if (
    !Number.isFinite(input.interruptedAoaDeg) ||
    input.interruptedAoaDeg < -180 ||
    input.interruptedAoaDeg > 180
  )
    fail("interrupted angle is invalid");
  nonNegativeSafeInteger(input.deliveredCaseCount, "deliveredCaseCount");
  hash(input.dispatchSignature, "dispatchSignature");
  hash(input.scopeSha256, "scopeSha256");
  hash(input.proofSha256, "proofSha256");
  const proofByteSize = positiveSafeInteger(
    input.proofByteSize,
    "proofByteSize",
  );
  if (proofByteSize > MAX_DETACHED_PROOF_BYTES)
    fail(
      `proofByteSize exceeds the ${MAX_DETACHED_PROOF_BYTES}-byte detached proof codec limit`,
    );
  hash(input.originalManifestSha256, "originalManifestSha256");
  positiveSafeInteger(
    input.originalManifestByteSize,
    "originalManifestByteSize",
  );
  hash(input.truncatedOriginalSha256, "truncatedOriginalSha256");
  positiveSafeInteger(
    input.truncatedOriginalByteSize,
    "truncatedOriginalByteSize",
  );
  hash(input.declaredMemberSetSha256, "declaredMemberSetSha256");
  const declared = positiveSafeInteger(
    input.declaredMemberCount,
    "declaredMemberCount",
  );
  hash(input.retainedMemberSetSha256, "retainedMemberSetSha256");
  const retained = positiveSafeInteger(
    input.retainedMemberCount,
    "retainedMemberCount",
  );
  hash(input.missingMemberSetSha256, "missingMemberSetSha256");
  const missing = nonNegativeSafeInteger(
    input.missingMemberCount,
    "missingMemberCount",
  );
  const sibling = nonNegativeSafeInteger(
    input.siblingDerivedMemberCount,
    "siblingDerivedMemberCount",
  );
  hash(input.packageMemberSetSha256, "packageMemberSetSha256");
  const packageMembers = positiveSafeInteger(
    input.packageMemberCount,
    "packageMemberCount",
  );
  if (
    retained !== declared ||
    input.retainedMemberSetSha256 !== input.declaredMemberSetSha256 ||
    missing !== 0 ||
    input.missingMemberSetSha256 !== EMPTY_MEMBER_SET_SHA256 ||
    sibling !== 0
  )
    fail("interrupted package member conservation is incomplete");

  const object = input.object;
  hash(object.sha256, "object.sha256");
  positiveSafeInteger(object.byteSize, "object.byteSize");
  if (typeof object.crc32c !== "string" || !CRC32C.test(object.crc32c))
    fail("object.crc32c is invalid");
  if (typeof object.bucket !== "string" || !BUCKET.test(object.bucket))
    fail("object.bucket is invalid");
  if (
    typeof object.generation !== "string" ||
    !GENERATION.test(object.generation)
  )
    fail("object.generation is invalid");
  if (BigInt(object.generation) > MAX_GCS_GENERATION)
    fail("object.generation exceeds the GCS uint64 range");
  const expectedKey = `${OBJECT_PREFIX}${object.sha256.slice(0, 2)}/${object.sha256}.tar.zst`;
  if (object.key !== expectedKey)
    fail("object key is not the content-addressed interrupted-package key");

  const proofObject = input.proofObject;
  if (
    typeof proofObject.bucket !== "string" ||
    !BUCKET.test(proofObject.bucket)
  )
    fail("proofObject.bucket is invalid");
  if (proofObject.bucket !== object.bucket)
    fail("proof object and archive object must use the same bucket");
  if (
    typeof proofObject.generation !== "string" ||
    !GENERATION.test(proofObject.generation)
  )
    fail("proofObject.generation is invalid");
  if (BigInt(proofObject.generation) > MAX_GCS_GENERATION)
    fail("proofObject.generation exceeds the GCS uint64 range");
  if (
    typeof proofObject.crc32c !== "string" ||
    !CRC32C.test(proofObject.crc32c)
  )
    fail("proofObject.crc32c is invalid");
  const expectedProofKey = `${PROOF_OBJECT_PREFIX}${input.proofSha256.slice(0, 2)}/${input.proofSha256}.json`;
  if (proofObject.key !== expectedProofKey)
    fail("proof object key is not the content-addressed proof key");

  if (
    typeof input.verification.mode !== "string" ||
    input.verification.mode !==
      `archive+manifest+all-members-restore:${packageMembers}` ||
    !Number.isSafeInteger(input.verification.restoredMemberCount) ||
    input.verification.restoredMemberCount < packageMembers ||
    input.verification.generationPinned !== true ||
    input.verification.allMembersRestored !== true
  )
    fail("interrupted package restore verification is incomplete");

  const provenance = input.provenance;
  if (
    !exactKeys(provenance, [
      "codec",
      "codecVersion",
      "operationId",
      "actor",
      "reason",
      "sourceInstanceId",
    ]) ||
    provenance.codec !== "hz_cancelled_forensic" ||
    provenance.codecVersion !== 1 ||
    provenance.sourceInstanceId !== input.sourceInstanceId ||
    typeof provenance.operationId !== "string" ||
    provenance.operationId.length === 0 ||
    typeof provenance.actor !== "string" ||
    provenance.actor.length === 0 ||
    typeof provenance.reason !== "string" ||
    provenance.reason.length === 0 ||
    Buffer.byteLength(JSON.stringify(provenance), "utf8") > 65536
  )
    fail("interrupted package provenance is invalid or too large");
  validateScope(input);
}

function numberField(row: StoredInterruptedPackage, field: string): number {
  const value = Number(row[field]);
  if (!Number.isSafeInteger(value))
    fail(`stored ${field} is not a safe integer`);
  return value;
}

function storedMatches(
  row: StoredInterruptedPackage,
  input: InterruptedPackageRegistration,
): void {
  const fields: Array<[string, string | number]> = [
    ["sim_job_id", input.simJobId],
    ["engine_job_id", input.engineJobId],
    ["dispatch_epoch_id", input.dispatchEpochId],
    ["dispatch_generation_id", input.dispatchGenerationId],
    ["promise_id", input.promiseId],
    ["registered_solver_id", input.registeredSolverId],
    ["source_instance_id", input.sourceInstanceId],
    ["engine_case_slug", input.engineCaseSlug],
    ["scope_cases_path", input.scopeCasesPath],
    ["interrupted_aoa_deg", input.interruptedAoaDeg],
    ["delivered_case_count", input.deliveredCaseCount],
    ["dispatch_signature", input.dispatchSignature],
    ["scope_sha256", input.scopeSha256],
    ["proof_sha256", input.proofSha256],
    ["proof_byte_size", input.proofByteSize],
    ["proof_object_bucket", input.proofObject.bucket],
    ["proof_object_key", input.proofObject.key],
    ["proof_object_generation", input.proofObject.generation],
    ["proof_object_crc32c", input.proofObject.crc32c],
    ["original_manifest_sha256", input.originalManifestSha256],
    ["original_manifest_byte_size", input.originalManifestByteSize],
    ["truncated_original_sha256", input.truncatedOriginalSha256],
    ["truncated_original_byte_size", input.truncatedOriginalByteSize],
    ["declared_member_set_sha256", input.declaredMemberSetSha256],
    ["declared_member_count", input.declaredMemberCount],
    ["retained_member_set_sha256", input.retainedMemberSetSha256],
    ["retained_member_count", input.retainedMemberCount],
    ["missing_member_set_sha256", input.missingMemberSetSha256],
    ["missing_member_count", input.missingMemberCount],
    ["sibling_derived_member_count", input.siblingDerivedMemberCount],
    ["package_member_set_sha256", input.packageMemberSetSha256],
    ["package_member_count", input.packageMemberCount],
    ["object_sha256", input.object.sha256],
    ["object_byte_size", input.object.byteSize],
    ["object_crc32c", input.object.crc32c],
    ["object_bucket", input.object.bucket],
    ["object_key", input.object.key],
    ["object_generation", input.object.generation],
    ["verification_mode", input.verification.mode],
    ["restored_member_count", input.verification.restoredMemberCount],
  ];
  for (const [field, expected] of fields) {
    const actual =
      typeof expected === "number"
        ? field === "interrupted_aoa_deg"
          ? Number(row[field])
          : numberField(row, field)
        : String(row[field]);
    if (actual !== expected)
      fail(`immutable interrupted package drift in ${field}`);
  }
  if (
    row.generation_pinned !== true ||
    row.all_members_restored !== true ||
    canonicalJson(row.provenance) !== canonicalJson(input.provenance)
  )
    fail("immutable interrupted package verification or provenance drift");
}

async function readStored(
  db: DB,
  input: Pick<InterruptedPackageRegistration, "simJobId" | "scopeCasesPath">,
): Promise<StoredInterruptedPackage | null> {
  const [row] = await db.execute<StoredInterruptedPackage>(sql`
    SELECT * FROM solver_evidence_interrupted_packages
    WHERE sim_job_id=${input.simJobId}::uuid AND scope_cases_path=${input.scopeCasesPath}
  `);
  return row ?? null;
}

async function assertRegisteredOwner(
  db: DB,
  input: InterruptedPackageRegistration,
): Promise<void> {
  const [row] = await db.execute<StoredInterruptedPackage>(sql`
    SELECT job.id::text AS sim_job_id, job.engine_job_id, job.completed_cases, job.total_cases,
      dispatch.promise_id::text AS promise_id, dispatch.solver_id::text AS solver_id,
      dispatch.content_signature, dispatch.envelope,
      promise.source_instance_id,
      generation.id::text AS generation_id, generation.epoch_id::text AS epoch_id
    FROM sim_jobs job
    JOIN progressive_remote_dispatches dispatch ON dispatch.sim_job_id=job.id
    JOIN sync_sweep_promises promise ON promise.id=dispatch.promise_id
      AND promise.registered_solver_id=dispatch.solver_id
      AND promise.source_instance_id=${input.sourceInstanceId}
    JOIN registered_remote_solvers solver ON solver.id=dispatch.solver_id
      AND solver.instance_id=promise.source_instance_id
    JOIN progressive_generations generation
      ON generation.id::text=dispatch.envelope#>>'{scope,generationId}'
      AND generation.campaign_id=job.campaign_id
    JOIN calculation_epochs epoch ON epoch.id::text=dispatch.envelope#>>'{scope,epochId}'
      AND generation.epoch_id=epoch.id
    JOIN sim_campaigns campaign ON campaign.id=job.campaign_id
      AND campaign.status IN ('active','attention','paused')
    JOIN sync_api_settings settings ON settings.id=1 AND settings.remote_solver_enabled=false
    WHERE job.id=${input.simJobId}::uuid
      AND job.engine_job_id=job.id::text
      AND job.status='failed' AND job.engine_state='failed'
      AND generation.status IN ('active','attention')
      AND job.completed_cases=${input.deliveredCaseCount}
      AND job.total_cases=jsonb_array_length(dispatch.envelope#>'{scope,units}')
      AND job.request_payload->'engineRequest'=dispatch.envelope->'request'
      AND jsonb_typeof(job.request_payload->'remoteStartAuthorization')='object'
      AND (job.request_payload->'remoteStartAuthorization')-
        ARRAY['kind','executionId','contentSignature','authorizedAt','expiresAt']='{}'::jsonb
      AND job.request_payload#>>'{remoteStartAuthorization,kind}'='authorized'
      AND job.request_payload#>>'{remoteStartAuthorization,executionId}'=job.id::text
      AND job.request_payload#>>'{remoteStartAuthorization,contentSignature}'=dispatch.content_signature
      AND jsonb_typeof(job.request_payload#>'{remoteStartAuthorization,authorizedAt}')='string'
      AND jsonb_typeof(job.request_payload#>'{remoteStartAuthorization,expiresAt}')='string'
      AND btrim(job.request_payload#>>'{remoteStartAuthorization,authorizedAt}')<>''
      AND btrim(job.request_payload#>>'{remoteStartAuthorization,expiresAt}')<>''
      AND dispatch.promise_id=${input.promiseId}::uuid
      AND dispatch.solver_id=${input.registeredSolverId}::uuid
      AND dispatch.content_signature=${input.dispatchSignature}
      AND generation.id=${input.dispatchGenerationId}::uuid
      AND epoch.id=${input.dispatchEpochId}::uuid
    FOR SHARE OF job,dispatch,promise,solver,generation,epoch,campaign
  `);
  if (!row)
    fail("interrupted HZ package has no exact live registered terminal owner");
  const envelope = verifyProgressiveRemoteExecution(row.envelope, {
    solverId: input.registeredSolverId,
    promiseId: input.promiseId,
    executionId: input.simJobId,
    contentSignature: input.dispatchSignature,
  });
  if (
    envelope.scope.epochId !== input.dispatchEpochId ||
    envelope.scope.generationId !== input.dispatchGenerationId ||
    envelope.scope.units.length !== input.scope.requestedAngleCount ||
    Number(row.completed_cases) !== input.deliveredCaseCount
  )
    fail(
      "registered dispatch scope does not match the interrupted package pins",
    );
  const next = envelope.scope.units[input.deliveredCaseCount];
  if (!next || next.alpha !== input.interruptedAoaDeg)
    fail("registered dispatch has no exact interrupted next angle");

  const [owned] = await db.execute<{
    attempt: boolean;
    result: boolean;
    artifact: boolean;
  }>(sql`
    SELECT
      EXISTS (SELECT FROM result_attempts attempt
        WHERE (attempt.sim_job_id=${input.simJobId}::uuid OR attempt.engine_job_id=${input.engineJobId})
          AND attempt.aoa_deg=${input.interruptedAoaDeg}) AS attempt,
      EXISTS (SELECT FROM results result
        WHERE (result.sim_job_id=${input.simJobId}::uuid OR result.engine_job_id=${input.engineJobId})
          AND result.aoa_deg=${input.interruptedAoaDeg}) AS result,
      EXISTS (SELECT FROM solver_evidence_artifacts artifact
        WHERE (artifact.sim_job_id=${input.simJobId}::uuid OR artifact.engine_job_id=${input.engineJobId})
          AND artifact.aoa_deg=${input.interruptedAoaDeg}) AS artifact
  `);
  if (owned?.attempt || owned?.result || owned?.artifact)
    fail("interrupted HZ angle already has scientific ownership");
}

function acknowledgement(
  row: StoredInterruptedPackage,
  registration: InterruptedPackageRegistration,
): InterruptedPackageAcknowledgement {
  storedMatches(row, registration);
  return {
    id: String(row.id),
    registration,
    verifiedAt: new Date(row.verified_at as string | Date),
    createdAt: new Date(row.created_at as string | Date),
  };
}

/** Insert one hub acknowledgement, or replay the exact same immutable row.
 * Every first insert is rechecked against the registered dispatch and current
 * result ownership under a transaction. No result or cleanup state changes. */
export async function insertInterruptedPackage(
  db: DB,
  input: InterruptedPackageRegistration,
): Promise<InterruptedPackageAcknowledgement> {
  validateRegistration(input);
  return db.transaction(async (transaction) => {
    const connection = transaction as unknown as DB;
    const existing = await readStored(connection, input);
    if (existing) return acknowledgement(existing, input);
    await assertRegisteredOwner(connection, input);
    await connection.execute(sql`
      INSERT INTO solver_evidence_interrupted_packages (
        sim_job_id,dispatch_epoch_id,dispatch_generation_id,promise_id,registered_solver_id,
        source_instance_id,engine_job_id,engine_case_slug,scope_cases_path,interrupted_aoa_deg,
        delivered_case_count,dispatch_signature,scope_sha256,proof_sha256,proof_byte_size,
        proof_object_bucket,proof_object_key,proof_object_generation,proof_object_crc32c,
        original_manifest_sha256,original_manifest_byte_size,truncated_original_sha256,
        truncated_original_byte_size,declared_member_set_sha256,declared_member_count,
        retained_member_set_sha256,retained_member_count,missing_member_set_sha256,
        missing_member_count,sibling_derived_member_count,package_member_set_sha256,
        package_member_count,object_sha256,object_byte_size,object_crc32c,object_bucket,
        object_key,object_generation,verification_mode,restored_member_count,
        generation_pinned,all_members_restored,provenance
      ) VALUES (
        ${input.simJobId}::uuid,${input.dispatchEpochId}::uuid,${input.dispatchGenerationId}::uuid,
        ${input.promiseId}::uuid,${input.registeredSolverId}::uuid,${input.sourceInstanceId},
        ${input.engineJobId},${input.engineCaseSlug},${input.scopeCasesPath},${input.interruptedAoaDeg},
        ${input.deliveredCaseCount},${input.dispatchSignature},${input.scopeSha256},${input.proofSha256},
        ${input.proofByteSize},${input.proofObject.bucket},${input.proofObject.key},
        ${input.proofObject.generation},${input.proofObject.crc32c},${input.originalManifestSha256},${input.originalManifestByteSize},
        ${input.truncatedOriginalSha256},${input.truncatedOriginalByteSize},${input.declaredMemberSetSha256},
        ${input.declaredMemberCount},${input.retainedMemberSetSha256},${input.retainedMemberCount},
        ${input.missingMemberSetSha256},${input.missingMemberCount},${input.siblingDerivedMemberCount},
        ${input.packageMemberSetSha256},${input.packageMemberCount},${input.object.sha256},
        ${input.object.byteSize},${input.object.crc32c},${input.object.bucket},${input.object.key},
        ${input.object.generation},${input.verification.mode},${input.verification.restoredMemberCount},
        true,true,${JSON.stringify(input.provenance)}::jsonb
      ) ON CONFLICT (sim_job_id,scope_cases_path) DO NOTHING
    `);
    const stored = await readStored(connection, input);
    if (!stored) fail("interrupted HZ package acknowledgement was not stored");
    return acknowledgement(stored, input);
  });
}

/** Confirm a previously inserted acknowledgement against the complete typed
 * registration. Confirmation is read-only and grants no cleanup authority. */
export async function confirmInterruptedPackage(
  db: DB,
  input: InterruptedPackageRegistration,
): Promise<InterruptedPackageAcknowledgement> {
  validateRegistration(input);
  const stored = await readStored(db, input);
  if (!stored) fail("interrupted HZ package acknowledgement is missing");
  return acknowledgement(stored, input);
}
