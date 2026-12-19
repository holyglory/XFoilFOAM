import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";

import { sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";

import { OPENCFD_2606_ENGINE } from "../../engine-client/src/engine-identity";
import type { PolarRequest } from "../../engine-client/src/types";
import { createClient, type DB } from "../src/client";
import {
  cancelledHzScopeSha256,
  confirmInterruptedPackage,
  insertInterruptedPackage,
  MAX_DETACHED_PROOF_BYTES,
  type CancelledHzInterruptedScope,
  type InterruptedPackageRegistration,
} from "../src/solver-evidence-interrupted-packages";
import { sealProgressiveRemoteExecution } from "../src/progressive-remote-execution";

const schema = `interrupted_package_${randomUUID().replaceAll("-", "")}`;
const admin = createClient({ max: 1 });
const client = createClient({
  max: 1,
  connection: { search_path: `${schema},pg_catalog` },
});
const rollback = new Error("rollback interrupted package fixture");

const actualInterruptedShapes = [
  {
    requestedAngleCount: 4,
    deliveredAngleCount: 0,
    proofByteSize: 5_566_280,
    originalManifestByteSize: 1_953_022,
    truncatedOriginalByteSize: 1_356_270_114,
    declaredMemberCount: 9_179,
    packageMemberCount: 9_182,
    restoredMemberCount: 9_183,
    objectByteSize: 3_220_665_183,
  },
  {
    requestedAngleCount: 7,
    deliveredAngleCount: 6,
    proofByteSize: 5_112_601,
    originalManifestByteSize: 1_793_501,
    truncatedOriginalByteSize: 1_597_351_263,
    declaredMemberCount: 8_427,
    packageMemberCount: 8_430,
    restoredMemberCount: 8_431,
    objectByteSize: 3_275_879_507,
  },
] as const;
type ActualInterruptedShape = (typeof actualInterruptedShapes)[number];

async function applyMigration() {
  const raw = readFileSync(
    new URL(
      "../migrations/0263_solver_evidence_interrupted_packages.sql",
      import.meta.url,
    ),
    "utf8",
  );
  const migrated = raw
    .replaceAll("public.", `"${schema}".`)
    .replaceAll(
      "search_path = pg_catalog, public",
      `search_path = pg_catalog, "${schema}"`,
    );
  for (const statement of migrated.split("--> statement-breakpoint"))
    await client.db.execute(sql.raw(statement));
}

async function createSourceTables() {
  await client.db.execute(
    sql.raw(`
    CREATE TABLE sim_campaigns (
      id uuid PRIMARY KEY, status text NOT NULL
    );
    CREATE TABLE calculation_epochs (
      id uuid PRIMARY KEY, current boolean NOT NULL
    );
    CREATE TABLE progressive_generations (
      id uuid PRIMARY KEY, epoch_id uuid NOT NULL, campaign_id uuid NOT NULL,
      status text NOT NULL
    );
    CREATE TABLE registered_remote_solvers (
      id uuid PRIMARY KEY, instance_id text NOT NULL
    );
    CREATE TABLE sync_sweep_promises (
      id uuid PRIMARY KEY, registered_solver_id uuid NOT NULL,
      source_instance_id text, status text NOT NULL
    );
    CREATE TABLE sync_api_settings (
      id integer PRIMARY KEY, remote_solver_enabled boolean NOT NULL
    );
    CREATE TABLE sim_jobs (
      id uuid PRIMARY KEY, engine_job_id text, campaign_id uuid,
      status text NOT NULL, engine_state text, total_cases integer NOT NULL,
      completed_cases integer NOT NULL, request_payload jsonb
    );
    CREATE TABLE progressive_remote_dispatches (
      sim_job_id uuid PRIMARY KEY, promise_id uuid NOT NULL, solver_id uuid NOT NULL,
      content_signature text NOT NULL, envelope jsonb NOT NULL
    );
    CREATE TABLE result_attempts (
      id uuid PRIMARY KEY, sim_job_id uuid, engine_job_id text, aoa_deg double precision
    );
    CREATE TABLE results (
      id uuid PRIMARY KEY, sim_job_id uuid, engine_job_id text, aoa_deg double precision
    );
    CREATE TABLE solver_evidence_artifacts (
      id uuid PRIMARY KEY, sim_job_id uuid, engine_job_id text, aoa_deg double precision
    );
  `),
  );
}

beforeAll(async () => {
  await admin.db.execute(sql`CREATE SCHEMA ${sql.identifier(schema)}`);
  await createSourceTables();
  await applyMigration();
});

afterAll(async () => {
  await client.sql.end();
  await admin.db.execute(
    sql`DROP SCHEMA IF EXISTS ${sql.identifier(schema)} CASCADE`,
  );
  await admin.sql.end();
});

function progressiveFixture(shape: ActualInterruptedShape) {
  const simJobId = randomUUID();
  const campaignId = randomUUID();
  const solverId = randomUUID();
  const promiseId = randomUUID();
  const epochId = randomUUID();
  const generationId = randomUUID();
  const sourceInstanceId = "worker-interrupted-fixture";
  const units = Array.from(
    { length: shape.requestedAngleCount },
    (_, index) => ({
      unitId: randomUUID(),
      token: randomUUID(),
      alpha: index * 5,
      activeBudgetSeconds: 900,
    }),
  );
  const scope = {
    executionContract: "progressive-cfd-v1" as const,
    executionId: simJobId,
    epochId,
    generationId,
    targetId: "a".repeat(64),
    stage: 2 as const,
    recipeId: "b".repeat(64),
    tokens: units.map((unit) => unit.token),
    units,
  };
  const request: PolarRequest = {
    execution_id: simJobId,
    expected_engine: { ...OPENCFD_2606_ENGINE },
    expected_execution_pool: "interrupted-fixture-pool",
    expected_mesh_recovery_version: 1,
    expected_solver_budget_version: 2,
    airfoil: { name: "interrupted-package-fixture" },
    chord_lengths: [1],
    speeds: [30],
    aoa: { angles: units.map((unit) => unit.alpha) },
    solver: { warm_start: true },
    resources: {
      case_concurrency: 1,
      case_solver_allocations: units.map((unit) => ({
        chord: 1,
        speed: 30,
        aoa_deg: unit.alpha,
        limit_seconds: unit.activeBudgetSeconds,
      })),
    },
  };
  const envelope = sealProgressiveRemoteExecution({
    solverId,
    promiseId,
    scope,
    request,
  });
  return {
    simJobId,
    campaignId,
    solverId,
    promiseId,
    epochId,
    generationId,
    sourceInstanceId,
    envelope,
    scope,
    shape,
  };
}

function registrationFor(
  fixture: ReturnType<typeof progressiveFixture>,
): InterruptedPackageRegistration {
  const nextUnit = fixture.scope.units[fixture.shape.deliveredAngleCount];
  if (!nextUnit) throw new Error("fixture has no interrupted next unit");
  const scope: CancelledHzInterruptedScope = {
    engineJobId: fixture.simJobId,
    engineCaseSlug: "c1_u30",
    evidencePath: `cases/c1_u30/a${fixture.shape.deliveredAngleCount}/evidence`,
    hzJobStatus: "cancelled",
    engineState: "failed",
    hubJobStatus: "failed",
    requestedAngleCount: fixture.shape.requestedAngleCount,
    deliveredAngleCount: fixture.shape.deliveredAngleCount,
  };
  const objectSha256 = "a".repeat(64);
  return {
    simJobId: fixture.simJobId,
    engineJobId: fixture.simJobId,
    dispatchEpochId: fixture.epochId,
    dispatchGenerationId: fixture.generationId,
    promiseId: fixture.promiseId,
    registeredSolverId: fixture.solverId,
    sourceInstanceId: fixture.sourceInstanceId,
    engineCaseSlug: scope.engineCaseSlug,
    scopeCasesPath: scope.evidencePath,
    interruptedAoaDeg: nextUnit.alpha,
    deliveredCaseCount: fixture.shape.deliveredAngleCount,
    dispatchSignature: fixture.envelope.contentSignature,
    scope,
    scopeSha256: cancelledHzScopeSha256(scope),
    proofSha256: "b".repeat(64),
    proofByteSize: fixture.shape.proofByteSize,
    proofObject: {
      bucket: "interrupted-fixture-bucket",
      key: `solver-evidence-partial/v1/proofs/sha256/bb/${"b".repeat(64)}.json`,
      generation: "124",
      crc32c: "AAAAAA==",
    },
    originalManifestSha256: "c".repeat(64),
    originalManifestByteSize: fixture.shape.originalManifestByteSize,
    truncatedOriginalSha256: "d".repeat(64),
    truncatedOriginalByteSize: fixture.shape.truncatedOriginalByteSize,
    declaredMemberSetSha256: "e".repeat(64),
    declaredMemberCount: fixture.shape.declaredMemberCount,
    retainedMemberSetSha256: "e".repeat(64),
    retainedMemberCount: fixture.shape.declaredMemberCount,
    missingMemberSetSha256:
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    missingMemberCount: 0,
    siblingDerivedMemberCount: 0,
    packageMemberSetSha256: "f".repeat(64),
    packageMemberCount: fixture.shape.packageMemberCount,
    object: {
      sha256: objectSha256,
      byteSize: fixture.shape.objectByteSize,
      crc32c: "AAAAAA==",
      bucket: "interrupted-fixture-bucket",
      key: `solver-evidence-partial/v1/sha256/aa/${objectSha256}.tar.zst`,
      generation: "123",
    },
    verification: {
      mode: `archive+manifest+all-members-restore:${fixture.shape.packageMemberCount}`,
      restoredMemberCount: fixture.shape.restoredMemberCount,
      generationPinned: true,
      allMembersRestored: true,
    },
    provenance: {
      codec: "hz_cancelled_forensic",
      codecVersion: 1,
      operationId: randomUUID(),
      actor: "governed-test",
      reason: "isolated DB contract boundary",
      sourceInstanceId: fixture.sourceInstanceId,
    },
  };
}

async function seed(
  db: DB,
  shape: ActualInterruptedShape = actualInterruptedShapes[0],
) {
  const fixture = progressiveFixture(shape);
  await db.execute(sql`
    INSERT INTO sim_campaigns(id,status) VALUES(${fixture.campaignId}::uuid,'active')
  `);
  await db.execute(
    sql`INSERT INTO calculation_epochs(id,current) VALUES(${fixture.epochId}::uuid,true)`,
  );
  await db.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,status)
    VALUES(${fixture.generationId}::uuid,${fixture.epochId}::uuid,${fixture.campaignId}::uuid,'active')`);
  await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id)
    VALUES(${fixture.solverId}::uuid,${fixture.sourceInstanceId})`);
  await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,source_instance_id,status)
    VALUES(${fixture.promiseId}::uuid,${fixture.solverId}::uuid,${fixture.sourceInstanceId},'cancelled')`);
  await db.execute(
    sql`INSERT INTO sync_api_settings(id,remote_solver_enabled) VALUES(1,false)`,
  );
  await db.execute(sql`INSERT INTO sim_jobs(id,engine_job_id,campaign_id,status,engine_state,total_cases,completed_cases,request_payload)
    VALUES(${fixture.simJobId}::uuid,${fixture.simJobId},${fixture.campaignId}::uuid,'failed','failed',${shape.requestedAngleCount},${shape.deliveredAngleCount},
      ${JSON.stringify({
        engineRequest: fixture.envelope.request,
        remoteStartAuthorization: {
          kind: "authorized",
          executionId: fixture.simJobId,
          contentSignature: fixture.envelope.contentSignature,
          authorizedAt: "2026-12-19T00:00:00.000Z",
          expiresAt: "2026-12-19T01:00:00.000Z",
        },
      })}::jsonb)`);
  await db.execute(sql`INSERT INTO progressive_remote_dispatches(sim_job_id,promise_id,solver_id,content_signature,envelope)
    VALUES(${fixture.simJobId}::uuid,${fixture.promiseId}::uuid,${fixture.solverId}::uuid,
      ${fixture.envelope.contentSignature},${JSON.stringify(fixture.envelope)}::jsonb)`);
  return { fixture, registration: registrationFor(fixture) };
}

it.each(actualInterruptedShapes)(
  "records exact detached-proof custody metadata for bounded real package shapes",
  async (shape) => {
    await expect(
      client.db.transaction(async (transaction) => {
        const { registration } = await seed(
          transaction as unknown as DB,
          shape,
        );
        const first = await insertInterruptedPackage(
          transaction as unknown as DB,
          registration,
        );
        const replay = await insertInterruptedPackage(
          transaction as unknown as DB,
          registration,
        );
        const confirmed = await confirmInterruptedPackage(
          transaction as unknown as DB,
          registration,
        );
        expect(replay.id).toBe(first.id);
        expect(confirmed.id).toBe(first.id);
        expect(confirmed.registration.object.key).toContain(
          "solver-evidence-partial/v1/sha256/aa/",
        );
        const [proofObject] =
          await transaction.execute(sql`SELECT proof_sha256,proof_byte_size::integer AS proof_byte_size,
        proof_object_bucket,proof_object_key,proof_object_generation,proof_object_crc32c
        FROM solver_evidence_interrupted_packages WHERE id=${first.id}::uuid`);
        expect(proofObject).toEqual({
          proof_sha256: registration.proofSha256,
          proof_byte_size: registration.proofByteSize,
          proof_object_bucket: registration.proofObject.bucket,
          proof_object_key: registration.proofObject.key,
          proof_object_generation: registration.proofObject.generation,
          proof_object_crc32c: registration.proofObject.crc32c,
        });
        await expect(
          confirmInterruptedPackage(transaction as unknown as DB, {
            ...registration,
            proofSha256: "1".repeat(64),
            proofObject: {
              ...registration.proofObject,
              key: `solver-evidence-partial/v1/proofs/sha256/11/${"1".repeat(64)}.json`,
            },
          }),
        ).rejects.toThrow("immutable interrupted package drift");
        await expect(
          confirmInterruptedPackage(transaction as unknown as DB, {
            ...registration,
            proofObject: { ...registration.proofObject, generation: "125" },
          }),
        ).rejects.toThrow("immutable interrupted package drift");
        await expect(
          insertInterruptedPackage(transaction as unknown as DB, {
            ...registration,
            proofByteSize: MAX_DETACHED_PROOF_BYTES + 1,
          }),
        ).rejects.toThrow(
          `${MAX_DETACHED_PROOF_BYTES}-byte detached proof codec limit`,
        );
        await expect(
          transaction.transaction(async (nested) => {
            await nested.execute(
              sql`UPDATE solver_evidence_interrupted_packages SET proof_sha256='1' WHERE id=${first.id}::uuid`,
            );
          }),
        ).rejects.toThrow(
          "Interrupted HZ package acknowledgements are immutable",
        );
        throw rollback;
      }),
    ).rejects.toBe(rollback);
  },
);

it.each([
  "closed campaign",
  "non-failed job",
  "attempt ownership",
  "result ownership",
  "artifact ownership",
] as const)(
  "refuses %s before recording a preservation acknowledgement",
  async (fault) => {
    await expect(
      client.db.transaction(async (transaction) => {
        const { fixture, registration } = await seed(
          transaction as unknown as DB,
        );
        if (fault === "closed campaign")
          await transaction.execute(
            sql`UPDATE sim_campaigns SET status='completed'`,
          );
        if (fault === "non-failed job")
          await transaction.execute(
            sql`UPDATE sim_jobs SET status='done',engine_state='completed'`,
          );
        if (fault === "attempt ownership")
          await transaction.execute(sql`INSERT INTO result_attempts(id,sim_job_id,engine_job_id,aoa_deg)
          VALUES(${randomUUID()}::uuid,${fixture.simJobId}::uuid,${fixture.simJobId},${registration.interruptedAoaDeg})`);
        if (fault === "result ownership")
          await transaction.execute(sql`INSERT INTO results(id,sim_job_id,engine_job_id,aoa_deg)
          VALUES(${randomUUID()}::uuid,${fixture.simJobId}::uuid,${fixture.simJobId},${registration.interruptedAoaDeg})`);
        if (fault === "artifact ownership")
          await transaction.execute(sql`INSERT INTO solver_evidence_artifacts(id,sim_job_id,engine_job_id,aoa_deg)
          VALUES(${randomUUID()}::uuid,${fixture.simJobId}::uuid,${fixture.simJobId},${registration.interruptedAoaDeg})`);
        await expect(
          insertInterruptedPackage(transaction as unknown as DB, registration),
        ).rejects.toThrow();
        throw rollback;
      }),
    ).rejects.toBe(rollback);
  },
);
