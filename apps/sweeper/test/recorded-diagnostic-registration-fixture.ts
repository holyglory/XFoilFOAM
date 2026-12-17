import { createHash, randomUUID } from "node:crypto";
import { chmod, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { deflateSync } from "node:zlib";
import { CRC32C, Storage } from "@google-cloud/storage";
import { eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { analysisContentHash, createAnalysisTarget } from "@aerodb/db";
import { attemptDigestColumns, originalAttemptDigest } from "@aerodb/db/attempt-evidence-digest";
import type { DB } from "@aerodb/db/client";
import * as schema from "@aerodb/db/schema";
import { validateProgressiveExecutionStopProof } from "@aerodb/db/progressive-cfd-settlement";
import { ensureSimulationPresetRevision, type SimulationSetupSnapshot } from "@aerodb/db/simulation-setup";
import { createAcceptedPrecalcAttemptFixture } from "@aerodb/db/test-fixtures";
import type { VerifyRemoteEvidenceManifestRequest, VerifyRemoteEvidenceManifestResponse } from "@aerodb/engine-client";
import { withRepairedPreciseMediaFixture } from "../../../packages/db/test/progressive-publication-recovery-fixture";
import { manifestMemberSetSha256, parseEvidenceManifest } from "../src/evidence-manifest";
import * as objectStore from "../src/media-object-store";
import type { ResultMediaObjectStore, StoredResultMediaObject } from "../src/media-object-store";
import { registerRecordedDiagnosticMedia, type RecordedDiagnosticRegistrationOptions } from "../src/recorded-diagnostic-registration";

export const diagnosticSha = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");
export const diagnosticGeneration = "9007199254740993123";
const queuedActiveSeconds = 12548.5;

function u32(value: number) { const bytes = Buffer.alloc(4); bytes.writeUInt32BE(value); return bytes; }
function u16(value: number) { const bytes = Buffer.alloc(2); bytes.writeUInt16BE(value); return bytes; }
function atom(type: string, ...parts: Buffer[]) {
  const contents = Buffer.concat(parts);
  return Buffer.concat([u32(contents.length + 8), Buffer.from(type, "latin1"), contents]);
}
function pngChunk(type: string, contents: Buffer) {
  const data = Buffer.concat([Buffer.from(type), contents]);
  let crc = 0xffffffff;
  for (const byte of data) {
    crc ^= byte;
    for (let bit = 0; bit < 8; bit++) crc = (crc >>> 1) ^ ((crc & 1) ? 0xedb88320 : 0);
  }
  return Buffer.concat([u32(contents.length), data, u32((crc ^ 0xffffffff) >>> 0)]);
}
function png(label: string) {
  const header = Buffer.alloc(13);
  header.writeUInt32BE(16, 0); header.writeUInt32BE(16, 4); header[8] = 8; header[9] = 6;
  const pixels = Buffer.alloc(16 * 65, 128);
  for (let row = 0; row < 16; row++) pixels[row * 65] = 0;
  return Buffer.concat([Buffer.from("89504e470d0a1a0a", "hex"), pngChunk("IHDR", header),
    pngChunk("tEXt", Buffer.from(`fixture\0${label}`)), pngChunk("IDAT", deflateSync(pixels)), pngChunk("IEND", Buffer.alloc(0))]);
}

// Small, valid AVC/MP4 format fixtures, matching the isolated proof suite's
// baseline I_PCM pictures. No renderer, subprocess, solver or proof is mocked.
class Bits {
  private readonly values: number[] = [];
  put(value: number, count: number) { for (let bit = count - 1; bit >= 0; bit--) this.values.push((value >>> bit) & 1); }
  ue(value: number) { const count = Math.floor(Math.log2(value + 1)); this.put(0, count); this.put(value + 1, count + 1); }
  align() { while (this.values.length % 8) this.put(0, 1); }
  finish(header: number) {
    this.put(1, 1); this.align();
    const raw = Buffer.alloc(this.values.length / 8);
    this.values.forEach((value, index) => { raw[index >>> 3] |= value << (7 - (index & 7)); });
    const escaped = [header]; let zeros = 0;
    for (const byte of raw) {
      if (zeros >= 2 && byte <= 3) { escaped.push(3); zeros = 0; }
      escaped.push(byte); zeros = byte === 0 ? zeros + 1 : 0;
    }
    return Buffer.from(escaped);
  }
}
function mp4(seed: number) {
  const s = new Bits();
  s.put(66, 8); s.put(0, 8); s.put(10, 8); s.ue(0); s.ue(0); s.ue(2); s.ue(0);
  s.put(0, 1); s.ue(0); s.ue(0); s.put(1, 1); s.put(1, 1); s.put(0, 1); s.put(0, 1);
  const p = new Bits();
  p.ue(0); p.ue(0); p.put(0, 1); p.put(0, 1); p.ue(0); p.ue(0); p.ue(0);
  p.put(0, 1); p.put(0, 2); p.ue(0); p.ue(0); p.ue(0); p.put(0, 1); p.put(0, 1); p.put(0, 1);
  const sps = s.finish(0x67), pps = p.finish(0x68);
  const samples = [0, 1].map(index => {
    const picture = new Bits();
    picture.ue(0); picture.ue(2); picture.ue(0); picture.put(0, 4); picture.ue(index);
    picture.put(0, 1); picture.put(0, 1); picture.ue(0); picture.ue(25); picture.align();
    for (let pixel = 0; pixel < 384; pixel++) picture.put(pixel < 256 ? 32 + seed + index * 16 : 128, 8);
    const nal = picture.finish(0x65); return Buffer.concat([u32(nal.length), nal]);
  });
  const ftyp = atom("ftyp", Buffer.from("isom"), u32(512), Buffer.from("isomiso2avc1mp41"));
  const movie = Buffer.alloc(100), track = Buffer.alloc(84), media = Buffer.alloc(24), sample = Buffer.alloc(78);
  movie.writeUInt32BE(1000, 12); movie.writeUInt32BE(4000, 16); movie.writeUInt32BE(65536, 20);
  movie.writeUInt16BE(256, 24); movie.writeUInt32BE(2, 96);
  track.writeUInt32BE(7, 0); track.writeUInt32BE(1, 12); track.writeUInt32BE(4000, 20);
  track.writeUInt32BE(16 * 65536, 76); track.writeUInt32BE(16 * 65536, 80);
  for (const [buffer, offset] of [[movie, 36], [track, 40]] as const)
    [65536, 0, 0, 0, 65536, 0, 0, 0, 1073741824].forEach((value, index) => buffer.writeUInt32BE(value, offset + index * 4));
  media.writeUInt32BE(16384, 12); media.writeUInt32BE(65536, 16); media.writeUInt16BE(0x55c4, 20);
  sample.writeUInt16BE(1, 6); sample.writeUInt16BE(16, 24); sample.writeUInt16BE(16, 26);
  sample.writeUInt32BE(72 * 65536, 28); sample.writeUInt32BE(72 * 65536, 32);
  sample.writeUInt16BE(1, 40); sample.writeUInt16BE(24, 74); sample.writeUInt16BE(65535, 76);
  const avc = atom("avcC", Buffer.from([1, sps[1], sps[2], sps[3], 255, 225]), u16(sps.length), sps, Buffer.from([1]), u16(pps.length), pps);
  const table = atom("stbl", atom("stsd", u32(0), u32(1), atom("avc1", sample, avc)),
    atom("stts", u32(0), u32(1), u32(2), u32(32768)), atom("stsc", u32(0), u32(1), u32(1), u32(2), u32(1)),
    atom("stsz", u32(0), u32(0), u32(2), ...samples.map(bytes => u32(bytes.length))),
    atom("stco", u32(0), u32(1), u32(ftyp.length + 8)), atom("stss", u32(0), u32(2), u32(1), u32(2)));
  const minf = atom("minf", atom("vmhd", u32(1), Buffer.alloc(8)),
    atom("dinf", atom("dref", u32(0), u32(1), atom("url ", u32(1)))), table);
  return Buffer.concat([ftyp, atom("mdat", ...samples), atom("moov", atom("mvhd", movie), atom("trak", atom("tkhd", track),
    atom("mdia", atom("mdhd", media), atom("hdlr", u32(0), u32(0), Buffer.from("vide"), Buffer.alloc(12), Buffer.from("VideoHandler\0")), minf)))]);
}

async function setup(db: DB, prefix: string) {
  const [medium] = await db.insert(schema.mediums).values({ slug: prefix, name: prefix, phase: "gas", density: 1.225,
    viscosityModel: "constant", constantDynamicViscosity: 1.8375e-5, dynamicViscosity: 1.8375e-5,
    kinematicViscosity: 1.5e-5, speedOfSound: 357.14285714285717 }).returning();
  const [flow] = await db.insert(schema.flowConditions).values({ slug: prefix, name: prefix, mediumId: medium.id,
    speedMps: 25, density: 1.225, dynamicViscosity: 1.8375e-5, kinematicViscosity: 1.5e-5, mach: 0.07 }).returning();
  const [geometry] = await db.insert(schema.referenceGeometryProfiles).values({ slug: prefix, name: prefix,
    geometryType: "airfoil_2d", referenceLengthKind: "chord", referenceLengthM: 0.156127 }).returning();
  const [boundary] = await db.insert(schema.boundaryProfiles).values({ slug: prefix, name: prefix }).returning();
  const [mesh] = await db.insert(schema.meshProfiles).values({ slug: prefix, name: prefix }).returning();
  const [solver] = await db.insert(schema.solverProfiles).values({ slug: prefix, name: prefix }).returning();
  const [scheduling] = await db.insert(schema.schedulingProfiles).values({ slug: prefix, name: prefix }).returning();
  const [output] = await db.insert(schema.outputProfiles).values({ slug: prefix, name: prefix }).returning();
  const [sweep] = await db.insert(schema.sweepDefinitions).values({ slug: prefix, name: prefix, aoaList: [-4] }).returning();
  const [bc] = await db.insert(schema.boundaryConditions).values({ slug: prefix, name: prefix, mediumId: medium.id,
    reynolds: Math.round(flow.speedMps * geometry.referenceLengthM / flow.kinematicViscosity),
    referenceChordM: geometry.referenceLengthM, temperatureK: flow.temperatureK, pressurePa: flow.pressurePa,
    speedMps: flow.speedMps, density: flow.density, dynamicViscosity: flow.dynamicViscosity,
    kinematicViscosity: flow.kinematicViscosity, mach: flow.mach }).returning();
  const [preset] = await db.insert(schema.simulationPresets).values({ slug: prefix, name: prefix,
    flowConditionId: flow.id, referenceGeometryProfileId: geometry.id, boundaryProfileId: boundary.id, meshProfileId: mesh.id,
    solverProfileId: solver.id, schedulingProfileId: scheduling.id, outputProfileId: output.id,
    sweepDefinitionId: sweep.id, legacyBoundaryConditionId: bc.id, enabled: false }).returning();
  const resolved = await ensureSimulationPresetRevision(db, preset.id);
  if (!resolved?.revision.solverImplementationId) throw new Error("Recorded diagnostic fixture requires seeded solver implementations");
  return { bcId: bc.id, revision: resolved.revision, speedMps: resolved.snapshot.flowState.speedMps };
}

type FixtureOptions = {
  queuedOrigin?: boolean;
  queuedUnitAoaDeg?: number;
  rawFields?: string[];
  renderedFields?: string[];
  singleState?: boolean;
  bundleMethod?: string;
  manifestMethod?: string;
  memberMethod?: string;
  blobGeneration?: string;
  omitMember?: boolean;
};

async function createFixture(db: DB, directory: string, options: FixtureOptions) {
  const prefix = `recorded-registration-${randomUUID()}`, { bcId, revision, speedMps } = await setup(db, prefix);
  const [category] = await db.insert(schema.categories).values({ slug: prefix, name: prefix, path: prefix, depth: 0 }).returning();
  const [foil] = await db.insert(schema.airfoils).values({ slug: prefix, name: prefix, categoryId: category.id, source: "test",
    points: [{ x: 1, y: 0 }, { x: 0.5, y: 0.07 }, { x: 0, y: 0 }, { x: 0.5, y: -0.07 }, { x: 1, y: 0 }] }).returning();
  const jobId = randomUUID(), selectedJobId = randomUUID(), attemptId = randomUUID();
  await db.insert(schema.simJobs).values({ id: jobId, airfoilId: foil.id, bcIds: [bcId],
    simulationPresetRevisionId: revision.id, referenceChordM: revision.referenceLengthM,
    status: "failed", engineJobId: jobId, finishedAt: new Date(), ingestedAt: new Date(),
    requestPayload: { setupSnapshot: revision.snapshot } });
  // The exact-attempt uniqueness key includes the job, result, AoA and regime,
  // but not the case slug. The accepted sentinel is a separate calculation.
  await db.insert(schema.simJobs).values({ id: selectedJobId, airfoilId: foil.id, bcIds: [bcId],
    simulationPresetRevisionId: revision.id, referenceChordM: revision.referenceLengthM,
    status: "done", engineJobId: selectedJobId, finishedAt: new Date(), ingestedAt: new Date(),
    requestPayload: { setupSnapshot: revision.snapshot } });
  const [selectedResult] = await db.insert(schema.results).values({ airfoilId: foil.id, bcId, simulationPresetRevisionId: revision.id,
    aoaDeg: options.queuedOrigin ? 4 : -4, status: "done", source: "solved", regime: "urans", unsteady: true, converged: true,
    cl: -0.4, cd: 0.02, cm: -0.03, clCd: -20, methodKey: "openfoam.urans", solverImplementationId: revision.solverImplementationId,
    engineJobId: selectedJobId, engineCaseSlug: "accepted-fixture", simJobId: selectedJobId }).returning();
  // A separately classified exact attempt is an acceptance/pointer sentinel.
  // Registering diagnostic pictures must preserve this row and its verdict.
  const selectedAttemptId = await createAcceptedPrecalcAttemptFixture(db, selectedResult.id);
  await db.update(schema.results).set({ currentResultAttemptId: selectedAttemptId }).where(eq(schema.results.id, selectedResult.id));
  // Match a failed ingestion's empty pending cell without borrowing the
  // accepted sentinel's selection or pretending its queued origin is work.
  const [result] = options.queuedOrigin ? await db.insert(schema.results).values({ airfoilId: foil.id, bcId,
    simulationPresetRevisionId: revision.id, aoaDeg: -4, status: "pending", source: "queued",
    simJobId: jobId, engineJobId: jobId }).returning() : [selectedResult];
  const [attempt] = await db.insert(schema.resultAttempts).values({ id: attemptId, resultId: result.id, airfoilId: foil.id, bcId,
    simulationPresetRevisionId: revision.id, aoaDeg: -4, simJobId: jobId, engineJobId: jobId, engineCaseSlug: "interrupted-fixture",
    methodKey: "openfoam.urans", solverImplementationId: revision.solverImplementationId,
    status: "failed", source: options.queuedOrigin ? "queued" : "solved", regime: "urans", unsteady: true, validForPolar: false, converged: false,
    ...(options.queuedOrigin ? { cl: -0.4, cd: 0.02, cm: -0.03 } : {}),
    error: "isolated integration fixture: interrupted URANS", evidencePayload: { fidelity: "urans_full", fixture: prefix,
      ...(options.queuedOrigin ? { solver_active_seconds: queuedActiveSeconds, solver_budget: { exhausted: false } } : {}) } }).returning();
  await db.insert(schema.forceHistory).values({ resultId: result.id, resultAttemptId: attemptId,
    t: [0, 1.25, 2.5], cl: [-0.3, -0.5, -0.4], cd: [0.02, 0.03, 0.02], cm: [-0.02, -0.04, -0.03] });
  const times = options.singleState ? ["1.2500"] : ["1.2500", "2.5"];
  const rawFields = options.rawFields ?? ["p"];
  const entries = times.flatMap(time => rawFields.map(field => {
    const path = `time_directories/${time}/${field}`, bytes = Buffer.from(`test-only raw field ${attemptId} ${path}\n`);
    return { path, sha256: diagnosticSha(bytes), byteSize: bytes.length };
  }));
  const manifestBytes = Buffer.from(JSON.stringify({ files: entries }));
  const sourceSha = diagnosticSha(manifestBytes), archiveSha = diagnosticSha(`test-only archived bytes ${attemptId}`);
  const objectKey = `solver-evidence/v1/sha256/${archiveSha.slice(0, 2)}/${archiveSha}.tar.zst`;
  const verifiedAt = new Date(), remote = { schemaVersion: 1 as const, format: "tar+zstd" as const, bucket: "recorded-diagnostic-fixture",
    objectKey, generation: diagnosticGeneration, storedSha256: archiveSha, storedSize: 4096,
    tarSha256: diagnosticSha(`test-only tar bytes ${attemptId}`), tarSize: 8192, crc32c: "AAAAAA==", zstdLevel: 10, createdAt: verifiedAt.toISOString() };
  const solverId = randomUUID(), promiseId = randomUUID(), pointId = randomUUID(), uploadId = randomUUID(), instanceId = randomUUID();
  await db.execute(sql`INSERT INTO registered_remote_solvers(id,instance_id,instance_name,cpu_capacity,cpu_budget,max_active_polar_promises,auth_token_hash)
    VALUES(${solverId}::uuid,${instanceId},'test-only recorded diagnostic source',1,1,1,${diagnosticSha(instanceId)})`);
  await db.execute(sql`INSERT INTO sync_sweep_promises(id,registered_solver_id,airfoil_id,simulation_preset_revision_id,aoa_count,"expiresAt",status,source_instance_id,request_payload)
    VALUES(${promiseId}::uuid,${solverId}::uuid,${foil.id}::uuid,${revision.id}::uuid,1,clock_timestamp()+interval '1 hour','active',${instanceId},${JSON.stringify({ solverId })}::jsonb)`);
  await db.execute(sql`INSERT INTO sync_sweep_promise_points(id,promise_id,airfoil_id,simulation_preset_revision_id,aoa_deg,status)
    VALUES(${pointId}::uuid,${promiseId}::uuid,${foil.id}::uuid,${revision.id}::uuid,-4,'active')`);
  await db.execute(sql`INSERT INTO sync_brokered_evidence_uploads(id,idempotency_key,promise_id,promise_point_id,solver_id,source_instance_id,
    remote_result_id,remote_result_attempt_id,aoa_deg,engine_job_id,engine_case_slug,bucket,object_key,generation,stored_sha256,stored_byte_size,
    tar_sha256,tar_byte_size,manifest_sha256,manifest_byte_size,zstd_level,bundled_file_count,crc32c,state,verified_at)
    VALUES(${uploadId}::uuid,${randomUUID()}::uuid,${promiseId}::uuid,${pointId}::uuid,${solverId}::uuid,${instanceId},${randomUUID()}::uuid,${randomUUID()}::uuid,
      -4,${jobId},${attempt.engineCaseSlug},${remote.bucket},${objectKey},${remote.generation},${archiveSha},${remote.storedSize},
      ${remote.tarSha256},${remote.tarSize},${sourceSha},${manifestBytes.length},10,${entries.length},${remote.crc32c},'verified',${verifiedAt.toISOString()}::timestamptz)`);
  const owner = { resultId: result.id, resultAttemptId: attemptId, airfoilId: foil.id, simJobId: jobId,
    engineJobId: jobId, engineCaseSlug: attempt.engineCaseSlug, aoaDeg: -4, methodKey: "openfoam.urans", solverImplementationId: revision.solverImplementationId };
  const evidenceBase = `evidence/${attemptId}`;
  const [manifest] = await db.insert(schema.solverEvidenceArtifacts).values({ ...owner, kind: "manifest", methodKey: options.manifestMethod ?? owner.methodKey,
    storageKey: `${prefix}/manifest.json`,
    mimeType: "application/json", sha256: sourceSha, byteSize: manifestBytes.length, metadata: { evidenceBase } }).returning();
  const [bundle] = await db.insert(schema.solverEvidenceArtifacts).values({ ...owner, kind: "engine_bundle", methodKey: options.bundleMethod ?? owner.methodKey,
    storageKey: objectKey, mimeType: "application/zstd", sha256: archiveSha, byteSize: remote.storedSize, metadata: {
      evidenceBase, remoteEvidenceUploadId: uploadId, storageBackend: "gcs", bucket: remote.bucket, objectKey, generation: remote.generation,
      crc32c: remote.crc32c, tarSha256: remote.tarSha256, tarByteSize: String(remote.tarSize), manifestSha256: sourceSha, manifestByteSize: String(manifestBytes.length),
    } }).returning();
  const [blob] = await db.insert(schema.solverEvidenceBlobs).values({ backend: "gcs", bucket: remote.bucket, objectKey,
    generation: options.blobGeneration ?? remote.generation,
    compression: "zstd", mimeType: "application/zstd", sha256: archiveSha, byteSize: remote.storedSize, crc32c: remote.crc32c,
    uncompressedTarSha256: remote.tarSha256, uncompressedTarByteSize: remote.tarSize, verifiedAt, metadata: { archiveFormat: "tar+zstd", zstdLevel: 10 } }).returning();
  const [archive] = await db.insert(schema.solverEvidenceArchives).values({ resultId: result.id, resultAttemptId: attemptId, sourceArtifactId: bundle.id, blobId: blob.id }).returning();
  const members = await db.insert(schema.solverEvidenceArtifacts).values(entries.map(entry => ({ ...owner, kind: "field_data" as const,
    methodKey: options.memberMethod ?? owner.methodKey,
    storageKey: `${prefix}/${entry.path}`, mimeType: "application/octet-stream", sha256: entry.sha256, byteSize: entry.byteSize }))).returning();
  await db.insert(schema.solverEvidenceArtifactMembers).values([{ archiveId: archive.id, artifactId: manifest.id, memberPath: "evidence_manifest.json" },
    ...members.flatMap((member, index) => options.omitMember && index === 0 ? []
      : [{ archiveId: archive.id, artifactId: member.id, memberPath: entries[index].path }])]);
  await db.execute(sql`UPDATE sync_brokered_evidence_uploads SET state='bound',bound_at=clock_timestamp(),canonical_result_id=${result.id}::uuid,
    canonical_result_attempt_id=${attemptId}::uuid,canonical_artifact_id=${bundle.id}::uuid WHERE id=${uploadId}::uuid`);
  return { db, directory, resultId: result.id, attemptId, selectedAttemptId, selectedResultId: selectedResult.id, jobId, selectedJobId,
    referenceChordM: revision.referenceLengthM, speedMps, airfoilId: foil.id, revisionId: revision.id,
    archiveId: archive.id, blobId: blob.id, bundleId: bundle.id, manifestId: manifest.id, uploadId, times, rawFields, manifestBytes, remote };
}

type RegistrationScope = Parameters<Parameters<typeof withRepairedPreciseMediaFixture>[2]>[1];

// The repair fixture describes a completed job. A queued-origin diagnostic
// instead needs a finished failed owner, its original digest and a real stop
// proof. Establish that state before inserting either immutable receipt.
async function createQueuedOriginScope(db: DB, f: Awaited<ReturnType<typeof createFixture>>, options: FixtureOptions): Promise<RegistrationScope> {
  const [epoch] = await db.execute(sql`SELECT id FROM calculation_epochs WHERE current FOR SHARE`);
  if (!epoch) throw new Error("Recorded diagnostic fixture requires a current epoch");
  const [source] = await db.execute(sql`SELECT ${attemptDigestColumns(sql`attempt`, true)},
    foil.points,revision.snapshot FROM result_attempts attempt
    JOIN airfoils foil ON foil.id=attempt.airfoil_id
    JOIN simulation_preset_revisions revision ON revision.id=attempt.simulation_preset_revision_id
    WHERE attempt.id=${f.attemptId}::uuid`);
  const snapshot = source.snapshot as SimulationSetupSnapshot, digest = originalAttemptDigest(source);
  if (!snapshot.material || !digest) throw new Error("Recorded diagnostic fixture requires the original material and attempt digest");
  const target = createAnalysisTarget({ airfoilId: f.airfoilId, points: source.points as Array<{ x: number; y: number }>, snapshot,
    material: { ...snapshot.material, speedOfSound: snapshot.material.speedOfSound ?? null },
    transition: { model: "fully_turbulent", nCrit: 9, upper: 0, lower: 0 }, branch: "increasing" });
  const campaignId = randomUUID(), planRevisionId = randomUUID(), generationId = randomUUID(), workId = randomUUID();
  const unitId = randomUUID(), token = randomUUID(), epochId = String(epoch.id);
  const recipe = { selection: { solver: "pimpleFoam", regime: "urans" }, fidelity: "urans_full" };
  const recipeId = analysisContentHash({ sourceRevisionId: f.revisionId, recipe });
  await db.execute(sql`INSERT INTO sim_campaigns(id,slug,name,idempotency_key,status)
    VALUES(${campaignId}::uuid,${campaignId},'Recorded failed precise diagnostic',${campaignId},'active')`);
  await db.execute(sql`INSERT INTO sim_campaign_plan_revisions(id,campaign_id,revision_number,kind,plan,summary)
    VALUES(${planRevisionId}::uuid,${campaignId}::uuid,1,'initial','{}','{}')`);
  await db.execute(sql`UPDATE sim_campaigns SET current_plan_revision_id=${planRevisionId}::uuid WHERE id=${campaignId}::uuid`);
  await db.execute(sql`INSERT INTO progressive_generations(id,epoch_id,campaign_id,plan_revision_id,scope_key,scope_signature,stage,status)
    VALUES(${generationId}::uuid,${epochId}::uuid,${campaignId}::uuid,${planRevisionId}::uuid,${generationId},
      ${analysisContentHash({ targetId: target.signature, angles: [-4], recipeId })},3,'active')`);
  await db.execute(sql`INSERT INTO polar_analysis_targets(id,airfoil_id,physical)
    VALUES(${target.signature},${f.airfoilId}::uuid,${JSON.stringify(target.physical)}::jsonb)`);
  await db.execute(sql`INSERT INTO progressive_generation_targets(generation_id,target_id,revision_id,angles,recipes)
    VALUES(${generationId}::uuid,${target.signature},${f.revisionId}::uuid,ARRAY[-4]::float8[],${JSON.stringify({ precise: recipe })}::jsonb)`);
  await db.execute(sql`INSERT INTO progressive_work(id,generation_id,target_id,stage,state)
    VALUES(${workId}::uuid,${generationId}::uuid,${target.signature},3,'gap')`);
  await db.execute(sql`INSERT INTO progressive_cfd_execution_recipes(id,source_revision_id,recipe,execution_revision_id)
    VALUES(${recipeId},${f.revisionId}::uuid,${JSON.stringify(recipe)}::jsonb,${f.revisionId}::uuid)`);
  await db.execute(sql`INSERT INTO progressive_cfd_units(id,work_id,aoa_deg,ordinal,purpose,recipe,reason,policy_version,
    active_budget_seconds,active_seconds,state,attempts,error)
    VALUES(${unitId}::uuid,${workId}::uuid,${options.queuedUnitAoaDeg ?? -4},0,'precise',${JSON.stringify(recipe)}::jsonb,
      'original precise calculation','recorded-diagnostic-fixture',32400,${queuedActiveSeconds},'gap',1,'interrupted URANS')`);
  await db.execute(sql`INSERT INTO progressive_cfd_attempts(token,unit_id,owner,execution_recipe_id,sim_job_id,
    started_at,lease_until,outcome,active_seconds,finished_at,error)
    VALUES(${token}::uuid,${unitId}::uuid,'original precise owner',${recipeId},${f.jobId}::uuid,
      clock_timestamp()-interval '4 hours',clock_timestamp()-interval '15 minutes','failed',${queuedActiveSeconds},
      clock_timestamp()-interval '10 minutes','interrupted URANS')`);
  const request = { setupSnapshot: snapshot, progressive: { executionId: f.jobId, epochId, generationId,
    targetId: target.signature, stage: 3, recipeId, tokens: [token] }, engineRequest: { execution_id: f.jobId } };
  await db.execute(sql`UPDATE sim_jobs SET campaign_id=${campaignId}::uuid,status='failed',engine_state='failed',
    request_payload=${JSON.stringify(request)}::jsonb WHERE id=${f.jobId}::uuid`);
  await db.execute(sql`INSERT INTO progressive_cfd_evidence(attempt_token,result_attempt_id,evidence_signature,solver_active_seconds,budget_guard_exhausted)
    VALUES(${token}::uuid,${f.attemptId}::uuid,${digest},${queuedActiveSeconds},false)`);
  const proof = { version: 1 as const, job_id: f.jobId, execution_stopped: true as const, producer_stopped: true as const,
    namespace_verified: true as const, remaining: [], error: null, fence: "terminal_result" as const,
    ownership_basis: "recorded_execution_namespace" as const, observed_at: new Date().toISOString() };
  validateProgressiveExecutionStopProof(proof);
  await db.execute(sql`INSERT INTO progressive_cfd_execution_stops(sim_job_id,engine_job_id,epoch_id,proof,proof_signature,observed_at)
    VALUES(${f.jobId}::uuid,${f.jobId},${epochId}::uuid,${JSON.stringify(proof)}::jsonb,${analysisContentHash(proof)},${proof.observed_at}::timestamptz)`);
  return { campaignId, planRevisionId, generationId, epochId, recoveries: [], units: [{ id: unitId, token, resultAttemptId: f.attemptId, workId }] };
}

async function attachMedia(f: Awaited<ReturnType<typeof createFixture>>, renderedFields?: string[]) {
  const [pins] = await f.db.execute(sql`SELECT encode(sha256(convert_to(to_jsonb(revision)::text,'UTF8')),'hex') AS setup,
    encode(sha256(convert_to(jsonb_build_array(a.id,r.id,a.engine_job_id,a.engine_case_slug,a.method_key,a.simulation_preset_revision_id,
      a.aoa_deg,a.cl,a.cd,a.cm,b.generation,b.stored_sha256,b.manifest_sha256,revision.snapshot,foil.points)::text,'UTF8')),'hex') AS provenance
    FROM result_attempts a JOIN results r ON r.id=a.result_id JOIN simulation_preset_revisions revision ON revision.id=a.simulation_preset_revision_id
    JOIN airfoils foil ON foil.id=a.airfoil_id JOIN sync_brokered_evidence_uploads b ON b.canonical_result_attempt_id=a.id WHERE a.id=${f.attemptId}::uuid`);
  const native = renderedFields ?? f.rawFields;
  const specifications: Record<string, [string[], string]> = {
    velocity_magnitude: [["U"], "magnitude_of_recorded_velocity"], velocity_x: [["U"], "recorded_velocity_x"], velocity_y: [["U"], "recorded_velocity_y"],
    pressure: [["p"], "recorded_scalar"], pressure_coefficient: [["p"], "original_reference_pressure_coefficient"],
    vorticity: [["U"], "curl_of_recorded_velocity"], turbulent_kinetic_energy: [["k"], "recorded_scalar"], turbulent_viscosity: [["nut"], "recorded_scalar"],
  };
  const fields: Record<string, unknown> = {}, unavailableFields: Record<string, unknown> = {};
  const instants = f.times.map(sourceTime => ({ sourceTime, actualTime: Number(sourceTime) }));
  for (const [field, [sources, operation]] of Object.entries(specifications)) {
    const missing = sources.filter(name => !native.includes(name));
    if (missing.length) { unavailableFields[field] = { missingSourceFields: missing, frames: instants.map(instant => ({ ...instant, missingSourceFields: missing })) }; continue; }
    const artifact = async (image: boolean) => {
      const path = `${field}.${image ? "png" : "mp4"}`, bytes = image ? png(`${f.attemptId}:${field}`) : mp4(Object.keys(fields).length);
      await writeFile(join(f.directory, path), bytes, { mode: 0o600 });
      return { path, mimeType: image ? "image/png" : "video/mp4", sha256: diagnosticSha(bytes), byteSize: bytes.length,
        frameCount: image ? 1 : 2, ...(image ? instants[instants.length - 1] : {}) };
    };
    fields[field] = { sourceFields: sources, valueOperation: operation, frames: instants.map(instant => ({ ...instant, sourceFields: sources, valueOperation: operation })),
      unavailableFrames: [], still: await artifact(true), video: instants.length >= 2 ? await artifact(false) : null,
      ...(instants.length === 1 ? { videoUnavailableReason: "fewer_than_two_distinct_recorded_times" } : {}) };
  }
  const manifest = { schemaVersion: 1, kind: "recorded-time-diagnostic-media", scientificAcceptance: "not_assessed", temporalStatistic: "none",
    attemptId: f.attemptId, provenanceSignature: String(pins.provenance), archiveSha256: f.remote.storedSha256,
    sourceManifestSha256: diagnosticSha(f.manifestBytes), referenceSha256: diagnosticSha(`reference ${f.attemptId}`),
    conversionMetadataSha256: diagnosticSha(`native conversion ${f.attemptId}`), nativeExecutableSha256: diagnosticSha("test-only native executable"),
    geometrySha256: diagnosticSha("test-only geometry"), reference: { schemaVersion: 1, setupSha256: String(pins.setup), chord: f.referenceChordM, freestreamSpeed: f.speedMps, reportedCoefficients: null },
    initialOwner: { uid: process.geteuid!(), gid: process.getegid!() }, frameCount: instants.length,
    frames: instants.map((instant, index) => ({ ...instant, path: `VTK/state_${index}/internal.vtu`, byteSize: 1, sha256: diagnosticSha(`native-frame-${index}`), fields: native })),
    playback: { fps: 0.5, secondsPerFrame: 2, timing: "uniform_hold_with_exact_source_time_captions", repeatedFrames: false, interpolatedFrames: false },
    fields, unavailableFields, nativeFieldsWithoutImageStyle: [] };
  const bytes = Buffer.from(JSON.stringify(manifest));
  await writeFile(join(f.directory, "diagnostic_media.json"), bytes, { mode: 0o600 });
  const verify = vi.fn(async (request: VerifyRemoteEvidenceManifestRequest): Promise<VerifyRemoteEvidenceManifestResponse> => {
    expect(request).toEqual({ remote: f.remote, manifestBase64: f.manifestBytes.toString("base64"), manifestSha256: diagnosticSha(f.manifestBytes),
      manifestByteSize: f.manifestBytes.length, manifestMemberSetSha256: manifestMemberSetSha256(parseEvidenceManifest(f.manifestBytes).memberSet),
      manifestMemberCount: parseEvidenceManifest(f.manifestBytes).memberSet.length });
    const { manifestBase64: _bytes, ...proof } = request; return { state: "verified", ...proof };
  });
  const engine = { verifyRemoteEvidenceManifest: verify };
  const input: RecordedDiagnosticRegistrationOptions = { db: f.db, engine, mode: "dry-run", resultId: f.resultId, attemptId: f.attemptId,
    archiveGeneration: f.remote.generation, expectedSetupSha256: String(pins.setup), sourceManifestBytes: f.manifestBytes,
    proof: { directory: f.directory, expectedManifestSha256: diagnosticSha(bytes), expectedProvenanceSignature: manifest.provenanceSignature,
      expectedArchiveSha256: manifest.archiveSha256, expectedSourceManifestSha256: manifest.sourceManifestSha256,
      expectedReferenceSha256: manifest.referenceSha256, expectedConversionMetadataSha256: manifest.conversionMetadataSha256,
      expectedNativeExecutableSha256: manifest.nativeExecutableSha256, expectedSourceTimes: f.times } };
  return { input, verify, engine };
}

async function transport(f: Awaited<ReturnType<typeof createFixture>>) {
  const objects = new Map<string, { bytes: Buffer; object: StoredResultMediaObject }>();
  const metadataOverrides = new Map<string, Record<string, unknown>>();
  const reads: string[] = [];
  const putFile = vi.fn(async (input: Parameters<ResultMediaObjectStore["putFile"]>[0]): Promise<StoredResultMediaObject> => {
    const bytes = await readFile(input.localPath), crc = new CRC32C(); crc.update(bytes);
    expect(bytes.length).toBe(input.byteSize); expect(diagnosticSha(bytes)).toBe(input.sha256);
    const object: StoredResultMediaObject = { backend: "gcs", bucket: `diagnostic-media-${f.attemptId}`,
      objectKey: `result-media/v1/sha256/${input.sha256.slice(0, 2)}/${input.sha256}`, generation: diagnosticGeneration,
      sha256: input.sha256, byteSize: input.byteSize, mimeType: input.mimeType, crc32c: crc.toString(), verifiedAt: new Date() };
    objects.set(object.objectKey, { bytes, object }); return object;
  });
  vi.spyOn(objectStore, "configuredResultMediaObjectStore").mockReturnValue({ putFile } as unknown as ResultMediaObjectStore);
  vi.spyOn(Storage.prototype, "bucket").mockImplementation((bucket: string) => ({ file: (key: string, options?: { generation?: string }) => {
    const interceptors: Array<{ request(options: { uri: string; qs?: Record<string, unknown> }): unknown }> = [];
    const get = () => {
      const found = objects.get(key); if (!found) throw Object.assign(new Error("missing exact generation"), { code: 404 });
      expect(bucket).toBe(found.object.bucket); expect(options?.generation).toBe(diagnosticGeneration);
      let request: unknown = { uri: "https://storage.invalid/exact", qs: { alt: "media" } };
      for (const interceptor of interceptors) request = interceptor.request(request as { uri: string });
      expect(request).toMatchObject({ qs: { generation: diagnosticGeneration, alt: "media" }, timeout: 30_000 }); return found;
    };
    return { interceptors, getMetadata: async () => { const { object } = get(); return [{ generation: object.generation,
      size: String(object.byteSize), contentType: object.mimeType, crc32c: object.crc32c, ...metadataOverrides.get(key) }]; }, createReadStream: (options: unknown) => {
      expect(options).toEqual({ validation: "crc32c", decompress: false }); reads.push(key);
      const { bytes } = get(); return Readable.from([bytes.subarray(0, 7), bytes.subarray(7)]);
    } };
  } }) as unknown as ReturnType<Storage["bucket"]>);
  return { objects, metadataOverrides, reads, putFile };
}

export type RecordedRegistrationFixture = Awaited<ReturnType<typeof createFixture>> & Awaited<ReturnType<typeof attachMedia>> &
  Awaited<ReturnType<typeof transport>> & { scope: RegistrationScope };

/** Real PostgreSQL rows and savepoints, always rolled back. This does not
 * launch campaigns, mutate global policy, or retain fixture archive/media rows.
 * Only the external archive verifier and GCS transport are substituted. */
export async function withRecordedRegistrationFixture(db: DB, verify: (fixture: RecordedRegistrationFixture) => Promise<void>, options: FixtureOptions = {}) {
  const directory = await mkdtemp(join(tmpdir(), "recorded-registration-")); await chmod(directory, 0o700);
  const rollback = new Error("rollback isolated recorded diagnostic registration fixture");
  try {
    await db.transaction(async rawTx => {
      const tx = rawTx as unknown as DB, f = await createFixture(tx, directory, options);
      const verifyScope = async (connection: DB, scope: RegistrationScope) => {
        await connection.execute(sql`UPDATE sim_jobs SET request_payload=request_payload || jsonb_build_object('setupSnapshot',revision.snapshot)
          FROM simulation_preset_revisions revision WHERE sim_jobs.id=${f.jobId}::uuid AND revision.id=sim_jobs.simulation_preset_revision_id`);
        const fixture = { ...f, db: connection }, media = await attachMedia(fixture, options.renderedFields);
        await verify({ ...fixture, ...media, ...await transport(fixture), scope });
      };
      if (options.queuedOrigin) await verifyScope(tx, await createQueuedOriginScope(tx, f, options));
      else await withRepairedPreciseMediaFixture(tx, [f.attemptId], verifyScope);
      throw rollback;
    }, { isolationLevel: "serializable" });
  } catch (error) { if (error !== rollback) throw error; }
  finally { vi.restoreAllMocks(); await rm(directory, { recursive: true, force: true }); }
}

export function register(f: RecordedRegistrationFixture, overrides: Partial<RecordedDiagnosticRegistrationOptions> = {}) {
  return registerRecordedDiagnosticMedia({ ...f.input, ...overrides });
}
