import { createHash } from "node:crypto";
import { isAbsolute } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { canonicalAnalysisJson, type DB } from "@aerodb/db";
import type { Sql } from "@aerodb/db/client";
import { withProgressiveReportReadSignal, withWorkerReportDeliveryReads } from "@aerodb/db/progressive-report-reader";
import { sql } from "drizzle-orm";
import { configuredDeploymentRole } from "./config";
import { inspectLegacyClosedRansCustody, isClosedProgressiveNativeOwner, withClosedWorkerRetentionLease } from "./closed-progressive-retention";
import { RetentionFiles, type LegacyClosedRansInventory } from "./retention-files";
import { callNative, readLegacyClosedRansState, type LegacyClosedRansState } from "./worker-retirement";
import { assertOrdinaryRegisteredCustody, assertRegisteredCheckpointReleased } from "./registered-retention-owner";
import type { WorkerRetirementOriginalMedia } from "./worker-retirement-original-media";
import { prepareWorkerRetirementDualMedia } from "./worker-retirement-dual-media";
import type { LegacyNativeOriginalAuthority, NativeMediaAggregate } from "./native-original-media-custody-client";

const kind = "legacy-closed-rans-retirement" as const;
const sha = /^[a-f0-9]{64}$/;
const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const digest = (value: unknown) => createHash("sha256").update(canonicalAnalysisJson(value)).digest("hex");
type Options = {
  action: "preview" | "prepare" | "prepare-preview" | "apply" | "recover";
  volume: string;
  timeoutMs: number;
  signal: AbortSignal;
  plan?: string;
  retentionSql?: Sql;
};
type NativeReceipt = {version:1;job:string;plan:string;files:number;allocatedBytes:number;status:"planned"|"removed"};
type Adoption = {inventorySha256:string;scientificSha256:string;originalStripSha256:string;strippedAt:string};
type Authorization = NativeReceipt & {
  kind: typeof kind;
  state: "authorized" | "removed";
  authority: string;
  authorizedAt: string;
  removedAt?: string;
  originalStrip: LegacyClosedRansState["originalStrip"];
  inventory: LegacyClosedRansInventory;
  adoption: Adoption;
  restoreSha256: string;
  originalMedia: WorkerRetirementOriginalMedia["receipt"][];
  selectedMedia?: WorkerRetirementOriginalMedia["receipt"][];
};

function identity({retirement: _retirement, ...state}: LegacyClosedRansState) { return digest(state); }
function legacyMediaAuthority(adoption: Adoption): LegacyNativeOriginalAuthority {
  return {inventorySha256: adoption.inventorySha256, scientificSha256: adoption.scientificSha256,
    originalStripSha256: adoption.originalStripSha256, strippedAt: adoption.strippedAt};
}
function legacyMediaAggregate(authority: LegacyNativeOriginalAuthority): NativeMediaAggregate {
  return {planSha256: authority.originalStripSha256, scientificSha256: authority.scientificSha256,
    mediaSha256: authority.inventorySha256};
}
function selectedMediaInventory(rows: LegacyClosedRansState["media"]) {
  return rows.filter(row => row.storage_key.includes("/scaled_media/")).map(row => ({
    mediaId: row.id, path: row.storage_key, sha256: row.sha256, byteSize: Number(row.byte_size),
    mimeType: row.mime_type, remoteResultId: row.result_id, remoteAttemptId: row.result_attempt_id,
  }));
}
function mediaPacket(rows: LegacyClosedRansState["media"], prepared: Awaited<ReturnType<typeof prepareWorkerRetirementDualMedia>>) {
  const inventory = selectedMediaInventory(rows);
  return inventory.length ? {selectedMedia: prepared.selectedMedia, selectedMediaInventory: inventory} : {};
}

async function owner(db: DB, job: string, prior: LegacyClosedRansState, signal: AbortSignal) {
  if (await assertOrdinaryRegisteredCustody(db,job,signal) !== prior.assignment ||
      await assertRegisteredCheckpointReleased(db,job,signal) !== prior.assignment)
    throw Error("Legacy registered assignment or checkpoint changed");
}

/** Ordinary media/manifest readers have authenticated restore routes. An
 * unrelated row, render, or cached local copy cannot borrow that authority. */
async function references(db: DB, job: string) {
  const prefix = `jobs/${job}/%`;
  const [row] = await db.execute(sql`WITH owned AS MATERIALIZED
    (SELECT id,result_id FROM result_attempts WHERE sim_job_id=${job}::uuid AND engine_job_id=${job})
    SELECT EXISTS(SELECT FROM solver_evidence_artifacts a WHERE a.storage_key LIKE ${prefix}
      AND NOT EXISTS(SELECT FROM owned o WHERE o.id=a.result_attempt_id AND o.result_id=a.result_id))
    OR EXISTS(SELECT FROM result_media m WHERE m.storage_key LIKE ${prefix}
      AND NOT EXISTS(SELECT FROM owned o WHERE o.id=m.result_attempt_id AND o.result_id=m.result_id))
    OR EXISTS(SELECT FROM field_render_cache WHERE storage_key LIKE ${prefix})
    OR EXISTS(SELECT FROM remote_asset_references r WHERE r.cached_storage_key LIKE ${prefix}
      OR (r.local_storage_key LIKE ${prefix} AND NOT EXISTS
        (SELECT FROM owned o WHERE o.id=r.result_attempt_id AND o.result_id=r.result_id))) AS blocked`);
  if (row?.blocked !== false) throw Error("Legacy files have independent live references");
}

async function limits(db: DB, timeout: number) {
  await db.execute(sql`SELECT set_config('statement_timeout',${String(timeout)},true),
    set_config('lock_timeout','500ms',true),set_config('jit','off',true)`);
}

async function fenced<T>(db: DB, job: string, expected: LegacyClosedRansState, timeout: number,
  mutate: (tx: DB) => Promise<T>) {
  return db.transaction(async raw => {
    const tx = raw as unknown as DB;
    await limits(tx,timeout);
    const current = await readLegacyClosedRansState(tx,job,true);
    if (!isDeepStrictEqual(current,expected)) throw Error("Legacy custody or ownership changed");
    await references(tx,job);
    return mutate(tx);
  });
}

async function persist(db: DB, job: string, receipt: Authorization) {
  const rows = await db.execute(sql`UPDATE sim_jobs SET strip_report=jsonb_set(
    strip_report,'{legacyClosedRansRetirement}',${JSON.stringify(receipt)}::jsonb)
    WHERE id=${job}::uuid AND stripped_at::text=${receipt.originalStrip.strippedAt}
      AND strip_report-'legacyClosedRansRetirement'=${JSON.stringify(receipt.originalStrip.report)}::jsonb RETURNING id`);
  if (rows.length !== 1) throw Error("Original legacy strip record changed");
}

async function native(options: Options, packet: Record<string, unknown>, expected?: NativeReceipt) {
  const result = await callNative(options,packet) as NativeReceipt;
  if (!result || result.version !== 1 || result.job !== packet.job || !sha.test(result.plan) ||
      !Number.isSafeInteger(result.files) || result.files <= 0 ||
      !Number.isSafeInteger(result.allocatedBytes) || result.allocatedBytes <= 0 ||
      result.status !== (packet.action === "preview" ? "planned" : "removed") ||
      (expected && (result.plan !== expected.plan || result.files !== expected.files ||
        result.allocatedBytes !== expected.allocatedBytes)))
    throw Error("Legacy native retirement receipt differs");
  return result;
}

async function retireLegacyClosedRansJobInternal(db: DB, job: string, options: Options) {
  const {action,signal,timeoutMs} = options;
  if (configuredDeploymentRole() !== "remote-solver" || !uuid.test(job) || !isAbsolute(options.volume) ||
      !["preview","prepare","prepare-preview","apply","recover"].includes(action) || !Number.isSafeInteger(timeoutMs) ||
      timeoutMs < 1 || timeoutMs > 120_000 ||
      (["apply","recover"].includes(action) ? !sha.test(options.plan ?? "") : options.plan !== undefined))
    throw Error("Invalid explicit legacy RANS retirement scope");
  signal.throwIfAborted();
  const prior = await db.transaction(async raw => {
    const tx = raw as unknown as DB;
    await limits(tx,timeoutMs);
    const state = await readLegacyClosedRansState(tx,job);
    await references(tx,job);
    return state;
  });
  const authority = identity(prior);
  let authorization = prior.retirement as Authorization | null;
  if (action === "prepare-preview" && prior.retirement != null)
    throw Error("Legacy retirement already authorized, use explicit apply or recover");
  if (authorization && (authorization.kind !== kind || authorization.state !== "authorized" ||
      authorization.status !== "planned" || authorization.authority !== authority ||
      authorization.job !== job || authorization.version !== 1 || !sha.test(authorization.plan) ||
      !sha.test(authorization.restoreSha256) || !isClosedProgressiveNativeOwner(authorization.inventory?.nativeOwner) ||
      authorization.adoption?.originalStripSha256 !== digest(prior.originalStrip) ||
      authorization.adoption?.strippedAt !== prior.originalStrip.strippedAt ||
      authorization.adoption?.inventorySha256 !== authorization.inventory.inventorySha256 ||
      digest(authorization.inventory.files) !== authorization.inventory.inventorySha256 ||
      !isDeepStrictEqual(authorization.originalStrip,prior.originalStrip) ||
      (options.plan && authorization.plan !== options.plan)))
    throw Error("Legacy retirement authority changed or already settled");
  await owner(db,job,prior,signal);
  let packet: Record<string, unknown>;
  if (action === "recover") {
    if (!authorization || authorization.plan !== options.plan) throw Error("Missing durable legacy retirement authorization");
    const authority = legacyMediaAuthority(authorization.adoption);
    const prepared = await prepareWorkerRetirementDualMedia(db,job,{rows:prior.media,
      prior:authorization.originalMedia,selectedPrior:authorization.selectedMedia,
      aggregate:legacyMediaAggregate(authority),legacyNativeAuthority:authority,allowSmallPngWaves:false,signal});
    const originalMedia = prepared.originalMedia;
    packet = {kind,job,action,owner:authorization.inventory.nativeOwner,adoption:authorization.adoption,
      originalMedia,...mediaPacket(prior.media,prepared),plan:authorization.plan,files:authorization.files,
      allocatedBytes:authorization.allocatedBytes};
  } else {
    const proof = await inspectLegacyClosedRansCustody(db,new RetentionFiles(options.volume,signal),job,signal);
    if (proof.assignment !== prior.assignment) throw Error("Legacy scientific assignment differs");
    const adoption: Adoption = {inventorySha256:proof.inventory.inventorySha256,scientificSha256:proof.scientificSha256,
      originalStripSha256:digest(prior.originalStrip),strippedAt:prior.originalStrip.strippedAt};
    const mediaAuthority = legacyMediaAuthority(adoption);
    const prepared = await prepareWorkerRetirementDualMedia(db,job,{rows:prior.media,
      files:proof.inventory.mediaFiles,points:proof.points,signal,prior:authorization?.originalMedia,
      selectedPrior:authorization?.selectedMedia,aggregate:legacyMediaAggregate(mediaAuthority),
      legacyNativeAuthority:mediaAuthority,allowSmallPngWaves:["prepare","prepare-preview"].includes(action) && !authorization,
      ...(["prepare","prepare-preview"].includes(action) && !authorization ? {transfer:{mediaRoot:options.volume}} : {})});
    const originalMedia = prepared.originalMedia;
    await owner(db,job,prior,signal);
    const current = await readLegacyClosedRansState(db,job);
    if (!isDeepStrictEqual(current,prior)) throw Error("Legacy custody changed during readback");
    if (action === "prepare") return {kind,job,status:"prepared" as const,originals:originalMedia.length};
    const restoreSha256 = digest(proof.readbacks.map(({verifiedAt: _at,...r}) => r));
    if (authorization && (!isDeepStrictEqual(adoption,authorization.adoption) || restoreSha256 !== authorization.restoreSha256))
      throw Error("Legacy inventory or archive generation changed");
    packet = {kind,job,action:"preview",adoption,manifests:proof.manifests,readbacks:proof.readbacks,
      scientificPoints:proof.points,originalMedia,...mediaPacket(prior.media,prepared),owner:proof.inventory.nativeOwner};
    const preview = await native(options,packet,authorization ?? undefined);
    if (options.plan && preview.plan !== options.plan) throw Error("Legacy physical plan changed");
    await owner(db,job,prior,signal);
    if (action === "prepare-preview") {
      signal.throwIfAborted();
      await db.transaction(async raw => {
        const tx = raw as unknown as DB;
        await limits(tx,timeoutMs);
        const current = await readLegacyClosedRansState(tx,job);
        if (!isDeepStrictEqual(current,prior)) throw Error("Legacy custody changed after preview");
        await references(tx,job);
      });
    }
    if (action === "preview" || action === "prepare-preview")
      return {kind,...preview,inventorySha256:adoption.inventorySha256};
    if (!authorization) {
      const intent: Authorization = {...preview,kind,state:"authorized",authority,authorizedAt:new Date().toISOString(),
        originalStrip:prior.originalStrip,inventory:proof.inventory,adoption,restoreSha256,
        originalMedia:originalMedia.map(m => m.receipt),selectedMedia:prepared.selectedMedia.map(m => m.receipt)};
      await fenced(db,job,prior,timeoutMs,tx => persist(tx,job,intent));
      authorization = intent;
    }
    packet = {...packet,action:"apply",plan:authorization.plan,files:authorization.files,
      allocatedBytes:authorization.allocatedBytes};
  }
  if (!authorization) throw Error("Legacy retirement has no durable authorization");
  const pinned = authorization;
  await owner(db,job,prior,signal);
  return fenced(db,job,{...prior,retirement:pinned},timeoutMs,async tx => {
    signal.throwIfAborted();
    const removed = await native(options,packet,pinned);
    await persist(tx,job,{...pinned,...removed,state:"removed",removedAt:new Date().toISOString()});
    return {kind,...removed,inventorySha256:pinned.adoption.inventorySha256};
  });
}

/** Manual only. PREPARE and PREPARE-PREVIEW create only missing media custody.
 * The combined action shares one bounded read session and job lease, returns
 * the ordinary native preview, and never persists retirement authorization. */
export async function retireLegacyClosedRansJob(db: DB, job: string, options: Options) {
  if (options.action !== "prepare-preview")
    return retireLegacyClosedRansJobInternal(db,job,options);
  if (!options.retentionSql) throw Error("Combined legacy preview requires its retention lease");
  return withClosedWorkerRetentionLease(options.retentionSql,job,options.signal,() =>
    withWorkerReportDeliveryReads(db,() =>
      withProgressiveReportReadSignal(options.signal,() => retireLegacyClosedRansJobInternal(db,job,options)),
    {signal:options.signal}));
}
