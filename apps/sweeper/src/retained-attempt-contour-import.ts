/** One explicit operator inventory, never a repair scan or a publication path.
 *
 * security-assumptions.md: the trusted upstream owns remote identity; a closed
 * promise stays closed; original origin/size/hash and receipts stay immutable;
 * browser access remains existing server-side requireAdmin for the exact
 * attempt; storing these historical images grants no CFD acceptance or public
 * exposure. PNG attachments are not asserted to be raw archive members.
 */
import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open, realpath } from "node:fs/promises";
import { isAbsolute, join, resolve } from "node:path";
import { TextDecoder } from "node:util";
import { sql } from "drizzle-orm";
import type { DB } from "@aerodb/db/client";
import { analysisContentHash, canonicalAnalysisJson } from "@aerodb/db/analysis-target";
import { parseEvidenceManifest, manifestMemberSetSha256 } from "@aerodb/db/evidence-archive-manifest";
import { prepareProgressiveRemoteEvidence } from "@aerodb/db/progressive-remote-evidence";
import { canonicalReportJson, parseReportJson, ReportJsonNumber, type ReportJson } from "@aerodb/db/progressive-report-archive";
import {
  prepareRetainedAttemptContourScope, registerRetainedAttemptContours, readRetainedAttemptContours, readRetainedContourSource,
  type RetainedAttemptContourImportInput,
  type RetainedAttemptContourReaders, type PreparedRetainedAttemptContourScope,
  type VerifiedRetainedAttemptContourObject,
} from "@aerodb/db/retained-attempt-contours";
import type { RetainedContourDestination, RetainedContourObjectStore } from "./retained-attempt-contour-gcs";
import { decodeRetainedContourPng, MAX_RETAINED_CONTOUR_PNG_BYTES } from "./retained-attempt-contour-png";
import { RetainedContourOperatorError } from "./retained-attempt-contour-error";

const CONTRACT = "retained-attempt-contour-operator-v1";
const HASH = /^[a-f0-9]{64}$/;
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const MAX_MANIFEST_BYTES = 32 * 1024 * 1024;

/** Pointers select either a complete original media identity record, or one
 * original inventory group { originalSource, retainedMedia }. A media record
 * contains sourceInstanceId, remoteResultId, remoteResultAttemptId and every
 * image-input field. A group owns all eight exact media records and its source
 * also names executionId/caseSlug/aoaDeg. For a manifest with that group at its
 * root use document=manifest, pointer="" for each remoteMediaId. If these
 * original identities are absent, refuse. Pointers select authenticated data;
 * they never turn the operator's supplied IDs into an attestation. */
export interface RetainedContourMediaProof {
  remoteMediaId: string;
  document: "manifest" | "receipt";
  pointer: string;
}

export interface RetainedContourOperatorInventory {
  version: 1;
  input: RetainedAttemptContourImportInput;
  mediaProofs: readonly RetainedContourMediaProof[];
}

/** Issued only by the hub after the existing registered worker authenticates
 * one exact original export. A supplied hash never establishes authority. */
export interface RetainedContourRegisteredSourceProof {
  kind: "registered-worker-source";
  sourceSha256: string;
}

/** Historical manifests name paths but predate media IDs and hashes. Their
 * complete image identities must already have an immutable authenticated
 * source in the hub. Do not add media records to the original manifest. */
export interface RetainedContourRegisteredSourceInventory {
  version: 1;
  input: RetainedAttemptContourImportInput;
  sourceProof: RetainedContourRegisteredSourceProof;
}

export type RetainedContourImportInventory = RetainedContourOperatorInventory | RetainedContourRegisteredSourceInventory;

export interface RetainedContourImportOptions {
  /** Private offline mirror root containing the original jobs/... paths.
   * Never an engine URL, download URL, SSH target or arbitrary per-image file. */
  sourceRoot: string;
  store: RetainedContourObjectStore;
  readers?: RetainedAttemptContourReaders;
  signal?: AbortSignal;
}

export interface RetainedContourDecodedSource {
  remoteMediaId: string;
  sha256: string;
  byteSize: number;
  decoder: ReturnType<typeof decodeRetainedContourPng>["decoder"];
  width: 990;
  height: 660;
  pixelSha256: string;
}

export interface RetainedContourDryRunReceipt {
  version: 1;
  kind: "retained-attempt-contour-dry-run";
  signature: string;
  scope: PreparedRetainedAttemptContourScope;
  requestSignature: string;
  sourceRootSha256: string;
  manifestMemberSetSha256: string;
  originalMediaProofSha256: string;
  sourceProof?: RetainedContourRegisteredSourceProof;
  destination: RetainedContourDestination;
  sources: readonly RetainedContourDecodedSource[];
}

export interface RetainedContourReadbackPin {
  resultId: string;
  resultAttemptId: string;
  inventoryId: string;
  importSignature: string;
  registrationSignature: string;
  sourceProof?: RetainedContourRegisteredSourceProof;
}

export interface RetainedContourReadbackReceipt extends RetainedContourReadbackPin {
  version: 1;
  kind: "retained-attempt-contour-readback";
  verifiedAt: string;
  attachments: readonly (VerifiedRetainedAttemptContourObject & { pixelSha256: string })[];
}

export interface RetainedContourApplyReceipt {
  version: 1;
  kind: "retained-attempt-contour-applied";
  dryRunSignature: string;
  inserted: boolean;
  registration: RetainedContourReadbackPin;
  readback: RetainedContourReadbackReceipt;
}

function requireImport(condition: unknown, message: string): asserts condition {
  if (!condition) throw new RetainedContourOperatorError("inventory-conflict", `Original retained contour import: ${message}`);
}

function isReportObject(value: ReportJson | undefined): value is Record<string, ReportJson> {
  return value !== null && typeof value === "object" && !Array.isArray(value) && !(value instanceof ReportJsonNumber);
}

function matchesReportNumber(value: ReportJson | undefined, expected: number): boolean {
  // Compare exact numeric identities without rounding the original token.
  return value instanceof ReportJsonNumber && Number.isFinite(expected) &&
    canonicalReportJson(value) === canonicalAnalysisJson(expected);
}

function exactKeys(value: unknown, keys: readonly string[]): asserts value is Record<string, unknown> {
  requireImport(value && typeof value === "object" && !Array.isArray(value) && Object.keys(value).length === keys.length &&
    keys.every((key) => Object.hasOwn(value, key)), "unexpected operator inventory shape");
}

function freeze<T>(value: T): T {
  if (value && typeof value === "object") {
    for (const child of Object.values(value)) freeze(child);
    Object.freeze(value);
  }
  return value;
}

function checkedSourceProof(value: unknown): asserts value is RetainedContourRegisteredSourceProof {
  exactKeys(value, ["kind", "sourceSha256"]);
  requireImport(value.kind === "registered-worker-source" && typeof value.sourceSha256 === "string" && HASH.test(value.sourceSha256),
    "registered source requires the exact hub-issued source SHA");
}

function copiedInventory(value: RetainedContourImportInventory): RetainedContourImportInventory {
  const text = canonicalAnalysisJson(value);
  requireImport(Buffer.byteLength(text) <= 160 * 1024, "operator inventory exceeds its bound");
  const copy = JSON.parse(text) as RetainedContourImportInventory;
  requireImport(copy && typeof copy === "object" && !Array.isArray(copy), "unexpected operator inventory shape");
  requireImport(copy.version === 1, "unexpected operator inventory version");
  if ("sourceProof" in copy) {
    exactKeys(copy, ["version", "input", "sourceProof"]);
    checkedSourceProof(copy.sourceProof);
  } else {
    exactKeys(copy, ["version", "input", "mediaProofs"]);
    requireImport(Array.isArray(copy.mediaProofs) && copy.mediaProofs.length === 8 &&
      new Set(copy.mediaProofs.map((proof) => proof.remoteMediaId)).size === 8, "requires exactly eight original media proofs");
    for (const proof of copy.mediaProofs) {
      exactKeys(proof, ["remoteMediaId", "document", "pointer"]);
      requireImport(typeof proof.remoteMediaId === "string" && UUID.test(proof.remoteMediaId) && typeof proof.document === "string" &&
        ["manifest", "receipt"].includes(proof.document) && typeof proof.pointer === "string" && proof.pointer.length <= 2048,
      "invalid original media proof selector");
    }
    copy.mediaProofs = [...copy.mediaProofs].sort((a, b) => a.remoteMediaId.localeCompare(b.remoteMediaId, "en"));
  }
  copy.input.images = [...copy.input.images].sort((a, b) => a.field.localeCompare(b.field, "en"));
  return freeze(copy);
}

function pointerRecord(document: ReportJson, pointer: string) {
  requireImport(pointer === "" || pointer.startsWith("/"), "proof must use an exact JSON pointer");
  let value: ReportJson | undefined = document;
  for (const raw of pointer === "" ? [] : pointer.slice(1).split("/")) {
    requireImport(!/~(?![01])/.test(raw), "invalid proof pointer escape");
    const key = raw.replace(/~1/g, "/").replace(/~0/g, "~");
    requireImport(!["__proto__", "prototype", "constructor"].includes(key) && (isReportObject(value) || Array.isArray(value)) &&
      (!Array.isArray(value) || /^(0|[1-9][0-9]*)$/.test(key)) && Object.hasOwn(value, key), "original media identity is absent from the retained document");
    value = Array.isArray(value) ? value[Number(key)] : value[key];
  }
  requireImport(isReportObject(value), "original media proof must select a complete identity record");
  return value;
}

function assertOriginalMedia(inventory: RetainedContourOperatorInventory, documents: Record<RetainedContourMediaProof["document"], ReportJson>) {
  const matches = (record: Record<string, ReportJson>, expected: Record<string, unknown>) =>
    Object.entries(expected).every(([key, value]) => Object.hasOwn(record, key) &&
      canonicalReportJson(record[key]!) === canonicalReportJson(parseReportJson(canonicalAnalysisJson(value))));
  const records = inventory.input.images.map((image) => {
    const proof = inventory.mediaProofs.find((candidate) => candidate.remoteMediaId === image.remoteMediaId);
    requireImport(proof, "original media proof does not own this inventory image");
    const record = pointerRecord(documents[proof.document], proof.pointer);
    const owner = { sourceInstanceId: inventory.input.scope.sourceInstanceId,
      remoteResultId: inventory.input.scope.delivery.remoteResultId,
      remoteResultAttemptId: inventory.input.scope.delivery.remoteResultAttemptId };
    if (Object.hasOwn(record, "originalSource") || Object.hasOwn(record, "retainedMedia")) {
      const source = record.originalSource;
      const media = record.retainedMedia;
      requireImport(isReportObject(source) &&
        matches(source, { ...owner, executionId: inventory.input.scope.delivery.engineJobId,
          caseSlug: inventory.input.scope.delivery.engineCaseSlug, aoaDeg: inventory.input.scope.delivery.aoaDeg }) &&
        Array.isArray(media) && media.length === 8 && inventory.input.images.every((expected) =>
          media.filter((candidate) => isReportObject(candidate) &&
            matches(candidate, { ...expected }) &&
            Object.entries(owner).every(([key, value]) => !Object.hasOwn(candidate, key) ||
              canonicalReportJson(candidate[key]!) === canonicalReportJson(parseReportJson(canonicalAnalysisJson(value))))).length === 1),
      "retained original inventory group differs from its exact source owner or eight original media records");
    } else {
      requireImport(matches(record, { ...owner, ...image }),
        "original remote media/result/attempt identity or image metadata is not confirmed by the retained document");
    }
    return { proof, identity: { ...owner, ...image } };
  });
  return analysisContentHash(records);
}

async function authenticatedSource(db: DB, input: RetainedAttemptContourImportInput, proof: RetainedContourRegisteredSourceProof) {
  checkedSourceProof(proof);
  // The DB authenticates the complete normalized input, current registered
  // owner, original assignment/report/point, receipt and bound archive under
  // its evidence lock. Neither this selector nor a CLI file is source proof.
  const source = await readRetainedContourSource(db, input);
  requireImport(source.version === 1 && source.sourceSha256 === proof.sourceSha256,
    "registered source differs from the exact authenticated worker export");
  return proof;
}

function assertRegisteredSourceManifest(input: RetainedAttemptContourImportInput, manifest: ReportJson) {
  requireImport(isReportObject(manifest), "original manifest must be an object");
  const media = manifest.media;
  requireImport(isReportObject(media), "original manifest has no media declaration");
  const instantaneous = media.instantaneous;
  requireImport(isReportObject(instantaneous) &&
    Object.keys(instantaneous).length === 8 && input.images.length === 8 &&
    input.images.every((image) => Object.hasOwn(instantaneous, image.field)),
  "original manifest must declare exactly the eight authenticated instantaneous fields");
  const d = input.scope.delivery;
  const casePrefix = `jobs/${d.engineJobId}/cases/${d.engineCaseSlug}/`;
  const root = input.scope.sourceManifest.originalPath.slice(0, -"evidence/evidence_manifest.json".length);
  requireImport(root.startsWith(casePrefix), "original manifest differs from the exact execution and case");
  const angleDirectory = root.slice(casePrefix.length);
  for (const image of input.images) {
    const declared = instantaneous[image.field];
    const scaled = `${root}evidence/scaled_media/default_v1_zoom2/v16/${image.field}.png`;
    requireImport(declared === `${angleDirectory}images/${image.field}.png` &&
      (image.originalPath === `${casePrefix}${declared}` || image.originalPath === scaled) &&
      image.metadata.evidence_sha256 === input.scope.sourceManifest.sha256 &&
      image.metadata.kind === "image" && image.metadata.render_profile_key === "default:v1:zoom2",
    "authenticated image differs from the manifest's original case path or stored evidence metadata");
    requireImport(image.originalPath !== scaled || image.metadata.color_scale_version === 2,
      "authenticated scaled image requires its original version-2 color scale");
  }
}

async function readbackSource(db: DB, input: RetainedAttemptContourImportInput, expected?: RetainedContourRegisteredSourceProof) {
  // Exact immutable owner lookup, never a scan. Enforce an existing source
  // even when a caller omits its optional pin from a saved apply receipt.
  const sources = await db.execute(sql`SELECT version,source_sha256 FROM retained_contour_sources
    WHERE result_id=${input.scope.resultId}::uuid AND result_attempt_id=${input.scope.resultAttemptId}::uuid`);
  if (sources.length === 0) {
    requireImport(!expected, "registered source is missing from this exact stored attempt");
    return undefined;
  }
  const [storedSource] = sources;
  requireImport(sources.length === 1 && storedSource?.version === 1 && typeof storedSource.source_sha256 === "string" &&
    HASH.test(storedSource.source_sha256), "stored registered source identity is invalid");
  const proof: RetainedContourRegisteredSourceProof = { kind: "registered-worker-source", sourceSha256: storedSource.source_sha256 };
  requireImport(!expected || expected.sourceSha256 === proof.sourceSha256, "readback source differs from the issued source SHA");
  return authenticatedSource(db, input, proof);
}

function fileVersion(info: Awaited<ReturnType<typeof lstat>>) {
  return [String(info.dev), String(info.ino), String(info.size), String(info.mtimeMs), String(info.ctimeMs)].join(":");
}

/** Bounded no-follow read. Directory checks and final identity checks prevent
 * redirects; size/hash and a second pass after cloud I/O prevent source drift. */
async function originalFile(root: string, originalPath: string, expected: { sha256: string; byteSize: number }, max: number, signal?: AbortSignal) {
  signal?.throwIfAborted();
  requireImport(typeof originalPath === "string" && /^[A-Za-z0-9_./-]+$/.test(originalPath) &&
    originalPath.split("/").every((part) => part !== "" && part !== "." && part !== "..") &&
    HASH.test(expected.sha256) && Number.isSafeInteger(expected.byteSize) && expected.byteSize > 0 && expected.byteSize <= max,
  "unsafe original path, digest or byte size");
  const parts = originalPath.split("/");
  let directory = root;
  for (const part of parts.slice(0, -1)) {
    directory = join(directory, part);
    const info = await lstat(directory);
    requireImport(info.isDirectory() && !info.isSymbolicLink() && await realpath(directory) === directory,
      "original source directory must not redirect");
  }
  const path = join(root, originalPath);
  requireImport(await realpath(path) === path, "original source must not be a symlink");
  const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const before = await handle.stat();
    requireImport(before.isFile() && before.size === expected.byteSize, "original source is not the exact regular file");
    const bytes = Buffer.alloc(expected.byteSize + 1);
    let size = 0;
    while (size < bytes.length) {
      signal?.throwIfAborted();
      const read = await handle.read(bytes, size, bytes.length - size, size);
      if (read.bytesRead === 0) break;
      size += read.bytesRead;
    }
    const after = await handle.stat(), current = await lstat(path);
    requireImport(size === expected.byteSize && fileVersion(before) === fileVersion(after) &&
      fileVersion(after) === fileVersion(current) && !current.isSymbolicLink() && await realpath(path) === path &&
      createHash("sha256").update(bytes.subarray(0, size)).digest("hex") === expected.sha256,
    "original source bytes, path or file identity changed");
    return bytes.subarray(0, size);
  } finally {
    await handle.close();
  }
}

async function matchingManifest(db: DB, input: RetainedAttemptContourImportInput, bytes: Buffer) {
  const parsed = parseEvidenceManifest(bytes);
  const rows = await db.execute(sql`SELECT member.member_path AS path, artifact.sha256, artifact.byte_size::text AS "byteSize"
    FROM solver_evidence_artifact_members member JOIN solver_evidence_artifacts artifact ON artifact.id=member.artifact_id
    WHERE member.archive_id=${input.scope.custody.canonical.archiveId}::uuid
      AND artifact.result_id=${input.scope.resultId}::uuid AND artifact.result_attempt_id=${input.scope.resultAttemptId}::uuid`);
  const members = rows.map((row) => ({ path: String(row.path), sha256: String(row.sha256), byteSize: Number(row.byteSize) }));
  requireImport(members.length === parsed.memberSet.length && members.every((member) => HASH.test(member.sha256) &&
    Number.isSafeInteger(member.byteSize) && member.byteSize >= 0) &&
    manifestMemberSetSha256(members) === manifestMemberSetSha256(parsed.memberSet),
  "complete source manifest differs from the already bound archive member set");
  return manifestMemberSetSha256(parsed.memberSet);
}

async function prepare(db: DB, value: RetainedContourImportInventory, options: RetainedContourImportOptions) {
  options.signal?.throwIfAborted();
  const inventory = copiedInventory(value);
  // DB preparation validates every original path and the current private
  // storageOnly receipt before any file or cloud request is made.
  const scope = await prepareRetainedAttemptContourScope(db, inventory.input, options.readers);
  const sourceProof = "sourceProof" in inventory ? await authenticatedSource(db, inventory.input, inventory.sourceProof) : undefined;
  requireImport(typeof options.sourceRoot === "string" && isAbsolute(options.sourceRoot), "source root must be an absolute private mirror directory");
  const root = resolve(options.sourceRoot);
  const info = await lstat(root);
  requireImport(root !== "/" && info.isDirectory() && !info.isSymbolicLink() && await realpath(root) === root,
    "source root must be a real directory without symlink redirection");
  const bytes = await originalFile(root, inventory.input.scope.sourceManifest.originalPath,
    inventory.input.scope.sourceManifest, MAX_MANIFEST_BYTES, options.signal);
  const manifest = parseReportJson(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  const memberSetSha256 = await matchingManifest(db, inventory.input, bytes);
  const source = await prepareProgressiveRemoteEvidence(db, inventory.input.scope.delivery);
  requireImport(source && source.point.converged === true && source.point.unsteady === false,
    "original signed point is not the confirmed converged no-shedding source");
  let mediaProofSha256: string;
  if ("sourceProof" in inventory) {
    assertRegisteredSourceManifest(inventory.input, manifest);
    requireImport(isReportObject(manifest) &&
      matchesReportNumber(manifest.aoaDeg, inventory.input.scope.delivery.aoaDeg) &&
      matchesReportNumber(manifest.speedMps, source.polar.speed) &&
      matchesReportNumber(manifest.chordM, source.polar.chord) && manifest.unsteady === false,
    "original manifest differs from the authenticated physical point");
    mediaProofSha256 = inventory.sourceProof.sourceSha256;
  } else {
    mediaProofSha256 = assertOriginalMedia(inventory, { manifest,
      receipt: parseReportJson(canonicalAnalysisJson(inventory.input.scope.receipt)) });
  }
  const sources: RetainedContourDecodedSource[] = [], originals = new Map<string, Buffer>();
  for (const image of inventory.input.images) {
    const original = await originalFile(root, image.originalPath, image, MAX_RETAINED_CONTOUR_PNG_BYTES, options.signal);
    const decoded = decodeRetainedContourPng(original);
    sources.push({ remoteMediaId: image.remoteMediaId, sha256: image.sha256, byteSize: image.byteSize, ...decoded });
    originals.set(image.remoteMediaId, original);
  }
  await options.store.assertPrivate();
  const after = await prepareRetainedAttemptContourScope(db, inventory.input, options.readers);
  requireImport(canonicalAnalysisJson(scope) === canonicalAnalysisJson(after), "ownership changed while authenticating original source files");
  if (sourceProof) await authenticatedSource(db, inventory.input, sourceProof);
  const identity = { scope, requestSignature: analysisContentHash(inventory),
    sourceRootSha256: analysisContentHash({ root }), manifestMemberSetSha256: memberSetSha256,
    originalMediaProofSha256: mediaProofSha256, ...(sourceProof ? { sourceProof } : {}),
    destination: structuredClone(options.store.destination), sources };
  const receipt: RetainedContourDryRunReceipt = { version: 1, kind: "retained-attempt-contour-dry-run",
    signature: analysisContentHash({ contract: CONTRACT, ...identity }), ...identity };
  return { inventory, originals, receipt: freeze(receipt) };
}

/** Read-only: authenticates the exact current scope, originals, all eight
 * complete PNG decodes, existing manifest/archive and private destination. */
export async function dryRunRetainedAttemptContourImport(db: DB, inventory: RetainedContourImportInventory, options: RetainedContourImportOptions): Promise<RetainedContourDryRunReceipt> {
  return (await prepare(db, inventory, options)).receipt;
}

async function allFinished<T>(work: readonly Promise<T>[]): Promise<T[]> {
  const settled = await Promise.allSettled(work);
  const failed = settled.find((item) => item.status === "rejected");
  if (failed?.status === "rejected") throw failed.reason;
  return settled.map((item) => (item as PromiseFulfilledResult<T>).value);
}

/** Apply re-prepares before upload, after upload, and at the locked DB append.
 * A failure leaves any create-only private objects intact and unregistered;
 * retry the same inventory/signature. It never cleans up solver evidence. */
export async function applyRetainedAttemptContourImport(db: DB, inventory: RetainedContourImportInventory,
  expectedSignature: string, options: RetainedContourImportOptions): Promise<RetainedContourApplyReceipt> {
  requireImport(HASH.test(expectedSignature), "apply requires its exact dry-run signature");
  const prepared = await prepare(db, inventory, options);
  requireImport(prepared.receipt.signature === expectedSignature, "dry-run source, scope, provenance or destination changed; prepare again");
  const uploaded = await allFinished(prepared.inventory.input.images.map(async (image) => {
    options.signal?.throwIfAborted();
    return options.store.putOriginal(image, Buffer.from(prepared.originals.get(image.remoteMediaId)!));
  }));
  const fresh = await prepare(db, prepared.inventory, options);
  requireImport(fresh.receipt.signature === expectedSignature, "source or ownership changed during upload; private objects remain unregistered");
  const objects = await allFinished(uploaded.map(async (object) => {
    options.signal?.throwIfAborted();
    requireImport(object.bucket === fresh.receipt.destination.bucket, "storage output changed the dry-run destination");
    const readback = await options.store.readOriginal(object);
    requireImport(readback.equals(fresh.originals.get(object.remoteMediaId)!), "generation-pinned readback differs from the fresh original");
    return { ...object, verifiedAt: new Date().toISOString() };
  }));
  options.signal?.throwIfAborted();
  const registered = await registerRetainedAttemptContours(db, fresh.inventory.input, fresh.receipt.scope.signature, objects, options.readers);
  const pin: RetainedContourReadbackPin = { resultId: fresh.inventory.input.scope.resultId,
    resultAttemptId: fresh.inventory.input.scope.resultAttemptId, inventoryId: registered.inventoryId,
    importSignature: registered.signature, registrationSignature: registered.registrationSignature,
    ...(fresh.receipt.sourceProof ? { sourceProof: fresh.receipt.sourceProof } : {}) };
  const readback = await readbackRetainedAttemptContourImport(db, pin, options.store, options.readers, options.signal);
  return { version: 1, kind: "retained-attempt-contour-applied", dryRunSignature: expectedSignature,
    inserted: registered.inserted, registration: pin, readback };
}

function inputFromStored(stored: NonNullable<Awaited<ReturnType<typeof readRetainedAttemptContours>>>): RetainedAttemptContourImportInput {
  return { scope: stored.scope, provenance: stored.provenance,
    images: stored.attachments.map(({ id: _id, object: _object, ...image }) => image) };
}

/** Read-only, exact result/attempt/registration pin. Proves every stored PNG by
 * full generation-pinned readback; never returns an anonymous or signed URL. */
export async function readbackRetainedAttemptContourImport(db: DB, value: RetainedContourReadbackPin,
  store: RetainedContourObjectStore, readers: RetainedAttemptContourReaders = {}, signal?: AbortSignal): Promise<RetainedContourReadbackReceipt> {
  const pin = freeze(JSON.parse(canonicalAnalysisJson(value)) as RetainedContourReadbackPin);
  const keys = ["resultId", "resultAttemptId", "inventoryId", "importSignature", "registrationSignature"];
  exactKeys(pin, pin && Object.hasOwn(pin, "sourceProof") ? [...keys, "sourceProof"] : keys);
  if (Object.hasOwn(pin, "sourceProof")) checkedSourceProof(pin.sourceProof);
  requireImport([pin.resultId, pin.resultAttemptId, pin.inventoryId].every((id) => typeof id === "string" && UUID.test(id)) &&
    HASH.test(pin.importSignature) && HASH.test(pin.registrationSignature), "readback requires the complete exact registration pin");
  signal?.throwIfAborted();
  const stored = await readRetainedAttemptContours(db, pin);
  requireImport(stored && stored.inventoryId === pin.inventoryId && stored.signature === pin.importSignature &&
    stored.registrationSignature === pin.registrationSignature && stored.attachments.length === 8, "immutable registry differs from the requested readback");
  const input = inputFromStored(stored);
  const scope = await prepareRetainedAttemptContourScope(db, input, readers);
  requireImport(scope.signature === pin.importSignature, "private source ownership changed before readback");
  const sourceProof = await readbackSource(db, input, pin.sourceProof);
  const attachments = await allFinished(stored.attachments.map(async (attachment) => {
    signal?.throwIfAborted();
    requireImport(attachment.object.bucket === store.destination.bucket && attachment.object.remoteMediaId === attachment.remoteMediaId,
      "readback destination or original media identity changed");
    const bytes = await store.readOriginal(attachment.object);
    requireImport(bytes.length === attachment.byteSize && createHash("sha256").update(bytes).digest("hex") === attachment.sha256,
      "readback does not match the immutable source inventory");
    const decoded = decodeRetainedContourPng(bytes);
    return { ...attachment.object, verifiedAt: new Date().toISOString(), pixelSha256: decoded.pixelSha256 };
  }));
  signal?.throwIfAborted();
  const after = await readRetainedAttemptContours(db, pin);
  const finalScope = after && await prepareRetainedAttemptContourScope(db, inputFromStored(after), readers);
  const finalSource = after && await readbackSource(db, inputFromStored(after), sourceProof);
  requireImport(after?.inventoryId === pin.inventoryId && after.registrationSignature === pin.registrationSignature &&
    finalScope?.signature === pin.importSignature && finalSource?.sourceSha256 === sourceProof?.sourceSha256 &&
    canonicalAnalysisJson(stored) === canonicalAnalysisJson(after),
  "private source or registry changed during readback");
  return { version: 1, kind: "retained-attempt-contour-readback", ...pin, ...(sourceProof ? { sourceProof } : {}),
    verifiedAt: new Date().toISOString(), attachments };
}
