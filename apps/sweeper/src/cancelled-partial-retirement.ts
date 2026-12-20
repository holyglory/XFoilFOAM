import { createHash } from "node:crypto";
import { isAbsolute } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { canonicalAnalysisJson, type DB } from "@aerodb/db";
import { sql } from "drizzle-orm";
import {
  closedProgressiveJob,
  assertCancelledPartialAuthority,
  assertCancelledPartialLocalAuthority,
  lockClosedWorkingFileReverification,
  registeredMediaIds,
  type ClosedProgressiveBackend,
  type ClosedProgressiveManifest,
  type ClosedProgressiveNativeOwner,
  type ClosedProgressiveReadback,
  type RegisteredStop,
} from "./closed-progressive-retention";
import { RetentionFiles } from "./retention-files";
import { callNative, type WorkerDetachFence } from "./worker-retirement";
import {
  prepareWorkerRetirementOriginalMedia,
  type WorkerRetirementMediaRow,
  type WorkerRetirementOriginalMedia,
} from "./worker-retirement-original-media";
const kind = "cancelled-partial-retirement" as const;
const sha = /^[a-f0-9]{64}$/;
const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;

type NativeReceipt = {
  version: 1;
  job: string;
  status: "planned" | "removed";
  plan: string;
  files: number;
  allocatedBytes: number;
};

type Adoption = {
  version: 1;
  assignment: string;
  terminalSha256: string;
  scientificSha256: string;
  mediaSha256: string;
  planSha256: string;
  mediaAuthoritySha256: string;
  totalCases: number;
  completedCases: number;
  attempts: number;
};

type Authorization = NativeReceipt & {
  kind: typeof kind;
  state: "authorized" | "removed";
  authority: string;
  authorizedAt: string;
  removedAt?: string;
  stripReport: Record<string, unknown>;
  adoption: Adoption;
  nativeOwner: ClosedProgressiveNativeOwner;
  originalMedia: WorkerRetirementOriginalMedia["receipt"][];
};

type Options = {
  action: "preview" | "prepare" | "apply" | "recover";
  volume: string;
  timeoutMs: number;
  signal: AbortSignal;
  plan?: string;
};

type PartialInspection = {
  plan: {
    plan: string | null;
    files: number;
    bytes: number;
    allocatedBytes?: number;
    nativeOwner?: ClosedProgressiveNativeOwner;
    mediaFiles?: Array<{ path: string; sha256: string; byteSize: number }>;
  };
  manifests: ClosedProgressiveManifest[];
  readbacks: ClosedProgressiveReadback[];
  points: Array<{ attemptId: string; resultId: string | null; pointSignature: string }>;
  mediaSha256?: string;
  keptMediaRows?: WorkerRetirementMediaRow[];
  registeredTerminalPromise?: RegisteredStop;
  registeredTerminalPromiseSha256?: string;
};

function digest(value: unknown) {
  return createHash("sha256").update(canonicalAnalysisJson(value)).digest("hex");
}

function mediaAuthority(receipts: WorkerRetirementOriginalMedia[]) {
  const authority = receipts
    .map((row) => [
      row.receipt.sourceSha256,
      Object.fromEntries(
        Object.entries(row.receipt.object).filter(([key]) => key !== "verifiedAt"),
      ),
    ])
    .sort((a, b) => String(a[0]) < String(b[0]) ? -1 : String(a[0]) > String(b[0]) ? 1 : 0);
  return createHash("sha256")
    .update("XFoilFOAM original media custody v1\n" + canonicalAnalysisJson(authority))
    .digest("hex");
}

function ensureReceipt(value: unknown, job: string, action: Options["action"]): NativeReceipt {
  const receipt = value as Partial<NativeReceipt>;
  const files = receipt.files;
  const allocatedBytes = receipt.allocatedBytes;
  if (
    receipt.version !== 1 ||
    receipt.job !== job ||
    !sha.test(String(receipt.plan)) ||
    typeof files !== "number" ||
    !Number.isSafeInteger(files) ||
    files <= 0 ||
    typeof allocatedBytes !== "number" ||
    !Number.isSafeInteger(allocatedBytes) ||
    allocatedBytes <= 0 ||
    receipt.status !== (action === "preview" ? "planned" : "removed")
  )
    throw Error("Cancelled partial native receipt differs from the verified plan");
  return { ...receipt, files, allocatedBytes } as NativeReceipt;
}

async function inspect(
  db: DB,
  job: string,
  volume: string,
  signal: AbortSignal,
): Promise<PartialInspection> {
  if (!uuid.test(job) || !isAbsolute(volume)) throw Error("Invalid cancelled partial retirement scope");
  const peer = new RetentionFiles(volume, signal);
  if (!peer.available()) throw Error("Cancelled partial retirement requires the native retention peer");
  let manifests: ClosedProgressiveManifest[] | undefined;
  const backend: ClosedProgressiveBackend = {
    restoreArchive: peer.restoreArchive.bind(peer),
    async reclaimClosedProgressiveFiles(id, proofs, expected, reads, nativeSignal) {
      if (manifests || id !== job || expected !== undefined || reads?.length)
        throw Error("Cancelled partial inspection requires one read-only replay");
      manifests = proofs;
      return peer.reclaimClosedProgressiveFiles(job, proofs, undefined, undefined, nativeSignal);
    },
  };
  const proof = await closedProgressiveJob(db, backend, job, {
    now: new Date(),
    ageMs: 0,
    timeoutMs: 60_000,
    signal,
    inspect: true,
    keepMedia: true,
    cancelledPartial: true,
  });
  const result = {
    ...proof,
    manifests,
    keptMediaRows: await readMediaRows(db, job),
  } as unknown as PartialInspection;
  if (
    !result.plan ||
    !sha.test(String(result.plan.plan)) ||
    !Number.isSafeInteger(result.plan.files) ||
    result.plan.files <= 0 ||
    !Number.isSafeInteger(result.plan.bytes) ||
    result.plan.bytes <= 0 ||
    !result.plan.nativeOwner ||
    !Array.isArray(result.plan.mediaFiles) ||
    !Array.isArray(result.manifests) ||
    !Array.isArray(result.readbacks) ||
    !Array.isArray(result.points) ||
    !result.mediaSha256 ||
    !sha.test(result.mediaSha256) ||
    !result.registeredTerminalPromise ||
    !result.registeredTerminalPromiseSha256 ||
    !sha.test(result.registeredTerminalPromiseSha256) ||
    result.registeredTerminalPromise.jobState !== "cancelled" ||
    result.registeredTerminalPromise.engineState !== "cancelled" ||
    !["cancelled", "expired"].includes(result.registeredTerminalPromise.promiseState)
  )
    throw Error("Cancelled partial inspection is incomplete");
  return result;
}

async function readMediaRows(db: DB, job: string): Promise<WorkerRetirementMediaRow[]> {
  const selectedMediaIds = registeredMediaIds(job);
  return db.execute<WorkerRetirementMediaRow>(sql`SELECT m.id,m.result_id,m.result_attempt_id,m.storage_key,
      m.mime_type,m.sha256,m.byte_size
    FROM ${selectedMediaIds} owned_ids JOIN result_media m ON m.id=owned_ids.id
    ORDER BY m.id`);
}

async function prepareOriginals(
  db: DB,
  job: string,
  inspected: PartialInspection,
  signal: AbortSignal,
  prior?: WorkerRetirementOriginalMedia["receipt"][],
  transfer?: string,
) {
  if (!inspected.keptMediaRows?.length || !inspected.plan.mediaFiles)
    throw Error("Cancelled partial job has no exact original media inventory");
  return prepareWorkerRetirementOriginalMedia(db, job, {
    rows: inspected.keptMediaRows,
    files: inspected.plan.mediaFiles,
    points: inspected.points,
    prior,
    ...(transfer ? { transfer: { mediaRoot: transfer } } : {}),
    signal,
  });
}

async function adoption(
  db: DB,
  job: string,
  inspected: PartialInspection,
  originals: WorkerRetirementOriginalMedia[],
): Promise<Adoption> {
  const [row] = await db.execute<{
    total_cases: number | string;
    completed_cases: number | string;
  }>(sql`SELECT total_cases,completed_cases FROM sim_jobs WHERE id=${job}::uuid`);
  const terminal = inspected.registeredTerminalPromise;
  const totalCases = Number(row?.total_cases);
  const completedCases = Number(row?.completed_cases);
  if (!row || !terminal || !Number.isSafeInteger(totalCases) || !Number.isSafeInteger(completedCases) ||
      totalCases <= completedCases || completedCases !== inspected.points.length || !originals.length)
    throw Error("Cancelled partial job counters changed during proof");
  return {
    version: 1,
    assignment: terminal.assignmentSignature,
    terminalSha256: inspected.registeredTerminalPromiseSha256 ?? digest(terminal),
    scientificSha256: digest(inspected.points),
    mediaSha256: inspected.mediaSha256!,
    planSha256: inspected.plan.plan!,
    mediaAuthoritySha256: mediaAuthority(originals),
    totalCases,
    completedCases,
    attempts: inspected.points.length,
  };
}

async function native(
  options: Options,
  job: string,
  action: "preview" | "apply" | "recover",
  inspected: PartialInspection | undefined,
  originals: WorkerRetirementOriginalMedia[],
  authority: { adoption: Adoption; plan: string; files: number; allocatedBytes: number },
  owner: ClosedProgressiveNativeOwner,
  gate?: WorkerDetachFence,
) {
  const packet: Record<string, unknown> = {
    kind,
    job,
    action,
    owner,
    adoption: authority.adoption,
  };
  if (inspected) {
    packet.manifests = inspected.manifests;
    packet.readbacks = inspected.readbacks;
    packet.originalMedia = originals;
    packet.scientificPoints = inspected.points;
  }
  if (action !== "preview") {
    packet.plan = authority.plan;
    packet.files = authority.files;
    packet.allocatedBytes = authority.allocatedBytes;
  }
  if ((action !== "preview") !== Boolean(gate)) throw Error("Missing cancelled partial retirement fence");
  const receipt = ensureReceipt(await callNative({ signal: options.signal, volume: options.volume }, packet,
    gate && { plan: authority.plan, fence: gate }), job, action);
  if (action !== "preview" &&
      (receipt.plan !== authority.plan || receipt.files !== authority.files || receipt.allocatedBytes !== authority.allocatedBytes))
    throw Error("Cancelled partial native removal differs from the authorized plan");
  return receipt;
}

async function fenced<T>(
  db: DB,
  job: string,
  expectedStripReport: Record<string, unknown>,
  timeoutMs: number,
  mutate: (tx: DB) => Promise<T>,
) {
  return db.transaction(async (raw) => {
    const tx = raw as unknown as DB;
    await tx.execute(sql`SELECT set_config('statement_timeout',${String(timeoutMs)},true),
      set_config('lock_timeout','500ms',true),set_config('jit','off',true)`);
    await lockClosedWorkingFileReverification(tx);
    const [current] = await tx.execute<{ strip_report: Record<string, unknown> }>(
      sql`SELECT strip_report FROM sim_jobs WHERE id=${job}::uuid FOR UPDATE NOWAIT`,
    );
    if (!current || !isDeepStrictEqual(current.strip_report ?? {}, expectedStripReport))
      throw Error("Cancelled partial retirement authority changed");
    return mutate(tx);
  });
}

/** Manual only. This lane is disjoint from normal retention and zero-output
 * cancellation cleanup. It requires a cancelled prefix with every published
 * URANS attempt archived and every successful attempt's eight original media
 * objects challenged before the native detach. */
export async function retireCancelledPartialJob(
  db: DB,
  job: string,
  options: Options,
) {
  const { action, signal, timeoutMs } = options;
  if (
    process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver" ||
    !uuid.test(job) ||
    !isAbsolute(options.volume) ||
    !["preview", "prepare", "apply", "recover"].includes(action) ||
    !Number.isSafeInteger(timeoutMs) ||
    timeoutMs < 1 ||
    timeoutMs > 120_000 ||
    (["apply", "recover"].includes(action) ? !sha.test(options.plan ?? "") : options.plan !== undefined)
  )
    throw Error("Invalid cancelled partial retirement scope");
  signal.throwIfAborted();

  const [initial] = await db.execute<{ strip_report: Record<string, unknown> }>(
    sql`SELECT strip_report FROM sim_jobs WHERE id=${job}::uuid`,
  );
  const saved = initial?.strip_report?.cancelledPartialRetirement as Authorization | undefined;
  if (saved && (saved.kind !== kind || !["authorized", "removed"].includes(saved.state) ||
      !sha.test(saved.plan) || saved.job !== job || (options.plan && saved.plan !== options.plan)))
    throw Error("Cancelled partial retirement authority changed or already settled");
  if (saved?.state === "removed") return saved;

  if (action === "recover") {
    if (!saved || saved.state !== "authorized" || saved.plan !== options.plan ||
        !saved.nativeOwner || !Array.isArray(saved.originalMedia) ||
        !saved.adoption || saved.adoption.version !== 1 || !sha.test(saved.adoption.terminalSha256))
      throw Error("Missing durable cancelled partial retirement authorization");
    await assertCancelledPartialAuthority(db, job, signal, saved.adoption.terminalSha256);
    const rows = await readMediaRows(db, job);
    const media: WorkerRetirementMediaRow[] = rows;
    const receiptRows = media.length ? await prepareWorkerRetirementOriginalMedia(db, job, {
      rows: media,
      prior: saved.originalMedia,
      signal,
    }) : [];
    if (!receiptRows.length || digest(receiptRows.map((row) => row.receipt)) !== digest(saved.originalMedia))
      throw Error("Cancelled partial original media authority changed");
    const finalRecoveryAuthority = await assertCancelledPartialAuthority(
      db, job, signal, saved.adoption.terminalSha256,
    );
    const result = await native(options, job, "recover", undefined, receiptRows, saved, saved.nativeOwner,
      detach => fenced(db, job, initial!.strip_report, timeoutMs, async tx => {
        await assertCancelledPartialLocalAuthority(tx, job, finalRecoveryAuthority);
        await detach(async () => { await tx.execute(sql`SELECT 1`); });
      }));
    const removed = await fenced(db, job, initial!.strip_report, timeoutMs, async (tx) => {
      await assertCancelledPartialLocalAuthority(tx, job, finalRecoveryAuthority);
      const value: Authorization = { ...saved, ...result, state: "removed", removedAt: new Date().toISOString() };
      const updated = await tx.execute(sql`UPDATE sim_jobs SET strip_report=(strip_report ||
        jsonb_build_object('cancelledPartialRetirement',${JSON.stringify(value)}::jsonb)) WHERE id=${job}::uuid RETURNING id`);
      if (updated.length !== 1) throw Error("Cancelled partial recovery write lost its job");
      return value;
    });
    return removed;
  }

  const inspected = await inspect(db, job, options.volume, signal);
  const inspectedAuthority = await assertCancelledPartialAuthority(
    db, job, signal, inspected.registeredTerminalPromiseSha256,
  );
  const originals = await prepareOriginals(
    db,
    job,
    inspected,
    signal,
    saved?.originalMedia,
    action === "prepare" && !saved ? options.volume : undefined,
  );
  await assertCancelledPartialAuthority(
    db, job, signal, inspected.registeredTerminalPromiseSha256,
  );
  if (action === "prepare") return { kind, job, status: "prepared" as const, originals: originals.length };
  const proof = await adoption(db, job, inspected, originals);
  if (saved && !isDeepStrictEqual(saved.adoption, proof))
    throw Error("Cancelled partial scientific or filesystem authority changed");
  await assertCancelledPartialAuthority(db, job, signal, proof.terminalSha256);
  const preview = await native(options, job, "preview", inspected, originals,
    saved ?? { adoption: proof, plan: proof.planSha256, files: inspected.plan.files, allocatedBytes: 1 }, inspected.plan.nativeOwner!);
  // The closed-file proof and the native detach receipt intentionally count
  // different inventories: the former covers authenticated archive members;
  // the latter covers every file in the job root that the native peer removes.
  if (preview.allocatedBytes <= 0)
    throw Error("Cancelled partial native preview has no positive allocation");
  if (saved && (preview.plan !== saved.plan || preview.files !== saved.files || preview.allocatedBytes !== saved.allocatedBytes))
    throw Error("Cancelled partial native preview differs from the authorized plan");
  if (options.plan && options.plan !== preview.plan)
    throw Error("Cancelled partial physical retirement plan changed");
  if (action === "preview") return { kind, ...preview };
  const authority: Authorization = saved ?? {
    ...preview,
    kind,
    state: "authorized",
    authority: digest({ stripReport: initial?.strip_report ?? {}, proof, originals: originals.map((row) => row.receipt) }),
    authorizedAt: new Date().toISOString(),
    stripReport: initial?.strip_report ?? {},
    adoption: proof,
    nativeOwner: inspected.plan.nativeOwner!,
    originalMedia: originals.map((row) => row.receipt),
  };
  let authorizedReport = initial!.strip_report;
  if (!saved) {
    const intent = { ...authority, state: "authorized" as const };
    await fenced(db, job, initial!.strip_report, timeoutMs, async (tx) => {
      await assertCancelledPartialLocalAuthority(tx, job, inspectedAuthority);
      const intentRows = await tx.execute(sql`UPDATE sim_jobs SET strip_report=(strip_report ||
        jsonb_build_object('cancelledPartialRetirement',${JSON.stringify(intent)}::jsonb)) WHERE id=${job}::uuid
        AND strip_report=${JSON.stringify(initial!.strip_report)}::jsonb RETURNING id`);
      if (intentRows.length !== 1) throw Error("Cancelled partial authorization changed before apply");
      return undefined;
    });
    authorizedReport = { ...initial!.strip_report, cancelledPartialRetirement: intent };
  }
  const finalAuthority = await assertCancelledPartialAuthority(
    db, job, signal, authority.adoption.terminalSha256,
  );
  const result = await native(options, job, "apply", inspected, originals, authority, authority.nativeOwner,
    detach => fenced(db, job, authorizedReport, timeoutMs, async tx => {
      await assertCancelledPartialLocalAuthority(tx, job, finalAuthority);
      await detach(async () => { await tx.execute(sql`SELECT 1`); });
    }));
  const removed = await fenced(db, job, authorizedReport, timeoutMs, async (tx) => {
    await assertCancelledPartialLocalAuthority(tx, job, finalAuthority);
    const value: Authorization = { ...authority, ...result, state: "removed", removedAt: new Date().toISOString() };
    const updated = await tx.execute(sql`UPDATE sim_jobs SET strip_report=(strip_report ||
      jsonb_build_object('cancelledPartialRetirement',${JSON.stringify(value)}::jsonb)) WHERE id=${job}::uuid RETURNING id`);
    if (updated.length !== 1) throw Error("Cancelled partial retirement write lost its job");
    return value;
  });
  return removed;
}
