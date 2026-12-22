import { registeredArchiveAdmissionDelay } from "@aerodb/core/registered-archive-read";
import {
  withProgressiveReportReadTimeout,
  withWorkerReportDeliveryReads,
} from "@aerodb/db/progressive-report-reader";
import { measureRemoteReconciliationStep } from "./remote-reconciliation-timing";
import { readSweeperAttemptEvidence, sweeperAttemptArchiveReader } from "./attempt-evidence-consumer-reader";
import { installProgressiveRetentionReader } from "@aerodb/db/progressive-remote-retention";
import { runRemoteTransferSteps } from "./remote-transfer-steps";
import { reconcileTerminalProgressiveMirror } from "./progressive-terminal-mirror";
import { retainedCompletedWorkerResult } from "./progressive-terminal-result";
import { activeReconcileConcurrency, runWithConcurrency } from "./reconcile";
import { promiseRenewalRetries, remotePromiseRenewalConcurrency, renewIndependentPromises } from "./remote-promise-renewal";
import {
  airfoils,
  boundaryConditions,
  boundaryProfiles,
  categories,
  type DB,
  canonicalAnalysisJson,
  flowConditions,
  hasPrecalcContinuationWarning,
  isExactRestartablePrecalcAttempt,
  mediums,
  meshProfiles,
  outputProfiles,
  precalcCheckpointCandidatesForObligations,
  referenceGeometryProfiles,
  registerVerifiedBrokeredEvidenceArchive,
  remoteAssetReferences,
  resultAttempts,
  resultClassifications,
  resultEvidenceFieldInventory,
  resultFieldExtents,
  resultMedia,
  results,
  registeredRemoteSolvers,
  schedulingProfiles,
  simJobs,
  simPrecalcObligations,
  simRansPolarPromotions,
  simResultSubmitRetries,
  simulationPresetRevisions,
  simulationPresets,
  solverEvidenceArtifacts,
  solverImplementations,
  solverProfiles,
  solverRuntimeBuilds,
  solverCpuReservationSql,
  solverCpuReservedJobIdsSql,
  solverInFlightSql,
  settleProgressiveWorkerFinalReport,
  sweeperState,
  syncApiSettings,
  syncRemoteHubBindingReceipts,
  syncRemotePromiseCancellations,
  syncRemoteResultDeliveries,
  syncSweepPromisePoints,
  syncSweepPromises,
  sweepDefinitions,
  OPENCFD_2406_SOLVER_IMPLEMENTATION_ID,
  METHOD_COMPATIBILITY_HASH_VERSION,
} from "@aerodb/db";
import {
  canonicalRemoteHubBaseUrl,
  isGcsResumableUploadUrl,
} from "@aerodb/core";
import {
  methodCompatibilityHashForSnapshot,
  physicsHashForSnapshot,
  simulationSetupSignature,
  type SimulationSetupSnapshot,
} from "@aerodb/db/simulation-setup";
import type { EngineClient } from "@aerodb/engine-client";
import { observeProgressiveRemoteJob } from "./progressive-remote-observation";
import { ProgressiveAssignmentDeferred, receiveProgressiveAssignmentPage } from "./progressive-remote-intake";
import { recordProgressiveWorkerArchiveCustody } from "./progressive-worker-archive-custody";
import { reopenResolvedProgressiveConflicts } from "./progressive-conflict-recovery";
import {
  reclaimProgressiveArchives,
  runArchiveReclaimPass,
} from "./progressive-archive-reclaim";
import {
  archiveAdmissionRetry,
  checkArchiveAdmission,
  claimProgressiveWorkerArchive,
  classifyArchiveSourceFailure,
  progressiveArchiveClaimReadTimeout,
  renewProgressiveWorkerArchiveClaim,
  settleProgressiveWorkerArchiveClaim,
} from "./progressive-worker-archive-delivery";
import { progressiveWorkerEvidenceReference } from "./progressive-worker-evidence-delivery";
import { mirrorProgressiveRemoteJob } from "./progressive-remote-jobs";
import { PilotAdmissionBatch, submitProgressiveRemoteJob, type OrdinaryCompactFence } from "./progressive-remote-submission";
import {
  progressiveWorkerCapabilityMetadata,
  recordFastFiniteDProbeRequest,
  recordFastRhoTailProbeRequest,
  recordFastRhoTailV2ProbeRequest,
  recordFastGasSelectorProbeRequest,
  recordFastGasSelectorV2ProbeRequest,
  recordFastWakeProbeRequest,
  refreshProgressiveWorkerCapabilities,
} from "./progressive-worker-capabilities";
import { and, eq, getTableColumns, gt, inArray, notInArray, or, sql } from "drizzle-orm";
import {
  createHash,
  createHmac,
  randomBytes,
  randomUUID,
  timingSafeEqual,
} from "node:crypto";
import { createReadStream } from "node:fs";
import { readFile, stat } from "node:fs/promises";
import os from "node:os";
import { basename, join, resolve, sep } from "node:path";
import { Readable } from "node:stream";
import { setTimeout as delay } from "node:timers/promises";
import { ownReadable } from "./owned-readable";

import {
  admissionCpuSlotsForRequest,
  buildPolarRequest,
  pinAdmissionCpuSlotsForRequest,
  solverImplementationIdForSetup,
} from "./build-request";
import { claimAoas } from "./claim";
import {
  assertRemoteSolverNodeEvidenceContract,
  assertRemoteSolverHubUrlContract,
  configuredBuildVersion,
  configuredControlPlaneToken,
  configuredEngineIdentity,
  configuredDeploymentRole,
} from "./config";
import {
  refreshDiskAdmission,
  remoteDiskCandidateAttempted,
  withRemoteDiskAdmissionPass,
} from "./disk-admission";
import {
  clearEngineUnreachable,
  engineBackoffActive,
  recordEngineUnreachable,
} from "./engine-backoff";
import { requireExecutionPoolForSetup } from "./engine-pool";
import { touchHeartbeat } from "./heartbeat";
import { createSingleFlightBackgroundRunner } from "./single-flight";
import { parsedMeshRecoveryVersion } from "./engine-capabilities";
import { retryScopeForRequestedPolar } from "./retry-plan";
import { submitPendingJobWithLifecycleGuard } from "./submit-lifecycle";
import { legacyPromiseDestinationSql } from "./legacy-promise-destination";
import { remotePromisePrecalcRecoveryDue, submitRemotePromisePrecalcRecoveries } from "./urans-ladder";
import { parseEvidenceManifest } from "./evidence-manifest";

installProgressiveRetentionReader(sweeperAttemptArchiveReader());
const MEDIA_DIR = process.env.MEDIA_DIR ?? "/data/airfoilfoam";

// Remote-hub HTTP calls run INSIDE the sweeper tick — a hung fetch here would
// stall tick progress exactly like a hung engine call (2026-07-06 incident
// class), so every call carries an AbortSignal timeout. Aborts surface through
// the existing failure handling (remoteSolverTick's catch → setStatus error).
const REMOTE_POLL_TIMEOUT_MS = 15_000;
export const REMOTE_FLEET_HEARTBEAT_INTERVAL_MS = 30_000;
const FLEET_OUTCOME_INTERVAL_MS = 10 * 60_000;
const REMOTE_PUSH_STALL_TIMEOUT_MS = Number(
  process.env.REMOTE_PUSH_STALL_TIMEOUT_MS ?? 120_000,
);
const REMOTE_PUSH_ABSOLUTE_TIMEOUT_MS = Number(
  process.env.REMOTE_PUSH_ABSOLUTE_TIMEOUT_MS ?? 6 * 60 * 60_000,
);
const DELIVERY_CLAIM_MS = Number(
  process.env.REMOTE_DELIVERY_CLAIM_MS ?? 30 * 60_000,
);
const DELIVERY_CLAIM_RENEW_INTERVAL_MS = Number(
  process.env.REMOTE_DELIVERY_CLAIM_RENEW_INTERVAL_MS ??
    Math.min(5 * 60_000, Math.max(1_000, DELIVERY_CLAIM_MS / 3)),
);
const REMOTE_PROMISE_TTL_HOURS = Math.min(
  24 * 30,
  Math.max(
    24,
    Math.round(Number(process.env.REMOTE_PROMISE_TTL_HOURS ?? 72) || 72),
  ),
);
const REMOTE_TRANSFER_PROMISE_RENEW_INTERVAL_MS = Math.min(
  20 * 60_000,
  Math.max(
    1_000,
    Number(
      process.env.REMOTE_TRANSFER_PROMISE_RENEW_INTERVAL_MS ?? 15 * 60_000,
    ),
  ),
);
const REMOTE_RECLAIM_CLAIM_MS = 10 * 60_000;
const REMOTE_RECLAIM_CLAIM_RENEW_INTERVAL_MS = Math.min(
  2 * 60_000,
  Math.max(
    1_000,
    Number(process.env.REMOTE_RECLAIM_CLAIM_RENEW_INTERVAL_MS ?? 2 * 60_000),
  ),
);
const REMOTE_RECLAIM_MAX_CONCURRENCY = 8;
// The hub admits eight simultaneous control requests. Leave capacity for
// lease renewals, the fleet heartbeat and execution control during a refill.
const MAX_PROGRESSIVE_START_CONCURRENCY = 4;
const HUB_BINDING_RECEIPT_HMAC_DOMAIN =
  "xfoilfoam-hub-canonical-evidence-binding-v1\n";
const BROKER_UPLOAD_IDEMPOTENCY_DOMAIN = "xfoilfoam:broker-upload:v1\0";

function remoteAdmissionsPerTick(
  raw = process.env.SWEEPER_REMOTE_MAX_ADMISSIONS_PER_TICK,
): number {
  if (raw == null || raw.trim() === "") return 64;
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed < 1) return 64;
  return Math.min(parsed, 64);
}

export function brokeredEvidenceIdempotencyKey(
  promiseId: string,
  resultAttemptId: string,
): string {
  const bytes = createHash("sha256")
    .update(BROKER_UPLOAD_IDEMPOTENCY_DOMAIN)
    .update(promiseId)
    .update("\0")
    .update(resultAttemptId)
    .digest()
    .subarray(0, 16);
  bytes[6] = (bytes[6]! & 0x0f) | 0x80;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = bytes.toString("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

type Settings = typeof syncApiSettings.$inferSelect;
type RemotePromiseCancellationDisposition =
  | "terminal_local_state"
  | "operator_release"
  | "authority_rejected";

interface RemotePromiseCancellation {
  disposition: RemotePromiseCancellationDisposition;
  reason: string;
}

function remotePromiseCancellationFromPayload(
  payload: Record<string, unknown> | null,
): RemotePromiseCancellation {
  const cancellation =
    payload?.remoteCancellation &&
    typeof payload.remoteCancellation === "object"
      ? (payload.remoteCancellation as Record<string, unknown>)
      : null;
  const disposition = cancellation?.disposition;
  const reason = cancellation?.reason;
  if (
    (disposition === "terminal_local_state" ||
      disposition === "operator_release" ||
      disposition === "authority_rejected") &&
    typeof reason === "string" &&
    reason.trim()
  ) {
    return { disposition, reason: reason.trim() };
  }
  return {
    disposition: "operator_release",
    reason: "remote solver released the promise",
  };
}

interface HubBindingReceipt {
  schemaVersion: 1;
  kind: "hub-canonical-evidence-binding";
  promiseId: string;
  aoaDeg: number;
  remoteResultId: string;
  remoteResultAttemptId: string;
  engineJobId: string;
  engineCaseSlug: string | null;
  brokeredUploadId: string;
  bindingState: "bound";
  promisePointState: "fulfilled";
  remote: {
    bucket: string;
    objectKey: string;
    generation: string;
    crc32c: string;
    storedSha256: string;
    storedByteSize: number;
    tarSha256: string;
    tarByteSize: number;
    manifestSha256: string;
    manifestByteSize: number;
    zstdLevel: number;
    bundledFileCount: number;
  };
  canonical: {
    resultId: string;
    resultAttemptId: string;
    artifactId: string;
  };
  boundAt: string;
  fulfilledAt: string;
}

interface SignedHubBindingReceipt {
  receipt: HubBindingReceipt;
  receiptHmac: string;
}

function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value))
    return `[${value.map((item) => canonicalJson(item)).join(",")}]`;
  const source = value as Record<string, unknown>;
  return `{${Object.keys(source)
    .sort()
    .map((key) => `${JSON.stringify(key)}:${canonicalJson(source[key])}`)
    .join(",")}}`;
}

interface RemoteClaimResponse {
  admission?: {
    state: "at_cap";
    active: number;
    cap: number;
  };
  promise: null | {
    id: string;
    expiresAt: string;
    airfoil: {
      slug: string;
      name: string;
      source: string | null;
      pointFormat: string;
      points: unknown[];
    };
    setupRevision: {
      signatureHash: string;
      snapshot: SimulationSetupSnapshot;
    };
    aoas: number[];
  };
}

type RemoteClaim = NonNullable<RemoteClaimResponse["promise"]>;

interface RemotePromiseWorkState {
  dueAoas: number[];
  requestedAoas: number[];
  waitingUntil: Date | null;
  busy: boolean;
  completed: boolean;
  terminal: boolean;
  terminalLocalEvidence: boolean;
  activePointCount: number;
}

type RemotePromiseSubmitResult =
  | { kind: "submitted" | "busy" | "waiting" }
  | { kind: "terminal"; error: string }
  | { kind: "stopped"; error: string };

export type RemoteEngineAdmissionHoldReason =
  | "storage_pressure"
  | "safety_stop"
  | "mesh_capability_unknown"
  | "higher_priority_fast_urans"
  | "shared_capacity_full"
  | "engine_unavailable";

/** A remote promise is reconciled independently from admitting new local
 * OpenFOAM work. The allow branch carries the exact live mesh-recovery
 * capability that the engine request and durable job payload must pin. */
/** Fresh on each dedicated-worker scheduler tick. Missing/invalid replies
 * hold new work only. Never cache across registrations or across ticks. */
export interface RemoteAdmissionFence {
  observed?: { solverId: string; pilotWindowId: string | null };
}

// Keep the credential off the public tick decision. Only the authenticated
// heartbeat that observed "ordinary" may supply this tick's compact binding.
// The refill consumes it once. Copies and independent heartbeats have none.
const ordinaryCompactFences = new WeakMap<NonNullable<RemoteAdmissionFence["observed"]>, OrdinaryCompactFence>();

export type RemoteEngineAdmissionDecision =
  | {
      kind: "allow";
      meshRecoveryVersion: number;
      uransRecoveryVersion?: number | null;
      /** Loop-level hint only; the submit permit refreshes the complete proof. */
      diskCandidateFallback?: boolean;
      fence?: RemoteAdmissionFence;
    }
  | { kind: "hold"; reason: RemoteEngineAdmissionHoldReason };

function syncBase(settings: Settings): string {
  if (!settings.upstreamBaseUrl)
    throw new Error("up-tier endpoint is not configured");
  return canonicalRemoteHubBaseUrl(settings.upstreamBaseUrl);
}

/** Scope mirrored work to the registered solver that owns it. The JSON
 * solverId fallback keeps pre-0087 promises readable during the migration;
 * once a hub has assigned a durable owner, another remote node must not
 * renew, cancel, deliver, or execute that promise merely because it shares the
 * same hub URL. Shared-secret compatibility mode has no registered identity
 * and intentionally remains unscoped. */
function remotePromiseOwnerSql(
  settings: Settings,
  tableAlias = "sync_sweep_promises",
) {
  if (!settings.remoteSolverRegisteredId) return sql`TRUE`;
  const alias = sql.raw(tableAlias);
  return sql`(
    ${alias}.registered_solver_id = ${settings.remoteSolverRegisteredId}::uuid
    OR (
      ${alias}.registered_solver_id IS NULL
      AND ${alias}.request_payload ->> 'solverId' = ${settings.remoteSolverRegisteredId}
    )
  )`;
}

function remotePromiseOwnedBySettings(
  settings: Settings,
  promise: {
    registeredSolverId?: string | null;
    requestPayload?: Record<string, unknown> | null;
  },
): boolean {
  if (!settings.remoteSolverRegisteredId) return true;
  return (
    promise.registeredSolverId === settings.remoteSolverRegisteredId ||
    (!promise.registeredSolverId &&
      promise.requestPayload?.solverId === settings.remoteSolverRegisteredId)
  );
}

function headers(settings: Settings) {
  if (!settings.remoteSolverAuthToken)
    throw new Error("remote solver credential is not registered");
  return {
    "content-type": "application/json",
    "x-xfoilfoam-solver-token": settings.remoteSolverAuthToken,
  };
}

function bootstrapHeaders(settings: Settings) {
  return {
    "content-type": "application/json",
    ...(settings.remoteSolverAuthToken
      ? { "x-xfoilfoam-solver-token": settings.remoteSolverAuthToken }
      : { "x-xfoilfoam-sync-secret": settings.upstreamSecret ?? "" }),
  };
}

function exactSignedHubBindingReceipt(
  value: unknown,
  input: {
    settings: Settings;
    promiseId: string;
    resultId: string;
    resultAttemptId: string;
    aoaDeg: number;
    engineJobId: string;
    engineCaseSlug: string | null;
    brokeredUploadId: string;
    brokerRequest: {
      storedSha256: string;
      storedByteSize: number;
      tarSha256: string;
      tarByteSize: number;
      manifestSha256: string;
      manifestByteSize: number;
      zstdLevel: number;
      bundledFileCount: number;
    };
    remotePointer: Record<string, unknown>;
  },
): SignedHubBindingReceipt {
  if (!input.settings.remoteSolverAuthToken)
    throw new Error(
      "remote solver credential is unavailable for receipt verification",
    );
  if (!value || typeof value !== "object")
    throw new Error("remote hub omitted its signed canonical binding receipt");
  const wrapper = value as Record<string, unknown>;
  if (
    !wrapper.receipt ||
    typeof wrapper.receipt !== "object" ||
    typeof wrapper.receiptHmac !== "string" ||
    !/^[0-9a-f]{64}$/.test(wrapper.receiptHmac)
  )
    throw new Error("remote hub returned an invalid binding receipt envelope");
  const receipt = wrapper.receipt as unknown as HubBindingReceipt;
  const expectedHmac = createHmac(
    "sha256",
    input.settings.remoteSolverAuthToken,
  )
    .update(HUB_BINDING_RECEIPT_HMAC_DOMAIN)
    .update(canonicalJson(receipt))
    .digest("hex");
  const supplied = Buffer.from(wrapper.receiptHmac, "hex");
  const expected = Buffer.from(expectedHmac, "hex");
  if (
    supplied.length !== expected.length ||
    !timingSafeEqual(supplied, expected)
  )
    throw new Error("remote hub binding receipt authentication failed");
  const remote = receipt.remote;
  const canonical = receipt.canonical;
  const exact =
    receipt.schemaVersion === 1 &&
    receipt.kind === "hub-canonical-evidence-binding" &&
    receipt.promiseId === input.promiseId &&
    receipt.aoaDeg === input.aoaDeg &&
    receipt.remoteResultId === input.resultId &&
    receipt.remoteResultAttemptId === input.resultAttemptId &&
    receipt.engineJobId === input.engineJobId &&
    receipt.engineCaseSlug === input.engineCaseSlug &&
    receipt.brokeredUploadId === input.brokeredUploadId &&
    receipt.bindingState === "bound" &&
    receipt.promisePointState === "fulfilled" &&
    remote?.bucket === input.remotePointer.bucket &&
    remote?.objectKey === input.remotePointer.objectKey &&
    remote?.generation === input.remotePointer.generation &&
    remote?.crc32c === input.remotePointer.crc32c &&
    remote?.storedSha256 === input.brokerRequest.storedSha256 &&
    remote?.storedByteSize === input.brokerRequest.storedByteSize &&
    remote?.tarSha256 === input.brokerRequest.tarSha256 &&
    remote?.tarByteSize === input.brokerRequest.tarByteSize &&
    remote?.manifestSha256 === input.brokerRequest.manifestSha256 &&
    remote?.manifestByteSize === input.brokerRequest.manifestByteSize &&
    remote?.zstdLevel === input.brokerRequest.zstdLevel &&
    remote?.bundledFileCount === input.brokerRequest.bundledFileCount &&
    canonical &&
    typeof canonical.resultId === "string" &&
    /^[0-9a-f-]{36}$/i.test(canonical.resultId) &&
    typeof canonical.resultAttemptId === "string" &&
    /^[0-9a-f-]{36}$/i.test(canonical.resultAttemptId) &&
    typeof canonical.artifactId === "string" &&
    /^[0-9a-f-]{36}$/i.test(canonical.artifactId) &&
    typeof receipt.boundAt === "string" &&
    Number.isFinite(Date.parse(receipt.boundAt)) &&
    typeof receipt.fulfilledAt === "string" &&
    Number.isFinite(Date.parse(receipt.fulfilledAt));
  if (!exact)
    throw new Error(
      "remote hub binding receipt does not match the exact delivered generation",
    );
  return {
    receipt,
    receiptHmac: wrapper.receiptHmac,
  };
}

export interface ProgressAwareAbort {
  signal: AbortSignal;
  progress: () => void;
  dispose: () => void;
}

export function createProgressAwareAbort(
  options: {
    stallTimeoutMs?: number;
    absoluteTimeoutMs?: number;
  } = {},
): ProgressAwareAbort {
  const stallTimeoutMs = options.stallTimeoutMs ?? REMOTE_PUSH_STALL_TIMEOUT_MS;
  const absoluteTimeoutMs =
    options.absoluteTimeoutMs ?? REMOTE_PUSH_ABSOLUTE_TIMEOUT_MS;
  const controller = new AbortController();
  let stallTimer: ReturnType<typeof setTimeout>;
  const abort = (message: string) => {
    if (!controller.signal.aborted) controller.abort(new Error(message));
  };
  const resetStall = () => {
    clearTimeout(stallTimer);
    stallTimer = setTimeout(
      () => abort("remote polar push stalled without stream progress"),
      stallTimeoutMs,
    );
    stallTimer.unref?.();
  };
  resetStall();
  const absoluteTimer = setTimeout(
    () => abort("remote polar push exceeded its absolute safety deadline"),
    absoluteTimeoutMs,
  );
  absoluteTimer.unref?.();
  return {
    signal: controller.signal,
    progress: resetStall,
    dispose: () => {
      clearTimeout(stallTimer);
      clearTimeout(absoluteTimer);
    },
  };
}

function slugPart(value: unknown, fallback: string): string {
  const raw = typeof value === "string" && value.trim() ? value : fallback;
  return (
    raw
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "-")
      .replace(/^-+|-+$/g, "")
      .slice(0, 80) || fallback
  );
}

async function setStatus(
  db: DB,
  status: Settings["remoteSolverLastStatus"],
  error: string | null = null,
  patch: Partial<typeof syncApiSettings.$inferInsert> = {},
) {
  await db
    .update(syncApiSettings)
    .set({
      remoteSolverLastStatus: status,
      remoteSolverLastError: error,
      ...patch,
      updatedAt: new Date(),
    })
    .where(eq(syncApiSettings.id, 1));
}

async function ensureRemoteAirfoil(
  db: DB,
  claim: NonNullable<RemoteClaimResponse["promise"]>,
) {
  const [category] = await db
    .insert(categories)
    .values({
      slug: "remote-sync",
      name: "Remote sync",
      path: "remote-sync",
      depth: 0,
      sortOrder: 9999,
    })
    .onConflictDoUpdate({
      target: categories.slug,
      set: { name: "Remote sync", updatedAt: new Date() },
    })
    .returning({ id: categories.id });
  const [row] = await db
    .insert(airfoils)
    .values({
      slug: claim.airfoil.slug,
      name: claim.airfoil.name,
      categoryId: category.id,
      source: claim.airfoil.source ?? "remote-sync",
      points: claim.airfoil.points as never[],
      pointFormat: claim.airfoil.pointFormat,
    })
    .onConflictDoUpdate({
      target: airfoils.slug,
      set: {
        name: claim.airfoil.name,
        points: claim.airfoil.points as never[],
        pointFormat: claim.airfoil.pointFormat,
        updatedAt: new Date(),
      },
    })
    .returning();
  return row;
}

async function ensureRemoteRevision(
  db: DB,
  claim: NonNullable<RemoteClaimResponse["promise"]>,
  settings: Settings,
) {
  const snapshot = claim.setupRevision.snapshot;
  const [solverImplementation] = await db
    .select()
    .from(solverImplementations)
    .where(
      snapshot.engine
        ? eq(solverImplementations.key, snapshot.engine.key)
        : eq(solverImplementations.id, OPENCFD_2406_SOLVER_IMPLEMENTATION_ID),
    )
    .limit(1);
  if (
    !solverImplementation ||
    (snapshot.engine &&
      (solverImplementation.family !== snapshot.engine.family ||
        solverImplementation.distribution !== snapshot.engine.distribution ||
        solverImplementation.releaseVersion !==
          snapshot.engine.releaseVersion ||
        solverImplementation.numericsRevision !==
          snapshot.engine.numericsRevision ||
        solverImplementation.adapterContractVersion !==
          snapshot.engine.adapterContractVersion))
  ) {
    throw new Error(
      `remote setup references an unknown or conflicting solver implementation ${snapshot.engine?.key ?? "legacy OpenCFD 2406"}`,
    );
  }
  const signatureHash =
    claim.setupRevision.signatureHash || simulationSetupSignature(snapshot);
  const prefix = `remote-${slugPart(settings.instanceId, "local")}-${signatureHash.slice(0, 12)}`;
  const mediumSlug = snapshot.flowState.mediumSlug || "remote-medium";
  const [medium] = await db
    .insert(mediums)
    .values({
      slug: mediumSlug,
      name: snapshot.flowState.mediumName || mediumSlug,
      phase: "gas",
      density: snapshot.flowState.density,
      refTemperatureK: snapshot.flowState.temperatureK,
      refPressurePa: snapshot.flowState.pressurePa,
      viscosityModel: "constant",
      constantDynamicViscosity: snapshot.flowState.dynamicViscosity,
      dynamicViscosity: snapshot.flowState.dynamicViscosity,
      kinematicViscosity: snapshot.flowState.kinematicViscosity,
      speedOfSound:
        snapshot.flowState.mach && snapshot.flowState.mach > 0
          ? snapshot.flowState.speedMps / snapshot.flowState.mach
          : null,
    })
    .onConflictDoUpdate({
      target: mediums.slug,
      set: {
        density: snapshot.flowState.density,
        dynamicViscosity: snapshot.flowState.dynamicViscosity,
        kinematicViscosity: snapshot.flowState.kinematicViscosity,
        updatedAt: new Date(),
      },
    })
    .returning({ id: mediums.id });
  const [flow] = await db
    .insert(flowConditions)
    .values({
      slug: `${prefix}-flow`,
      name: `Remote flow ${signatureHash.slice(0, 8)}`,
      mediumId: medium.id,
      temperatureK: snapshot.flowState.temperatureK,
      pressurePa: snapshot.flowState.pressurePa,
      speedMps: snapshot.flowState.speedMps,
      density: snapshot.flowState.density,
      dynamicViscosity: snapshot.flowState.dynamicViscosity,
      kinematicViscosity: snapshot.flowState.kinematicViscosity,
      mach: snapshot.flowState.mach,
    })
    .onConflictDoUpdate({
      target: flowConditions.slug,
      set: { updatedAt: new Date() },
    })
    .returning({ id: flowConditions.id });
  const [reference] = await db
    .insert(referenceGeometryProfiles)
    .values({
      slug: `${prefix}-reference`,
      name: `Remote reference ${signatureHash.slice(0, 8)}`,
      geometryType: snapshot.referenceGeometry.geometryType,
      referenceLengthKind: snapshot.referenceGeometry.referenceLengthKind,
      referenceLengthM: snapshot.referenceGeometry.referenceLengthM,
      spanM: snapshot.referenceGeometry.spanM,
      referenceAreaM2: snapshot.referenceGeometry.referenceAreaM2,
    })
    .onConflictDoUpdate({
      target: referenceGeometryProfiles.slug,
      set: { updatedAt: new Date() },
    })
    .returning({ id: referenceGeometryProfiles.id });
  const [boundary] = await db
    .insert(boundaryProfiles)
    .values({
      slug: `${prefix}-boundary`,
      name: `Remote boundary ${signatureHash.slice(0, 8)}`,
      turbulenceIntensity: snapshot.boundary.turbulenceIntensity,
      viscosityRatio: snapshot.boundary.viscosityRatio,
      sandGrainHeight: snapshot.boundary.sandGrainHeight,
      roughnessConstant: snapshot.boundary.roughnessConstant,
    })
    .onConflictDoUpdate({
      target: boundaryProfiles.slug,
      set: { updatedAt: new Date() },
    })
    .returning({ id: boundaryProfiles.id });
  const [mesh] = await db
    .insert(meshProfiles)
    .values({
      slug: `${prefix}-mesh`,
      name: `Remote mesh ${signatureHash.slice(0, 8)}`,
      mesher: snapshot.mesh.mesher,
      farfieldRadiusChords: snapshot.mesh.farfieldRadiusChords,
      wakeLengthChords: snapshot.mesh.wakeLengthChords,
      nSurface: snapshot.mesh.nSurface,
      nRadial: snapshot.mesh.nRadial,
      nWake: snapshot.mesh.nWake,
      targetYPlus: snapshot.mesh.targetYPlus,
      spanChords: snapshot.mesh.spanChords,
    })
    .onConflictDoUpdate({
      target: meshProfiles.slug,
      set: { updatedAt: new Date() },
    })
    .returning({ id: meshProfiles.id });
  const [solver] = await db
    .insert(solverProfiles)
    .values({
      slug: `${prefix}-solver`,
      name: `Remote solver ${signatureHash.slice(0, 8)}`,
      solverImplementationId: solverImplementation.id,
      turbulenceModel: snapshot.solver.turbulenceModel,
      nIterations: snapshot.solver.nIterations,
      convergenceTolerance: snapshot.solver.convergenceTolerance,
      momentumScheme: snapshot.solver.momentumScheme,
      transientCycles: snapshot.solver.transientCycles,
      transientDiscardFraction: snapshot.solver.transientDiscardFraction,
      transientMaxCourant: snapshot.solver.transientMaxCourant,
    })
    .onConflictDoUpdate({
      target: solverProfiles.slug,
      set: {
        solverImplementationId: solverImplementation.id,
        updatedAt: new Date(),
      },
    })
    .returning({ id: solverProfiles.id });
  const [scheduling] = await db
    .insert(schedulingProfiles)
    .values({
      slug: `${prefix}-scheduling`,
      name: `Remote scheduling ${signatureHash.slice(0, 8)}`,
      schedulingPolicy: snapshot.scheduling.schedulingPolicy,
      caseConcurrency: snapshot.scheduling.caseConcurrency,
      solverProcesses: snapshot.scheduling.solverProcesses,
      cpuBudget: snapshot.scheduling.cpuBudget,
    })
    .onConflictDoUpdate({
      target: schedulingProfiles.slug,
      set: { updatedAt: new Date() },
    })
    .returning({ id: schedulingProfiles.id });
  const [output] = await db
    .insert(outputProfiles)
    .values({
      slug: `${prefix}-output`,
      name: `Remote output ${signatureHash.slice(0, 8)}`,
      writeImages: snapshot.output.writeImages,
      imageZoomChords: snapshot.output.imageZoomChords,
    })
    .onConflictDoUpdate({
      target: outputProfiles.slug,
      set: { updatedAt: new Date() },
    })
    .returning({ id: outputProfiles.id });
  const [sweep] = await db
    .insert(sweepDefinitions)
    .values({
      slug: `${prefix}-sweep`,
      name: `Remote sweep ${signatureHash.slice(0, 8)}`,
      aoaStart: snapshot.sweep.aoaStart,
      aoaStop: snapshot.sweep.aoaStop,
      aoaStep: snapshot.sweep.aoaStep,
      aoaList: snapshot.sweep.aoaList,
    })
    .onConflictDoUpdate({
      target: sweepDefinitions.slug,
      set: { updatedAt: new Date() },
    })
    .returning({ id: sweepDefinitions.id });
  const [legacy] = await db
    .insert(boundaryConditions)
    .values({
      slug: `${prefix}-legacy-bc`,
      name: `Remote compatibility setup ${signatureHash.slice(0, 8)}`,
      mediumId: medium.id,
      reynolds: Math.round(snapshot.derived.reynolds),
      referenceChordM: snapshot.referenceGeometry.referenceLengthM,
      temperatureK: snapshot.flowState.temperatureK,
      pressurePa: snapshot.flowState.pressurePa,
      speedMps: snapshot.flowState.speedMps,
      density: snapshot.flowState.density,
      dynamicViscosity: snapshot.flowState.dynamicViscosity,
      kinematicViscosity: snapshot.flowState.kinematicViscosity,
      mach: snapshot.flowState.mach,
      turbulenceModel: snapshot.solver.turbulenceModel,
      turbulenceIntensity: snapshot.boundary.turbulenceIntensity,
      viscosityRatio: snapshot.boundary.viscosityRatio,
      sandGrainHeight: snapshot.boundary.sandGrainHeight,
      roughnessConstant: snapshot.boundary.roughnessConstant,
      mesher: snapshot.mesh.mesher,
      farfieldRadiusChords: snapshot.mesh.farfieldRadiusChords,
      wakeLengthChords: snapshot.mesh.wakeLengthChords,
      nSurface: snapshot.mesh.nSurface,
      nRadial: snapshot.mesh.nRadial,
      nWake: snapshot.mesh.nWake,
      targetYPlus: snapshot.mesh.targetYPlus,
      spanChords: snapshot.mesh.spanChords,
      nIterations: snapshot.solver.nIterations,
      convergenceTolerance: snapshot.solver.convergenceTolerance,
      momentumScheme: snapshot.solver.momentumScheme,
      transientCycles: snapshot.solver.transientCycles,
      transientDiscardFraction: snapshot.solver.transientDiscardFraction,
      transientMaxCourant: snapshot.solver.transientMaxCourant,
      writeImages: snapshot.output.writeImages,
      imageZoomChords: snapshot.output.imageZoomChords,
      schedulingPolicy: snapshot.scheduling.schedulingPolicy,
      cpuBudget: snapshot.scheduling.cpuBudget,
      caseConcurrency: snapshot.scheduling.caseConcurrency,
      solverProcesses: snapshot.scheduling.solverProcesses,
      aoaStart: snapshot.sweep.aoaStart,
      aoaStop: snapshot.sweep.aoaStop,
      aoaStep: snapshot.sweep.aoaStep,
      aoaList: snapshot.sweep.aoaList,
      enabled: false,
    })
    .onConflictDoUpdate({
      target: boundaryConditions.slug,
      set: { updatedAt: new Date() },
    })
    .returning({ id: boundaryConditions.id });
  const [preset] = await db
    .insert(simulationPresets)
    .values({
      slug: `${prefix}-preset`,
      name:
        snapshot.preset.name || `Remote preset ${signatureHash.slice(0, 8)}`,
      flowConditionId: flow.id,
      referenceGeometryProfileId: reference.id,
      boundaryProfileId: boundary.id,
      meshProfileId: mesh.id,
      solverProfileId: solver.id,
      schedulingProfileId: scheduling.id,
      outputProfileId: output.id,
      sweepDefinitionId: sweep.id,
      legacyBoundaryConditionId: legacy.id,
      targetScope: "all",
      enabled: false,
    })
    .onConflictDoUpdate({
      target: simulationPresets.slug,
      set: { updatedAt: new Date() },
    })
    .returning({ id: simulationPresets.id });
  const localSnapshot: SimulationSetupSnapshot = {
    ...snapshot,
    preset: {
      ...snapshot.preset,
      id: preset.id,
      slug: `${prefix}-preset`,
      legacyBoundaryConditionId: legacy.id,
      enabled: false,
    },
    flowState: { ...snapshot.flowState, mediumId: medium.id },
    scheduling: {
      ...snapshot.scheduling,
      cpuBudget: snapshot.scheduling.cpuBudget,
    },
  };
  const physicsHash = physicsHashForSnapshot(localSnapshot);
  const methodCompatibilityHash =
    methodCompatibilityHashForSnapshot(localSnapshot);
  const [revision] = await db
    .insert(simulationPresetRevisions)
    .values({
      presetId: preset.id,
      revisionNumber: 1,
      signatureHash,
      reynolds: Math.round(snapshot.derived.reynolds),
      mach: snapshot.derived.mach,
      referenceLengthM: snapshot.referenceGeometry.referenceLengthM,
      snapshot: localSnapshot as unknown as Record<string, unknown>,
      physicsHash,
      solverImplementationId: solverImplementation.id,
      methodCompatibilityHashVersion: METHOD_COMPATIBILITY_HASH_VERSION,
      methodCompatibilityHash,
    })
    .onConflictDoNothing({
      target: [
        simulationPresetRevisions.presetId,
        simulationPresetRevisions.signatureHash,
      ],
    })
    .returning();
  let row =
    revision ??
    (
      await db
        .select()
        .from(simulationPresetRevisions)
        .where(
          and(
            eq(simulationPresetRevisions.presetId, preset.id),
            eq(simulationPresetRevisions.signatureHash, signatureHash),
          ),
        )
        .limit(1)
    )[0];
  if (
    row &&
    (!row.physicsHash || (localSnapshot.engine && !row.methodCompatibilityHash))
  ) {
    const storedSnapshot = row.snapshot as unknown as SimulationSetupSnapshot;
    const storedMethodHash = storedSnapshot.engine
      ? methodCompatibilityHashForSnapshot(storedSnapshot)
      : null;
    const [withCompatibilityHash] = await db
      .update(simulationPresetRevisions)
      .set({
        physicsHash: physicsHashForSnapshot(storedSnapshot),
        ...(storedMethodHash
          ? {
              solverImplementationId: solverImplementation.id,
              methodCompatibilityHashVersion: METHOD_COMPATIBILITY_HASH_VERSION,
              methodCompatibilityHash: storedMethodHash,
            }
          : {}),
      })
      .where(eq(simulationPresetRevisions.id, row.id))
      .returning();
    row = withCompatibilityHash ?? row;
  }
  return { revision: row, snapshot: localSnapshot, bcId: legacy.id };
}

async function registerSolver(db: DB, settings: Settings): Promise<string> {
  const res = await fetch(`${syncBase(settings)}/solvers/register`, {
    method: "POST",
    signal: AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
    headers: bootstrapHeaders(settings),
    body: JSON.stringify({
      instanceId: settings.instanceId,
      instanceName: settings.instanceName,
      publicEndpoint: settings.publicEndpointOverride,
      cpuCapacity: remoteWorkerCpuCapacity(settings),
      cpuBudget: settings.remoteSolverCpuBudget,
      buildVersion: configuredBuildVersion(),
      metadata: {
        engine: configuredEngineIdentity(),
        ...progressiveWorkerCapabilityMetadata(db),
      },
    }),
  });
  const payload = (await res.json().catch(() => null)) as {
    authToken?: string;
    solver?: { id?: string };
  } | null;
  if (!res.ok || !payload?.solver?.id || !payload.authToken)
    throw new Error(`remote solver registration failed (${res.status})`);
  await db
    .update(syncApiSettings)
    .set({
      remoteSolverRegisteredId: payload.solver.id,
      remoteSolverAuthToken: payload.authToken,
      remoteSolverLastStatus: "idle",
      remoteSolverLastError: null,
      updatedAt: new Date(),
    })
    .where(eq(syncApiSettings.id, 1));
  settings.remoteSolverRegisteredId = payload.solver.id;
  settings.remoteSolverAuthToken = payload.authToken;
  return payload.solver.id;
}

type RemoteSolverHeartbeatResult = "ok" | "not_found" | "transient_failure";

async function clearStaleRemoteSolverRegistration(
  db: DB,
  settings: Settings,
): Promise<boolean> {
  const registeredId = settings.remoteSolverRegisteredId;
  const authToken = settings.remoteSolverAuthToken;
  if (!registeredId || !authToken) return false;
  const [cleared] = await db
    .update(syncApiSettings)
    .set({
      remoteSolverRegisteredId: null,
      remoteSolverAuthToken: "",
      remoteSolverLastStatus: "error",
      remoteSolverLastError:
        "remote solver registration was not found; re-registration pending",
      updatedAt: new Date(),
    })
    .where(
      and(
        eq(syncApiSettings.id, 1),
        eq(syncApiSettings.remoteSolverRegisteredId, registeredId),
        eq(syncApiSettings.remoteSolverAuthToken, authToken),
      ),
    )
    .returning({ id: syncApiSettings.id });
  return Boolean(cleared);
}

async function heartbeat(
  db: DB,
  settings: Settings,
  status: Settings["remoteSolverLastStatus"],
  activePromiseCount: number,
  activeAoaCount: number,
  telemetry: {
    schemaVersion: 1;
    sampledAt: string;
    cpu: {
      load1: number;
      load5: number;
      load15: number;
      availableCpus: number;
      loadPct: number;
    };
    memory: {
      totalBytes: number;
      freeBytes: number;
      usedBytes: number;
      usedPct: number;
    };
    storage: {
      usedPct: number | null;
      freeBytes: number | null;
      requiredFreeBytes: number | null;
      admissionBlocked: boolean;
      reason: string | null;
      checkedAt: string | null;
    } | null;
    execution: {
      activeJobs: number;
      reservedCpuSlots: number;
      capacityCpuSlots: number;
      activeAoaCount: number;
    };
  },
  outcomes?: RemoteOutcomeSampler,
  capabilityDb?: DB,
  fence?: RemoteAdmissionFence,
): Promise<RemoteSolverHeartbeatResult> {
  if (!settings.remoteSolverRegisteredId) return "transient_failure";
  const solverId = settings.remoteSolverRegisteredId;
  const progressiveMetadata = capabilityDb
    ? progressiveWorkerCapabilityMetadata(capabilityDb, performance.now(), solverId) : null;
  // Only for the selected pilot's idle probe. A stale legacy mirror can
  // authorize work locally even after its upstream promise stopped. Never
  // infer a drained worker from the hub inventory or free slots alone.
  const capabilities = progressiveMetadata?.progressiveExecution;
  const pilotProbe = capabilities?.fastFiniteDVersion === 1 || capabilities?.fastRhoTailVersion === 1 || capabilities?.fastRhoTailV2Version === 2 ||
    capabilities?.fastWakeVersion === 1 ||
    capabilities?.fastGasSelectorVersion === 1 || capabilities?.fastGasSelectorV2Version === 2;
  const idlePilot = pilotProbe && configuredDeploymentRole() === "remote-solver" &&
    !settings.remoteSolverTransferPaused && activePromiseCount === 0 &&
    activeAoaCount === 0 && telemetry.execution.reservedCpuSlots === 0 &&
    await db.execute(sql`
      SELECT FROM sweeper_state state JOIN sync_api_settings cfg ON cfg.id=1
      WHERE state.id=1 AND NOT state.enabled AND NOT state.admission_fence_active
        AND cfg.remote_solver_enabled AND NOT cfg.remote_solver_transfer_paused
        AND cfg.remote_solver_registered_id=${solverId}::uuid
        AND NOT EXISTS (${solverCpuReservedJobIdsSql()})
        AND NOT EXISTS (SELECT FROM sim_jobs job WHERE ${workerActivitySql()})
        -- An elapsed mirror can still receive an in-flight lease renewal.
        -- Require closure of every locally active legacy promise.
        AND NOT EXISTS (SELECT FROM sync_sweep_promises p WHERE p.status='active'
          AND p.request_payload->>'remoteSolver'='true'
          AND p.request_payload->>'executionContract' IS DISTINCT FROM 'progressive-cfd-v1')
    `).then(rows => rows.length === 1).catch(() => false);
  const counters = outcomes?.take(settings);
  const requestedAt = performance.now();
  let response: Response;
  try {
    response = await fetch(
      `${syncBase(settings)}/solvers/${settings.remoteSolverRegisteredId}/heartbeat`,
      {
        method: "POST",
        signal: AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
        headers: {
          ...headers(settings),
          ...(fence ? { "x-xfoilfoam-fast-pilot-fence": "3" } : {}),
        },
        body: JSON.stringify({
          status,
          activePromiseCount,
          activeAoaCount,
          cpuCapacity: remoteWorkerCpuCapacity(settings),
          cpuBudget: settings.remoteSolverCpuBudget,
          buildVersion: configuredBuildVersion(),
          ...(counters && {
            solvedCount: counters.solvedCount,
            pushedCount: counters.pushedCount,
          }),
          health: telemetry,
          ...(progressiveMetadata ? { metadata: {
            ...progressiveMetadata,
            ...(pilotProbe ? { fastPilotDrainedAt: idlePilot ? telemetry.sampledAt : null } : {}),
          } } : {}),
        }),
      },
    );
  } catch {
    return "transient_failure";
  }
  if (response.status === 404) return "not_found";
  if (fence && response.ok) {
    const value = response.headers?.get?.("x-xfoilfoam-fast-pilot-fence");
    if (value === "ordinary" || (value && /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(value)))
      fence.observed = { solverId, pilotWindowId: value === "ordinary" ? null : value };
    if (value === "ordinary" && fence.observed && !response.redirected && settings.remoteSolverAuthToken &&
        !settings.remoteSolverTransferPaused && configuredDeploymentRole() === "remote-solver" &&
        capabilities?.fastRhoRolloutVersion === 1 && capabilities.fastRhoRolloutEngineBuild &&
        capabilities.fastRhoTailV2Version === 2 && capabilities.fastGasProjectionVersion === 1 &&
        response.headers.get("x-xfoilfoam-fast-rho-tail-v2-probe") === "2") {
      ordinaryCompactFences.set(fence.observed, {
        solverId, upstream: syncBase(settings), authToken: settings.remoteSolverAuthToken,
        engineBuild: capabilities.fastRhoRolloutEngineBuild, requestedAt,
      });
    }
  }
  if (response.ok && capabilityDb) {
    recordFastWakeProbeRequest(capabilityDb, solverId, response.headers?.get?.("x-xfoilfoam-fast-wake-probe") === "1");
    recordFastFiniteDProbeRequest(capabilityDb, solverId, response.headers?.get?.("x-xfoilfoam-fast-finite-d-probe") === "1");
    recordFastRhoTailProbeRequest(capabilityDb, solverId, response.headers?.get?.("x-xfoilfoam-fast-rho-tail-probe") === "1");
    recordFastRhoTailV2ProbeRequest(capabilityDb, solverId, response.headers?.get?.("x-xfoilfoam-fast-rho-tail-v2-probe") === "2");
    recordFastGasSelectorProbeRequest(capabilityDb, solverId, response.headers?.get?.("x-xfoilfoam-fast-gas-selector-probe") === "1");
    recordFastGasSelectorV2ProbeRequest(capabilityDb, solverId, response.headers?.get?.("x-xfoilfoam-fast-gas-selector-v2-probe") === "2");
  }
  return response.ok ? "ok" : "transient_failure";
}

function percent(used: number, total: number): number {
  if (!Number.isFinite(used) || !Number.isFinite(total) || total <= 0) return 0;
  return (used / total) * 100;
}

async function remoteNodeHealth(
  db: DB,
  activity: Awaited<ReturnType<typeof remoteFleetActivity>>,
  capacityCpuSlots: number,
) {
  const [state] = await db.select().from(sweeperState).limit(1);
  const availableCpus =
    typeof os.availableParallelism === "function"
      ? os.availableParallelism()
      : os.cpus().length;
  const [load1, load5, load15] = os.loadavg();
  const totalBytes = os.totalmem();
  const freeBytes = os.freemem();
  const usedBytes = Math.max(0, totalBytes - freeBytes);
  return {
    schemaVersion: 1 as const,
    sampledAt: new Date().toISOString(),
    cpu: {
      load1,
      load5,
      load15,
      availableCpus: Math.max(1, availableCpus),
      loadPct: percent(load1, Math.max(1, availableCpus)),
    },
    memory: {
      totalBytes,
      freeBytes,
      usedBytes,
      usedPct: percent(usedBytes, totalBytes),
    },
    storage: state
      ? {
          usedPct: state.diskUsedPct,
          freeBytes: state.diskFreeBytes,
          requiredFreeBytes: state.diskRequiredFreeBytes,
          admissionBlocked: state.diskAdmissionBlocked,
          reason: state.diskAdmissionReason,
          checkedAt: state.diskCheckedAt?.toISOString() ?? null,
        }
      : null,
    execution: { ...activity, capacityCpuSlots },
  };
}

async function remoteOutcomeCounters(db: DB, settings: Settings, started: number) {
  return db.transaction(async (tx) => {
    // A queued connection may arrive after the sample has lost its value.
    if (performance.now() - started >= REMOTE_FLEET_HEARTBEAT_INTERVAL_MS)
      throw new Error("Fleet outcome sample missed its interval");
    // Both totals share one read-only snapshot and statement budget. Keep
    // any tighter connection limits and never leave a timeout on the pool.
    await tx.execute(sql`
      SELECT set_config(name, least(nullif(setting::int, 0),
        CASE name WHEN 'lock_timeout' THEN 500 ELSE 15000 END)::text, true)
      FROM pg_settings WHERE name IN ('lock_timeout','statement_timeout')
    `);
    const [row] = await tx.execute(sql`
      SELECT count(*)::integer AS solved,
        (SELECT count(*)::integer FROM ${syncRemoteHubBindingReceipts}) AS pushed
      FROM results result
      JOIN sim_jobs job ON job.id = result.sim_job_id
      WHERE ${remoteJobOwnerSql(settings, "job")}
        AND result.status = 'done'
        AND result.source = 'solved'
    `);
    if (!row) throw new Error("No fleet outcome aggregate");
    return { solvedCount: Number(row.solved), pushedCount: Number(row.pushed) };
  }, { accessMode: "read only" });
}

// The historical join can take seconds even on an idle worker. Defer the
// first read, space later ones from completion and never catch up missed
// samples. Clearing a registration must not reset the load limit.
function createRemoteOutcomeSampler(db: DB) {
  let nextAt: number | undefined;
  let interval = FLEET_OUTCOME_INTERVAL_MS;
  const run = createSingleFlightBackgroundRunner(() => {
    // The timed step records the failure without logging the query or owner.
    interval = Math.min(interval * 2, 4 * FLEET_OUTCOME_INTERVAL_MS);
    nextAt = performance.now() + interval;
  });
  let stopped = false;
  let owner: { key: string } | undefined;
  let ready: {
    started: number;
    counts: Awaited<ReturnType<typeof remoteOutcomeCounters>>;
  } | undefined;
  return {
    clear() {
      owner = undefined;
      ready = undefined;
    },
    take(settings: Settings) {
      if (stopped) return;
      const key = createHash("sha256").update(JSON.stringify([
        configuredDeploymentRole(), settings.instanceId, syncBase(settings),
        settings.remoteSolverRegisteredId, settings.remoteSolverAuthToken,
      ])).digest("hex");
      const prior = ready;
      ready = undefined;
      if (owner?.key !== key) {
        owner = { key };
        return;
      }
      if (prior && performance.now() - prior.started < 2 * REMOTE_FLEET_HEARTBEAT_INTERVAL_MS)
        return prior.counts;
    },
    refresh(settings: Settings) {
      const current = owner;
      if (!current) return;
      const now = performance.now();
      nextAt ??= now + interval;
      if (now < nextAt) return;
      run(async () => {
        const started = performance.now();
        const counts = await measureRemoteReconciliationStep("fleet_outcome_counters",
          () => remoteOutcomeCounters(db, settings, started));
        interval = FLEET_OUTCOME_INTERVAL_MS;
        nextAt = performance.now() + interval;
        if (owner === current) ready = { started, counts };
      });
    },
    stop() {
      stopped = true;
      owner = undefined;
      ready = undefined;
      return run.join();
    },
  };
}
type RemoteOutcomeSampler = ReturnType<typeof createRemoteOutcomeSampler>;

async function reportRemoteSolverFleetHeartbeat(
  db: DB,
  settings: Settings,
  options: { outcomes?: RemoteOutcomeSampler; fence?: RemoteAdmissionFence },
  capabilityDb: DB = db,
): Promise<{
  remoteCap: number;
  reservedCpuSlots: number;
  heartbeatResult: RemoteSolverHeartbeatResult;
}> {
  const activity = await measureRemoteReconciliationStep("fleet_activity",
    () => remoteFleetActivity(db, settings));
  const { activeJobs, activeAoaCount, reservedCpuSlots } = activity;
  const remoteCap = configuredRemoteCpuCap(settings);
  const telemetry = await remoteNodeHealth(db, activity, remoteCap);
  const heartbeatResult = await heartbeat(
    db,
    settings,
    activeJobs ? "solving" : "idle",
    activeJobs,
    activeAoaCount,
    telemetry,
    options.outcomes,
    capabilityDb,
    options.fence,
  );
  return { remoteCap, reservedCpuSlots, heartbeatResult };
}

/**
 * Report remote-fleet liveness outside the main scheduler tick. The report is
 * intentionally database-backed and does not renew promises, call the engine,
 * or run transfer work, so slow CFD/reconciliation cannot make a live node
 * disappear from the hub's Health view.
 */
export async function sendRemoteSolverFleetHeartbeat(
  db: DB,
  capabilityDb: DB = db,
): Promise<void> {
  return sendIndependentHeartbeat(db, capabilityDb);
}

async function sendIndependentHeartbeat(
  db: DB,
  capabilityDb: DB,
  outcomes?: RemoteOutcomeSampler,
): Promise<void> {
  const [settings] = await db
    .select()
    .from(syncApiSettings)
    .where(eq(syncApiSettings.id, 1))
    .limit(1);
  if (
    !settings?.remoteSolverEnabled ||
    !settings.upstreamBaseUrl ||
    !settings.remoteSolverRegisteredId ||
    !settings.remoteSolverAuthToken
  ) {
    outcomes?.clear();
    return;
  }
  assertRemoteSolverHubUrlContract(settings.upstreamBaseUrl);
  assertRemoteSolverNodeEvidenceContract(settings.remoteSolverEnabled);
  const report = await reportRemoteSolverFleetHeartbeat(
    db,
    settings,
    { outcomes },
    capabilityDb,
  );
  if (report.heartbeatResult === "ok") outcomes?.refresh(settings);
  else outcomes?.clear();
  if (report.heartbeatResult === "not_found")
    await clearStaleRemoteSolverRegistration(db, settings);
}

/** Independent single-flight fleet reporter. A held request cannot stack
 * later reports, and every hub request retains REMOTE_POLL_TIMEOUT_MS. */
export function startRemoteSolverFleetHeartbeatTimer(
  db: DB,
  intervalMs: number = REMOTE_FLEET_HEARTBEAT_INTERVAL_MS,
  ordinaryDb?: DB,
): () => void | Promise<void> {
  const outcomes = ordinaryDb && ordinaryDb !== db
    ? createRemoteOutcomeSampler(ordinaryDb) : undefined;
  let inFlight: Promise<void> | undefined;
  const beat = () => {
    if (inFlight) return;
    inFlight = sendIndependentHeartbeat(db, ordinaryDb ?? db, outcomes)
      .catch((error) => {
        outcomes?.clear();
        console.error(
          "[sweeper] remote fleet heartbeat failed:",
          error instanceof Error ? error.message : error,
        );
      })
      .finally(() => {
        inFlight = undefined;
      });
  };
  const timer = setInterval(beat, intervalMs);
  timer.unref?.();
  beat();
  return async () => {
    clearInterval(timer);
    await Promise.all([inFlight, outcomes?.stop()]);
  };
}

function remoteJobOwnerSql(settings: Settings, tableAlias = "job") {
  const alias = sql.raw(tableAlias);
  const upstream = syncBase(settings);
  if (!settings.remoteSolverRegisteredId) {
    return sql`(
      ${alias}.request_payload ->> 'remoteSolver' = 'true'
      AND ${alias}.request_payload ->> 'upstreamBaseUrl' = ${upstream}
    )`;
  }
  return sql`(
    ${alias}.request_payload ->> 'remoteSolver' = 'true'
    AND ${alias}.request_payload ->> 'upstreamBaseUrl' = ${upstream}
    AND (
      (
        ${alias}.request_payload ->> 'syncPromiseId' IS NULL
        AND ${alias}.request_payload ->> 'solverId' = ${settings.remoteSolverRegisteredId}
      )
      OR EXISTS (
        SELECT 1
        FROM sync_sweep_promises remote_owner_promise
        WHERE remote_owner_promise.id::text = ${alias}.request_payload ->> 'syncPromiseId'
          AND remote_owner_promise.source_base_url = ${upstream}
          AND ${remotePromiseOwnerSql(settings, "remote_owner_promise")}
      )
    )
  )`;
}

// The drained recheck covers every local job, including jobs outside the
// current heartbeat registration. Both queries separately honour all CPU holds.
function workerActivitySql() {
  return sql`(job.status='pending' OR ${solverInFlightSql("job")}
    OR (job.status='cancelled' AND job.engine_state IN ('cancelling','cancel_pending')))`;
}

async function remoteFleetActivity(db: DB, settings: Settings) {
  // Reservation owners are disjoint and unique by job. Pending work may be
  // active without consuming CPU, and even terminal work can still hold CPU.
  const [row] = await db.execute(sql`
    WITH reservations AS MATERIALIZED (${solverCpuReservedJobIdsSql()}),
    active_jobs AS MATERIALIZED (
      SELECT job.request_payload, job.total_cases, job.admission_cpu_slots,
        reservations.id IS NOT NULL AS reserved
      FROM sim_jobs job LEFT JOIN reservations ON reservations.id = job.id
      WHERE reservations.id IS NOT NULL OR ${workerActivitySql()}
    )
    SELECT count(*)::integer AS jobs, coalesce(sum(job.total_cases), 0) AS angles,
      coalesce(sum(greatest(job.admission_cpu_slots, 1)) FILTER (WHERE job.reserved), 0)::integer AS slots
    FROM active_jobs job
    WHERE ${remoteJobOwnerSql(settings, "job")}
  `);
  if (!row) throw new Error("No fleet activity aggregate");
  return {
    activeJobs: Number(row.jobs),
    activeAoaCount: Number(row.angles),
    reservedCpuSlots: Number(row.slots),
  };
}

export async function remoteReservedCpuSlots(
  db: DB,
  settings: Settings,
  starting: ReadonlyArray<{ id: string; slots: number }> = [],
): Promise<number> {
  const owned = sql`SELECT job.id, job.admission_cpu_slots FROM reserved_jobs job
    WHERE ${remoteJobOwnerSql(settings, "job")}`;
  // An outstanding start may cross the intent boundary during this read.
  // Charge the greater weight once per id whether or not its intent is visible.
  const weighted = starting.length ? sql`
    SELECT id, max(admission_cpu_slots) AS admission_cpu_slots
    FROM (${owned} UNION ALL VALUES ${sql.join(starting.map(({ id, slots }) =>
      sql`(${id}::uuid, ${slots}::integer)`), sql`, `)}) pending GROUP BY id
  ` : owned;
  const [row] = (await db.execute(sql`
    WITH reserved_jobs AS MATERIALIZED (
      SELECT job.id, job.request_payload, job.admission_cpu_slots FROM sim_jobs job
      WHERE job.id IN (${solverCpuReservedJobIdsSql()})
    )
    SELECT COALESCE(SUM(GREATEST(job.admission_cpu_slots, 1)), 0)::integer AS slots
    FROM (${weighted}) job
  `)) as unknown as Array<{ slots: number }>;
  return Number(row?.slots ?? 0);
}

function configuredRemoteCpuCap(settings: Settings): number {
  const cap = Number(settings.remoteSolverCpuBudget);
  return Number.isInteger(cap) && cap > 0 ? cap : 0;
}

function remoteWorkerCpuCapacity(settings: Settings): number {
  const detected = Number(process.env.AIRFOILFOAM_WORKER_CPU_BUDGET);
  if (Number.isInteger(detected) && detected > 0) return detected;
  return Math.max(1, Number(settings.remoteSolverCpuBudget) || 1);
}

async function remotePromiseWorkState(
  db: DB,
  promiseId: string,
): Promise<RemotePromiseWorkState> {
  const rows = await db
    .select({
      aoaDeg: syncSweepPromisePoints.aoaDeg,
      pointStatus: syncSweepPromisePoints.status,
      resultId: results.id,
      resultStatus: results.status,
      retryState: simResultSubmitRetries.state,
      retryAt: simResultSubmitRetries.nextAttemptAt,
      precalcState: simPrecalcObligations.state,
      precalcAttemptCount: simPrecalcObligations.attemptCount,
      precalcMaxAttempts: simPrecalcObligations.maxAttempts,
      precalcNextSubmitAt: simPrecalcObligations.nextSubmitAt,
    })
    .from(syncSweepPromisePoints)
    .leftJoin(
      results,
      and(
        eq(results.airfoilId, syncSweepPromisePoints.airfoilId),
        eq(
          results.simulationPresetRevisionId,
          syncSweepPromisePoints.simulationPresetRevisionId,
        ),
        eq(results.aoaDeg, syncSweepPromisePoints.aoaDeg),
      ),
    )
    .leftJoin(
      simResultSubmitRetries,
      eq(simResultSubmitRetries.resultId, results.id),
    )
    .leftJoin(
      simPrecalcObligations,
      and(
        eq(simPrecalcObligations.airfoilId, syncSweepPromisePoints.airfoilId),
        eq(
          simPrecalcObligations.revisionId,
          syncSweepPromisePoints.simulationPresetRevisionId,
        ),
        eq(simPrecalcObligations.aoaDeg, syncSweepPromisePoints.aoaDeg),
      ),
    )
    .where(eq(syncSweepPromisePoints.promiseId, promiseId));

  const now = Date.now();
  const activeRows = rows.filter((row) => row.pointStatus === "active");
  const dueAoas: number[] = [];
  let waitingUntil: Date | null = null;
  let busy = false;
  let completed = false;
  let terminal = false;
  let terminalLocalEvidence = false;
  for (const row of activeRows) {
    // A physical preliminary obligation is the scheduling authority for this
    // natural cell. Never downgrade it back into a mirrored wave-1 RANS shell;
    // the FAST lane either submits it now or keeps the promise waiting.
    if (row.precalcState === "pending") {
      if (
        row.precalcAttemptCount != null &&
        row.precalcMaxAttempts != null &&
        row.precalcAttemptCount >= row.precalcMaxAttempts
      ) {
        terminal = true;
        continue;
      }
      if (row.precalcNextSubmitAt && row.precalcNextSubmitAt.getTime() > now) {
        if (
          !waitingUntil ||
          row.precalcNextSubmitAt.getTime() < waitingUntil.getTime()
        )
          waitingUntil = row.precalcNextSubmitAt;
      } else {
        busy = true;
      }
      continue;
    }
    if (row.precalcState === "running") {
      busy = true;
      continue;
    }
    if (row.precalcState === "blocked") {
      terminal = true;
      continue;
    }
    // Cancellation is terminal ownership, not permission to recreate a RANS
    // shell. claimAoas deliberately rejects every cell that has any PRECALC
    // obligation, so falling through here made one unclaimable job row per
    // scheduler tick until PostgreSQL itself became the storage leak.
    if (row.precalcState === "cancelled") {
      terminal = true;
      continue;
    }
    if (row.precalcState === "satisfied") {
      completed = true;
      continue;
    }
    if (!row.resultId) {
      dueAoas.push(Number(row.aoaDeg));
      continue;
    }
    if (["pending", "stale"].includes(row.resultStatus ?? "")) {
      if (row.retryState === "blocked") {
        terminal = true;
        continue;
      }
      if (
        row.retryState === "retry_wait" &&
        row.retryAt &&
        row.retryAt.getTime() > now
      ) {
        if (!waitingUntil || row.retryAt < waitingUntil)
          waitingUntil = row.retryAt;
        continue;
      }
      dueAoas.push(Number(row.aoaDeg));
      continue;
    }
    if (["queued", "running"].includes(row.resultStatus ?? "")) {
      busy = true;
      continue;
    }
    if (row.resultStatus === "done") {
      completed = true;
      continue;
    }
    if (
      row.resultId &&
      ["failed", "cancelled"].includes(row.resultStatus ?? "")
    ) {
      terminalLocalEvidence = true;
    }
    terminal = true;
  }
  return {
    dueAoas: [...new Set(dueAoas)].sort((a, b) => a - b),
    requestedAoas: [...new Set(rows.map((row) => Number(row.aoaDeg)))].sort(
      (a, b) => a - b,
    ),
    waitingUntil,
    busy,
    completed,
    terminal,
    terminalLocalEvidence,
    activePointCount: activeRows.length,
  };
}

async function expireMirroredRemotePromises(
  db: DB,
  settings: Settings,
): Promise<void> {
  await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    const expired = await tx
      .update(syncSweepPromises)
      .set({
        status: "expired",
        expiredAt: new Date(),
        updatedAt: new Date(),
      })
      .where(
        and(
          eq(syncSweepPromises.status, "active"),
          eq(syncSweepPromises.sourceBaseUrl, syncBase(settings)),
          sql`${syncSweepPromises.expiresAt} <= now()`,
          sql`${syncSweepPromises.requestPayload} ->> 'remoteSolver' = 'true'`,
          remotePromiseOwnerSql(settings),
        ),
      )
      .returning({ id: syncSweepPromises.id });
    if (!expired.length) return;
    await tx
      .update(syncSweepPromisePoints)
      .set({ status: "expired", updatedAt: new Date() })
      .where(
        and(
          inArray(
            syncSweepPromisePoints.promiseId,
            expired.map((row) => row.id),
          ),
          eq(syncSweepPromisePoints.status, "active"),
        ),
      );
  });
}

async function mirroredRemotePromiseIds(
  db: DB,
  settings: Settings,
): Promise<string[]> {
  const rows = await db
    .select({ id: syncSweepPromises.id })
    .from(syncSweepPromises)
    .where(
      and(
        eq(syncSweepPromises.status, "active"),
        eq(syncSweepPromises.sourceBaseUrl, syncBase(settings)),
        sql`${syncSweepPromises.expiresAt} > now()`,
        sql`${syncSweepPromises.requestPayload} ->> 'remoteSolver' = 'true'`,
        legacyPromiseDestinationSql(),
        remotePromiseOwnerSql(settings),
      ),
    )
    .orderBy(syncSweepPromises.createdAt, syncSweepPromises.id);
  return rows.map((row) => row.id);
}

async function cancelAuthoritativelyExpiredPromise(
  db: DB,
  engine: EngineClient,
  promiseId: string,
  reason: string,
): Promise<void> {
  const jobs = await db
    .select()
    .from(simJobs)
    .where(
      and(
        sql`${simJobs.requestPayload} ->> 'syncPromiseId' = ${promiseId}`,
        inArray(simJobs.status, [
          "pending",
          "submitted",
          "running",
          "ingesting",
        ]),
      ),
    );
  for (const job of jobs) {
    let engineState: "cancelled" | "cancel_pending" = "cancelled";
    let error = reason;
    if (Object.hasOwn(job.requestPayload ?? {}, "remoteProgressiveExecution")) {
      if (await settleProgressiveWorkerFinalReport(db, job.id)) continue;
      engineState = "cancel_pending";
      await db
        .update(simJobs)
        .set({ status: "cancelled", engineState, error })
        .where(eq(simJobs.id, job.id));
      try {
        const observed = await observeProgressiveRemoteJob(db, engine, job.id, {
          stop: true,
        });
        if (observed.stopped) engineState = "cancelled";
      } catch (cancelError) {
        error = `${reason}; exact execution stop remains unproved: ${cancelError instanceof Error ? cancelError.message : String(cancelError)}`;
      }
      await db
        .update(simJobs)
        .set({ engineState, error })
        .where(eq(simJobs.id, job.id));
      continue;
    }
    if (job.engineJobId && job.status !== "pending") {
      try {
        await engine.cancelJob(job.engineJobId);
      } catch (cancelError) {
        engineState = "cancel_pending";
        error = `${reason}; engine cancellation pending: ${
          cancelError instanceof Error
            ? cancelError.message
            : String(cancelError)
        }`;
      }
    }
    await db
      .update(simJobs)
      .set({
        status: "cancelled",
        engineState,
        error,
        finishedAt: new Date(),
      })
      .where(eq(simJobs.id, job.id));
  }
  await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    await tx
      .update(syncSweepPromises)
      .set({
        status: "cancelled",
        cancelledAt: new Date(),
        responsePayload: { authoritativeLeaseLoss: true, error: reason },
        updatedAt: new Date(),
      })
      .where(eq(syncSweepPromises.id, promiseId));
    await tx
      .update(syncSweepPromisePoints)
      .set({ status: "cancelled", updatedAt: new Date() })
      .where(eq(syncSweepPromisePoints.promiseId, promiseId));
    await tx
      .update(syncRemoteResultDeliveries)
      .set({
        state: "superseded",
        claimToken: null,
        claimedAt: null,
        claimExpiresAt: null,
        lastError: reason,
        updatedAt: new Date(),
      })
      .where(
        and(
          eq(syncRemoteResultDeliveries.promiseId, promiseId),
          inArray(syncRemoteResultDeliveries.state, [
            "pending",
            "pushing",
            "retry_wait",
            "blocked",
          ]),
        ),
      );
  });
}

class RemotePromiseTransferLeaseError extends Error {
  constructor(
    message: string,
    readonly authoritative: boolean,
  ) {
    super(message);
    this.name = "RemotePromiseTransferLeaseError";
  }
}

async function renewExactRemotePromiseTransferLease(
  db: DB,
  engine: EngineClient,
  settings: Settings,
  promiseId: string,
): Promise<void> {
  let response: Response;
  try {
    response = await fetch(
      `${syncBase(settings)}/sweeps/${promiseId}/heartbeat`,
      {
        method: "POST",
        signal: AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
        headers: headers(settings),
        body: JSON.stringify({ ttlHours: REMOTE_PROMISE_TTL_HOURS }),
      },
    );
  } catch (error) {
    throw new RemotePromiseTransferLeaseError(
      `remote promise ${promiseId} transfer lease renewal failed transiently: ${
        error instanceof Error ? error.message : String(error)
      }`,
      false,
    );
  }
  if (response.status === 404 || response.status === 409) {
    const reason = `up-tier authoritatively rejected promise ${promiseId} transfer lease renewal (${response.status})`;
    await cancelAuthoritativelyExpiredPromise(db, engine, promiseId, reason);
    throw new RemotePromiseTransferLeaseError(reason, true);
  }
  if (!response.ok) {
    throw new RemotePromiseTransferLeaseError(
      `remote promise ${promiseId} transfer lease renewal failed transiently (${response.status})`,
      false,
    );
  }
  const payload = (await response.json().catch(() => null)) as {
    expiresAt?: unknown;
  } | null;
  const expiresAt =
    typeof payload?.expiresAt === "string" ? new Date(payload.expiresAt) : null;
  if (
    !expiresAt ||
    !Number.isFinite(expiresAt.getTime()) ||
    expiresAt <= new Date()
  ) {
    throw new RemotePromiseTransferLeaseError(
      `remote promise ${promiseId} transfer lease renewal omitted a live expiry`,
      false,
    );
  }
  const updated = await db
    .update(syncSweepPromises)
    .set({ expiresAt, lastHeartbeatAt: new Date(), updatedAt: new Date() })
    .where(
      and(
        eq(syncSweepPromises.id, promiseId),
        eq(syncSweepPromises.status, "active"),
      ),
    )
    .returning({ id: syncSweepPromises.id });
  if (updated.length !== 1) {
    throw new RemotePromiseTransferLeaseError(
      `local ownership of remote promise ${promiseId} ended during transfer lease renewal`,
      true,
    );
  }
}

interface RemotePromiseTransferLease {
  signal: AbortSignal;
  throwIfFailed: () => void;
  stop: () => Promise<Error | null>;
}

interface RemoteReclaimClaimLease {
  signal: AbortSignal;
  throwIfFailed: () => void;
  stop: () => Promise<Error | null>;
}

/** Renew the exact claim token independently of archive byte progress. A
 * preflight may legitimately stream for hours; the 10-minute claim therefore
 * cannot be a one-shot expiry that another sweeper can steal mid-read. */
export function startRemoteReclaimClaimLease(
  db: DB,
  claim: { id: string; token: string },
): RemoteReclaimClaimLease {
  const controller = new AbortController();
  let stopped = false;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let inFlight: Promise<void> | null = null;
  let failure: Error | null = null;
  const renew = async () => {
    const updated = await db
      .update(syncRemoteHubBindingReceipts)
      .set({
        reclaimClaimExpiresAt: new Date(Date.now() + REMOTE_RECLAIM_CLAIM_MS),
        updatedAt: new Date(),
      })
      .where(
        and(
          eq(syncRemoteHubBindingReceipts.id, claim.id),
          eq(syncRemoteHubBindingReceipts.reclaimState, "claiming"),
          eq(syncRemoteHubBindingReceipts.reclaimClaimToken, claim.token),
        ),
      )
      .returning({ id: syncRemoteHubBindingReceipts.id });
    if (updated.length !== 1)
      throw new Error(
        "brokered evidence reclaim claim expired or changed during preflight",
      );
  };
  const schedule = () => {
    if (stopped || failure) return;
    timer = setTimeout(() => {
      inFlight = renew()
        .catch((error) => {
          failure = error instanceof Error ? error : new Error(String(error));
          if (!controller.signal.aborted) controller.abort(failure);
        })
        .finally(() => {
          inFlight = null;
          schedule();
        });
    }, REMOTE_RECLAIM_CLAIM_RENEW_INTERVAL_MS);
    timer.unref?.();
  };
  schedule();
  return {
    signal: controller.signal,
    throwIfFailed: () => {
      if (failure) throw failure;
    },
    stop: async () => {
      stopped = true;
      if (timer) clearTimeout(timer);
      await inFlight;
      return failure;
    },
  };
}

/** Keep a potentially multi-hour GCS or multipart transfer claimed. Normal
 * deliveries also renew the exact active upstream promise. An exact maintenance
 * replay for a locally fulfilled promise renews only the delivery claim: it has
 * no new solver-work lease to extend, and the hub revalidates its immutable
 * result/attempt identity before accepting the upgraded archive. */
export async function startRemotePromiseTransferLease(
  db: DB,
  engine: EngineClient,
  settings: Settings,
  promiseId: string,
  onRenew: () => Promise<void>,
  opts: { renewUpstreamPromise?: boolean } = {},
): Promise<RemotePromiseTransferLease> {
  const controller = new AbortController();
  let stopped = false;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let inFlight: Promise<void> | null = null;
  let failure: Error | null = null;
  const renew = async () => {
    if (opts.renewUpstreamPromise !== false) {
      await renewExactRemotePromiseTransferLease(
        db,
        engine,
        settings,
        promiseId,
      );
    }
    await onRenew();
  };
  const schedule = () => {
    if (stopped || failure) return;
    timer = setTimeout(() => {
      inFlight = renew()
        .catch((error) => {
          failure = error instanceof Error ? error : new Error(String(error));
          if (!controller.signal.aborted) controller.abort(failure);
        })
        .finally(() => {
          inFlight = null;
          schedule();
        });
    }, REMOTE_TRANSFER_PROMISE_RENEW_INTERVAL_MS);
    timer.unref?.();
  };
  await renew();
  schedule();
  return {
    signal: controller.signal,
    throwIfFailed: () => {
      if (failure) throw failure;
    },
    stop: async () => {
      stopped = true;
      if (timer) clearTimeout(timer);
      await inFlight;
      return failure;
    },
  };
}

async function renewMirroredPromiseLeases(
  db: DB,
  engine: EngineClient,
  settings: Settings,
): Promise<void> {
  const intervalMs = Math.max(
    5_000,
    settings.remoteSolverHeartbeatIntervalSeconds * 1_000,
  );
  const retries = promiseRenewalRetries(
    db,
    syncBase(settings),
    settings.remoteSolverRegisteredId,
  );
  const coolingDown = retries.deferredIds();
  const rows = await db
    .select({
      id: syncSweepPromises.id,
      expiresAt: syncSweepPromises.expiresAt,
      lastHeartbeatAt: syncSweepPromises.lastHeartbeatAt,
    })
    .from(syncSweepPromises)
    .where(
      and(
        eq(syncSweepPromises.status, "active"),
        eq(syncSweepPromises.sourceBaseUrl, syncBase(settings)),
        sql`${syncSweepPromises.requestPayload} ->> 'remoteSolver' = 'true'`,
        remotePromiseOwnerSql(settings),
        coolingDown.length
          ? notInArray(syncSweepPromises.id, coolingDown)
          : undefined,
        sql`(
          ${syncSweepPromises.lastHeartbeatAt} IS NULL
          OR ${syncSweepPromises.lastHeartbeatAt} <= now() - (${intervalMs}::double precision * interval '1 millisecond')
          OR ${syncSweepPromises.expiresAt} <= now() + (${intervalMs * 2}::double precision * interval '1 millisecond')
        )`,
        sql`(
          NOT EXISTS (
            SELECT 1 FROM sim_jobs assigned_job
            WHERE assigned_job.request_payload->>'syncPromiseId' = ${syncSweepPromises.id}::text
              AND assigned_job.request_payload ? 'remoteProgressiveExecution'
          )
          OR EXISTS (
            SELECT 1 FROM sim_jobs live_job
            WHERE live_job.request_payload->>'syncPromiseId' = ${syncSweepPromises.id}::text
              AND live_job.request_payload ? 'remoteProgressiveExecution'
              AND (
                live_job.status IN ('pending', 'submitted', 'running')
                OR (live_job.status = 'ingesting' AND live_job.engine_state NOT IN ('completed', 'failed', 'cancelled'))
              )
          )
        )`,
      ),
    )
    .orderBy(syncSweepPromises.expiresAt, syncSweepPromises.id)
    .limit(100);
  const started = performance.now();
  const concurrency = remotePromiseRenewalConcurrency();
  let renewed = 0;
  let rejected = 0;
  let retryable = 0;
  const renewal = await renewIndependentPromises(
    rows,
    concurrency,
    AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
    async (promise) => {
      let response: Response;
      try {
        response = await fetch(
          `${syncBase(settings)}/sweeps/${promise.id}/heartbeat`,
          {
            method: "POST",
            signal: AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
            headers: headers(settings),
            body: JSON.stringify({ ttlHours: REMOTE_PROMISE_TTL_HOURS }),
          },
        );
      } catch (error) {
        if (
          !(
            error instanceof TypeError ||
            (error instanceof Error && error.name === "TimeoutError")
          )
        )
          throw error;
        retries.defer(promise.id);
        retryable++;
        return;
      }
      const busyDelay = await registeredArchiveAdmissionDelay(response);
      if (
        busyDelay !== null ||
        [408, 429, 502, 504].includes(response.status)
      ) {
        // A refused transport attempt conveys no new lease or start authority.
        retries.defer(promise.id, busyDelay ?? undefined);
        await response.body?.cancel();
        retryable++;
        return;
      }
      if (response.status === 404 || response.status === 409) {
        await cancelAuthoritativelyExpiredPromise(
          db,
          engine,
          promise.id,
          `up-tier rejected promise lease renewal (${response.status})`,
        );
        rejected++;
        retries.settled(promise.id);
        return;
      }
      if (!response.ok) {
        throw new Error(
          `remote promise ${promise.id} heartbeat failed (${response.status})`,
        );
      }
      const payload = (await response.json().catch(() => null)) as {
        expiresAt?: unknown;
      } | null;
      const expiresAt =
        typeof payload?.expiresAt === "string"
          ? new Date(payload.expiresAt)
          : null;
      if (!expiresAt || !Number.isFinite(expiresAt.getTime())) {
        throw new Error(
          `remote promise ${promise.id} heartbeat omitted a valid expiry`,
        );
      }
      const changed = await db
        .update(syncSweepPromises)
        .set({ expiresAt, lastHeartbeatAt: new Date(), updatedAt: new Date() })
        .where(
          and(
            eq(syncSweepPromises.id, promise.id),
            eq(syncSweepPromises.sourceBaseUrl, syncBase(settings)),
            remotePromiseOwnerSql(settings),
            eq(syncSweepPromises.status, "active"),
          ),
        )
        .returning({ id: syncSweepPromises.id });
      renewed += changed.length;
      retries.settled(promise.id);
    },
  );
  if (rows.length || coolingDown.length)
    console.log(
      JSON.stringify({
        component: "remote-promise-renewal",
        selected: rows.length,
        ...renewal,
        renewed,
        rejected,
        retryable,
        coolingDown: coolingDown.length,
        concurrency,
        durationMs: performance.now() - started,
        checkedAt: new Date().toISOString(),
      }),
    );
}

async function cancelMirroredRemotePromise(
  db: DB,
  settings: Settings,
  promiseId: string,
  error: string,
  disposition: RemotePromiseCancellationDisposition,
): Promise<void> {
  // Stop local ownership first, then durably enqueue the upstream release.
  // A failed HTTP attempt remains retryable in the outbox; the local heartbeat
  // loop must never keep an AoA leased after deterministic terminal rejection.
  const queued = await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    const cancelled = await tx
      .update(syncSweepPromises)
      .set({
        status: "cancelled",
        cancelledAt: new Date(),
        responsePayload: {
          submitBlocked: true,
          error,
          remoteCancellation: { disposition, reason: error },
        },
        updatedAt: new Date(),
      })
      .where(
        and(
          eq(syncSweepPromises.id, promiseId),
          inArray(syncSweepPromises.status, ["active", "expired"]),
          disposition === "operator_release"
            ? undefined
            : legacyPromiseDestinationSql(),
        ),
      )
      .returning({ id: syncSweepPromises.id });
    if (!cancelled.length) {
      const [existing] = await tx
        .select({ promiseId: syncRemotePromiseCancellations.promiseId })
        .from(syncRemotePromiseCancellations)
        .where(eq(syncRemotePromiseCancellations.promiseId, promiseId))
        .limit(1);
      return Boolean(existing);
    }
    await tx
      .update(syncSweepPromisePoints)
      .set({ status: "cancelled", updatedAt: new Date() })
      .where(
        and(
          eq(syncSweepPromisePoints.promiseId, promiseId),
          eq(syncSweepPromisePoints.status, "active"),
        ),
      );
    await tx
      .insert(syncRemotePromiseCancellations)
      .values({ promiseId, state: "pending", nextAttemptAt: sql`now()` })
      .onConflictDoNothing({
        target: syncRemotePromiseCancellations.promiseId,
      });
    await tx
      .update(syncRemoteResultDeliveries)
      .set({
        state: "superseded",
        claimToken: null,
        claimedAt: null,
        claimExpiresAt: null,
        lastError: error,
        updatedAt: new Date(),
      })
      .where(
        and(
          eq(syncRemoteResultDeliveries.promiseId, promiseId),
          inArray(syncRemoteResultDeliveries.state, [
            "pending",
            "pushing",
            "retry_wait",
            "blocked",
          ]),
        ),
      );
    const terminalJobs = await tx
      .select({ id: simJobs.id })
      .from(simJobs)
      .where(
        and(
          inArray(simJobs.status, ["done", "failed", "cancelled"]),
          sql`${simJobs.requestPayload} ->> 'syncPromiseId' = ${promiseId}`,
          sql`${simJobs.requestPayload} ->> 'remoteSolver' = 'true'`,
          sql`NOT EXISTS (
            SELECT 1
            FROM sync_remote_result_deliveries terminal_delivery
            WHERE terminal_delivery.promise_id = ${promiseId}::uuid
              AND terminal_delivery.sim_job_id = ${simJobs.id}
              AND terminal_delivery.result_id IS NULL
          )`,
        ),
      );
    for (const job of terminalJobs) {
      await markRemoteJobDeliveryTerminal(
        tx,
        promiseId,
        job.id,
        "superseded",
        error,
      );
    }
    return true;
  });
  if (queued && settings.remoteSolverAuthToken) {
    await processPendingPromiseCancellations(db, settings, promiseId);
  }
}

async function releaseSourceUnavailableRemotePromises(
  db: DB,
  settings: Settings,
): Promise<number> {
  const candidates = (await db.execute(sql`
    SELECT promise.id
    FROM sync_sweep_promises promise
    WHERE promise.status IN ('active', 'expired')
      AND promise.request_payload ->> 'remoteSolver' = 'true'
      AND promise.source_base_url = ${syncBase(settings)}
      AND ${remotePromiseOwnerSql(settings, "promise")}
      AND ${legacyPromiseDestinationSql("promise")}
      AND NOT EXISTS (
        SELECT 1
        FROM sim_jobs live_job
        WHERE COALESCE(live_job.request_payload, '{}'::jsonb)
                ->> 'syncPromiseId' = promise.id::text
          AND live_job.status IN ('pending', 'submitted', 'running', 'ingesting')
      )
      AND EXISTS (
        SELECT 1
        FROM sync_remote_result_deliveries unavailable_delivery
        WHERE unavailable_delivery.promise_id = promise.id
          AND unavailable_delivery.result_id IS NOT NULL
          AND unavailable_delivery.state = 'retry_wait'
          AND unavailable_delivery.last_error LIKE
              ${REMOTE_REQUIRED_SOURCE_UNAVAILABLE_PREFIX + "%"}
      )
      AND NOT EXISTS (
        SELECT 1
        FROM sim_jobs result_job
        JOIN results accepted_result
          ON accepted_result.sim_job_id = result_job.id
        JOIN result_attempts accepted_attempt
          ON accepted_attempt.id = accepted_result.current_result_attempt_id
         AND accepted_attempt.result_id = accepted_result.id
        JOIN result_classifications accepted_classification
          ON accepted_classification.result_attempt_id = accepted_attempt.id
         AND accepted_classification.state = 'accepted'
        WHERE COALESCE(result_job.request_payload, '{}'::jsonb)
                ->> 'syncPromiseId' = promise.id::text
          AND NOT EXISTS (
            SELECT 1
            FROM sync_remote_result_deliveries accounted_delivery
            WHERE accounted_delivery.promise_id = promise.id
              AND accounted_delivery.result_id = accepted_result.id
              AND accounted_delivery.generation_key = accepted_attempt.id::text
              AND (
                accounted_delivery.state IN ('delivered', 'superseded')
                OR (
                  accounted_delivery.state = 'retry_wait'
                  AND accounted_delivery.last_error LIKE
                      ${REMOTE_REQUIRED_SOURCE_UNAVAILABLE_PREFIX + "%"}
                )
              )
          )
      )
    ORDER BY promise."createdAt", promise.id
    LIMIT 25
  `)) as unknown as Array<{ id: string }>;
  const reason =
    "local exact delivery source is unavailable; unfulfilled points released for a fresh solve";
  for (const candidate of candidates) {
    await cancelMirroredRemotePromise(
      db,
      settings,
      candidate.id,
      reason,
      "terminal_local_state",
    );
  }
  return candidates.length;
}

async function cancelMirroredPromisesForDisabledSolver(
  db: DB,
  engine: EngineClient,
  settings: Settings,
): Promise<void> {
  const promises = await db
    .select({ id: syncSweepPromises.id })
    .from(syncSweepPromises)
    .where(
      and(
        inArray(syncSweepPromises.status, ["active", "expired"]),
        sql`${syncSweepPromises.requestPayload} ->> 'remoteSolver' = 'true'`,
        remotePromiseOwnerSql(settings),
      ),
    )
    .orderBy(syncSweepPromises.createdAt, syncSweepPromises.id);
  for (const promise of promises) {
    const reason = "remote solver disabled before the mirrored promise settled";
    await cancelMirroredRemotePromise(
      db,
      settings,
      promise.id,
      reason,
      "operator_release",
    );
    await cancelAuthoritativelyExpiredPromise(db, engine, promise.id, reason);
  }
}

async function processPendingPromiseCancellations(
  db: DB,
  settings: Settings,
  onlyPromiseId?: string,
): Promise<void> {
  const rows = await db
    .select({
      promiseId: syncRemotePromiseCancellations.promiseId,
      state: syncRemotePromiseCancellations.state,
      attemptCount: syncRemotePromiseCancellations.attemptCount,
      sourceBaseUrl: syncSweepPromises.sourceBaseUrl,
      responsePayload: syncSweepPromises.responsePayload,
    })
    .from(syncRemotePromiseCancellations)
    .innerJoin(
      syncSweepPromises,
      eq(syncSweepPromises.id, syncRemotePromiseCancellations.promiseId),
    )
    .where(
      and(
        inArray(syncRemotePromiseCancellations.state, [
          "pending",
          "retry_wait",
        ]),
        sql`${syncRemotePromiseCancellations.nextAttemptAt} <= now()`,
        onlyPromiseId
          ? eq(syncRemotePromiseCancellations.promiseId, onlyPromiseId)
          : undefined,
        remotePromiseOwnerSql(settings),
      ),
    )
    .orderBy(
      syncRemotePromiseCancellations.nextAttemptAt,
      syncRemotePromiseCancellations.promiseId,
    )
    .limit(100);
  for (const row of rows) {
    let response: Response | null = null;
    let failure: string | null = null;
    try {
      const hubBaseUrl = syncBase(settings);
      if (!row.sourceBaseUrl) {
        throw new Error(
          `remote promise ${row.promiseId} has no stored authority endpoint`,
        );
      }
      if (row.sourceBaseUrl !== hubBaseUrl) {
        throw new Error(
          `remote promise ${row.promiseId} cancellation authority no longer matches the configured hub`,
        );
      }
      response = await fetch(`${hubBaseUrl}/sweeps/${row.promiseId}/cancel`, {
        method: "POST",
        signal: AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
        headers: headers(settings),
        body: JSON.stringify(
          remotePromiseCancellationFromPayload(row.responsePayload),
        ),
      });
      if (!response.ok && response.status !== 404) {
        failure = `remote promise cancellation failed (${response.status})`;
      }
    } catch (error) {
      failure = error instanceof Error ? error.message : String(error);
    }
    if (!failure && response) {
      await db
        .update(syncRemotePromiseCancellations)
        .set({
          state: "delivered",
          attemptCount: row.attemptCount + 1,
          lastHttpStatus: response.status,
          lastError: null,
          deliveredAt: new Date(),
          updatedAt: new Date(),
        })
        .where(
          and(
            eq(syncRemotePromiseCancellations.promiseId, row.promiseId),
            inArray(syncRemotePromiseCancellations.state, [
              "pending",
              "retry_wait",
            ]),
          ),
        );
      continue;
    }
    const delayMs = Math.min(
      15 * 60_000,
      30_000 * 2 ** Math.min(5, row.attemptCount),
    );
    await db
      .update(syncRemotePromiseCancellations)
      .set({
        state: "retry_wait",
        attemptCount: row.attemptCount + 1,
        nextAttemptAt: sql`now() + (${delayMs}::bigint * interval '1 millisecond')`,
        lastHttpStatus: response?.status ?? null,
        lastError: failure,
        updatedAt: new Date(),
      })
      .where(
        and(
          eq(syncRemotePromiseCancellations.promiseId, row.promiseId),
          inArray(syncRemotePromiseCancellations.state, [
            "pending",
            "retry_wait",
          ]),
        ),
      );
  }
}

async function composeRemotePromiseJob(
  db: DB,
  settings: Settings,
  promiseId: string,
  meshRecoveryVersion: number,
): Promise<
  | {
      kind: "composed";
      jobId: string;
      request: Parameters<EngineClient["submitPolar"]>[0];
    }
  | { kind: "busy"; state: RemotePromiseWorkState }
  | { kind: "waiting"; state: RemotePromiseWorkState }
  | { kind: "terminal"; state: RemotePromiseWorkState }
  | { kind: "stopped" }
> {
  const [promise] = await db
    .select()
    .from(syncSweepPromises)
    .where(eq(syncSweepPromises.id, promiseId))
    .limit(1);
  if (
    !promise ||
    promise.requestPayload?.executionContract === "progressive-cfd-v1" ||
    promise.status !== "active" ||
    promise.expiresAt.getTime() <= Date.now() ||
    promise.sourceBaseUrl !== syncBase(settings) ||
    !remotePromiseOwnedBySettings(settings, promise) ||
    (promise.requestPayload as { remoteSolver?: boolean } | null)
      ?.remoteSolver !== true
  )
    return { kind: "stopped" };

  const [airfoil] = await db
    .select()
    .from(airfoils)
    .where(eq(airfoils.id, promise.airfoilId))
    .limit(1);
  const [revision] = await db
    .select()
    .from(simulationPresetRevisions)
    .where(eq(simulationPresetRevisions.id, promise.simulationPresetRevisionId))
    .limit(1);
  if (!airfoil || !revision) return { kind: "stopped" };
  const setup = revision.snapshot as unknown as SimulationSetupSnapshot;
  const executionPool = await requireExecutionPoolForSetup(db, setup);
  const bcId = setup.preset.legacyBoundaryConditionId;
  if (!bcId)
    throw new Error(
      `remote promise ${promiseId} has no local compatibility boundary condition`,
    );

  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    const locked = (await tx.execute(sql`
      SELECT remote_promise.id
      FROM sync_sweep_promises remote_promise
      WHERE remote_promise.id = ${promiseId}
        AND remote_promise.status = 'active'
        AND remote_promise."expiresAt" > now()
        AND remote_promise.source_base_url = ${syncBase(settings)}
        AND remote_promise.request_payload ->> 'remoteSolver' = 'true'
        AND ${remotePromiseOwnerSql(settings, "remote_promise")}
        AND ${legacyPromiseDestinationSql("remote_promise")}
      FOR UPDATE OF remote_promise
    `)) as unknown as Array<{ id: string }>;
    if (!locked[0]) return { kind: "stopped" as const };

    const activeJobs = (await tx.execute(sql`
      SELECT job.id
      FROM sim_jobs job
      WHERE job.request_payload ->> 'syncPromiseId' = ${promiseId}
        AND (
          ${solverCpuReservationSql("job")}
          OR
          job.status IN ('pending', 'submitted', 'running', 'ingesting')
          OR (
            job.status = 'cancelled'
            AND job.engine_state IN ('cancelling', 'cancel_pending')
          )
        )
      LIMIT 1
    `)) as unknown as Array<{ id: string }>;
    if (activeJobs[0]) {
      return {
        kind: "busy" as const,
        state: await remotePromiseWorkState(tx, promiseId),
      };
    }

    const state = await remotePromiseWorkState(tx, promiseId);
    if (!state.dueAoas.length) {
      const kind = state.waitingUntil
        ? "waiting"
        : state.busy || state.completed
          ? "busy"
          : "terminal";
      return { kind, state } as const;
    }

    const { request, speed } = buildPolarRequest({
      airfoil,
      setup,
      aoaList: state.dueAoas,
      wave: 1,
      ransFailurePolicy:
        state.requestedAoas.length > 1 ? "abort_for_precalc" : "continue",
    });
    request.expected_execution_pool = executionPool.routingKey;
    request.expected_mesh_recovery_version = meshRecoveryVersion;
    const remoteCpuCap = configuredRemoteCpuCap(settings);
    request.resources = {
      ...(request.resources ?? {}),
      // Seed auto concurrency with the node cap so the durable reservation can
      // mirror the engine's real cases × processes resolution below.
      cpu_budget: remoteCpuCap,
    };
    const naturalCpuSlots = admissionCpuSlotsForRequest(request);
    const availableCpuSlots = Math.max(
      0,
      remoteCpuCap - (await remoteReservedCpuSlots(tx, settings)),
    );
    if (availableCpuSlots === 0) return { kind: "busy" as const, state };
    const admissionCpuSlots = pinAdmissionCpuSlotsForRequest(
      request,
      Math.min(naturalCpuSlots, availableCpuSlots),
    );
    if (admissionCpuSlots === 0) return { kind: "busy" as const, state };
    // This is both the engine's per-job ceiling and the persisted admission
    // reservation. Explicit concurrency prevents the engine's auto policy
    // from serializing admitted work merely because other jobs are queued.
    const payload = {
      remoteSolver: true,
      syncPromiseId: promiseId,
      upstreamBaseUrl: syncBase(settings),
      speedMap: [
        {
          speed,
          bcId,
          presetRevisionId: revision.id,
          mach: setup.flowState.mach,
        },
      ],
      aoas: state.dueAoas,
      ransRetryScope: retryScopeForRequestedPolar(state.requestedAoas),
      meshRecoveryVersion,
      resources: request.resources,
      setupSnapshot: setup,
      ...(configuredDeploymentRole() === "remote-solver" ? { engineRequest: request } : {}),
    };
    const [job] = await tx
      .insert(simJobs)
      .values({
        airfoilId: airfoil.id,
        bcIds: [bcId],
        simulationPresetRevisionId: revision.id,
        solverImplementationId: solverImplementationIdForSetup(setup),
        solverExecutionPoolId: executionPool.id,
        methodKey: "openfoam.rans",
        referenceChordM: setup.referenceGeometry.referenceLengthM,
        wave: 1,
        jobKind: state.dueAoas.length <= 3 ? "targeted" : "sweep",
        status: "pending",
        admissionCpuSlots,
        totalCases: state.dueAoas.length,
        requestPayload: payload,
      })
      .returning({ id: simJobs.id });
    const claimed = await claimAoas(
      tx,
      airfoil.id,
      bcId,
      revision.id,
      state.dueAoas,
      job.id,
    );
    if (!claimed.length) {
      await tx
        .update(simJobs)
        .set({
          status: "cancelled",
          engineState: "cancelled",
          error: "remote promise had no locally claimable AoAs",
          finishedAt: new Date(),
        })
        .where(eq(simJobs.id, job.id));
      return { kind: "busy" as const, state };
    }
    request.aoa = { angles: claimed };
    if (claimed.length !== state.dueAoas.length) {
      await tx
        .update(simJobs)
        .set({
          totalCases: claimed.length,
          jobKind: claimed.length <= 3 ? "targeted" : "sweep",
          requestPayload: { ...payload, aoas: claimed,
            ...(configuredDeploymentRole() === "remote-solver" ? { engineRequest: request } : {}),
          },
        })
        .where(eq(simJobs.id, job.id));
    }
    return { kind: "composed" as const, jobId: job.id, request };
  });
}

async function submitMirroredRemotePromise(
  db: DB,
  engine: EngineClient,
  settings: Settings,
  promiseId: string,
  meshRecoveryVersion: number,
): Promise<RemotePromiseSubmitResult> {
  if (engineBackoffActive()) {
    const error = `remote engine submit for promise ${promiseId} is waiting for the shared connection backoff`;
    await setStatus(db, "error", error);
    return { kind: "waiting" };
  }
  const composition = await composeRemotePromiseJob(
    db,
    settings,
    promiseId,
    meshRecoveryVersion,
  );
  if (composition.kind === "stopped") {
    return { kind: "stopped", error: "remote promise is no longer active" };
  }
  if (composition.kind === "waiting") {
    const retryAt = composition.state.waitingUntil?.toISOString() ?? "later";
    await setStatus(
      db,
      "error",
      `remote engine submit retry for promise ${promiseId} is waiting until ${retryAt}`,
    );
    return { kind: "waiting" };
  }
  if (composition.kind === "busy") {
    await setStatus(db, "solving", null);
    return { kind: "busy" };
  }
  if (composition.kind === "terminal") {
    if (composition.state.terminalLocalEvidence) {
      await setStatus(db, "solving", null);
      return { kind: "busy" };
    }
    const error = `remote promise ${promiseId} has no retryable claimed cells`;
    await cancelMirroredRemotePromise(
      db,
      settings,
      promiseId,
      error,
      "terminal_local_state",
    );
    await setStatus(db, "error", error);
    return { kind: "terminal", error };
  }

  const outcome = await submitPendingJobWithLifecycleGuard({
    db,
    engine,
    jobId: composition.jobId,
    admissionLane: "remote",
    request: composition.request,
    connectionErrorPrefix: "remote engine unreachable at submit: ",
    submitErrorPrefix: "remote engine submit failed: ",
  });
  if (outcome.kind === "submitted") {
    await clearEngineUnreachable(db);
    await setStatus(db, "solving", null, {
      remoteSolverLastPromiseAt: new Date(),
    });
    return { kind: "submitted" };
  }
  if (outcome.kind === "submission_in_progress") {
    await setStatus(db, "solving", null);
    return { kind: "busy" };
  }
  if (outcome.kind === "connection_failure") {
    const error = `remote engine unreachable at submit: ${outcome.error}`;
    await recordEngineUnreachable(db);
    await setStatus(db, "error", error);
    return { kind: "stopped", error };
  }
  if (outcome.kind === "lifecycle_stopped") {
    await setStatus(db, "error", outcome.error);
    return { kind: "stopped", error: outcome.error };
  }

  // An answered rejection proves the engine is reachable even though it did
  // not accept this request; do not retain a stale connection backoff.
  await clearEngineUnreachable(db);
  const state = await remotePromiseWorkState(db, promiseId);
  if (state.waitingUntil) {
    const error = `remote engine submit failed: ${outcome.error}; one retry is waiting until ${state.waitingUntil.toISOString()}`;
    await setStatus(db, "error", error);
    return { kind: "waiting" };
  }
  const error = `remote engine submit blocked: ${outcome.error}`;
  await cancelMirroredRemotePromise(
    db,
    settings,
    promiseId,
    error,
    "terminal_local_state",
  );
  await setStatus(db, "error", error);
  return { kind: "terminal", error };
}

export async function receiveProgressiveCampaignAssignments(
  db: DB,
  engine: EngineClient,
  fetcher: typeof fetch = fetch,
  options: { expiredPending?: boolean } = {},
) {
  return receiveProgressiveAssignmentPage(
    db,
    async (document, owner) => {
      const [settings] = await db
        .select()
        .from(syncApiSettings)
        .where(eq(syncApiSettings.id, 1));
      if (
        !settings?.remoteSolverEnabled ||
        settings.remoteSolverRegisteredId !== owner.solverId ||
        syncBase(settings) !== owner.baseUrl
      )
        throw new Error(
          "The worker configuration changed before assignment receipt",
        );
      const raw = document.promise;
      if (options.expiredPending) {
        if (!raw.expired || !["active", "expired"].includes(String(raw.status)))
          throw new Error("Recovery assignment is no longer expired pending work");
        const [started] = await db.execute(sql`SELECT job.id FROM sim_jobs job
          LEFT JOIN progressive_worker_submission_intents intent ON intent.sim_job_id = job.id
          WHERE job.id = ${document.envelope.scope.executionId}::uuid
            AND (job.engine_job_id IS NOT NULL OR intent.sim_job_id IS NOT NULL)`);
        if (started)
          throw new Error("Existing worker execution requires its ordinary observation path");
      }
      const airfoil = raw.airfoil as RemoteClaim["airfoil"] | undefined;
      const revision = raw.setupRevision as
        | RemoteClaim["setupRevision"]
        | undefined;
      if (
        typeof raw.id !== "string" ||
        raw.id !== document.envelope.promiseId ||
        typeof raw.expiresAt !== "string" ||
        !Number.isFinite(Date.parse(raw.expiresAt)) ||
        !["active", "fulfilled", "expired", "cancelled"].includes(
          String(raw.status),
        ) ||
        typeof raw.expired !== "boolean" ||
        !airfoil ||
        typeof airfoil.slug !== "string" ||
        !airfoil.slug ||
        typeof airfoil.name !== "string" ||
        typeof airfoil.pointFormat !== "string" ||
        !Array.isArray(airfoil.points) ||
        !revision ||
        typeof revision.signatureHash !== "string" ||
        !revision.snapshot ||
        simulationSetupSignature(revision.snapshot) !==
          revision.signatureHash ||
        !Array.isArray(raw.aoas) ||
        canonicalAnalysisJson(raw.aoas) !==
          canonicalAnalysisJson(
            document.envelope.scope.units.map((unit) => unit.alpha),
          )
      )
        throw new Error(
          "The assignment catalog/setup document is malformed or changed its physical scope",
        );
      const claim: RemoteClaim = {
        id: raw.id,
        expiresAt: raw.expiresAt,
        airfoil,
        setupRevision: revision,
        aoas: raw.aoas as number[],
      };
      const localAirfoil = await ensureRemoteAirfoil(db, claim);
      const localSetup = await ensureRemoteRevision(db, claim, settings);
      await persistClaimedRemotePromise(db, {
        claim,
        solverId: owner.solverId,
        sourceBaseUrl: owner.baseUrl,
        airfoilId: localAirfoil.id,
        simulationPresetRevisionId: localSetup.revision.id,
        progressive: {
          executionId: document.envelope.scope.executionId,
          status:
            raw.expired && raw.status === "active"
              ? "expired"
              : (raw.status as
                  | "active"
                  | "fulfilled"
                  | "expired"
                  | "cancelled"),
        },
      });
      await mirrorProgressiveRemoteJob(db, {
        envelope: document.envelope,
        fetcher,
        assignment: {
          solverId: owner.solverId,
          promiseId: document.envelope.promiseId,
          executionId: document.envelope.scope.executionId,
          contentSignature: document.envelope.contentSignature,
        },
      });
      if (raw.status !== "active" || raw.expired)
        await observeProgressiveRemoteJob(
          db,
          engine,
          document.envelope.scope.executionId,
          { stop: true },
        );
    },
    fetcher,
    options,
  );
}

async function claimRemoteWork(
  db: DB,
  engine: EngineClient,
  settings: Settings,
  meshRecoveryVersion: number,
): Promise<RemotePromiseSubmitResult | null> {
  const solverId =
    settings.remoteSolverRegisteredId ?? (await registerSolver(db, settings));
  await setStatus(db, "claiming", null);
  const res = await fetch(`${syncBase(settings)}/sweeps/claim`, {
    method: "POST",
    signal: AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
    headers: headers(settings),
    body: JSON.stringify({
      solverId,
      limit: settings.remoteSolverClaimSize,
      ttlHours: REMOTE_PROMISE_TTL_HOURS,
    }),
  });
  const payload = (await res
    .json()
    .catch(() => null)) as RemoteClaimResponse | null;
  if (!res.ok) throw new Error(`remote sweep claim failed (${res.status})`);
  if (!payload?.promise) {
    await setStatus(
      db,
      "idle",
      payload?.admission?.state === "at_cap"
        ? `hub promise cap reached (${payload.admission.active}/${payload.admission.cap})`
        : null,
    );
    return null;
  }
  const claim = payload.promise;
  const airfoil = await ensureRemoteAirfoil(db, claim);
  const setup = await ensureRemoteRevision(db, claim, settings);
  await persistClaimedRemotePromise(db, {
    claim,
    solverId,
    sourceBaseUrl: syncBase(settings),
    airfoilId: airfoil.id,
    simulationPresetRevisionId: setup.revision.id,
  });
  return submitMirroredRemotePromise(
    db,
    engine,
    settings,
    claim.id,
    meshRecoveryVersion,
  );
}

/** Persist the authenticated ownership edge before composing engine work.
 * Keeping this boundary explicit prevents a registered node from creating an
 * ownerless mirror which its own lifecycle queries must then reject. */
export async function persistClaimedRemotePromise(
  db: DB,
  input: {
    claim: RemoteClaim;
    solverId: string;
    sourceBaseUrl: string;
    airfoilId: string;
    simulationPresetRevisionId: string;
    progressive?: {
      executionId: string;
      status: "active" | "fulfilled" | "expired" | "cancelled";
    };
  },
): Promise<void> {
  const { claim, solverId } = input;
  const ownershipPayload = {
    remoteSolver: true,
    solverId,
    upstreamBaseUrl: input.sourceBaseUrl,
    ...(input.progressive
      ? {
          executionContract: "progressive-cfd-v1",
          progressiveExecutionId: input.progressive.executionId,
        }
      : {}),
  };
  await db.transaction(async (tx) => {
    const [settings] = await tx
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1))
      .limit(1);
    if (!settings || settings.remoteSolverRegisteredId !== solverId) {
      throw new Error(
        "claimed remote promise owner does not match the registered local solver identity",
      );
    }
    if (syncBase(settings) !== input.sourceBaseUrl)
      throw new Error(
        "Claimed remote promise belongs to a different configured upstream",
      );
    const [existingPromise] = await tx
      .select()
      .from(syncSweepPromises)
      .where(eq(syncSweepPromises.id, claim.id))
      .for("update");
    if (
      existingPromise &&
      (existingPromise.registeredSolverId !== solverId ||
        existingPromise.sourceBaseUrl !== input.sourceBaseUrl ||
        existingPromise.airfoilId !== input.airfoilId ||
        existingPromise.simulationPresetRevisionId !==
          input.simulationPresetRevisionId ||
        (existingPromise.requestPayload?.executionContract ===
          "progressive-cfd-v1" &&
          existingPromise.requestPayload?.progressiveExecutionId !==
            input.progressive?.executionId))
    )
      throw new Error(
        "Claimed remote promise conflicts with its existing immutable owner or setup",
      );

    // The hub owns the credential-bearing registry row. The remote node keeps
    // only a non-secret mirror of its own identity so its local promise FK and
    // lifecycle ownership queries remain enforceable. Never copy or hash the
    // hub credential into this mirror.
    const localOwner = {
      id: solverId,
      instanceId: settings.instanceId,
      instanceName: settings.instanceName,
      publicEndpoint: settings.publicEndpointOverride,
      cpuCapacity: remoteWorkerCpuCapacity(settings),
      cpuBudget: settings.remoteSolverCpuBudget,
      buildVersion: configuredBuildVersion(),
      authTokenHash: null,
      credentialVersion: 0,
      revokedAt: null,
      status: settings.remoteSolverLastStatus,
      lastHeartbeatAt: new Date(),
      maxActivePolarPromises: Math.max(
        1,
        Number(settings.remoteSolverCpuBudget) || 1,
      ),
      recentError: settings.remoteSolverLastError,
      metadata: {
        source: "local-remote-solver-owner-mirror",
        upstreamBaseUrl: input.sourceBaseUrl,
      },
      updatedAt: new Date(),
    } satisfies typeof registeredRemoteSolvers.$inferInsert;
    const existingOwners = await tx
      .select({
        id: registeredRemoteSolvers.id,
        instanceId: registeredRemoteSolvers.instanceId,
        authTokenHash: registeredRemoteSolvers.authTokenHash,
        credentialVersion: registeredRemoteSolvers.credentialVersion,
      })
      .from(registeredRemoteSolvers)
      .where(
        or(
          eq(registeredRemoteSolvers.id, solverId),
          eq(registeredRemoteSolvers.instanceId, settings.instanceId),
        ),
      );
    if (
      existingOwners.some(
        (row) => row.id !== solverId || row.instanceId !== settings.instanceId,
      )
    ) {
      throw new Error(
        "local remote-solver identity conflicts with the hub registration",
      );
    }
    const existingOwner = existingOwners.find((row) => row.id === solverId);
    if (!existingOwner) {
      await tx
        .insert(registeredRemoteSolvers)
        .values(localOwner)
        .onConflictDoNothing();
    } else if (
      existingOwner.authTokenHash === null &&
      existingOwner.credentialVersion === 0
    ) {
      await tx
        .update(registeredRemoteSolvers)
        .set({
          instanceName: localOwner.instanceName,
          publicEndpoint: localOwner.publicEndpoint,
          cpuCapacity: localOwner.cpuCapacity,
          cpuBudget: localOwner.cpuBudget,
          buildVersion: localOwner.buildVersion,
          status: localOwner.status,
          lastHeartbeatAt: localOwner.lastHeartbeatAt,
          maxActivePolarPromises: localOwner.maxActivePolarPromises,
          recentError: localOwner.recentError,
          metadata: localOwner.metadata,
          updatedAt: localOwner.updatedAt,
        })
        .where(eq(registeredRemoteSolvers.id, solverId));
    }
    const [boundOwner] = await tx
      .select({
        id: registeredRemoteSolvers.id,
        instanceId: registeredRemoteSolvers.instanceId,
      })
      .from(registeredRemoteSolvers)
      .where(eq(registeredRemoteSolvers.id, solverId))
      .limit(1);
    if (!boundOwner || boundOwner.instanceId !== settings.instanceId) {
      throw new Error(
        "failed to establish the local remote-solver ownership mirror",
      );
    }

    const conflictAngles = [...new Set(input.claim.aoas)].sort(
      (left, right) => left - right,
    );
    const conflicts = await tx.execute(sql`
      SELECT point.promise_id,
        (promise.request_payload->>'executionContract'='progressive-cfd-v1' OR EXISTS (
          SELECT FROM sim_jobs old_job WHERE old_job.request_payload->>'syncPromiseId'=point.promise_id::text
            AND old_job.request_payload ? 'remoteProgressiveExecution'
        )) AS progressive,
        EXISTS (
          SELECT 1 FROM sim_jobs live_job
          WHERE live_job.request_payload->>'syncPromiseId' = point.promise_id::text
            AND live_job.status IN ('pending', 'submitted', 'running', 'ingesting')
        ) AS live
      FROM sync_sweep_promise_points point
      JOIN sync_sweep_promises promise ON promise.id = point.promise_id
      WHERE point.promise_id <> ${claim.id}::uuid
        AND point.status = 'active'
        AND point.airfoil_id = ${input.airfoilId}::uuid
        AND point.simulation_preset_revision_id = ${input.simulationPresetRevisionId}::uuid
        AND point.aoa_deg IN (${sql.join(
          conflictAngles.map((angle) => sql`${angle}`),
          sql`, `,
        )})
        AND promise.status = 'active'
        AND promise.source_base_url = ${input.sourceBaseUrl}
        AND promise.registered_solver_id = ${solverId}::uuid
      FOR UPDATE OF promise NOWAIT
    `).catch((error: unknown) => {
      const pg = error as { code?: string; cause?: { code?: string } } | null;
      if (pg?.code === "55P03" || pg?.cause?.code === "55P03")
        throw new ProgressiveAssignmentDeferred("promise_locked");
      throw error;
    });
    const liveConflicts = conflicts.filter((row) => Boolean(row.live));
    if (liveConflicts.length)
      throw new Error(
        "claimed remote promise conflicts with a live local promise cell",
      );
    // A replacement is authenticated for its own assignment. The previous
    // progressive promise still owns its reports, deliveries and review rights.
    const priorProgressive = conflicts.find((row) => row.progressive === true);
    if (priorProgressive)
      throw new ProgressiveAssignmentDeferred(
        "unreconciled_promise",
        String(priorProgressive.promise_id),
      );
    const conflictIds = [
      ...new Set(conflicts.map((row) => String(row.promise_id))),
    ];
    if (conflictIds.length) {
      await tx.execute(sql`
        UPDATE sync_sweep_promises
        SET status = 'cancelled', "cancelledAt" = clock_timestamp(),
          response_payload = coalesce(response_payload, '{}'::jsonb) ||
            jsonb_build_object('localMirrorCleanup', 'stale_upstream_promise'),
          "updatedAt" = clock_timestamp()
        WHERE id IN (${sql.join(
          conflictIds.map((id) => sql`${id}::uuid`),
          sql`, `,
        )}) AND status = 'active'
      `);
      await tx.execute(sql`
        UPDATE sync_sweep_promise_points
        SET status = 'cancelled', "updatedAt" = clock_timestamp()
        WHERE promise_id IN (${sql.join(
          conflictIds.map((id) => sql`${id}::uuid`),
          sql`, `,
        )}) AND status = 'active'
      `);
      await tx.execute(sql`
        UPDATE sync_remote_result_deliveries
        SET state = 'superseded', claim_token = NULL, claimed_at = NULL,
          claim_expires_at = NULL, last_error = 'stale local mirror retired',
          "updatedAt" = clock_timestamp()
        WHERE promise_id IN (${sql.join(
          conflictIds.map((id) => sql`${id}::uuid`),
          sql`, `,
        )}) AND state IN ('pending', 'pushing', 'retry_wait', 'blocked')
      `);
    }

    await tx
      .insert(syncSweepPromises)
      .values({
        id: claim.id,
        sourceInstanceId: "upstream",
        sourceInstanceName: "Up-tier",
        sourceBaseUrl: input.sourceBaseUrl,
        airfoilId: input.airfoilId,
        simulationPresetRevisionId: input.simulationPresetRevisionId,
        aoaCount: claim.aoas.length,
        expiresAt: new Date(claim.expiresAt),
        lastHeartbeatAt: new Date(),
        registeredSolverId: solverId,
        requestPayload: ownershipPayload,
        status: input.progressive?.status ?? "active",
      })
      .onConflictDoUpdate({
        target: syncSweepPromises.id,
        set: {
          expiresAt: new Date(claim.expiresAt),
          aoaCount: claim.aoas.length,
          lastHeartbeatAt: new Date(),
          registeredSolverId: solverId,
          requestPayload: sql`coalesce(${syncSweepPromises.requestPayload}, '{}'::jsonb) || ${JSON.stringify(ownershipPayload)}::jsonb`,
          ...(input.progressive
            ? {
                status: sql`CASE WHEN ${syncSweepPromises.status} = 'active' THEN ${input.progressive.status}::sync_promise_status ELSE ${syncSweepPromises.status} END`,
              }
            : {}),
          updatedAt: new Date(),
        },
      });
    await tx
      .insert(syncSweepPromisePoints)
      .values(
        claim.aoas.map((aoaDeg) => ({
          promiseId: claim.id,
          airfoilId: input.airfoilId,
          simulationPresetRevisionId: input.simulationPresetRevisionId,
          aoaDeg,
          status: input.progressive?.status ?? "active",
        })),
      )
      .onConflictDoNothing();
  });
}

interface StreamUpload {
  fieldName: string;
  storageKey: string;
  mimeType: string;
  sha256: string;
  byteSize: number;
}

class RemoteMultipartSourceError extends Error {}
class RemoteRequiredEvidenceSourceError extends RemoteMultipartSourceError {}

const REMOTE_REQUIRED_SOURCE_UNAVAILABLE_PREFIX =
  "remote local delivery source unavailable:";

function localMultipartSourcePath(storageKey: string): string {
  const root = resolve(MEDIA_DIR);
  const full = resolve(root, storageKey);
  if (full !== root && !full.startsWith(`${root}${sep}`)) {
    throw new RemoteMultipartSourceError(
      `remote multipart source escapes the media root: ${storageKey}`,
    );
  }
  return full;
}

async function preflightMultipartUploads(
  uploads: StreamUpload[],
  signal?: AbortSignal,
): Promise<void> {
  for (const upload of uploads) {
    const sourcePath = localMultipartSourcePath(upload.storageKey);
    let source;
    try {
      source = await stat(sourcePath);
    } catch (cause) {
      throw new RemoteMultipartSourceError(
        `remote multipart source is unavailable: ${upload.storageKey}`, { cause },
      );
    }
    if (!source.isFile() || source.size !== upload.byteSize) {
      throw new RemoteMultipartSourceError(
        `remote multipart source byte-size mismatch for ${upload.storageKey}: expected ${upload.byteSize}, found ${
          source.isFile() ? source.size : "non-file"
        }`,
      );
    }
    const hash = createHash("sha256");
    const checksumInput = ownReadable(createReadStream(sourcePath, { signal }));
    try {
      for await (const chunk of checksumInput.stream) hash.update(chunk);
    } finally {
      await checksumInput.close();
    }
    const actualSha256 = hash.digest("hex");
    if (actualSha256 !== upload.sha256.toLowerCase()) {
      throw new RemoteMultipartSourceError(
        `remote multipart source checksum mismatch for ${upload.storageKey}`,
      );
    }
  }
}

async function preflightRequiredEvidenceSource(
  upload: Pick<StreamUpload, "storageKey" | "byteSize">,
): Promise<void> {
  const sourcePath = localMultipartSourcePath(upload.storageKey);
  let source;
  try {
    source = await stat(sourcePath);
  } catch (cause) {
    throw new RemoteRequiredEvidenceSourceError(
      `required remote evidence source is unavailable: ${upload.storageKey}`, { cause },
    );
  }
  if (!source.isFile() || source.size !== upload.byteSize) {
    throw new RemoteRequiredEvidenceSourceError(
      `required remote evidence source byte-size mismatch for ${upload.storageKey}: expected ${upload.byteSize}, found ${
        source.isFile() ? source.size : "non-file"
      }`,
    );
  }
}

function multipartUploadHeader(boundary: string, upload: StreamUpload): Buffer {
  const filename = basename(upload.storageKey).replace(/["\r\n]/g, "_");
  return Buffer.from(
    `--${boundary}\r\nContent-Disposition: form-data; name="${upload.fieldName}"; filename="${filename}"\r\nContent-Type: ${upload.mimeType}\r\n\r\n`,
  );
}

function multipartPolarContentLength(
  boundary: string,
  manifestJson: string,
  uploads: StreamUpload[],
): number {
  let total = Buffer.byteLength(
    `--${boundary}\r\nContent-Disposition: form-data; name="manifest"\r\nContent-Type: application/json\r\n\r\n${manifestJson}\r\n`,
  );
  for (const upload of uploads) {
    total += multipartUploadHeader(boundary, upload).byteLength;
    total += upload.byteSize;
    total += 2; // trailing CRLF after the file bytes
  }
  total += Buffer.byteLength(`--${boundary}--\r\n`);
  if (!Number.isSafeInteger(total) || total <= 0) {
    throw new RemoteMultipartSourceError(
      "remote multipart body length is invalid",
    );
  }
  return total;
}

function completedUploadGeneration(
  response: Response,
  payload: unknown,
): string | null {
  const validGeneration = (value: string) =>
    /^[1-9][0-9]{0,19}$/.test(value) &&
    BigInt(value) <= 18_446_744_073_709_551_615n;
  const header = response.headers.get("x-goog-generation");
  if (header && validGeneration(header)) return header;
  if (payload && typeof payload === "object") {
    const generation = (payload as Record<string, unknown>).generation;
    if (typeof generation === "string" && validGeneration(generation))
      return generation;
    if (
      typeof generation === "number" &&
      Number.isSafeInteger(generation) &&
      generation > 0
    )
      return String(generation);
  }
  return null;
}

function resumableOffset(response: Response): number {
  const range = response.headers.get("range");
  const matched = range?.match(/^bytes=0-([0-9]+)$/i);
  return matched ? Number(matched[1]) + 1 : 0;
}

class TerminalEvidenceUploadError extends Error {}

function rejectedRedirect(error: unknown): boolean {
  const messages: string[] = [];
  let current: unknown = error;
  for (let depth = 0; depth < 3 && current; depth += 1) {
    if (current instanceof Error) messages.push(current.message);
    if (typeof current !== "object") break;
    current = (current as { cause?: unknown }).cause;
  }
  return messages.some((message) => /redirect/i.test(message));
}

function rejectUploadRedirect(response: Response): void {
  // 308 is GCS's documented "resume incomplete" response, not an HTTP
  // redirect in this protocol. Every other 3xx response is terminal.
  if (
    response.status >= 300 &&
    response.status < 400 &&
    response.status !== 308
  ) {
    throw new TerminalEvidenceUploadError(
      `GCS resumable evidence upload rejected a redirect (${response.status})`,
    );
  }
}

/** Upload to an opaque GCS resumable capability without any Google
 * credential. The capability itself is never logged or persisted locally. */
export async function uploadBrokeredEvidenceFile(
  uploadUrl: string,
  expected: { bucket: string; objectKey: string },
  storageKey: string,
  totalBytes: number,
  onProgress: () => Promise<void>,
  transferSignal?: AbortSignal,
): Promise<string> {
  if (!isGcsResumableUploadUrl(uploadUrl, expected))
    throw new Error(
      "remote evidence broker returned an invalid GCS upload capability",
    );
  if (!Number.isSafeInteger(totalBytes) || totalBytes <= 0)
    throw new Error("remote evidence bundle size is invalid");
  const path = join(MEDIA_DIR, storageKey);
  const source = await stat(path);
  if (!source.isFile() || source.size !== totalBytes)
    throw new Error(
      "remote evidence bundle bytes do not match the declared size",
    );
  const chunkBytes = 8 * 1024 * 1024;
  const absolute = AbortSignal.timeout(REMOTE_PUSH_ABSOLUTE_TIMEOUT_MS);
  let offset = 0;
  let transientFailures = 0;
  // A repeated range failure must not hide why its status query failed. Keep
  // only protocol state and known transport codes; errors can contain the
  // opaque capability URL, so never copy their messages or causes here.
  let lastQueryOutcome = "not-attempted";
  const transportFailure = (error: unknown): string => {
    const codes = new Set([
      "UND_ERR_SOCKET", "UND_ERR_REQ_CONTENT_LENGTH_MISMATCH",
      "UND_ERR_INVALID_ARG", "UND_ERR_HEADERS_TIMEOUT", "UND_ERR_BODY_TIMEOUT",
      "ECONNRESET", "ECONNREFUSED", "EPIPE", "ABORT_ERR",
    ]);
    let current = error;
    for (let depth = 0; depth < 3 && current && typeof current === "object"; depth++) {
      const { code, cause } = current as { code?: unknown; cause?: unknown };
      if (typeof code === "string" && codes.has(code)) return code;
      current = cause;
    }
    if (error instanceof Error && ["AbortError", "TimeoutError", "TypeError"].includes(error.name))
      return error.name;
    return "transport-error";
  };
  while (offset < totalBytes) {
    const end = Math.min(totalBytes - 1, offset + chunkBytes - 1);
    let uploadStatus: number | undefined;
    try {
      await onProgress();
      const requestBody = ownReadable(createReadStream(path, {
        start: offset,
        end,
      }));
      const requestAbort = new AbortController();
      try {
        const response = await fetch(uploadUrl, {
          method: "PUT",
          // GCS uses 308 as the resumable protocol's normal "committed so far"
          // response. Native fetch classifies 308 as an HTTP redirect before the
          // caller can inspect it when redirect="error". Keep the response
          // observable and reject every non-protocol 3xx below.
          redirect: "manual",
          signal: AbortSignal.any([
            requestAbort.signal,
            absolute,
            AbortSignal.timeout(REMOTE_PUSH_STALL_TIMEOUT_MS),
            ...(transferSignal ? [transferSignal] : []),
          ]),
          headers: {
            "content-type": "application/zstd",
            "content-length": String(end - offset + 1),
            "content-range": `bytes ${offset}-${end}/${totalBytes}`,
          },
          body: requestBody.stream as unknown as RequestInit["body"],
          duplex: "half",
        } as RequestInit & { duplex: "half" });
        uploadStatus = response.status;
        await onProgress();
        rejectUploadRedirect(response);
        if (response.status === 308) {
          requestBody.throwIfFailed();
          const next = resumableOffset(response);
          if (next <= offset || next > totalBytes)
            throw new Error(
              "GCS resumable upload returned an invalid committed range",
            );
          offset = next;
          transientFailures = 0;
          continue;
        }
        const payload = await response.json().catch(() => null);
        if (!response.ok)
          throw new Error(
            `GCS resumable evidence upload failed (${response.status})`,
          );
        requestBody.throwIfFailed();
        const generation = completedUploadGeneration(response, payload);
        if (!generation)
          throw new Error(
            "GCS resumable upload response omitted the exact generation",
          );
        return generation;
      } finally {
        // An early response can leave the HTTP writer consuming this range.
        // Stop that transport before closing its source so recovery cannot
        // reuse a connection with an unfinished request body.
        requestAbort.abort();
        // Finish closing this range before any status query, retry or return.
        await requestBody.close();
      }
    } catch (error) {
      if (transferSignal?.aborted)
        throw transferSignal.reason instanceof Error
          ? transferSignal.reason
          : new Error("remote promise transfer lease ended during GCS upload");
      if (
        error instanceof TerminalEvidenceUploadError ||
        rejectedRedirect(error)
      )
        throw error;
      if (++transientFailures > 5)
        throw new Error(
          `GCS resumable evidence upload failed after ${transientFailures} attempts ` +
          `(offset=${offset}, totalBytes=${totalBytes}, ` +
          `upload=${uploadStatus ?? transportFailure(error)}, statusQuery=${lastQueryOutcome})`,
        );
      let query: Response;
      try {
        query = await fetch(uploadUrl, {
          method: "PUT",
          redirect: "manual",
          signal: AbortSignal.any([
            absolute,
            AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
            ...(transferSignal ? [transferSignal] : []),
          ]),
          headers: {
            // Native fetch supplies Content-Length: 0 for a bodyless PUT;
            // setting it here duplicates the header in Undici.
            "content-range": `bytes */${totalBytes}`,
          },
        });
        lastQueryOutcome = `http-${query.status}`;
        rejectUploadRedirect(query);
      } catch (queryError) {
        transferSignal?.throwIfAborted();
        if (
          queryError instanceof TerminalEvidenceUploadError ||
          rejectedRedirect(queryError)
        )
          throw queryError;
        lastQueryOutcome = transportFailure(queryError);
        await delay(Math.min(4_000, 250 * 2 ** transientFailures), undefined, { signal: transferSignal })
          .catch(error => { transferSignal?.throwIfAborted(); throw error; });
        continue;
      }
      transferSignal?.throwIfAborted();
      if (query.status === 308) {
        offset = resumableOffset(query);
        continue;
      }
      const payload = await query.json().catch(() => null);
      transferSignal?.throwIfAborted();
      if (query.ok) {
        const generation = completedUploadGeneration(query, payload);
        if (generation) return generation;
      }
      if (query.status === 404 || query.status === 410)
        throw new Error("GCS resumable evidence upload capability expired");
      await delay(Math.min(4_000, 250 * 2 ** transientFailures), undefined, { signal: transferSignal })
        .catch(error => { transferSignal?.throwIfAborted(); throw error; });
    }
  }
  throw new Error("GCS resumable upload ended without a generation");
}

async function* multipartPolarBody(
  boundary: string,
  manifestJson: string,
  uploads: StreamUpload[],
  onProgress: () => Promise<void>,
): AsyncGenerator<Buffer> {
  await onProgress();
  yield Buffer.from(
    `--${boundary}\r\nContent-Disposition: form-data; name="manifest"\r\nContent-Type: application/json\r\n\r\n${manifestJson}\r\n`,
  );
  for (const upload of uploads) {
    await onProgress();
    yield multipartUploadHeader(boundary, upload);
    const source = ownReadable(createReadStream(
      localMultipartSourcePath(upload.storageKey),
    ));
    try {
      for await (const chunk of source.stream) {
        const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        await onProgress();
        yield buffer;
      }
    } finally {
      // Readable.from(generator).close can precede this file's close unless
      // the generator joins its own source cleanup.
      await source.close();
    }
    await onProgress();
    yield Buffer.from("\r\n");
  }
  await onProgress();
  yield Buffer.from(`--${boundary}--\r\n`);
}

function attemptForceHistory(
  attempt: typeof resultAttempts.$inferSelect,
): Record<string, unknown> | undefined {
  const evidence =
    attempt.evidencePayload && typeof attempt.evidencePayload === "object"
      ? (attempt.evidencePayload as Record<string, unknown>)
      : null;
  const raw = evidence?.force_history ?? evidence?.forceHistory;
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return undefined;
  const history = raw as Record<string, unknown>;
  if (
    !Array.isArray(history.t) ||
    !Array.isArray(history.cl) ||
    !Array.isArray(history.cd)
  )
    return undefined;
  return {
    t: history.t,
    cl: history.cl,
    cd: history.cd,
    cm: Array.isArray(history.cm) ? history.cm : null,
    clMean: history.clMean ?? history.cl_mean ?? attempt.cl,
    clRms: history.clRms ?? history.cl_rms ?? attempt.clStd,
    cdMean: history.cdMean ?? history.cd_mean ?? attempt.cd,
    cdRms: history.cdRms ?? history.cd_rms ?? attempt.cdStd,
    strouhal: history.strouhal ?? attempt.strouhal,
    sheddingFreqHz: history.shedding_freq_hz ?? history.sheddingFreqHz ?? null,
    sampleCount: history.samples ?? history.sampleCount ?? null,
  };
}

async function currentAttemptForResult(
  db: DB,
  _job: typeof simJobs.$inferSelect,
  result: typeof results.$inferSelect,
): Promise<typeof resultAttempts.$inferSelect> {
  if (!result.currentResultAttemptId) {
    throw new Error(
      `remote result ${result.id} has no accepted/provisional current attempt`,
    );
  }
  const [attempt] = await db
    .select()
    .from(resultAttempts)
    .where(
      and(
        eq(resultAttempts.id, result.currentResultAttemptId),
        eq(resultAttempts.resultId, result.id),
      ),
    )
    .limit(1);
  if (!attempt) {
    throw new Error(
      `remote result ${result.id} current-attempt ownership is invalid`,
    );
  }
  return readSweeperAttemptEvidence(db, attempt);
}

export interface DeliveryClaim {
  id: string;
  token: string;
  attemptCount: number;
  /**
   * The exact upstream point already owns this immutable result generation.
   * A replay may refresh only its storage container; it must never renew or
   * otherwise reopen the original solver-work lease.
   */
  fulfilledReplay: boolean;
  /** The surrounding promise is closed, so transfer may not renew solver work. */
  promiseClosed: boolean;
}

export async function claimResultDelivery(
  db: DB,
  promiseId: string,
  job: typeof simJobs.$inferSelect,
  result: typeof results.$inferSelect,
  attempt: typeof resultAttempts.$inferSelect,
): Promise<DeliveryClaim | null> {
  // Assigned progressive executions have their own retained-report and archive
  // outboxes. Local acceptance must not start a second canonical publication
  // while the hub is still waiting for the execution's sibling evidence.
  // Even an invalid/empty assignment must fail closed instead of using legacy.
  if (Object.hasOwn(job.requestPayload ?? {}, "remoteProgressiveExecution"))
    return null;
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    await tx.execute(
      sql`SELECT pg_advisory_xact_lock(hashtextextended(${`remote-delivery:${promiseId}:${result.id}`}, 0))`,
    );
    // Discovery may predate assignment intake. Serialize with the promise
    // upsert before creating a row or resetting a prior generation.
    const [promiseState] = await tx
      .select({ status: syncSweepPromises.status })
      .from(syncSweepPromises)
      .where(
        and(eq(syncSweepPromises.id, promiseId), legacyPromiseDestinationSql()),
      )
      .for("share")
      .limit(1);
    if (!promiseState) return null;
    if (job.wave === 1 && job.simulationPresetRevisionId) {
      const [promotion] = await tx
        .select({ id: simRansPolarPromotions.id })
        .from(simRansPolarPromotions)
        .where(
          and(
            eq(simRansPolarPromotions.parentJobId, job.id),
            eq(
              simRansPolarPromotions.revisionId,
              job.simulationPresetRevisionId,
            ),
            eq(simRansPolarPromotions.syncPromiseId, promiseId),
          ),
        )
        .limit(1);
      if (promotion) return null;
    }
    let [delivery] = await tx
      .select()
      .from(syncRemoteResultDeliveries)
      .where(
        and(
          eq(syncRemoteResultDeliveries.promiseId, promiseId),
          eq(syncRemoteResultDeliveries.resultId, result.id),
        ),
      )
      .for("update")
      .limit(1);
    if (
      delivery?.state === "pushing" &&
      delivery.claimExpiresAt &&
      delivery.claimExpiresAt.getTime() > Date.now()
    )
      return null;
    if (!delivery) {
      [delivery] = await tx
        .insert(syncRemoteResultDeliveries)
        .values({
          promiseId,
          simJobId: job.id,
          resultId: result.id,
          resultAttemptId: attempt.id,
          aoaDeg: result.aoaDeg,
          generationKey: attempt.id,
          state: "pending",
        })
        .returning();
    } else if (delivery.generationKey !== attempt.id) {
      [delivery] = await tx
        .update(syncRemoteResultDeliveries)
        .set({
          simJobId: job.id,
          resultAttemptId: attempt.id,
          aoaDeg: result.aoaDeg,
          generationKey: attempt.id,
          state: "pending",
          attemptCount: 0,
          nextAttemptAt: new Date(),
          claimToken: null,
          claimedAt: null,
          claimExpiresAt: null,
          lastHttpStatus: null,
          lastError: null,
          remoteConflictIds: [],
          deliveredAt: null,
          updatedAt: new Date(),
        })
        .where(eq(syncRemoteResultDeliveries.id, delivery.id))
        .returning();
    }
    const now = Date.now();
    if (
      ["delivered", "superseded", "blocked"].includes(delivery.state) ||
      (delivery.state === "retry_wait" &&
        delivery.nextAttemptAt.getTime() > now)
    ) {
      return null;
    }
    const [fulfilledReplay] = job.simulationPresetRevisionId
      ? await tx
          .select({ id: syncSweepPromisePoints.id })
          .from(syncSweepPromisePoints)
          .innerJoin(
            syncSweepPromises,
            eq(syncSweepPromises.id, syncSweepPromisePoints.promiseId),
          )
          .where(
            and(
              eq(syncSweepPromises.id, promiseId),
              // A closed whole-promise lease can still contain an exact
              // fulfilled point. That point is safe for a storage-only
              // evidence upgrade, but the surrounding cancelled/expired
              // lease must never be renewed as solver work.
              inArray(syncSweepPromises.status, [
                "fulfilled",
                "cancelled",
                "expired",
              ]),
              eq(syncSweepPromisePoints.status, "fulfilled"),
              eq(syncSweepPromisePoints.airfoilId, job.airfoilId),
              eq(
                syncSweepPromisePoints.simulationPresetRevisionId,
                job.simulationPresetRevisionId,
              ),
              eq(syncSweepPromisePoints.aoaDeg, result.aoaDeg),
              eq(syncSweepPromisePoints.resultId, result.id),
              eq(syncSweepPromisePoints.resultAttemptId, attempt.id),
            ),
          )
          .limit(1)
      : [];
    const token = randomUUID();
    const [claimed] = await tx
      .update(syncRemoteResultDeliveries)
      .set({
        state: "pushing",
        claimToken: token,
        claimedAt: new Date(),
        claimExpiresAt: new Date(now + DELIVERY_CLAIM_MS),
        updatedAt: new Date(),
      })
      .where(eq(syncRemoteResultDeliveries.id, delivery.id))
      .returning({
        id: syncRemoteResultDeliveries.id,
        attemptCount: syncRemoteResultDeliveries.attemptCount,
      });
    return claimed
      ? {
          ...claimed,
          token,
          fulfilledReplay: Boolean(fulfilledReplay),
          promiseClosed: ["fulfilled", "cancelled", "expired"].includes(
            promiseState.status,
          ),
        }
      : null;
  });
}

function legacyDeliveryDestinationSql() {
  return sql`EXISTS (
    SELECT 1 FROM sync_sweep_promises destination
    WHERE destination.id = ${syncRemoteResultDeliveries.promiseId}
      AND ${legacyPromiseDestinationSql("destination")}
  )`;
}

export async function renewResultDeliveryClaim(
  db: DB,
  claim: DeliveryClaim,
): Promise<void> {
  const now = new Date();
  const renewed = await db
    .update(syncRemoteResultDeliveries)
    .set({
      claimExpiresAt: new Date(now.getTime() + DELIVERY_CLAIM_MS),
      updatedAt: now,
    })
    .where(
      and(
        eq(syncRemoteResultDeliveries.id, claim.id),
        eq(syncRemoteResultDeliveries.state, "pushing"),
        eq(syncRemoteResultDeliveries.claimToken, claim.token),
        gt(syncRemoteResultDeliveries.claimExpiresAt, now),
        legacyDeliveryDestinationSql(),
      ),
    )
    .returning({ id: syncRemoteResultDeliveries.id });
  if (renewed.length !== 1) {
    throw new Error(`remote delivery claim ${claim.id} was lost during upload`);
  }
}

async function assertSingleDeliverySettlement(
  rows: Array<{ id: string }>,
  claim: DeliveryClaim,
): Promise<void> {
  if (rows.length !== 1) {
    throw new Error(
      `remote delivery claim ${claim.id} expired or changed before settlement`,
    );
  }
}

export async function settleResultDelivery(
  db: DB,
  claim: DeliveryClaim,
  input:
    | { kind: "delivered" }
    | {
        kind: "retry";
        error: string;
        httpStatus?: number;
        conflictIds?: string[];
      }
    | {
        kind: "blocked";
        error: string;
        httpStatus?: number;
        conflictIds?: string[];
      },
): Promise<void> {
  const now = new Date();
  if (input.kind === "delivered") {
    const settled = await db
      .update(syncRemoteResultDeliveries)
      .set({
        state: "delivered",
        claimToken: null,
        claimedAt: null,
        claimExpiresAt: null,
        lastHttpStatus: 200,
        lastError: null,
        remoteConflictIds: [],
        deliveredAt: now,
        updatedAt: now,
      })
      .where(
        and(
          eq(syncRemoteResultDeliveries.id, claim.id),
          eq(syncRemoteResultDeliveries.state, "pushing"),
          eq(syncRemoteResultDeliveries.claimToken, claim.token),
          gt(syncRemoteResultDeliveries.claimExpiresAt, now),
          legacyDeliveryDestinationSql(),
        ),
      )
      .returning({ id: syncRemoteResultDeliveries.id });
    await assertSingleDeliverySettlement(settled, claim);
    return;
  }
  const nextAttemptCount = claim.attemptCount + 1;
  const conflictRetry =
    input.kind === "retry" && Boolean(input.conflictIds?.length);
  const delayMs = conflictRetry
    ? Math.min(6 * 3600_000, 5 * 60_000 * 2 ** Math.min(6, claim.attemptCount))
    : Math.min(15 * 60_000, 30_000 * 2 ** Math.min(5, claim.attemptCount));
  const settled = await db
    .update(syncRemoteResultDeliveries)
    .set({
      state: input.kind === "blocked" ? "blocked" : "retry_wait",
      attemptCount: nextAttemptCount,
      nextAttemptAt:
        input.kind === "blocked" ? now : new Date(now.getTime() + delayMs),
      claimToken: null,
      claimedAt: null,
      claimExpiresAt: null,
      lastHttpStatus: input.httpStatus ?? null,
      lastError: input.error,
      remoteConflictIds: input.conflictIds ?? [],
      updatedAt: now,
    })
    .where(
      and(
        eq(syncRemoteResultDeliveries.id, claim.id),
        eq(syncRemoteResultDeliveries.state, "pushing"),
        eq(syncRemoteResultDeliveries.claimToken, claim.token),
        gt(syncRemoteResultDeliveries.claimExpiresAt, now),
        input.kind === "blocked" ? legacyDeliveryDestinationSql() : undefined,
      ),
    )
    .returning({ id: syncRemoteResultDeliveries.id });
  await assertSingleDeliverySettlement(settled, claim);
}

async function markRemoteJobDeliveryTerminal(
  db: DB,
  promiseId: string,
  jobId: string,
  state: "delivered" | "superseded" | "blocked",
  error: string | null = null,
): Promise<void> {
  await db
    .insert(syncRemoteResultDeliveries)
    .values({
      promiseId,
      simJobId: jobId,
      generationKey: `job:${jobId}`,
      state,
      lastError: error,
      deliveredAt: state === "delivered" ? new Date() : null,
    })
    .onConflictDoUpdate({
      target: [
        syncRemoteResultDeliveries.promiseId,
        syncRemoteResultDeliveries.simJobId,
      ],
      targetWhere: sql`${syncRemoteResultDeliveries.resultId} IS NULL`,
      set: {
        state,
        lastError: error,
        claimToken: null,
        claimedAt: null,
        claimExpiresAt: null,
        deliveredAt: state === "delivered" ? new Date() : null,
        updatedAt: new Date(),
      },
    });
  // Older archive-preserving retention may already have stamped this job
  // while leaving its directory in place. A new terminal remote
  // acknowledgement changes the required action to whole-directory deletion,
  // so reopen that exact retention marker once.
  await db
    .update(simJobs)
    .set({ strippedAt: null, stripReport: null })
    .where(eq(simJobs.id, jobId));
}

/** Repair the pre-transactional-cancellation gap. A cancelled mirrored
 * promise no longer owns executable work; any already-terminal local job is
 * therefore superseded and its reproducible directory may be reclaimed. */
async function settleCancelledRemoteJobDeliveries(
  db: DB,
  settings: Settings,
): Promise<number> {
  const candidates = (await db.execute(sql`
    WITH candidate_jobs AS MATERIALIZED (
      SELECT id, "createdAt", request_payload->>'syncPromiseId' AS promise_id
      FROM sim_jobs
      WHERE status IN ('done', 'failed', 'cancelled')
        AND request_payload->>'remoteSolver' = 'true'
        AND NOT (request_payload ? 'remoteProgressiveExecution')
    )
    SELECT
      job.id AS job_id,
      promise.id::text AS promise_id,
      COALESCE(
        promise.response_payload ->> 'error',
        'remote promise cancelled; terminal solver work released for restart'
      ) AS reason
    FROM candidate_jobs job
    JOIN sync_sweep_promises promise
      ON promise.id::text = job.promise_id
     AND promise.status = 'cancelled'
     AND promise.source_base_url = ${syncBase(settings)}
     AND promise.request_payload ->> 'remoteSolver' = 'true'
     AND ${remotePromiseOwnerSql(settings, "promise")}
     AND ${legacyPromiseDestinationSql("promise")}
    WHERE NOT EXISTS (
        SELECT 1
        FROM sync_remote_result_deliveries terminal_delivery
        WHERE terminal_delivery.promise_id = promise.id
          AND terminal_delivery.sim_job_id = job.id
          AND terminal_delivery.result_id IS NULL
      )
      AND NOT EXISTS (
        SELECT 1
        FROM sync_remote_result_deliveries unsettled_delivery
        WHERE unsettled_delivery.promise_id = promise.id
          AND unsettled_delivery.sim_job_id = job.id
          AND unsettled_delivery.result_id IS NOT NULL
          AND unsettled_delivery.state IN ('pending', 'pushing', 'retry_wait')
      )
    ORDER BY job."createdAt", job.id
    LIMIT 250
  `)) as unknown as Array<{
    job_id: string;
    promise_id: string;
    reason: string;
  }>;

  for (const candidate of candidates) {
    await markRemoteJobDeliveryTerminal(
      db,
      candidate.promise_id,
      candidate.job_id,
      "superseded",
      candidate.reason,
    );
  }
  return candidates.length;
}

/** A conditional whole-polar promotion permanently suppresses delivery of
 * its wave-1 RANS rows. Retention still needs an explicit job-level terminal
 * acknowledgement for that parent, but writing it before the replacement is
 * settled could strip the shared source while a PRECALC retry still needs it.
 * Retire only exact remote-owned promotions whose complete obligation set is
 * terminal and whose every directly composed replacement child has its own
 * terminal delivery acknowledgement. */
async function settlePromotedRemoteParentDeliveries(
  db: DB,
  settings: Settings,
): Promise<number> {
  const candidates = (await db.execute(sql`
    SELECT
      parent.id AS job_id,
      promotion.sync_promise_id::text AS promise_id
    FROM sim_jobs parent
    JOIN sim_rans_polar_promotions promotion
      ON promotion.parent_job_id = parent.id
     AND promotion.revision_id = parent.simulation_preset_revision_id
     AND promotion.owner_kind = 'sync_promise'
     AND promotion.sync_promise_id IS NOT NULL
    JOIN sync_sweep_promises remote_promise
      ON remote_promise.id = promotion.sync_promise_id
     AND remote_promise.source_base_url = ${syncBase(settings)}
     AND remote_promise.request_payload ->> 'remoteSolver' = 'true'
     AND ${remotePromiseOwnerSql(settings, "remote_promise")}
     AND ${legacyPromiseDestinationSql("remote_promise")}
    WHERE parent.wave = 1
      AND parent.status IN ('done', 'failed', 'cancelled')
      AND COALESCE(parent.request_payload, '{}'::jsonb) ->> 'remoteSolver' = 'true'
      AND NOT (parent.request_payload ? 'remoteProgressiveExecution')
      AND EXISTS (
        SELECT 1
        FROM sim_rans_polar_promotion_points promotion_point
        WHERE promotion_point.promotion_id = promotion.id
      )
      AND NOT EXISTS (
        SELECT 1
        FROM sim_rans_polar_promotion_points promotion_point
        JOIN sim_precalc_obligations obligation
          ON obligation.id = promotion_point.obligation_id
        WHERE promotion_point.promotion_id = promotion.id
          AND obligation.state NOT IN ('satisfied', 'blocked', 'cancelled')
      )
      AND EXISTS (
        SELECT 1
        FROM sim_jobs child
        WHERE child.parent_job_id = parent.id
          AND child.request_payload ->> 'conditionalPromotionId' = promotion.id::text
      )
      AND NOT EXISTS (
        SELECT 1
        FROM sim_jobs child
        WHERE child.parent_job_id = parent.id
          AND child.request_payload ->> 'conditionalPromotionId' = promotion.id::text
          AND (
            child.status NOT IN ('done', 'failed', 'cancelled')
            OR NOT EXISTS (
              SELECT 1
              FROM sync_remote_result_deliveries child_terminal
              WHERE child_terminal.promise_id = promotion.sync_promise_id
                AND child_terminal.sim_job_id = child.id
                AND child_terminal.result_id IS NULL
                AND child_terminal.state IN ('delivered', 'superseded', 'blocked')
            )
          )
      )
      AND NOT EXISTS (
        SELECT 1
        FROM sync_remote_result_deliveries parent_terminal
        WHERE parent_terminal.promise_id = promotion.sync_promise_id
          AND parent_terminal.sim_job_id = parent.id
          AND parent_terminal.result_id IS NULL
          AND parent_terminal.state IN ('delivered', 'superseded', 'blocked')
      )
    ORDER BY parent."createdAt", parent.id
    LIMIT 250
  `)) as unknown as Array<{ job_id: string; promise_id: string }>;

  for (const candidate of candidates) {
    await markRemoteJobDeliveryTerminal(
      db,
      candidate.promise_id,
      candidate.job_id,
      "superseded",
      "superseded after conditional whole-polar preliminary URANS replacement settled",
    );
  }
  return candidates.length;
}

async function settleSuccessfulRemoteResultDelivery(
  db: DB,
  settings: Settings,
  claim: DeliveryClaim,
  promiseId: string,
  job: typeof simJobs.$inferSelect,
  result: typeof results.$inferSelect,
  resultAttemptId: string,
  signedReceipt: SignedHubBindingReceipt,
): Promise<"delivered" | "superseded"> {
  const revisionId = job.simulationPresetRevisionId;
  if (!revisionId)
    throw new Error(`remote job ${job.id} has no immutable setup revision`);
  return db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    const pointRows = (await tx.execute(sql`
      SELECT promise_point.id
      FROM sync_sweep_promises promise
      JOIN sync_sweep_promise_points promise_point
        ON promise_point.promise_id = promise.id
      WHERE promise.id = ${promiseId}
        AND ${legacyPromiseDestinationSql("promise")}
        AND promise_point.airfoil_id = ${job.airfoilId}
        AND promise_point.simulation_preset_revision_id = ${revisionId}
        AND promise_point.aoa_deg = ${result.aoaDeg}
        AND promise_point.status IN ('active', 'expired', 'fulfilled')
      ORDER BY promise.id, promise_point.id
      FOR UPDATE OF promise, promise_point
    `)) as unknown as Array<{ id: string }>;
    if (pointRows.length !== 1) {
      throw new Error(
        `remote result ${result.id} at ${result.aoaDeg}° is outside mirrored promise ${promiseId}`,
      );
    }
    const [promotion] = await tx
      .select({ id: simRansPolarPromotions.id })
      .from(simRansPolarPromotions)
      .where(
        and(
          eq(simRansPolarPromotions.parentJobId, job.id),
          eq(simRansPolarPromotions.revisionId, revisionId),
          eq(simRansPolarPromotions.syncPromiseId, promiseId),
        ),
      )
      .limit(1);
    const now = new Date();
    const [delivery] = await tx
      .select({
        id: syncRemoteResultDeliveries.id,
        state: syncRemoteResultDeliveries.state,
      })
      .from(syncRemoteResultDeliveries)
      .where(eq(syncRemoteResultDeliveries.id, claim.id))
      .for("update")
      .limit(1);
    const bundles = await tx
      .select()
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultId, result.id),
          eq(solverEvidenceArtifacts.resultAttemptId, resultAttemptId),
          eq(solverEvidenceArtifacts.kind, "engine_bundle"),
        ),
      );
    if (bundles.length !== 1)
      throw new Error(
        `remote result ${result.id} cannot bind one exact local engine bundle`,
      );
    const hubBaseUrl = syncBase(settings);
    const bundle = bundles[0]!;
    const remoteReference = {
      localKind: "evidence_artifact",
      localRowId: bundle.id,
      localStorageKey: bundle.storageKey,
      resultId: result.id,
      resultAttemptId,
      sourceInstanceId: null,
      sourceInstanceName: "authoritative remote solver hub",
      remoteResultId: signedReceipt.receipt.canonical.resultId,
      remoteArtifactId: signedReceipt.receipt.canonical.artifactId,
      remoteDownloadUrl: new URL(
        `/api/sync/v1/evidence-uploads/${signedReceipt.receipt.brokeredUploadId}/download`,
        hubBaseUrl,
      ).toString(),
      remoteRenderUrl: null,
      sha256: signedReceipt.receipt.remote.storedSha256,
      byteSize: signedReceipt.receipt.remote.storedByteSize,
      mimeType: "application/zstd",
      availability: "remote_only" as const,
      cachedStorageKey: null,
      metadata: {
        source: "remote-solver-hub",
        authMode: "remote_solver_token",
        hubBaseUrl,
        registeredSolverId: settings.remoteSolverRegisteredId,
        brokeredUploadId: signedReceipt.receipt.brokeredUploadId,
        bucket: signedReceipt.receipt.remote.bucket,
        objectKey: signedReceipt.receipt.remote.objectKey,
        generation: signedReceipt.receipt.remote.generation,
        crc32c: signedReceipt.receipt.remote.crc32c,
      },
    };
    const [insertedRemoteReference] = await tx
      .insert(remoteAssetReferences)
      .values(remoteReference)
      .onConflictDoNothing()
      .returning({ id: remoteAssetReferences.id });
    if (!insertedRemoteReference) {
      const [existingRemoteReference] = await tx
        .select()
        .from(remoteAssetReferences)
        .where(eq(remoteAssetReferences.localStorageKey, bundle.storageKey))
        .limit(1);
      const immutable = (value: Record<string, unknown>) => ({
        localKind: value.localKind,
        localRowId: value.localRowId ?? null,
        localStorageKey: value.localStorageKey,
        resultId: value.resultId ?? null,
        resultAttemptId: value.resultAttemptId ?? null,
        sourceInstanceId: value.sourceInstanceId ?? null,
        sourceInstanceName: value.sourceInstanceName ?? null,
        remoteResultId: value.remoteResultId ?? null,
        remoteArtifactId: value.remoteArtifactId ?? null,
        remoteDownloadUrl: value.remoteDownloadUrl,
        remoteRenderUrl: value.remoteRenderUrl ?? null,
        sha256: value.sha256 ?? null,
        byteSize: value.byteSize ?? null,
        mimeType: value.mimeType,
        metadata: value.metadata ?? {},
      });
      if (
        !existingRemoteReference ||
        canonicalJson(
          immutable(
            existingRemoteReference as unknown as Record<string, unknown>,
          ),
        ) !==
          canonicalJson(
            immutable(remoteReference as unknown as Record<string, unknown>),
          )
      )
        throw new Error(
          `remote result ${result.id} replayed a different hub archive reference`,
        );
    }
    const receiptCanonical = canonicalJson(signedReceipt.receipt);
    const [insertedReceipt] = await tx
      .insert(syncRemoteHubBindingReceipts)
      .values({
        deliveryId: claim.id,
        promiseId,
        simJobId: job.id,
        resultId: result.id,
        resultAttemptId,
        aoaDeg: result.aoaDeg,
        brokeredUploadId: signedReceipt.receipt.brokeredUploadId,
        receiptCanonical,
        receipt: signedReceipt.receipt as unknown as Record<string, unknown>,
        receiptHmac: signedReceipt.receiptHmac,
        receivedAt: now,
        reclaimNextAttemptAt: now,
        updatedAt: now,
      })
      .onConflictDoNothing()
      .returning({ id: syncRemoteHubBindingReceipts.id });
    if (!insertedReceipt) {
      const [existingReceipt] = await tx
        .select()
        .from(syncRemoteHubBindingReceipts)
        .where(
          and(
            eq(syncRemoteHubBindingReceipts.promiseId, promiseId),
            eq(syncRemoteHubBindingReceipts.resultAttemptId, resultAttemptId),
          ),
        )
        .limit(1);
      if (
        !existingReceipt ||
        existingReceipt.deliveryId !== claim.id ||
        existingReceipt.simJobId !== job.id ||
        existingReceipt.resultId !== result.id ||
        existingReceipt.aoaDeg !== result.aoaDeg ||
        existingReceipt.brokeredUploadId !==
          signedReceipt.receipt.brokeredUploadId ||
        existingReceipt.receiptCanonical !== receiptCanonical ||
        existingReceipt.receiptHmac !== signedReceipt.receiptHmac
      ) {
        throw new Error(
          `remote result ${result.id} replayed a different immutable hub binding receipt`,
        );
      }
    }
    if (promotion) {
      if (delivery?.state === "superseded") return "superseded";
      const superseded = await tx
        .update(syncRemoteResultDeliveries)
        .set({
          state: "superseded",
          nextAttemptAt: now,
          claimToken: null,
          claimedAt: null,
          claimExpiresAt: null,
          lastHttpStatus: 200,
          lastError:
            "late RANS delivery superseded by conditional whole-polar preliminary URANS promotion",
          remoteConflictIds: [],
          deliveredAt: null,
          updatedAt: now,
        })
        .where(
          and(
            eq(syncRemoteResultDeliveries.id, claim.id),
            eq(syncRemoteResultDeliveries.state, "pushing"),
            eq(syncRemoteResultDeliveries.claimToken, claim.token),
            gt(syncRemoteResultDeliveries.claimExpiresAt, now),
          ),
        )
        .returning({ id: syncRemoteResultDeliveries.id });
      await assertSingleDeliverySettlement(superseded, claim);
      return "superseded";
    }
    await tx
      .update(syncSweepPromisePoints)
      .set({
        status: "fulfilled",
        resultId: result.id,
        resultAttemptId,
        updatedAt: now,
      })
      .where(eq(syncSweepPromisePoints.id, pointRows[0]!.id));
    const delivered = await tx
      .update(syncRemoteResultDeliveries)
      .set({
        state: "delivered",
        claimToken: null,
        claimedAt: null,
        claimExpiresAt: null,
        lastHttpStatus: 200,
        lastError: null,
        remoteConflictIds: [],
        deliveredAt: now,
        updatedAt: now,
      })
      .where(
        and(
          eq(syncRemoteResultDeliveries.id, claim.id),
          eq(syncRemoteResultDeliveries.state, "pushing"),
          eq(syncRemoteResultDeliveries.claimToken, claim.token),
          gt(syncRemoteResultDeliveries.claimExpiresAt, now),
        ),
      )
      .returning({ id: syncRemoteResultDeliveries.id });
    await assertSingleDeliverySettlement(delivered, claim);
    return "delivered";
  });
}

/** Complete an upstream promise only after the local durable mirror proves
 * every promised physical point was accepted by /polars. The helper is also
 * called from later ticks, so a process death after the last point stamp but
 * before /complete is recoverable without replaying solver work. */
async function completeMirroredPromiseIfReady(
  db: DB,
  settings: Settings,
  promiseId: string,
  localJobId: string | null,
): Promise<boolean> {
  const [coverage] = (await db.execute(sql`
    SELECT remote_promise.id,
           remote_promise.status,
           remote_promise.aoa_count::int AS aoa_count,
           count(promise_point.id)::int AS point_count,
           COALESCE(bool_and(promise_point.status IN ('fulfilled', 'cancelled')), false) AS all_fulfilled
    FROM sync_sweep_promises remote_promise
    LEFT JOIN sync_sweep_promise_points promise_point
      ON promise_point.promise_id = remote_promise.id
    WHERE remote_promise.id = ${promiseId}
      AND remote_promise.status IN ('active', 'expired', 'fulfilled')
      AND remote_promise.source_base_url = ${syncBase(settings)}
      AND remote_promise.request_payload ->> 'remoteSolver' = 'true'
      AND ${remotePromiseOwnerSql(settings, "remote_promise")}
      AND ${legacyPromiseDestinationSql("remote_promise")}
    GROUP BY remote_promise.id, remote_promise.status, remote_promise.aoa_count
  `)) as unknown as Array<{
    id: string;
    status: string;
    aoa_count: number;
    point_count: number;
    all_fulfilled: boolean;
  }>;
  if (!coverage) return false;
  if (coverage.status === "fulfilled") return true;
  if (
    coverage.aoa_count <= 0 ||
    coverage.point_count !== coverage.aoa_count ||
    !coverage.all_fulfilled
  )
    return false;

  const response = await fetch(
    `${syncBase(settings)}/sweeps/${promiseId}/complete`,
    {
      method: "POST",
      signal: AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
      headers: headers(settings),
      body: JSON.stringify({
        localJobId,
        pushedAt: new Date().toISOString(),
      }),
    },
  );
  if (!response.ok) {
    if (response.status === 409) {
      const payload = (await response.json().catch(() => null)) as {
        error?: unknown;
      } | null;
      if (
        typeof payload?.error === "string" &&
        payload.error.includes("cancelled")
      ) {
        await db.transaction(async (rawTx) => {
          const tx = rawTx as unknown as DB;
          const [cancelled] = await tx
            .update(syncSweepPromises)
            .set({
              status: "cancelled",
              cancelledAt: new Date(),
              updatedAt: new Date(),
            })
            .where(
              and(
                eq(syncSweepPromises.id, promiseId),
                legacyPromiseDestinationSql(),
              ),
            )
            .returning({ id: syncSweepPromises.id });
          if (!cancelled) return;
          await tx
            .update(syncSweepPromisePoints)
            .set({ status: "cancelled", updatedAt: new Date() })
            .where(
              and(
                eq(syncSweepPromisePoints.promiseId, promiseId),
                eq(syncSweepPromisePoints.status, "active"),
              ),
            );
        });
        return false;
      }
    }
    throw new Error(`remote promise completion failed (${response.status})`);
  }
  const fulfilledAt = new Date();
  const [fulfilled] = await db
    .update(syncSweepPromises)
    .set({
      status: "fulfilled",
      fulfilledAt,
      updatedAt: fulfilledAt,
    })
    .where(
      and(
        eq(syncSweepPromises.id, promiseId),
        legacyPromiseDestinationSql(),
        inArray(syncSweepPromises.status, ["active", "expired", "fulfilled"]),
      ),
    )
    .returning({ id: syncSweepPromises.id });
  return Boolean(fulfilled);
}

const MAX_READY_PROMISE_COMPLETIONS_PER_TICK = 16;

async function readyMirroredPromiseIds(
  db: DB,
  settings: Settings,
  limit = MAX_READY_PROMISE_COMPLETIONS_PER_TICK,
): Promise<string[]> {
  const rows = (await db.execute(sql`
    SELECT remote_promise.id
    FROM sync_sweep_promises remote_promise
    WHERE remote_promise.status IN ('active', 'expired')
      AND remote_promise.source_base_url = ${syncBase(settings)}
      AND remote_promise.request_payload ->> 'remoteSolver' = 'true'
      AND ${remotePromiseOwnerSql(settings, "remote_promise")}
      AND ${legacyPromiseDestinationSql("remote_promise")}
      AND remote_promise.aoa_count > 0
      AND (
        SELECT count(*)::int
        FROM sync_sweep_promise_points promise_point
        WHERE promise_point.promise_id = remote_promise.id
      ) = remote_promise.aoa_count
      AND NOT EXISTS (
        SELECT 1
        FROM sync_sweep_promise_points promise_point
        WHERE promise_point.promise_id = remote_promise.id
          AND promise_point.status NOT IN ('fulfilled', 'cancelled')
      )
    ORDER BY remote_promise."createdAt", remote_promise.id
    LIMIT ${Math.max(1, Math.min(Math.trunc(limit), MAX_READY_PROMISE_COMPLETIONS_PER_TICK))}
    `)) as unknown as Array<{ id: string }>;
  return rows.map((row) => row.id);
}

interface VerifiedCheckpointPointer {
  schemaVersion: 1;
  format: "tar+zstd";
  bucket: string;
  objectKey: string;
  generation: string;
  storedSha256: string;
  storedSize: number;
  tarSha256: string;
  tarSize: number;
  crc32c: string;
  zstdLevel: number;
  createdAt: string;
}

function exactVerifiedCheckpointPointer(
  response: Record<string, unknown>,
  request: {
    storedSha256: string;
    storedByteSize: number;
    tarSha256: string;
    tarByteSize: number;
    zstdLevel: number;
  },
): { uploadId: string; remote: VerifiedCheckpointPointer } {
  const remote =
    response.remote &&
    typeof response.remote === "object" &&
    !Array.isArray(response.remote)
      ? (response.remote as Record<string, unknown>)
      : null;
  if (
    typeof response.id !== "string" ||
    !["verified", "bound"].includes(String(response.state)) ||
    !remote ||
    remote.schemaVersion !== 1 ||
    remote.format !== "tar+zstd" ||
    typeof remote.bucket !== "string" ||
    !remote.bucket ||
    typeof remote.objectKey !== "string" ||
    remote.objectKey !==
      `solver-evidence/v1/sha256/${request.storedSha256.slice(0, 2)}/${request.storedSha256}.tar.zst` ||
    remote.storedSha256 !== request.storedSha256 ||
    remote.storedSize !== request.storedByteSize ||
    remote.tarSha256 !== request.tarSha256 ||
    remote.tarSize !== request.tarByteSize ||
    remote.zstdLevel !== request.zstdLevel ||
    typeof remote.generation !== "string" ||
    !/^[1-9][0-9]{0,19}$/.test(remote.generation) ||
    BigInt(remote.generation) > 18_446_744_073_709_551_615n ||
    typeof remote.crc32c !== "string" ||
    !/^[A-Za-z0-9+/]{6}==$/.test(remote.crc32c) ||
    typeof remote.createdAt !== "string" ||
    !Number.isFinite(Date.parse(remote.createdAt))
  ) {
    throw new Error(
      "remote checkpoint broker did not return one exact verified generation",
    );
  }
  return {
    uploadId: response.id,
    remote: remote as unknown as VerifiedCheckpointPointer,
  };
}

async function activeRemotePrecalcObligationIds(
  db: DB,
  settings: Settings,
): Promise<Array<{ obligationId: string; promiseId: string }>> {
  const rows = (await db.execute(sql`
    SELECT obligation.id AS obligation_id,
           remote_promise.id AS promise_id
    FROM sync_sweep_promises remote_promise
    JOIN sync_sweep_promise_points promise_point
      ON promise_point.promise_id = remote_promise.id
    JOIN sim_precalc_obligations obligation
      ON obligation.airfoil_id = promise_point.airfoil_id
     AND obligation.revision_id =
       promise_point.simulation_preset_revision_id
     AND obligation.aoa_deg = promise_point.aoa_deg
    WHERE remote_promise.status = 'active'
      AND remote_promise."expiresAt" > now()
      AND promise_point.status = 'active'
      AND obligation.state = 'pending'
      AND remote_promise.source_base_url = ${syncBase(settings)}
      AND remote_promise.request_payload ->> 'remoteSolver' = 'true'
      AND ${remotePromiseOwnerSql(settings, "remote_promise")}
    ORDER BY obligation.id, remote_promise.id
    LIMIT 100
  `)) as unknown as Array<{
    obligation_id: string;
    promise_id: string;
  }>;
  return rows.map((row) => ({
    obligationId: row.obligation_id,
    promiseId: row.promise_id,
  }));
}

/**
 * Broker one rejected-but-restartable PRECALC checkpoint without publishing a
 * polar point or fulfilling its remote promise. The hub authenticates every
 * manifest member from the exact GCS generation before returning `verified`;
 * only then may the local immutable archive ledger make the same-case
 * continuation eligible.
 */
export async function processRestartableRemotePrecalcCheckpoint(
  db: DB,
  engine: EngineClient,
  settings: Settings,
): Promise<boolean> {
  const ownership = await activeRemotePrecalcObligationIds(db, settings);
  if (!ownership.length) return false;
  const promisesByObligation = new Map(
    ownership.map((row) => [row.obligationId, row.promiseId]),
  );
  const candidates = await precalcCheckpointCandidatesForObligations(
    db,
    ownership.map((row) => row.obligationId),
  );
  let firstError: unknown = null;
  for (const candidate of candidates) {
    const promiseId = promisesByObligation.get(candidate.obligationId);
    if (!promiseId) continue;
    if (
      await isExactRestartablePrecalcAttempt(
        db,
        candidate.resultId,
        candidate.resultAttemptId,
      )
    ) {
      continue;
    }
    let transferLease: RemotePromiseTransferLease | null = null;
    try {
      const [storedAttempt] = await db
        .select()
        .from(resultAttempts)
        .where(
          and(
            eq(resultAttempts.id, candidate.resultAttemptId),
            eq(resultAttempts.resultId, candidate.resultId),
          ),
        )
        .limit(1);
      const attempt = storedAttempt && await readSweeperAttemptEvidence(db, storedAttempt);
      const attemptEvidence =
        attempt?.evidencePayload &&
        typeof attempt.evidencePayload === "object" &&
        !Array.isArray(attempt.evidencePayload)
          ? (attempt.evidencePayload as Record<string, unknown>)
          : {};
      if (
        !attempt ||
        !attempt.engineJobId ||
        !attempt.engineCaseSlug ||
        !hasPrecalcContinuationWarning(attempt.qualityWarnings) ||
        attemptEvidence.fidelity !== "urans_precalc"
      ) {
        throw new Error(
          `restartable checkpoint ${candidate.resultAttemptId} changed immutable PRECALC identity`,
        );
      }
      const artifacts = await db
        .select()
        .from(solverEvidenceArtifacts)
        .where(
          and(
            eq(solverEvidenceArtifacts.resultId, candidate.resultId),
            eq(
              solverEvidenceArtifacts.resultAttemptId,
              candidate.resultAttemptId,
            ),
          ),
        )
        .orderBy(solverEvidenceArtifacts.createdAt, solverEvidenceArtifacts.id);
      const manifests = artifacts.filter(
        (artifact) => artifact.kind === "manifest",
      );
      const localBundles = artifacts.filter(
        (artifact) =>
          artifact.kind === "engine_bundle" &&
          (artifact.metadata as Record<string, unknown> | null)
            ?.storageBackend !== "gcs",
      );
      if (manifests.length !== 1 || localBundles.length !== 1) {
        throw new Error(
          `restartable checkpoint ${candidate.resultAttemptId} requires one manifest and one local engine bundle`,
        );
      }
      const manifest = manifests[0]!;
      const bundle = localBundles[0]!;
      const bundleMetadata =
        bundle.metadata &&
        typeof bundle.metadata === "object" &&
        !Array.isArray(bundle.metadata)
          ? (bundle.metadata as Record<string, unknown>)
          : {};
      const tarSha256 =
        typeof bundleMetadata.uncompressedTarSha256 === "string"
          ? bundleMetadata.uncompressedTarSha256.toLowerCase()
          : "";
      const tarByteSize = Number(bundleMetadata.uncompressedTarByteSize ?? 0);
      const zstdLevel = Number(bundleMetadata.zstdLevel ?? 0);
      const bundledFileCount = Number(bundleMetadata.bundledFileCount ?? 0);
      if (
        !/^[0-9a-f]{64}$/i.test(bundle.sha256) ||
        !/^[0-9a-f]{64}$/.test(tarSha256) ||
        bundle.byteSize <= 0 ||
        !Number.isSafeInteger(tarByteSize) ||
        tarByteSize <= 0 ||
        !Number.isInteger(zstdLevel) ||
        zstdLevel < 1 ||
        zstdLevel > 22 ||
        !Number.isSafeInteger(bundledFileCount) ||
        bundledFileCount <= 0 ||
        !/^[0-9a-f]{64}$/i.test(manifest.sha256) ||
        manifest.byteSize <= 0
      ) {
        throw new Error(
          `restartable checkpoint ${candidate.resultAttemptId} lacks exact archive identity`,
        );
      }
      const manifestBytes = await readFile(
        join(MEDIA_DIR, manifest.storageKey),
      );
      if (
        manifestBytes.byteLength !== manifest.byteSize ||
        createHash("sha256").update(manifestBytes).digest("hex") !==
          manifest.sha256.toLowerCase()
      ) {
        throw new Error(
          `restartable checkpoint ${candidate.resultAttemptId} manifest bytes changed`,
        );
      }
      const parsed = parseEvidenceManifest(manifestBytes);
      if (
        parsed.bundled.length !== bundledFileCount ||
        parsed.memberSet.length !== bundledFileCount + 1
      ) {
        throw new Error(
          `restartable checkpoint ${candidate.resultAttemptId} manifest member count changed`,
        );
      }
      const evidenceBase = exactEvidenceBase(bundleMetadata.evidenceBase);
      const brokerRequest = {
        idempotencyKey: brokeredEvidenceIdempotencyKey(promiseId, attempt.id),
        promiseId,
        remoteResultId: candidate.resultId,
        remoteResultAttemptId: attempt.id,
        aoaDeg: candidate.aoaDeg,
        engineJobId: attempt.engineJobId,
        engineCaseSlug: attempt.engineCaseSlug,
        storedSha256: bundle.sha256.toLowerCase(),
        storedByteSize: bundle.byteSize,
        tarSha256,
        tarByteSize,
        manifestSha256: manifest.sha256.toLowerCase(),
        manifestByteSize: manifest.byteSize,
        zstdLevel,
        bundledFileCount,
      };
      transferLease = await startRemotePromiseTransferLease(
        db,
        engine,
        settings,
        promiseId,
        () => touchHeartbeat(db),
      );
      await setStatus(db, "pushing", null);
      let brokerResponse = (await fetch(
        `${syncBase(settings)}/evidence-uploads`,
        {
          method: "POST",
          signal: AbortSignal.any([
            AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
            transferLease.signal,
          ]),
          headers: headers(settings),
          body: JSON.stringify(brokerRequest),
        },
      ).then(async (response) => {
        const payload = (await response.json().catch(() => null)) as Record<
          string,
          unknown
        > | null;
        if (!response.ok || !payload)
          throw new Error(
            `remote checkpoint broker request failed (${response.status})`,
          );
        return payload;
      })) as Record<string, unknown>;
      if (brokerResponse.state === "issued") {
        if (
          typeof brokerResponse.id !== "string" ||
          typeof brokerResponse.uploadUrl !== "string" ||
          typeof brokerResponse.bucket !== "string" ||
          typeof brokerResponse.objectKey !== "string"
        ) {
          throw new Error(
            "remote checkpoint broker omitted its upload capability",
          );
        }
        const generation = await uploadBrokeredEvidenceFile(
          brokerResponse.uploadUrl,
          {
            bucket: brokerResponse.bucket,
            objectKey: brokerResponse.objectKey,
          },
          bundle.storageKey,
          bundle.byteSize,
          async () => {
            transferLease?.throwIfFailed();
            await touchHeartbeat(db);
          },
          transferLease.signal,
        );
        brokerResponse = await fetch(
          `${syncBase(settings)}/evidence-uploads/${brokerResponse.id}/verify`,
          {
            method: "POST",
            signal: AbortSignal.any([
              AbortSignal.timeout(REMOTE_PUSH_ABSOLUTE_TIMEOUT_MS),
              transferLease.signal,
            ]),
            headers: headers(settings),
            body: JSON.stringify({ generation }),
          },
        ).then(async (response) => {
          const payload = (await response.json().catch(() => null)) as Record<
            string,
            unknown
          > | null;
          if (!response.ok || !payload)
            throw new Error(
              `remote checkpoint verification failed (${response.status})`,
            );
          return payload;
        });
      }
      const verified = exactVerifiedCheckpointPointer(
        brokerResponse,
        brokerRequest,
      );
      transferLease.throwIfFailed();

      await db.transaction(async (rawTx) => {
        const tx = rawTx as unknown as DB;
        const gcsMetadata = {
          ...bundleMetadata,
          storageBackend: "gcs",
          bucket: verified.remote.bucket,
          objectKey: verified.remote.objectKey,
          generation: verified.remote.generation,
          crc32c: verified.remote.crc32c,
          tarSha256: brokerRequest.tarSha256,
          tarByteSize: String(brokerRequest.tarByteSize),
          manifestSha256: brokerRequest.manifestSha256,
          manifestByteSize: String(brokerRequest.manifestByteSize),
          brokeredCheckpointUploadId: verified.uploadId,
        };
        const gcsBundleValues = {
          resultId: bundle.resultId,
          resultAttemptId: bundle.resultAttemptId,
          airfoilId: bundle.airfoilId,
          simJobId: bundle.simJobId,
          engineJobId: bundle.engineJobId,
          engineCaseSlug: bundle.engineCaseSlug,
          methodKey: bundle.methodKey,
          solverImplementationId: bundle.solverImplementationId,
          solverRuntimeBuildId: bundle.solverRuntimeBuildId,
          aoaDeg: bundle.aoaDeg,
          kind: "engine_bundle" as const,
          field: bundle.field,
          role: bundle.role,
          storageKey: verified.remote.objectKey,
          mimeType: "application/zstd",
          sha256: brokerRequest.storedSha256,
          byteSize: brokerRequest.storedByteSize,
          engineUrl: bundle.engineUrl,
          metadata: gcsMetadata,
        };
        const [inserted] = await tx
          .insert(solverEvidenceArtifacts)
          .values(gcsBundleValues)
          .onConflictDoNothing()
          .returning();
        let gcsBundle = inserted;
        if (!gcsBundle) {
          [gcsBundle] = await tx
            .select()
            .from(solverEvidenceArtifacts)
            .where(
              and(
                eq(
                  solverEvidenceArtifacts.resultAttemptId,
                  candidate.resultAttemptId,
                ),
                eq(solverEvidenceArtifacts.kind, "engine_bundle"),
                eq(
                  solverEvidenceArtifacts.storageKey,
                  verified.remote.objectKey,
                ),
                eq(solverEvidenceArtifacts.sha256, brokerRequest.storedSha256),
              ),
            )
            .limit(1);
        }
        if (
          !gcsBundle ||
          gcsBundle.resultId !== candidate.resultId ||
          canonicalJson(gcsBundle.metadata) !== canonicalJson(gcsMetadata)
        ) {
          throw new Error(
            `restartable checkpoint ${candidate.resultAttemptId} GCS artifact identity changed`,
          );
        }
        await registerVerifiedBrokeredEvidenceArchive(tx, {
          resultId: candidate.resultId,
          resultAttemptId: candidate.resultAttemptId,
          sourceArtifactId: gcsBundle.id,
          manifestArtifactId: manifest.id,
          evidenceBase,
          identity: {
            bucket: verified.remote.bucket,
            objectKey: verified.remote.objectKey,
            generation: verified.remote.generation,
            crc32c: verified.remote.crc32c,
            storedSha256: brokerRequest.storedSha256,
            storedByteSize: brokerRequest.storedByteSize,
            tarSha256: brokerRequest.tarSha256,
            tarByteSize: brokerRequest.tarByteSize,
            manifestSha256: brokerRequest.manifestSha256,
            manifestByteSize: brokerRequest.manifestByteSize,
            zstdLevel: brokerRequest.zstdLevel,
            bundledFileCount: brokerRequest.bundledFileCount,
            verifiedAt: new Date(verified.remote.createdAt),
          },
          memberSet: parsed.memberSet,
        });
      });
      const leaseFailure = await transferLease.stop();
      transferLease = null;
      if (leaseFailure) throw leaseFailure;
      if (
        !(await isExactRestartablePrecalcAttempt(
          db,
          candidate.resultId,
          candidate.resultAttemptId,
        ))
      ) {
        throw new Error(
          `restartable checkpoint ${candidate.resultAttemptId} failed its post-registration trust gate`,
        );
      }
      await setStatus(db, "idle", null, {
        remoteSolverLastPushAt: new Date(),
      });
      return true;
    } catch (error) {
      if (!firstError) firstError = error;
    } finally {
      if (transferLease) await transferLease.stop();
    }
  }
  if (firstError) throw firstError;
  return false;
}

export async function deliverNextProgressiveWorkerArchive(
  db: DB,
  engine: EngineClient,
  options: { signal?: AbortSignal } = {},
): Promise<boolean> {
  const { signal } = options;
  signal?.throwIfAborted();
  const claim = await claimProgressiveWorkerArchive(db);
  if (!claim) return false;
  try {
    return await withWorkerReportDeliveryReads(db, () => {
      const timeoutMs = progressiveArchiveClaimReadTimeout(claim);
      const deliver = () => deliverClaimedProgressiveWorkerArchive(db, engine, signal, claim);
      return timeoutMs === undefined ? deliver() : withProgressiveReportReadTimeout(timeoutMs, deliver);
    }, { signal, observe: measureRemoteReconciliationStep });
  } catch (error) {
    // Join the transfer, renewals and supervised readers before releasing only
    // this token. Even a stop during acquisition may have committed the claim.
    await settleProgressiveWorkerArchiveClaim(db, claim, error ?? new Error("Progressive archive delivery interrupted"));
    return false;
  }
}

async function deliverClaimedProgressiveWorkerArchive(
  db: DB,
  engine: EngineClient,
  signal: AbortSignal | undefined,
  claim: NonNullable<Awaited<ReturnType<typeof claimProgressiveWorkerArchive>>>,
): Promise<boolean> {
  let transferLease: RemotePromiseTransferLease | null = null;
  try {
    signal?.throwIfAborted();
    const [settings] = await db
      .select()
      .from(syncApiSettings)
      .where(eq(syncApiSettings.id, 1));
    const [storedAttempt] = await db
      .select()
      .from(resultAttempts)
      .where(eq(resultAttempts.id, claim.resultAttemptId));
    const [job] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, claim.executionId));
    const promiseId = (job?.requestPayload as Record<string, unknown> | null)
      ?.syncPromiseId;
    if (
      !settings?.upstreamBaseUrl ||
      !settings.remoteSolverAuthToken ||
      !settings.remoteSolverRegisteredId ||
      !storedAttempt?.resultId ||
      storedAttempt.simJobId !== claim.executionId ||
      storedAttempt.engineJobId !== claim.executionId ||
      typeof promiseId !== "string"
    )
      throw new Error("Progressive archive source ownership is unavailable");
    const attempt = { ...await readSweeperAttemptEvidence(db, storedAttempt), resultId: storedAttempt.resultId };
    const progressiveEvidence = await progressiveWorkerEvidenceReference(
      db,
      claim.executionId,
      attempt.id,
    );
    if (
      progressiveEvidence.pointContentSignature !== claim.pointContentSignature
    )
      throw new Error(
        "Progressive archive claim differs from its retained source",
      );
    const artifacts = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultId, attempt.resultId),
          eq(solverEvidenceArtifacts.resultAttemptId, attempt.id),
          eq(solverEvidenceArtifacts.engineJobId, claim.executionId),
          sql`${solverEvidenceArtifacts.engineCaseSlug} IS NOT DISTINCT FROM ${attempt.engineCaseSlug}`,
        ),
      );
    const manifests = artifacts.filter(
      (artifact) => artifact.kind === "manifest",
    );
    const bundles = artifacts.filter(
      (artifact) => artifact.kind === "engine_bundle",
    );
    if (manifests.length !== 1 || bundles.length !== 1)
      throw new Error(
        "Progressive archive requires one exact manifest and one engine bundle",
      );
    const manifest = manifests[0]!;
    const bundle = bundles[0]!;
    const metadata = (bundle.metadata ?? {}) as Record<string, unknown>;
    const source = {
      solverId: settings.remoteSolverRegisteredId,
      promiseId,
      engineJobId: claim.executionId,
      aoaDeg: attempt.aoaDeg,
      engineCaseSlug: attempt.engineCaseSlug,
      remoteResultId: attempt.resultId,
      remoteResultAttemptId: attempt.id,
      progressiveEvidence,
    };
    const brokerRequest = {
      ...source,
      idempotencyKey: brokeredEvidenceIdempotencyKey(promiseId, attempt.id),
      storedSha256: bundle.sha256.toLowerCase(),
      storedByteSize: bundle.byteSize,
      tarSha256: String(metadata.uncompressedTarSha256 ?? "").toLowerCase(),
      tarByteSize: Number(metadata.uncompressedTarByteSize ?? 0),
      manifestSha256: manifest.sha256.toLowerCase(),
      manifestByteSize: manifest.byteSize,
      zstdLevel: Number(metadata.zstdLevel ?? 0),
      bundledFileCount: Number(metadata.bundledFileCount ?? 0),
    };
    if (
      ![
        brokerRequest.storedSha256,
        brokerRequest.tarSha256,
        brokerRequest.manifestSha256,
      ].every((hash) => /^[a-f0-9]{64}$/.test(hash)) ||
      ![
        brokerRequest.storedByteSize,
        brokerRequest.tarByteSize,
        brokerRequest.manifestByteSize,
        brokerRequest.bundledFileCount,
      ].every((size) => Number.isSafeInteger(size) && size > 0) ||
      !Number.isInteger(brokerRequest.zstdLevel) ||
      brokerRequest.zstdLevel < 1 ||
      brokerRequest.zstdLevel > 22
    )
      throw new Error(
        "Progressive archive lacks its exact stored and uncompressed identities",
      );
    const uploads: StreamUpload[] = [
      {
        fieldName: "evidence_manifest",
        storageKey: manifest.storageKey,
        mimeType: manifest.mimeType,
        sha256: manifest.sha256,
        byteSize: manifest.byteSize,
      },
    ];
    const sourceFailure = async (error: unknown): Promise<never> => {
      signal?.throwIfAborted();
      if (!(error instanceof RemoteMultipartSourceError) ||
          job?.status !== "cancelled" || job.engineState !== "cancelled") throw error;
      throw await classifyArchiveSourceFailure(
        error, MEDIA_DIR, brokerRequest, metadata.evidenceBase, manifest.storageKey, bundle.storageKey,
      );
    };
    signal?.throwIfAborted();
    await preflightMultipartUploads(uploads, signal).catch(sourceFailure);
    signal?.throwIfAborted();
    transferLease = await startRemotePromiseTransferLease(
      db,
      engine,
      settings,
      promiseId,
      () => renewProgressiveWorkerArchiveClaim(db, claim),
      { renewUpstreamPromise: false },
    );
    const lease = transferLease;
    const transferSignal = signal ? AbortSignal.any([lease.signal, signal]) : lease.signal;
    const admitted = archiveAdmissionRetry({ signal: transferSignal, throwIfFailed: () => lease.throwIfFailed() });
    const request = async (step: "issue" | "verify" | "custody", path: string, payload: unknown, timeout: number) => {
      const requestSignal = AbortSignal.any([transferSignal, AbortSignal.timeout(timeout)]);
      const body = JSON.stringify(payload);
      return admitted(async () => {
        const response = await fetch(`${syncBase(settings)}${path}`, {
          method: "POST",
          headers: headers(settings),
          body,
          signal: requestSignal,
        });
        await checkArchiveAdmission(response, step);
        const data = (await response.json().catch(() => null)) as Record<string, unknown> | null;
        requestSignal.throwIfAborted();
        if (!response.ok || !data) {
          throw new Error(`Progressive archive broker ${step} failed (${response.status})`);
        }
        return data;
      });
    };
    let broker = await request(
      "issue",
      "/evidence-uploads",
      brokerRequest,
      REMOTE_POLL_TIMEOUT_MS,
    );
    if (broker.state === "issued") {
      if (
        typeof broker.id !== "string" ||
        typeof broker.uploadUrl !== "string" ||
        typeof broker.bucket !== "string" ||
        broker.objectKey !==
          `solver-evidence/v1/sha256/${brokerRequest.storedSha256.slice(0, 2)}/${brokerRequest.storedSha256}.tar.zst`
      )
        throw new Error(
          "Progressive archive broker omitted its exact upload capability",
        );
      await preflightRequiredEvidenceSource(bundle).catch(sourceFailure);
      const generation = await uploadBrokeredEvidenceFile(
        broker.uploadUrl,
        { bucket: broker.bucket, objectKey: String(broker.objectKey) },
        bundle.storageKey,
        bundle.byteSize,
        async () => {
          transferSignal.throwIfAborted();
          transferLease!.throwIfFailed();
        },
        transferSignal,
      );
      broker = await request(
        "verify",
        `/evidence-uploads/${broker.id}/verify`,
        { generation },
        REMOTE_PUSH_ABSOLUTE_TIMEOUT_MS,
      );
    }
    const pointer = broker.remote as Record<string, unknown> | undefined;
    if (
      typeof broker.id !== "string" ||
      !["verified", "bound"].includes(String(broker.state)) ||
      !pointer ||
      typeof pointer.bucket !== "string" ||
      typeof pointer.objectKey !== "string" ||
      pointer.objectKey !==
        `solver-evidence/v1/sha256/${brokerRequest.storedSha256.slice(0, 2)}/${brokerRequest.storedSha256}.tar.zst` ||
      typeof pointer.generation !== "string" ||
      !pointer.generation ||
      typeof pointer.crc32c !== "string" ||
      !pointer.crc32c
    )
      throw new Error(
        "Progressive archive broker omitted its verified generation",
      );
    const remote = {
      bucket: pointer.bucket,
      objectKey: pointer.objectKey,
      generation: pointer.generation,
      crc32c: pointer.crc32c,
      storedSha256: brokerRequest.storedSha256,
      storedByteSize: brokerRequest.storedByteSize,
      tarSha256: brokerRequest.tarSha256,
      tarByteSize: brokerRequest.tarByteSize,
      manifestSha256: brokerRequest.manifestSha256,
      manifestByteSize: brokerRequest.manifestByteSize,
      zstdLevel: brokerRequest.zstdLevel,
      bundledFileCount: brokerRequest.bundledFileCount,
    };
    const payload = {
      promiseId,
      sourceInstanceId: settings.instanceId,
      sourceInstanceName: settings.instanceName,
      results: [
        {
          ...source,
          progressiveArchiveOnly: true,
          evidenceArtifacts: [
            {
              kind: "manifest",
              mimeType: manifest.mimeType,
              sha256: manifest.sha256,
              byteSize: manifest.byteSize,
              uploadField: "evidence_manifest",
            },
            {
              kind: "engine_bundle",
              mimeType: bundle.mimeType,
              sha256: bundle.sha256,
              byteSize: bundle.byteSize,
              remoteEvidenceUploadId: broker.id,
              metadata: {
                ...metadata,
                ...remote,
                storageBackend: "gcs",
                tarByteSize: String(remote.tarByteSize),
                manifestByteSize: String(remote.manifestByteSize),
              },
            },
          ],
        },
      ],
    };
    const boundary = `progressive-archive-${randomUUID()}`;
    const manifestJson = JSON.stringify(payload);
    // A refused POST can have consumed its entire stream. Close it before
    // waiting and reopen just the manifest against the same verified object.
    const body = await admitted(async () => {
      const uploadAbort = createProgressAwareAbort();
      const requestBody = ownReadable(Readable.from(
        multipartPolarBody(boundary, manifestJson, uploads, async () => {
          uploadAbort.progress();
          transferSignal.throwIfAborted();
          lease.throwIfFailed();
        }),
      ));
      try {
        const response = await fetch(`${syncBase(settings)}/polars`, {
          method: "POST",
          duplex: "half",
          signal: AbortSignal.any([transferSignal, uploadAbort.signal]),
          headers: {
            ...headers(settings),
            "content-type": `multipart/form-data; boundary=${boundary}`,
            "content-length": String(
              multipartPolarContentLength(boundary, manifestJson, uploads),
            ),
          },
          body: requestBody.stream as unknown as RequestInit["body"],
        } as RequestInit & { duplex: "half" });
        await checkArchiveAdmission(response, "manifest");
        const data = (await response.json().catch(() => null)) as {
          progressiveArchiveReceipts?: unknown[];
        } | null;
        transferSignal.throwIfAborted();
        if (!response.ok)
          throw new Error(
            `Progressive archive import failed (${response.status})`,
          );
        requestBody.throwIfFailed();
        return data;
      } finally {
        try {
          await requestBody.close();
        } finally {
          uploadAbort.dispose();
        }
      }
    });
    let custodyReceipt =
      body?.progressiveArchiveReceipts?.length === 1
        ? body.progressiveArchiveReceipts[0]
        : null;
    if (!custodyReceipt) {
      const custodyBody = await request(
        "custody",
        `/evidence-uploads/${broker.id}/custody`,
        {},
        REMOTE_POLL_TIMEOUT_MS,
      );
      custodyReceipt = custodyBody.progressiveArchiveReceipt;
    }
    if (!custodyReceipt)
      throw new Error(
        "Progressive archive import did not return exact custody",
      );
    transferLease.throwIfFailed();
    transferSignal.throwIfAborted();
    await recordProgressiveWorkerArchiveCustody(db, custodyReceipt, {
      source,
      brokeredUploadId: broker.id,
      remote,
    }, { signal: transferSignal, claim });
    return true;
  } finally {
    await transferLease?.stop();
  }
}

async function pushOneRemoteResult(
  db: DB,
  engine: EngineClient,
  settings: Settings,
  promiseId: string,
  job: typeof simJobs.$inferSelect,
  result: typeof results.$inferSelect,
): Promise<boolean> {
  if (Object.hasOwn(job.requestPayload ?? {}, "remoteProgressiveExecution"))
    return false;
  const attempt = await currentAttemptForResult(db, job, result);
  const [runtime] = attempt.solverRuntimeBuildId
    ? await db
        .select({
          runtime: solverRuntimeBuilds,
          implementation: solverImplementations,
        })
        .from(solverRuntimeBuilds)
        .innerJoin(
          solverImplementations,
          eq(
            solverImplementations.id,
            solverRuntimeBuilds.solverImplementationId,
          ),
        )
        .where(eq(solverRuntimeBuilds.id, attempt.solverRuntimeBuildId))
        .limit(1)
    : [];
  const [accepted] = await db
    .select({ id: resultClassifications.id })
    .from(resultClassifications)
    .where(
      and(
        eq(resultClassifications.resultAttemptId, attempt.id),
        eq(resultClassifications.state, "accepted"),
      ),
    )
    .limit(1);
  if (!accepted) return false;
  const claim = await claimResultDelivery(db, promiseId, job, result, attempt);
  if (!claim) return false;
  let transferLease: RemotePromiseTransferLease | null = null;
  try {
    await touchHeartbeat(db);
    const artifacts = await db
      .select()
      .from(solverEvidenceArtifacts)
      .where(
        and(
          eq(solverEvidenceArtifacts.resultId, result.id),
          eq(solverEvidenceArtifacts.resultAttemptId, attempt.id),
          sql`${solverEvidenceArtifacts.engineJobId} IS NOT DISTINCT FROM ${attempt.engineJobId}`,
          sql`${solverEvidenceArtifacts.engineCaseSlug} IS NOT DISTINCT FROM ${attempt.engineCaseSlug}`,
        ),
      )
      .orderBy(solverEvidenceArtifacts.createdAt, solverEvidenceArtifacts.id);
    const manifests = artifacts.filter(
      (artifact) => artifact.kind === "manifest",
    );
    if (
      manifests.length !== 1 ||
      manifests[0].byteSize <= 0 ||
      !/^[0-9a-fA-F]{64}$/.test(manifests[0].sha256) ||
      !manifests[0].storageKey.trim() ||
      !manifests[0].mimeType.trim()
    ) {
      const error = `remote result ${result.id} has ${manifests.length} exact-attempt manifests; expected one`;
      await settleResultDelivery(db, claim, { kind: "retry", error });
      throw new Error(error);
    }
    const evidenceSha256 = manifests[0].sha256;
    await preflightRequiredEvidenceSource(manifests[0]);
    const media = await db
      .select()
      .from(resultMedia)
      .where(
        and(
          eq(resultMedia.resultId, result.id),
          eq(resultMedia.resultAttemptId, attempt.id),
          eq(resultMedia.evidenceSha256, evidenceSha256),
          sql`${resultMedia.sha256} ~ '^[0-9a-fA-F]{64}$'`,
          sql`${resultMedia.byteSize} > 0`,
          sql`length(trim(${resultMedia.storageKey})) > 0`,
          sql`length(trim(${resultMedia.mimeType})) > 0`,
        ),
      );
    const inventory = await db
      .select()
      .from(resultEvidenceFieldInventory)
      .where(
        and(
          eq(resultEvidenceFieldInventory.resultId, result.id),
          eq(resultEvidenceFieldInventory.resultAttemptId, attempt.id),
          eq(resultEvidenceFieldInventory.evidenceSha256, evidenceSha256),
        ),
      );
    const extents = await db
      .select()
      .from(resultFieldExtents)
      .where(
        and(
          eq(resultFieldExtents.resultId, result.id),
          eq(resultFieldExtents.resultAttemptId, attempt.id),
          eq(resultFieldExtents.evidenceSha256, evidenceSha256),
        ),
      );
    const shippedFields = inventory.filter((field) =>
      field.roles.includes("instantaneous"),
    );
    if (!claim.fulfilledReplay && !shippedFields.length) {
      await settleResultDelivery(db, claim, {
        kind: "retry",
        error: `remote result ${result.id} is waiting for engine-shipped field inventory`,
      });
      return false;
    }
    const missingDefaultMedia = claim.fulfilledReplay
      ? undefined
      : shippedFields.find(
          (field) =>
            !media.some(
              (item) =>
                item.field === field.field &&
                item.evidenceSha256 === field.evidenceSha256 &&
                item.kind === "image" &&
                item.role === "instantaneous" &&
                item.mimeType.startsWith("image/") &&
                Boolean(item.sha256 && /^[0-9a-fA-F]{64}$/.test(item.sha256)) &&
                Number(item.byteSize ?? 0) > 0 &&
                Boolean(item.storageKey.trim()),
            ),
        );
    if (missingDefaultMedia) {
      await settleResultDelivery(db, claim, {
        kind: "retry",
        error: `remote result ${result.id} is waiting for shipped ${missingDefaultMedia.field} media`,
      });
      return false;
    }
    const [airfoil] = await db
      .select()
      .from(airfoils)
      .where(eq(airfoils.id, result.airfoilId))
      .limit(1);
    const [revision] = job.simulationPresetRevisionId
      ? await db
          .select()
          .from(simulationPresetRevisions)
          .where(
            eq(simulationPresetRevisions.id, job.simulationPresetRevisionId),
          )
          .limit(1)
      : [];
    if (!airfoil || !revision) {
      const error = `remote delivery ${claim.id} cannot resolve airfoil/setup`;
      await settleResultDelivery(db, claim, { kind: "blocked", error });
      throw new Error(error);
    }
    const bundles = artifacts.filter(
      (artifact) => artifact.kind === "engine_bundle",
    );
    if (bundles.length !== 1) {
      const error = `remote result ${result.id} has ${bundles.length} engine bundles; expected one`;
      await settleResultDelivery(db, claim, { kind: "retry", error });
      throw new Error(error);
    }
    const bundle = bundles[0]!;
    const bundleMetadata =
      bundle.metadata && typeof bundle.metadata === "object"
        ? (bundle.metadata as Record<string, unknown>)
        : {};
    const tarSha256 =
      typeof bundleMetadata.uncompressedTarSha256 === "string"
        ? bundleMetadata.uncompressedTarSha256
        : "";
    const tarByteSize = Number(bundleMetadata.uncompressedTarByteSize ?? 0);
    const zstdLevel = Number(bundleMetadata.zstdLevel ?? 0);
    const bundledFileCount = Number(bundleMetadata.bundledFileCount ?? 0);
    if (
      !attempt.engineJobId ||
      !/^[0-9a-f]{64}$/i.test(bundle.sha256) ||
      !/^[0-9a-f]{64}$/i.test(tarSha256) ||
      !Number.isSafeInteger(bundle.byteSize) ||
      bundle.byteSize <= 0 ||
      !Number.isSafeInteger(tarByteSize) ||
      tarByteSize <= 0 ||
      !Number.isInteger(zstdLevel) ||
      zstdLevel < 1 ||
      zstdLevel > 22 ||
      !Number.isSafeInteger(bundledFileCount) ||
      bundledFileCount <= 0
    ) {
      const error = `remote result ${result.id} engine bundle lacks exact archive identity`;
      await settleResultDelivery(db, claim, { kind: "retry", error });
      throw new Error(error);
    }
    let lastBrokerClaimRenewal = 0;
    const brokerProgress = async () => {
      transferLease?.throwIfFailed();
      const now = Date.now();
      if (now - lastBrokerClaimRenewal >= DELIVERY_CLAIM_RENEW_INTERVAL_MS) {
        await renewResultDeliveryClaim(db, claim);
        lastBrokerClaimRenewal = now;
      }
      await touchHeartbeat(db);
    };
    const brokerRequest = {
      // Retries for one promise+attempt must reuse the broker row, while a new
      // upstream promise reusing the same immutable evidence needs a distinct
      // broker request. The deterministic UUID preserves both properties.
      idempotencyKey: brokeredEvidenceIdempotencyKey(promiseId, attempt.id),
      promiseId,
      remoteResultId: result.id,
      remoteResultAttemptId: attempt.id,
      aoaDeg: attempt.aoaDeg,
      engineJobId: attempt.engineJobId!,
      engineCaseSlug: attempt.engineCaseSlug,
      storedSha256: bundle.sha256.toLowerCase(),
      storedByteSize: bundle.byteSize,
      tarSha256: tarSha256.toLowerCase(),
      tarByteSize,
      manifestSha256: manifests[0]!.sha256.toLowerCase(),
      manifestByteSize: manifests[0]!.byteSize,
      zstdLevel,
      bundledFileCount,
    };
    transferLease = await startRemotePromiseTransferLease(
      db,
      engine,
      settings,
      promiseId,
      async () => {
        await renewResultDeliveryClaim(db, claim);
        await touchHeartbeat(db);
      },
      { renewUpstreamPromise: !claim.promiseClosed },
    );
    let brokerResponse = (await fetch(
      `${syncBase(settings)}/evidence-uploads`,
      {
        method: "POST",
        signal: AbortSignal.any([
          AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
          transferLease.signal,
        ]),
        headers: headers(settings),
        body: JSON.stringify(brokerRequest),
      },
    ).then(async (response) => {
      const payload = (await response.json().catch(() => null)) as Record<
        string,
        unknown
      > | null;
      if (!response.ok || !payload)
        throw new Error(
          `remote evidence broker request failed (${response.status})`,
        );
      return payload;
    })) as Record<string, unknown>;
    if (brokerResponse.state === "issued") {
      if (
        typeof brokerResponse.id !== "string" ||
        typeof brokerResponse.uploadUrl !== "string" ||
        typeof brokerResponse.bucket !== "string" ||
        typeof brokerResponse.objectKey !== "string" ||
        brokerResponse.objectKey !==
          `solver-evidence/v1/sha256/${brokerRequest.storedSha256.slice(0, 2)}/${brokerRequest.storedSha256}.tar.zst`
      )
        throw new Error("remote evidence broker omitted its upload capability");
      await preflightRequiredEvidenceSource(bundle);
      const generation = await uploadBrokeredEvidenceFile(
        brokerResponse.uploadUrl,
        {
          bucket: brokerResponse.bucket,
          objectKey: brokerResponse.objectKey,
        },
        bundle.storageKey,
        bundle.byteSize,
        brokerProgress,
        transferLease.signal,
      );
      brokerResponse = await fetch(
        `${syncBase(settings)}/evidence-uploads/${brokerResponse.id}/verify`,
        {
          method: "POST",
          signal: AbortSignal.any([
            AbortSignal.timeout(REMOTE_PUSH_ABSOLUTE_TIMEOUT_MS),
            transferLease.signal,
          ]),
          headers: headers(settings),
          body: JSON.stringify({ generation }),
        },
      ).then(async (response) => {
        const payload = (await response.json().catch(() => null)) as Record<
          string,
          unknown
        > | null;
        if (!response.ok || !payload)
          throw new Error(
            `remote evidence verification failed (${response.status})`,
          );
        return payload;
      });
    }
    const remotePointer = brokerResponse.remote as
      | Record<string, unknown>
      | undefined;
    const remoteEvidenceUploadId =
      typeof brokerResponse.id === "string" ? brokerResponse.id : null;
    if (
      !remoteEvidenceUploadId ||
      !["verified", "bound"].includes(String(brokerResponse.state)) ||
      !remotePointer ||
      typeof remotePointer.generation !== "string" ||
      typeof remotePointer.crc32c !== "string"
    )
      throw new Error(
        "remote evidence broker did not return a verified generation",
      );
    const uploads: StreamUpload[] = [];
    const pushedArtifacts = artifacts.filter((artifact) =>
      claim.fulfilledReplay
        ? artifact.kind === "manifest" || artifact.kind === "engine_bundle"
        : artifact.kind === "manifest" ||
          artifact.kind === "frame_image" ||
          artifact.kind === "engine_bundle",
    );
    const evidenceArtifacts = pushedArtifacts.map((artifact, index) => {
      if (artifact.kind === "engine_bundle") {
        return {
          kind: artifact.kind,
          field: artifact.field,
          role: artifact.role,
          mimeType: artifact.mimeType,
          sha256: artifact.sha256,
          byteSize: artifact.byteSize,
          remoteEvidenceUploadId,
          metadata: {
            ...bundleMetadata,
            remoteEvidenceUploadId,
            storageBackend: "gcs",
            bucket: remotePointer.bucket,
            objectKey: remotePointer.objectKey,
            generation: remotePointer.generation,
            crc32c: remotePointer.crc32c,
            tarSha256: brokerRequest.tarSha256,
            tarByteSize: String(brokerRequest.tarByteSize),
            manifestSha256: brokerRequest.manifestSha256,
            manifestByteSize: String(brokerRequest.manifestByteSize),
          },
        };
      }
      const uploadField = `artifact_${index}`;
      uploads.push({
        fieldName: uploadField,
        storageKey: artifact.storageKey,
        mimeType: artifact.mimeType,
        sha256: artifact.sha256,
        byteSize: artifact.byteSize,
      });
      return {
        kind: artifact.kind,
        field: artifact.field,
        role: artifact.role,
        mimeType: artifact.mimeType,
        sha256: artifact.sha256,
        byteSize: artifact.byteSize,
        metadata: artifact.metadata,
        uploadField,
      };
    });
    const mediaPayload = (claim.fulfilledReplay ? [] : media).map(
      (item, index) => {
        const uploadField = `media_${index}`;
        uploads.push({
          fieldName: uploadField,
          storageKey: item.storageKey,
          mimeType: item.mimeType,
          sha256: item.sha256!,
          byteSize: item.byteSize!,
        });
        return {
          kind: item.kind,
          field: item.field,
          role: item.role,
          mimeType: item.mimeType,
          width: item.width,
          height: item.height,
          frameCount: item.frameCount,
          durationS: item.durationS,
          colorScaleVersion: item.colorScaleVersion,
          scaleVmin: item.scaleVmin,
          scaleVmax: item.scaleVmax,
          scalePolicy: item.scalePolicy,
          renderProfileKey: item.renderProfileKey,
          evidenceSha256: item.evidenceSha256,
          sha256: item.sha256,
          byteSize: item.byteSize,
          uploadField,
        };
      },
    );
    const attemptPayload =
      attempt.evidencePayload && typeof attempt.evidencePayload === "object"
        ? (attempt.evidencePayload as Record<string, unknown>)
        : {};
    const setupSnapshot =
      revision.snapshot as unknown as SimulationSetupSnapshot;
    const payloadNumber = (key: string, fallback: number | null) =>
      typeof attemptPayload[key] === "number"
        ? (attemptPayload[key] as number)
        : fallback;
    const point = {
      aoaDeg: attempt.aoaDeg,
      status: attempt.status,
      source: attempt.source,
      regime: attempt.regime,
      fidelity:
        typeof attemptPayload.fidelity === "string"
          ? attemptPayload.fidelity
          : null,
      reynolds: payloadNumber("reynolds", setupSnapshot.derived.reynolds),
      speed: payloadNumber("speed", setupSnapshot.flowState.speedMps),
      chord: payloadNumber(
        "chord",
        setupSnapshot.referenceGeometry.referenceLengthM,
      ),
      mach: payloadNumber("mach", setupSnapshot.derived.mach),
      cl: attempt.cl,
      cd: attempt.cd,
      cm: attempt.cm,
      clCd: attempt.clCd,
      clStd: attempt.clStd,
      cdStd: attempt.cdStd,
      cmStd: attempt.cmStd,
      stalled: attempt.stalled,
      unsteady: attempt.unsteady,
      converged: attempt.converged,
      finalResidual: attempt.finalResidual,
      iterations: attempt.iterations,
      yPlusAvg: attempt.yPlusAvg,
      yPlusMax: attempt.yPlusMax,
      nCells: attempt.nCells,
      firstOrderFallback: attempt.firstOrderFallback,
      strouhal: attempt.strouhal,
      error: attempt.error,
      qualityWarnings: attempt.qualityWarnings,
      frameTrack:
        attemptPayload.frame_track ?? attemptPayload.frameTrack ?? null,
      steadyHistory:
        attemptPayload.steady_history ?? attemptPayload.steadyHistory ?? null,
      methodKey: attempt.methodKey,
      engine: runtime
        ? {
            family: runtime.implementation.family,
            distribution: runtime.implementation.distribution,
            version: runtime.implementation.releaseVersion,
            numericsRevision: runtime.implementation.numericsRevision,
            adapterContractVersion:
              runtime.implementation.adapterContractVersion,
            buildId: runtime.runtime.buildId,
            sourceRevision: runtime.runtime.sourceRevision,
            imageDigest: runtime.runtime.imageDigest,
            applicationSourceSha256: runtime.runtime.applicationSourceSha256,
            packageSha256: runtime.runtime.packageSha256,
            binarySha256: runtime.runtime.binarySha256,
            architecture: runtime.runtime.architecture,
          }
        : null,
      engineJobId: attempt.engineJobId,
      engineCaseSlug: attempt.engineCaseSlug,
      remoteResultId: result.id,
      remoteResultAttemptId: attempt.id,
      evidencePayload: attempt.evidencePayload,
      forceHistory: attemptForceHistory(attempt),
      // A fulfilled replay is a storage-container upgrade, not a second
      // publication pass. Keep the accepted media/extents immutable on the
      // hub and send only the exact manifest plus brokered engine archive.
      // Extents are terminal presentation metadata. A running polar is
      // deliverable as soon as its exact manifest and shipped media exist;
      // send extents only when the repair worker has produced them.
      fieldExtents: claim.fulfilledReplay ? [] : extents,
      evidenceArtifacts,
      media: mediaPayload,
    };
    const manifest = {
      promiseId,
      sourceInstanceId: settings.instanceId,
      sourceInstanceName: settings.instanceName,
      airfoilSlug: airfoil.slug,
      simulationPresetSignatureHash: revision.signatureHash,
      bcId: job.bcIds[0],
      results: [point],
    };
    await preflightMultipartUploads(uploads);
    // Archive upload can outlast the candidate snapshot. Recheck both the
    // live claim and its destination before publishing the point.
    await renewResultDeliveryClaim(db, claim);
    const boundary = `xfoilfoam-${randomBytes(18).toString("hex")}`;
    const manifestJson = JSON.stringify(manifest);
    const contentLength = multipartPolarContentLength(
      boundary,
      manifestJson,
      uploads,
    );
    const uploadAbort = createProgressAwareAbort();
    let lastClaimRenewal = Date.now();
    let lastSweeperHeartbeat = 0;
    const onProgress = async () => {
      uploadAbort.progress();
      transferLease?.throwIfFailed();
      const now = Date.now();
      if (now - lastClaimRenewal >= DELIVERY_CLAIM_RENEW_INTERVAL_MS) {
        await renewResultDeliveryClaim(db, claim);
        lastClaimRenewal = now;
      }
      if (now - lastSweeperHeartbeat >= 15_000) {
        await touchHeartbeat(db);
        lastSweeperHeartbeat = now;
      }
    };
    const requestBody = ownReadable(Readable.from(
      multipartPolarBody(boundary, manifestJson, uploads, onProgress),
    ));
    const init: RequestInit & { duplex: "half" } = {
      method: "POST",
      signal: AbortSignal.any([uploadAbort.signal, transferLease.signal]),
      headers: {
        ...headers(settings),
        "content-type": `multipart/form-data; boundary=${boundary}`,
        "content-length": String(contentLength),
      },
      body: requestBody.stream as unknown as RequestInit["body"],
      duplex: "half",
    };
    let response: Response;
    let responsePayload: {
      conflictIds?: unknown[];
      fulfilledAoas?: unknown[];
      unfulfilledAoas?: unknown[];
      bindingReceipts?: unknown[];
      error?: unknown;
    } | null;
    try {
      response = await fetch(`${syncBase(settings)}/polars`, init);
      uploadAbort.progress();
      responsePayload = (await response
        .json()
        .catch(() => null)) as typeof responsePayload;
      if (response.ok) requestBody.throwIfFailed();
    } finally {
      try {
        await requestBody.close();
      } finally {
        uploadAbort.dispose();
      }
    }
    const transferFailure = await transferLease.stop();
    transferLease = null;
    if (transferFailure) throw transferFailure;
    if (!response.ok) {
      const remoteDetail =
        typeof responsePayload?.error === "string"
          ? responsePayload.error.trim().slice(0, 700)
          : "";
      const error = `remote polar push failed (${response.status})${
        remoteDetail ? `: ${remoteDetail}` : ""
      }`;
      const incompleteMultipart =
        response.status === 400 &&
        /missing multipart upload field/i.test(remoteDetail);
      const progressiveEvidencePending =
        response.status === 503 &&
        responsePayload?.error ===
          "Progressive evidence report has not reached the hub";
      if (
        incompleteMultipart ||
        progressiveEvidencePending ||
        response.status >= 500 ||
        response.status === 408 ||
        response.status === 429
      ) {
        await settleResultDelivery(db, claim, {
          kind: "retry",
          error,
          httpStatus: response.status,
        });
      } else {
        await settleResultDelivery(db, claim, {
          kind: "blocked",
          error,
          httpStatus: response.status,
        });
        await cancelMirroredRemotePromise(
          db,
          settings,
          promiseId,
          error,
          "authority_rejected",
        );
      }
      throw new Error(error);
    }
    const conflictIds = Array.isArray(responsePayload?.conflictIds)
      ? responsePayload.conflictIds.filter(
          (id): id is string => typeof id === "string",
        )
      : [];
    if (conflictIds.length) {
      const error = `remote polar push conflicted for promise ${promiseId}`;
      await settleResultDelivery(db, claim, {
        kind: "blocked",
        error,
        httpStatus: response.status,
        conflictIds,
      });
      throw new Error(error);
    }
    const exactFulfilled = responsePayload?.fulfilledAoas?.some(
      (aoa) => typeof aoa === "number" && aoa === result.aoaDeg,
    );
    if (!exactFulfilled) {
      const exactUnfulfilled = responsePayload?.unfulfilledAoas?.some(
        (aoa) => typeof aoa === "number" && aoa === result.aoaDeg,
      );
      const error = exactUnfulfilled
        ? `remote hub explicitly left ${result.aoaDeg}° unfulfilled for promise ${promiseId}`
        : `remote hub response omitted exact fulfillment for ${result.aoaDeg}° on promise ${promiseId}`;
      await settleResultDelivery(db, claim, {
        kind: exactUnfulfilled ? "blocked" : "retry",
        error,
        httpStatus: response.status,
      });
      if (exactUnfulfilled) {
        await cancelMirroredRemotePromise(
          db,
          settings,
          promiseId,
          error,
          "authority_rejected",
        );
      }
      throw new Error(error);
    }
    if (
      !Array.isArray(responsePayload?.bindingReceipts) ||
      responsePayload.bindingReceipts.length !== 1
    ) {
      throw new Error(
        `remote hub did not return one exact signed binding receipt for ${result.aoaDeg}°`,
      );
    }
    const signedReceipt = exactSignedHubBindingReceipt(
      responsePayload.bindingReceipts[0],
      {
        settings,
        promiseId,
        resultId: result.id,
        resultAttemptId: attempt.id,
        aoaDeg: result.aoaDeg,
        engineJobId: attempt.engineJobId!,
        engineCaseSlug: attempt.engineCaseSlug,
        brokeredUploadId: remoteEvidenceUploadId,
        brokerRequest,
        remotePointer,
      },
    );
    const settlement = await settleSuccessfulRemoteResultDelivery(
      db,
      settings,
      claim,
      promiseId,
      job,
      result,
      attempt.id,
      signedReceipt,
    );
    if (settlement === "delivered") {
      await completeMirroredPromiseIfReady(db, settings, promiseId, job.id);
    }
    await setStatus(db, "idle", null, { remoteSolverLastPushAt: new Date() });
    return true;
  } catch (error) {
    const retryError =
      error instanceof RemoteRequiredEvidenceSourceError
        ? `${REMOTE_REQUIRED_SOURCE_UNAVAILABLE_PREFIX} ${error.message}`
        : error instanceof Error
          ? error.message
          : String(error);
    const stillClaimed = await db
      .select({ id: syncRemoteResultDeliveries.id })
      .from(syncRemoteResultDeliveries)
      .where(
        and(
          eq(syncRemoteResultDeliveries.id, claim.id),
          eq(syncRemoteResultDeliveries.state, "pushing"),
          eq(syncRemoteResultDeliveries.claimToken, claim.token),
          sql`${syncRemoteResultDeliveries.claimExpiresAt} > now()`,
        ),
      );
    if (stillClaimed.length > 0) {
      await settleResultDelivery(db, claim, {
        kind: "retry",
        error: retryError,
      });
    } else {
      const [superseded] = await db
        .select({ id: syncRemoteResultDeliveries.id })
        .from(syncRemoteResultDeliveries)
        .where(
          and(
            eq(syncRemoteResultDeliveries.id, claim.id),
            eq(syncRemoteResultDeliveries.state, "superseded"),
          ),
        )
        .limit(1);
      if (superseded) return true;
    }
    throw error;
  } finally {
    if (transferLease) await transferLease.stop();
  }
}

export async function releaseUnacceptedPromiseResults(
  db: DB,
  settings: Settings,
): Promise<void> {
  await db.execute(sql`
    UPDATE results rejected_result
    SET status = 'stale',
        source = 'queued',
        error = NULL,
        "updatedAt" = now()
    WHERE rejected_result.status = 'done'
      AND NOT ${retainedCompletedWorkerResult(sql`rejected_result`)}
      AND EXISTS (
        SELECT 1
        FROM sync_sweep_promise_points promise_point
        JOIN sync_sweep_promises remote_promise
          ON remote_promise.id = promise_point.promise_id
        WHERE promise_point.airfoil_id = rejected_result.airfoil_id
          AND promise_point.simulation_preset_revision_id = rejected_result.simulation_preset_revision_id
          AND promise_point.aoa_deg = rejected_result.aoa_deg
          AND promise_point.status = 'active'
          AND remote_promise.status = 'active'
          AND remote_promise.source_base_url = ${syncBase(settings)}
          AND remote_promise.request_payload ->> 'remoteSolver' = 'true'
          AND ${remotePromiseOwnerSql(settings, "remote_promise")}
      )
      AND NOT EXISTS (
        SELECT 1
        FROM result_attempts current_attempt
        JOIN result_classifications current_classification
          ON current_classification.result_attempt_id = current_attempt.id
         AND current_classification.state = 'accepted'
        WHERE current_attempt.id = rejected_result.current_result_attempt_id
          AND current_attempt.result_id = rejected_result.id
      )
  `);
}

function exactEvidenceBase(value: unknown): string {
  if (typeof value !== "string" || !value.trim())
    throw new Error("engine bundle is missing its exact evidenceBase");
  const parts = value.split("/");
  if (
    value.startsWith("/") ||
    value.includes("\\") ||
    parts.some((part) => !part || part === "." || part === "..")
  )
    throw new Error("engine bundle evidenceBase is not a safe relative path");
  return parts.join("/");
}

function exactRemoteHubArchiveUrl(
  settings: Settings,
  brokeredUploadId: string,
  remoteDownloadUrl: string,
): string {
  const hub = new URL(syncBase(settings));
  const expected = new URL(
    `/api/sync/v1/evidence-uploads/${brokeredUploadId}/download`,
    hub.origin,
  );
  const supplied = new URL(remoteDownloadUrl);
  if (
    !["http:", "https:"].includes(supplied.protocol) ||
    supplied.origin !== expected.origin ||
    supplied.username ||
    supplied.password ||
    supplied.search ||
    supplied.hash ||
    supplied.pathname !== expected.pathname ||
    supplied.toString() !== expected.toString()
  )
    throw new Error(
      "remote evidence reclaim download authority or path changed",
    );
  return expected.toString();
}

function exactStoredBindingReceipt(
  row: typeof syncRemoteHubBindingReceipts.$inferSelect,
): HubBindingReceipt {
  if (
    !row.receipt ||
    typeof row.receipt !== "object" ||
    Array.isArray(row.receipt) ||
    row.receiptCanonical !== canonicalJson(row.receipt) ||
    !/^[0-9a-f]{64}$/.test(row.receiptHmac)
  )
    throw new Error(
      "remote evidence reclaim receipt is not the immutable signed payload",
    );
  const receipt = row.receipt as unknown as HubBindingReceipt;
  if (
    receipt.schemaVersion !== 1 ||
    receipt.kind !== "hub-canonical-evidence-binding" ||
    receipt.promiseId !== row.promiseId ||
    receipt.remoteResultId !== row.resultId ||
    receipt.remoteResultAttemptId !== row.resultAttemptId ||
    receipt.brokeredUploadId !== row.brokeredUploadId ||
    receipt.bindingState !== "bound" ||
    receipt.promisePointState !== "fulfilled" ||
    !receipt.canonical?.resultId ||
    !receipt.canonical?.resultAttemptId ||
    !receipt.canonical?.artifactId ||
    !receipt.remote?.storedSha256 ||
    !receipt.remote?.generation ||
    receipt.remote.storedByteSize <= 0
  )
    throw new Error("remote evidence reclaim receipt identity changed");
  return receipt;
}

async function preflightBoundRemoteEvidenceArchive(
  db: DB,
  settings: Settings,
  row: typeof syncRemoteHubBindingReceipts.$inferSelect,
  bundle: typeof solverEvidenceArtifacts.$inferSelect,
  claimSignal: AbortSignal,
): Promise<void> {
  if (!settings.remoteSolverAuthToken || !settings.remoteSolverRegisteredId)
    throw new Error(
      "remote evidence reclaim requires the current registered solver token",
    );
  const receipt = exactStoredBindingReceipt(row);
  const references = await db
    .select()
    .from(remoteAssetReferences)
    .where(eq(remoteAssetReferences.localStorageKey, bundle.storageKey));
  if (references.length !== 1)
    throw new Error(
      "remote evidence reclaim requires one exact remote archive reference",
    );
  const reference = references[0]!;
  const metadata =
    reference.metadata && typeof reference.metadata === "object"
      ? reference.metadata
      : {};
  if (
    reference.localKind !== "evidence_artifact" ||
    reference.localRowId !== bundle.id ||
    reference.resultId !== row.resultId ||
    reference.resultAttemptId !== row.resultAttemptId ||
    reference.remoteResultId !== receipt.canonical.resultId ||
    reference.remoteArtifactId !== receipt.canonical.artifactId ||
    reference.sha256 !== receipt.remote.storedSha256 ||
    reference.byteSize !== receipt.remote.storedByteSize ||
    reference.mimeType !== "application/zstd" ||
    reference.availability !== "remote_only" ||
    reference.cachedStorageKey !== null ||
    metadata.source !== "remote-solver-hub" ||
    metadata.authMode !== "remote_solver_token" ||
    metadata.hubBaseUrl !== syncBase(settings) ||
    metadata.registeredSolverId !== settings.remoteSolverRegisteredId ||
    metadata.brokeredUploadId !== row.brokeredUploadId ||
    metadata.bucket !== receipt.remote.bucket ||
    metadata.objectKey !== receipt.remote.objectKey ||
    metadata.generation !== receipt.remote.generation ||
    metadata.crc32c !== receipt.remote.crc32c
  )
    throw new Error(
      "remote evidence reclaim archive reference changed immutable identity",
    );
  const downloadUrl = exactRemoteHubArchiveUrl(
    settings,
    row.brokeredUploadId,
    reference.remoteDownloadUrl,
  );
  const response = await fetch(downloadUrl, {
    method: "GET",
    redirect: "error",
    signal: AbortSignal.any([
      AbortSignal.timeout(REMOTE_PUSH_ABSOLUTE_TIMEOUT_MS),
      claimSignal,
    ]),
    headers: {
      accept: "application/zstd",
      "x-xfoilfoam-solver-token": settings.remoteSolverAuthToken,
    },
  });
  if (!response.ok || !response.body)
    throw new Error(
      `remote evidence reclaim archive preflight failed (${response.status})`,
    );
  const declaredLength = Number(response.headers.get("content-length"));
  const contentType = response.headers.get("content-type")?.split(";", 1)[0];
  if (
    !Number.isSafeInteger(declaredLength) ||
    declaredLength !== reference.byteSize ||
    response.headers.get("x-content-sha256") !== reference.sha256 ||
    response.headers.get("x-gcs-generation") !== receipt.remote.generation ||
    contentType !== reference.mimeType
  ) {
    await response.body.cancel().catch(() => undefined);
    throw new Error(
      "remote evidence reclaim archive headers changed immutable identity",
    );
  }
  let actualBytes = 0;
  const hash = createHash("sha256");
  for await (const chunk of response.body as unknown as AsyncIterable<Uint8Array>) {
    const bytes = Buffer.from(chunk);
    actualBytes += bytes.length;
    if (actualBytes > reference.byteSize)
      throw new Error(
        "remote evidence reclaim archive exceeded its signed size",
      );
    hash.update(bytes);
  }
  if (actualBytes !== reference.byteSize)
    throw new Error(
      "remote evidence reclaim archive ended before its signed size",
    );
  if (hash.digest("hex") !== reference.sha256)
    throw new Error(
      "remote evidence reclaim archive failed its stored SHA-256",
    );
}

/** Drain the local-reclaim outbox independently from result delivery. The
 * signed receipt and exact remote reference are immutable before this claim
 * exists. Every attempt first authenticates to the current hub as the owning
 * solver and reads the generation-pinned archive to EOF before any local
 * engine deletion. A receipt whose unique engine job directory is already
 * absent settles as a no-op without inventing delete authority. Any preflight
 * error is persisted with backoff and leaves all local bytes intact. */
export async function processBrokeredRemoteEvidenceReclaims(
  db: DB,
  settings: Settings,
  limit = 8,
  engine?: EngineClient,
): Promise<number> {
  // Each claimed receipt owns an independently renewed lease and an immutable
  // archive generation.  Run a small bounded set concurrently so a 64-slot
  // solver cannot produce delivered cases faster than the single-file
  // readback path can release them.  Horizontal workers remain safe through
  // SKIP LOCKED and the exact claim-token settlement below.
  const claimLimit = Math.min(
    REMOTE_RECLAIM_MAX_CONCURRENCY,
    Math.max(0, Math.trunc(limit)),
  );
  const claimedIds = await db.transaction(async (rawTx) => {
    const tx = rawTx as unknown as DB;
    await tx.execute(sql`
      UPDATE sync_remote_hub_binding_receipts
      SET reclaim_state = 'pending', reclaim_claim_token = NULL,
          reclaim_claim_expires_at = NULL,
          reclaim_next_attempt_at = now(),
          reclaim_last_error = 'expired local-reclaim claim recovered',
          "updatedAt" = now()
      WHERE reclaim_state = 'claiming' AND reclaim_claim_expires_at <= now()
    `);
    const rows = (await tx.execute(sql`
      SELECT id
      FROM sync_remote_hub_binding_receipts
      WHERE reclaim_state = 'pending' AND reclaim_next_attempt_at <= now()
      ORDER BY reclaim_next_attempt_at, id
      FOR UPDATE SKIP LOCKED
      LIMIT ${claimLimit}
    `)) as unknown as Array<{ id: string }>;
    const claims: Array<{ id: string; token: string }> = [];
    for (const row of rows) {
      const token = randomUUID();
      const updated = await tx
        .update(syncRemoteHubBindingReceipts)
        .set({
          reclaimState: "claiming",
          reclaimAttemptCount: sql`${syncRemoteHubBindingReceipts.reclaimAttemptCount} + 1`,
          reclaimClaimToken: token,
          reclaimClaimExpiresAt: new Date(Date.now() + REMOTE_RECLAIM_CLAIM_MS),
          reclaimLastError: null,
          updatedAt: new Date(),
        })
        .where(
          and(
            eq(syncRemoteHubBindingReceipts.id, row.id),
            eq(syncRemoteHubBindingReceipts.reclaimState, "pending"),
          ),
        )
        .returning({ id: syncRemoteHubBindingReceipts.id });
      if (updated.length === 1) claims.push({ id: row.id, token });
    }
    return claims;
  });
  if (!claimedIds.length) return 0;

  // A terminal whole-job retention pass may already have removed every local
  // byte for many receipts.  That is an absence proof, not delete authority:
  // settle those no-op rows without streaming their immutable hub archive
  // again.  If the inventory is unavailable, preserve the existing stronger
  // readback-before-delete path for every claim.
  let presentEngineJobIds: Set<string> | null = null;
  if (
    engine &&
    typeof (engine as Partial<EngineClient>).maintenanceJobs === "function"
  ) {
    try {
      const inventory = await engine.maintenanceJobs();
      presentEngineJobIds = new Set(inventory.items.map((item) => item.job_id));
    } catch (error) {
      console.warn(
        `[sweeper] brokered evidence reclaim could not inventory local jobs; retaining authenticated readback path: ${
          error instanceof Error ? error.message : String(error)
        }`,
      );
    }
  }

  const engineBase = (
    process.env.ENGINE_URL ?? "http://localhost:8000"
  ).replace(/\/+$/, "");

  const settleReclaim = async (
    rowId: string,
    claimToken: string,
    reclaimedBytes: number,
  ): Promise<void> => {
    const settled = await db
      .update(syncRemoteHubBindingReceipts)
      .set({
        reclaimState: "reclaimed",
        reclaimClaimToken: null,
        reclaimClaimExpiresAt: null,
        reclaimedAt: new Date(),
        reclaimedBytes,
        reclaimLastError: null,
        updatedAt: new Date(),
      })
      .where(
        and(
          eq(syncRemoteHubBindingReceipts.id, rowId),
          eq(syncRemoteHubBindingReceipts.reclaimState, "claiming"),
          eq(syncRemoteHubBindingReceipts.reclaimClaimToken, claimToken),
        ),
      )
      .returning({ id: syncRemoteHubBindingReceipts.id });
    if (settled.length !== 1)
      throw new Error(
        "brokered evidence reclaim claim changed before settlement",
      );
  };

  const processClaim = async (claim: {
    id: string;
    token: string;
  }): Promise<number> => {
    let reclaimLease: RemoteReclaimClaimLease | null = null;
    try {
      const [row] = await db
        .select()
        .from(syncRemoteHubBindingReceipts)
        .where(
          and(
            eq(syncRemoteHubBindingReceipts.id, claim.id),
            eq(syncRemoteHubBindingReceipts.reclaimState, "claiming"),
            eq(syncRemoteHubBindingReceipts.reclaimClaimToken, claim.token),
          ),
        )
        .limit(1);
      if (!row) return 0;
      reclaimLease = startRemoteReclaimClaimLease(db, claim);
      const [attempt] = await db
        .select()
        .from(resultAttempts)
        .where(
          and(
            eq(resultAttempts.id, row.resultAttemptId),
            eq(resultAttempts.resultId, row.resultId),
          ),
        )
        .limit(1);
      const bundles = await db
        .select()
        .from(solverEvidenceArtifacts)
        .where(
          and(
            eq(solverEvidenceArtifacts.resultId, row.resultId),
            eq(solverEvidenceArtifacts.resultAttemptId, row.resultAttemptId),
            eq(solverEvidenceArtifacts.kind, "engine_bundle"),
          ),
        );
      if (
        !attempt?.engineJobId ||
        !attempt.engineCaseSlug ||
        bundles.length !== 1
      )
        throw new Error("reclaim cannot resolve one exact local engine bundle");

      if (
        presentEngineJobIds !== null &&
        !presentEngineJobIds.has(attempt.engineJobId)
      ) {
        const reclaimLeaseFailure = await reclaimLease.stop();
        reclaimLease = null;
        if (reclaimLeaseFailure) throw reclaimLeaseFailure;
        await settleReclaim(row.id, claim.token, 0);
        return 1;
      }

      const bundle = bundles[0]!;
      await preflightBoundRemoteEvidenceArchive(
        db,
        settings,
        row,
        bundle,
        reclaimLease.signal,
      );
      reclaimLease.throwIfFailed();
      const controlToken = configuredControlPlaneToken();
      if (!controlToken)
        throw new Error(
          "ENGINE_CONTROL_PLANE_TOKEN is required for brokered evidence reclaim",
        );
      const evidenceBase = exactEvidenceBase(
        (bundle.metadata as Record<string, unknown> | null)?.evidenceBase,
      );
      const response = await fetch(
        `${engineBase}/internal/evidence-uploads/reclaim`,
        {
          method: "POST",
          redirect: "error",
          signal: AbortSignal.any([
            AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
            reclaimLease.signal,
          ]),
          headers: {
            authorization: `Bearer ${controlToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            jobId: attempt.engineJobId,
            caseSlug: attempt.engineCaseSlug,
            evidenceBase,
            receipt: row.receipt,
            receiptHmac: row.receiptHmac,
          }),
        },
      );
      const payload = (await response.json().catch(() => null)) as Record<
        string,
        unknown
      > | null;
      const localBytesAlreadyAbsent = response.status === 404;
      if (
        !localBytesAlreadyAbsent &&
        (!response.ok ||
          !payload ||
          !["complete", "no_local_bytes"].includes(String(payload.state)) ||
          typeof payload.bytes_freed !== "number" ||
          payload.bytes_freed < 0)
      )
        throw new Error(
          `engine brokered evidence reclaim failed (${response.status})`,
        );
      const reclaimedBytes = localBytesAlreadyAbsent
        ? 0
        : (payload!.bytes_freed as number);
      const reclaimLeaseFailure = await reclaimLease.stop();
      reclaimLease = null;
      if (reclaimLeaseFailure) throw reclaimLeaseFailure;
      await settleReclaim(row.id, claim.token, reclaimedBytes);
      return 1;
    } catch (error) {
      const [current] = await db
        .select({
          attemptCount: syncRemoteHubBindingReceipts.reclaimAttemptCount,
        })
        .from(syncRemoteHubBindingReceipts)
        .where(eq(syncRemoteHubBindingReceipts.id, claim.id))
        .limit(1);
      const delay = Math.min(
        6 * 60 * 60_000,
        30_000 *
          2 ** Math.min(8, Math.max(0, (current?.attemptCount ?? 1) - 1)),
      );
      await db
        .update(syncRemoteHubBindingReceipts)
        .set({
          reclaimState: "pending",
          reclaimClaimToken: null,
          reclaimClaimExpiresAt: null,
          reclaimNextAttemptAt: new Date(Date.now() + delay),
          reclaimLastError:
            error instanceof Error
              ? error.message.slice(0, 1000)
              : String(error),
          updatedAt: new Date(),
        })
        .where(
          and(
            eq(syncRemoteHubBindingReceipts.id, claim.id),
            eq(syncRemoteHubBindingReceipts.reclaimState, "claiming"),
            eq(syncRemoteHubBindingReceipts.reclaimClaimToken, claim.token),
          ),
        );
    } finally {
      if (reclaimLease) await reclaimLease.stop();
    }
    return 0;
  };

  const completed = await Promise.all(claimedIds.map(processClaim));
  return completed.reduce((sum, value) => sum + value, 0);
}

/** Retire only duplicate legacy transport; progressive custody still gates cleanup. */
export async function settleLegacyProgressiveDeliveries(
  db: DB,
  settings: Settings,
): Promise<number> {
  if (!settings.remoteSolverRegisteredId) return 0;
  const settled = await db.execute(sql`
    WITH candidates AS (
      SELECT delivery.id FROM sync_remote_result_deliveries delivery
      JOIN sync_sweep_promises remote_promise ON remote_promise.id=delivery.promise_id
      WHERE delivery.result_id IS NOT NULL
        AND remote_promise.source_base_url=${syncBase(settings)}
        AND remote_promise.request_payload->>'remoteSolver'='true'
        AND ${remotePromiseOwnerSql(settings, "remote_promise")}
        AND ((delivery.state IN ('pending','retry_wait') AND delivery.claim_token IS NULL)
          OR (delivery.state='pushing' AND delivery.claim_expires_at<=clock_timestamp()))
        AND delivery.remote_conflict_ids='[]'::jsonb
        AND (
          -- The destination owns the outbox even when the cached source
          -- predates this promise and has no remote assignment of its own.
          remote_promise.request_payload->>'executionContract'='progressive-cfd-v1'
          OR EXISTS (
            SELECT 1 FROM sim_jobs job
            JOIN sync_sweep_promises assigned_promise
              ON assigned_promise.id::text=job.request_payload->>'syncPromiseId'
            WHERE (job.id=delivery.sim_job_id OR job.request_payload->>'syncPromiseId'=delivery.promise_id::text)
              AND assigned_promise.source_base_url=${syncBase(settings)}
              AND ${remotePromiseOwnerSql(settings, "assigned_promise")}
              AND job.request_payload->>'remoteSolver'='true'
              AND job.request_payload->>'upstreamBaseUrl'=${syncBase(settings)}
              AND jsonb_typeof(job.request_payload->'remoteProgressiveExecution')='object'
              AND job.request_payload#>>'{remoteProgressiveExecution,scope,executionId}'=job.id::text
              AND job.request_payload#>>'{remoteProgressiveExecution,promiseId}'=job.request_payload->>'syncPromiseId'
              AND job.request_payload#>>'{remoteProgressiveExecution,solverId}'=${settings.remoteSolverRegisteredId}::text
          )
        )
      ORDER BY delivery."updatedAt",delivery.id LIMIT 50 FOR UPDATE OF delivery SKIP LOCKED
    ) UPDATE sync_remote_result_deliveries delivery SET state='superseded',
      claim_token=NULL,claimed_at=NULL,claim_expires_at=NULL,
      last_error='legacy delivery excluded for a progressive source or destination; original evidence retained',
      "updatedAt"=clock_timestamp()
    FROM candidates WHERE delivery.id=candidates.id RETURNING delivery.id
  `);
  return settled.length;
}

async function processReusablePromiseEvidence(
  db: DB,
  engine: EngineClient,
  settings: Settings,
): Promise<boolean> {
  const candidates = (await db.execute(sql`
    SELECT DISTINCT
      remote_promise.id AS promise_id,
      remote_promise."createdAt" AS promise_created_at,
      solved_result.id AS result_id,
      solved_job.id AS job_id
    FROM sync_sweep_promises remote_promise
    JOIN sync_sweep_promise_points promise_point
      ON promise_point.promise_id = remote_promise.id
     AND promise_point.status = 'active'
    JOIN results solved_result
      ON solved_result.airfoil_id = promise_point.airfoil_id
     AND solved_result.simulation_preset_revision_id = promise_point.simulation_preset_revision_id
     AND solved_result.aoa_deg = promise_point.aoa_deg
     AND solved_result.status = 'done'
    JOIN sim_jobs solved_job ON solved_job.id = solved_result.sim_job_id
    JOIN result_attempts solved_attempt
      ON solved_attempt.id = solved_result.current_result_attempt_id
     AND solved_attempt.result_id = solved_result.id
    JOIN result_classifications solved_classification
      ON solved_classification.result_attempt_id = solved_attempt.id
     AND solved_classification.state = 'accepted'
    WHERE remote_promise.status = 'active'
      AND remote_promise.source_base_url = ${syncBase(settings)}
      AND remote_promise.request_payload ->> 'remoteSolver' = 'true'
      AND ${remotePromiseOwnerSql(settings, "remote_promise")}
      AND ${legacyPromiseDestinationSql("remote_promise")}
      AND NOT (solved_job.request_payload ? 'remoteProgressiveExecution')
      AND NOT (
        solved_job.wave = 1
        AND EXISTS (
          SELECT 1 FROM sim_jobs active_child
          WHERE active_child.parent_job_id = solved_job.id
            AND active_child.status IN ('pending', 'submitted', 'running', 'ingesting')
        )
      )
      AND NOT EXISTS (
        SELECT 1
        FROM sim_rans_polar_promotions promotion
        WHERE promotion.parent_job_id = solved_job.id
          AND promotion.revision_id = solved_result.simulation_preset_revision_id
          AND promotion.sync_promise_id = remote_promise.id
      )
      AND EXISTS (
        SELECT 1
        FROM solver_evidence_artifacts manifest
        WHERE manifest.result_id = solved_result.id
          AND manifest.result_attempt_id = solved_attempt.id
          AND manifest.kind = 'manifest'
        GROUP BY manifest.result_id, manifest.result_attempt_id
        HAVING count(*) = 1
           AND count(*) FILTER (
             WHERE manifest.sha256 ~ '^[0-9a-fA-F]{64}$'
               AND manifest.byte_size > 0
               AND length(trim(manifest.storage_key)) > 0
               AND length(trim(manifest.mime_type)) > 0
           ) = 1
      )
      AND EXISTS (
        SELECT 1
        FROM result_evidence_field_inventory inventory
        WHERE inventory.result_id = solved_result.id
          AND inventory.result_attempt_id = solved_attempt.id
          AND inventory.evidence_sha256 = (
            SELECT manifest.sha256
            FROM solver_evidence_artifacts manifest
            WHERE manifest.result_id = solved_result.id
              AND manifest.result_attempt_id = solved_attempt.id
              AND manifest.kind = 'manifest'
              AND manifest.sha256 ~ '^[0-9a-fA-F]{64}$'
            LIMIT 1
          )
          AND inventory.roles @> '["instantaneous"]'::jsonb
      )
      AND NOT EXISTS (
        SELECT 1
        FROM result_evidence_field_inventory inventory
        WHERE inventory.result_id = solved_result.id
          AND inventory.result_attempt_id = solved_attempt.id
          AND inventory.roles @> '["instantaneous"]'::jsonb
          AND NOT EXISTS (
            SELECT 1 FROM result_media media
            WHERE media.result_id = solved_result.id
              AND media.result_attempt_id = solved_attempt.id
              AND media.field = inventory.field
              AND media.evidence_sha256 = inventory.evidence_sha256
              AND media.kind = 'image'
              AND media.role = 'instantaneous'
              AND media.mime_type LIKE 'image/%'
              AND media.sha256 ~ '^[0-9a-fA-F]{64}$'
              AND media.byte_size > 0
              AND length(trim(media.storage_key)) > 0
          )
      )
      AND NOT EXISTS (
        SELECT 1
        FROM sync_remote_result_deliveries delivery
        WHERE delivery.promise_id = remote_promise.id
          AND delivery.result_id = solved_result.id
          AND delivery.generation_key = solved_attempt.id::text
          AND (
            delivery.state IN ('delivered', 'blocked', 'superseded')
            OR (delivery.state = 'retry_wait' AND delivery.next_attempt_at > now())
            OR (delivery.state = 'pushing' AND delivery.claim_expires_at > now())
          )
      )
    ORDER BY promise_created_at, remote_promise.id, solved_result.id
    LIMIT 50
  `)) as unknown as Array<{
    promise_id: string;
    result_id: string;
    job_id: string;
  }>;
  for (const candidate of candidates) {
    const [job] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, candidate.job_id))
      .limit(1);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.id, candidate.result_id))
      .limit(1);
    if (
      job &&
      result &&
      (await pushOneRemoteResult(
        db,
        engine,
        settings,
        candidate.promise_id,
        job,
        result,
      ))
    ) {
      return true;
    }
  }
  return false;
}

/**
 * A settled exact point can need one final, container-only replay after its
 * legacy gzip evidence has been converted and uploaded through the broker.
 * This path is intentionally separate from normal result discovery: it may
 * omit derived media/extents only because the upstream point already owns the
 * exact accepted result and attempt named by the durable delivery row. The
 * enclosing promise may be fulfilled, cancelled, or expired; that does not
 * permit this archive-only flow to renew its solver-work lease.
 */
async function processFulfilledEvidenceUpgrades(
  db: DB,
  engine: EngineClient,
  settings: Settings,
): Promise<boolean> {
  const candidates = (await db.execute(sql`
    SELECT
      delivery.promise_id,
      delivery.sim_job_id,
      delivery.result_id
    FROM sync_remote_result_deliveries delivery
    JOIN sync_sweep_promises remote_promise
      ON remote_promise.id = delivery.promise_id
     AND remote_promise.status IN ('fulfilled', 'cancelled', 'expired')
    JOIN sync_sweep_promise_points promise_point
      ON promise_point.promise_id = delivery.promise_id
     AND promise_point.status = 'fulfilled'
    JOIN sim_jobs solved_job
      ON solved_job.id = delivery.sim_job_id
     AND solved_job.status IN ('submitted', 'running', 'ingesting', 'done')
     AND solved_job.request_payload ->> 'remoteSolver' = 'true'
     AND NOT (solved_job.request_payload ? 'remoteProgressiveExecution')
     AND (solved_job.request_payload ->> 'syncPromiseId')::uuid = delivery.promise_id
    JOIN results solved_result
      ON solved_result.id = delivery.result_id
     AND solved_result.sim_job_id = solved_job.id
     AND solved_result.current_result_attempt_id = delivery.result_attempt_id
    JOIN result_attempts solved_attempt
      ON solved_attempt.id = delivery.result_attempt_id
     AND solved_attempt.result_id = solved_result.id
     AND delivery.generation_key = solved_attempt.id::text
    JOIN result_classifications solved_classification
      ON solved_classification.result_attempt_id = solved_attempt.id
     AND solved_classification.state = 'accepted'
    WHERE remote_promise.source_base_url = ${syncBase(settings)}
      AND remote_promise.request_payload ->> 'remoteSolver' = 'true'
      AND ${remotePromiseOwnerSql(settings, "remote_promise")}
      AND ${legacyPromiseDestinationSql("remote_promise")}
      AND promise_point.airfoil_id = solved_result.airfoil_id
      AND promise_point.simulation_preset_revision_id = solved_result.simulation_preset_revision_id
      AND promise_point.aoa_deg = solved_result.aoa_deg
      AND promise_point.result_id = solved_result.id
      AND promise_point.result_attempt_id = solved_attempt.id
      AND (
        delivery.state = 'pending'
        OR (delivery.state = 'retry_wait' AND delivery.next_attempt_at <= now())
        OR (
          delivery.state = 'pushing'
          AND delivery.claim_expires_at <= now()
        )
      )
      AND EXISTS (
        SELECT 1
        FROM solver_evidence_artifacts manifest
        WHERE manifest.result_id = solved_result.id
          AND manifest.result_attempt_id = solved_attempt.id
          AND manifest.kind = 'manifest'
        GROUP BY manifest.result_id, manifest.result_attempt_id
        HAVING count(*) = 1
           AND count(*) FILTER (
             WHERE manifest.sha256 ~ '^[0-9a-fA-F]{64}$'
               AND manifest.byte_size > 0
               AND length(trim(manifest.storage_key)) > 0
               AND length(trim(manifest.mime_type)) > 0
           ) = 1
      )
    ORDER BY delivery.next_attempt_at, delivery."createdAt", delivery.id
    LIMIT 50
  `)) as unknown as Array<{
    promise_id: string;
    sim_job_id: string;
    result_id: string;
  }>;
  for (const candidate of candidates) {
    const [job] = await db
      .select()
      .from(simJobs)
      .where(eq(simJobs.id, candidate.sim_job_id))
      .limit(1);
    const [result] = await db
      .select()
      .from(results)
      .where(eq(results.id, candidate.result_id))
      .limit(1);
    if (
      job &&
      result &&
      (await pushOneRemoteResult(
        db,
        engine,
        settings,
        candidate.promise_id,
        job,
        result,
      ))
    ) {
      return true;
    }
  }
  return false;
}

export async function readyLegacyRemoteResultJobs(db: DB, settings: Settings) {
  const jobs = await db
    .select(getTableColumns(simJobs))
    .from(simJobs)
    .innerJoin(
      sql`(WITH legacy_publication_jobs AS MATERIALIZED (
        SELECT id FROM sim_jobs WHERE NOT (request_payload ? 'remoteProgressiveExecution')
          AND request_payload ? 'syncPromiseId' AND request_payload->>'remoteSolver'='true'
      ) SELECT id FROM legacy_publication_jobs) legacy_publication`,
      sql`legacy_publication.id=${simJobs.id}`,
    )
    .where(
      and(
        sql`NOT (${simJobs.requestPayload} ? 'remoteProgressiveExecution')`,
        // Multi-case jobs can become terminal after earlier cases have
        // already produced accepted immutable evidence. Job cancellation or
        // failure stops execution; it does not revoke those completed cases.
        inArray(simJobs.status, [
          "submitted",
          "running",
          "ingesting",
          "done",
          "failed",
          "cancelled",
        ]),
        sql`${simJobs.requestPayload} ? 'syncPromiseId'`,
        sql`${simJobs.requestPayload} ->> 'remoteSolver' = 'true'`,
        // Ordinary result publication is allowed only while the mirrored work
        // lease remains active/expired. Closed exact points are handled above
        // by the storage-only path, which deliberately never heartbeats the
        // original lease.
        sql`EXISTS (
          SELECT 1
          FROM sync_sweep_promises remote_promise
          WHERE remote_promise.id = (${simJobs.requestPayload} ->> 'syncPromiseId')::uuid
            AND remote_promise.source_base_url = ${syncBase(settings)}
            AND remote_promise.request_payload ->> 'remoteSolver' = 'true'
            AND ${remotePromiseOwnerSql(settings, "remote_promise")}
            AND ${legacyPromiseDestinationSql("remote_promise")}
            AND remote_promise.status IN ('active', 'expired', 'fulfilled')
        )`,
        sql`NOT (
          ${simJobs.wave} = 1
          AND EXISTS (
            SELECT 1 FROM sim_jobs active_child
            WHERE active_child.parent_job_id = ${simJobs.id}
              AND active_child.status IN ('pending', 'submitted', 'running', 'ingesting')
          )
        )`,
        sql`NOT EXISTS (
          SELECT 1
          FROM sim_rans_polar_promotions promotion
          WHERE promotion.parent_job_id = ${simJobs.id}
            AND promotion.revision_id = ${simJobs.simulationPresetRevisionId}
            AND promotion.sync_promise_id::text = ${simJobs.requestPayload} ->> 'syncPromiseId'
        )`,
        sql`(
          NOT EXISTS (
            SELECT 1
            FROM sync_remote_result_deliveries terminal_delivery
            WHERE terminal_delivery.sim_job_id = ${simJobs.id}
              AND terminal_delivery.result_id IS NULL
              AND terminal_delivery.state IN ('delivered', 'superseded', 'blocked')
          )
          OR EXISTS (
            SELECT 1
            FROM results newer_result
            JOIN result_attempts newer_attempt
              ON newer_attempt.id = newer_result.current_result_attempt_id
             AND newer_attempt.result_id = newer_result.id
            JOIN result_classifications newer_classification
              ON newer_classification.result_attempt_id = newer_attempt.id
             AND newer_classification.state = 'accepted'
            LEFT JOIN sync_remote_result_deliveries newer_delivery
              ON newer_delivery.promise_id = (${simJobs.requestPayload} ->> 'syncPromiseId')::uuid
             AND newer_delivery.result_id = newer_result.id
            WHERE newer_result.sim_job_id = ${simJobs.id}
              AND (
                newer_delivery.id IS NULL
                OR newer_delivery.generation_key IS DISTINCT FROM newer_attempt.id::text
                OR newer_delivery.state = 'pending'
                OR (
                  newer_delivery.state = 'retry_wait'
                  AND newer_delivery.next_attempt_at <= now()
                )
                OR (
                  newer_delivery.state = 'pushing'
                  AND newer_delivery.claim_expires_at <= now()
                )
              )
          )
        )`,
        sql`(
          (
            ${simJobs.status} = 'done'
            AND NOT EXISTS (
              SELECT 1 FROM results empty_check
              WHERE empty_check.sim_job_id = ${simJobs.id}
            )
          )
          OR EXISTS (
            SELECT 1
            FROM results ready_result
            JOIN result_attempts ready_attempt
              ON ready_attempt.id = ready_result.current_result_attempt_id
             AND ready_attempt.result_id = ready_result.id
            JOIN result_classifications ready_classification
              ON ready_classification.result_attempt_id = ready_attempt.id
             AND ready_classification.state = 'accepted'
            LEFT JOIN sync_remote_result_deliveries ready_delivery
              ON ready_delivery.promise_id = (${simJobs.requestPayload} ->> 'syncPromiseId')::uuid
             AND ready_delivery.result_id = ready_result.id
            WHERE ready_result.sim_job_id = ${simJobs.id}
              AND EXISTS (
                SELECT 1
                FROM solver_evidence_artifacts ready_manifest
                WHERE ready_manifest.result_id = ready_result.id
                  AND ready_manifest.result_attempt_id = ready_attempt.id
                  AND ready_manifest.kind = 'manifest'
                GROUP BY ready_manifest.result_id, ready_manifest.result_attempt_id
                HAVING count(*) = 1
                   AND count(*) FILTER (
                     WHERE ready_manifest.sha256 ~ '^[0-9a-fA-F]{64}$'
                       AND ready_manifest.byte_size > 0
                       AND length(trim(ready_manifest.storage_key)) > 0
                       AND length(trim(ready_manifest.mime_type)) > 0
                   ) = 1
              )
              AND EXISTS (
                SELECT 1
                FROM result_evidence_field_inventory ready_inventory
                WHERE ready_inventory.result_id = ready_result.id
                  AND ready_inventory.result_attempt_id = ready_attempt.id
                  AND ready_inventory.evidence_sha256 = (
                    SELECT ready_manifest.sha256
                    FROM solver_evidence_artifacts ready_manifest
                    WHERE ready_manifest.result_id = ready_result.id
                      AND ready_manifest.result_attempt_id = ready_attempt.id
                      AND ready_manifest.kind = 'manifest'
                      AND ready_manifest.sha256 ~ '^[0-9a-fA-F]{64}$'
                    LIMIT 1
                  )
                  AND ready_inventory.roles @> '["instantaneous"]'::jsonb
              )
              AND NOT EXISTS (
                SELECT 1
                FROM result_evidence_field_inventory ready_inventory
                WHERE ready_inventory.result_id = ready_result.id
                  AND ready_inventory.result_attempt_id = ready_attempt.id
                  AND ready_inventory.roles @> '["instantaneous"]'::jsonb
                  AND NOT EXISTS (
                    SELECT 1 FROM result_media ready_media
                    WHERE ready_media.result_id = ready_result.id
                      AND ready_media.result_attempt_id = ready_attempt.id
                      AND ready_media.field = ready_inventory.field
                      AND ready_media.evidence_sha256 = ready_inventory.evidence_sha256
                      AND ready_media.kind = 'image'
                      AND ready_media.role = 'instantaneous'
                      AND ready_media.mime_type LIKE 'image/%'
                      AND ready_media.sha256 ~ '^[0-9a-fA-F]{64}$'
                      AND ready_media.byte_size > 0
                      AND length(trim(ready_media.storage_key)) > 0
                  )
              )
              AND (
                ready_delivery.id IS NULL
                OR ready_delivery.generation_key IS DISTINCT FROM ready_attempt.id::text
                OR ready_delivery.state = 'pending'
                OR (
                  ready_delivery.state = 'retry_wait'
                  AND ready_delivery.next_attempt_at <= now()
                )
                OR (
                  ready_delivery.state = 'pushing'
                  AND ready_delivery.claim_expires_at <= now()
                )
              )
          )
          OR (
            ${simJobs.status} = 'done'
            AND EXISTS (
              SELECT 1
              FROM results rejected_result
              JOIN result_classifications rejected_classification
                ON rejected_classification.result_id = rejected_result.id
               AND rejected_classification.state = 'rejected'
              WHERE rejected_result.sim_job_id = ${simJobs.id}
            )
          )
        )`,
      ),
    )
    .orderBy(
      sql`CASE WHEN ${simJobs.status} IN ('running', 'ingesting') THEN 0 ELSE 1 END`,
      simJobs.createdAt,
      simJobs.id,
    )
    .limit(250);
  return jobs;
}

async function processRemoteResultDeliveries(
  db: DB,
  engine: EngineClient,
  settings: Settings,
): Promise<boolean> {
  const jobs = await readyLegacyRemoteResultJobs(db, settings);
  for (const job of jobs) {
    const promiseId = (job.requestPayload as { syncPromiseId?: string } | null)
      ?.syncPromiseId;
    if (!promiseId) continue;
    const resultRows = await db
      .select()
      .from(results)
      .where(eq(results.simJobId, job.id))
      .orderBy(results.aoaDeg, results.id);
    const readyRows = (await db.execute(sql`
      SELECT ready_result.id
      FROM results ready_result
      JOIN result_attempts ready_attempt
        ON ready_attempt.id = ready_result.current_result_attempt_id
       AND ready_attempt.result_id = ready_result.id
      JOIN result_classifications ready_classification
        ON ready_classification.result_attempt_id = ready_attempt.id
       AND ready_classification.state = 'accepted'
      WHERE ready_result.sim_job_id = ${job.id}
        AND EXISTS (
          SELECT 1
          FROM solver_evidence_artifacts manifest
          WHERE manifest.result_id = ready_result.id
            AND manifest.result_attempt_id = ready_attempt.id
            AND manifest.kind = 'manifest'
          GROUP BY manifest.result_id, manifest.result_attempt_id
          HAVING count(*) = 1
             AND count(*) FILTER (
               WHERE manifest.sha256 ~ '^[0-9a-fA-F]{64}$'
                 AND manifest.byte_size > 0
                 AND length(trim(manifest.storage_key)) > 0
                 AND length(trim(manifest.mime_type)) > 0
             ) = 1
        )
        AND EXISTS (
          SELECT 1
          FROM result_evidence_field_inventory inventory
          WHERE inventory.result_id = ready_result.id
            AND inventory.result_attempt_id = ready_attempt.id
            AND inventory.evidence_sha256 = (
              SELECT manifest.sha256
              FROM solver_evidence_artifacts manifest
              WHERE manifest.result_id = ready_result.id
                AND manifest.result_attempt_id = ready_attempt.id
                AND manifest.kind = 'manifest'
                AND manifest.sha256 ~ '^[0-9a-fA-F]{64}$'
              LIMIT 1
            )
            AND inventory.roles @> '["instantaneous"]'::jsonb
        )
        AND NOT EXISTS (
          SELECT 1
          FROM result_evidence_field_inventory inventory
          WHERE inventory.result_id = ready_result.id
            AND inventory.result_attempt_id = ready_attempt.id
            AND inventory.roles @> '["instantaneous"]'::jsonb
            AND NOT EXISTS (
              SELECT 1 FROM result_media media
              WHERE media.result_id = ready_result.id
                AND media.result_attempt_id = ready_attempt.id
                AND media.field = inventory.field
                AND media.evidence_sha256 = inventory.evidence_sha256
                AND media.kind = 'image'
                AND media.role = 'instantaneous'
                AND media.mime_type LIKE 'image/%'
                AND media.sha256 ~ '^[0-9a-fA-F]{64}$'
                AND media.byte_size > 0
                AND length(trim(media.storage_key)) > 0
            )
        )
    `)) as unknown as Array<{ id: string }>;
    const readyResultIds = new Set(readyRows.map((row) => String(row.id)));
    for (const result of resultRows) {
      if (!readyResultIds.has(String(result.id))) continue;
      if (
        await pushOneRemoteResult(db, engine, settings, promiseId, job, result)
      ) {
        if (
          ["done", "failed", "cancelled"].includes(job.status) &&
          resultRows.length
        ) {
          const deliveries = await db
            .select({
              resultId: syncRemoteResultDeliveries.resultId,
              generationKey: syncRemoteResultDeliveries.generationKey,
              state: syncRemoteResultDeliveries.state,
            })
            .from(syncRemoteResultDeliveries)
            .where(
              and(
                eq(syncRemoteResultDeliveries.promiseId, promiseId),
                inArray(
                  syncRemoteResultDeliveries.resultId,
                  resultRows.map((row) => row.id),
                ),
              ),
            );
          const deliveredByResult = new Map(
            deliveries.map((delivery) => [delivery.resultId, delivery]),
          );
          let allDelivered = true;
          for (const deliveredResult of resultRows) {
            if (!deliveredResult.currentResultAttemptId) {
              allDelivered = false;
              break;
            }
            const deliveredAttempt = await currentAttemptForResult(
              db,
              job,
              deliveredResult,
            );
            const delivery = deliveredByResult.get(deliveredResult.id);
            if (
              delivery?.state !== "delivered" ||
              delivery.generationKey !== deliveredAttempt.id
            ) {
              allDelivered = false;
              break;
            }
          }
          if (allDelivered) {
            await markRemoteJobDeliveryTerminal(
              db,
              promiseId,
              job.id,
              "delivered",
            );
          }
        }
        return true;
      }
    }
    if (!["done", "failed", "cancelled"].includes(job.status)) continue;
    if (!resultRows.length) {
      const [child] = await db
        .select({ id: simJobs.id })
        .from(simJobs)
        .where(eq(simJobs.parentJobId, job.id))
        .limit(1);
      await markRemoteJobDeliveryTerminal(
        db,
        promiseId,
        job.id,
        child ? "superseded" : "blocked",
        child ? null : "remote job completed without canonical result evidence",
      );
      if (!child) {
        await cancelMirroredRemotePromise(
          db,
          settings,
          promiseId,
          "remote job completed without canonical result evidence",
          "terminal_local_state",
        );
      }
      continue;
    }
    const terminalDeliveries = await db
      .select({
        resultId: syncRemoteResultDeliveries.resultId,
        generationKey: syncRemoteResultDeliveries.generationKey,
        state: syncRemoteResultDeliveries.state,
      })
      .from(syncRemoteResultDeliveries)
      .where(
        and(
          eq(syncRemoteResultDeliveries.promiseId, promiseId),
          inArray(
            syncRemoteResultDeliveries.resultId,
            resultRows.map((result) => result.id),
          ),
        ),
      );
    const deliveredByResult = new Map(
      terminalDeliveries.map((delivery) => [delivery.resultId, delivery]),
    );
    let allDelivered = true;
    for (const result of resultRows) {
      if (!result.currentResultAttemptId) {
        allDelivered = false;
        break;
      }
      const attempt = await currentAttemptForResult(db, job, result);
      const delivery = deliveredByResult.get(result.id);
      if (
        delivery?.state !== "delivered" ||
        delivery.generationKey !== attempt.id
      ) {
        allDelivered = false;
        break;
      }
    }
    if (allDelivered) {
      await markRemoteJobDeliveryTerminal(db, promiseId, job.id, "delivered");
      await completeMirroredPromiseIfReady(db, settings, promiseId, job.id);
      continue;
    }

    const rejectedRows = await db
      .select({ resultId: resultClassifications.resultId })
      .from(resultClassifications)
      .where(
        and(
          inArray(
            resultClassifications.resultId,
            resultRows.map((result) => result.id),
          ),
          eq(resultClassifications.state, "rejected"),
        ),
      );
    const rejectedResultIds = new Set(
      rejectedRows
        .map((row) => row.resultId)
        .filter((resultId): resultId is string => Boolean(resultId)),
    );
    if (!rejectedResultIds.size) continue;

    let everyOtherResultDelivered = true;
    for (const result of resultRows) {
      if (rejectedResultIds.has(result.id)) continue;
      if (!result.currentResultAttemptId) {
        everyOtherResultDelivered = false;
        break;
      }
      const attempt = await currentAttemptForResult(db, job, result);
      const delivery = deliveredByResult.get(result.id);
      if (
        delivery?.state !== "delivered" ||
        delivery.generationKey !== attempt.id
      ) {
        everyOtherResultDelivered = false;
        break;
      }
    }
    if (everyOtherResultDelivered) {
      const reason =
        `remote job completed with ${rejectedResultIds.size} rejected ` +
        `result${rejectedResultIds.size === 1 ? "" : "s"}; ` +
        "unfulfilled points were released for a fresh solve";
      await cancelMirroredRemotePromise(
        db,
        settings,
        promiseId,
        reason,
        "terminal_local_state",
      );
      await markRemoteJobDeliveryTerminal(
        db,
        promiseId,
        job.id,
        "superseded",
        reason,
      );
    }
  }
  return false;
}

async function reopenResolvedConflictDeliveries(
  db: DB,
  settings: Settings,
): Promise<void> {
  await reopenResolvedProgressiveConflicts(db);
  const blocked = await db
    .select({
      id: syncRemoteResultDeliveries.id,
      conflictIds: syncRemoteResultDeliveries.remoteConflictIds,
      promiseId: syncRemoteResultDeliveries.promiseId,
      simJobId: syncRemoteResultDeliveries.simJobId,
      aoaDeg: syncRemoteResultDeliveries.aoaDeg,
    })
    .from(syncRemoteResultDeliveries)
    .where(
      and(
        eq(syncRemoteResultDeliveries.state, "blocked"),
        legacyDeliveryDestinationSql(),
        sql`jsonb_array_length(${syncRemoteResultDeliveries.remoteConflictIds}) > 0`,
        sql`${syncRemoteResultDeliveries.nextAttemptAt} <= now()`,
      ),
    )
    .orderBy(
      syncRemoteResultDeliveries.nextAttemptAt,
      syncRemoteResultDeliveries.id,
    )
    .limit(100);
  if (!blocked.length) return;
  const ids = [
    ...new Set(blocked.flatMap((delivery) => delivery.conflictIds)),
  ].slice(0, 500);
  const response = await fetch(`${syncBase(settings)}/conflicts/status`, {
    method: "POST",
    signal: AbortSignal.timeout(REMOTE_POLL_TIMEOUT_MS),
    headers: headers(settings),
    body: JSON.stringify({ ids }),
  });
  if (!response.ok) return;
  const payload = (await response.json().catch(() => null)) as {
    conflicts?: Array<{
      id?: unknown;
      status?: unknown;
      retryable?: unknown;
    }>;
  } | null;
  const statusById = new Map(
    (payload?.conflicts ?? [])
      .filter(
        (
          row,
        ): row is {
          id: string;
          status: "promoted" | "archived" | "pending";
          retryable: boolean;
        } =>
          typeof row.id === "string" &&
          (row.status === "promoted" ||
            row.status === "archived" ||
            (row.status === "pending" && row.retryable === true)),
      )
      .map((row) => [row.id, row]),
  );
  const fullyResolved = blocked.filter(
    (delivery) =>
      delivery.conflictIds.length > 0 &&
      delivery.conflictIds.every((id) => statusById.has(id)),
  );
  const archived = fullyResolved.filter((delivery) =>
    delivery.conflictIds.some((id) => statusById.get(id)?.status === "archived"),
  );
  const reopenIds = fullyResolved
    .filter((delivery) =>
      delivery.conflictIds.every((id) => statusById.get(id)?.status !== "archived"),
    )
    .map((delivery) => delivery.id);
  const resolvedIds = new Set(fullyResolved.map((delivery) => delivery.id));
  const unresolvedIds = blocked
    .filter((delivery) => !resolvedIds.has(delivery.id))
    .map((delivery) => delivery.id);
  if (unresolvedIds.length) {
    await db
      .update(syncRemoteResultDeliveries)
      .set({
        nextAttemptAt: new Date(Date.now() + 5 * 60_000),
        updatedAt: new Date(),
      })
      .where(
        and(
          inArray(syncRemoteResultDeliveries.id, unresolvedIds),
          eq(syncRemoteResultDeliveries.state, "blocked"),
          legacyDeliveryDestinationSql(),
        ),
      );
  }
  if (reopenIds.length) {
    await db
      .update(syncRemoteResultDeliveries)
      .set({
        state: "pending",
        nextAttemptAt: new Date(),
        lastError: null,
        lastHttpStatus: null,
        remoteConflictIds: [],
        updatedAt: new Date(),
      })
      .where(
        and(
          inArray(syncRemoteResultDeliveries.id, reopenIds),
          eq(syncRemoteResultDeliveries.state, "blocked"),
          legacyDeliveryDestinationSql(),
        ),
      );
  }
  for (const delivery of archived) {
    await db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as DB;
      const [retired] = await tx
        .update(syncRemoteResultDeliveries)
        .set({
          state: "superseded",
          nextAttemptAt: new Date(),
          claimToken: null,
          claimedAt: null,
          claimExpiresAt: null,
          lastError: "remote conflict archived; hub canonical truth retained",
          remoteConflictIds: [],
          updatedAt: new Date(),
        })
        .where(
          and(
            eq(syncRemoteResultDeliveries.id, delivery.id),
            eq(syncRemoteResultDeliveries.state, "blocked"),
            legacyDeliveryDestinationSql(),
          ),
        )
        .returning({ id: syncRemoteResultDeliveries.id });
      if (retired && delivery.aoaDeg != null) {
        await tx
          .update(syncSweepPromisePoints)
          .set({ status: "cancelled", updatedAt: new Date() })
          .where(
            and(
              eq(syncSweepPromisePoints.promiseId, delivery.promiseId),
              eq(syncSweepPromisePoints.aoaDeg, delivery.aoaDeg),
              inArray(syncSweepPromisePoints.status, ["active", "expired"]),
            ),
          );
      }
    });
    await completeMirroredPromiseIfReady(
      db,
      settings,
      delivery.promiseId,
      delivery.simJobId,
    );
  }
}

/** Reconcile remote authority without admitting a new engine job or waiting
 * on artifact transfer. Returning true means an admission-only pass may be
 * attempted later in this same scheduler tick, after higher-priority FAST
 * URANS has had the slot. */
export async function reconcileRemoteSolverTick(
  db: DB,
  engine: EngineClient,
  fence?: RemoteAdmissionFence,
): Promise<boolean> {
  if (fence) delete fence.observed;
  const [settings] = await db
    .select()
    .from(syncApiSettings)
    .where(eq(syncApiSettings.id, 1))
    .limit(1);
  try {
    assertRemoteSolverHubUrlContract(settings?.upstreamBaseUrl);
    assertRemoteSolverNodeEvidenceContract(
      settings?.remoteSolverEnabled ?? false,
    );
    if (!settings?.remoteSolverEnabled || !settings.upstreamBaseUrl) {
      if (settings?.remoteSolverLastStatus !== "disabled")
        await setStatus(db, "disabled", null);
      return false;
    }
    await measureRemoteReconciliationStep("capabilities", () =>
      refreshProgressiveWorkerCapabilities(db, engine, settings.remoteSolverRegisteredId),
    );
    if (!settings.remoteSolverRegisteredId || !settings.remoteSolverAuthToken) {
      if (!settings.upstreamSecret)
        throw new Error(
          "remote solver has no credential; an admin must install a rotated solver token or temporarily configure the bootstrap secret for first registration",
        );
      await registerSolver(db, settings);
    }
    let intake: {
      seen: number;
      errors: Array<{ executionId: string; error: string }>;
    };
    try {
      intake = await measureRemoteReconciliationStep("assignment_intake", () =>
        receiveProgressiveCampaignAssignments(db, engine),
      );
    } catch (error) {
      intake = {
        seen: 0,
        errors: [
          {
            executionId: "",
            error: error instanceof Error ? error.message : String(error),
          },
        ],
      };
    }
    if (intake.seen || intake.errors.length)
      console.log(
        JSON.stringify({ component: "progressive-remote-intake", ...intake }),
      );
    await measureRemoteReconciliationStep("lease_renewal", () =>
      renewMirroredPromiseLeases(db, engine, settings),
    );
    await measureRemoteReconciliationStep("promise_expiry", () =>
      expireMirroredRemotePromises(db, settings),
    );
    await measureRemoteReconciliationStep("rejected_results", () =>
      releaseUnacceptedPromiseResults(db, settings),
    );
    const { remoteCap, reservedCpuSlots, heartbeatResult } =
      await measureRemoteReconciliationStep("fleet_heartbeat", () =>
        reportRemoteSolverFleetHeartbeat(db, settings, { fence }),
      );
    if (heartbeatResult === "not_found") {
      await clearStaleRemoteSolverRegistration(db, settings);
      return false;
    }
    return (!fence || !!fence.observed) && remoteCap > 0 && reservedCpuSlots < remoteCap;
  } catch (e) {
    await setStatus(db, "error", e instanceof Error ? e.message : String(e));
    return false;
  }
}

/**
 * Drain remote evidence/cancellation outboxes after NEW-work admission. These
 * operations may stream archives or wait on the hub, so they must never stand
 * in front of free CPU capacity. The outboxes remain durable and bounded to
 * one publish/reuse operation per tick. Local evidence reclaim has its own
 * bounded single flight below so a deep reclaim backlog cannot delay result
 * delivery or consume its mocked/real transport sequence.
 */
export async function transferRemoteSolverTick(
  db: DB,
  engine: EngineClient,
): Promise<boolean> {
  const [settings] = await db
    .select()
    .from(syncApiSettings)
    .where(eq(syncApiSettings.id, 1))
    .limit(1);
  try {
    assertRemoteSolverHubUrlContract(settings?.upstreamBaseUrl);
    assertRemoteSolverNodeEvidenceContract(
      settings?.remoteSolverEnabled ?? false,
    );
    // Engine maintenance raises this durable fence while the writer is still
    // alive, then waits for the one already-running single-flight transfer to
    // settle before stopping the process. Re-read on every pass: an in-flight
    // pass keeps its exact claim and completes normally, while no later pass
    // may claim another delivery, cancellation, or reclaim row.
    if (settings?.remoteSolverTransferPaused) return false;
    // Retire abandoned legacy duplicates before source-unavailable handling or
    // terminal reconciliation sees them. Dedicated progressive receipts still
    // own completion and reclaim; superseding transport grants neither.
    const retiredProgressiveDeliveries =
      settings?.upstreamBaseUrl && settings.remoteSolverAuthToken
        ? await settleLegacyProgressiveDeliveries(db, settings)
        : 0;
    // Cancellation is an authority-release outbox, not solver work. Drain it
    // even while solving is disabled; a local pause must never strand an
    // upstream lease.
    if (settings?.upstreamBaseUrl && settings.remoteSolverAuthToken) {
      await processPendingPromiseCancellations(db, settings);
      await reopenResolvedConflictDeliveries(db, settings);
    }
    const releasedUnavailablePromises = settings?.upstreamBaseUrl
      ? await releaseSourceUnavailableRemotePromises(db, settings)
      : 0;
    const repairedCancelledJobs = settings?.upstreamBaseUrl
      ? await settleCancelledRemoteJobDeliveries(db, settings)
      : 0;
    if (!settings?.remoteSolverEnabled || !settings.upstreamBaseUrl) {
      if (settings?.upstreamBaseUrl && settings.remoteSolverAuthToken) {
        await cancelMirroredPromisesForDisabledSolver(db, engine, settings);
      }
      return false;
    }
    if (!settings.remoteSolverAuthToken) return false;
    const transfer = await runRemoteTransferSteps([
      {
        name: "promoted-parents",
        run: async () =>
          Boolean(await settlePromotedRemoteParentDeliveries(db, settings)),
      },
      {
        name: "accepted-results",
        run: () => processRemoteResultDeliveries(db, engine, settings),
      },
      {
        name: "fulfilled-upgrades",
        run: () => processFulfilledEvidenceUpgrades(db, engine, settings),
      },
      {
        name: "restart-checkpoints",
        run: () =>
          processRestartableRemotePrecalcCheckpoint(db, engine, settings),
      },
      {
        name: "terminal-progressive-mirror",
        run: async () => (await reconcileTerminalProgressiveMirror(db)).outcome === "reconciled",
      },
    ]);
    const processedDurableDelivery =
      Boolean(retiredProgressiveDeliveries) ||
      Boolean(releasedUnavailablePromises) ||
      Boolean(repairedCancelledJobs) ||
      transfer.processed;
    const readyPromiseIds = await readyMirroredPromiseIds(db, settings);
    if (readyPromiseIds.length) {
      await setStatus(db, "pushing", null);
      await runWithConcurrency(
        readyPromiseIds,
        activeReconcileConcurrency(),
        async (promiseId) => {
          await completeMirroredPromiseIfReady(db, settings, promiseId, null);
        },
      );
      await setStatus(db, "idle", null, {
        remoteSolverLastPushAt: new Date(),
      });
    }
    const reusedEvidence = await processReusablePromiseEvidence(
      db,
      engine,
      settings,
    );
    if (transfer.errors.length) {
      await setStatus(
        db,
        "error",
        transfer.errors
          .map((failure) => `${failure.step}: ${failure.message}`)
          .join("; ")
          .slice(0, 2000),
      );
    }
    return (
      processedDurableDelivery || readyPromiseIds.length > 0 || reusedEvidence
    );
  } catch (e) {
    await setStatus(db, "error", e instanceof Error ? e.message : String(e));
    return false;
  }
}

const scheduleRemoteTransferOnce = createSingleFlightBackgroundRunner(
  (error) => {
    console.error(
      "[sweeper] remote transfer pass failed:",
      error instanceof Error ? error.message : String(error),
    );
  },
);

/**
 * Start at most one durable transfer pass without holding the scheduler's
 * admission loop open. A large archive restore/upload may legitimately take
 * minutes; CPU refill and authority heartbeats must continue every poll
 * interval during that I/O. The durable row claims provide restart safety,
 * while this process-local single-flight guard prevents overlapping drains.
 */
export function scheduleRemoteSolverTransfer(
  db: DB,
  engine: EngineClient,
): void {
  scheduleRemoteTransferOnce(() => transferRemoteSolverTick(db, engine));
}

export async function reclaimRemoteSolverEvidenceTick(
  db: DB,
  engine: EngineClient,
): Promise<number> {
  const [settings] = await db
    .select()
    .from(syncApiSettings)
    .where(eq(syncApiSettings.id, 1))
    .limit(1);
  if (
    !settings ||
    settings.remoteSolverTransferPaused ||
    !settings.upstreamBaseUrl ||
    !settings.remoteSolverAuthToken
  )
    return 0;
  assertRemoteSolverHubUrlContract(settings.upstreamBaseUrl);
  // Deletion still requires the current owning solver token to read back and
  // authenticate each exact bound hub archive. Missing/rotated credentials
  // leave the durable outbox and all local bytes intact.
  return runArchiveReclaimPass(
    (limit) =>
      processBrokeredRemoteEvidenceReclaims(db, settings, limit, engine),
    (limit) => reclaimProgressiveArchives(db, settings, limit),
  );
}

function remoteAdmissionHoldMessage(
  reason: RemoteEngineAdmissionHoldReason,
): string {
  switch (reason) {
    case "storage_pressure":
      return "storage admission is blocked; remote reconciliation continues but no new engine job will be submitted";
    case "safety_stop":
      return "global admission safety stop is active; remote reconciliation continues but no new engine job will be submitted";
    case "mesh_capability_unknown":
      return "engine mesh-recovery capability is unavailable or malformed; remote reconciliation continues but no new engine job will be submitted";
    case "higher_priority_fast_urans":
      return "higher-priority FAST URANS owns this scheduler tick; the remote promise remains active for the next admission opportunity";
    case "shared_capacity_full":
      return "shared scheduler capacity is full; the remote promise remains active while local or FAST work drains";
    case "engine_unavailable":
      return "engine admission is unavailable; remote reconciliation continues but no new engine job will be submitted";
  }
}

const pendingRemoteAdmissions = new WeakMap<DB, Promise<boolean>>();

/** Attempt only the NEW-engine-work part of remote solving. Reconciliation is
 * deliberately absent: callers run it once, early, then call this boundary
 * only after the local FAST lane and capability gate have been evaluated. */
export async function admitRemoteSolverTick(
  db: DB,
  engine: EngineClient,
  decision: RemoteEngineAdmissionDecision,
): Promise<boolean> {
  if (decision.kind === "hold")
    return admitRemoteSolverTickRun(db, engine, decision);
  const pending = pendingRemoteAdmissions.get(db);
  if (pending) return pending;
  const run = admitRemoteSolverTickRun(db, engine, decision);
  pendingRemoteAdmissions.set(db, run);
  try {
    return await run;
  } finally {
    pendingRemoteAdmissions.delete(db);
  }
}

async function admitRemoteSolverTickRun(
  db: DB,
  engine: EngineClient,
  decision: RemoteEngineAdmissionDecision,
): Promise<boolean> {
  const [settings] = await db
    .select()
    .from(syncApiSettings)
    .where(eq(syncApiSettings.id, 1))
    .limit(1);
  try {
    assertRemoteSolverHubUrlContract(settings?.upstreamBaseUrl);
    assertRemoteSolverNodeEvidenceContract(
      settings?.remoteSolverEnabled ?? false,
    );
    if (
      !settings?.remoteSolverEnabled ||
      !settings.upstreamBaseUrl ||
      !settings.remoteSolverAuthToken
    ) {
      return false;
    }
    if (decision.kind === "hold") {
      await setStatus(db, "idle", remoteAdmissionHoldMessage(decision.reason));
      return false;
    }
    if (decision.fence && (!decision.fence.observed ||
        decision.fence.observed.solverId !== settings.remoteSolverRegisteredId)) return false;
    const observed = decision.fence?.observed;
    const pilotWindowId = observed?.pilotWindowId ?? undefined;
    const ordinary = observed?.pilotWindowId === null ? ordinaryCompactFences.get(observed) : undefined;
    if (observed) ordinaryCompactFences.delete(observed);
    const meshRecoveryVersion = parsedMeshRecoveryVersion(
      decision.meshRecoveryVersion,
    );
    if (meshRecoveryVersion == null) {
      await setStatus(
        db,
        "idle",
        remoteAdmissionHoldMessage("mesh_capability_unknown"),
      );
      return false;
    }
    const remoteCap = configuredRemoteCpuCap(settings);
    if (!remoteCap) {
      await setStatus(db, "idle", "remote solver CPU cap is zero");
      return false;
    }

    const remoteOnly = configuredDeploymentRole() === "remote-solver";
    const disk = remoteOnly ? await refreshDiskAdmission(db, engine) : null;
    if (disk && !disk.allowed && !disk.candidateFallbackEligible) {
      await setStatus(db, "idle", remoteAdmissionHoldMessage("storage_pressure"));
      return false;
    }
    const singleCandidate = remoteOnly &&
      (decision.diskCandidateFallback === true || disk?.allowed === false);
    return await withRemoteDiskAdmissionPass(singleCandidate, async () => {

      // A node cap is a weighted token budget, not a singleton-job switch. One
      // polar remains serial internally (the promise composer guards that
      // promise), while independent promises fill every available token.
      const maxAdmissionsPerTick = singleCandidate ? 1 : remoteAdmissionsPerTick();
      const MAX_ASSIGNMENT_INSPECTIONS_PER_TICK = singleCandidate ? 1 : Math.max(
        maxAdmissionsPerTick,
        Math.min(remoteCap, 96),
      );
      let admitted = false;
      let assignedCount = 0;
      let submittedCount = 0;
      const outcomes = { submitted: 0, waiting: 0, observe: 0, stop_required: 0, identity_conflict: 0, error: 0, skipped: 0 };
      let batches = 0;
      let lastOutcome: string | null = null;
      const attemptedAssignments = new Set<string>();
      const rolling = remoteOnly && !singleCandidate;
      const width = Math.min(activeReconcileConcurrency(), MAX_PROGRESSIVE_START_CONCURRENCY);
      const starting = new Map<string, { id: string; slots: number; done: Promise<void> }>();
      let writeFailure: { error: unknown } | undefined;

      const submit = async (jobId: string, batch?: PilotAdmissionBatch) => {
        let submitted = false;
        try {
          try {
            const outcome = await submitProgressiveRemoteJob(db, engine, jobId, fetch, pilotWindowId, batch, ordinary);
            submitted = outcome.kind === "submitted";
            if (!submitted) lastOutcome = outcome.kind;
            if (outcome.kind === "stop_required") {
              await db.update(simJobs).set({
                status: "cancelled",
                engineState: "cancel_pending",
                error: outcome.reason,
              }).where(eq(simJobs.id, jobId));
            }
            outcomes[outcome.kind]++;
          } catch (error) {
            outcomes.error++;
            await db.update(simJobs).set({
              error: error instanceof Error ? error.message : String(error),
            }).where(eq(simJobs.id, jobId));
          }
          await db.update(simJobs).set({ updatedAt: new Date() }).where(eq(simJobs.id, jobId));
          return submitted;
        } finally {
          await batch?.finish(jobId, submitted);
        }
      };
      const launch = (id: string, slots: number, batch?: PilotAdmissionBatch) => {
        const done = submit(id, batch).then((submitted) => {
          if (submitted) {
            admitted = true;
            submittedCount++;
          }
          starting.delete(id);
        }, (error) => {
          writeFailure ??= { error };
          starting.delete(id);
        });
        starting.set(id, { id, slots, done });
      };
      const drain = () => Promise.all([...starting.values()].map(start => start.done));

      try {
        for (let attempt = 0; attempt < MAX_ASSIGNMENT_INSPECTIONS_PER_TICK;) {
          // Snapshot both budgets together. A completion during any await can
          // only make this turn conservative, never create an extra permit.
          const pending = [...starting.values()];
          const remaining = maxAdmissionsPerTick - submittedCount - pending.length;
          let availableSlots = remoteCap - (await remoteReservedCpuSlots(db, settings, pending));
          if (writeFailure) break;
          if (availableSlots <= 0 || remaining <= 0) {
            if (!pending.length) break;
            // A wait/refusal can return capacity while a sibling is still
            // authorizing. Recount after the first such opportunity.
            await Promise.race(pending.map(start => start.done));
            continue;
          }
          if (engineBackoffActive()) {
            await setStatus(
              db,
              "error",
              "remote solver is waiting for the shared engine connection backoff",
            );
            break;
          }
          if (pending.length) {
            if (!pilotWindowId && await remotePromisePrecalcRecoveryDue(db, decision.uransRecoveryVersion)) {
              await drain();
              continue;
            }
          } else if (!pilotWindowId && await submitRemotePromisePrecalcRecoveries(
            db, engine, meshRecoveryVersion, decision.uransRecoveryVersion,
          )) {
            admitted = true;
            submittedCount++;
            await setStatus(db, "solving", null, { remoteSolverLastPromiseAt: new Date() });
            break;
          }
          if (remoteDiskCandidateAttempted()) break;
          // Several group members can finish together during the pressure
          // read. Refresh only the free launch lanes. Keep charging the full
          // earlier snapshot against CPU, inspection and per-tick budgets.
          const occupied = rolling && pilotWindowId ? starting.size : pending.length;
          const concurrency = Math.min(
            width - occupied, remaining, MAX_ASSIGNMENT_INSPECTIONS_PER_TICK - attempt, availableSlots,
          );
          const assigned = await db.execute(sql`
            SELECT job.id, job.admission_cpu_slots FROM sim_jobs job JOIN sync_sweep_promises promise ON promise.id::text = job.request_payload->>'syncPromiseId'
            WHERE job.status = 'pending' AND job.engine_state IS NULL AND job.engine_job_id IS NULL
              AND job.request_payload->>'remoteSolver' = 'true' AND job.request_payload ? 'remoteProgressiveExecution'
              AND promise.registered_solver_id = ${settings.remoteSolverRegisteredId}::uuid
              AND promise.source_base_url = ${syncBase(settings)} AND job.request_payload->>'upstreamBaseUrl' = ${syncBase(settings)}
              AND promise.status = 'active' AND promise."expiresAt" > clock_timestamp()
              AND NOT EXISTS (SELECT 1 FROM progressive_worker_submission_intents intent WHERE intent.sim_job_id = job.id)
              ${
                attemptedAssignments.size
                  ? sql`AND job.id NOT IN (${sql.join(
                      [...attemptedAssignments].map((id) => sql`${id}::uuid`),
                      sql`, `,
                    )})`
                  : sql``
              }
            ORDER BY job."createdAt" ASC, job.id ASC LIMIT ${concurrency}
          `);
          if (writeFailure || engineBackoffActive()) break;
          if (assigned.length) {
            batches++;
            assignedCount += assigned.length;
            for (const job of assigned) attemptedAssignments.add(String(job.id));
            // Shape the whole parallel batch before any authorization request.
            // Oversized/invalid rows consume only this bounded inspection; later
            // affordable siblings can still fill the exact remaining headroom.
            const affordable = assigned.filter((job) => {
              const slots = Number(job.admission_cpu_slots);
              if (
                !Number.isSafeInteger(slots) ||
                slots < 1 ||
                slots > availableSlots
              )
                return false;
              availableSlots -= slots;
              return true;
            });
            outcomes.skipped += assigned.length - affordable.length;
            attempt += assigned.length;
            const pilots = rolling && pilotWindowId
              ? affordable.filter(job => job.admission_cpu_slots === 1).map(job => String(job.id))
              : [];
            const batch = pilots.length > 1 ? new PilotAdmissionBatch(db, pilots, {
              solverId: decision.fence!.observed!.solverId, upstream: syncBase(settings),
              authToken: settings.remoteSolverAuthToken!,
            }) : undefined;
            for (const job of affordable) {
              const id = String(job.id);
              launch(id, Number(job.admission_cpu_slots), pilots.includes(id) ? batch : undefined);
            }
            if (singleCandidate) break;
            if (!rolling) await drain();
            else if (starting.size === width || (affordable.length > 0 &&
              (availableSlots === 0 || remaining === affordable.length)))
              await Promise.race([...starting.values()].map(start => start.done));
            continue;
          }
          // No legacy claim or serial recovery may race an unresolved start.
          if (pilotWindowId) break;
          if (pending.length) {
            await drain();
            continue;
          }
          attempt++;
          const mirrored = await mirroredRemotePromiseIds(db, settings);
          let outcome: RemotePromiseSubmitResult | null = null;
          let occupiedOutcome: RemotePromiseSubmitResult | null = null;
          // A running polar is intentionally serial, but it must not become a
          // node-wide head-of-line block. Walk every already-mirrored promise and
          // admit the first independently runnable polar before asking the hub for
          // another lease. Busy/waiting work still owns this admission cycle when
          // no sibling is runnable; it must not cause an unnecessary upstream
          // claim or bypass a pending corrective PRECALC owner.
          for (const promiseId of mirrored) {
            const candidate = await submitMirroredRemotePromise(
              db,
              engine,
              settings,
              promiseId,
              meshRecoveryVersion,
            );
            if (candidate.kind === "submitted") {
              outcome = candidate;
              break;
            }
            if (singleCandidate && remoteDiskCandidateAttempted()) {
              outcome = candidate;
              break;
            }
            if (candidate.kind === "busy") {
              occupiedOutcome = candidate;
            } else if (
              candidate.kind === "waiting" &&
              occupiedOutcome?.kind !== "busy"
            ) {
              occupiedOutcome = candidate;
            } else if (!occupiedOutcome) {
              outcome = candidate;
            }
          }
          // A previously busy serial polar is useful only when no independent
          // promise was submitted. Never let that stale observation overwrite a
          // real admission and prematurely stop the multi-slot refill loop.
          outcome =
            outcome?.kind === "submitted" ? outcome : (occupiedOutcome ?? outcome);
          if (
            outcome?.kind !== "submitted" &&
            !remoteDiskCandidateAttempted() &&
            !engineBackoffActive() &&
            outcome?.kind !== "waiting" &&
            (await remoteReservedCpuSlots(db, settings)) < remoteCap
          ) {
            // Busy mirrored polars are serial only within their own promise. They
            // must not stop a node-wide refill while the hub can lease another
            // independent polar. The authoritative per-solver promise cap still
            // decides whether another lease is available.
            const claimed = await claimRemoteWork(
              db,
              engine,
              settings,
              meshRecoveryVersion,
            );
            if (claimed && (claimed.kind === "submitted" || !outcome))
              outcome = claimed;
          }
          if (outcome?.kind === "submitted") {
            admitted = true;
            submittedCount += 1;
            continue;
          }
          // `busy` is an idempotent race on an already-composed promise. It does
          // not justify admitting a second job for that same promise, but another
          // tick can safely retry it once the owner advances.
          if (outcome?.kind === "busy") {
            admitted = true;
            break;
          }
          if (outcome && "reason" in outcome) lastOutcome = outcome.kind;
          break;
        }
      } finally {
        // Keep the existing single-flight owner through every launched write,
        // including an early exit, selection failure or exhausted inspection cap.
        await drain();
      }
      if (writeFailure) throw writeFailure.error;
      if (admitted) await setStatus(db, "solving", null);
      if (assignedCount || submittedCount || lastOutcome)
        console.log(
          JSON.stringify({
            component: "progressive-remote-admission",
            assigned: assignedCount,
            submitted: submittedCount,
            batches,
            outcomes,
            lastOutcome,
          }),
        );
      return admitted;
    });
  } catch (e) {
    await setStatus(db, "error", e instanceof Error ? e.message : String(e));
    return false;
  }
}

/** Compatibility wrapper for direct callers and focused remote-solver tests.
 * Production orchestration uses the explicit two-phase functions above. */
export async function remoteSolverTick(
  db: DB,
  engine: EngineClient,
  decision: RemoteEngineAdmissionDecision = {
    kind: "allow",
    meshRecoveryVersion: 0,
  },
): Promise<boolean> {
  const ready = await reconcileRemoteSolverTick(db, engine);
  const admitted = ready
    ? await admitRemoteSolverTick(db, engine, decision)
    : false;
  await transferRemoteSolverTick(db, engine);
  return admitted;
}
