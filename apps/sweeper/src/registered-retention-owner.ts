import { setTimeout as delay } from "node:timers/promises";
import { registeredWorkerArchiveOwner, type DB } from "@aerodb/db";
import { registeredArchiveAdmissionDelay } from "@aerodb/core/registered-archive-read";
import { canonicalRemoteHubBaseUrl } from "@aerodb/core";
import { sql } from "drizzle-orm";
import { markRetirementFailure } from "./worker-retirement-diagnostics";
import { CHECKPOINT_RETENTION_CAPABILITY, CHECKPOINT_RETENTION_HEADER } from "@aerodb/db/progressive-checkpoint-authority";

export class ArchiveAdmissionBusy extends Error {
  constructor(readonly retryAfterMs: number) {
    super("Registered archive admission remains busy (HTTP 503)");
    markRetirementFailure(this, { phase: "checkpoint", code: "pre-admission-busy", httpStatus: 503 });
  }
}

type RetentionOwnerContext = {
  baseUrl: string; authToken: string; solverId: string; promiseId: string; assignmentSignature?: string;
};
type WorkingFileReverification = {
  version: 1;
  epochId: string;
  generationId: string;
  campaignId: string;
  planRevisionId: string;
  workerInstance: string;
  checkedAt: string;
};
const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;

function exactWorkingFileReverification(value: unknown): value is WorkingFileReverification {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const body = value as Record<string, unknown>;
  return body.version === 1 &&
    [body.epochId, body.generationId, body.campaignId, body.planRevisionId, body.workerInstance]
      .every(item => typeof item === "string" && uuid.test(item)) &&
    typeof body.checkedAt === "string" && Number.isFinite(Date.parse(body.checkedAt));
}

// The historical catalogue lives on the registered hub. Both point-level and
// job-level removal must defer to it until the original native reader changes ownership.
async function readRetentionOwner(
  id: string, baseUrl: string, authToken: string, expected: {
    solverId: string; promiseId: string; assignmentSignature?: string;
  }, signal: AbortSignal, requireCheckpointCheck: boolean, workingFileReverification = false,
  cancelledZeroOutput = false,
) {
  // The native release/restore operation has its own longer deadline. Keep the
  // ordinary HTTP request bounded independently of admission retry waits.
  const query = [
    requireCheckpointCheck ? `checkpoint=${CHECKPOINT_RETENTION_CAPABILITY}` : "",
    workingFileReverification ? "workingFileReverification=v1" : "",
    cancelledZeroOutput ? "cancelledZeroOutput=v1" : "",
  ].filter(Boolean).join("&");
  const res = await fetch(`${baseUrl}/progressive-executions/${id}/historical-raw-archives/retention-owner${query ? `?${query}` : ""}`, {
    redirect: "error",
    signal: requireCheckpointCheck ? signal : AbortSignal.any([signal, AbortSignal.timeout(10_000)]),
    headers: {
      accept: "application/json",
      "accept-encoding": "identity",
      "x-xfoilfoam-solver-token": authToken,
    },
  });
  const busy = await registeredArchiveAdmissionDelay(res);
  if (busy !== null) {
    await res.body?.cancel();
    throw new ArchiveAdmissionBusy(busy);
  }
  if (res.status !== 200 || !res.body || res.headers.get("content-type")?.split(";")[0] !== "application/json") {
    await res.body?.cancel();
    throw Error(`Registered retention owner unavailable (HTTP ${res.status})`);
  }
  if (requireCheckpointCheck && res.headers.get(CHECKPOINT_RETENTION_HEADER) !== CHECKPOINT_RETENTION_CAPABILITY) {
    await res.body.cancel();
    throw Error("Registered retention owner has not enabled checkpoint checks; saved case cleanup deferred");
  }
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const part of res.body as unknown as AsyncIterable<Uint8Array>) {
    size += part.length;
    if (size > 1024) throw Error("Registered retention owner exceeded its byte bound");
    chunks.push(Buffer.from(part));
  }
  const owner = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  if (owner?.version !== 1 || owner.executionId !== id || owner.solverId !== expected.solverId ||
      owner.promiseId !== expected.promiseId || typeof owner.assignmentSignature !== "string" ||
      !/^[a-f0-9]{64}$/.test(owner.assignmentSignature) ||
      (expected.assignmentSignature !== undefined && owner.assignmentSignature !== expected.assignmentSignature) ||
      typeof owner.historicalRaw !== "boolean" ||
      (workingFileReverification && !exactWorkingFileReverification(owner.workingFileReverification)))
    throw Error("Registered retention owner changed or was ambiguous");
  return owner as { assignmentSignature: string; historicalRaw: boolean; workingFileReverification?: WorkingFileReverification };
}

/** Both owner probes guard native release/restore, never a generic download.
 * Retry only validated capacity refusals, without replaying the expensive
 * archive read. Keep the checkpoint policy's three four-request passes and
 * their existing backoff under one deadline; a shorter caller still wins. */
async function readRetentionOwnerWithBusyRetry(
  id: string, context: RetentionOwnerContext, signal: AbortSignal, requireCheckpointCheck: boolean,
  workingFileReverification = false, cancelledZeroOutput = false,
) {
  const releaseSignal = AbortSignal.any([signal, AbortSignal.timeout(60_000)]);
  for (let attempt = 0; ; attempt++) {
    releaseSignal.throwIfAborted();
    try {
      const owner = await readRetentionOwner(id, context.baseUrl, context.authToken, context, releaseSignal,
        requireCheckpointCheck, workingFileReverification, cancelledZeroOutput);
      releaseSignal.throwIfAborted();
      return owner;
    } catch (error) {
      if (!(error instanceof ArchiveAdmissionBusy) || attempt >= 11) throw error;
      // Preserve the reader's exponential waits within each four-request pass
      // and the checkpoint policy's exact Retry-After between passes.
      const passAttempt = attempt % 4;
      const retryAfterMs = passAttempt === 3 ? error.retryAfterMs :
        Math.max(error.retryAfterMs, 1000 * 2 ** passAttempt);
      await delay(retryAfterMs, undefined, { signal: releaseSignal });
    }
  }
}

export async function assertOrdinaryRegisteredCustody(db: DB, id: string, signal: AbortSignal) {
  signal.throwIfAborted();
  const {baseUrl,authToken,envelope} = await registeredWorkerArchiveOwner(db,id);
  const owner = await readRetentionOwnerWithBusyRetry(id, { baseUrl, authToken,
    solverId: envelope.solverId, promiseId: envelope.promiseId, assignmentSignature: envelope.contentSignature,
  }, signal, false);
  if (owner.historicalRaw) throw Error("Historical raw gateway owns this execution");
  return envelope.contentSignature;
}

/** Bulk checkpoint removal needs a fresh affirmative check from the hub.
 * During a rolling upgrade an older hub can still serve archive custody, but
 * its v1 body alone cannot authorize deleting saved solver state. */
export async function assertRegisteredCheckpointReleased(
  db: DB, id: string, signal: AbortSignal,
  options: { legacyAssignment?: boolean; historical?: boolean; workingFileReverification?: boolean; cancelledZeroOutput?: boolean } = {},
) {
  signal.throwIfAborted();
  if (options.legacyAssignment && (options.workingFileReverification || options.cancelledZeroOutput))
    throw Error("Legacy checkpoint assignment cannot affirm the current dispatch");
  if (options.cancelledZeroOutput && !options.workingFileReverification)
    throw Error("Zero-output cancellation requires current dispatch affirmation");
  let context: RetentionOwnerContext;
  if (options.legacyAssignment) {
    // The historical cleanup path already proves signed per-point custody.
    // Retain that compatibility without inventing a missing legacy envelope.
    const [owned] = await db.execute(sql`SELECT s.remote_solver_registered_id AS solver_id,
      s.remote_solver_auth_token AS token,s.upstream_base_url AS base,p.id AS promise_id
      FROM sim_jobs j JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
      JOIN sync_api_settings s ON s.id=1 AND p.registered_solver_id=s.remote_solver_registered_id
        AND p.source_base_url=s.upstream_base_url AND j.request_payload->>'upstreamBaseUrl'=s.upstream_base_url
      WHERE j.id=${id}::uuid AND j.engine_job_id=j.id::text AND j.request_payload->>'remoteSolver'='true'`);
    if (!owned?.solver_id || !owned.promise_id || typeof owned.token !== "string" || !owned.token)
      throw Error("Registered checkpoint has no exact authenticated owner");
    context = { baseUrl: canonicalRemoteHubBaseUrl(String(owned.base)), authToken: owned.token,
      solverId: String(owned.solver_id), promiseId: String(owned.promise_id) };
  } else {
    const { baseUrl, authToken, envelope } = await registeredWorkerArchiveOwner(db, id);
    context = { baseUrl, authToken, solverId: envelope.solverId, promiseId: envelope.promiseId,
      assignmentSignature: envelope.contentSignature };
  }
  const owner = await readRetentionOwnerWithBusyRetry(id, context, signal, true,
    options.workingFileReverification === true, options.cancelledZeroOutput === true);
  if (!options.historical && owner.historicalRaw) throw Error("Historical raw gateway owns this execution");
  return owner.assignmentSignature;
}
