import { setTimeout as delay } from "node:timers/promises";
import { registeredWorkerArchiveOwner, type DB } from "@aerodb/db";
import { readRegisteredArchive, registeredArchiveAdmissionDelay } from "@aerodb/core/registered-archive-read";
import { canonicalRemoteHubBaseUrl } from "@aerodb/core";
import { sql } from "drizzle-orm";
import { CHECKPOINT_RETENTION_CAPABILITY, CHECKPOINT_RETENTION_HEADER } from "@aerodb/db/progressive-checkpoint-authority";

export class ArchiveAdmissionBusy extends Error {
  constructor(readonly retryAfterMs: number) {
    super("Registered archive admission remains busy (HTTP 503)");
  }
}

// The historical catalogue lives on the registered hub. Both point-level and
// job-level removal must defer to it until the original native reader changes ownership.
async function readRetentionOwner(
  id: string, baseUrl: string, authToken: string, expected: {
    solverId: string; promiseId: string; assignmentSignature?: string;
  }, signal: AbortSignal, requireCheckpointCheck: boolean,
) {
  const res = await readRegisteredArchive(`${baseUrl}/progressive-executions/${id}/historical-raw-archives/retention-owner${requireCheckpointCheck ? `?checkpoint=${CHECKPOINT_RETENTION_CAPABILITY}` : ""}`,
    authToken,requireCheckpointCheck ? signal : AbortSignal.any([signal, AbortSignal.timeout(10_000)]),"application/json");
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
      typeof owner.historicalRaw !== "boolean") throw Error("Registered retention owner changed or was ambiguous");
  return owner as { assignmentSignature: string; historicalRaw: boolean };
}

export async function assertOrdinaryRegisteredCustody(db: DB, id: string, signal: AbortSignal) {
  const {baseUrl,authToken,envelope} = await registeredWorkerArchiveOwner(db,id);
  const owner = await readRetentionOwner(id, baseUrl, authToken, {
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
  options: { legacyAssignment?: boolean; historical?: boolean } = {},
) {
  signal.throwIfAborted();
  let context: { baseUrl: string; authToken: string; solverId: string; promiseId: string; assignmentSignature?: string };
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
  // Only retry this read-only authorization probe, never the restore/download
  // that preceded it. One deadline covers all archive-reader retries, waits and
  // response validation; a shorter caller deadline still wins. The archive
  // reader makes at most four requests per pass, so three passes cap this at 12.
  const releaseSignal = AbortSignal.any([signal, AbortSignal.timeout(60_000)]);
  let owner: Awaited<ReturnType<typeof readRetentionOwner>>;
  for (let attempt = 0; ; attempt++) {
    releaseSignal.throwIfAborted();
    try {
      owner = await readRetentionOwner(id, context.baseUrl, context.authToken, context, releaseSignal, true);
      break;
    } catch (error) {
      if (!(error instanceof ArchiveAdmissionBusy) || attempt >= 2) throw error;
      await delay(error.retryAfterMs, undefined, { signal: releaseSignal });
    }
  }
  releaseSignal.throwIfAborted();
  if (!options.historical && owner.historicalRaw) throw Error("Historical raw gateway owns this execution");
  return owner.assignmentSignature;
}
