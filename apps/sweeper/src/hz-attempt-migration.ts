import type { RegisteredAttemptPin } from "./hz-attempt-registered-roster";
import { Readable } from "node:stream";
import { setTimeout as delay } from "node:timers/promises";
import type { AttemptEvidenceArchiveIdentity } from "@aerodb/db/attempt-evidence-catalog";
import type { AttemptEvidenceFreshVerification } from "@aerodb/db/attempt-evidence-projection";
import { readAttemptEvidenceCopy } from "./attempt-evidence-archive";
import { packedBytes } from "./hz-attempt-custody";
import { isConfirmOwnerBusy } from "./hz-attempt-confirmation";
import { HistoryOperationError, SETTLED_REPORT_SIZE_LIMIT } from "@aerodb/core/point-history-protocol";
export interface AttemptRelay {
  worker: (request: Record<string, unknown>, write?: boolean) => Promise<any>;
  api: (request: Record<string, unknown>) => Promise<any>;
  hub: (request: Record<string, unknown>) => Promise<any>;
}
export type HzAttemptOwnerRetry = {
  reason: "live_ingestion_lease" | "live_delivery_claim";
  proof: AttemptEvidenceFreshVerification;
};
export const MAX_ATTEMPT_OWNER_TRIES = 3;

function ownerRetry(reason: unknown, proof?: AttemptEvidenceFreshVerification): HzAttemptOwnerRetry {
  if (!proof || (reason !== "live_ingestion_lease" && reason !== "live_delivery_claim"))
    throw new HistoryOperationError("attempt_owner_retry", "integrity");
  return { reason, proof };
}
function matchesRegisteredPin(pin: RegisteredAttemptPin, ar: {
  id?: string; attemptId: string; resultId: string | null; simJobId: string | null;
  generation: string; sourceSha256: string; sourceByteSize: number; storedSha256: string; storedByteSize: number;
}) {
  return ar.id === pin.archive && ar.attemptId === pin.attempt && ar.resultId === pin.result && ar.simJobId === pin.job &&
    ar.generation === pin.generation && ar.sourceSha256 === pin.source_sha256 && ar.sourceByteSize === pin.source_byte_size &&
    ar.storedSha256 === pin.stored_sha256 && ar.storedByteSize === pin.stored_byte_size;
}

function checkApp(
  value: Record<string, any>,
  id: string,
  archive: string,
  identity: AttemptEvidenceArchiveIdentity,
  forced: boolean,
) {
  if (
    value.source !== "worker-volume" ||
    value.attemptId !== id ||
    value.archiveId !== archive ||
    value.forceArchive !== forced ||
    value.sourceSha256 !== identity.sourceSha256 ||
    value.sourceByteSize !== identity.sourceByteSize
  )
    throw Error("Wrong HZ application readback");
}
/** Each RPC owns at most one bounded host lock. The 0207 catalog and pending
 * 0208 event survive a lost controller reply at every boundary. */
export async function migrateHzAttempt(
  relay: AttemptRelay,
  id: string,
  instance: string,
  restore = false,
  registered?: RegisteredAttemptPin,
  retryOwner?: HzAttemptOwnerRetry,
  pendingEvent?: string,
) {
  try {
    for (let attempt = 1; ; attempt++) {
      const result = await transferHzAttempt(relay, id, instance, restore, registered, retryOwner, pendingEvent);
      if (!result.deferredOwner) return result;
      retryOwner = result.deferredOwner;
      if (attempt === MAX_ATTEMPT_OWNER_TRIES) return result;
      await delay(250 * attempt);
    }
  } catch (error) {
    // Keep an observed owner race pinned across a lost retry/read response.
    // The watch must not restart without the witness and count a limiter as a
    // finished visit. Permanent failures retain their original meaning.
    if (retryOwner && error instanceof HistoryOperationError && error.retryable && !isConfirmOwnerBusy(error.operation))
      return { deferredOwner: retryOwner };
    // A report can change representation after selection. The transition
    // restores a committed row before propagating a failed post-read.
    if (!restore && error instanceof HistoryOperationError &&
        error.operation === SETTLED_REPORT_SIZE_LIMIT && error.category === "input")
      return { limited: SETTLED_REPORT_SIZE_LIMIT };
    throw error;
  }
}

async function transferHzAttempt(relay: AttemptRelay, id: string, instance: string, restore: boolean,
  registered?: RegisteredAttemptPin, retryOwner?: HzAttemptOwnerRetry, pendingEvent?: string) {
  const prep = await relay.worker({ operation: "prepare", attemptId: id,
    ...(retryOwner ? { retryOwnerProof: retryOwner.proof, ownerRetryProtocol: 1 } : {}),
  });
  if (pendingEvent !== undefined && (prep.cold !== true || prep.eventId !== pendingEvent))
    throw new HistoryOperationError("attempt_pending_changed", "integrity");
  if (prep.retryOwner !== undefined) return { deferredOwner: ownerRetry(prep.retryOwner, retryOwner?.proof) };
  // A retry never converts a lost source/owner into a successful limited visit.
  if (prep.limited) {
    if (retryOwner) throw new HistoryOperationError("attempt_owner_recheck", "integrity");
    return { limited: prep.limited };
  }
  if (retryOwner) {
    const pinned = retryOwner.proof.direct;
    if (!prep.archive || prep.archive.id !== pinned.archiveId ||
        ["bucket", "objectKey", "generation", "crc32c", "sourceSha256", "sourceByteSize", "storedSha256", "storedByteSize"]
          .some(key => prep.archive[key] !== pinned[key as keyof typeof pinned]))
      throw new HistoryOperationError("attempt_owner_source_changed", "integrity");
  }
  if (registered && (!prep.archive || prep.archive.sourceInstance !== instance || !matchesRegisteredPin(registered, prep.archive)))
    return { limited: "registered-original-no-longer-matches" };
  if (restore && !prep.cold) return { alreadyInline: true };
  const fresh = await relay.hub(
    prep.archive
      ? { operation: "read", identity: prep.archive }
      : {
          operation: "put",
          instance: prep.instance,
          solver: prep.solver,
          proof: prep.proof,
          packed: prep.packed,
        },
  );
  const identity = fresh.identity as AttemptEvidenceArchiveIdentity;
  if (identity.attemptId !== id || identity.sourceInstance !== instance)
    throw Error("Unexpected GCS attempt owner");
  const packed = packedBytes(fresh.packed);
  await readAttemptEvidenceCopy(Readable.from([packed]), identity);
  if (restore)
    return {
      restored: await relay.worker(
        {
          operation: "restore",
          attemptId: id,
          archiveId: prep.archive.id,
          eventId: prep.eventId,
          ...fresh,
          pending: false,
          manualRestore: 1,
        },
        true,
      ),
    };
  let catalog;
  try {
    catalog = await relay.worker(
      { operation: "stage", enable: !prep.cold, ...fresh },
      true,
    );
  } catch (error) {
    if (
      prep.cold &&
      !(error instanceof HistoryOperationError && error.retryable)
    )
      await relay.worker(
        {
          operation: "restore",
          attemptId: id,
          archiveId: prep.archive.id,
          eventId: prep.eventId,
          ...fresh,
          pending: true,
        },
        true,
      );
    throw error;
  }
  if (
    catalog.attemptId !== id ||
    (prep.archive && catalog.id !== prep.archive.id)
  )
    throw Error("Changed HZ catalog");
  const archiveId = catalog.id,
    owner = { attemptId: id, archiveId };
  let eventId = prep.eventId,
    measurement;
  if (!prep.cold) {
    await relay.worker({ operation: "replay", ...owner }, true);
    const dependencies = await relay.worker({ operation: "science", ...owner });
    const app = await relay.api({
      operation: "api",
      ...owner,
      forceArchive: true,
    });
    checkApp(app, id, archiveId, identity, true);
    // Refresh the *recorded* generation after potentially slow scientific reads.
    const verified = await relay.hub({ operation: "read", identity });
    if (
      verified.identity.generation !== identity.generation ||
      verified.identity.objectKey !== identity.objectKey ||
      verified.identity.bucket !== identity.bucket ||
      !packedBytes(verified.packed).equals(packed)
    )
      throw Error("Fresh generation changed");
    const proof: AttemptEvidenceFreshVerification = {
      direct: {
        ...owner,
        bucket: identity.bucket,
        objectKey: identity.objectKey,
        generation: identity.generation,
        crc32c: identity.crc32c,
        storedSha256: identity.storedSha256,
        storedByteSize: identity.storedByteSize,
        sourceSha256: identity.sourceSha256,
        sourceByteSize: identity.sourceByteSize,
        verifiedAt: verified.identity.verifiedAt,
      },
      app,
      dependencies,
    };
    measurement = await relay.worker(
      { operation: "commit", ...owner, proof, ownerRetryProtocol: 1 },
      true,
    );
    if (measurement.retryOwner !== undefined) return { deferredOwner: ownerRetry(measurement.retryOwner, proof) };
    if (measurement.limited) return { limited: measurement.limited };
    eventId = measurement.eventId;
  }
  try {
    const app = await relay.api({
      operation: "api",
      ...owner,
      forceArchive: false,
    });
    checkApp(app, id, archiveId, identity, false);
    await relay.worker({ operation: "replay", ...owner }, true);
    // A failed row lock rolled back only this confirmation. Reuse the
    // genuine post-read and exact event for a short retry; the native confirm
    // rechecks ownership, source bytes, selection and job decisions each time.
    for (let attempt = 1; ; attempt++) {
      try {
        await relay.worker({ operation: "confirm", ...owner, eventId, app, confirmOwnerProtocol: 1 }, true);
        break;
      } catch (error) {
        if (attempt >= 3 || !(error instanceof HistoryOperationError) ||
            error.category !== "database_busy" || !error.retryable) throw error;
        await delay(250 * attempt);
      }
    }
  } catch (error) {
    // A deploy pause or disconnected confirmation may already have committed.
    // Re-enter through the durable event. Other failures restore pending rows.
    if (!(error instanceof HistoryOperationError && error.retryable))
      await relay.worker(
        {
          operation: "restore",
          ...owner,
          eventId,
          ...fresh,
          pending: true,
        },
        true,
      );
    throw error;
  }
  return {
    attemptId: id,
    archiveId,
    eventId,
    generation: identity.generation,
    alreadyShortened: prep.cold || measurement?.alreadyShortened === true,
    payloadBytesReclaimed: measurement?.payloadBytesReclaimed ?? 0,
    netValueBytesReclaimed: measurement?.netValueBytesReclaimed ?? 0,
  };
}
