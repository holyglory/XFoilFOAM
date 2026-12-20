import { createHash } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import type { HydratedForceHistory } from "@aerodb/db/solver-history-storage";
import {
  forceHistory as history, progressiveRemoteEvidenceReceipts as receipts,
  resultAttempts as attempts, solverHistoryArchives as archives,
  ProgressiveRemoteEvidenceConflict, type DB, type ProgressiveRemoteEvidenceDelivery,
  type progressiveRemotePointProjection, type readProgressiveRemoteEvidenceReceipt,
} from "@aerodb/db";
import { readStoredForceHistory } from "./solver-history-reader";

type Receipt = NonNullable<Awaited<ReturnType<typeof readProgressiveRemoteEvidenceReceipt>>>;
type History = NonNullable<ReturnType<typeof progressiveRemotePointProjection>["forceHistory"]>;

// Only numeric arrays and nullable scalars enter this local comparison. Keep
// null distinct from zero and include every sample, in its original order.
function digest(h: Pick<HydratedForceHistory, keyof History>) {
  const scalars = [h.clMean, h.clRms, h.cdMean, h.cdRms, h.strouhal, h.sheddingFreqHz, h.sampleCount];
  if (scalars.some(x => x !== null && !Number.isFinite(x)) ||
      [h.t, h.cl, h.cd, ...(h.cm === null ? [] : [h.cm])].some(a => !Array.isArray(a) || !a.every(Number.isFinite)))
    throw new ProgressiveRemoteEvidenceConflict("Receipted force history has invalid values");
  return createHash("sha256").update(JSON.stringify([h.t, h.cl, h.cd, h.cm, ...scalars])).digest("hex");
}

/** Reuse only a proved existing association within this one authenticated
 * delivery. Each transaction locks the same owner and exact tuple versions.
 * The archive is immutable and its FK stays pinned by the history lock. */
export async function prepareProgressiveHistoryReplay(
  db: DB, delivery: ProgressiveRemoteEvidenceDelivery, receipt: Receipt, expected: History,
) {
  const { resultId, resultAttemptId } = receipt;
  const snapshot = (connection: DB, samples: boolean) => connection.select({
    history: samples ? history : sql<null>`NULL`,
    archiveId: archives.id,
    pin: sql<string>`jsonb_build_array(
      ${history.id}, ${history}.tableoid::text, ${history}.xmin::text, ${history}.ctid::text,
      ${attempts}.tableoid::text, ${attempts}.xmin::text, ${attempts}.ctid::text,
      ${receipts}.tableoid::text, ${receipts}.xmin::text, ${receipts}.ctid::text,
      ${archives}.tableoid::text, ${archives}.xmin::text, ${archives}.ctid::text,
      ${history.historyArchiveId}, ${archives.sourceSha256}, ${archives.storedSha256}, ${archives.generation}
    )::text`,
  }).from(attempts)
    .innerJoin(receipts, eq(receipts.resultAttemptId, attempts.id))
    .innerJoin(history, and(eq(history.resultAttemptId, attempts.id), eq(history.resultId, attempts.resultId)))
    .leftJoin(archives, and(eq(archives.id, history.historyArchiveId), eq(archives.sourceId, history.id),
      eq(archives.resultId, history.resultId), eq(archives.resultAttemptId, attempts.id)))
    .where(and(
      eq(attempts.id, resultAttemptId), eq(attempts.resultId, resultId),
      eq(attempts.simJobId, delivery.engineJobId), eq(attempts.engineJobId, delivery.engineJobId),
      eq(attempts.aoaDeg, delivery.aoaDeg),
      sql`${attempts.engineCaseSlug} IS NOT DISTINCT FROM ${delivery.engineCaseSlug}`,
      eq(receipts.simJobId, delivery.engineJobId), eq(receipts.sequence, receipt.sequence),
      eq(receipts.pointContentSignature, delivery.progressiveEvidence.pointContentSignature),
      eq(receipts.remoteResultId, delivery.remoteResultId), eq(receipts.remoteResultAttemptId, delivery.remoteResultAttemptId),
      eq(receipts.storageOnly, receipt.storageOnly),
    ));

  const [observed] = await snapshot(db, true);
  if (!observed?.history || observed.history.historyArchiveId !== observed.archiveId)
    throw new ProgressiveRemoteEvidenceConflict("Receipted force history has no exact owner");
  const restored = await readStoredForceHistory(db, observed.history);
  if (digest(restored) !== digest(expected))
    throw new ProgressiveRemoteEvidenceConflict("Receipted force history changed immutable values");

  const { pin } = observed;
  return async (tx: DB, result: string, attempt: string) => {
    if (result !== resultId || attempt !== resultAttemptId)
      throw new ProgressiveRemoteEvidenceConflict("Force history belongs to another result or attempt");
    const [current] = await snapshot(tx, false).for("share", { of: [attempts, receipts, history] });
    if (!current || current.pin !== pin)
      throw new ProgressiveRemoteEvidenceConflict("Receipted force history changed after verification");
  };
}
