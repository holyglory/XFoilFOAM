import { eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import type { DB } from "@aerodb/db/client";
import { forceHistory } from "@aerodb/db/schema";
import { loadSolverHistorySource } from "@aerodb/db/solver-history-storage";
import { SolverHistoryGcsStore } from "@aerodb/core/solver-history-gcs";
import {
  decodeSolverHistory, encodeSolverHistory, type SolverHistoryArchiveIdentity,
} from "@aerodb/core/solver-history-storage";
import { archiveSolverHistory } from "../../sweeper/src/solver-history-archive";
import * as replay from "../src/progressive-polar-history";

// Same outer callbacks as the sync admission timer. The large samples run in
// isolated savepoints. A separate committed fixture checks actual contention.
export async function measureHistoryPush<T>(
  db: DB, samples: number, phase: string, run: () => Promise<T>,
) {
  const callbacks: number[] = [];
  const transaction = db.transaction.bind(db);
  const spy = vi.spyOn(db, "transaction").mockImplementation((action, config) =>
    transaction(async (tx) => {
      const start = performance.now();
      try { return await action(tx); }
      finally { callbacks.push(Math.round(performance.now() - start)); }
    }, config));
  const start = performance.now();
  try { return await run(); }
  finally {
    spy.mockRestore();
    console.info("polar-history", samples, phase, Math.round(performance.now() - start), JSON.stringify(callbacks));
  }
}

async function offload(db: DB, id: string, generation: string) {
  const source = await loadSolverHistorySource(db, "force_history", id);
  const sourceInstance = "progressive-history-" + generation;
  const encoded = encodeSolverHistory(sourceInstance, source);
  const identity: SolverHistoryArchiveIdentity = {
    ...source, ...encoded, sourceInstance, bucket: "fixture-evidence",
    objectKey: `solver-histories/v1/${id}/${encoded.storedSha256}.json.gz`,
    generation, crc32c: "AAAAAA==",
  };
  const store = {
    put: async () => identity,
    read: async (pointer: SolverHistoryArchiveIdentity) => decodeSolverHistory(encoded.stored, pointer),
  };
  const archived = await archiveSolverHistory(db, store, {
    bucket: identity.bucket, sourceInstance, sourceKind: "force_history", sourceId: id,
  });
  expect(archived.offloaded).toBe(true);
  return { archived, identity, store };
}

export async function withOffloadedReplay(
  db: DB, attemptId: string, run: () => Promise<void>, campaignId?: string,
) {
  const [history] = await db.select().from(forceHistory).where(eq(forceHistory.resultAttemptId, attemptId));
  const { archived, identity, store } = await offload(db, history.id, "9007199254740993123");
  const read = vi.spyOn(SolverHistoryGcsStore.prototype, "read").mockImplementation(async pointer => {
    expect(pointer.generation).toBe(identity.generation);
    if (campaignId) {
      const rows = await db.execute(sql`SELECT id FROM sim_campaigns WHERE id=${campaignId}::uuid FOR UPDATE NOWAIT`);
      expect(rows).toHaveLength(1);
      console.info("polar-history competing campaign acquired", rows.length === 1);
    }
    await new Promise(resolve => setTimeout(resolve, 100));
    return store.read(pointer);
  });
  try {
    await run();
    expect(read).toHaveBeenCalledTimes(1);
    const [current] = await db.select().from(forceHistory).where(eq(forceHistory.id, history.id));
    expect([current.t, current.cl, current.cd, current.cm]).toEqual([null, null, null, null]);
    expect(current.historyArchiveId).toBe(archived.archive.id);
  } finally {
    read.mockRestore();
    await db.update(forceHistory).set({ t: history.t, cl: history.cl, cd: history.cd, cm: history.cm })
      .where(eq(forceHistory.id, history.id));
  }
}

// Inject drift at the actual transaction boundaries. Always run the real
// verifier and roll each scenario back before the successful published replay.
export async function verifyHistoryDrift(
  db: DB, attemptId: string, setConnection: (connection: DB) => void,
  post: () => PromiseLike<{ statusCode: number; body: string }>,
) {
  const [row] = await db.select().from(forceHistory).where(eq(forceHistory.resultAttemptId, attemptId));
  const where = eq(forceHistory.id, row.id);
  expect(row.cdRms).toBeNull();
  const prepare = replay.prepareProgressiveHistoryReplay;
  for (const [change, at] of [
    ["sample", 0], ["null", 0], ["missing", 0], // Before preparation
    ["row", 1], ["generation", 2], ["owner", 3], // Before point, receipt and grant respectively
  ] as const) {
    const rollback = new Error("restore " + change);
    const spy = vi.spyOn(replay, "prepareProgressiveHistoryReplay");
    try {
      await expect(db.transaction(async raw => {
        const tx = raw as unknown as DB;
        setConnection(tx);
        let checks = 0;
        if (change === "sample") await tx.update(forceHistory).set({ cl: [...row.cl!.slice(0, -1), 17] }).where(where);
        if (change === "null") await tx.update(forceHistory).set({ cdRms: 0 }).where(where);
        if (change === "missing") await tx.delete(forceHistory).where(where);
        spy.mockImplementationOnce(async (...args) => {
          const verify = await prepare(...args);
          return async (locked, result, attempt) => {
            if (++checks === at) {
              if (change === "row") await locked.update(forceHistory).set({ sampleCount: row.sampleCount }).where(where);
              if (change === "owner") await locked.update(forceHistory).set({ resultAttemptId: null }).where(where);
              if (change === "generation") {
                await locked.update(forceHistory).set({ t: row.t, cl: row.cl, cd: row.cd, cm: row.cm }).where(where);
                await offload(locked, row.id, "9007199254740993124");
              }
            }
            await verify(locked, result, attempt);
          };
        });
        const deny = async () => {
          const response = await post();
          expect(response.statusCode, response.body).toBe(409);
          expect(response.body).toContain(at ? "force history changed after verification" :
            change === "missing" ? "force history has no exact owner" : "force history changed immutable values");
          expect(checks).toBe(at);
        };
        if (change === "generation") await withOffloadedReplay(tx, attemptId, deny);
        else await deny();
        throw rollback;
      })).rejects.toBe(rollback);
    } finally {
      spy.mockRestore();
      setConnection(db);
    }
  }
}
