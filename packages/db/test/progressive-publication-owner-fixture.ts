import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import type { DB } from "../src/client";
import { simJobs, syncApiSettings, syncSweepPromises } from "../src/schema";
import { readyLegacyRemoteResultJobs } from "../../../apps/sweeper/src/remote-solver";

export async function verifyProgressivePublicationOwner(
  db: DB,
  executionId: string,
) {
  const rollback = new Error("Restore isolated publication owner fixture");
  try {
    await db.transaction(async (transaction) => {
      const connection = transaction as unknown as DB;
      const [settings] = await connection
        .select()
        .from(syncApiSettings)
        .where(eq(syncApiSettings.id, 1));
      await connection.execute(
        sql`UPDATE sim_jobs SET status='done' WHERE id=${executionId}::uuid`,
      );
      const [promise] = await connection.execute(
        sql`SELECT request_payload->>'syncPromiseId' AS id FROM sim_jobs WHERE id=${executionId}::uuid`,
      );
      await connection.execute(
        sql`UPDATE sync_sweep_promises SET status='active',"expiresAt"=clock_timestamp()+interval '1 hour' WHERE id=${promise.id}::uuid`,
      );
      const [empty] = await connection.execute(
        sql`SELECT count(*)::integer AS count FROM results WHERE sim_job_id=${executionId}::uuid`,
      );
      expect(empty.count).toBe(0);
      expect(
        (await readyLegacyRemoteResultJobs(connection, settings)).some(
          (job) => job.id === executionId,
        ),
      ).toBe(false);
      await connection.execute(
        sql`UPDATE sim_jobs SET request_payload=request_payload-'remoteProgressiveExecution' WHERE id=${executionId}::uuid`,
      );
      expect(
        (await readyLegacyRemoteResultJobs(connection, settings)).some(
          (job) => job.id === executionId,
        ),
      ).toBe(false);

      // Removing the job marker does not revoke the promise's progressive
      // identity. A legacy positive control needs its own promise and job.
      const [sourceJob] = await connection
        .select()
        .from(simJobs)
        .where(eq(simJobs.id, executionId));
      const [sourcePromise] = await connection
        .select()
        .from(syncSweepPromises)
        .where(eq(syncSweepPromises.id, String(promise.id)));
      const [legacyPromise] = await connection
        .insert(syncSweepPromises)
        .values({
          sourceInstanceId: sourcePromise.sourceInstanceId,
          sourceInstanceName: sourcePromise.sourceInstanceName,
          sourceBaseUrl: sourcePromise.sourceBaseUrl,
          registeredSolverId: sourcePromise.registeredSolverId,
          airfoilId: sourcePromise.airfoilId,
          simulationPresetRevisionId: sourcePromise.simulationPresetRevisionId,
          expiresAt: new Date(Date.now() + 3_600_000),
          requestPayload: {
            remoteSolver: true,
            solverId: settings.remoteSolverRegisteredId,
          },
        })
        .returning();
      const legacyExecutionId = randomUUID();
      await connection.insert(simJobs).values({
        id: legacyExecutionId,
        engineJobId: legacyExecutionId,
        airfoilId: sourceJob.airfoilId,
        bcIds: sourceJob.bcIds,
        simulationPresetRevisionId: sourceJob.simulationPresetRevisionId,
        referenceChordM: sourceJob.referenceChordM,
        status: "done",
        requestPayload: {
          remoteSolver: true,
          syncPromiseId: legacyPromise.id,
          upstreamBaseUrl: legacyPromise.sourceBaseUrl,
        },
      });
      expect(
        (await readyLegacyRemoteResultJobs(connection, settings)).some(
          (job) => job.id === legacyExecutionId,
        ),
      ).toBe(true);
      throw rollback;
    });
  } catch (error) {
    if (error !== rollback) throw error;
  }
}
