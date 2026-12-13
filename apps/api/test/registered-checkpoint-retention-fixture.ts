import Fastify from "fastify";
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect } from "vitest";
import type { DB } from "@aerodb/db";
import { registerRetentionOwnerRead } from "../src/registered-retention-owner";

/** Use the real hub route and database hold, with a preauthenticated registered
 * principal. Authentication itself remains covered by the sync API fixture. */
export async function verifyRegisteredCheckpointRetention(db: DB, id: string, held: boolean, ordinaryHeld = held) {
  const [owner] = await db.execute(sql`SELECT s.id,s.instance_id AS "instanceId",s.auth_token_hash AS "authTokenHash",
    d.promise_id AS "promiseId",d.content_signature AS "assignmentSignature"
    FROM progressive_remote_dispatches d JOIN registered_remote_solvers s ON s.id=d.solver_id
    WHERE d.sim_job_id=${id}::uuid`);
  if (!owner) throw Error("Checkpoint fixture has no registered source dispatch");
  const principal = { id: String(owner.id), instanceId: String(owner.instanceId), authTokenHash: String(owner.authTokenHash) };
  const app = Fastify();
  registerRetentionOwnerRead(app, db, async () => principal);
  try {
    const url = `/api/sync/v1/progressive-executions/${id}/historical-raw-archives/retention-owner`;
    const response = await app.inject({ method: "GET", url: url + "?checkpoint=v1" });
    expect(response.statusCode, response.body).toBe(held ? 409 : 200);
    expect(response.headers["x-xfoilfoam-checkpoint-retention"]).toBe("v1");
    expect(response.headers["cache-control"]).toContain("no-store");
    if (held) expect(response.json()).toMatchObject({ code: "progressive_checkpoint_retained", executionId: id });
    else expect(response.json()).toEqual({ version: 1, executionId: id, solverId: owner.id,
      promiseId: owner.promiseId, assignmentSignature: owner.assignmentSignature, historicalRaw: false });
    expect((await app.inject({ method: "GET", url })).statusCode).toBe(ordinaryHeld ? 409 : 200);
    expect((await app.inject({ method: "GET", url: url + "?ignoreCheckpoint=true" })).statusCode).toBe(400);
    principal.id = randomUUID();
    expect((await app.inject({ method: "GET", url: url + "?checkpoint=v1" })).statusCode).toBe(404);
  } finally { await app.close(); }
}
