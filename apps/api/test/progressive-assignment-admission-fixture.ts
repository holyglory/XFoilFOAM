import Fastify from "fastify";
import { setTimeout as delay } from "node:timers/promises";
import { installSyncAdmission, syncRequestSignal } from "../src/sync-admission";

/** Real admission hooks and elapsed handler time; no solver execution or evidence. */
export async function assignmentAdmissionFixture(source: typeof fetch, delayMs = 20) {
  const app = Fastify();
  installSyncAdmission(app);
  let admitted = 0, refused = 0, active = 0, maxActive = 0;
  app.addHook("onResponse", async (_request, reply) => {
    if (reply.statusCode === 503) refused++;
  });
  const handler = async (request: { url: string; headers: Record<string, unknown> }, reply: { code: (status: number) => unknown; type: (mime: string) => unknown }) => {
    admitted++;
    active++;
    maxActive = Math.max(maxActive, active);
    try {
      await delay(delayMs, undefined, { signal: syncRequestSignal() });
      const response = await source(`https://assignment-fixture.invalid${request.url}`, {
        redirect: "error",
        headers: { "x-xfoilfoam-solver-token": String(request.headers["x-xfoilfoam-solver-token"]) },
      });
      reply.code(response.status);
      reply.type("application/json");
      return await response.text();
    } finally { active--; }
  };
  app.get("/api/sync/v1/progressive-executions", handler);
  app.get("/api/sync/v1/progressive-executions/:executionId", handler);
  // These retain their real independent admission classes during an assignment wait.
  app.get("/api/sync/v1/progressive-executions/:executionId/control", async () => ({ kind: "stop" }));
  app.post("/api/sync/v1/progressive-executions/:executionId/reports", async () => ({ accepted: true }));
  app.post("/api/sync/v1/solvers/:id/heartbeat", async () => ({ accepted: true }));
  const address = await app.listen({ host: "127.0.0.1", port: 0 });
  const fetcher: typeof fetch = (input, init) => {
    const url = new URL(String(input));
    return fetch(`${address}${url.pathname}${url.search}`, init);
  };
  return {
    fetcher,
    close: () => app.close(),
    stats: () => ({ admitted, refused, maxActive }),
  };
}
