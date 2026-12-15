import { execFileSync, fork } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { createClient, type DB } from "../src/client";
import { databaseUrl } from "../src/env";

export async function withRegisteredRoundDatabases(
  source: DB,
  run: (
    hub: ReturnType<typeof createClient>,
    worker: ReturnType<typeof createClient>,
    url: string,
    requests: { method: string; path: string; status: number }[],
  ) => Promise<void>,
  options: { emptyAirfoilCatalog?: boolean } = {},
) {
  const [row] = await source.execute(sql`SELECT current_database() AS name`);
  const url = new URL(databaseUrl()),
    origin = String(row!.name);
  if (
    !["localhost", "127.0.0.1", "[::1]"].includes(url.hostname) ||
    !url.port ||
    ["5432", "5544"].includes(url.port) ||
    !/^(enrollment_|dc2_case_)[0-9a-f]{32}$/.test(origin)
  )
    throw Error("Expected the governed disposable campaign fixture database");
  const adminUrl = new URL(url);
  adminUrl.pathname = "/postgres";
  const admin = createClient({ url: adminUrl.href, max: 1 });
  const suffix = randomUUID().replaceAll("-", ""),
    hubName = "collision_hub_" + suffix,
    workerName = "collision_worker_" + suffix;
  const conn = (name: string) => {
    const u = new URL(url);
    u.pathname = "/" + name;
    return u.href;
  };
  const dir = await mkdtemp(join(tmpdir(), "registered-collision-"));
  const media = join(dir, "media");
  await mkdir(media);
  const pgEnv = {
    ...process.env,
    PGHOST: url.hostname,
    PGPORT: url.port,
    PGUSER: decodeURIComponent(url.username),
    PGPASSWORD: decodeURIComponent(url.password),
  };
  let hub: ReturnType<typeof createClient> | undefined,
    worker: ReturnType<typeof createClient> | undefined;
  let server: ReturnType<typeof fork> | undefined;
  let exited: Promise<unknown> | undefined;
  const copies: string[] = [];
  try {
    // The campaign's pool stays usable. Copy a consistent committed snapshot
    // without terminating another check's connections to obtain a template.
    async function copyDatabase(from: string, to: string, empty: string[] = []) {
      const dump = execFileSync(
        "pg_dump",
        ["--no-owner", "--no-privileges", "--dbname", from, ...empty.map((name) => `--exclude-table-data=public.${name}`)],
        {
          env: pgEnv,
          encoding: "utf8",
          maxBuffer: 160 * 1024 * 1024,
          timeout: 60000,
        },
      );
      await admin.sql`CREATE DATABASE ${admin.sql(to)}`;
      copies.push(to);
      // PG17 dump clients include this session setting even for a PG16 source.
      const supported = dump.replace(/^SET transaction_timeout = 0;\r?$/m, "");
      execFileSync(
        "psql",
        ["-X", "-q", "-v", "ON_ERROR_STOP=1", "--dbname", to],
        {
          env: pgEnv,
          input: supported,
          stdio: ["pipe", "ignore", "pipe"],
          timeout: 90000,
        },
      );
    }
    await copyDatabase(origin, hubName);
    hub = createClient({ url: conn(hubName), max: 4 });
    // Restore an independent worker with the same schema and no hub execution
    // history. A cascading TRUNCATE fires the immutable history guards even
    // on an empty table. Exclude these tables' data and all dependants up front.
    const empty = await hub.sql`WITH RECURSIVE edges(parent, child) AS (
        SELECT confrelid, conrelid FROM pg_constraint WHERE contype='f'
        UNION SELECT inhparent, inhrelid FROM pg_inherits
      ), excluded(id) AS (
        SELECT oid FROM pg_class WHERE relnamespace='public'::regnamespace
          AND (relname IN ('sim_jobs','sync_sweep_promises','registered_remote_solvers')
            OR (${options.emptyAirfoilCatalog === true} AND relname='airfoils'))
        UNION SELECT child FROM edges JOIN excluded ON edges.parent=excluded.id
      )
      SELECT relname FROM pg_class WHERE relnamespace='public'::regnamespace
        AND oid IN (SELECT id FROM excluded) ORDER BY relname`;
    const names = empty.map((row) => String(row.relname));
    if (!names.includes("sim_jobs") || names.some((name) => !/^[a-z_][a-z0-9_]*$/.test(name)))
      throw new Error("Unexpected worker fixture table inventory");
    await copyDatabase(hubName, workerName, names);
    worker = createClient({ url: conn(workerName), max: 6 });
    const [existing] = await worker.sql`SELECT EXISTS (SELECT FROM sim_jobs)
      OR EXISTS (SELECT FROM sync_sweep_promises) OR EXISTS (SELECT FROM registered_remote_solvers)
      OR (${options.emptyAirfoilCatalog === true} AND EXISTS (SELECT FROM airfoils)) AS imported`;
    if (existing?.imported !== false) throw new Error("Worker inherited hub execution data");
    const root = fileURLToPath(new URL("../../../", import.meta.url));
    server = fork(
      join(root, "apps/api/test/registered-replacement-round-server.ts"),
      [],
      {
        cwd: join(root, "apps/api"),
        execArgv: ["--import", "tsx"],
        env: {
          ...process.env,
          DATABASE_URL: conn(hubName),
          AIRFOILFOAM_DEPLOYMENT_ROLE: "hub",
          MEDIA_DIR: media,
        },
        stdio: ["ignore", "ignore", "pipe", "ipc"],
      },
    );
    exited = once(server, "exit");
    let err = "";
    server.stderr?.on("data", (chunk) => {
      err = (err + String(chunk)).slice(-1200);
    });
    const requests: { method: string; path: string; status: number }[] = [];
    const ready = new Promise<string>((resolve, reject) => {
      server!.on(
        "message",
        (msg: {
          kind: string;
          url?: string;
          method?: string;
          path?: string;
          status?: number;
        }) => {
          if (msg.kind === "ready" && msg.url) resolve(msg.url);
          if (msg.kind === "request" && msg.method && msg.path && msg.status)
            requests.push({
              method: msg.method,
              path: msg.path,
              status: msg.status,
            });
        },
      );
      server!.once("error", reject);
      server!.once("exit", () =>
        reject(Error("Registered hub did not start: " + err)),
      );
    });
    await run(hub, worker, await ready, requests);
  } finally {
    if (server?.connected) server.send("close");
    if (server && exited) {
      const deadline = setTimeout(() => server?.kill("SIGTERM"), 5000);
      try {
        await exited;
      } finally {
        clearTimeout(deadline);
      }
    }
    await Promise.all([worker?.sql.end(), hub?.sql.end()]);
    try {
      for (const name of copies.reverse())
        await admin.sql`DROP DATABASE ${admin.sql(name)}`;
    } finally {
      await admin.sql.end();
      await rm(dir, { recursive: true, force: true });
    }
  }
}
