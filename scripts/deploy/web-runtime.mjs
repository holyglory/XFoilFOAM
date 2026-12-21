// Next reads external rewrites from routes-manifest.json even on a custom
// server. Bind only the server-side destination, before starting that server.
import { createHash } from "node:crypto";
import { readFileSync, renameSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import config from "../../apps/web/next.config.ts";
import { webSourceIdentity } from "../../apps/web/source-identity.mjs";

const root = fileURLToPath(new URL("../../", import.meta.url));
const dist = new URL("../../apps/web/.next-build/", import.meta.url);
const file = new URL("routes-manifest.json", dist);
const seal = new URL("deployment.sha256", dist);
const buildId = readFileSync(new URL("BUILD_ID", dist), "utf8").trim();
const routes = JSON.parse(readFileSync(file, "utf8"));
const compiled = "http://node-api:4000/api/:path*";

function apiRoute(rewrites) {
  const found = rewrites.afterFiles.filter((r) => r.source === "/api/:path*");
  if (found.length !== 1) throw Error("Expected one server API rewrite.");
  return found[0];
}

if (buildId !== webSourceIdentity(root) || process.env.NEXT_PUBLIC_API_URL === undefined)
  throw Error("Web source or public build configuration missing or changed.");

const route = apiRoute(routes.rewrites);
const previous = route.destination;
// Normalize the only runtime field so a restart can verify the same seal.
route.destination = compiled;
const digest = createHash("sha256")
  .update(JSON.stringify([buildId, process.env.NEXT_PUBLIC_API_URL, routes]))
  .digest("hex");

if (process.argv[2] === "seal") {
  if (previous !== compiled) throw Error("Unexpected Web build rewrite.");
  writeFileSync(seal, digest, { flag: "wx" });
} else if (process.argv[2] === "bind") {
  if (readFileSync(seal, "utf8") !== digest)
    throw Error("Web build routing or public base changed. Rebuild the deployment image.");
  const { destination } = apiRoute(await config.rewrites());
  const url = URL.canParse(destination) && new URL(destination);
  if (!url || !["http:", "https:"].includes(url.protocol) || url.username ||
      url.password || url.search || url.hash || (previous !== compiled && previous !== destination))
    throw Error("Invalid Web server API routing.");
  if (previous !== destination) {
    route.destination = destination;
    const temp = new URL("routes-manifest.json.tmp", dist);
    writeFileSync(temp, JSON.stringify(routes), { mode: 0o600 });
    renameSync(temp, file);
  }
} else {
  throw Error("Expected seal or bind.");
}
