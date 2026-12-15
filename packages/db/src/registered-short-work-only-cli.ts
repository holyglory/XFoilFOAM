import { parseArgs } from "node:util";
import { createClient } from "./client";
import {
  enableRegisteredShortWorkOnly, endRegisteredShortWorkOnly,
  previewRegisteredShortWorkOnly, registeredShortWorkOnlyStatus,
} from "./registered-short-work-only";

async function main() {
  const { values, positionals } = parseArgs({ allowPositionals: true, options: {
    solver: { type: "string" }, until: { type: "string" },
    "expect-sha256": { type: "string" }, window: { type: "string" },
  } });
  const [action] = positionals;
  if (positionals.length !== 1 || !action || !["preview","enable","status","end"].includes(action) || !values.solver)
    throw new Error("Usage: registered-short-work-only preview|enable|status|end --solver UUID (preview/enable: --until UTC; enable: --expect-sha256 SHA; end: --window UUID)");
  if ((action === "preview" || action === "enable") && (!values.until || !values.until.endsWith("Z")))
    throw new Error("An explicit absolute UTC expiry ending in Z is required");
  const client = createClient();
  try {
    let result;
    switch (action) {
      case "preview":
        result = await client.db.transaction(tx => previewRegisteredShortWorkOnly(
          tx as unknown as typeof client.db, values.solver!, new Date(values.until!),
        ), { isolationLevel: "repeatable read", accessMode: "read only" });
        break;
      case "enable":
        result = await enableRegisteredShortWorkOnly(client.db, values.solver, new Date(values.until!), values["expect-sha256"] ?? "");
        break;
      case "status": result = await registeredShortWorkOnlyStatus(client.db, values.solver); break;
      case "end": result = await endRegisteredShortWorkOnly(client.db, values.solver, values.window ?? ""); break;
    }
    console.log(JSON.stringify(result));
  } finally { await client.sql.end({ timeout: 5 }); }
}
main().catch(error => {
  console.error(error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
