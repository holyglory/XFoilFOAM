import { parseArgs } from "node:util";
import { createClient } from "./client";
import { REGISTERED_STEADY_MAINTENANCE } from "./registered-steady-maintenance";
import {
  enableRegisteredShortWorkOnly, endRegisteredShortWorkOnly,
  previewRegisteredShortWorkOnly, registeredShortWorkOnlyStatus, isRegisteredShortWorkOnlyTargetedPolicy,
} from "./registered-short-work-only";

async function main() {
  const { values, positionals } = parseArgs({ allowPositionals: true, options: {
    solver: { type: "string" }, until: { type: "string" },
    "expect-sha256": { type: "string" }, window: { type: "string" }, policy: { type: "string" },
  } });
  const [action] = positionals;
  if (positionals.length !== 1 || !action || !["preview","enable","status","end"].includes(action) || !values.solver)
    throw new Error("Usage: registered-short-work-only preview|enable|status|end --solver UUID (preview/enable: --until UTC; enable: --expect-sha256 SHA; end: --window UUID; preview/enable: --policy subsonic-fast-targeted-only-v1|subsonic-fast-targeted-rho-only-v1|subsonic-steady-maintenance-v2)");
  if ((action === "preview" || action === "enable") && (!values.until || !values.until.endsWith("Z")))
    throw new Error("An explicit absolute UTC expiry ending in Z is required");
  if (values.policy !== undefined) {
    if (!["preview", "enable"].includes(action) || (values.policy !== REGISTERED_STEADY_MAINTENANCE
      && !isRegisteredShortWorkOnlyTargetedPolicy(values.policy)))
      throw new Error("An explicit supported policy is available only for preview/enable");
    if (values.window !== undefined || (action === "preview" && values["expect-sha256"] !== undefined))
      throw new Error("Explicit preview/enable cannot mix options from another action");
    for (const option of ["policy", "solver", "until", "expect-sha256"]) {
      const count = process.argv.slice(2).filter(arg => arg === `--${option}` || arg.startsWith(`--${option}=`)).length;
      if (count > 1) throw new Error("Explicit preview/enable requires unambiguous single options");
    }
  }
  const client = createClient();
  try {
    let result;
    switch (action) {
      case "preview":
        result = await client.db.transaction(tx => previewRegisteredShortWorkOnly(
          tx as unknown as typeof client.db, values.solver!, new Date(values.until!), values.policy,
        ), { isolationLevel: "repeatable read", accessMode: "read only" });
        break;
      case "enable":
        result = await enableRegisteredShortWorkOnly(client.db, values.solver, new Date(values.until!), values["expect-sha256"] ?? "", values.policy);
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
