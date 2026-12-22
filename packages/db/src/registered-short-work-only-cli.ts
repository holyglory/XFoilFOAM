import { parseArgs } from "node:util";
import { createClient } from "./client";
import { REGISTERED_FAST_PILOT } from "./registered-fast-pilot";
import { isRhoCohortPolicy } from "./progressive-fast-rho-cohort";
import { REGISTERED_STEADY_MAINTENANCE } from "./registered-steady-maintenance";
import {
  enableRegisteredShortWorkOnly, endRegisteredShortWorkOnly, verifyRegisteredFastPilot,
  previewRegisteredShortWorkOnly, registeredShortWorkOnlyStatus, isRegisteredShortWorkOnlyTargetedPolicy,
} from "./registered-short-work-only";

async function main() {
  const { values, positionals } = parseArgs({ allowPositionals: true, options: {
    solver: { type: "string" }, until: { type: "string" },
    "cohort-review-sha256": {type:"string"},
    "wake-review-sha256": {type:"string"}, "rho-review-sha256": {type:"string"}, "gas-review-sha256": {type:"string"}, "gas-v2-review-sha256": {type:"string"},
    "expect-sha256": { type: "string" }, window: { type: "string" }, policy: { type: "string" },
  } });
  const [action] = positionals;
  if (positionals.length !== 1 || !action || !["preview","enable","status","verify-pilot","end"].includes(action) || !values.solver)
    throw new Error("Usage: registered-short-work-only preview|enable|status|verify-pilot|end --solver UUID (preview/enable: --until UTC; enable/verify-pilot: --expect-sha256 SHA; end/verify-pilot: --window UUID; preview/enable: --policy subsonic-fast-targeted-only-v1|subsonic-fast-targeted-rho-only-v1|subsonic-steady-maintenance-v2|paused-fast-pilot-only-v3 [--wake-review-sha256 SHA] [--rho-review-sha256 SHA] or --gas-review-sha256 SHA or --gas-v2-review-sha256 SHA; v4/v5/v6: --policy paused-fast-rho-cohort-v4|paused-fast-rho-compact-v5|paused-fast-finite-d-v6 --cohort-review-sha256 SHA)");
  if ((action === "preview" || action === "enable") && (!values.until || !values.until.endsWith("Z")))
    throw new Error("An explicit absolute UTC expiry ending in Z is required");
  const cohortDigest = values["cohort-review-sha256"];
  const singleLists = values["wake-review-sha256"]!==undefined || values["rho-review-sha256"]!==undefined || values["gas-review-sha256"]!==undefined || values["gas-v2-review-sha256"]!==undefined
    ? {gasV2ReviewSha256:values["gas-v2-review-sha256"],gasReviewSha256:values["gas-review-sha256"],wakeReviewSha256:values["wake-review-sha256"],rhoReviewSha256:values["rho-review-sha256"]} : undefined;
  if (isRhoCohortPolicy(values.policy)!==(cohortDigest!==undefined)
      || (cohortDigest!==undefined && (singleLists || !/^[a-f0-9]{64}$/.test(cohortDigest))))
    throw new Error("Each paused rho cohort requires only the exact --cohort-review-sha256 SHA");
  if ((values.policy===REGISTERED_FAST_PILOT)!==Boolean(singleLists) ||
      ((singleLists?.gasV2ReviewSha256 || singleLists?.gasReviewSha256) &&
        (singleLists.wakeReviewSha256 || singleLists.rhoReviewSha256 || (singleLists.gasReviewSha256 && singleLists.gasV2ReviewSha256))) ||
      (singleLists && Object.values(singleLists).some(digest=>digest!==undefined && !/^[a-f0-9]{64}$/.test(digest))))
    throw new Error("Dedicated FAST requires exact wake and/or rho hashes or a separate gas selector review hash");
  const reviews = cohortDigest ? {cohortReviewSha256:cohortDigest} : singleLists;
  if (values.policy !== undefined) {
    if (!["preview", "enable"].includes(action) || (values.policy !== REGISTERED_STEADY_MAINTENANCE
      && values.policy !== REGISTERED_FAST_PILOT && !isRhoCohortPolicy(values.policy) && !isRegisteredShortWorkOnlyTargetedPolicy(values.policy)))
      throw new Error("An explicit supported policy is available only for preview/enable");
    if (values.window !== undefined || (action === "preview" && values["expect-sha256"] !== undefined))
      throw new Error("Explicit preview/enable cannot mix options from another action");
    for (const option of ["policy", "solver", "until", "expect-sha256", "wake-review-sha256", "rho-review-sha256", "gas-review-sha256", "gas-v2-review-sha256", "cohort-review-sha256"]) {
      const count = process.argv.slice(2).filter(arg => arg === `--${option}` || arg.startsWith(`--${option}=`)).length;
      if (count > 1) throw new Error("Explicit preview/enable requires unambiguous single options");
    }
  }
  if (action === "verify-pilot" && (values.until !== undefined ||
      ["solver","window","expect-sha256"].some(option =>
        process.argv.slice(2).filter(arg => arg === `--${option}` || arg.startsWith(`--${option}=`)).length !== 1)))
    throw new Error("verify-pilot requires only --solver UUID --window UUID --expect-sha256 SHA");
  const client = createClient();
  try {
    let result;
    switch (action) {
      case "preview":
        result = await client.db.transaction(tx => previewRegisteredShortWorkOnly(
          tx as unknown as typeof client.db, values.solver!, new Date(values.until!), values.policy, reviews,
        ), { isolationLevel: "repeatable read", accessMode: "read only" });
        break;
      case "enable":
        result = await enableRegisteredShortWorkOnly(client.db, values.solver, new Date(values.until!), values["expect-sha256"] ?? "", values.policy, reviews);
        break;
      case "verify-pilot":
        result = await client.db.transaction(tx => verifyRegisteredFastPilot(
          tx as unknown as typeof client.db, values.solver!, values.window!, values["expect-sha256"]!,
        ), { isolationLevel: "repeatable read", accessMode: "read only" });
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
