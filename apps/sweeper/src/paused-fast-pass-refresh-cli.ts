import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import type { PausedFastPassScope } from "@aerodb/db/progressive-fast-pass-planner";

const HELP = `HUB only. Refresh existing dirty Stage 2 pages on a paused adopted campaign.
node --import tsx src/paused-fast-pass-refresh-cli.ts preview|apply
  --campaign-id UUID --epoch-id UUID --generation-id UUID --plan-revision-id UUID
  --scope-signature SHA256 --expires-at YYYY-MM-DDTHH:mm:ss.sssZ
  --work-id UUID [--work-id UUID ...] [--review-sha256 SHA256]
Use 1–8 distinct work IDs in review order and a UTC expiry within ten minutes.
Only apply accepts and requires the preview digest. Neither action claims or dispatches work.`;

const option = { type: "string", multiple: true } as const;

export function parsePausedFastPassRefresh([action, ...args]: string[]) {
  if ((action !== "preview" && action !== "apply") || args.includes("--"))
    throw Error("Use preview or apply");
  const { values } = parseArgs({
    args, strict: true, allowPositionals: false,
    options: {
      "campaign-id": option, "epoch-id": option, "generation-id": option, "plan-revision-id": option,
      "scope-signature": option, "expires-at": option, "work-id": option, "review-sha256": option,
    },
  });
  const one = (entries?: string[]) => {
    if (entries?.length !== 1) throw Error("Missing or repeated FAST argument");
    return entries[0];
  };
  const scope: PausedFastPassScope = {
    campaignId: one(values["campaign-id"]), epochId: one(values["epoch-id"]),
    generationId: one(values["generation-id"]), planRevisionId: one(values["plan-revision-id"]),
    scopeSignature: one(values["scope-signature"]), expiresAt: one(values["expires-at"]),
    workIds: values["work-id"] ?? [],
  };
  if (action === "preview" && !values["review-sha256"]) return { action, scope } as const;
  const reviewSha256 = one(values["review-sha256"]);
  if (action !== "apply" || !/^[a-f0-9]{64}$/.test(reviewSha256)) throw Error("Invalid FAST approval");
  return { action, scope, reviewSha256 } as const;
}

export async function runPausedFastPassRefresh(args: string[]) {
  const command = parsePausedFastPassRefresh(args);
  const { assertProgressiveStorageEvidenceRecoveryRole } = await import("@aerodb/db/progressive-storage-recovery-scope");
  assertProgressiveStorageEvidenceRecoveryRole();
  if (!process.env.DATABASE_URL?.trim()) throw Error("HUB database required");
  const planner = await import("@aerodb/db/progressive-fast-pass-planner");
  const scope = planner.validatePausedFastPassScope(command.scope);
  const { createClient } = await import("@aerodb/db/client");
  const client = createClient({ max: 1, connection: {
    application_name: "paused-fast-pass-refresh", lock_timeout: "50ms", statement_timeout: "2s",
  } });
  try {
    const result = command.action === "preview"
      ? await planner.previewPausedFastPassRefresh(client.db, scope)
      : await planner.applyPausedFastPassRefresh(client.db, scope, command.reviewSha256);
    return { version: 1, action: command.action, result };
  } finally {
    await client.sql.end({ timeout: 5 });
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const args = process.argv.slice(2);
  if (args.length === 1 && args[0] === "--help") console.log(HELP);
  else runPausedFastPassRefresh(args).then(receipt => console.log(JSON.stringify(receipt))).catch(() => {
    console.error("Paused FAST refresh unconfirmed. Check the exact HUB pages before any further review.");
    process.exitCode = 1;
  });
}
