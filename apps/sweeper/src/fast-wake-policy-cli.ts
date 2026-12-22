import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { FastWakeWorkerIdentityError } from "@aerodb/db/progressive-fast-wake-identity";
import type {
  activateFastWakePolicy, disableFastWakePolicy, FastWakePolicyScope, previewFastWakePolicy,
} from "@aerodb/db";

const HELP = `HUB only. Review a bounded steady simpleFoam FAST retry using blockmesh-cgrid-fast-wake-v1.
node --import tsx src/fast-wake-policy-cli.ts preview|activate|disable
  --campaign-id UUID --epoch-id UUID --generation-id UUID --plan-revision-id UUID
  --solver-id UUID --expires-at YYYY-MM-DDTHH:mm:ss.sssZ --unit-id UUID [--unit-id UUID ...]
  [--history two-paid-hard-v1 | --history two-paid-hard-v2 --predecessor-window-id UUID --scope-signature SHA256]
  [--review-sha256 SHA256]
Supply 1–8 distinct failed units in review order, or up to 16 for a verified V2 successor. Both mutations require the preview digest.
This command never resumes a campaign or starts a job.`;

const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const option = { type: "string", multiple: true } as const;
class InvalidCommand extends Error {}

type Command = { scope: FastWakePolicyScope } & (
  | { action: "preview" }
  | { action: "activate" | "disable"; reviewSha256: string }
);

type FastWakePolicyReceipt = { version: 1 } & (
  | { action: "preview"; result: Awaited<ReturnType<typeof previewFastWakePolicy>> }
  | { action: "activate"; result: Awaited<ReturnType<typeof activateFastWakePolicy>> }
  | { action: "disable"; result: Awaited<ReturnType<typeof disableFastWakePolicy>> }
);

export function parseFastWakePolicyCli([action, ...args]: string[]): Command {
  if (!["preview", "activate", "disable"].includes(action) || args.includes("--"))
    throw new InvalidCommand();
  // Collect every occurrence. A repeated scalar must never silently retarget a review.
  const { values } = parseArgs({
    args, strict: true, allowPositionals: false,
    options: {
      "campaign-id": option, "epoch-id": option, "generation-id": option,
      "plan-revision-id": option, "solver-id": option, "expires-at": option,
      history: option, "predecessor-window-id": option, "scope-signature": option, "unit-id": option, "review-sha256": option,
    },
  });
  function one(entries?: string[]) {
    if (entries?.length !== 1) throw new InvalidCommand();
    return entries[0];
  }
  const campaignId = one(values["campaign-id"]);
  const epochId = one(values["epoch-id"]);
  const generationId = one(values["generation-id"]);
  const planRevisionId = one(values["plan-revision-id"]);
  const solverId = one(values["solver-id"]);
  const expiresAt = one(values["expires-at"]);
  const unitIds = values["unit-id"] ?? [];
  const history = values.history && one(values.history);
  const successor = history==="two-paid-hard-v2";
  if (history!==undefined && history!=="two-paid-hard-v1" && !successor) throw new InvalidCommand();
  const prior = values["predecessor-window-id"] && one(values["predecessor-window-id"]);
  const signature = values["scope-signature"] && one(values["scope-signature"]);
  if (successor ? !prior || !uuid.test(prior) || !signature || !/^[a-f0-9]{64}$/.test(signature)
      : prior!==undefined || signature!==undefined) throw new InvalidCommand();
  if (unitIds.length < 1 || unitIds.length > (successor ? 16 : 8) || new Set(unitIds).size !== unitIds.length ||
      ![campaignId, epochId, generationId, planRevisionId, solverId, ...unitIds].every(id => uuid.test(id)) ||
      !Number.isFinite(Date.parse(expiresAt)) || new Date(expiresAt).toISOString() !== expiresAt)
    throw new InvalidCommand();
  const scope: FastWakePolicyScope = { campaignId, epochId, generationId, planRevisionId, solverId, expiresAt,
    unitIds, ...(history ? {history} : {}), ...(successor ? {predecessorWindowId:prior,scopeSignature:signature} : {}) };
  if (action === "preview" && !values["review-sha256"]) return { action, scope };
  const reviewSha256 = one(values["review-sha256"]);
  if ((action !== "activate" && action !== "disable") || !/^[a-f0-9]{64}$/.test(reviewSha256))
    throw new InvalidCommand();
  return { action, scope, reviewSha256 };
}

/** One dedicated process, without the sweeper service, its listeners or engine client. */
export async function runFastWakePolicyCli(args: string[]): Promise<FastWakePolicyReceipt> {
  const command = parseFastWakePolicyCli(args);
  const { action, scope } = command;
  const { assertProgressiveStorageEvidenceRecoveryRole, assertProgressiveStorageEvidenceRecoveryHost } =
    await import("@aerodb/db/progressive-storage-recovery-scope");
  assertProgressiveStorageEvidenceRecoveryRole();
  if (!process.env.DATABASE_URL?.trim()) throw new Error("HUB database required");
  const { createClient, previewFastWakePolicy, activateFastWakePolicy, disableFastWakePolicy } =
    await import("@aerodb/db");
  const client = createClient({ max: 1, connection: {
    application_name: "fast-wake-policy", lock_timeout: "3s", statement_timeout: "20s",
  } });
  try {
    await assertProgressiveStorageEvidenceRecoveryHost(client.db);
    // Disabling an existing grant needs only the matching immutable review,
    // even if its archives are unavailable or its deadline has passed.
    if (action === "disable") {
      const result = await disableFastWakePolicy(client.db, scope, command.reviewSha256);
      return { version: 1, action, result };
    }

    const bucket = process.env.AIRFOILFOAM_EVIDENCE_BUCKET?.trim();
    if (!bucket) throw new Error("HUB evidence bucket required");
    const { installProgressiveReportArchiveReader } = await import("@aerodb/db/progressive-report-reader");
    const { installProgressiveRetentionReader } = await import("@aerodb/db/progressive-remote-retention");
    const { ProgressiveReportArchiveStore } = await import("./progressive-report-archive-store");
    const { sweeperAttemptArchiveReader } = await import("./attempt-evidence-consumer-reader");
    const reports = new ProgressiveReportArchiveStore(bucket);
    installProgressiveRetentionReader(sweeperAttemptArchiveReader());
    installProgressiveReportArchiveReader({
      read(identity) {
        if (identity.sourceKind !== "remote" || identity.bucket !== bucket)
          throw new Error("Report is outside the configured HUB archive");
        return reports.read(identity);
      },
      visitRemoteJsonl: reports.visitRemoteJsonl.bind(reports),
      visitRemoteSharedResult: reports.visitRemoteSharedResult.bind(reports),
    });
    try {
      if (action === "preview")
        return { version: 1, action, result: await previewFastWakePolicy(client.db, scope) };
      return { version: 1, action, result: await activateFastWakePolicy(client.db, scope, command.reviewSha256) };
    } finally {
      installProgressiveReportArchiveReader(null);
    }
  } finally {
    await client.sql.end({ timeout: 5 });
  }
}

// A lost response can follow a committed change. Never echo SQL, signed bodies or arguments.
export function fastWakePolicyFailure(error: unknown, action?: string) {
  const invalid = error instanceof InvalidCommand ||
    (error instanceof Error && "code" in error && typeof error.code === "string" &&
      error.code.startsWith("ERR_PARSE_ARGS_"));
  return invalid
    ? { exitCode: 2, message: HELP }
    : action === "preview" && error instanceof FastWakeWorkerIdentityError
    ? { exitCode: 1, message: "FAST wake preview refused: worker identity or gateway changed.\n" +
        JSON.stringify(error.previewDiagnostic) }
    : { exitCode: 1, message: "FAST wake operation unconfirmed. Inspect the exact HUB policy and grants before retrying." };
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const args = process.argv.slice(2);
  if (args.length === 1 && args[0] === "--help") console.log(HELP);
  else runFastWakePolicyCli(args).then(receipt => console.log(JSON.stringify(receipt))).catch(error => {
    const { message, exitCode } = fastWakePolicyFailure(error,args[0]);
    console.error(message);
    process.exitCode = exitCode;
  });
}
