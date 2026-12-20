import { HistoryOperationError } from "@aerodb/core/point-history-protocol";
import { analysisContentHash } from "@aerodb/db/analysis-target";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { isDeepStrictEqual, parseArgs } from "node:util";
import { exactId, packedBytes } from "./hz-attempt-wire";
import { nativeReaderBuild } from "./hz-native-report-peer";
import {
  checkCloudRead,
  requireReviewed,
  type NativeCloudRead,
  type NativeSource,
} from "./hz-native-report-proof";
import { nativeRepairPlan } from "./hz-native-report-worker";
import { HistorySshEndpoint } from "./hz-point-history-relay";
import { reportHash, requireReportProof as check } from "./registered-worker-report-read";

const peer = "/app/apps/sweeper/src/hz-native-report-peer.ts";
async function request(hub: boolean, message: Record<string, unknown>) {
  // The existing SSH writer flag takes the shared deployment lock; the peer
  // separately sets every database connection except installation read-only.
  const endpoint = new HistorySshEndpoint(
    hub ? "airfoils.pro" : "hz-solver2",
    hub ? "app-sweeper-1" : "hz-solver2-sweeper-1",
    peer,
    true,
  );
  try {
    return await endpoint.ask(message);
  } catch (error) {
    throw new HistoryOperationError(
      String(message.operation),
      error instanceof HistoryOperationError ? error.category : "integrity",
    );
  } finally {
    await endpoint.close();
  }
}

export function verifiedNativeReceipt(
  source: NativeSource,
  read: NativeCloudRead,
  build: string,
  ack: Record<string, unknown>,
  expected?: string,
) {
  const { planSha256, state, ...receipt } = ack;
  const plan = nativeRepairPlan(
    source,
    read,
    build,
    receipt.originalProof as string,
    receipt.presentBefore as boolean,
  );
  check(
    isDeepStrictEqual(plan, receipt) &&
      planSha256 === analysisContentHash(plan) &&
      (expected === undefined
        ? state === (plan.presentBefore ? "already-present" : "preview")
        : planSha256 === expected && state === "installed-and-verified" && !plan.presentBefore),
    "Unverified repair acknowledgement",
  );
  // Only fixed metadata leaves the controller. No arbitrary peer fields.
  return { ...plan, state, planSha256, readAt: read.readAt };
}

export async function repairNativeReport(argv: string[]) {
  const { positionals, values: v } = parseArgs({
    args: argv,
    allowPositionals: true,
    options: {
      job: { type: "string" },
      "hub-account-file": { type: "string" },
      "plan-sha256": { type: "string" },
    },
  });
  const apply = positionals[0] === "apply",
    expected = v["plan-sha256"];
  check(
    positionals.length === 1 &&
      ((apply && expected && reportHash.test(expected)) ||
        (positionals[0] === "preview" && expected === undefined)) &&
      v["hub-account-file"],
    "Expected preview or apply with a reviewed plan",
  );
  const job = exactId(v.job);
  const account = (await readFile(v["hub-account-file"], "utf8")).trim();
  check(/^[a-z0-9-]+@[a-z0-9.-]+\.gserviceaccount\.com$/.test(account), "Expected workload account pin");
  const build = await nativeReaderBuild();
  const source: NativeSource = await request(false, { operation: "native_inspect", job, build });
  requireReviewed(source);
  const b = source.bundles[0]!;
  check(source.points[0]!.job === job, "Foreign repair job");
  const cloud = await request(true, { operation: "native_cloud", job, source, build, account });
  checkCloudRead(source, build, cloud.read);
  const bytes = packedBytes(cloud.packed);
  check(
    bytes.length === b.storedByteSize && createHash("sha256").update(bytes).digest("hex") === b.storedSha256,
    "Transfer identity changed",
  );
  const ack = await request(false, {
    operation: apply ? "native_install" : "native_preview",
    job,
    source,
    build,
    planSha256: expected,
    packed: cloud.packed,
    read: cloud.read,
  });
  return verifiedNativeReceipt(source, cloud.read, build, ack, expected);
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    console.log(JSON.stringify(await repairNativeReport(process.argv.slice(2))));
  } catch (error) {
    const remote =
      error instanceof HistoryOperationError &&
      /^native_(inspect|cloud|preview|install)$/.test(error.operation)
        ? error
        : null;
    console.error(
      JSON.stringify({
        operation: "hz_native_report_repair",
        stage: remote?.operation ?? "controller",
        category: remote?.category ?? "input_or_integrity",
        state: "held",
        retryable: false,
      }),
    );
    process.exitCode = 1;
  }
}
