import { analysisContentHash } from "@aerodb/db/analysis-target";
import { createClient } from "@aerodb/db/client";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { configuredDeploymentRole } from "./config";
import { attemptRpc, exactId, packedBytes } from "./hz-attempt-wire";
import {
  NativeReportStore,
  nativeCloudProof,
  nativeHubOwner,
  requireReviewed,
  type NativeSource,
} from "./hz-native-report-proof";
import { nativeWorkerSource, verifyNativeRepair } from "./hz-native-report-worker";
import { reportHash, requireReportProof as check } from "./registered-worker-report-read";

// Only installed peers. Never transmit code, cloud credentials or a destination.
export async function nativeReaderBuild() {
  const sha = createHash("sha256");
  for (const file of [
    "hz-native-report-peer.ts",
    "hz-native-report-repair.ts",
    "hz-native-report-proof.ts",
    "hz-native-report-worker.ts",
    "hub-workload-gcs.ts",
    "hz-attempt-transfer-fence.ts",
    "hz-settled-attempt-receipt.ts",
    "hz-settled-report-bounds.ts",
    "hz-attempt-wire.ts",
    "hz-point-history-relay.ts",
    "registered-worker-report-read.ts",
    "report-archive-broker-client.ts",
    "worker-result-archive.ts",
    "../../../packages/db/src/registered-worker-archive-owner.ts",
    "config.ts",
    "worker-report-volume-cli.ts",
    "worker-report-volume.ts",
    "../../../packages/db/src/analysis-target.ts",
    "../../../packages/db/src/attempt-evidence-catalog.ts",
    "../../../packages/db/src/progressive-cfd-settlement.ts",
    "../../../packages/db/src/progressive-report-archive.ts",
    "../../../packages/db/src/progressive-report-reader.ts",
    "../../../packages/db/src/progressive-remote-execution.ts",
    "../../../packages/db/src/progressive-remote-report.ts",
    "../../../packages/db/src/progressive-remote-point-projection.ts",
  ])
    sha
      .update(file)
      .update("\0")
      .update(await readFile(new URL(file, import.meta.url)))
      .update("\0");
  return sha.digest("hex");
}

async function nativeRequest(r: Record<string, any>) {
  const build = await nativeReaderBuild();
  const hub = r.operation === "native_cloud";
  const apply = r.operation === "native_install";
  check(
    r.build === build && configuredDeploymentRole() === (hub ? "hub" : "remote-solver"),
    "Native operator or role changed",
  );
  const client = createClient({
    max: 1,
    connection: {
      application_name: "hz_native_report_repair",
      default_transaction_read_only: apply ? "off" : "on",
      statement_timeout: "5s",
      lock_timeout: "400ms",
      idle_in_transaction_session_timeout: "5s",
    },
  });
  try {
    const job = exactId(r.job);
    if (r.operation === "native_inspect") {
      const source = await nativeWorkerSource(client.db, job);
      requireReviewed(source);
      return source;
    }
    const source = r.source as NativeSource;
    requireReviewed(source);
    check(source.points[0]?.job === job, "Foreign worker assignment");
    if (hub) {
      const owner = await nativeHubOwner(client.db, source);
      const store = new NativeReportStore(process.env.AIRFOILFOAM_EVIDENCE_BUCKET ?? "", r.account);
      const packed = await store.verify(source, owner.envelope);
      check(
        analysisContentHash(owner) === analysisContentHash(await nativeHubOwner(client.db, source)),
        "Hub authority changed during read",
      );
      return {
        read: {
          hub: owner.hub,
          hubState: owner.hubState,
          stopSha256: owner.stopSha256,
          proof: nativeCloudProof(source, build, owner),
          readAt: Date.now(),
        },
        packed: packed.toString("base64"),
      };
    }
    check(
      (apply && typeof r.planSha256 === "string" && reportHash.test(r.planSha256)) ||
        (r.operation === "native_preview" && r.planSha256 === undefined),
      "Expected preview or pinned installation",
    );
    check(
      !process.env.AIRFOILFOAM_REPORT_VOLUME_DIR ||
        process.env.AIRFOILFOAM_REPORT_VOLUME_DIR === "/data/airfoilfoam/report-archives/v1",
      "Unexpected working volume",
    );
    return await verifyNativeRepair(client.db, source, packedBytes(r.packed), r.read, build, r.planSha256);
  } finally {
    await client.sql.end({ timeout: 1 });
  }
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  await attemptRpc(nativeRequest);
