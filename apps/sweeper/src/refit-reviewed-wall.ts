import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { reviewPublicationPage, verifyWallRefit, type DB } from "@aerodb/db";
import {
  assertProgressiveStorageEvidenceRecoveryRole,
  assertProgressiveStorageEvidenceRecoveryHost,
} from "@aerodb/db/progressive-storage-recovery-scope";
import { makeContext } from "./config";
import { runProgressiveFitBatch } from "./progressive-fitting";

/** One reviewed failed certificate, one normal fitter lease. Never steal the
 * job from a queue worker which acquired it after the requeue committed. */
export async function refitReviewedWall(
  db: DB,
  engine: Parameters<typeof runProgressiveFitBatch>[1],
  epoch: string,
  prediction: string,
  reviewed: string,
) {
  const page = await reviewPublicationPage(db, {
    epoch, limit: 1, wallPrediction: prediction, action: "requeue", reviewed,
  });
  if (!("selected" in page) || page.requeued !== 1)
    throw new Error("No matching wall refit");
  const prior = page.selected[0];
  const version = prior.version + 1;
  const { claimed, stored } = await runProgressiveFitBatch(
    db, engine, "reviewed-crossed-wall-refit", {
      requireSweeperEnabled: true, requireCfdEvidence: true, currentCampaignEvidenceOnly: true,
      reviewedRefit: { epoch, predictionId: prediction, version },
    },
  );
  const replacement = stored === 1 ? await verifyWallRefit(db, {
    epoch, prediction, oldModel: prior.model, version,
  }) : null;
  return { epoch, prediction, reviewed, prior: prior.model, version, requeued: 1,
    claimed, stored, replacement, verified: replacement !== null };
}

async function main() {
  const { values, tokens } = parseArgs({
    allowPositionals: false, strict: true, tokens: true,
    options: { epoch: { type: "string" }, prediction: { type: "string" },
      warm: { type: "boolean" }, preview: { type: "boolean" }, apply: { type: "string" } },
  });
  const { epoch, prediction, apply } = values;
  if (!epoch || !prediction || tokens.length !== 3 ||
      [values.warm, values.preview, apply].filter(x => x !== undefined).length !== 1)
    throw new Error("One exact wall review required");
  assertProgressiveStorageEvidenceRecoveryRole();
  if (!process.env.DATABASE_URL?.trim()) throw new Error("Hub database required");
  const { db, sql, engine } = makeContext();
  try {
    await assertProgressiveStorageEvidenceRecoveryHost(db);
    if (apply !== undefined) {
      const report = await refitReviewedWall(db, engine, epoch, prediction, apply);
      console.log(JSON.stringify(report));
      if (!report.verified) process.exitCode = 1;
    } else {
      const report = await reviewPublicationPage(db, {
        epoch, wallPrediction: prediction, limit: 1, action: values.warm ? "warm" : "preview",
      });
      console.log(JSON.stringify({ prediction, ...report }));
    }
  } finally {
    await sql.end({ timeout: 5 });
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href)
  main().catch(() => {
    console.error("Wall refit unconfirmed. Reconcile this prediction and lease before a new review.");
    process.exitCode = 1;
  });
