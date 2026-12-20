import { createClient } from "./client";
import { settleProgressiveFastExhaustedClaims } from "./progressive-fast-exhausted-claims";

const [campaignId,generationId,countText,mode,...rest] = process.argv.slice(2);
const expectedCount = Number(countText);
const expectedSignature = mode==="--apply" ? rest.shift() : undefined;
if (!campaignId || !generationId || !Number.isSafeInteger(expectedCount) ||
    !["--dry-run","--apply"].includes(mode ?? "") || rest.length!==expectedCount)
  throw new Error("Usage: settle-progressive-fast-exhausted-claims CAMPAIGN_UUID GENERATION_UUID COUNT --dry-run UNIT_UUID... | --apply REVIEWED_SHA256 UNIT_UUID...");

const { db,sql } = createClient({ max:1 });
try {
  console.log(JSON.stringify(await settleProgressiveFastExhaustedClaims(db,{
    campaignId,generationId,expectedCount,unitIds:rest,apply:mode==="--apply",expectedSignature,
  })));
} finally {
  await sql.end();
}
