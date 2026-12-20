const args = process.argv.slice(2);
const [campaignId, epochId, planRevisionId, mode = "--dry-run", reviewSha256 = ""] = args;
const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const validMode = (mode === "--dry-run" && (args.length === 3 || args.length === 4)) ||
  (mode === "--apply" && args.length === 5 && /^[0-9a-f]{64}$/.test(reviewSha256));

if (!validMode || ![campaignId, epochId, planRevisionId].every(id => uuid.test(id))) {
  console.error("Usage: adopt-progressive-fast-passes CAMPAIGN_UUID EPOCH_UUID PLAN_REVISION_UUID [--dry-run | --apply REVIEW_SHA256]");
  process.exitCode = 2;
} else {
  try {
    const { createClient } = await import("./client");
    const { previewFastPassPolicy, activateFastPassPolicy } = await import("./progressive-fast-pass-policy");
    const scope = { campaignId, epochId, planRevisionId };
    const { db, sql } = createClient({ max: 1 });
    let result: Awaited<ReturnType<typeof previewFastPassPolicy>>;
    try {
      result = mode === "--apply"
        ? await activateFastPassPolicy(db, scope, reviewSha256)
        : await previewFastPassPolicy(db, scope);
    } finally {
      await sql.end({ timeout: 5 });
    }
    console.log(JSON.stringify({ version: 1, mode, result }));
  } catch {
    // A lost response can leave the outcome unknown. Recheck with the same scope.
    console.error(mode === "--apply" ? "FAST pass activation not confirmed" : "FAST pass preview failed");
    process.exitCode = 1;
  }
}
