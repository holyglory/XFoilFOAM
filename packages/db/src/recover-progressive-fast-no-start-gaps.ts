import { createClient } from "./client";
import { recoverProgressiveFastNoStartGaps } from "./progressive-fast-no-start-gap-recovery";

const [campaignId, expectedCountText, mode = "--dry-run", ...unitIds] =
  process.argv.slice(2);
const expectedCount = Number(expectedCountText);
if (
  !campaignId ||
  !Number.isSafeInteger(expectedCount) ||
  !["--dry-run", "--apply"].includes(mode) ||
  unitIds.length !== expectedCount
)
  throw new Error(
    "Usage: recover-progressive-fast-no-start-gaps CAMPAIGN_UUID EXPECTED_COUNT [--dry-run|--apply] UNIT_UUID...",
  );

const { db, sql } = createClient({ max: 1 });
try {
  console.log(
    JSON.stringify(
      await recoverProgressiveFastNoStartGaps(db, {
        campaignId,
        expectedCount,
        unitIds,
        apply: mode === "--apply",
      }),
    ),
  );
} finally {
  await sql.end();
}

