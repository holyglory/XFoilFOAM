import { parseArgs } from "node:util";
import { createClient } from "./client";
import {
  reviewPublicationPage,
  type PublicationPage,
} from "./progressive-publication-review";

const { values } = parseArgs({
  strict: true,
  allowPositionals: false,
  options: {
    epoch: { type: "string" },
    after: { type: "string" },
    limit: { type: "string", default: "32" },
    pages: { type: "string", default: "1" },
    warm: { type: "boolean" },
    refresh: { type: "boolean" },
    preview: { type: "boolean" },
    requeue: { type: "string" },
  },
});
const modes = (["warm", "refresh", "preview", "requeue"] as const).filter(
  (k) => values[k] !== undefined,
);
const pages = Number(values.pages);
if (
  !values.epoch ||
  modes.length !== 1 ||
  !Number.isInteger(pages) ||
  pages < 1 ||
  pages > (modes[0] === "warm" || modes[0] === "refresh" ? 64 : 1)
)
  throw new Error(
    "Specify --epoch ID and one of --warm, --refresh, --preview or --requeue REVIEW. Only warming takes --pages 1–64",
  );
const page: PublicationPage = {
  action: modes[0],
  epoch: values.epoch,
  limit: Number(values.limit),
  after: values.after,
  reviewed: values.requeue,
};

const { db, sql } = createClient({ max: 1 });
try {
  for (let i = 0; i < pages; i++) {
    const report = await reviewPublicationPage(db, page);
    console.log(JSON.stringify({ after: page.after ?? null, ...report }));
    if (!report.next) break;
    page.after = report.next;
  }
} catch (error) {
  // Do not leak driver error details, queries or source payloads.
  console.error(
    JSON.stringify({
      stopped: true,
      after: page.after ?? null,
      error:
        error instanceof Error &&
        !error.cause &&
        /^(Expected |Requires |Reviewed |Held |Oversized |Busy |No held |Incomplete )/.test(
          error.message,
        )
          ? error.message
          : "Publication review stopped. Inspect the last committed page and current locks before retrying.",
    }),
  );
  process.exitCode = 1;
} finally {
  await sql.end();
}
