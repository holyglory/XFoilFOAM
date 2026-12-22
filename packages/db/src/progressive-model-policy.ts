import { createHash } from "node:crypto";
import { sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { requestedOrderModelSql } from "./steady-scheme";

// Render once, never on a request. Changed witnesses, exclusion rules or
// disclosure policy cannot silently reuse the prior positive certificates.
export const MODEL_PUBLICATION_POLICY = createHash("sha256")
  .update(
    new PgDialect().sqlToQuery(requestedOrderModelSql().inlineParams()).sql,
  )
  .digest("hex");

/** Publication acceleration only. Never use as admission, credit, donor,
 * replay or refit authority. Missing/invalidated proofs fall back to the
 * selected real prediction in the very same statement snapshot. */
export function publishedModelSql(): SQL<boolean> {
  return sql<boolean>`EXISTS (
    SELECT FROM progressive_model_publications publication
    WHERE publication.model_id=model.id AND publication.allowed
      AND publication.policy_sha256=${MODEL_PUBLICATION_POLICY}
  )`;
}
