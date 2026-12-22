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

// 0284 changes only the attempt hold relation. It verifies both frozen
// predicates and evicts every old proof with an affected dependency, under
// the same writer fence. Explicitly admit the surviving 0282 proofs during
// rollout only for this exact transition. Future policy changes start cold.
const policy0282 = "e383931f23f45d78ad1ce7f94d0da6183ade9c310f22773a9edf7b0b49c97698";
const policy0284 = "12bb12fa06acd638b2f5aac10683b2c03a98c7dbdd751e4112d6c2754a37696d";

export function publicationPolicySql(column: SQL): SQL<boolean> {
  if (MODEL_PUBLICATION_POLICY !== policy0284)
    return sql<boolean>`${column}=${MODEL_PUBLICATION_POLICY}`;
  return sql<boolean>`(${column}=${MODEL_PUBLICATION_POLICY} OR
    (${column}=${policy0282} AND (SELECT to_regclass('public.result_wall_holds') IS NOT NULL)))`;
}

/** Publication acceleration only. Never use as admission, credit, donor,
 * replay or refit authority. Missing/invalidated proofs fall back to the
 * selected real prediction in the very same statement snapshot. */
export function publishedModelSql(): SQL<boolean> {
  return sql<boolean>`EXISTS (
    SELECT FROM progressive_model_publications publication
    WHERE publication.model_id=model.id AND publication.allowed
      AND ${publicationPolicySql(sql`publication.policy_sha256`)}
  )`;
}
