-- Execution/scheduling state only. Scope tags inside the cursor prevent an
-- older app's epoch/plan upsert from making a prior completion turn current.
-- Old applications omit this column on insert and preserve it on conflict.
ALTER TABLE progressive_cfd_claim_turns
  ADD COLUMN precise_completion_cursor jsonb NOT NULL DEFAULT '{}'::jsonb,
  ADD CONSTRAINT progressive_cfd_claim_turns_completion_cursor_check
    CHECK (jsonb_typeof(precise_completion_cursor) = 'object');
