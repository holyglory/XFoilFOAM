-- Populated installations prepare this index concurrently before entering the
-- migration transaction; fresh installations create the same index here.
-- Keep this predicate literal and identical to the unresolved-unit selector.
CREATE INDEX IF NOT EXISTS progressive_cfd_units_unresolved_precise_idx
  ON public.progressive_cfd_units (work_id, id)
  WHERE state = 'gap' AND error = 'precise evidence remains unresolved'
    AND lease_token IS NULL AND lease_owner IS NULL AND lease_until IS NULL;
