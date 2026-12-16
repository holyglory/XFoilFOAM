-- Scheduling provenance only. No attempts, budgets, unit state, recipes or
-- evidence are changed. Existing raw and original-sweep plans retain their
-- identities and the existing plan-update immutability trigger remains active.
ALTER TABLE progressive_cfd_recovery_plans
  DROP CONSTRAINT progressive_cfd_recovery_plans_diagnostic_receipt_check,
  ADD CONSTRAINT progressive_cfd_recovery_plans_diagnostic_receipt_check
    CHECK (diagnostic_point_content_signature IS NULL OR
      (diagnostic_point_content_signature ~ '^[a-f0-9]{64}$' AND ordinal = 1
        AND ((scope = 'original_sweep' AND reason = 'hard_solver')
          OR (scope = 'targeted' AND reason IN ('hard_solver', 'material_domain')))));
