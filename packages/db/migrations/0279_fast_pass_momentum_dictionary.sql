-- 0270 watches manifest membership. The physical momentum dictionary now
-- also decides credit, including a donor's credit on a successor target.
-- 0067 already fences changes to linked bytes and membership UPDATEs.
-- Watch only the exact physical member. An initialization
-- dictionary is not an execution witness. No retrospective data changes.
CREATE TRIGGER fast_pass_momentum_add AFTER INSERT ON public.solver_evidence_artifact_members
  FOR EACH ROW WHEN (NEW.member_path='openfoam/system/fvSchemes')
  EXECUTE FUNCTION public.invalidate_fast_pass_targets();
--> statement-breakpoint
CREATE TRIGGER fast_pass_momentum_remove AFTER DELETE ON public.solver_evidence_artifact_members
  FOR EACH ROW WHEN (OLD.member_path='openfoam/system/fvSchemes')
  EXECUTE FUNCTION public.invalidate_fast_pass_targets();
