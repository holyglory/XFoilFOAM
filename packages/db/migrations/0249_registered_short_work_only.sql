-- Execution policy only. Original settings, jobs, promises and evidence stay intact.
CREATE TABLE public.registered_short_work_only_windows (
  id uuid PRIMARY KEY,
  solver_id uuid NOT NULL REFERENCES public.registered_remote_solvers(id) ON DELETE CASCADE,
  plan jsonb NOT NULL,
  plan_sha256 text NOT NULL,
  opened_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  expires_at timestamptz NOT NULL,
  ended_at timestamptz,
  CONSTRAINT registered_short_work_only_windows_plan_check CHECK (jsonb_typeof(plan)='object'),
  CONSTRAINT registered_short_work_only_windows_plan_sha256_check CHECK (plan_sha256 ~ '^[0-9a-f]{64}$'),
  CONSTRAINT registered_short_work_only_windows_deadline_check CHECK (expires_at>opened_at AND expires_at<=opened_at+interval '7 days')
);
--> statement-breakpoint
CREATE UNIQUE INDEX registered_short_work_only_windows_open_solver_uq
  ON public.registered_short_work_only_windows(solver_id) WHERE ended_at IS NULL;
--> statement-breakpoint
CREATE UNIQUE INDEX registered_short_work_only_windows_plan_uq
  ON public.registered_short_work_only_windows(solver_id,plan_sha256);
--> statement-breakpoint
-- Both operator patterns share the same preference mutex. Active inserts also
-- take the ordinary final-binding solver mutex, including direct SQL callers.
CREATE FUNCTION public.guard_registered_short_work_modes() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.ended_at IS NOT NULL OR NEW.expires_at<=clock_timestamp() THEN
    RETURN NEW;
  END IF;
  PERFORM pg_advisory_xact_lock(hashtextextended('short-work:' || NEW.solver_id::text,0));
  -- Keep every value intact, but advance the row version. A final binder with
  -- an older repeatable-read snapshot must serialize or fail, not miss a newly
  -- activated policy after waiting for this same solver owner lock.
  UPDATE public.registered_remote_solvers SET id=id WHERE id=NEW.solver_id;
  IF TG_TABLE_NAME='registered_short_work_only_windows' THEN
    IF EXISTS (SELECT FROM public.registered_short_work_windows
      WHERE solver_id=NEW.solver_id AND ended_at IS NULL AND expires_at>clock_timestamp()) THEN
      RAISE EXCEPTION 'End the other short-work preference before enabling short-work-only mode';
    END IF;
  ELSE
    IF EXISTS (SELECT FROM public.registered_short_work_only_windows
      WHERE solver_id=NEW.solver_id AND ended_at IS NULL AND expires_at>clock_timestamp()) THEN
      RAISE EXCEPTION 'End short-work-only mode before enabling another short-work preference';
    END IF;
  END IF;
  RETURN NEW;
END;
$$;
--> statement-breakpoint
CREATE TRIGGER registered_short_work_only_modes_guard
  BEFORE INSERT OR UPDATE OF solver_id,expires_at,ended_at ON public.registered_short_work_only_windows
  FOR EACH ROW EXECUTE FUNCTION public.guard_registered_short_work_modes();
--> statement-breakpoint
CREATE TRIGGER registered_short_work_modes_guard
  BEFORE INSERT OR UPDATE OF solver_id,expires_at,ended_at ON public.registered_short_work_windows
  FOR EACH ROW EXECUTE FUNCTION public.guard_registered_short_work_modes();
