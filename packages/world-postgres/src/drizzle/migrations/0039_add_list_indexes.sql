-- `steps.list` reads one run's steps, and `runs.list` can filter by workflow
-- name or status. Both page in id order. An index on the filter column alone
-- does not give that order, so for a run, name or status with many rows
-- Postgres walks the primary key instead, past every newer row in the table
-- until it has found a page. These indexes hold the id after the filter
-- column, so a page reads only its own rows:
--
-- - `workflow_steps_run_id_step_id_index`
-- - `workflow_runs_name_id_index`
-- - `workflow_runs_status_id_index`
--
-- Each replaces the index on its first column alone, which it covers.
--
-- LOCKING. This takes an ACCESS EXCLUSIVE lock on `workflow.workflow_runs` and
-- `workflow.workflow_steps`, which blocks reads and writes until the new
-- indexes are built: a few seconds per million runs on a developer machine.
-- On a large database, build them first, outside the migrator, and this
-- migration keeps them and holds its locks for an instant:
--
--   CREATE INDEX CONCURRENTLY "workflow_steps_run_id_step_id_index"
--     ON "workflow"."workflow_steps" ("run_id", "step_id");
--   CREATE INDEX CONCURRENTLY "workflow_runs_name_id_index"
--     ON "workflow"."workflow_runs" ("name", "id");
--   CREATE INDEX CONCURRENTLY "workflow_runs_status_id_index"
--     ON "workflow"."workflow_runs" ("status", "id");
--
-- `CONCURRENTLY` cannot appear in this file: Postgres rejects it inside a
-- transaction block. A concurrent build that failed leaves its index behind
-- marked invalid, which `IF NOT EXISTS` would keep, so an invalid one is
-- dropped and built again here.
--
-- The lock is taken before the builds, not when the old indexes are dropped.
-- A build alone takes a SHARE lock, which lets a transaction that has read the
-- table go on to wait for its write; the drop would then wait for that
-- transaction in turn, and Postgres would end one of them as a deadlock. Runs
-- come first, as in the World's own transactions.
--
-- The wait for the locks is bounded at ten seconds unless the session set a
-- timeout of its own, because every query on the tables queues behind it.
-- Failing leaves the migration unapplied and retryable.
DO $$
DECLARE
  name text;
BEGIN
  IF current_setting('lock_timeout') = '0' THEN
    PERFORM set_config('lock_timeout', '10s', true);
  END IF;
  LOCK TABLE "workflow"."workflow_runs", "workflow"."workflow_steps" IN ACCESS EXCLUSIVE MODE;
  FOREACH name IN ARRAY ARRAY['workflow_steps_run_id_step_id_index', 'workflow_runs_name_id_index', 'workflow_runs_status_id_index'] LOOP
    IF EXISTS (
      SELECT 1
      FROM pg_class c
      JOIN pg_namespace n ON n.oid = c.relnamespace
      JOIN pg_index i ON i.indexrelid = c.oid
      WHERE n.nspname = 'workflow' AND c.relname = name AND NOT i.indisvalid
    ) THEN
      EXECUTE format('DROP INDEX "workflow".%I', name);
    END IF;
  END LOOP;
END $$;--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "workflow_steps_run_id_step_id_index" ON "workflow"."workflow_steps" ("run_id", "step_id");--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "workflow_runs_name_id_index" ON "workflow"."workflow_runs" ("name", "id");--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "workflow_runs_status_id_index" ON "workflow"."workflow_runs" ("status", "id");--> statement-breakpoint
DROP INDEX IF EXISTS "workflow"."workflow_steps_run_id_index";--> statement-breakpoint
DROP INDEX IF EXISTS "workflow"."workflow_runs_name_index";--> statement-breakpoint
DROP INDEX IF EXISTS "workflow"."workflow_runs_status_index";
