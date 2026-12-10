-- Run with psql as the extension owner against the scheduler's database.
-- The lock prevents a concurrent set_notify() from changing the trigger
-- between checking its definition and redirecting it.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = pg_catalog;
LOCK TABLE dbms_job.all_async_jobs IN SHARE ROW EXCLUSIVE MODE;

DO $check$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_trigger
        WHERE tgrelid = 'dbms_job.all_async_jobs'::regclass
          AND tgname = 'dbms_job_async_notify_trg'
          AND tgenabled = 'O'
          AND tgtype = 4  -- AFTER INSERT FOR EACH STATEMENT
          AND tgconstraint = 0 AND tgnargs = 0 AND tgqual IS NULL
          AND tgnewtable IS NULL AND tgoldtable IS NULL
          AND tgfoid = 'dbms_job.job_async_notify()'::regprocedure
    ) THEN
        RAISE EXCEPTION 'Missing, disabled, or customized async job trigger';
    END IF;
END
$check$;

-- CREATE (without REPLACE) refuses to overwrite a name already in use.
CREATE FUNCTION dbms_job.job_async_advisory_notify() RETURNS trigger
    LANGUAGE plpgsql
AS $function$
BEGIN
    -- A sleeping scheduler holds the exclusive session lock. Otherwise
    -- hold the shared lock through commit, when the job becomes visible.
    IF NOT pg_catalog.pg_try_advisory_xact_lock_shared(8901, 7301) THEN
        PERFORM pg_catalog.pg_notify('dbms_job_async_notify',
                                     'New asynchronous job received');
    END IF;
    RETURN NULL;
END;
$function$;

CREATE OR REPLACE TRIGGER dbms_job_async_notify_trg
    AFTER INSERT ON dbms_job.all_async_jobs
    FOR EACH STATEMENT EXECUTE FUNCTION dbms_job.job_async_advisory_notify();

COMMIT;
