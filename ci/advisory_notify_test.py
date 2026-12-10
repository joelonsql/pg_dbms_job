#!/usr/bin/env python3
"""Exercise the advisory scheduler on an empty, disposable database.

Requires psycopg >= 3.2.4, the installed opt-in trigger, and the daemon
from this branch. Run as the extension owner with local trust auth:

    python3 ci/advisory_notify_test.py --dsn "$DSN" --daemon "$BIN"
"""
import argparse
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time

import psycopg

ASYNC = "dbms_job_async_notify"
SCHEDULED = "dbms_job_scheduled_notify"
BARRIER = "advisory_notify_test_barrier"
MAIN = "application_name = 'pg_dbms_job:main' AND datname = current_database()"
ASYNC_NOTE = [(ASYNC, "New asynchronous job received")]


def value(db, query, args=None):
    return db.execute(query, args).fetchone()[0]


def wait_for(check, description, timeout=5):
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() >= deadline:
            raise TimeoutError(description)
        time.sleep(0.01)


def check_notices(db, listener, expected):
    # The marker follows every commit we have issued. No silence timeout
    # is needed to establish that a committed submit skipped NOTIFY.
    db.execute("SELECT pg_notify(%s, '')", (BARRIER,))
    seen = []
    for notice in listener.notifies(timeout=3):
        if notice.channel == BARRIER:
            if seen != expected:
                raise AssertionError(f"expected {expected}, received {seen}")
            return
        seen.append((notice.channel, notice.payload))
    raise TimeoutError("notification marker")


def run(db, listener, dsn):
    def armed():
        return value(db, f"""SELECT EXISTS (
            SELECT FROM pg_locks JOIN pg_stat_activity USING (pid)
            WHERE {MAIN} AND locktype = 'advisory' AND classid = 8901
              AND objid = 7301 AND objsubid = 2 AND granted
              AND mode = 'ExclusiveLock')""")

    def body(i):
        return f"INSERT INTO public.advisory_notify_test VALUES ({i});"

    def submit(client, code):
        return value(client, "SELECT dbms_job.submit(%s)", (code,))

    wait_for(armed, "scheduler did not arm its sleep lock", timeout=15)
    with db.transaction(force_rollback=True):
        submit(db, body(-1))
    check_notices(db, listener, [])

    # Hold the only worker in its job body. The next submissions must
    # remain silent even though an independent session is LISTENing.
    db.execute("SELECT pg_advisory_lock(8901, 7302)")
    submit(db, "PERFORM pg_advisory_xact_lock(8901, 7302); " + body(0))
    check_notices(db, listener, ASYNC_NOTE)
    wait_for(lambda: value(db, """SELECT EXISTS (
        SELECT FROM pg_locks JOIN pg_stat_activity USING (pid)
        WHERE application_name LIKE 'pg_dbms_job:async:%'
          AND datname = current_database() AND locktype = 'advisory'
          AND classid = 8901 AND objid = 7302 AND objsubid = 2 AND NOT granted)"""),
             "idle worker did not wake before its 30-second timeout")
    for i in range(1, 7):
        submit(db, body(i))
    check_notices(db, listener, [])

    with psycopg.connect(dsn) as producer:
        submit(producer, body(7))
        db.execute("SELECT pg_advisory_unlock(8901, 7302)")
        wait_for(lambda: value(db, "SELECT count(*) FROM public.advisory_notify_test") == 7,
                 "scheduler did not drain multiple silent batches")
        # Six committed rows have drained. A seventh is invisible to
        # the scheduler, while its submitter still holds its shared lock.
        wait_for(lambda: value(db, f"""SELECT EXISTS (
            SELECT FROM pg_stat_activity WHERE {MAIN}
            AND state = 'idle' AND query ILIKE '%pg_try_advisory_lock(%')"""),
                 "scheduler did not attempt to arm while a silent submit was open")
        producer.commit()
    check_notices(db, listener, [])
    wait_for(lambda: value(db, "SELECT count(*) FROM public.advisory_notify_test WHERE id=7") == 1,
             "silent commit was missed at the transition to sleep")
    wait_for(armed, "scheduler did not re-arm after draining")

    # A scheduled job due now goes through the other table and channel.
    listener.execute(f"LISTEN {SCHEDULED}")
    job = value(db, """SELECT dbms_job.submit(
        %s, CURRENT_TIMESTAMP, 'CURRENT_TIMESTAMP + interval ''1 day''')""", (body(8),))
    check_notices(db, listener, [(SCHEDULED, "INSERT")])
    wait_for(lambda: value(db, "SELECT count(*) FROM public.advisory_notify_test WHERE id=8") == 1,
             "scheduled notification did not wake the scheduler")
    db.execute("DELETE FROM dbms_job.all_scheduled_jobs WHERE job=%s", (job,))
    check_notices(db, listener, [(SCHEDULED, "DELETE")])
    ids = [r[0] for r in db.execute("SELECT id FROM public.advisory_notify_test ORDER BY id")]
    if ids != list(range(9)) or value(db, "SELECT EXISTS (SELECT FROM dbms_job.all_async_jobs)"):
        raise AssertionError(f"unexpected final jobs: {ids}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", required=True)
    parser.add_argument("--daemon", required=True, type=Path)
    args = parser.parse_args()
    with (psycopg.connect(args.dsn, autocommit=True) as db,
          psycopg.connect(args.dsn, autocommit=True) as listener,
          tempfile.TemporaryDirectory() as tmp):
        if value(db, f"SELECT EXISTS (SELECT FROM pg_stat_activity WHERE {MAIN})"):
            raise RuntimeError("another scheduler is already connected to this database")
        if value(db, "SELECT EXISTS (SELECT FROM dbms_job.all_async_jobs)"):
            raise RuntimeError("the disposable test database already has immediate jobs")
        db.execute("CREATE TABLE public.advisory_notify_test (id integer PRIMARY KEY)")
        listener.execute(f"LISTEN {ASYNC}")
        listener.execute(f"LISTEN {BARRIER}")
        path = Path(tmp)
        pidfile, logfile, config = (path / n for n in ("pid", "daemon.log", "daemon.conf"))
        config.write_text(
            f"database={db.info.dbname}\nuser={db.info.user}\nhost={db.info.host}\n"
            f"port={db.info.port}\npasswd=unused\npidfile={pidfile}\nlogfile={logfile}\n"
            "enable_notify=1\nadvisory_notify=1\njob_queue_processes=1\npool_size=1\n"
            "job_queue_interval=30\nnap_time=30\nstats_interval=0\nstale_job_timeout=0\n"
            "job_run_details=errors\nstartup_delay=0.1\n"
        )
        subprocess.run([str(args.daemon.resolve()), "-c", str(config)], check=True)
        try:
            wait_for(pidfile.exists, "daemon PID file")
            run(db, listener, args.dsn)
        except Exception:
            if logfile.exists():
                print(logfile.read_text()[-4000:])
            raise
        finally:
            if pidfile.exists():
                os.kill(int(pidfile.read_text()), signal.SIGTERM)
                db.execute("SELECT pg_advisory_unlock_all()")
                # Interrupt the test's long notification wait for clean shutdown.
                db.execute("SELECT pg_notify(%s, '')", (ASYNC,))
                wait_for(lambda: not pidfile.exists(), "daemon shutdown", timeout=35)
        db.execute("DROP TABLE public.advisory_notify_test")
    print("ok - idle wakeup, rollback, busy suppression, silent commit race, backlog and scheduled jobs")


if __name__ == "__main__":
    main()
