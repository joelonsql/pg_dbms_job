#!/usr/bin/env python3
"""Check that one ordinary NOTIFY drains multiple batches of immediate jobs.

Use a fresh disposable database with pg_dbms_job installed, its original
triggers, local trust authentication and psycopg >= 3.2.4:

    python3 ci/drain_async_jobs_test.py --dsn "$DSN" --daemon "$BIN"
"""
import argparse
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time

import psycopg


def wait_for(predicate, description, timeout):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise TimeoutError(description)
        time.sleep(0.01)


def check_burst(db, listener):
    # Identical channel/payload pairs from these four calls fold into one
    # notification at commit. A one-worker pool needs four claim cycles.
    with db.transaction():
        for i in range(4):
            body = f"INSERT INTO public.drain_async_jobs_test VALUES ({i});"
            db.execute("SELECT dbms_job.submit(%s)", (body,))

    # Only the test listener subscribes to this marker. It bounds exactly
    # which committed notifications belong to the burst, without waking
    # the scheduler or relying on a timeout to establish a count.
    db.execute("NOTIFY drain_async_jobs_test_end")
    notices = []
    for notice in listener.notifies(timeout=3):
        if notice.channel == "drain_async_jobs_test_end":
            break
        notices.append((notice.channel, notice.payload))
    else:
        raise TimeoutError("notification marker")
    if notices != [("dbms_job_async_notify", "New asynchronous job received")]:
        raise AssertionError(f"unexpected notifications: {notices}")

    def finished():
        rows = db.execute("SELECT id FROM public.drain_async_jobs_test ORDER BY id")
        return [r[0] for r in rows] == list(range(4))

    wait_for(finished, "four batches did not finish before the 30-second poll", 5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", required=True)
    parser.add_argument("--daemon", required=True, type=Path)
    args = parser.parse_args()
    with (psycopg.connect(args.dsn, autocommit=True) as db,
          psycopg.connect(args.dsn, autocommit=True) as listener,
          tempfile.TemporaryDirectory() as tmp):
        if db.execute("""SELECT EXISTS (SELECT FROM dbms_job.all_async_jobs)
                OR EXISTS (SELECT FROM pg_stat_activity WHERE datname=current_database()
                           AND application_name='pg_dbms_job:main')""").fetchone()[0]:
            raise RuntimeError("use an empty disposable database without a scheduler")
        db.execute("CREATE TABLE public.drain_async_jobs_test (id integer PRIMARY KEY)")
        listener.execute("LISTEN dbms_job_async_notify")
        listener.execute("LISTEN drain_async_jobs_test_end")
        path = Path(tmp)
        pidfile, logfile, config = (path / n for n in ("pid", "daemon.log", "daemon.conf"))
        config.write_text(
            f"database={db.info.dbname}\nuser={db.info.user}\nhost={db.info.host}\n"
            f"port={db.info.port}\npasswd=unused\npidfile={pidfile}\nlogfile={logfile}\n"
            "enable_notify=1\ndrain_async_jobs=1\njob_queue_processes=1\npool_size=1\n"
            "job_queue_interval=30\nnap_time=30\nstats_interval=0\nstale_job_timeout=0\n"
            "job_run_details=errors\nstartup_delay=0.1\n"
        )
        subprocess.run([str(args.daemon.resolve()), "-c", str(config)], check=True)
        try:
            # This message is written after the second LISTEN has committed.
            wait_for(lambda: logfile.exists() and "NOTIFY wake-up enabled: LISTEN"
                     in logfile.read_text(), "scheduler LISTEN registration", 15)
            check_burst(db, listener)
        finally:
            if pidfile.exists():
                os.kill(int(pidfile.read_text()), signal.SIGTERM)
                db.execute("NOTIFY dbms_job_async_notify")
                wait_for(lambda: not pidfile.exists(), "scheduler shutdown", 35)
        db.execute("DROP TABLE public.drain_async_jobs_test")
    print("ok - one ordinary notification drained four immediate jobs")


if __name__ == "__main__":
    main()
