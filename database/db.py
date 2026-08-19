"""
SQLite storage layer.

SQLite is a deliberate, stated trade-off (see DECISIONS.md): fine for a
single-instance demo, not what you'd run in production with concurrent
writers -- a real deployment would move this to Postgres and add a proper
job queue.
"""

import os
import sqlite3
import time
from contextlib import contextmanager

DB_PATH = os.environ.get("JOBS_DB_PATH", os.path.join(os.path.dirname(__file__), "jobs.db"))

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL,
    company TEXT NOT NULL,
    location TEXT NOT NULL,
    url TEXT NOT NULL,
    posted_at TEXT,
    source TEXT NOT NULL,
    source_job_id TEXT NOT NULL,
    natural_key TEXT NOT NULL UNIQUE,
    fingerprint TEXT NOT NULL,
    fetched_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobs_fingerprint ON jobs(fingerprint);
CREATE INDEX IF NOT EXISTS idx_jobs_natural_key ON jobs(natural_key);

CREATE TABLE IF NOT EXISTS sync_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at REAL NOT NULL,
    source TEXT NOT NULL,
    status TEXT NOT NULL,
    jobs_fetched INTEGER DEFAULT 0,
    new_jobs INTEGER DEFAULT 0,
    duplicates_removed INTEGER DEFAULT 0,
    rejected INTEGER DEFAULT 0,
    message TEXT
);
"""


@contextmanager
def get_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def init_db():
    with get_conn() as conn:
        conn.executescript(SCHEMA)


def get_existing_keys():
    with get_conn() as conn:
        rows = conn.execute("SELECT natural_key, fingerprint FROM jobs").fetchall()
    return {r["natural_key"] for r in rows}, {r["fingerprint"] for r in rows}


def insert_jobs(jobs: list):
    with get_conn() as conn:
        for job in jobs:
            conn.execute(
                """INSERT OR IGNORE INTO jobs
                   (title, company, location, url, posted_at, source, source_job_id,
                    natural_key, fingerprint, fetched_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    job["title"], job["company"], job["location"], job["url"],
                    job.get("posted_at", ""), job["source"], job["source_job_id"],
                    job["_natural_key"], job["_fingerprint"], time.time(),
                ),
            )


def record_sync_run(source, status, jobs_fetched, new_jobs, duplicates_removed, rejected, message=""):
    with get_conn() as conn:
        conn.execute(
            """INSERT INTO sync_runs
               (started_at, source, status, jobs_fetched, new_jobs, duplicates_removed, rejected, message)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (time.time(), source, status, jobs_fetched, new_jobs, duplicates_removed, rejected, message),
        )


def get_recent_jobs(limit=25):
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT title, company, location, url, source, posted_at FROM jobs ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
    return [dict(r) for r in rows]


def get_last_sync_runs(limit=10):
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM sync_runs ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
    return [dict(r) for r in rows]


def get_total_job_count():
    with get_conn() as conn:
        return conn.execute("SELECT COUNT(*) AS c FROM jobs").fetchone()["c"]
