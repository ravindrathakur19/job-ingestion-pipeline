"""
Job Ingestion Pipeline — entry point.

Runs a Flask app that:
  - serves a dashboard (templates/index.html) showing live pipeline state
  - exposes /api/dashboard.json for the dashboard's polling JS
  - exposes POST /api/sync to trigger a sync cycle on demand
  - runs a background thread that syncs on a fixed interval automatically

Run locally:
    python app.py

Deploy: gunicorn app:app  (see README.md)
"""

import datetime
import logging
import os
import threading
import time

from flask import Flask, jsonify, render_template

from database import db
from pipeline import Pipeline

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("app")

app = Flask(__name__)
pipeline = Pipeline()

SYNC_INTERVAL_SECONDS = int(os.environ.get("SYNC_INTERVAL_SECONDS", 300))  # every 5 min by default

_last_run_results = []
_last_run_at = None
_lock = threading.Lock()


def run_sync_cycle():
    global _last_run_results, _last_run_at
    logger.info("starting sync cycle")
    results = pipeline.run_once()
    with _lock:
        _last_run_results = results
        _last_run_at = time.time()
    logger.info("sync cycle finished: %s", results)
    return results


def background_scheduler():
    """Runs sync cycles on a timer for as long as the process is alive.
    This is what makes it a real running pipeline rather than a one-shot
    script — the dashboard reflects state that updates on its own."""
    while True:
        try:
            run_sync_cycle()
        except Exception:
            logger.exception("unhandled error in sync cycle")
        time.sleep(SYNC_INTERVAL_SECONDS)


@app.route("/")
def dashboard():
    return render_template("index.html")


@app.route("/api/dashboard.json")
def dashboard_json():
    total_jobs = db.get_total_job_count()
    jobs = db.get_recent_jobs(limit=25)
    recent_runs = db.get_last_sync_runs(limit=15)

    with _lock:
        last_results = list(_last_run_results)
        last_run_at = _last_run_at

    last_run_new_jobs = sum(r.get("new_jobs", 0) for r in last_results)
    last_run_duplicates = sum(r.get("duplicates_removed", 0) for r in last_results)
    last_run_ok = any(r.get("status") == "ok" for r in last_results)
    failed_or_degraded = sum(1 for r in recent_runs if r["status"] != "ok")

    return jsonify(
        {
            "total_jobs": total_jobs,
            "last_run_new_jobs": last_run_new_jobs,
            "last_run_duplicates": last_run_duplicates,
            "last_run_ok": last_run_ok,
            "failed_or_degraded_runs": failed_or_degraded,
            "last_sync_human": (
                datetime.datetime.fromtimestamp(last_run_at).strftime("%Y-%m-%d %H:%M:%S")
                if last_run_at else None
            ),
            "sources": pipeline.resilience.snapshot(),
            "jobs": jobs,
            "recent_runs": recent_runs,
        }
    )


@app.route("/api/sync", methods=["POST"])
def trigger_sync():
    results = run_sync_cycle()
    return jsonify({"results": results})


@app.route("/healthz")
def healthz():
    return jsonify({"status": "ok"})


def start_background_thread():
    thread = threading.Thread(target=background_scheduler, daemon=True)
    thread.start()


db.init_db()
start_background_thread()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)), debug=False)
