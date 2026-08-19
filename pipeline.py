"""
Pipeline orchestrator.

Job Source(s) -> Fetcher (pacing+retry) -> Resilience decision -> Validator
-> Normalizer -> Deduplicator -> SQLite -> Dashboard

Rotation strategy: sources are tried in priority order. If the primary
source is unavailable (BROKEN from schema drift, or BLOCKED from rate
limiting), the pipeline automatically falls over to the next source in the
list for that cycle, rather than the whole sync failing. This is the
concrete answer to "what's your plan B when the primary approach gets shut
down".
"""

import logging

from database import db
from services.deduplicator import Deduplicator
from services.fetcher import Fetcher
from services.resilience import ResilienceManager
from services.validator import validate_batch
from sources.remoteok_api import RemoteOKAPIAdapter
from sources.weworkremotely_rss import WeWorkRemotelyRSSAdapter

logger = logging.getLogger("pipeline")

# Priority order = rotation order. First available, healthy source wins.
SOURCES_IN_PRIORITY_ORDER = [
    WeWorkRemotelyRSSAdapter(),
    RemoteOKAPIAdapter(),
]


class Pipeline:
    def __init__(self):
        self.resilience = ResilienceManager()
        self.fetcher = Fetcher(self.resilience)

    def run_once(self):
        """Runs one sync cycle: tries sources in priority order, stops after
        the first one that returns usable data (or attempts all of them if
        every one fails, so failures are all visible on the dashboard)."""
        results = []

        for adapter in SOURCES_IN_PRIORITY_ORDER:
            outcome = self._sync_source(adapter)
            results.append(outcome)

            # Once we've got fresh data from a source this cycle, we don't
            # need to hit the next one too -- this keeps request volume
            # honest instead of hitting every source every cycle regardless.
            if outcome["status"] == "ok" and outcome["new_jobs"] > 0:
                break

        return results

    def _sync_source(self, adapter):
        fetch_result = self.fetcher.fetch_with_retry(adapter)

        if fetch_result.status in ("skipped", "rate_limited", "schema_changed", "error"):
            db.record_sync_run(
                source=adapter.name,
                status=fetch_result.status,
                jobs_fetched=0, new_jobs=0, duplicates_removed=0, rejected=0,
                message=fetch_result.error_message or "",
            )
            logger.warning("source=%s status=%s message=%s", adapter.name, fetch_result.status, fetch_result.error_message)
            return {"source": adapter.name, "status": fetch_result.status, "new_jobs": 0}

        if fetch_result.status == "empty":
            db.record_sync_run(
                source=adapter.name, status="empty",
                jobs_fetched=0, new_jobs=0, duplicates_removed=0, rejected=0,
                message="zero jobs returned -- previous data preserved",
            )
            return {"source": adapter.name, "status": "empty", "new_jobs": 0}

        # status == "ok"
        normalized = [adapter.to_normalized_fields(raw) for raw in fetch_result.jobs]
        valid_jobs, rejected = validate_batch(normalized)

        existing_keys, existing_fingerprints = db.get_existing_keys()
        deduper = Deduplicator(existing_keys, existing_fingerprints)
        new_jobs, duplicate_count = deduper.dedupe_batch(valid_jobs)

        db.insert_jobs(new_jobs)
        db.record_sync_run(
            source=adapter.name,
            status="ok",
            jobs_fetched=len(fetch_result.jobs),
            new_jobs=len(new_jobs),
            duplicates_removed=duplicate_count,
            rejected=len(rejected),
            message="",
        )

        return {
            "source": adapter.name,
            "status": "ok",
            "jobs_fetched": len(fetch_result.jobs),
            "new_jobs": len(new_jobs),
            "duplicates_removed": duplicate_count,
            "rejected": len(rejected),
        }
