"""
Fetcher: owns pacing (never call a source faster than its declared minimum
interval) and retry/backoff for transient errors. Retry logic lives here,
not in the adapters, so every source gets identical, predictable behaviour
regardless of how its adapter is written.

This is the direct answer to "Ingestion strategy": rotation happens one
level up in the pipeline (pipeline.py chooses which source to call), pacing
and retry/backoff happen here.
"""

import time

from sources.base import FetchResult

MAX_RETRIES = 3
BASE_BACKOFF_SECONDS = 2


class Fetcher:
    def __init__(self, resilience_manager):
        self.resilience = resilience_manager
        self._last_request_at = {}  # source name -> timestamp

    def _wait_for_pacing(self, adapter):
        last = self._last_request_at.get(adapter.name)
        if last is None:
            return
        elapsed = time.time() - last
        min_gap = adapter.min_seconds_between_requests
        if elapsed < min_gap:
            time.sleep(min_gap - elapsed)

    def fetch_with_retry(self, adapter) -> FetchResult:
        """
        Attempts a fetch, retrying transient ("error") failures with
        exponential backoff up to MAX_RETRIES. Non-transient outcomes
        (rate_limited, schema_changed, empty, ok) are returned immediately --
        retrying those blindly would either waste a rate-limit window or
        mask a real schema problem.
        """
        if not self.resilience.is_available(adapter.name):
            health = self.resilience.get(adapter.name)
            return FetchResult(status="skipped", error_message=f"source unavailable: {health.state}")

        self._wait_for_pacing(adapter)

        attempt = 0
        result = None
        while attempt <= MAX_RETRIES:
            self._last_request_at[adapter.name] = time.time()
            result = adapter.fetch()

            if result.status != "error":
                break

            attempt += 1
            if attempt <= MAX_RETRIES:
                backoff = BASE_BACKOFF_SECONDS * (2 ** (attempt - 1))
                time.sleep(backoff)

        self.resilience.record(
            adapter.name,
            result.status,
            message=result.error_message or "",
            retry_after_seconds=result.retry_after_seconds,
        )
        return result
