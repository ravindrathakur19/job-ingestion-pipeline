"""
Resilience layer: turns a raw FetchResult into a decision about what the
pipeline should do next, and tracks per-source health over time.

This is the direct answer to the assignment's "Resilience" requirement:
markup change, rate limit, or empty response must never cause a silent
failure or blind data loss.

Design:
Each source has a small state machine with these states:
  HEALTHY   -> last run succeeded normally
  DEGRADED  -> last run was empty/suspicious or hit a soft error; we keep
               previous data and try again next cycle
  BLOCKED   -> rate-limited; we pause this source until retry_after elapses
  BROKEN    -> schema changed; we stop trusting this source's data until a
               human looks at it, and fail over to the next source in rotation

The pipeline NEVER deletes previously stored valid jobs just because a run
returned zero results -- that would turn "source hiccup" into "user sees an
empty dashboard", which is exactly the silent-failure mode the assignment
calls out.
"""

import time
from dataclasses import dataclass, field
from typing import Dict, Optional


@dataclass
class SourceHealth:
    name: str
    state: str = "HEALTHY"  # HEALTHY | DEGRADED | BLOCKED | BROKEN
    consecutive_failures: int = 0
    last_success_at: Optional[float] = None
    last_attempt_at: Optional[float] = None
    blocked_until: Optional[float] = None
    last_message: str = ""


class ResilienceManager:
    """
    Holds health state for every registered source and decides, given a
    FetchResult, what the new state should be and whether the fetcher should
    retry now, back off, or fail over to the next source.
    """

    def __init__(self):
        self._health: Dict[str, SourceHealth] = {}

    def get(self, source_name: str) -> SourceHealth:
        if source_name not in self._health:
            self._health[source_name] = SourceHealth(name=source_name)
        return self._health[source_name]

    def is_available(self, source_name: str) -> bool:
        """A BROKEN source is skipped entirely (schema needs a human).
        A BLOCKED source is skipped until its cooldown expires."""
        h = self.get(source_name)
        if h.state == "BROKEN":
            return False
        if h.state == "BLOCKED" and h.blocked_until and time.time() < h.blocked_until:
            return False
        return True

    def record(self, source_name: str, status: str, message: str = "", retry_after_seconds: Optional[int] = None):
        h = self.get(source_name)
        h.last_attempt_at = time.time()

        if status == "ok":
            h.state = "HEALTHY"
            h.consecutive_failures = 0
            h.last_success_at = time.time()
            h.last_message = "ok"
            h.blocked_until = None

        elif status == "empty":
            # Not necessarily broken -- could genuinely be a quiet period.
            # We mark it degraded and keep serving previously stored jobs.
            h.consecutive_failures += 1
            h.state = "DEGRADED"
            h.last_message = "empty response -- keeping previously stored data"

        elif status == "rate_limited":
            h.state = "BLOCKED"
            h.blocked_until = time.time() + (retry_after_seconds or 60)
            h.last_message = f"rate limited, cooling down for {retry_after_seconds or 60}s"

        elif status == "schema_changed":
            h.state = "BROKEN"
            h.last_message = f"schema changed: {message}"

        elif status == "error":
            h.consecutive_failures += 1
            h.state = "DEGRADED" if h.consecutive_failures < 3 else "BLOCKED"
            if h.state == "BLOCKED":
                # exponential-ish cooldown after repeated hard failures
                h.blocked_until = time.time() + min(60 * (2 ** h.consecutive_failures), 900)
            h.last_message = f"error: {message}"

        return h

    def snapshot(self) -> list:
        """Serializable view for the dashboard."""
        out = []
        for h in self._health.values():
            out.append(
                {
                    "name": h.name,
                    "state": h.state,
                    "consecutive_failures": h.consecutive_failures,
                    "last_success_at": h.last_success_at,
                    "last_message": h.last_message,
                }
            )
        return out
