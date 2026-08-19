"""
Base interface every source adapter must implement.

Why an adapter pattern:
Each upstream source returns a different shape (RSS/XML vs JSON, different
field names). Keeping that translation inside the adapter means the rest of
the pipeline (fetcher, validator, normalizer) never needs to know or care
which source it's looking at. Adding a new source later = write one new
adapter, touch nothing else.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import List, Optional


@dataclass
class RawJob:
    """Un-normalized job record, as close to the source's own shape as possible."""
    raw: dict = field(default_factory=dict)


@dataclass
class FetchResult:
    """
    Standard return shape for every adapter's fetch().

    status is deliberately explicit rather than just "success/fail" because
    the resilience layer needs to react differently to each case:
      - "ok"          -> normal path
      - "empty"       -> got a response, but zero items (see resilience.py)
      - "rate_limited"-> back off, don't hammer the source
      - "error"       -> network/parse failure, retry with backoff
      - "schema_changed" -> the shape of the response doesn't match what we expect
    """
    status: str
    jobs: List[RawJob] = field(default_factory=list)
    retry_after_seconds: Optional[int] = None
    error_message: Optional[str] = None


class SourceAdapter(ABC):
    """
    Every adapter must declare:
      - name: stable identifier used in source_health tracking / dashboard
      - min_seconds_between_requests: pacing floor, so the fetcher never hits
        this source faster than what a reasonable, honest client would.
      - expected_fields: fields the normalizer needs; used to detect schema drift.
    """

    name: str = "unnamed-source"
    min_seconds_between_requests: float = 5.0
    expected_fields: List[str] = []

    @abstractmethod
    def fetch(self) -> FetchResult:
        """Perform exactly one fetch attempt against the source. No retry logic
        here -- retry/backoff is the fetcher's job, not the adapter's."""
        raise NotImplementedError

    @abstractmethod
    def to_normalized_fields(self, raw_job: RawJob) -> dict:
        """Translate this source's raw shape into the common normalized shape.
        Must return at least: title, company, location, url."""
        raise NotImplementedError
