"""
Primary source: We Work Remotely's public RSS feed.

Why this source:
- It is a public, unauthenticated RSS feed intended to be consumed by
  external readers -- no ToS violation, no account to burn, no bot-detection
  to evade. This satisfies the assignment's scope guardrail directly.
- It gives us a realistic "messy real-world feed" to build resilience against
  (fields sometimes missing, HTML embedded in descriptions, etc.) without any
  of the risk of scraping a platform that's actively hostile to automation.

Detection-surface note (see DECISIONS.md / design doc for full discussion):
Even though this source doesn't try to block clients, the adapter still
behaves like a well-mannered one: identifies itself with a real User-Agent,
uses a sane timeout, and never fires more than one request per pacing window
(enforced by the fetcher, not here).
"""

import feedparser
import requests

from sources.base import FetchResult, RawJob, SourceAdapter

FEED_URL = "https://weworkremotely.com/remote-jobs.rss"

# A real, honest identifier -- not spoofing a browser. Part of "where we stop":
# we don't pretend to be something we're not, we just behave politely.
HEADERS = {
    "User-Agent": "AcdyonJobIngestionDemo/1.0 (+https://github.com/ravindrathakur19/job-ingestion-pipeline; contact: ravindraq537@gmail.com)"
}

REQUEST_TIMEOUT_SECONDS = 10


class WeWorkRemotelyRSSAdapter(SourceAdapter):
    name = "weworkremotely_rss"
    min_seconds_between_requests = 30.0  # public feed updates infrequently; no need to hammer it
    expected_fields = ["title", "link", "summary", "published"]

    def fetch(self) -> FetchResult:
        try:
            response = requests.get(FEED_URL, headers=HEADERS, timeout=REQUEST_TIMEOUT_SECONDS)
        except requests.exceptions.Timeout:
            return FetchResult(status="error", error_message="request timed out")
        except requests.exceptions.RequestException as exc:
            return FetchResult(status="error", error_message=f"network error: {exc}")

        if response.status_code == 429:
            retry_after = response.headers.get("Retry-After")
            return FetchResult(
                status="rate_limited",
                retry_after_seconds=int(retry_after) if retry_after and retry_after.isdigit() else 60,
            )

        if response.status_code >= 500:
            return FetchResult(status="error", error_message=f"upstream server error: {response.status_code}")

        if response.status_code != 200:
            return FetchResult(status="error", error_message=f"unexpected status code: {response.status_code}")

        parsed = feedparser.parse(response.content)

        # feedparser sets bozo=1 when the XML itself is malformed -- a strong
        # signal the source changed its markup/shape, not just "no results".
        if parsed.bozo and not parsed.entries:
            return FetchResult(status="schema_changed", error_message=str(parsed.bozo_exception))

        entries = parsed.entries

        if len(entries) == 0:
            return FetchResult(status="empty")

        # Schema-drift check: if entries exist but are missing the fields we
        # depend on, treat it as schema_changed rather than silently
        # normalizing garbage.
        sample = entries[0]
        missing = [f for f in self.expected_fields if f not in sample]
        if missing:
            return FetchResult(
                status="schema_changed",
                error_message=f"missing expected fields: {missing}",
            )

        return FetchResult(status="ok", jobs=[RawJob(raw=dict(e)) for e in entries])

    def to_normalized_fields(self, raw_job: RawJob) -> dict:
        raw = raw_job.raw
        title_field = raw.get("title", "")

        # WWR RSS titles are formatted like "Company: Job Title" -- split defensively.
        if ":" in title_field:
            company, _, job_title = title_field.partition(":")
            company = company.strip()
            job_title = job_title.strip()
        else:
            company, job_title = "Unknown", title_field.strip()

        return {
            "title": job_title or "Untitled",
            "company": company or "Unknown",
            "location": "Remote",  # WWR is remote-only by definition
            "url": raw.get("link", ""),
            "posted_at": raw.get("published", ""),
            "source": self.name,
            "source_job_id": raw.get("link", ""),  # link is a stable unique id for this feed
        }
