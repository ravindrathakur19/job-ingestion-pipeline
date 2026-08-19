"""
Fallback source: RemoteOK's public JSON API.

Why this is the fallback:
Different upstream, different format (JSON vs RSS), different failure modes.
If WWR is down, has changed schema, or is rate-limiting us, this gives the
pipeline a genuinely independent path to keep serving reasonably fresh data
instead of just going dark. It's also public and documented for external
consumption, so it stays inside the scope guardrail.
"""

import requests

from sources.base import FetchResult, RawJob, SourceAdapter

API_URL = "https://remoteok.com/api"

HEADERS = {
    "User-Agent": "AcdyonJobIngestionDemo/1.0 (+https://github.com/ravindrathakur19/job-ingestion-pipeline; contact: ravindraq537@gmail.com)"
}

REQUEST_TIMEOUT_SECONDS = 10


class RemoteOKAPIAdapter(SourceAdapter):
    name = "remoteok_api"
    min_seconds_between_requests = 30.0
    expected_fields = ["position", "company", "url", "id"]

    def fetch(self) -> FetchResult:
        try:
            response = requests.get(API_URL, headers=HEADERS, timeout=REQUEST_TIMEOUT_SECONDS)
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

        try:
            data = response.json()
        except ValueError:
            return FetchResult(status="schema_changed", error_message="response was not valid JSON")

        if not isinstance(data, list):
            return FetchResult(status="schema_changed", error_message="expected a JSON array at top level")

        # RemoteOK's API convention: first element is a legal/metadata notice,
        # not a job. Skip it, but be defensive in case they remove it.
        entries = [item for item in data if isinstance(item, dict) and "id" in item]

        if len(entries) == 0:
            return FetchResult(status="empty")

        sample = entries[0]
        missing = [f for f in self.expected_fields if f not in sample]
        if missing:
            return FetchResult(
                status="schema_changed",
                error_message=f"missing expected fields: {missing}",
            )

        return FetchResult(status="ok", jobs=[RawJob(raw=e) for e in entries])

    def to_normalized_fields(self, raw_job: RawJob) -> dict:
        raw = raw_job.raw
        return {
            "title": raw.get("position", "Untitled"),
            "company": raw.get("company", "Unknown"),
            "location": raw.get("location") or "Remote",
            "url": raw.get("url", ""),
            "posted_at": raw.get("date", ""),
            "source": self.name,
            "source_job_id": str(raw.get("id", raw.get("url", ""))),
        }
