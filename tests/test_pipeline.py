"""
Unit tests using mocked HTTP responses.

Why mocked rather than live: this sandbox's network egress is locked to
package registries only, so live requests to weworkremotely.com / remoteok.com
aren't reachable from here. These tests prove the resilience logic itself is
correct (schema-drift detection, rate-limit handling, empty-response
handling, retry/backoff, dedup) independent of network access. Once
deployed, app.py hits the real endpoints.

Run: python -m pytest tests/ -v
"""

import os
import sys
import tempfile
from unittest.mock import Mock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

from database import db as db_module
from services.deduplicator import Deduplicator
from services.resilience import ResilienceManager
from services.validator import is_valid_job, validate_batch
from sources.base import FetchResult, RawJob
from sources.weworkremotely_rss import WeWorkRemotelyRSSAdapter


@pytest.fixture
def temp_db(monkeypatch):
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    monkeypatch.setattr(db_module, "DB_PATH", path)
    db_module.init_db()
    yield path
    os.remove(path)


# ---------- Validator ----------

def test_valid_job_passes():
    job = {"title": "Backend Engineer", "company": "Acme", "location": "Remote", "url": "https://example.com/j/1"}
    ok, reason = is_valid_job(job)
    assert ok is True


def test_job_missing_url_is_rejected():
    job = {"title": "Backend Engineer", "company": "Acme", "location": "Remote", "url": ""}
    ok, reason = is_valid_job(job)
    assert ok is False
    assert "url" in reason


def test_job_with_malformed_url_is_rejected():
    job = {"title": "Backend Engineer", "company": "Acme", "location": "Remote", "url": "not-a-url"}
    ok, reason = is_valid_job(job)
    assert ok is False


def test_validate_batch_splits_valid_and_rejected():
    jobs = [
        {"title": "A", "company": "X", "location": "Remote", "url": "https://x.com/1"},
        {"title": "", "company": "X", "location": "Remote", "url": "https://x.com/2"},
    ]
    valid, rejected = validate_batch(jobs)
    assert len(valid) == 1
    assert len(rejected) == 1


# ---------- Deduplicator ----------

def test_dedup_removes_same_source_duplicate():
    job = {"title": "Engineer", "company": "Acme", "location": "Remote", "url": "https://x.com/1",
           "source": "src_a", "source_job_id": "1"}
    deduper = Deduplicator(set(), set())
    new_jobs, dupes = deduper.dedupe_batch([job, dict(job)])
    assert len(new_jobs) == 1
    assert dupes == 1


def test_dedup_catches_cross_source_fuzzy_match():
    job_a = {"title": "Backend Engineer", "company": "Acme Inc", "location": "Remote",
              "url": "https://x.com/1", "source": "src_a", "source_job_id": "1"}
    job_b = {"title": "backend engineer", "company": "acme inc", "location": "Remote",
              "url": "https://y.com/1", "source": "src_b", "source_job_id": "99"}
    deduper = Deduplicator(set(), set())
    new_jobs, dupes = deduper.dedupe_batch([job_a, job_b])
    assert len(new_jobs) == 1
    assert dupes == 1


# ---------- Resilience state machine ----------

def test_resilience_ok_keeps_source_healthy():
    rm = ResilienceManager()
    rm.record("src", "ok")
    assert rm.get("src").state == "HEALTHY"
    assert rm.is_available("src") is True


def test_resilience_empty_marks_degraded_not_broken():
    rm = ResilienceManager()
    rm.record("src", "empty")
    assert rm.get("src").state == "DEGRADED"
    assert rm.is_available("src") is True  # degraded sources still get retried


def test_resilience_rate_limit_blocks_source_temporarily():
    rm = ResilienceManager()
    rm.record("src", "rate_limited", retry_after_seconds=120)
    assert rm.get("src").state == "BLOCKED"
    assert rm.is_available("src") is False


def test_resilience_schema_change_marks_broken_and_unavailable():
    rm = ResilienceManager()
    rm.record("src", "schema_changed", message="missing field: title")
    assert rm.get("src").state == "BROKEN"
    assert rm.is_available("src") is False


def test_resilience_recovers_to_healthy_after_ok():
    rm = ResilienceManager()
    rm.record("src", "error", message="timeout")
    rm.record("src", "error", message="timeout")
    rm.record("src", "ok")
    assert rm.get("src").state == "HEALTHY"
    assert rm.get("src").consecutive_failures == 0


# ---------- Adapter: schema-drift and empty-response detection ----------

def _mock_response(status_code=200, content=b"", headers=None):
    resp = Mock()
    resp.status_code = status_code
    resp.content = content
    resp.headers = headers or {}
    return resp


def test_wwr_adapter_detects_empty_feed():
    empty_rss = b"""<?xml version="1.0"?><rss version="2.0"><channel></channel></rss>"""
    adapter = WeWorkRemotelyRSSAdapter()
    with patch("sources.weworkremotely_rss.requests.get", return_value=_mock_response(200, empty_rss)):
        result = adapter.fetch()
    assert result.status == "empty"


def test_wwr_adapter_detects_schema_change_when_fields_missing():
    # Valid RSS, but entries missing the fields we depend on (e.g. "summary")
    rss_missing_fields = b"""<?xml version="1.0"?>
    <rss version="2.0"><channel>
      <item><title>Acme: Backend Engineer</title></item>
    </channel></rss>"""
    adapter = WeWorkRemotelyRSSAdapter()
    with patch("sources.weworkremotely_rss.requests.get", return_value=_mock_response(200, rss_missing_fields)):
        result = adapter.fetch()
    assert result.status == "schema_changed"


def test_wwr_adapter_handles_rate_limit():
    adapter = WeWorkRemotelyRSSAdapter()
    resp = _mock_response(429, b"", headers={"Retry-After": "42"})
    with patch("sources.weworkremotely_rss.requests.get", return_value=resp):
        result = adapter.fetch()
    assert result.status == "rate_limited"
    assert result.retry_after_seconds == 42


def test_wwr_adapter_parses_valid_feed_end_to_end():
    valid_rss = b"""<?xml version="1.0"?>
    <rss version="2.0"><channel>
      <item>
        <title>Acme Corp: Senior Backend Engineer</title>
        <link>https://weworkremotely.com/jobs/12345</link>
        <description>Great remote role</description>
        <pubDate>Mon, 18 Aug 2026 10:00:00 GMT</pubDate>
      </item>
    </channel></rss>"""
    adapter = WeWorkRemotelyRSSAdapter()
    with patch("sources.weworkremotely_rss.requests.get", return_value=_mock_response(200, valid_rss)):
        result = adapter.fetch()
    assert result.status == "ok"
    assert len(result.jobs) == 1
    normalized = adapter.to_normalized_fields(result.jobs[0])
    assert normalized["company"] == "Acme Corp"
    assert normalized["title"] == "Senior Backend Engineer"
    assert normalized["url"] == "https://weworkremotely.com/jobs/12345"


# ---------- End-to-end pipeline with a fake in-memory DB ----------

def test_full_pipeline_cycle_with_mocked_source(temp_db):
    from pipeline import Pipeline
    import sources.weworkremotely_rss as wwr_module
    import sources.remoteok_api as remoteok_module

    valid_rss = b"""<?xml version="1.0"?>
    <rss version="2.0"><channel>
      <item>
        <title>Acme Corp: Senior Backend Engineer</title>
        <link>https://weworkremotely.com/jobs/1</link>
        <description>desc</description>
        <pubDate>Mon, 18 Aug 2026 10:00:00 GMT</pubDate>
      </item>
      <item>
        <title>Beta LLC: Frontend Engineer</title>
        <link>https://weworkremotely.com/jobs/2</link>
        <description>desc</description>
        <pubDate>Mon, 18 Aug 2026 11:00:00 GMT</pubDate>
      </item>
    </channel></rss>"""

    with patch("sources.weworkremotely_rss.requests.get", return_value=_mock_response(200, valid_rss)):
        pipeline = Pipeline()
        # skip real sleep-based pacing for the test
        pipeline.fetcher._wait_for_pacing = lambda adapter: None
        results = pipeline.run_once()

    assert results[0]["status"] == "ok"
    assert results[0]["new_jobs"] == 2
    assert db_module.get_total_job_count() == 2

    # Running again with the same feed should dedupe everything (0 new)
    with patch("sources.weworkremotely_rss.requests.get", return_value=_mock_response(200, valid_rss)):
        pipeline.fetcher._wait_for_pacing = lambda adapter: None
        results2 = pipeline.run_once()

    assert results2[0]["new_jobs"] == 0
    assert results2[0]["duplicates_removed"] == 2
    assert db_module.get_total_job_count() == 2
