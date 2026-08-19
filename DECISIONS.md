# DECISIONS.md

## 1. Why this ingestion strategy over the obvious alternative I rejected?

The obvious alternative was headless-browser scraping of an actual job
platform (LinkedIn/Indeed-style), with rotating proxies and fingerprint
spoofing to survive detection. I rejected it for two reasons. First, the
assignment's own scope guardrail rules it out for the live demo — testing
that against a real account-gated platform risks a ban and a real ToS
breach for something that's meant to demonstrate a pattern, not actually
harvest data. Second, it would have made the demo's success depend on
winning an arms race against anti-bot systems I can't fully see (fingerprint
checks, IP reputation), which is a bad foundation for a "repeatedly and
reliably" pipeline. Instead I built the adapter + resilience-state-machine
architecture against public, unauthenticated sources (We Work Remotely RSS,
RemoteOK API), which lets me demonstrate the same ingestion pattern —
pacing, rotation, retry/backoff, schema-drift detection, fallback — without
any of that risk. The architecture doesn't care whether the adapter behind
it talks to a public feed or a harder target; only `sources/*.py` would
change.

## 2. One trade-off under the time limit, and what I'd do with a real week

I used SQLite with a single background thread doing polling-interval syncs,
rather than a proper job queue (Celery/RQ) with a production database
(Postgres). This is fine for a single-instance demo but doesn't hold up
under concurrent writers or multiple deployed instances. With a real week
I'd move storage to Postgres, run ingestion as scheduled queue jobs instead
of an in-process thread (so retries/backoff survive a process restart),
add 2-3 more source adapters to make the rotation logic meaningfully
tested under real diversity, and add structured logging/metrics (e.g.
Prometheus counters per source state) instead of the current
dashboard-only visibility.

## 3. Where I used AI tools, and what I personally verified or changed

I used AI assistance to scaffold the initial architecture discussion (the
adapter pattern, the resilience state machine's four states, and the
overall module breakdown) and to help write the mocked-HTTP test suite
quickly. I personally verified every piece before treating it as done:
ran the full test suite (`pytest tests/ -v`, all 16 passing) covering
schema-drift detection, rate-limit handling, empty-response handling, and
cross-source dedup; booted the Flask app locally and confirmed the
dashboard and `/api/dashboard.json` render correctly with an empty
database; and read through every module to make sure I can explain each
design decision — particularly why retry/backoff lives in the fetcher and
not the adapters, and why `empty` and `schema_changed` are handled as
distinct states rather than both just being "failure." I can walk through
and defend every file in this repo line-by-line.
