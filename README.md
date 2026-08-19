# Resilient Job Ingestion Pipeline

A working demo that repeatedly and reliably pulls job listings from a public
source, survives the source misbehaving, and shows the result on a live
dashboard.

Built for the Acdyon Technologies "Build It Like You Mean It" challenge —
Part 1 (Scraper / Ingestion track).

## Scope guardrail — what this does *not* do

This does not scrape LinkedIn, Indeed, Naukri, Wellfound, or any account-gated
platform. Per the assignment's own guardrail, the live demo runs against
low-risk **public** sources instead:

- **Primary:** [We Work Remotely's public RSS feed](https://weworkremotely.com/remote-jobs.rss)
- **Fallback:** [RemoteOK's public JSON API](https://remoteok.com/api)

Both are published for external, unauthenticated consumption. No login, no
bypassed CAPTCHA, no evaded bot-detection, no account to burn. The
architecture (adapters, resilience state machine, rotation) is the actual
deliverable — it generalizes to any source, including harder ones, without
this demo taking on the risk of testing against a platform that's hostile to
automation.

## Architecture

```
                ┌─────────────────────┐
                │  Background Sched.  │  (every SYNC_INTERVAL_SECONDS)
                └──────────┬──────────┘
                           ↓
        ┌──────────────────────────────────┐
        │  Source rotation (priority order) │
        │  1. weworkremotely_rss (primary)  │
        │  2. remoteok_api (fallback)       │
        └──────────────────┬────────────────┘
                            ↓
                  ┌───────────────────┐
                  │  Fetcher           │  pacing floor + retry/backoff
                  └─────────┬──────────┘  on transient ("error") failures
                            ↓
                  ┌───────────────────┐
                  │ Resilience Manager │  classifies outcome:
                  │ (state machine)    │  ok / empty / rate_limited /
                  └─────────┬──────────┘  schema_changed / error
                            ↓
              ┌─────────────┴──────────────┐
              │ status == ok?               │
              └──────┬───────────────┬──────┘
                   yes│               │no
                      ↓               ↓
              Normalize (per-source adapter)   Record run, keep previous
                      ↓                          data, surface on dashboard,
                Validate (schema/sanity)          try next source in rotation
                      ↓
              Deduplicate (natural key +
              fuzzy title/company match)
                      ↓
                SQLite storage
                      ↓
              Dashboard (/ and /api/dashboard.json)
```

Each pipeline stage is a separate module (`sources/`, `services/`,
`database/`) specifically so a source going bad in one way (schema change)
is handled independently from it going bad in another way (rate limit) —
see `services/resilience.py` for the full state machine.

## Design answers

**1. Detection surface.** On a platform actively fighting automation, the
tells are: request timing (bursty, evenly-spaced, or 24/7 request patterns
no human browsing session produces), missing/inconsistent headers, no
session or cookie continuity between requests, ignoring `robots.txt` and
rate limits, and headless-browser fingerprints (missing viewport/plugin
data, automation-flagged `navigator` properties). This design accounts for
timing (enforced pacing floor per source, see `min_seconds_between_requests`
in `sources/base.py`) and honest identification (real `User-Agent` with a
contact string, no header spoofing). It does not need to defeat
fingerprinting or CAPTCHAs because the sources in scope don't deploy them —
that's the point of staying inside the guardrail.

**2. Ingestion strategy.** Rotation is source-level, not IP/identity-level:
`pipeline.py` tries sources in priority order and fails over automatically
if the primary is `BLOCKED` (rate-limited) or `BROKEN` (schema drift).
Pacing is enforced per-source before every request (`services/fetcher.py`).
Plan B if the primary source changes or disappears in a week: the adapter
pattern means adding a third source is one new file implementing
`SourceAdapter`, not a rewrite — see `sources/base.py`.

**3. Resilience.** Three failure modes, three explicit behaviors (see
`services/resilience.py` and `pipeline.py`):
- *Markup/schema change* → adapter detects missing expected fields, source
  marked `BROKEN`, pipeline stops trusting that source's data and fails over
  to the next one, instead of normalizing garbage.
- *Rate limit (429)* → source marked `BLOCKED`, cooldown respects
  `Retry-After` when present, no immediate retry.
- *Empty response* → previous run's stored data is never deleted; the run is
  logged as `empty`/degraded and surfaced on the dashboard, not silently
  treated as "zero jobs now."

**4. Where this stops.** No CAPTCHA bypass, no auth bypass, no
protected-account automation, no evading access controls, no running the
live demo against a platform that's actively trying to block automated
clients. This demo only touches sources explicitly published for external,
unauthenticated consumption, and respects whatever rate limits and
`Retry-After` headers they return.

## Running locally

```bash
pip install -r requirements.txt
python app.py
# dashboard at http://localhost:5000
```

## Running tests

Network in this environment may be restricted, so tests mock HTTP responses
to exercise the resilience logic directly (schema drift, rate limits, empty
responses, dedup) without depending on live network access:

```bash
pip install pytest
python -m pytest tests/ -v
```

## Deploying (Render, free tier)

1. Push this repo to GitHub.
2. On Render: New → Web Service → connect the repo.
3. Build command: `pip install -r requirements.txt`
4. Start command: `gunicorn app:app --bind 0.0.0.0:$PORT --workers 1 --threads 4`
   (single worker matters here — the background scheduler thread runs per
   worker process, and SQLite doesn't handle concurrent writers well)
5. Add an env var `SYNC_INTERVAL_SECONDS=300` (optional, defaults to 300).
6. Deploy. First sync runs automatically; you can also `POST /api/sync` to
   trigger one on demand.

## Project layout

```
job-ingestion-pipeline/
├── app.py                    # Flask app, dashboard, API, background scheduler
├── pipeline.py                # Orchestrates fetch → validate → normalize → dedupe → store
├── requirements.txt
├── Procfile
├── README.md
├── DECISIONS.md
├── sources/
│   ├── base.py                # SourceAdapter interface
│   ├── weworkremotely_rss.py  # Primary source
│   └── remoteok_api.py        # Fallback source
├── services/
│   ├── fetcher.py              # Pacing + retry/backoff
│   ├── validator.py            # Record-level sanity checks
│   ├── deduplicator.py         # Natural-key + fuzzy dedup
│   └── resilience.py           # Per-source health state machine
├── database/
│   └── db.py                   # SQLite schema + access
├── templates/
│   └── index.html              # Dashboard UI
└── tests/
    └── test_pipeline.py        # Mocked-HTTP unit tests
```
