"""
Validator: last line of defense before a record touches storage.

Even after an adapter normalizes a job, we don't trust it blindly -- a
partially-broken response could still produce records that look
superficially fine (right field names) but hold garbage values. This is
deliberately separate from schema-drift detection in the adapter (which
catches "the shape of the response itself changed"); this catches "the
shape is fine but this particular record is junk".
"""

REQUIRED_FIELDS = ["title", "company", "location", "url"]


def is_valid_job(job: dict) -> tuple:
    """Returns (is_valid, reason)."""
    for field_name in REQUIRED_FIELDS:
        if not job.get(field_name):
            return False, f"missing or empty required field: {field_name}"

    if not job["url"].startswith(("http://", "https://")):
        return False, f"url does not look like a real URL: {job['url']!r}"

    if len(job["title"]) > 300:
        return False, "title implausibly long -- likely malformed source data"

    return True, ""


def validate_batch(jobs: list) -> tuple:
    """Splits a batch into (valid_jobs, rejected) where rejected is a list of
    (job, reason) tuples, so rejections are logged rather than silently dropped."""
    valid, rejected = [], []
    for job in jobs:
        ok, reason = is_valid_job(job)
        if ok:
            valid.append(job)
        else:
            rejected.append((job, reason))
    return valid, rejected
