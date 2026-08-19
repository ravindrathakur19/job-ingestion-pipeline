"""
Deduplication.

Two layers of dedup, because "duplicate" means different things depending on
where the record came from:

1. Within-source dedup: source + source_job_id is a stable natural key
   (e.g. the WWR article link, or RemoteOK's numeric id). This catches the
   common case of "we fetched the same feed twice and it re-sent listings
   we already have".

2. Cross-source dedup (best-effort): if the same underlying job is listed on
   both sources, source_job_id won't match. We fall back to a normalized
   fingerprint of (title, company) to catch obvious duplicates. This is
   deliberately conservative -- false negatives (missed duplicate) are fine,
   false positives (treating two different jobs as one) are not.
"""

import hashlib


def natural_key(job: dict) -> str:
    return f"{job['source']}::{job['source_job_id']}"


def fuzzy_fingerprint(job: dict) -> str:
    normalized = f"{job['title'].strip().lower()}::{job['company'].strip().lower()}"
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


class Deduplicator:
    def __init__(self, existing_natural_keys: set, existing_fingerprints: set):
        self.existing_natural_keys = existing_natural_keys
        self.existing_fingerprints = existing_fingerprints

    def dedupe_batch(self, jobs: list) -> tuple:
        """Returns (new_jobs, duplicate_count). Also mutates internal seen-sets
        so duplicates within the same batch are caught too."""
        new_jobs = []
        duplicate_count = 0

        for job in jobs:
            nk = natural_key(job)
            fp = fuzzy_fingerprint(job)

            if nk in self.existing_natural_keys or fp in self.existing_fingerprints:
                duplicate_count += 1
                continue

            self.existing_natural_keys.add(nk)
            self.existing_fingerprints.add(fp)
            job["_natural_key"] = nk
            job["_fingerprint"] = fp
            new_jobs.append(job)

        return new_jobs, duplicate_count
