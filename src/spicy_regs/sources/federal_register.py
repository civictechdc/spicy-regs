"""Reader connector for the federalregister.gov public REST API (v1).

Brings Federal Register ingestion *in-repo*. Previously ``federal_register.parquet``
was produced by a separate ingestion path and only consumed here (see
``transforms/build_fr_docket_links``); this reader lets this repo produce it.

The reader is a *pure source*: it yields raw FR document payloads (dicts) exactly
as the API returns them. Shaping them into the published schema is the
job of :func:`~spicy_regs.transforms.build_federal_register.build_federal_register`.

The FR documents endpoint truncates any single query to a bounded number of
results, so a naive "page through everything" loop silently drops documents on
busy date ranges. Instead we fetch **date windows** and, whenever a window comes
back truncated (fewer collected than the reported ``count``), split it in half
and recurse — down to a single day. Check the combined total against the
original count before accepting the split.

No API key is required; federalregister.gov is fully open.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import date, timedelta

import httpx
from loguru import logger

from spicy_regs.sources.base import Reader

API_BASE = "https://www.federalregister.gov/api/v1"

# Max the API accepts per page. Windows are still subdivided on truncation, so
# this is only a round-trip-count optimization, not a correctness knob.
PER_PAGE = 1000

# FR's oldest documents. A full backfill with no prior table walks from here.
FR_EPOCH = date(1994, 1, 1)

# Fields requested from the documents endpoint. Names are the API's; the
# transform maps them onto the published column names (e.g. ``type`` ->
# ``document_type``, array fields -> ``*_json``).
FIELDS = (
    "document_number",
    "title",
    "abstract",
    "type",
    "subtype",
    "publication_date",
    "effective_on",
    "comments_close_on",
    "signing_date",
    "agencies",
    "agency_names",
    "docket_ids",
    "regulations_dot_gov_info",
    "regulation_id_numbers",
    "cfr_references",
    "html_url",
    "pdf_url",
    "body_html_url",
    "volume",
    "start_page",
    "end_page",
    "executive_order_number",
)

# Transport hygiene: bound every request and retry transient failures with
# backoff so a flaky window fails slow-then-recovers rather than dropping docs.
_TIMEOUT = httpx.Timeout(60.0, connect=30.0)
_MAX_RETRIES = 5
_PROGRESS_EVERY = 20_000
_RESULT_CAP = 10_000


class FederalRegisterReader(Reader):
    """Yields raw FR document dicts published in ``[since, until]`` (inclusive).

    ``since`` / ``until`` default to the full FR archive and today. Callers doing
    incremental runs pass ``since`` = (max published date already stored) so only
    new documents are fetched; the transform handles merging with the prior table.
    """

    def __init__(
        self,
        *,
        since: date | None = None,
        until: date | None = None,
        per_page: int = PER_PAGE,
        verbose: bool = False,
    ) -> None:
        self.since = since or FR_EPOCH
        self.until = until or date.today()
        self.per_page = per_page
        self.verbose = verbose
        self._client: httpx.Client | None = None
        self._seen = 0

    def iter_records(self) -> Iterator[dict]:
        if self.since > self.until:
            logger.info("FR: since {} is after until {} — nothing to fetch", self.since, self.until)
            return
        logger.info("FR: fetching documents published {} .. {}", self.since, self.until)
        with httpx.Client(timeout=_TIMEOUT, headers={"Accept": "application/json"}) as client:
            self._client = client
            # Limit each buffer *before* paging, including the first historical import.
            start = self.since
            while start <= self.until:
                end = min(self.until, start + timedelta(days=30))
                before = self._seen
                yield from self._fetch_window(start, end)
                received = self._seen - before
                if not received and (end - start).days == 30:
                    raise ValueError(f"Empty Federal Register month {start} through {end}")
                logger.info("FR: {} through {} returned {:,} dated records", start, end, received)
                start = end + timedelta(days=1)
        logger.info("FR: yielded {:,} documents", self._seen)

    # -- window fetching -----------------------------------------------------

    def _fetch_window(self, gte: date, lte: date) -> Iterator[dict]:
        """Fetch one publication-date window, subdividing on truncation."""
        collected, count = self._page_window(gte, lte)
        keys = {(doc.get("document_number"), doc.get("publication_date")) for doc in collected}
        if count >= _RESULT_CAP or len(keys) != count or len(collected) != count:
            if gte == lte:
                raise ValueError(f"Incomplete Federal Register day {gte}: {len(keys)} distinct records for {count}")
            # A moving page boundary can duplicate a record and hide a missing one.
            del collected, keys
            mid = gte + (lte - gte) // 2
            before = self._seen
            yield from self._fetch_window(gte, mid)
            yield from self._fetch_window(mid + timedelta(days=1), lte)
            # Each half can look complete even if the source changed between requests.
            # A capped count is a lower bound. Smaller counts must match exactly.
            received = self._seen - before
            if received < count or (count < _RESULT_CAP and received > count):
                raise ValueError(
                    f"Federal Register {gte} through {lte} reported {count} documents, received {received} after split"
                )
            return
        for doc in collected:
            number, published = doc.get("document_number"), doc.get("publication_date")
            if not isinstance(number, str) or not number.strip() or not isinstance(published, str):
                raise ValueError("Federal Register record lacks a number or publication date")
            day = date.fromisoformat(published)
            if published != day.isoformat() or not gte <= day <= lte:
                raise ValueError(f"Invalid publication date {published} for {gte} through {lte}")
            self._seen += 1
            if self._seen % _PROGRESS_EVERY == 0:
                logger.info("FR: {:,} documents so far...", self._seen)
            yield doc

    def _page_window(self, gte: date, lte: date) -> tuple[list[dict], int]:
        """Page through a window, following ``next_page_url``. Returns (docs, count)."""
        params: dict[str, object] = {
            "per_page": self.per_page,
            "order": "oldest",
            "conditions[publication_date][gte]": gte.isoformat(),
            "conditions[publication_date][lte]": lte.isoformat(),
        }
        params["fields[]"] = list(FIELDS)  # httpx repeats list values as fields[]=a&fields[]=b
        url = f"{API_BASE}/documents.json"
        docs: list[dict] = []
        count: int | None = None
        first = True
        while url:
            payload = self._get(url, params if first else None)
            first = False
            if payload is None:
                raise RuntimeError(f"Failed to read Federal Register window {gte} through {lte}")
            reported = payload.get("count")
            results = payload.get("results")
            if type(reported) is not int or reported < 0 or not isinstance(results, list):
                raise ValueError("Invalid Federal Register response")
            if count is not None and count != reported:
                raise ValueError("Federal Register count changed during pagination")
            count = reported
            if count >= _RESULT_CAP:
                # This may be a capped total. Split before walking every page.
                return [], count
            docs.extend(results)
            url = payload.get("next_page_url") or ""
            if url and (not results or len(docs) >= count):
                raise ValueError("Inconsistent Federal Register pagination")
        assert count is not None
        return docs, count

    def _get(self, url: str, params: dict | None) -> dict | None:
        """GET with bounded retries + exponential backoff. Returns parsed JSON or None."""
        assert self._client is not None
        for attempt in range(1, _MAX_RETRIES + 1):
            try:
                resp = self._client.get(url, params=params)
                if resp.status_code == 429 or resp.status_code >= 500:
                    raise httpx.HTTPStatusError("retryable", request=resp.request, response=resp)
                resp.raise_for_status()
                return resp.json()
            except (httpx.HTTPError, ValueError) as exc:
                if attempt == _MAX_RETRIES:
                    logger.error("FR: giving up on {} after {} attempts: {}", url, attempt, exc)
                    return None
                backoff = min(2**attempt, 30)
                logger.warning("FR: {} (attempt {}/{}), retrying in {}s", exc, attempt, _MAX_RETRIES, backoff)
                time.sleep(backoff)
        return None
