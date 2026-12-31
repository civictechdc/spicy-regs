"""Transform: build ``state_dc_notices`` from the DC Register's rulemaking notices.

One row per proposed, final or emergency rulemaking notice since October 2026.
The shared columns are described in :mod:`spicy_regs.transforms.state_notices`
and the site in :mod:`spicy_regs.sources.dc_register`.

The table is its own cursor: a run re-reads the last few issues stored, carries
on to the newest one, and fetches only notices that are new or have changed. It
also goes back to recent notices whose document it could not read before.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import NamedTuple

import pyarrow as pa
from loguru import logger

from spicy_regs.sources.dc_register import DcRegisterReader, StoredNotice
from spicy_regs.sources.state_register import find_comment_deadline, find_emergency_expiry
from spicy_regs.transforms.state_notices import (
    EMERGENCY,
    EMERGENCY_AND_PROPOSED,
    FINAL,
    OTHER,
    PROPOSED,
    NoticesBuild,
    merge_notices,
    notice_schema,
    prior_notices,
)

JURISDICTION = "DC"
OUTPUT = "state_dc_notices.parquet"

#: How long to keep going back for a document that could not be read. Long
#: enough to outlast its comment period, and an end to retrying a bad file.
RETRY_UNREAD_DAYS = 120

SCHEMA = notice_schema(
    ("notice_category", pa.string()),  # the Register's own label
    ("section_number", pa.string()),  # first DCMR section affected, e.g. 14-6201
    ("dcmr_titles_json", pa.string()),
    ("dcmr_chapters_json", pa.string()),
    ("comment_days", pa.int64()),  # days allowed, when the notice gives a number and not a date
    ("comment_deadline_text", pa.string()),  # the wording comment_end_date was read from
    ("document_url", pa.string()),
    ("document_read", pa.bool_()),  # false: a null comment_end_date means unknown, not "none stated"
    ("register_issue_id", pa.int64()),
)


def notice_type(category: str) -> str:
    """The shared notice type for one of the Register's category names."""
    name = category.lower()
    if "emergency" in name:
        return EMERGENCY_AND_PROPOSED if "proposed" in name else EMERGENCY
    if "proposed" in name:
        return PROPOSED
    return FINAL if "final" in name else OTHER


def _shape(doc: dict, fetched_at: str) -> dict:
    kind = notice_type(doc["category"])
    text = doc["text"]
    published = doc["register_date"]
    deadline = expires = None
    if text and kind in (PROPOSED, EMERGENCY_AND_PROPOSED):
        deadline = find_comment_deadline(text, published)
    if text and kind in (EMERGENCY, EMERGENCY_AND_PROPOSED):
        expires = find_emergency_expiry(text, published)
    return {
        "jurisdiction": JURISDICTION,
        "notice_id": doc["notice_id"],
        "notice_type": kind,
        "agency": doc["agency"],
        "title": doc["title"],
        "comment_end_date": deadline.end_date if deadline else None,
        "comment_end_date_flag": deadline.flag if deadline else None,
        "emergency_expires_date": expires,
        "register_volume": doc["register_volume"],
        "register_issue": doc["register_issue"],
        "register_date": published,
        "url": doc["url"],
        "fetched_at": fetched_at,
        "notice_category": doc["category"],
        "section_number": doc["section_number"],
        "dcmr_titles_json": json.dumps(doc["dcmr_titles"]),
        "dcmr_chapters_json": json.dumps(doc["dcmr_chapters"]),
        "comment_days": deadline.days if deadline else None,
        "comment_deadline_text": deadline.text if deadline else None,
        "document_url": doc["document_url"],
        "document_read": text is not None,
        "register_issue_id": doc["register_issue_id"],
    }


class Stored(NamedTuple):
    """What the prior table already holds."""

    known: dict[str, StoredNotice]
    newest_issue_id: int | None
    #: Issues with a notice whose document could not be read, to try again.
    retry_issue_ids: frozenset[int]


def _stored(prior: Path | None, today: date) -> Stored:
    if prior is None:
        return Stored({}, None, frozenset())
    import duckdb

    rows = duckdb.sql(
        "SELECT notice_id, title, document_url, document_read, register_issue_id, register_date "
        f"FROM read_parquet('{prior}')"
    ).fetchall()
    cutoff = (today - timedelta(days=RETRY_UNREAD_DAYS)).isoformat()
    return Stored(
        known={r[0]: StoredNotice(r[1], r[2], r[3]) for r in rows},
        newest_issue_id=max((r[4] for r in rows), default=None),
        retry_issue_ids=frozenset(r[4] for r in rows if r[2] and not r[3] and (r[5] or "") >= cutoff),
    )


def build_dc_register(output_dir: Path, *, reader: DcRegisterReader | None = None) -> NoticesBuild:
    """Read new DC Register notices and merge them into ``state_dc_notices``."""
    output_dir.mkdir(parents=True, exist_ok=True)
    prior = prior_notices(output_dir, OUTPUT)
    now = datetime.now(timezone.utc)
    if reader is None:
        reader = DcRegisterReader(**_stored(prior, now.date())._asdict())

    fetched_at = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = [_shape(doc, fetched_at) for doc in reader.iter_records()]
    if not rows and prior is None:
        # Never publish an empty first table.
        raise RuntimeError(f"DC Register: no notices read: {reader.error or 'the site listed none'}")

    table = merge_notices(output_dir, OUTPUT, SCHEMA, rows, prior)
    logger.info("DC Register: wrote {} ({} new or changed notices)", OUTPUT, len(rows))

    error = None
    if reader.error:
        error = f"read stopped early: {reader.error}"
    elif reader.failures:
        error = f"{len(reader.failures)} notices could not be read: {', '.join(reader.failures[:10])}"
    elif not reader.issues_read:
        error = "no published issues found; has the site changed?"
    return NoticesBuild(table=table, new_rows=len(rows), error=error)
