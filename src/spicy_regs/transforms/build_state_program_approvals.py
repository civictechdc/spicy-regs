"""Transform: build ``state_program_approvals.parquet`` from ``federal_register``.

One row per Federal Register document number, publication date and state for
rules and proposed rules concerning state programs. A citation alone does
not establish approval.

**Phase 1 (metadata).** A document qualifies when one of its CFR references is
on the allow-list in :mod:`~spicy_regs.transforms.state_programs`; its state(s)
come from the title. No downloads.

**Phase 2 (state citations).** Check supported titles every run. Fetch up to
:data:`MAX_FETCHES_PER_RUN` bodies, oldest due first. Record the last successful
body check separately from this run's status. A prior body result can still
supply citations and a date while a parser upgrade or retry waits. Keep results
for replaced inputs only in the evidence field. A widespread outage aborts
the build before writing.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.sources import r2
from spicy_regs.sources.fr_bodies import FrBodyUnavailable, fetch_body_html, make_client
from spicy_regs.transforms.state_programs import (
    CITATION_STATES,
    PARSER_VERSIONS,
    PROSE_DATE_PROGRAMS,
    EmptyBody,
    extract_citations,
    program_for,
    states_in_title,
    title_citations,
)

OUTPUT = "state_program_approvals.parquet"

SCHEMA = pa.schema(
    [
        ("document_number", pa.string()),
        ("publication_date", pa.string()),
        ("document_type", pa.string()),
        ("title", pa.string()),
        ("jurisdiction", pa.string()),
        ("program", pa.string()),
        ("cfr_title", pa.int64()),
        ("cfr_part", pa.int64()),
        ("docket_ids_json", pa.string()),
        ("state_citations_json", pa.string()),
        ("state_effective_date", pa.string()),
        ("html_url", pa.string()),
        ("citation_parser_version", pa.int64()),
        ("title_sha256", pa.string()),
        ("title_citations_json", pa.string()),
        ("body_status", pa.string()),
        ("body_evidence_json", pa.string()),
        ("body_due_at", pa.string()),
    ]
)
COLUMNS = tuple(SCHEMA.names)

#: Abort when more than this share of body fetches fail (with a small absolute
#: allowance so one dead link in a small incremental run doesn't page).
MAX_FETCH_FAILURE_RATE = 0.05
_MIN_FAILURES_TO_ABORT = 5

#: Pause between body fetches, to stay polite to federalregister.gov.
FETCH_PAUSE_S = 0.2

#: Limit the work per run to fit the existing job window. A mutable URL
#: supplies no body version, so schedule another check after 30 days.
MAX_FETCHES_PER_RUN = 200
BODY_RECHECK_INTERVAL = timedelta(days=30)

Fetch = Callable[[str], str]
Key = tuple[str, str, str]
Prior = tuple[dict | None, str | None]  # Last successful body and next due time (UTC).


def select_rows(fr_file: Path) -> list[dict]:
    """Phase 1: allow-listed rules/proposed rules exploded to one row per state."""
    import duckdb

    con = duckdb.connect()
    cursor = con.execute(
        f"""
        SELECT document_number, publication_date, document_type, title,
               cfr_references_json, docket_ids_json, html_url, body_html_url
        FROM read_parquet('{fr_file}')
        WHERE document_type IN ('Rule', 'Proposed Rule')
          AND cfr_references_json IS NOT NULL
        """
    )
    names = [d[0] for d in cursor.description]
    rows: list[dict] = []
    for record in cursor.fetchall():
        doc = dict(zip(names, record, strict=True))
        try:
            refs = json.loads(doc["cfr_references_json"])
        except (TypeError, ValueError):
            continue
        match = program_for(refs if isinstance(refs, list) else None)
        if match is None:
            continue
        program, cfr_title, cfr_part = match
        for state in states_in_title(doc["title"]):
            rows.append(
                {
                    "document_number": doc["document_number"],
                    "publication_date": doc["publication_date"],
                    "document_type": doc["document_type"],
                    "title": doc["title"],
                    "jurisdiction": state,
                    "program": program,
                    "cfr_title": cfr_title,
                    "cfr_part": cfr_part,
                    "docket_ids_json": doc["docket_ids_json"],
                    "state_citations_json": None,
                    "state_effective_date": None,
                    "html_url": doc["html_url"],
                    "_body_html_url": doc["body_html_url"],
                }
            )
    con.close()
    return rows


def _key(row: dict) -> Key:
    return row["document_number"], row["publication_date"], row["jurisdiction"]


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def load_prior_citations(prior_file: Path) -> dict[Key, Prior]:
    """Read last successes and waiting times, including checks with no matches.

    Older tables recorded only body results and a file-wide parser version.
    Preserve them as prior evidence without inventing a URL, digest or check time.
    """
    prior: dict[Key, Prior] = {}
    keys = ["document_number", "publication_date", "jurisdiction"]
    with pq.ParquetFile(prior_file) as parquet:
        schema = parquet.schema_arrow
        legacy = "body_evidence_json" not in schema.names
        version = (schema.metadata or {}).get(b"spicy_regs.citation_parser_version")
        columns = (
            ["title", "program", "state_citations_json", "state_effective_date"]
            if legacy
            else ["body_evidence_json", "body_due_at"]
        )
        table = parquet.read(columns=keys + columns)

    for row in table.to_pylist():
        if legacy:
            citations = row["state_citations_json"]
            if citations is None and row["state_effective_date"] is None:
                continue
            body = {
                "url": None,
                "sha256": None,
                "checked_at": None,
                "parser_version": int(version) if version else None,
                "title_sha256": _sha256(row["title"]) if row["title"] else None,
                "program": row["program"],
                "citations": json.loads(citations) if citations is not None else None,
                "state_effective_date": row["state_effective_date"],
            }
        else:
            value = row["body_evidence_json"]
            body = json.loads(value) if value is not None else None
        if body is None and not row.get("body_due_at"):
            continue
        key = _key(row)
        if key in prior:
            raise ValueError(f"Duplicate prior state program approval: {key}")
        prior[key] = (body, row.get("body_due_at"))
    return prior


def _prepare(row: dict, previous: Prior, now: str) -> None:
    """Check the title now and decide whether to carry or recheck the body."""
    state = row["jurisdiction"]
    row.update(
        citation_parser_version=PARSER_VERSIONS.get(state),
        title_sha256=None,
        body_status="unsupported",
        body_due_at=None,
        _title=None,
        _body=None,
    )
    if state not in CITATION_STATES:
        return

    title = row.get("title") or ""
    row["title_sha256"] = _sha256(title)
    row["_title"] = title_citations(state, title)
    url = row["_body_html_url"]
    body, due = previous
    can_wait = False
    if body:
        # A changed input invalidates the public value. A parser bump alone
        # keeps the previous value visible under its actual parser version.
        used = (
            bool(url)
            and body["url"] in (None, url)
            and body["title_sha256"] == row["title_sha256"]
            and body["program"] == row.get("program")
        )
        row["_body"] = body | {"used": used}
        # Keep legacy citations while withholding dates the old parser could
        # not tie to this state. A later upgrade retains qualified v2 dates.
        if (
            used
            and body["state_effective_date"]
            and (state == "UT" or ((body["parser_version"] or 0) < 2 and len(states_in_title(title)) > 1))
        ):
            row["_body"]["date_used"] = False
        can_wait = used and body["sha256"] and body["parser_version"] == row["citation_parser_version"]

    if not url:
        row["body_status"] = "missing_locator"
        return
    due = due or now
    row["body_due_at"] = due if can_wait else min(due, now)
    row["body_status"] = "prior" if row["body_due_at"] > now else "deferred"


def _check_body(row: dict, html: str, digest: str, now: str) -> None:
    """Reuse an interpretation only after verifying the exact parser inputs."""
    body = row["_body"]
    version = row["citation_parser_version"]
    if body and body["used"] and body["parser_version"] == version and body["sha256"] == digest:
        body["checked_at"] = now
        return

    program = row.get("program")
    citations, effective = extract_citations(
        row["jurisdiction"],
        html,
        prose_dates=program in PROSE_DATE_PROGRAMS,
        publication_date=row["publication_date"],
        # Use the title that selected the jurisdictions, including unsupported ones.
        shared=len(states_in_title(row.get("title"))) > 1,
    )
    row["_body"] = {
        "url": row["_body_html_url"],
        "sha256": digest,
        "checked_at": now,
        "parser_version": version,
        "title_sha256": row["title_sha256"],
        "program": program,
        "citations": citations,
        "state_effective_date": effective,
        "used": True,
    }


def _merge_results(row: dict) -> None:
    """Expose title hits even when unchecked bodies cannot support an empty list."""
    title = row.pop("_title")
    body = row.pop("_body")
    row["title_citations_json"] = json.dumps(title) if title is not None else None
    row["body_evidence_json"] = json.dumps(body) if body else None
    used = body if body and body["used"] else {}
    citations = used.get("citations")
    row["state_citations_json"] = (
        json.dumps(sorted(set(title or []).union(citations or []))) if title or citations is not None else None
    )
    row["state_effective_date"] = used.get("state_effective_date") if used.get("date_used", True) else None


def attach_citations(
    rows: list[dict],
    prior: Mapping[Key, Prior],
    fetch: Fetch,
    *,
    pause_s: float = FETCH_PAUSE_S,
    max_fetches: int | None = None,
) -> tuple[int, int]:
    """Check titles and up to the body limit in place. Returns (fetched, failed).

    Oldest due first so new arrivals and repeated failures cannot starve
    waiting bodies. Break ties by newest publication. A single GET checks
    every supported state sharing the URL, including any not yet due.
    """
    limit = MAX_FETCHES_PER_RUN if max_fetches is None else max(0, min(max_fetches, MAX_FETCHES_PER_RUN))
    now = datetime.now(timezone.utc).isoformat()
    by_url: dict[str, list[dict]] = {}
    pending: dict[str, str] = {}
    for row in rows:
        _prepare(row, prior.get(_key(row), (None, None)), now)
        if due := row["body_due_at"]:
            url = row["_body_html_url"]
            by_url.setdefault(url, []).append(row)
            if due <= now:
                pending[url] = min(pending.get(url, due), due)

    queue = sorted(pending, key=lambda url: by_url[url][0]["publication_date"] or "", reverse=True)
    queue.sort(key=pending.__getitem__)
    queue = queue[:limit]
    logger.info("State programs: {:,} bodies to fetch, {:,} deferred", len(queue), len(pending) - len(queue))
    fetched = failed = 0
    for i, url in enumerate(queue, 1):
        if i > 1 and pause_s:
            time.sleep(pause_s)
        try:
            html = fetch(url)
            digest = _sha256(html)
            checked = datetime.now(timezone.utc)
            for row in by_url[url]:
                _check_body(row, html, digest, checked.isoformat())
                row.update(body_status="checked", body_due_at=(checked + BODY_RECHECK_INTERVAL).isoformat())
        except (FrBodyUnavailable, EmptyBody) as exc:
            failed += 1
            logger.warning("State programs: {}: {}", url, exc)
            # Retry next run, after bodies already waiting for their first turn.
            retry = datetime.now(timezone.utc).isoformat()
            for row in by_url[url]:
                row.update(body_status="failed", body_due_at=retry)
            continue
        fetched += 1
        if i % 100 == 0:
            logger.info("State programs: {:,}/{:,} bodies fetched", i, len(queue))

    attempts = fetched + failed
    if failed >= _MIN_FAILURES_TO_ABORT and failed > attempts * MAX_FETCH_FAILURE_RATE:
        raise RuntimeError(
            f"State programs: {failed:,} of {attempts:,} body fetches failed "
            f"(> {MAX_FETCH_FAILURE_RATE:.0%}) — refusing to write the table"
        )
    for row in rows:
        _merge_results(row)
    return fetched, failed


def write_table(rows: list[dict], out_file: Path) -> None:
    rows = sorted(rows, key=lambda r: r["publication_date"] or "", reverse=True)
    rows.sort(key=lambda r: r["jurisdiction"])  # stable: by state, newest first
    table = pa.Table.from_pylist([{c: r[c] for c in COLUMNS} for r in rows], schema=SCHEMA)
    # Small row groups so `WHERE jurisdiction = ?` prunes.
    candidate = out_file.with_suffix(".parquet.tmp")
    try:
        pq.write_table(table, candidate, compression="zstd", row_group_size=10_000)
        candidate.replace(out_file)
    finally:
        candidate.unlink(missing_ok=True)


def build_state_program_approvals(output_dir: Path, *, fetch: Fetch | None = None) -> Path:
    """Build ``state_program_approvals.parquet`` from ``federal_register.parquet``."""
    fr_file = output_dir / "federal_register.parquet"
    if not fr_file.exists():
        raise FileNotFoundError(f"federal_register.parquet not found in {output_dir}")

    rows = select_rows(fr_file)
    logger.info(
        "State programs: {:,} rows across {:,} documents",
        len(rows),
        len({(r["document_number"], r["publication_date"]) for r in rows}),
    )

    prior_file = output_dir / "_state_program_approvals_prior.parquet"
    out_file = output_dir / OUTPUT
    prior: dict[Key, Prior] = {}
    if prior_file.exists() or r2.download(OUTPUT, prior_file):
        prior = load_prior_citations(prior_file)
    elif out_file.exists():
        prior = load_prior_citations(out_file)
    else:
        logger.info("State programs: no prior table — parsing every supported body")

    if fetch is None:
        with make_client() as client:
            fetched, failed = attach_citations(rows, prior, lambda url: fetch_body_html(client, url))
    else:
        fetched, failed = attach_citations(rows, prior, fetch)
    logger.info("State programs: fetched {:,} bodies, {:,} failed (retried next run)", fetched, failed)

    write_table(rows, out_file)
    prior_file.unlink(missing_ok=True)
    logger.info("State program approvals: {:,} rows", len(rows))
    return out_file
