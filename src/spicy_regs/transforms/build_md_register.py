"""Transform: build ``state_md_notices`` from the Maryland Register.

One row per rulemaking notice: proposed, final, emergency or withdrawn. The
shared columns are described in :mod:`spicy_regs.transforms.state_notices`, and
the site, with what is left out of a row and why, in
:mod:`spicy_regs.sources.md_register`.

Maryland's Register does print a docket number that follows a rule, so a
proposal joins to its outcome on ``docket_number``.

The State keeps only the latest 15 issues online. Rows from older issues come
from the prior table and are never dropped.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.sources.md_register import MdRegisterReader
from spicy_regs.transforms.state_notices import NoticesBuild, merge_notices, notice_schema, prior_notices

JURISDICTION = "MD"
OUTPUT = "state_md_notices.parquet"

SCHEMA = notice_schema(
    ("docket_number", pa.string()),  # stays with a rule from proposal to adoption, e.g. 26-241
    ("docket_suffix", pa.string()),  # which notice this is: P, R, F, E or W, with extras such as P-I
    ("subtitle", pa.string()),  # the COMAR subtitle, usually a board or office
    ("comar_chapters_json", pa.string()),
    ("action", pa.string()),  # the sentence saying what the agency did or proposes
    ("purpose", pa.string()),  # start of the statement of purpose
    ("comment_end_date_printed", pa.string()),  # as the notice has it, before any correction
    ("hearing", pa.string()),
    ("effective_date", pa.string()),
    ("emergency_start_date", pa.string()),
    ("prior_issues_json", pa.string()),  # earlier issues the notice cites, e.g. 53:22
)


def _shape(doc: dict, fetched_at: str) -> dict:
    row = {name: doc.get(name) for name in SCHEMA.names}
    row["jurisdiction"] = JURISDICTION
    # Written as in state_program_approvals.state_citations_json, which goes one
    # level deeper ("COMAR 26.11.08.01"), so the two join on a prefix match.
    row["comar_chapters_json"] = json.dumps([f"COMAR {c}" for c in doc["comar_chapters"]])
    row["prior_issues_json"] = json.dumps(doc["prior_issues"])
    row["fetched_at"] = fetched_at
    return row


def _stored_issues(prior: Path | None) -> set[tuple[int, int]]:
    """The ``(volume, issue)`` pairs in the prior table."""
    if prior is None:
        return set()
    rows = pq.read_table(prior, columns=["register_volume", "register_issue"]).to_pylist()
    return {(r["register_volume"], r["register_issue"]) for r in rows}


def build_md_register(output_dir: Path, *, reader: MdRegisterReader | None = None) -> NoticesBuild:
    """Read the new and recent Register issues and merge them into ``state_md_notices``."""
    output_dir.mkdir(parents=True, exist_ok=True)
    prior = prior_notices(output_dir, OUTPUT)
    if reader is None:
        reader = MdRegisterReader(known=_stored_issues(prior))

    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = [_shape(doc, fetched_at) for doc in reader.iter_records()]
    problems = "; ".join(reader.errors)
    if not rows and prior is None:
        # Never publish an empty first table.
        raise RuntimeError(f"Maryland Register: no notices read: {problems}")

    table = merge_notices(output_dir, OUTPUT, SCHEMA, rows, prior)
    logger.info("Maryland Register: wrote {} ({} notices read)", OUTPUT, len(rows))
    return NoticesBuild(table=table, new_rows=len(rows), error=problems or None)
