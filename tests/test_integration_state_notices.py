"""Live checks on the published ``state_<xx>_notices`` tables.

A register can change its wording or pages without breaking the job: the rows
keep coming with their dates or agencies missing. These tests read the published
files and fail when too many are.
"""

from __future__ import annotations

import duckdb
import pytest
from loguru import logger

from spicy_regs.data_dictionary import DERIVED_SCHEMAS
from spicy_regs.mcp_server import DEFAULT_R2_BASE_URL


@pytest.mark.integration
@pytest.mark.parametrize(("table", "jurisdiction"), [("state_dc_notices", "DC"), ("state_md_notices", "MD")])
def test_published_notices_are_complete(table, jurisdiction):
    con = duckdb.connect()
    con.execute(f"CREATE TABLE notices AS SELECT * FROM read_parquet('{DEFAULT_R2_BASE_URL}/{table}.parquet')")

    schema = [(name, kind) for name, kind, *_ in con.execute("DESCRIBE notices").fetchall()]
    assert schema == DERIVED_SCHEMAS[table]

    row = con.execute(
        """
        SELECT count(*), count(DISTINCT notice_id), count(*) FILTER (jurisdiction <> $1), min(register_date),
               max(register_date), count(agency), count(*) FILTER (notice_type LIKE '%proposed'),
               count(comment_end_date) FILTER (notice_type LIKE '%proposed'), count(comment_end_date_flag)
        FROM notices
        """,
        [jurisdiction],
    ).fetchone()
    assert row is not None
    rows, ids, elsewhere, first, last, agencies, proposals, deadlines, flagged = row
    logger.info(
        "{}: {} notices, {} to {}; {} of {} proposals have a deadline; {} flagged",
        table,
        rows,
        first,
        last,
        deadlines,
        proposals,
        flagged,
    )
    for sample in con.execute(
        "SELECT notice_id, notice_type, register_date, comment_end_date, comment_end_date_flag, title "
        "FROM notices ORDER BY register_date DESC, notice_id DESC LIMIT 40"
    ).fetchall():
        logger.info("  {}", sample)

    assert rows == ids and not elsewhere
    assert agencies >= 0.95 * rows
    assert deadlines >= 0.8 * proposals > 0
