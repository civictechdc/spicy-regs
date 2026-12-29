"""Docket rows for agencies that run their own dockets outside regulations.gov.

The SEC, FDIC, Federal Reserve (FRS), FCC, PCAOB, FEC, and Copyright Royalty Board
(CRB) are ingested into their own tables, so ``dockets.parquet`` has no rows for them.
This module maps those tables onto the ``feed_summary`` columns so the feed and the
docket search can carry every agency.

``docket_id`` is ``<agency_code>-<native id>``, uppercased, with ``/`` replaced by
``-`` so it fits in one URL path segment (``SEC-S7-2026-20``, ``FCC-26-351``). The
prefix is needed: native ids such as ``2024-10`` are only unique within one agency.
The frontend turns an id back into a source row with the same rule, so changing it
here breaks the docket pages (``src/lib/ownDocketAgencies.ts`` in spicy-regs-ui).
"""

from pathlib import Path

import duckdb

#: One row per docket. Required by both rollups that include these agencies.
OWN_DOCKET_TABLES: tuple[str, ...] = (
    "sec_rulemakings.parquet",
    "fdic_rulemakings.parquet",
    "frb_proposals.parquet",
    "fcc_proceedings.parquet",
    "pcaob_rulemakings.parquet",
    "fec_rulemakings.parquet",
    "crb_proceedings.parquet",
)

#: Comment tables whose rows also include meeting memos and the like, so public
#: comments are counted here rather than taken from the parent's ``comment_count``.
OWN_DOCKET_COMMENT_TABLES: tuple[str, ...] = (
    "sec_comments.parquet",
    "fdic_comments.parquet",
    "fcc_filings.parquet",
    "pcaob_comments.parquet",
)

#: Longest abstract carried into the feed. SEC overviews are whole releases (up to
#: ~700K characters); regulations.gov abstracts top out near 4K.
ABSTRACT_MAX_CHARS = 1000


def _docket_id(agency: str, native: str) -> str:
    return f"'{agency}-' || upper(replace({native}, '/', '-'))"


def _day(expr: str) -> str:
    """A calendar date as regulations.gov writes it: midnight Eastern, in UTC."""
    return f"strftime(TRY_CAST({expr} AS DATE), '%Y-%m-%dT05:00:00Z')"


def _deadline(expr: str) -> str:
    """A comment deadline as regulations.gov writes it: 11:59 pm Eastern, in UTC."""
    return f"strftime(TRY_CAST({expr} AS DATE) + INTERVAL 1 DAY, '%Y-%m-%dT04:59:59Z')"


def _docket_type(column: str, rulemaking_values: tuple[str, ...]) -> str:
    values = ", ".join(f"'{v}'" for v in rulemaking_values)
    return f"CASE WHEN {column} IN ({values}) THEN 'Rulemaking' ELSE 'Nonrulemaking' END"


def _json_dates(column: str) -> str:
    return f"from_json({column}, '[\"VARCHAR\"]')"


def create_own_docket_view(con: duckdb.DuckDBPyConnection, output_dir: Path, view: str = "own_dockets") -> bool:
    """Create ``view`` with the ``feed_summary`` columns for the own-docket agencies.

    Returns ``False`` without creating anything when none of the source tables are
    present (a local build from regulations.gov data alone). A partial set raises:
    silently dropping one agency would look like a successful build.

    Comment counts are 0 for agencies whose comment table is absent, and Federal
    Register dates are left out when ``federal_register.parquet`` is absent.
    """
    missing = [name for name in OWN_DOCKET_TABLES if not (output_dir / name).exists()]
    if len(missing) == len(OWN_DOCKET_TABLES):
        return False
    if missing:
        raise FileNotFoundError(f"own-docket tables missing from {output_dir}: {', '.join(missing)}")

    def src(name: str) -> str:
        return f"read_parquet('{output_dir / f'{name}.parquet'}')"

    def counts(name: str, key: str, where: str) -> str:
        """(key, n) of public comments per docket; empty when the table is absent."""
        if not (output_dir / f"{name}.parquet").exists():
            return "(SELECT NULL::VARCHAR AS key, 0::BIGINT AS n WHERE false)"
        return f"(SELECT {key} AS key, COUNT(*) AS n FROM {src(name)} WHERE {where} GROUP BY 1)"

    def federal_register(name: str, key: str) -> str:
        """(key, first_published, comments_close) from a docket's Federal Register documents."""
        if not (output_dir / "federal_register.parquet").exists():
            return (
                "(SELECT NULL::VARCHAR AS key, NULL::VARCHAR AS first_published, "
                "NULL::VARCHAR AS comments_close WHERE false)"
            )
        return f"""(
            SELECT d.key, MIN(f.publication_date) AS first_published, MAX(f.comments_close_on) AS comments_close
            FROM (
                SELECT {key} AS key, unnest(from_json(fr_document_numbers_json, '["VARCHAR"]')) AS number
                FROM {src(name)}
            ) d
            JOIN {src("federal_register")} f ON f.document_number = d.number
            GROUP BY 1
        )"""

    # SEC: issue_date is the latest action's. last_updated is not used because site
    # migrations rewrote it in bulk (164 rulemakings share 2023-04-07).
    sec = f"""
        SELECT {_docket_id("SEC", "r.rulemaking_id")} AS docket_id, 'SEC' AS agency_code, r.title,
            {_docket_type("r.status", ("Proposed Rule", "Final Rule", "Interim Final Rule", "Concept Release"))}
                AS docket_type,
            {_day("r.issue_date")} AS modify_date,
            r.overview AS abstract,
            COALESCE(c.n, 0) AS comment_count,
            {_deadline("fr.comments_close")} AS comment_end_date,
            {
        _day('''list_min(list_concat([r.issue_date],
                from_json(json_extract(r.actions_json, '$[*].issue_date')::VARCHAR, '["VARCHAR"]')))''')
    }
                AS date_created
        FROM {src("sec_rulemakings")} r
        LEFT JOIN {counts("sec_comments", "rulemaking_id", "letter_type IN ('Public Comment', 'Form Letter')")} c
            ON c.key = r.rulemaking_id
        LEFT JOIN {federal_register("sec_rulemakings", "rulemaking_id")} fr ON fr.key = r.rulemaking_id
    """

    fdic_rules = ("Proposed Rule", "Final Rule", "Interim Final Rule", "Advance Notice of Proposed Rulemaking")
    fdic = f"""
        SELECT {_docket_id("FDIC", "r.publication_id")}, 'FDIC', r.title,
            {_docket_type("r.document_type", fdic_rules)},
            {_day("r.publication_date")},
            r.summary,
            COALESCE(c.n, 0),
            {_deadline("COALESCE(r.extended_comment_end_date, r.comment_end_date)")},
            {_day("r.publication_date")}
        FROM {src("fdic_rulemakings")} r
        LEFT JOIN {counts("fdic_comments", "publication_id", "comment_type IN ('Public Comment', 'Form Letter')")} c
            ON c.key = r.publication_id
    """

    # FRB: proposals carry no publication date of their own. Without a Federal
    # Register document, the first comment or the closing date is the nearest one.
    frb_date = _day("COALESCE(fr.first_published, r.first_comment_date, r.closing_date)")
    frb = f"""
        SELECT {_docket_id("FRS", "r.proposal_id")}, 'FRS', r.title,
            {_docket_type("r.proposal_type", ("Rulemaking Proposal",))},
            {frb_date},
            r.abstract,
            COALESCE(r.comment_count, 0),
            {_deadline("r.closing_date")},
            {frb_date}
        FROM {src("frb_proposals")} r
        LEFT JOIN {federal_register("frb_proposals", "proposal_id")} fr ON fr.key = r.proposal_id
    """

    # FCC: INBOX-* rows are intake categories ("Petition for Waiver"), not dockets.
    # A filing can name several proceedings and counts toward each.
    fcc_comments = "(SELECT NULL::VARCHAR AS key, 0::BIGINT AS n WHERE false)"
    if (output_dir / "fcc_filings.parquet").exists():
        fcc_comments = f"""(
            SELECT key, COUNT(*) AS n
            FROM (
                SELECT DISTINCT id_submission, unnest(from_json(proceeding_names_json, '["VARCHAR"]')) AS key
                FROM {src("fcc_filings")}
                WHERE submission_type IN ('COMMENT', 'REPLY TO COMMENTS')
            )
            GROUP BY 1
        )"""
    fcc_created = "strftime(TRY_CAST(r.date_created AS TIMESTAMPTZ) AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ')"
    fcc = f"""
        SELECT {_docket_id("FCC", "r.name")}, 'FCC',
            COALESCE(NULLIF(TRIM(r.description), ''), 'FCC proceeding ' || r.name),
            {_docket_type("r.rulemaking_or_docket", ("R",))},
            {fcc_created},
            NULL,
            COALESCE(c.n, 0),
            {_deadline("GREATEST(r.comment_end_date, r.reply_comment_end_date)")},
            {fcc_created}
        FROM {src("fcc_proceedings")} r
        LEFT JOIN {fcc_comments} c ON c.key = r.name
        WHERE r.name NOT LIKE 'INBOX-%'
    """

    pcaob = f"""
        SELECT {_docket_id("PCAOB", "r.docket_id")}, 'PCAOB', r.title, 'Rulemaking',
            {_day("r.latest_release_date")}, NULL, COALESCE(c.n, 0), NULL, {_day("r.first_release_date")}
        FROM {src("pcaob_rulemakings")} r
        LEFT JOIN {
        counts("pcaob_comments", "docket_id", "comment_round IS DISTINCT FROM 'Public Meeting Statements'")
    } c ON c.key = r.docket_id
    """

    # FEC: last_updated was rewritten in bulk (83 rulemakings share 2018-01-19), so
    # it is only the fallback when there is no Federal Register or vote date.
    fec_dates = f"list_concat({_json_dates('r.fr_publication_dates_json')}, {_json_dates('r.vote_dates_json')})"
    fec = f"""
        SELECT {_docket_id("FEC", "r.rm_no")}, 'FEC', r.rm_name, 'Rulemaking',
            {_day(f"COALESCE(list_max({fec_dates}), r.last_updated)")},
            NULLIF(r.description, r.rm_number || ' ' || r.rm_name),
            COALESCE(r.comment_count, 0),
            {_deadline("COALESCE(r.comment_close_date, r.calculated_comment_close_date)")},
            {_day(f"COALESCE(list_min({fec_dates}), r.last_updated)")}
        FROM {src("fec_rulemakings")} r
    """

    crb = f"""
        SELECT {_docket_id("CRB", "r.docket_number")}, 'CRB', r.caption,
            {_docket_type("r.proceeding_type", ("Rulemaking",))},
            {_day("r.latest_filing_date")}, NULL, COALESCE(r.comment_count, 0), NULL, {_day("r.first_filing_date")}
        FROM {src("crb_proceedings")} r
    """

    rows = "\nUNION ALL\n".join((sec, fdic, frb, fcc, pcaob, fec, crb))
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW {view} AS
        SELECT * REPLACE (
            CASE
                WHEN length(abstract) > {ABSTRACT_MAX_CHARS}
                THEN regexp_replace(left(abstract, {ABSTRACT_MAX_CHARS}), '\\s+\\S*$', '') || '…'
                ELSE abstract
            END AS abstract,
            CAST(comment_count AS BIGINT) AS comment_count
        )
        FROM ({rows})
    """)
    return True
