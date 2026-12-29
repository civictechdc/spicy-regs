"""Agencies outside regulations.gov in the feed summary and the docket search index."""

import gzip
import json

import polars as pl
import pytest

from spicy_regs.pipelines.rollups.docket_search import DocketSearchRollup
from spicy_regs.pipelines.rollups.feed_summary import FeedSummaryRollup
from spicy_regs.transforms import build_feed_summary, build_search_index
from spicy_regs.transforms.own_docket_agencies import (
    ABSTRACT_MAX_CHARS,
    OWN_DOCKET_COMMENT_TABLES,
    OWN_DOCKET_TABLES,
)

S = pl.String

TABLES = {
    "dockets": pl.DataFrame(
        {
            "docket_id": ["EPA-2024-0001"],
            "agency_code": ["EPA"],
            "title": ["Air rule"],
            "docket_type": ["Rulemaking"],
            "modify_date": ["2024-06-01T00:00:00Z"],
            "abstract": pl.Series([None], dtype=S),
        }
    ),
    "sec_rulemakings": pl.DataFrame(
        {
            "rulemaking_id": ["S7-2026-20", "IA-7041"],
            "title": ["Trade-Through Rule", "Adviser interpretation"],
            "overview": ["word " * 1000, None],
            "status": ["Final Rule", "Interpretive Release"],
            "issue_date": ["2026-12-18", "2026-12-01"],
            "actions_json": ['[{"issue_date": "2026-12-18"}, {"issue_date": "2026-06-11"}]', "[]"],
            "fr_document_numbers_json": ['["2026-12163"]', "[]"],
            "comment_count": [9, 0],
        }
    ),
    "sec_comments": pl.DataFrame(
        {
            "rulemaking_id": ["S7-2026-20"] * 3,
            "letter_type": ["Public Comment", "Form Letter", "Meeting with SEC Officials"],
        }
    ),
    "federal_register": pl.DataFrame(
        {
            "document_number": ["2026-12163", "2026-25986"],
            "publication_date": ["2026-06-17", "2026-12-22"],
            "comments_close_on": ["2026-08-17", "2027-02-22"],
        }
    ),
    "fdic_rulemakings": pl.DataFrame(
        {
            "publication_id": ["2026-26379"],
            "title": ["Collection renewal"],
            "summary": ["Summary"],
            "document_type": ["Information Collection Notice"],
            "publication_date": ["2026-12-28"],
            "comment_end_date": ["2027-01-10"],
            "extended_comment_end_date": ["2027-02-03"],
        }
    ),
    "fdic_comments": pl.DataFrame({"publication_id": ["2026-26379"], "comment_type": ["Meeting Memo"]}),
    "frb_proposals": pl.DataFrame(
        {
            "proposal_id": ["FR-2026-0051-01", "FR-0000-0136-01"],
            "title": ["Thresholds", "Older"],
            "proposal_type": ["Rulemaking Proposal", "Other Proposal"],
            "abstract": ["A", "B"],
            "closing_date": ["2027-02-22", "2024-10-21"],
            "first_comment_date": [None, "2024-08-20"],
            "comment_count": [3, 1],
            "fr_document_numbers_json": ['["2026-25986"]', "[]"],
        }
    ),
    "fcc_proceedings": pl.DataFrame(
        {
            "name": ["26-351", "MB 09-68", "INBOX-1.41"],
            "description": ["Transfer of control", "", "MISCELLANEOUS"],
            "rulemaking_or_docket": ["R", "D", "D"],
            "date_created": ["2026-12-23T20:13:48.000Z", "2009-05-22T11:36:26.000-04:00", "2016-03-24T16:49:16.000Z"],
            "comment_end_date": pl.Series([None] * 3, dtype=S),
            "reply_comment_end_date": pl.Series([None] * 3, dtype=S),
        }
    ),
    "fcc_filings": pl.DataFrame(
        {
            "id_submission": ["1", "2", "3"],
            "proceeding_names_json": ['["26-351", "MB 09-68"]', '["26-351"]', '["26-351"]'],
            "submission_type": ["COMMENT", "REPLY TO COMMENTS", "NOTICE OF EXPARTE"],
        }
    ),
    "pcaob_rulemakings": pl.DataFrame(
        {
            "docket_id": ["docket-059"],
            "title": ["Inspections"],
            "first_release_date": ["2026-01-05"],
            "latest_release_date": ["2026-11-19"],
        }
    ),
    "pcaob_comments": pl.DataFrame(
        {"docket_id": ["docket-059"] * 2, "comment_round": ["Proposed Rule", "Public Meeting Statements"]}
    ),
    "fec_rulemakings": pl.DataFrame(
        {
            "rm_no": ["2024-06", "1999-01"],
            "rm_number": ["REG 2024-06", "REG 1999-01"],
            "rm_name": ["Redaction", "Undated"],
            "description": ["REG 2024-06 Redaction", "A description"],
            "last_updated": ["2025-03-18T16:23:52", "2018-01-19T00:00:00"],
            "fr_publication_dates_json": ['["2025-02-18", "2024-12-19"]', "[]"],
            "vote_dates_json": ["[]", "[]"],
            "comment_close_date": ["2025-02-18T23:59:59", None],
            "calculated_comment_close_date": pl.Series([None, None], dtype=S),
            "comment_count": [7, 0],
        }
    ),
    "crb_proceedings": pl.DataFrame(
        {
            "docket_number": ["16-CRB-0009-CD/SD (2014-17)"],
            "caption": ["Distribution of funds"],
            "proceeding_type": ["Distribution"],
            "first_filing_date": pl.Series([None], dtype=S),
            "latest_filing_date": pl.Series([None], dtype=S),
            "comment_count": [0],
        }
    ),
}


@pytest.fixture
def tables(tmp_output):
    for name, frame in TABLES.items():
        frame.write_parquet(tmp_output / f"{name}.parquet")
    return tmp_output


@pytest.fixture
def feed(tables):
    return {row["docket_id"]: row for row in pl.read_parquet(build_feed_summary(tables)).to_dicts()}


def test_every_agency_is_in_the_feed(feed):
    assert set(feed) == {
        "EPA-2024-0001",
        "SEC-S7-2026-20",
        "SEC-IA-7041",
        "FDIC-2026-26379",
        "FRS-FR-2026-0051-01",
        "FRS-FR-0000-0136-01",
        "FCC-26-351",
        "FCC-MB 09-68",  # INBOX-1.41 is an intake category, not a docket
        "PCAOB-DOCKET-059",
        "FEC-2024-06",
        "FEC-1999-01",
        "CRB-16-CRB-0009-CD-SD (2014-17)",  # "/" would split the page URL
    }


def test_ids_start_with_the_agency_code(feed):
    # The frontend and the comment queries take the agency from the id's prefix.
    assert all(docket_id.split("-")[0] == row["agency_code"] for docket_id, row in feed.items())


def test_only_public_comments_are_counted(feed):
    counts = {docket_id: row["comment_count"] for docket_id, row in feed.items()}
    assert counts["SEC-S7-2026-20"] == 2
    assert counts["FDIC-2026-26379"] == 0
    assert counts["FCC-26-351"] == 2
    assert counts["FCC-MB 09-68"] == 1
    assert counts["PCAOB-DOCKET-059"] == 1
    assert counts["FEC-2024-06"] == 7


def test_dates_match_the_regulations_gov_format(feed):
    sec = feed["SEC-S7-2026-20"]
    assert sec["modify_date"] == "2026-12-18T05:00:00Z"
    assert sec["date_created"] == "2026-06-11T05:00:00Z"
    assert sec["comment_end_date"] == "2026-08-18T04:59:59Z"  # from the Federal Register
    assert feed["FDIC-2026-26379"]["comment_end_date"] == "2027-02-04T04:59:59Z"  # the extension wins
    assert feed["FRS-FR-2026-0051-01"]["modify_date"] == "2026-12-22T05:00:00Z"
    assert feed["FRS-FR-0000-0136-01"]["modify_date"] == "2024-08-20T05:00:00Z"
    assert feed["FCC-MB 09-68"]["modify_date"] == "2009-05-22T15:36:26Z"
    assert feed["FEC-2024-06"]["modify_date"] == "2025-02-18T05:00:00Z"  # not last_updated
    assert feed["FEC-1999-01"]["modify_date"] == "2018-01-19T05:00:00Z"
    assert feed["CRB-16-CRB-0009-CD-SD (2014-17)"]["modify_date"] is None


def test_types_titles_and_abstracts(feed):
    assert feed["SEC-S7-2026-20"]["docket_type"] == "Rulemaking"
    assert feed["SEC-IA-7041"]["docket_type"] == "Nonrulemaking"
    assert feed["FCC-26-351"]["docket_type"] == "Rulemaking"
    assert feed["FCC-MB 09-68"]["title"] == "FCC proceeding MB 09-68"
    assert len(feed["SEC-S7-2026-20"]["abstract"]) <= ABSTRACT_MAX_CHARS + 1
    assert feed["SEC-S7-2026-20"]["abstract"].endswith("word…")
    assert feed["FEC-2024-06"]["abstract"] is None  # it only repeats the title


def test_undated_rows_sort_last(tables):
    dates = pl.read_parquet(build_feed_summary(tables))["modify_date"].to_list()
    assert dates[-1] is None
    assert dates[:-1] == sorted(dates[:-1], reverse=True)


def test_search_index_covers_the_same_dockets(tables, feed):
    with gzip.open(build_search_index(tables)) as f:
        payload = json.load(f)
    assert {doc["id"] for doc in payload["docs"]} == set(feed)
    assert payload["count"] == len(feed)


def test_partial_sources_fail_loudly(tables):
    (tables / "sec_rulemakings.parquet").unlink()
    with pytest.raises(FileNotFoundError, match="sec_rulemakings"):
        build_feed_summary(tables)


def test_rollups_prime_the_tables_they_read():
    assert set(OWN_DOCKET_TABLES + OWN_DOCKET_COMMENT_TABLES) <= set(FeedSummaryRollup.inputs)
    assert set(OWN_DOCKET_TABLES) <= set(DocketSearchRollup.inputs)
    assert "federal_register.parquet" in FeedSummaryRollup.inputs
    assert "federal_register.parquet" in DocketSearchRollup.inputs
