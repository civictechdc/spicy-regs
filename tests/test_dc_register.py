"""Hermetic tests for the DC Register ingest (no network).

The parsers run against trimmed copies of real pages in
``tests/fixtures/dc_register/`` (site chrome removed, long lists cut).
"""

from __future__ import annotations

import importlib
import json
from datetime import date, timedelta
from pathlib import Path

import httpx
import pyarrow.parquet as pq
import pytest

from spicy_regs.sources import dc_register as dc
from spicy_regs.sources.dc_register import (
    DcRegisterReader,
    StoredNotice,
    parse_category,
    parse_issue,
    parse_notice,
)
from spicy_regs.sources.state_register import (
    RegisterBlocked,
    RegisterClient,
    RegisterParseError,
    RegisterUnavailable,
)
from spicy_regs.transforms.build_dc_register import OUTPUT, SCHEMA, build_dc_register, notice_type
from tests.test_state_notices import docx

# The transforms package re-exports the build function under the module's name.
notices = importlib.import_module("spicy_regs.transforms.state_notices")

FIXTURES = Path(__file__).parent / "fixtures" / "dc_register"


def fixture(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


# --------------------------------------------------------------------------- #
# Parsers
# --------------------------------------------------------------------------- #


def issue_page(vol: int, number: int, issued: str, categories: dict[int, str] | None = None) -> str:
    links = "".join(
        f'<a id="MainContent_dlAgencyCats_lnkBtnCat_{i}" href="IssueCategoryList.aspx?CategoryID={c}&amp;IssueID=1">{n}</a>'
        for i, (c, n) in enumerate((categories or {}).items())
    )
    return (
        f'<span id="MainContent_lblVol"> Vol.{vol} - No.{number}</span>'
        f'<span id="MainContent_lblIssueDate">{issued}</span>{links}'
    )


def test_parse_issue():
    issue = parse_issue(fixture("issue_1223.html"), 1223)
    assert (issue.volume, issue.issue, issue.register_date) == (73, 52, "2026-12-25")
    assert (14, "Proposed Rulemaking") in issue.categories
    assert (4, "D.C. Acts") in issue.categories
    assert len(issue.categories) == 6


def test_parse_issue_placeholder_and_wrong_page():
    placeholder = parse_issue(issue_page(99, 99, "January 01, 1900"), 1224)
    assert placeholder.register_date is None and placeholder.categories == []
    with pytest.raises(RegisterParseError):
        parse_issue("<html>Something else</html>", 1224)
    with pytest.raises(RegisterParseError, match="category links"):
        parse_issue(issue_page(73, 52, "December 25, 2026") + '<a id="x_lnkBtnCat_0">Final</a>', 1223)


def test_parse_category():
    rows = parse_category(fixture("category_14_issue_1223.html"), "test")
    assert [r.notice_id for r in rows] == ["N147662", "N147663", "N147664", "N147667"]
    assert rows[0].section_number == "14-6201"
    assert rows[0].title.startswith("Housing Authority, DC - Notice of Second Proposed Rulemaking")
    assert rows[0].document_url == (
        "https://dcregs.dc.gov/Common/DCR/Issues/IssueCategoryList.aspx"
        "?DownloadFile=%7BA33BDD5B-3E17-42E7-AFE6-2F82AA98AF73%7D"
    )
    with pytest.raises(RegisterParseError, match="no notices"):
        parse_category("<html></html>", "test")


def test_parse_notice():
    notice = parse_notice(fixture("notice_N147498.html"), "N147498")
    assert notice.agency == "Buildings, Department of"
    assert notice.titles == ["12 - CONSTRUCTION CODES SUPPLEMENT OF 2027"]
    assert notice.chapters[0] == "2027-12-A1 - ADMINISTRATION AND ENFORCEMENT"
    with pytest.raises(RegisterParseError):
        parse_notice(fixture("notice_N147498.html"), "N1")


@pytest.mark.parametrize(
    ("category", "expected"),
    [
        ("Proposed Rulemaking", "proposed"),
        ("Final Rulemaking", "final"),
        ("Emergency Rulemaking", "emergency"),
        ("Emergency and Proposed Rulemaking", "emergency_and_proposed"),
        ("Rulemaking Errata", "other"),
    ],
)
def test_notice_type(category, expected):
    assert notice_type(category) == expected


# --------------------------------------------------------------------------- #
# Reading
# --------------------------------------------------------------------------- #

COMMENT_TEXT = "Comments must be received no later than thirty (30) days after publication of this notice."
EMERGENCY_TEXT = "The emergency rules will remain in effect for 120 days, until January 30, 2027. " + COMMENT_TEXT


class FakeSite(RegisterClient):
    """Issues 1211 (Oct 2) and 1213 (Oct 9), a placeholder between them, and 1214 set up for later."""

    def __init__(self) -> None:
        super().__init__(client=httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(500))))
        self.urls: list[str] = []
        self.issues = {
            1211: issue_page(73, 40, "October 02, 2026", {14: "Proposed Rulemaking", 8: "Mayor's Orders"}),
            1212: issue_page(99, 99, "January 01, 1900"),
            1213: issue_page(73, 41, "October 09, 2026", {28: "Emergency and Proposed Rulemaking"}),
            1214: issue_page(73, 42, "October 16, 2026"),
        }
        self.lists = {1211: ["N1", "N2"], 1213: ["N3"]}
        self.documents = {"N1": docx(COMMENT_TEXT), "N2": b"\xd0\xcf an old .doc", "N3": docx(EMERGENCY_TEXT)}
        self.broken: dict[str, Exception] = {}

    def get(self, url: str) -> httpx.Response:
        self.urls.append(url)
        query = dict(httpx.URL(url).params)
        for key, exc in self.broken.items():
            if key in query.values():
                raise exc
        if "issueID" in query:
            return httpx.Response(200, text=self.issues[int(query["issueID"])])
        if "NoticeId" in query:
            page = fixture("notice_N147498.html").replace("N147498", query["NoticeId"])
            return httpx.Response(200, text=page)
        if "DownloadFile" in query:
            return httpx.Response(200, content=self.documents[query["DownloadFile"].strip("{}")])
        prefix = "MainContent_rpt_RuleMakingList_"
        rows = "".join(
            f'<a id="{prefix}lnkNotice_{i}">{n}</a><a id="{prefix}lnkRule_{i}">1-100</a>'
            f'<span id="{prefix}lblSubject_{i}">Rule {n}</span>'
            f'<a id="{prefix}lnkFile_{i}" href="IssueCategoryList.aspx?DownloadFile={{{n}}}">View Text</a>'
            for i, n in enumerate(self.lists[int(query["IssueID"])])
        )
        return httpx.Response(200, text=rows)


def _reader(site: FakeSite, **kwargs) -> DcRegisterReader:
    return DcRegisterReader(client=site, today=date(2026, 10, 10), **kwargs)


def _url(notice_id: str) -> str:
    return f"{dc.BASE_URL}DCR/Issues/IssueCategoryList.aspx?DownloadFile=%7B{notice_id}%7D"


def test_first_run_reads_rulemaking_categories_up_to_the_first_unpublished_issue():
    site = FakeSite()
    reader = _reader(site)
    docs = list(reader.iter_records())
    assert reader.error is None and reader.failures == []
    assert [d["notice_id"] for d in docs] == ["N1", "N2", "N3"]
    assert reader.issues_read == 2
    assert not any("CategoryID=8" in u for u in site.urls)  # Mayor's orders are left alone
    assert "issueID=1214" in site.urls[-1]


def test_later_runs_fetch_only_new_or_changed_notices():
    site = FakeSite()
    known = {
        "N1": StoredNotice("Rule N1", _url("N1"), True),
        "N2": StoredNotice("Rule N2", _url("N2"), False),  # its document could not be read last time
        "N3": StoredNotice("Rule N3, before a correction", _url("N3"), True),
    }
    docs = list(_reader(site, known=known, newest_issue_id=1213).iter_records())
    assert [d["notice_id"] for d in docs] == ["N2", "N3"]
    assert "issueID=1211" in site.urls[0]


def test_an_older_issue_is_reopened_only_for_a_document_not_read_before():
    site = FakeSite()
    known = {"N1": StoredNotice("Rule N1", _url("N1"), True), "N2": StoredNotice("Rule N2", _url("N2"), False)}
    kwargs = {"known": known, "newest_issue_id": 1215}  # so the usual re-read starts at 1213
    assert [d["notice_id"] for d in _reader(site, **kwargs).iter_records()] == ["N3"]
    assert not any("1211" in u for u in site.urls)

    docs = list(_reader(FakeSite(), retry_issue_ids={1211, 1213}, **kwargs).iter_records())
    assert [d["notice_id"] for d in docs] == ["N3", "N2"]


def test_a_block_stops_the_read_and_keeps_what_was_read():
    site = FakeSite()
    site.broken["1213"] = RegisterBlocked("refused")
    reader = _reader(site)
    assert [d["notice_id"] for d in reader.iter_records()] == ["N1", "N2"]
    assert reader.error == "refused"


def test_one_bad_notice_is_skipped_and_several_in_a_row_stop_the_read():
    site = FakeSite()
    site.broken["N1"] = RegisterUnavailable("HTTP 500")
    reader = _reader(site)
    assert [d["notice_id"] for d in reader.iter_records()] == ["N2", "N3"]
    assert reader.failures == ["N1"] and reader.error is None

    site = FakeSite()
    site.lists[1211] = ["N1", "N2", "N4", "N5"]
    site.broken = {n: RegisterUnavailable("HTTP 500") for n in site.lists[1211]}
    reader = _reader(site)
    assert list(reader.iter_records()) == []
    assert reader.error and "3 notices in a row" in reader.error


# --------------------------------------------------------------------------- #
# Table
# --------------------------------------------------------------------------- #


@pytest.fixture
def no_r2(monkeypatch):
    monkeypatch.setattr(notices.r2, "download", lambda *_a, **_k: False)


def test_build(tmp_path, no_r2):
    result = build_dc_register(tmp_path, reader=_reader(FakeSite()))
    assert result.error is None and result.new_rows == 3
    assert pq.read_schema(result.table).names == SCHEMA.names
    rows = {r["notice_id"]: r for r in pq.read_table(result.table).to_pylist()}

    assert rows["N1"]["jurisdiction"] == "DC"
    assert rows["N1"]["notice_type"] == "proposed"
    assert (rows["N1"]["comment_end_date"], rows["N1"]["comment_days"]) == ("2026-11-01", 30)
    assert rows["N1"]["comment_deadline_text"] == "no later than thirty (30) days after publication"
    assert (rows["N1"]["register_volume"], rows["N1"]["register_issue"]) == (73, 40)
    assert json.loads(rows["N1"]["dcmr_titles_json"]) == ["12 - CONSTRUCTION CODES SUPPLEMENT OF 2027"]
    assert rows["N1"]["url"] == "https://dcregs.dc.gov/Common/NoticeDetail.aspx?NoticeId=N1"

    # A document that can't be read leaves the deadline unknown, and says so.
    assert rows["N2"]["comment_end_date"] is None and rows["N2"]["document_read"] is False

    assert rows["N3"]["notice_type"] == "emergency_and_proposed"
    assert rows["N3"]["emergency_expires_date"] == "2027-01-30"


def test_second_build_starts_from_the_stored_table(tmp_path, no_r2, monkeypatch):
    build_dc_register(tmp_path, reader=_reader(FakeSite()))
    site = FakeSite()
    build = importlib.import_module("spicy_regs.transforms.build_dc_register")
    monkeypatch.setattr(build, "DcRegisterReader", lambda **kwargs: _reader(site, **kwargs))
    result = build_dc_register(tmp_path)
    assert result.new_rows == 1  # only N2, whose document could not be read
    assert not any("NoticeId=N1" in u or "NoticeId=N3" in u for u in site.urls)
    assert pq.read_metadata(result.table).num_rows == 3


def test_unread_documents_are_tried_again_for_a_while(tmp_path, no_r2):
    table = build_dc_register(tmp_path, reader=_reader(FakeSite())).table
    build = importlib.import_module("spicy_regs.transforms.build_dc_register")
    published = date(2026, 10, 2)
    last_day = published + timedelta(days=build.RETRY_UNREAD_DAYS)
    stored = build._stored(table, last_day)
    assert stored.newest_issue_id == 1213 and set(stored.known) == {"N1", "N2", "N3"}
    assert stored.retry_issue_ids == {1211}
    assert build._stored(table, last_day + timedelta(days=1)).retry_issue_ids == frozenset()


def test_an_incomplete_read_is_reported_and_an_empty_first_table_is_refused(tmp_path, no_r2):
    site = FakeSite()
    site.broken["1213"] = RegisterBlocked("refused")
    result = build_dc_register(tmp_path / "partial", reader=_reader(site))
    assert result.new_rows == 2 and result.error and "refused" in result.error

    site.broken["1211"] = RegisterBlocked("refused")
    with pytest.raises(RuntimeError, match="refused"):
        build_dc_register(tmp_path / "empty", reader=_reader(site))
    assert not (tmp_path / "empty" / OUTPUT).exists()
