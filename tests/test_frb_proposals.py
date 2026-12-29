"""Hermetic unit tests for the Federal Reserve proposal & public-comment pipeline."""

from __future__ import annotations

import importlib
import json
import re
from collections import Counter
from datetime import date
from pathlib import Path

import duckdb
import httpx
import pytest

from spicy_regs import data_dictionary as dd
from spicy_regs.pipelines.rollups.frb_proposals import FrbProposalsRollup
from spicy_regs.sources import frb_proposals as frb

bfrb = importlib.import_module("spicy_regs.transforms.build_frb_proposals")

FIXTURES = Path(__file__).parent / "fixtures" / "frb"
TODAY = date(2026, 12, 27)

COVER = """INDEPENDENT  COMMUNITY  BANKERS  OF
AMERICA,  AMY LEDIG
Proposal and Comment Information
Title: Modifications to the Capital Plan Rule and Stress Capital Buffer Requirement, R-
1866
Comment ID: FR-2025-0026-03-C14
Submitter Information
Organization Name: Independent Community
Bankers of America
Organization Type: Organization
Name: Amy  Ledig
Submitted Date: 06/17/2025

Name: not a cover field
"""


def _fixture(name: str) -> str:
    return (FIXTURES / f"{name}.html").read_text(encoding="utf-8")


# --------------------------------------------------------------------------- #
# Parsers
# --------------------------------------------------------------------------- #


def test_parse_proposal_page():
    p = frb.parse_proposal_page(_fixture("details_rulemaking"), "FR-2026-0005-01")
    assert p is not None
    assert p.docket_number == "R-1885"
    assert p.title == "Permitted Payment Stablecoin Issuer Customer Identification Program"
    assert p.proposal_type == "Rulemaking Proposal"
    assert p.abstract is not None
    assert p.abstract.startswith("The Financial Crimes Enforcement Network")
    assert p.abstract.endswith("customer identification program.")
    assert p.closing_date == "2026-08-21"
    assert p.fr_document_numbers == ["2026-12460"]
    assert [link["label"] for link in p.links] == ["Federal Register", "Press Release"]
    assert p.listed_comment_count == 20


def test_parse_proposal_page_variants():
    other = frb.parse_proposal_page(_fixture("details_other_type"), "FR-0000-0117-01")
    assert other is not None
    assert other.docket_number == "OP-1828"
    assert other.proposal_type == "Economic Growth And Regulatory Paperwork Reduction Act"

    prose = frb.parse_proposal_page(_fixture("details_prose_deadline"), "FR-0000-0043-01")
    assert prose is not None
    assert prose.closing_date is None
    assert prose.comments_due_text == "30 days after publication in the Federal Register"

    assert frb.parse_proposal_page(_fixture("details_not_found"), "FR-2025-0999-01") is None
    with pytest.raises(frb.FrbParseError):
        frb.parse_proposal_page("<html>maintenance</html>", "FR-2026-0005-01")


def test_parse_comment_listing():
    rows = frb.parse_comment_listing(_fixture("comments_listing"))
    assert len(rows) == 10
    assert rows[0] == {
        "comment_id": "FR-2026-0005-01-C27",
        "proposal_id": "FR-2026-0005-01",
        "comment_number": 27,
        "commenter": "Socure, Casey Morgan",
        "posted_date": "2026-10-22",
    }
    assert frb.parse_comment_listing(_fixture("comments_empty")) == []

    site_wide = frb.parse_comment_listing(_fixture("search_comments"))
    assert len(site_wide) == 10
    assert len({r["proposal_id"] for r in site_wide}) > 1
    assert all(r["posted_date"] and r["commenter"] for r in site_wide)


def test_parse_cover_page_reads_only_labelled_fields():
    assert frb.parse_cover_page(COVER, "FR-2025-0026-03-C14") == {
        "commenter": "Independent Community Bankers of America, Amy Ledig",
        "organization": "Independent Community Bankers of America",
        "organization_type": "Organization",
        "comment_date": "2025-06-17",
    }
    # A cover page for a different comment, a plain letter, and an empty PDF.
    assert frb.parse_cover_page(COVER, "FR-2025-0026-03-C15") == {}
    assert frb.parse_cover_page("March 5, 2018\nDear Ms. Misback:\nName: Someone", "FR-0000-0010-01-C01") == {}
    assert frb.parse_cover_page(None, "FR-0000-0010-01-C01") == {}

    legacy = (
        "Proposal: 1591(RIN 7100 AE-92) Reg M\nDescription:\nComment ID: 137129\nFrom: Tinee Carraker\nSubject: R-1591"
    )
    assert frb.parse_cover_page(legacy, "FR-0000-0010-01-C02") == {"commenter": "Tinee Carraker"}


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        # Header added by the Board.
        ("From: Patriot Bank, Nora Ohara\nSubject: Pay\nComments:\nI disagree.", "Patriot Bank, Nora Ohara"),
        ("From: Northeast Community Bank , Jo Doe \nSubject: Reg LL\nComments:", "Northeast Community Bank, Jo Doe"),
        # Printed email.
        ("From: Jo Doe\nTo: regs.comments@federalreserve.gov\nSubject: R-1723", "Jo Doe"),
        ("From: jo@example.com\nTo: regs.comments@federalreserve.gov\nSubject: R-1723", None),
        # Labels and values extracted as separate columns: the name is not next to its label.
        ("From:\nTo:\nS bject:\nDate:\nJo Doe\nregs.comments@federalreserve.gov", None),
        # "From:" inside a letter is not a header.
        ("Dear Ms. Misback:\nFrom: Jo Doe\nSubject: R-1723", None),
        ("From: the desk of Jo Doe\nDear Ms. Misback:", None),
    ],
)
def test_parse_from_header(text, expected):
    assert frb.parse_cover_page(text, "FR-0000-0005-01-C13").get("commenter") == expected


def test_reparse_names_stored_comments_and_changes_nothing_else(tmp_path):
    header = "From: Jo Doe\nSubject: Pay\nComments:\nText"
    base = {"proposal_id": "FR-0000-0005-01", "fetched_at": "2026-12-28T00:00:00Z", "comment_date": "2011-05-01"}
    stored = [
        {**base, "comment_id": "FR-0000-0005-01-C01", "comment_number": 1, "text_content": header},
        {**base, "comment_id": "FR-0000-0005-01-C02", "comment_number": 2, "text_content": "Dear Sirs"},
        {**base, "comment_id": "FR-0000-0005-01-C03", "comment_number": 3, "text_content": header, "commenter": "Kept"},
    ]
    before = bfrb._merge_comments(tmp_path, stored, None)
    rows = bfrb._reparse_unnamed(before)
    assert rows == [{"comment_id": "FR-0000-0005-01-C01", "commenter": "Jo Doe"}]

    con = duckdb.connect()
    query = f"SELECT commenter, * EXCLUDE (commenter) FROM read_parquet('{before}') ORDER BY comment_number"
    old = con.execute(query).fetchall()
    bfrb._merge_comments(tmp_path, rows, before)
    new = con.execute(query).fetchall()
    assert [r[0] for r in new] == ["Jo Doe", None, "Kept"]
    assert [r[1:] for r in new] == [r[1:] for r in old]
    assert bfrb._reparse_unnamed(before) == []


def test_parse_filename_date():
    cid = "FR-2026-0005-01-C04"
    assert frb.parse_filename_date(f"{cid}-080220261119.pdf", cid) == "2026-08-02"
    assert frb.parse_filename_date("R-1591_122719_137129_310514048123_1.pdf", cid) == "2019-12-27"
    assert frb.parse_filename_date("letter.pdf", cid) is None
    assert frb.parse_filename_date(None, cid) is None


# --------------------------------------------------------------------------- #
# Crawl behaviour against a fake site
# --------------------------------------------------------------------------- #


class FakeSite:
    """Serves proposals from ``{proposal_id: (type, closing date, comment numbers)}``."""

    def __init__(self, proposals: dict[str, tuple[str, str, set[int]]]) -> None:
        self.proposals = proposals
        self.requests: list[str] = []
        self.refuse = False

    def _page(self, body: str) -> httpx.Response:
        return httpx.Response(200, html=f'<div id="reconnect-modal-container">{body}</div><footer></footer>')

    def _listing(self, comments: list[tuple[str, int]]) -> str:
        return "".join(
            f'<h5><a href="comments/{pid}-C{n:02d}">Person {n} (PDF)</a></h5>'
            f"<div>Posted | December 01, 2026</div><p>ID: {pid}-C{n:02d}</p>"
            for pid, n in comments[:10]
        )

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/apps/proposals/")
        self.requests.append(path)
        if self.refuse:
            return httpx.Response(403)
        if path == "search":
            return self._page("".join(f'<a href="{pid}/details">x</a>' for pid in sorted(self.proposals)[-10:]))
        if path == "search/comments":
            newest = sorted(self.proposals)[-1]
            return self._page(f'<a href="{newest}/details">x</a>')
        if m := re.fullmatch(r"comments/(FR-[\d-]+)-C(\d+)", path):
            pid, number = m.group(1), int(m.group(2))
            if number not in self.proposals[pid][2]:
                return httpx.Response(404)
            name = f"{pid}-C{number:02d}-120120261200.pdf"
            return httpx.Response(
                200,
                content=b"%PDF-" + str(number).encode(),
                headers={"content-type": "application/pdf", "content-disposition": f"inline; filename={name}"},
            )
        pid, page = path.split("/")
        if pid not in self.proposals:
            return self._page("<p>Proposal not found.</p>")
        kind, closing, numbers = self.proposals[pid]
        tabs = f"<a>Comments ({len(numbers):,})</a>"
        if page == "comments":
            return self._page(tabs + self._listing([(pid, n) for n in sorted(numbers, reverse=True)]))
        return self._page(
            f"{tabs}<h5>Title [R-1]</h5><p><b>{kind}</b></p><p>Abstract.</p>"
            f'<p class="text-muted">Comments Due: {closing}</p><div class="panel-body"><p>Proposal ID: R-1</p></div>'
        )

    def comment_requests(self) -> list[str]:
        return [p.removeprefix("comments/") for p in self.requests if p.startswith("comments/")]


RULE = "Rulemaking Proposal"


def _reader(site: FakeSite, **kwargs) -> frb.FrbProposalsReader:
    client = frb.FrbProposalsClient(delay=0, transport=httpx.MockTransport(site), sleep=lambda _s: None)
    kwargs.setdefault("pdf_extractor", lambda data: (data.decode(), "ok"))
    return frb.FrbProposalsReader(client=client, today=TODAY, **kwargs)


def _resume(site: FakeSite, prior: frb.FrbProposalsReader, **kwargs) -> frb.FrbProposalsReader:
    site.requests.clear()
    state = json.loads(json.dumps(prior.export_state()))
    return _reader(site, known=prior.known, state=state, **kwargs)


def test_discovery_finds_legacy_out_of_order_and_revision_only_proposals():
    ids = ["FR-0000-0003-01", "FR-2024-0030-01", "FR-2025-0002-03", "FR-2025-0039-01", "FR-2026-0001-01"]
    site = FakeSite({pid: (RULE, "01/05/2020", set()) for pid in ids})
    # Put many newer proposals on the newest-first list so it cannot supply the IDs above.
    site.proposals |= {f"FR-2026-{n:04d}-01": (RULE, "01/05/2020", set()) for n in range(20, 32)}
    reader = _reader(site)
    found = {r["proposal_id"] for r in reader.iter_records() if r["kind"] == "proposal"}
    assert found == set(site.proposals)
    assert reader.error is None
    assert max(Counter(site.requests).values()) == 1


def test_later_runs_recheck_active_proposals_and_a_bounded_rotation():
    site = FakeSite({"FR-2026-0002-01": (RULE, "12/20/2026", set()), "FR-0000-0005-01": (RULE, "01/05/2020", set())})
    first = _reader(site)
    list(first.iter_records())
    second = _resume(site, first)
    second.today = date(2026, 12, 28)
    list(second.iter_records())
    assert "FR-2026-0002-01/details" in site.requests
    assert second.proposal_pages <= frb.ROTATION_SIZE + 10
    # The next run carries on where this one stopped, so two runs cover every ID.
    rechecked = {p for p in site.requests if p.endswith("/details")}
    third = _resume(site, second)
    third.today = date(2026, 12, 29)
    list(third.iter_records())
    rechecked |= {p for p in site.requests if p.endswith("/details")}
    assert rechecked == {f"{pid}/details" for pid in first.checked}


def test_sweep_crosses_number_gaps_and_then_stops_asking():
    numbers = set(range(1, 21)) | {120, 151}
    site = FakeSite({"FR-0000-0001-01": (RULE, "01/05/2021", numbers)})
    first = _reader(site)
    got = {r["comment_number"] for r in first.iter_records() if r["kind"] == "comment"}
    assert got == numbers
    assert max(Counter(site.comment_requests()).values()) == 1

    list(_resume(site, first).iter_records())
    assert site.comment_requests() == []


def test_sweep_picks_up_new_comments_including_ones_that_fill_a_gap():
    numbers = set(range(1, 31)) - {5}
    site = FakeSite({"FR-2026-0001-01": (RULE, "12/20/2026", numbers)})
    first = _reader(site)
    list(first.iter_records())
    numbers |= {5, *range(31, 46)}  # More than a listing page, so some are never listed.
    second = _resume(site, first)
    got = {r["comment_number"] for r in second.iter_records() if r.get("source_filename")}
    assert got == {5, *range(31, 46)}


def test_sweep_ends_when_the_site_lists_more_comments_than_it_serves():
    class Overcounting(FakeSite):
        def __call__(self, request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("-C03"):
                self.requests.append("comments/FR-2026-0001-01-C03")
                return httpx.Response(404)
            return super().__call__(request)

    site = Overcounting({"FR-2026-0001-01": (RULE, "12/20/2026", set(range(1, 16)))})
    first = _reader(site)
    list(first.iter_records())
    assert len(first.known.downloaded["FR-2026-0001-01"]) == 14
    list(_resume(site, first).iter_records())
    assert site.comment_requests() == []


def test_huge_backlog_goes_last_and_resumes(monkeypatch):
    monkeypatch.setattr(frb, "LARGE_BACKLOG", 30)
    site = FakeSite(
        {
            "FR-2026-0002-01": (RULE, "12/20/2026", set(range(1, 61))),
            "FR-2026-0001-01": ("Information Collection Proposal", "12/20/2026", {1, 2}),
            "FR-0000-0001-01": (RULE, "01/05/2020", {1}),
        }
    )
    first = _reader(site, max_comment_fetches=20)
    list(first.iter_records())
    order = list(dict.fromkeys(c.rsplit("-C", 1)[0] for c in site.comment_requests()))
    assert order == ["FR-0000-0001-01", "FR-2026-0001-01", "FR-2026-0002-01"]

    done = {pid: set(n) for pid, n in first.known.downloaded.items()}
    second = _resume(site, first)
    list(second.iter_records())
    assert len(site.comment_requests()) == 63 - sum(len(n) for n in done.values())
    assert second.known.downloaded["FR-2026-0002-01"] == set(range(1, 61))


def test_unreadable_pdf_is_recorded_once_and_does_not_stop_the_crawl():
    def extract(data: bytes) -> tuple[str | None, str]:
        if data == b"%PDF-2":
            raise RecursionError("malformed PDF")
        return data.decode(), "ok"

    site = FakeSite({"FR-2026-0001-01": (RULE, "12/20/2026", {1, 2, 3})})
    first = _reader(site, pdf_extractor=extract)
    status = {
        r["comment_number"]: r["text_extraction_status"] for r in first.iter_records() if r.get("source_filename")
    }
    assert status == {1: "ok", 2: "error", 3: "ok"}
    list(_resume(site, first, pdf_extractor=extract).iter_records())
    assert site.comment_requests() == []


def test_refusal_stops_the_crawl_without_retrying():
    site = FakeSite({"FR-2026-0001-01": (RULE, "12/20/2026", {1})})
    site.refuse = True
    reader = _reader(site)
    assert list(reader.iter_records()) == []
    assert reader.error is not None
    assert len(site.requests) == 1


# --------------------------------------------------------------------------- #
# Build & wiring
# --------------------------------------------------------------------------- #


def _rows(path: Path, columns: str, order: str) -> list[tuple]:
    return duckdb.sql(f"SELECT {columns} FROM read_parquet('{path}') ORDER BY {order}").fetchall()


def test_build_resumes_and_keeps_listing_and_document_fields(tmp_path, monkeypatch):
    monkeypatch.setattr(bfrb.r2, "download", lambda *_a, **_k: False)
    site = FakeSite({"FR-2026-0001-01": (RULE, "12/20/2026", set(range(1, 13)))})

    def build(**kwargs):
        priors = {name: bfrb._prior(tmp_path, name) for name in bfrb.OUTPUTS}
        _, state = bfrb._load_state(tmp_path, priors)
        return bfrb.build_frb_proposals(
            tmp_path, reader=_reader(site, known=bfrb._known(priors), state=state, **kwargs)
        )

    # The first run lists 10 comments but downloads only 3 of them.
    first = build(max_comment_fetches=3)
    assert first.error is None
    proposals, comments = first.tables
    assert _rows(proposals, "listed_comment_count, comment_count", "1") == [(12, 10)]
    assert _rows(comments, "COUNT(*), COUNT(text_content)", "1") == [(10, 3)]

    build()
    assert _rows(proposals, "listed_comment_count, comment_count, latest_comment_date", "1") == [(12, 12, "2026-12-01")]
    rows = _rows(comments, "comment_number, commenter, posted_date, comment_date, text_content", "comment_number")
    # Comments 1 and 2 were never listed, so they have no posted date.
    assert rows[0] == (1, None, None, "2026-12-01", "%PDF-1")
    assert rows[11] == (12, "Person 12", "2026-12-01", "2026-12-01", "%PDF-12")

    # A third run changes nothing that was already collected.
    build()
    assert (
        _rows(comments, "comment_number, commenter, posted_date, comment_date, text_content", "comment_number") == rows
    )


def test_state_is_ignored_when_its_table_is_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(bfrb.r2, "download", lambda *_a, **_k: False)
    path = tmp_path / bfrb.STATE_KEY
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"checked": {"FR-2026-0001-01": "2026-12-01"}, "sweeps": {"x": {}}}))
    _, state = bfrb._load_state(tmp_path, dict.fromkeys(bfrb.OUTPUTS))
    assert state == {"checked": {}, "sweeps": {}}


def test_build_reports_markup_changes(tmp_path, monkeypatch):
    monkeypatch.setattr(bfrb.r2, "download", lambda *_a, **_k: False)
    client = frb.FrbProposalsClient(
        delay=0, transport=httpx.MockTransport(lambda _r: httpx.Response(200, html="<p>redesigned</p>"))
    )
    result = bfrb.build_frb_proposals(tmp_path, reader=frb.FrbProposalsReader(client=client, today=TODAY))
    assert result.error is not None
    assert "markup changed" in result.error


def test_schemas_match_the_data_dictionary():
    types = {"string": "VARCHAR", "int64": "BIGINT"}
    for table, schema in (("frb_proposals", bfrb.PROPOSAL_SCHEMA), ("frb_comments", bfrb.COMMENT_SCHEMA)):
        assert dd.DERIVED_SCHEMAS[table] == [(f.name, types[str(f.type)]) for f in schema]
        assert table in dd.MCP_QUERYABLE


def test_rollup_publishes_tables_before_state(tmp_path, monkeypatch):
    module = importlib.import_module("spicy_regs.pipelines.rollups.frb_proposals")
    events: list[str] = []
    result = bfrb.FrbProposalsBuild(
        tables=[tmp_path / name for name in bfrb.OUTPUTS], state_file=tmp_path / "s.json", error="boom"
    )
    monkeypatch.setattr(module, "build_frb_proposals", lambda *_a, **_k: result)
    monkeypatch.setattr(
        module.immutable_publish, "publish_table_generation", lambda _p, stem, **_k: events.append(stem)
    )
    monkeypatch.setattr(module.r2, "upload_file", lambda _p, remote_key, **_k: events.append(remote_key))
    with pytest.raises(RuntimeError, match="boom"):
        FrbProposalsRollup(output_dir=tmp_path, skip_upload=False).run()
    assert events == ["frb_proposals", "frb_comments", bfrb.STATE_KEY]
