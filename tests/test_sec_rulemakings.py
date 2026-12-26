"""Hermetic unit tests for the SEC rulemaking & public-comment ingestion pipeline."""

from __future__ import annotations

import importlib
import json
from datetime import date
from pathlib import Path

import duckdb
import httpx
import pytest

from spicy_regs import data_dictionary as dd
from spicy_regs.pipelines.rollups.sec_rulemakings import SecRulemakingsRollup
from spicy_regs.sources import sec_rulemakings as sec

bsec = importlib.import_module("spicy_regs.transforms.build_sec_rulemakings")

FIXTURES = Path(__file__).parent / "fixtures" / "sec"


def _fixture(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


# --------------------------------------------------------------------------- #
# Pure helper tests
# --------------------------------------------------------------------------- #


def test_parse_sec_date_formats():
    assert sec.parse_sec_date("2026-12-18T22:49:17Z") == "2026-12-18"
    assert sec.parse_sec_date("Dec. 18, 2026") == "2026-12-18"
    assert sec.parse_sec_date("Sept. 29, 2026") == "2026-09-29"
    assert sec.parse_sec_date("June 11, 2026") == "2026-06-11"
    assert sec.parse_sec_date("April 29, 2011") == "2011-04-29"
    assert sec.parse_sec_date("Last Reviewed or Updated: Dec. 21, 2026") == "2026-12-21"
    assert sec.parse_sec_date("") is None
    assert sec.parse_sec_date("not a date") is None


def test_make_rulemaking_id_fallbacks():
    assert sec.make_rulemaking_id("s7-2026-20", ["34-107265"], "https://www.sec.gov/rules-regulations/2026/12/x") == (
        "S7-2026-20"
    )
    assert sec.make_rulemaking_id("S7-40-02, s7-06-03, S7-40-02", [], "https://www.sec.gov/rules-regulations/x") == (
        "S7-40-02, S7-06-03"
    )
    assert sec.make_rulemaking_id(None, ["33-11457"], "https://www.sec.gov/rules-regulations/2026/12/33-11457") == (
        "33-11457"
    )
    assert sec.make_rulemaking_id(None, [], "https://www.sec.gov/rules-regulations/2004/04/edgar-manual") == (
        "2004/04/edgar-manual"
    )


def test_make_comment_id_canonical_and_fallback():
    assert (
        sec.make_comment_id("S7-2026-20", "https://www.sec.gov/comments/S7-2026-25/s7202620-3703726.htm")
        == "S7-2026-20::s7-2026-25/s7202620-3703726.htm"
    )
    fallback = sec.make_comment_id(
        "S7-2026-20",
        None,
        date_received="2026-10-01",
        letter_type="Public Comment",
        commenter_name="Anonymous",
    )
    assert fallback.startswith("S7-2026-20::row::")
    assert fallback == sec.make_comment_id(
        "S7-2026-20",
        None,
        date_received="2026-10-01",
        letter_type="Public Comment",
        commenter_name="Anonymous",
    )


def test_extract_html_and_form_letter_strips_scripts():
    text, status = sec.extract_html_or_txt_comment(_fixture("comment_html.html").encode("utf-8"), "html")
    assert status == "ok"
    assert text is not None
    assert "Yoel Belitz" in text
    assert "fund's assets" in text
    assert '"Strategic foresight"' in text
    assert "xnCB0CXMHVYl4yhBS" not in text

    fl_text, fl_status = sec.extract_html_or_txt_comment(_fixture("form_letter_typeb.htm").encode("utf-8"), "htm")
    assert fl_status == "ok"
    assert fl_text is not None
    assert "Dear Ms. Countryman," in fl_text
    assert "oppose the proposed rescission of Rule 611" in fl_text
    assert "xnCB0CXMHVYl4yhBS" not in fl_text

    assert sec.extract_html_or_txt_comment(b"   ", "txt") == (None, "empty")
    assert sec.extract_html_or_txt_comment(b"Plain text comment\r\nLine 2", "txt") == (
        "Plain text comment\nLine 2",
        "ok",
    )


# --------------------------------------------------------------------------- #
# Page parser tests (using real SEC markup fixtures)
# --------------------------------------------------------------------------- #


def test_parse_activity_page_fixture():
    rows, next_page, last_page = sec.parse_activity_page(_fixture("activity_page_0.html"))
    assert len(rows) == 4
    assert next_page == 1
    assert last_page == 29

    # Row 0 & Row 1 share S7-2026-20 and canonical rule_url (fragment stripped).
    assert rows[0].rulemaking_id == "S7-2026-20"
    assert rows[0].file_number == "S7-2026-20"
    assert rows[0].issue_date == "2026-12-18"
    assert rows[0].status == "Final Rule"
    assert rows[0].division_office is None
    assert rows[0].release_numbers == ("34-107265",)
    assert rows[0].rule_url == "https://www.sec.gov/rules-regulations/2026/12/s7-2026-20"

    assert rows[1].rulemaking_id == "S7-2026-20"
    assert rows[1].division_office == "Trading and Markets"
    assert rows[1].release_numbers == ("34-105655",)

    # Multi-release row
    assert rows[2].rulemaking_id == "S7-2026-42"
    assert rows[2].division_office == "Investment Management"
    assert rows[2].release_numbers == ("34-107098", "IA-7044")

    # Non-S7 row falls back to primary release number
    assert rows[3].file_number is None
    assert rows[3].rulemaking_id == "33-11457"
    assert rows[3].release_numbers == ("33-11457",)

    with pytest.raises(sec.SecParseError):
        sec.parse_activity_page("<html><body>no table here</body></html>")


def test_parse_rule_page_fixture_recovers_prior_rin_and_ignores_title_class_quirk():
    rec = sec.parse_rule_page(
        _fixture("rule_s7_2026_20.html"),
        "https://www.sec.gov/rules-regulations/2026/12/s7-2026-20",
        activity_hint={"division_office": "Trading and Markets"},
    )
    assert rec["rulemaking_id"] == "S7-2026-20"
    assert rec["file_number"] == "S7-2026-20"
    assert rec["status"] == "Final Rule"
    assert rec["division_office"] == "Trading and Markets"
    assert rec["issue_date"] == "2026-12-18"
    assert rec["fr_publish_date"] == "2026-06-17"
    assert rec["effective_date"] == "180 Days After Date of Publication in the Federal Register"
    assert rec["last_updated"] == "2026-12-21"
    assert rec["comments_url"] == "https://www.sec.gov/rules-regulations/public-comments/s7-2026-20"
    assert "rescind the trade-through rule" in rec["overview"]

    # RIN and FR doc number recovered from Prior Actions accordion!
    assert rec["rin"] == "3235-AN50"
    assert rec["rins"] == ["3235-AN50"]
    assert rec["fr_document_numbers"] == ["2026-12163"]

    # Release numbers must NOT contain the title despite SEC reusing field--name-field-release-number!
    assert rec["release_numbers"] == ["34-107265", "34-105655"]
    assert len(rec["actions"]) == 2
    assert rec["actions"][0]["is_current"] is True
    assert rec["actions"][0]["rule_type"] == "Final"
    assert rec["actions"][1]["is_current"] is False
    assert rec["actions"][1]["rule_type"] == "Proposed Rule"
    assert rec["actions"][1]["fr_document_number"] == "2026-12163"

    with pytest.raises(sec.SecParseError):
        sec.parse_rule_page("<html><body>maintenance</body></html>", "https://www.sec.gov/rules-regulations/x")


def test_parse_rule_page_normalizes_spaced_rin():
    html = _fixture("rule_s7_2026_20.html").replace("3235-AN50", "3235- AN47")
    rec = sec.parse_rule_page(html, "https://www.sec.gov/rules-regulations/2026/09/s7-2026-32")
    assert rec["rin"] == "3235-AN47"
    assert rec["rins"] == ["3235-AN47"]


def test_parse_comments_page_3col_with_form_letters():
    parsed = sec.parse_comments_page(
        _fixture("comments_3col_form_letters.html"),
        rulemaking_id="S7-2026-20",
        file_number="S7-2026-20",
        comments_url="https://www.sec.gov/rules-regulations/public-comments/s7-2026-20",
    )
    assert parsed.next_page == 1
    assert parsed.last_page == 7

    assert len(parsed.form_letters) == 3
    by_type = {fl["form_letter_type"]: fl for fl in parsed.form_letters}
    assert by_type["A"]["submission_count"] == 6
    assert by_type["A"]["document_format"] == "pdf"
    assert by_type["B"]["comment_id"] == "S7-2026-20::form_letter::B"
    assert by_type["B"]["submission_count"] == 1078
    assert by_type["B"]["letter_type"] == "Form Letter"
    assert by_type["B"]["document_url"] == "https://www.sec.gov/comments/S7-2026-20/s7202620-typeb.htm"
    assert by_type["C"]["submission_count"] == 9

    assert len(parsed.comments) == 4
    assert parsed.comments[0]["date_received"] == "2026-12-17"
    assert parsed.comments[0]["letter_type"] == "Meeting with SEC Officials"
    assert "Charles Schwab & Co., Inc." in parsed.comments[0]["commenter_name"]
    assert parsed.comments[0]["release_number"] is None
    assert parsed.comments[0]["submission_count"] == 1
    assert parsed.comments[2]["letter_type"] == "Staff Study"
    # Cross-folder SEC comment path preserved cleanly in comment_id
    assert parsed.comments[3]["comment_id"] == "S7-2026-20::s7-2026-25/s7202620-3703726.htm"
    assert parsed.comments[3]["document_format"] == "htm"


def test_parse_comments_page_4col_legacy():
    parsed = sec.parse_comments_page(
        _fixture("comments_4col_legacy.html"),
        rulemaking_id="S7-18-08",
        file_number="S7-18-08",
        comments_url="https://www.sec.gov/comments/s7-18-08/s71808.shtml",
    )
    assert parsed.form_letters == []
    assert parsed.next_page is None
    assert len(parsed.comments) == 2
    assert parsed.comments[0]["date_received"] == "2012-07-19"
    assert parsed.comments[0]["release_number"] == "34-64148, 33-9186,34-63874, IC-29778"
    assert parsed.comments[1]["release_number"] == "33-9186,34-63874"
    assert parsed.comments[1]["comment_id"] == "S7-18-08::s7-18-08/s71808-107.pdf"


def test_parse_comments_page_empty_valid_page():
    empty_html = (
        '<div class="node--type-comment-letter-page">'
        '<div class="view view-comment-letters-display"><div class="view-empty">No comments.</div></div>'
        "</div>"
    )
    parsed = sec.parse_comments_page(
        empty_html,
        rulemaking_id="S7-2026-99",
        file_number="S7-2026-99",
        comments_url="https://www.sec.gov/rules-regulations/public-comments/s7-2026-99",
    )
    assert parsed.comments == []
    assert parsed.form_letters == []
    assert parsed.next_page is None


# --------------------------------------------------------------------------- #
# HTTP client tests (Fair Access User-Agent, 403/429 backoff, byte caps)
# --------------------------------------------------------------------------- #


def test_client_retries_sec_rate_limit_403_and_respects_user_agent(monkeypatch):
    monkeypatch.setenv("SEC_USER_AGENT", "TestOrg test@example.org")
    seen_ua: list[str] = []
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        seen_ua.append(request.headers["User-Agent"])
        if calls == 1:
            return httpx.Response(403, text="SEC.gov | Request Rate Threshold Exceeded")
        if calls == 2:
            return httpx.Response(429, text="Too Many Requests")
        return httpx.Response(200, text="ok")

    sleeps: list[float] = []
    client = sec.SecRulemakingsClient(
        delay=0.0,
        transport=httpx.MockTransport(handler),
        sleep=sleeps.append,
    )
    try:
        assert client.get_text("/rules-regulations/rulemaking-activity") == "ok"
    finally:
        client.close()

    assert calls == 3
    assert seen_ua == ["TestOrg test@example.org"] * 3
    assert len(sleeps) == 2


def test_client_handles_404_and_oversized_documents():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("missing.pdf"):
            return httpx.Response(404)
        if request.url.path.endswith("huge.pdf"):
            return httpx.Response(200, content=b"x" * 2048, headers={"Content-Length": "2048"})
        return httpx.Response(403, text="Forbidden")

    client = sec.SecRulemakingsClient(
        delay=0.0,
        transport=httpx.MockTransport(handler),
        sleep=lambda _: None,
    )
    try:
        assert client.get_document("https://www.sec.gov/comments/missing.pdf") == (None, "not_found")
        assert client.get_document("https://www.sec.gov/comments/huge.pdf", max_bytes=1024) == (None, "too_large")
        with pytest.raises(sec.SecUnavailable):
            client.get_text("/forbidden")
    finally:
        client.close()


# --------------------------------------------------------------------------- #
# End-to-end incremental build, schema check, and resume tests
# --------------------------------------------------------------------------- #


def _rule_page_simple(
    file_number: str | None,
    release: str,
    title: str,
    *,
    status: str = "Final Rule",
    issue_date: str = "2026-12-09T12:00:00Z",
    comments_url: str | None = None,
) -> str:
    fn_block = (
        f'<div class="field field--name-field-file-number"><div class="field__label">File Number</div>'
        f'<div class="field__item">{file_number}</div></div>'
        if file_number
        else ""
    )
    cr_block = (
        f'<div class="field field--name-field-comments-received">'
        f'<div class="field__item"><a href="{comments_url}">View Received Comments</a></div></div>'
        if comments_url
        else ""
    )
    return (
        f'<main><div class="node--type-rule">'
        f'<div class="page-title___page-category"><span>{status}</span></div>'
        f'<h1 class="page-title__heading">{title}</h1>'
        f"{cr_block}"
        f'<article class="node node--type-regulation node--view-mode-details">'
        f"{fn_block}"
        f'<div class="field field--name-field-release-number"><div class="field__label">Release Number</div>'
        f'<div class="field__items"><div class="field__item">{release}</div></div></div>'
        f'<div class="field field--name-field-publish-date"><time datetime="{issue_date}">Dec. 9, 2026</time></div>'
        f"</article></div></main>"
    )


def _single_page_activity_html() -> str:
    # Remove pagination so activity backfill completes in one page during test.
    return _fixture("activity_page_0.html").split('<nav class="usa-pagination"')[0] + "</main></body></html>"


def test_build_sec_rulemakings_incremental_preserves_text_and_matches_data_dictionary(tmp_path, monkeypatch):
    monkeypatch.setattr(bsec.r2, "download", lambda key, dest: False)

    comments_p0 = _fixture("comments_3col_form_letters.html")
    comments_p1 = (
        '<div class="node--type-comment-letter-page"><div class="view view-comment-letters-display">'
        '<table class="usa-table views-view-table cols-3"><tbody>'
        '<tr><td class="views-field-field-comment-date"><time datetime="2026-09-01T12:00:00Z">Sept. 1, 2026</time></td>'
        '<td class="views-field-field-comment-letter-type-1">Public Comment</td>'
        '<td class="views-field-nothing"><a href="/comments/S7-2026-20/s7202620-old.htm">Older Commenter</a></td></tr>'
        "</tbody></table></div></div>"
    )

    routes: dict[str, bytes] = {
        "/rules-regulations/rulemaking-activity?page=0": _single_page_activity_html().encode(),
        "/rules-regulations/2026/12/s7-2026-20": _fixture("rule_s7_2026_20.html").encode(),
        "/rules-regulations/2026/12/s7-2026-42": _rule_page_simple(
            "S7-2026-42",
            "34-107098, IA-7044",
            "Off-Channel Communications Safe Harbor",
            status="Proposed Rule",
            issue_date="2026-12-10T14:46:46Z",
        ).encode(),
        "/rules-regulations/2026/12/33-11457": _rule_page_simple(
            None, "33-11457", "Adoption of Updated EDGAR Filer Manual"
        ).encode(),
        "/rules-regulations/public-comments/s7-2026-20": comments_p0.encode(),
        "/rules-regulations/public-comments/s7-2026-20?page=1": comments_p1.encode(),
        "/comments/S7-2026-20/s7202620-typea.pdf": b"%PDF-1.4 fake pdf",
        "/comments/S7-2026-20/s7202620-typeb.htm": _fixture("form_letter_typeb.htm").encode(),
        "/comments/S7-2026-20/s7202620-typec.htm": b"<p>Form letter C text</p>",
        "/comments/S7-2026-25/s7202620-3703726.htm": _fixture("comment_html.html").encode(),
        "/comments/S7-2026-20/s7202620-old.htm": b"<p>Old comment body</p>",
        "/comments/S7-2026-20/s7202620-1195359-4252587.pdf": b"%PDF-1.4 schwab memo",
        "/comments/S7-2026-20/s7202620-1193639-4244206.pdf": b"%PDF-1.4 citadel",
        "/comments/S7-2026-20/s7202620-1193159-4241986.pdf": b"%PDF-1.4 staff study",
    }

    hits: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        key = request.url.path + (f"?{request.url.query.decode()}" if request.url.query else "")
        hits.append(key)
        if key in routes:
            return httpx.Response(200, content=routes[key])
        return httpx.Response(404)

    def make_reader(known: sec.SecKnownState, state: dict) -> sec.SecRulemakingsReader:
        return sec.SecRulemakingsReader(
            client=sec.SecRulemakingsClient(delay=0.0, transport=httpx.MockTransport(handler)),
            known=known,
            state=state,
            today=date(2026, 12, 25),
            pdf_extractor=lambda raw: (raw.decode("latin-1"), "ok"),
        )

    # --- Run 1: initial crawl ---
    priors = {name: bsec._prior(tmp_path, name) for name in bsec.OUTPUTS}
    _, state1 = bsec._load_state(tmp_path)
    build1 = bsec.build_sec_rulemakings(tmp_path, reader=make_reader(bsec._known(priors), state1))
    assert build1.error is None

    # Duplicate S7-2026-20 activity rows must produce only ONE detail fetch.
    assert hits.count("/rules-regulations/2026/12/s7-2026-20") == 1

    # Verify schemas match data_dictionary.DERIVED_SCHEMAS 1:1 (names & DuckDB types).
    con = duckdb.connect()
    try:
        for table_name, filename in (
            ("sec_rulemakings", bsec.RULEMAKINGS_OUTPUT),
            ("sec_comments", bsec.COMMENTS_OUTPUT),
        ):
            desc = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{(tmp_path / filename).as_posix()}')").fetchall()
            actual = [(row[0], row[1]) for row in desc]
            assert actual == dd.DERIVED_SCHEMAS[table_name]

        rm_rows = {
            r[0]: r
            for r in con.execute(
                f"SELECT rulemaking_id, division_office, rin, comment_count, form_letter_type_count, form_letter_total "
                f"FROM read_parquet('{(tmp_path / bsec.RULEMAKINGS_OUTPUT).as_posix()}')"
            ).fetchall()
        }
        assert set(rm_rows) == {"S7-2026-20", "S7-2026-42", "33-11457"}
        # Division merged from row 2 of S7-2026-20 even though row 1 had empty <div class="division"></div>
        assert rm_rows["S7-2026-20"][1] == "Trading and Markets"
        assert rm_rows["S7-2026-20"][2] == "3235-AN50"
        assert rm_rows["S7-2026-20"][3] == 5  # 4 on p0 + 1 on p1
        assert rm_rows["S7-2026-20"][4] == 3  # Form letters A, B, C
        assert rm_rows["S7-2026-20"][5] == 1093  # 6 + 1078 + 9

        fl_b = con.execute(
            f"SELECT submission_count, text_extraction_status, text_content "
            f"FROM read_parquet('{(tmp_path / bsec.COMMENTS_OUTPUT).as_posix()}') "
            f"WHERE comment_id = 'S7-2026-20::form_letter::B'"
        ).fetchone()
        assert fl_b is not None
        assert fl_b[0] == 1078
        assert fl_b[1] == "ok"
        assert "Dear Ms. Countryman," in fl_b[2]
    finally:
        con.close()

    saved_state = json.loads(build1.state_file.read_text(encoding="utf-8"))
    assert saved_state["activity_backfill_complete"] is True
    assert "S7-2026-20" in saved_state["comments_backfilled"]

    # --- Run 2: incremental refresh (new comment + updated form letter count) ---
    hits.clear()
    # The first <tbody> is form letters, so inject into the second <tbody> (comments table).
    parts = comments_p0.replace("B: 1,078", "B: 1,200").split("<tbody>")
    assert len(parts) == 3
    new_row = (
        '<tr><td class="views-field-field-comment-date"><time datetime="2026-12-20T12:00:00Z">Dec. 20, 2026</time></td>'
        '<td class="views-field-field-comment-letter-type-1">Public Comment</td>'
        '<td class="views-field-nothing"><a href="/comments/S7-2026-20/s7202620-brandnew.htm">New Commenter</a></td></tr>'
    )
    updated_p0 = parts[0] + "<tbody>" + parts[1] + "<tbody>" + new_row + parts[2]
    routes["/rules-regulations/public-comments/s7-2026-20"] = updated_p0.encode()
    routes["/comments/S7-2026-20/s7202620-brandnew.htm"] = b"<p>Fresh comment text!</p>"

    priors2 = {name: bsec._prior(tmp_path, name) for name in bsec.OUTPUTS}
    _, state2 = bsec._load_state(tmp_path)
    build2 = bsec.build_sec_rulemakings(tmp_path, reader=make_reader(bsec._known(priors2), state2))
    assert build2.error is None

    # Rule detail pages were NOT re-fetched because activity page 0 rows were unchanged!
    assert "/rules-regulations/2026/12/s7-2026-20" not in hits
    # Form letter B template was NOT re-downloaded, yet its text_content was preserved!
    assert "/comments/S7-2026-20/s7202620-typeb.htm" not in hits
    assert "/comments/S7-2026-20/s7202620-brandnew.htm" in hits

    con = duckdb.connect()
    try:
        fl_b2 = con.execute(
            f"SELECT submission_count, text_extraction_status, text_content "
            f"FROM read_parquet('{(tmp_path / bsec.COMMENTS_OUTPUT).as_posix()}') "
            f"WHERE comment_id = 'S7-2026-20::form_letter::B'"
        ).fetchone()
        assert fl_b2 is not None
        assert fl_b2[0] == 1200
        assert fl_b2[1] == "ok"
        assert "Dear Ms. Countryman," in fl_b2[2]

        rm2 = con.execute(
            f"SELECT comment_count, form_letter_total "
            f"FROM read_parquet('{(tmp_path / bsec.RULEMAKINGS_OUTPUT).as_posix()}') "
            f"WHERE rulemaking_id = 'S7-2026-20'"
        ).fetchone()
        assert rm2 == (6, 1215)
    finally:
        con.close()


def test_comment_page_cursor_resumes_across_runs(tmp_path, monkeypatch):
    monkeypatch.setattr(bsec.r2, "download", lambda key, dest: False)

    comments_p0 = _fixture("comments_3col_form_letters.html")
    comments_p1 = (
        '<div class="node--type-comment-letter-page"><div class="view view-comment-letters-display">'
        '<table class="usa-table views-view-table cols-3"><tbody>'
        '<tr><td class="views-field-field-comment-date"><time datetime="2026-09-01T12:00:00Z">Sept. 1, 2026</time></td>'
        '<td class="views-field-field-comment-letter-type-1">Public Comment</td>'
        '<td class="views-field-nothing"><a href="/comments/S7-2026-20/s7202620-p1.htm">Page 1 Commenter</a></td></tr>'
        "</tbody></table></div></div>"
    )
    routes = {
        "/rules-regulations/rulemaking-activity?page=0": _single_page_activity_html().encode(),
        "/rules-regulations/2026/12/s7-2026-20": _fixture("rule_s7_2026_20.html").encode(),
        "/rules-regulations/2026/12/s7-2026-42": _rule_page_simple("S7-2026-42", "34-107098", "Rule 42").encode(),
        "/rules-regulations/2026/12/33-11457": _rule_page_simple(None, "33-11457", "EDGAR").encode(),
        "/rules-regulations/public-comments/s7-2026-20": comments_p0.encode(),
        "/rules-regulations/public-comments/s7-2026-20?page=1": comments_p1.encode(),
    }

    hits: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        key = request.url.path + (f"?{request.url.query.decode()}" if request.url.query else "")
        hits.append(key)
        return httpx.Response(200, content=routes[key]) if key in routes else httpx.Response(404)

    # Run 1: cap at 1 comment page per rule and 0 doc fetches so backfill pauses at page 1.
    priors1 = {name: bsec._prior(tmp_path, name) for name in bsec.OUTPUTS}
    _, state1 = bsec._load_state(tmp_path)
    reader1 = sec.SecRulemakingsReader(
        client=sec.SecRulemakingsClient(delay=0.0, transport=httpx.MockTransport(handler)),
        known=bsec._known(priors1),
        state=state1,
        today=date(2026, 12, 25),
        max_comment_pages_per_rule=1,
        max_document_fetches=0,
    )
    build1 = bsec.build_sec_rulemakings(tmp_path, reader=reader1)
    st1 = json.loads(build1.state_file.read_text(encoding="utf-8"))
    assert "S7-2026-20" not in st1["comments_backfilled"]
    assert st1["comment_page_cursors"] == {"S7-2026-20": 1}

    # Run 2: resumes directly at ?page=1 without re-fetching page 0, then marks complete.
    hits.clear()
    priors2 = {name: bsec._prior(tmp_path, name) for name in bsec.OUTPUTS}
    _, state2 = bsec._load_state(tmp_path)
    reader2 = sec.SecRulemakingsReader(
        client=sec.SecRulemakingsClient(delay=0.0, transport=httpx.MockTransport(handler)),
        known=bsec._known(priors2),
        state=state2,
        today=date(2026, 12, 25),
        max_document_fetches=0,
    )
    build2 = bsec.build_sec_rulemakings(tmp_path, reader=reader2)
    st2 = json.loads(build2.state_file.read_text(encoding="utf-8"))
    assert "/rules-regulations/public-comments/s7-2026-20" not in hits
    assert "/rules-regulations/public-comments/s7-2026-20?page=1" in hits
    assert "S7-2026-20" in st2["comments_backfilled"]
    assert st2["comment_page_cursors"] == {}


def test_rollup_publishes_tables_before_state_and_skips_state_on_publish_error(tmp_path, monkeypatch):
    from spicy_regs.pipelines.rollups import sec_rulemakings as rollup_mod

    t1 = tmp_path / "sec_rulemakings.parquet"
    t2 = tmp_path / "sec_comments.parquet"
    st = tmp_path / "crawl_state" / "sec_rulemakings.json"
    st.parent.mkdir(parents=True, exist_ok=True)
    for f in (t1, t2, st):
        f.write_text("x", encoding="utf-8")

    events: list[str] = []
    monkeypatch.setattr(
        rollup_mod,
        "build_sec_rulemakings",
        lambda *args, **kwargs: bsec.SecRulemakingsBuild(tables=[t1, t2], state_file=st, error=None),
    )
    monkeypatch.setattr(
        rollup_mod.immutable_publish,
        "publish_table_generation",
        lambda path, table_name, *, ingested_at=None: events.append(f"publish:{table_name}"),
    )
    monkeypatch.setattr(
        rollup_mod.r2,
        "upload_file",
        lambda path, *, remote_key=None, ingested_at=None: events.append(f"state:{remote_key}"),
    )

    SecRulemakingsRollup(output_dir=tmp_path, skip_upload=False).run()
    assert events == ["publish:sec_rulemakings", "publish:sec_comments", f"state:{bsec.STATE_KEY}"]

    # If a table publish fails, crawl state must NOT be uploaded.
    events.clear()

    def boom(path, table_name, *, ingested_at=None):
        events.append(f"publish:{table_name}")
        if table_name == "sec_comments":
            raise RuntimeError("r2 outage")

    monkeypatch.setattr(rollup_mod.immutable_publish, "publish_table_generation", boom)
    with pytest.raises(RuntimeError, match="r2 outage"):
        SecRulemakingsRollup(output_dir=tmp_path, skip_upload=False).run()
    assert events == ["publish:sec_rulemakings", "publish:sec_comments"]

    # Partial crawl error still publishes tables + state, then raises.
    events.clear()
    monkeypatch.setattr(
        rollup_mod,
        "build_sec_rulemakings",
        lambda *args, **kwargs: bsec.SecRulemakingsBuild(tables=[t1, t2], state_file=st, error="sec 503"),
    )
    monkeypatch.setattr(
        rollup_mod.immutable_publish,
        "publish_table_generation",
        lambda path, table_name, *, ingested_at=None: events.append(f"publish:{table_name}"),
    )
    with pytest.raises(RuntimeError, match="sec 503"):
        SecRulemakingsRollup(output_dir=tmp_path, skip_upload=False).run()
    assert events == ["publish:sec_rulemakings", "publish:sec_comments", f"state:{bsec.STATE_KEY}"]
