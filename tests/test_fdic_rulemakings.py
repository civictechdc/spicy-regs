"""Hermetic unit tests for the FDIC rulemaking & public-comment ingestion pipeline."""

from __future__ import annotations

import importlib
import json
from datetime import date
from pathlib import Path

import duckdb
import httpx
import pytest

from spicy_regs import data_dictionary as dd
from spicy_regs.pipelines.rollups.fdic_rulemakings import FdicRulemakingsRollup
from spicy_regs.sources import fdic_rulemakings as fdic

bfdic = importlib.import_module("spicy_regs.transforms.build_fdic_rulemakings")

FIXTURES = Path(__file__).parent / "fixtures" / "fdic"


def _fixture(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


# --------------------------------------------------------------------------- #
# Pure helper tests
# --------------------------------------------------------------------------- #


def test_parse_fdic_date_and_identifiers():
    assert fdic.parse_fdic_date("2026-12-18T12:00:00Z") == "2026-12-18"
    assert fdic.parse_fdic_date("12/18/26") == "2026-12-18"
    assert fdic.parse_fdic_date("10/02/09") == "2009-10-02"
    assert fdic.parse_fdic_date("February 16, 2027") == "2027-02-16"
    assert fdic.parse_fdic_date("December 1st, 2026") == "2026-12-01"
    assert fdic.parse_fdic_date("not a date") is None

    assert fdic.extract_fr_doc_number("https://www.govinfo.gov/content/pkg/FR-2026-11-04/pdf/2026-22495.pdf") == (
        "2026-22495"
    )
    assert fdic.extract_fr_doc_number("http://www.gpo.gov/fdsys/pkg/FR-2015-12-31/pdf/2015-33048.pdf") == "2015-33048"
    assert fdic.extract_fr_doc_number("https://www.fdic.gov/regulations/laws/federal/2009/09proposead49.pdf") is None

    # Handles Unicode en-dash and multiple RINs
    assert fdic.extract_rins("12 CFR Parts 303 and 350 RIN 3064–AG19 and 3064–AG20") == ["3064-AG19", "3064-AG20"]
    assert fdic.extract_omb_numbers("OMB 3064-0149; -0198 and OMB Number: 7100–0032") == [
        "3064-0149",
        "7100-0032",
        "3064-0198",
    ]
    assert fdic.extract_cfr_parts("12 CFR Parts 314, 360, and 370") == [
        "12 CFR Part 314",
        "12 CFR Part 360",
        "12 CFR Part 370",
    ]


def test_infer_document_format_handles_extensionless_media():
    assert fdic.infer_document_format("https://www.fdic.gov/a/b.pdf") == "pdf"
    assert fdic.infer_document_format("https://www.fdic.gov/a/no-ext", link_type_attr="pdf") == "pdf"
    assert fdic.infer_document_format("https://www.fdic.gov/media/173756") is None
    assert fdic.infer_document_format("https://www.fdic.gov/media/173756", content_type="application/pdf") == "pdf"
    assert fdic.infer_document_format("https://www.fdic.gov/media/173756", magic=b"%PDF-1.6\r\n") == "pdf"


# --------------------------------------------------------------------------- #
# Page parser tests (archive index, 3-col, 4-col, comment pages across eras)
# --------------------------------------------------------------------------- #


def test_parse_archive_index_filters_min_year():
    years = fdic.parse_archive_index(_fixture("publication_archive.html"), min_year=2009)
    assert list(years.keys()) == [2025, 2020, 2009]
    assert years[2009].endswith("/2009-fdic-federal-register-publications-and-public-comments")

    with pytest.raises(fdic.FdicParseError):
        fdic.parse_archive_index("<html><body>no archive links</body></html>")


def test_parse_publications_2026_3col():
    rows = fdic.parse_publications_page(_fixture("index_2026_3col.html"), source_year=2026)
    assert len(rows) == 4

    # Row 0: OMB info collection
    assert rows[0]["publication_id"] == "2026-25759"
    assert rows[0]["fdic_node_id"] == "133631"
    assert rows[0]["publication_date"] == "2026-12-18"
    assert rows[0]["omb_numbers"] == ["3064-0149", "3064-0198"]
    assert rows[0]["comment_end_date"] == "2027-02-16"
    assert rows[0]["fr_citation"] == "91 FR 83866"
    assert rows[0]["comments_url"] is None

    # Row 1: multi-RIN final rule
    assert rows[1]["publication_id"] == "2026-25361"
    assert rows[1]["rin"] == "3064-AG19"
    assert rows[1]["rins"] == ["3064-AG19", "3064-AG20"]
    assert rows[1]["document_type"] == "Final Rule"
    assert rows[1]["effective_date"] == "2027-01-18"
    assert rows[1]["cfr_parts"] == ["12 CFR Part 303", "12 CFR Part 324", "12 CFR Part 330", "12 CFR Part 350"]

    # Row 2 & Row 3 share the exact same comments_url and comment_page_id
    assert rows[2]["publication_id"] == "2026-24242"
    assert rows[3]["publication_id"] == "2026-22495"
    assert rows[2]["comment_page_id"] == rows[3]["comment_page_id"] == "comments-rin-3064-ag35-november-4-2026"
    assert rows[2]["extended_comment_end_date"] == "2027-02-03"
    # Row 3 skips the leading "11/30/26 - Extension..." line when picking title
    assert rows[3]["title"] == "Large-Bank Deposit Insurance Determination Modernization"


def test_parse_publications_2020_and_2009_4col():
    rows20 = fdic.parse_publications_page(_fixture("index_2020_4col.html"), source_year=2020)
    assert len(rows20) == 2
    assert rows20[0]["publication_id"] == "2020-26138"
    assert rows20[0]["publication_date"] == "2020-12-02"
    assert rows20[0]["rin"] == "3064-AF67"
    assert rows20[0]["document_type"] == "Interim Final Rule"
    assert rows20[0]["comments_url"] == (
        "https://www.fdic.gov/resources/regulations/federal-register-publications/"
        "2020/2020-temporary-asset-thresholds-3064-af67.html"
    )
    assert rows20[1]["comments_url"] is None

    rows09 = fdic.parse_publications_page(_fixture("index_2009_4col.html"), source_year=2009)
    assert len(rows09) == 2
    assert rows09[0]["fr_document_number"] is None
    assert rows09[0]["publication_id"].startswith("fdic-2009-2009-10-02-")
    assert rows09[0]["rin"] == "3064-AD49"
    assert rows09[0]["comments_url"].endswith("/09comad49.html")

    # Direct single-comment PDF link on 2009 index row
    assert rows09[1]["comments_url"] is None
    assert rows09[1]["_direct_comment_pdf"] == (
        "https://www.fdic.gov/regulations/laws/federal/2009/09c01notice0052.pdf",
        "Comment-PDF",
    )


def test_parse_comments_2026_meetings_typo_and_extensionless_pdf():
    parsed = fdic.parse_comments_page(
        _fixture("comments_2026_meetings.html"),
        comments_url="https://www.fdic.gov/federal-register-publications/comments-rin-3064-ag30-june-30-2026",
        publication_id="2026-13123",
        rin="3064-AG30",
    )
    assert parsed.last_updated == "2026-12-03"
    assert parsed.summary is not None
    assert "confidential supervisory information" in parsed.summary
    assert len(parsed.comments) == 4

    # Extensionless URL with type="pdf"
    assert parsed.comments[1]["document_format"] == "pdf"
    # Typo "19. I<a>CBA...</a>" recovered as full name "ICBA, Michael Emancipator"
    assert parsed.comments[2]["comment_number"] == 19
    assert parsed.comments[2]["commenter_name"] == "ICBA, Michael Emancipator"
    # Second table parsed as Meeting Memorandum
    assert parsed.comments[3]["comment_type"] == "Meeting Memorandum"
    assert parsed.comments[3]["document_format"] == "pdf"


def test_parse_comments_2024_inline_form_letters_and_meeting_divider():
    parsed = fdic.parse_comments_page(
        _fixture("comments_2024_form_letters.html"),
        comments_url="https://www.fdic.gov/federal-register-publications/comments-rin-3064-af99",
        publication_id="2024-18214",
        rin="3064-AF99",
    )
    assert len(parsed.comments) == 5
    by_num_type = {(c["comment_type"], c["comment_number"]): c for c in parsed.comments}

    # Form Letter A + 117 other commenters -> 118 total submissions
    fl_a = by_num_type[("Form Letter", 71)]
    assert fl_a["submission_count"] == 118
    assert fl_a["document_format"] == "pdf"

    # Multi-signatory congressional letter must NOT be misclassified as a form letter!
    barr = by_num_type[("Public Comment", 172)]
    assert barr["submission_count"] == 1

    # /media/173756 has no extension or type="pdf" initially; format resolved on fetch in Phase 3
    fl_b = by_num_type[("Form Letter", 173)]
    assert fl_b["submission_count"] == 209
    assert fl_b["document_url"] == "https://www.fdic.gov/media/173756"
    assert fl_b["document_format"] is None

    # Inline <td><strong>Meeting Memoranda</strong></td> switched section cleanly
    memo = by_num_type[("Meeting Memorandum", 1)]
    assert "Goldman Sachs" in memo["commenter_name"]


def test_parse_comments_2009_legacy_form_letters_multilink_and_staff_disclosures():
    parsed = fdic.parse_comments_page(
        _fixture("comments_2009_legacy_forms.html"),
        comments_url="https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad49",
        publication_id="fdic-2009-ad49",
        rin="3064-AD49",
    )
    assert len(parsed.comments) == 6
    assert parsed.comments[0]["comment_type"] == "Form Letter"
    assert parsed.comments[0]["submission_count"] == 681
    assert parsed.comments[0]["comment_number"] is None
    assert parsed.comments[1]["comment_type"] == "Form Letter"
    assert parsed.comments[1]["submission_count"] == 41
    # Multi-link row 28 emitted two distinct rows (primary + Second Comment)
    assert parsed.comments[3]["comment_number"] == 28
    assert parsed.comments[3]["commenter_name"] == "Matthew Furtek, Camarillo, CA"
    assert parsed.comments[4]["comment_number"] == 28
    assert parsed.comments[4]["commenter_name"] == "Matthew Furtek, Camarillo, CA — Second Comment"
    # Inline <tr><th>Staff Disclosures</th></tr> parsed as Meeting Memorandum
    assert parsed.comments[5]["comment_type"] == "Meeting Memorandum"
    assert parsed.comments[5]["comment_number"] == 1


# --------------------------------------------------------------------------- #
# Client retry & format-detection tests
# --------------------------------------------------------------------------- #


def test_client_retries_429_and_handles_404_and_oversized():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        if request.url.path == "/retry":
            calls += 1
            if calls == 1:
                return httpx.Response(429)
            return httpx.Response(200, text="ok")
        if request.url.path == "/missing.pdf":
            return httpx.Response(404)
        if request.url.path == "/huge.pdf":
            return httpx.Response(200, content=b"x" * 2048, headers={"Content-Length": "2048"})
        return httpx.Response(500)

    sleeps: list[float] = []
    client = fdic.FdicRulemakingsClient(delay=0.0, transport=httpx.MockTransport(handler), sleep=sleeps.append)
    try:
        html_doc, _ = client.get_page("/retry")
        assert html_doc == "ok"
        assert len(sleeps) == 1
        assert client.get_document("https://www.fdic.gov/missing.pdf")[2] == "not_found"
        assert client.get_document("https://www.fdic.gov/huge.pdf", max_bytes=1024)[2] == "too_large"
    finally:
        client.close()


# --------------------------------------------------------------------------- #
# End-to-end incremental build, redirects, schema parity, and rollup ordering
# --------------------------------------------------------------------------- #


def test_build_fdic_rulemakings_end_to_end_redirects_and_schema_parity(tmp_path, monkeypatch):
    monkeypatch.setattr(bfdic.r2, "download", lambda key, dest: False)

    routes: dict[str, tuple[int, bytes, dict[str, str]]] = {
        "/federal-register-publications": (
            200,
            _fixture("index_2026_3col.html").encode(),
            {"Content-Type": "text/html"},
        ),
        "/federal-register-publications/publication-archive": (
            200,
            _fixture("publication_archive.html").encode(),
            {"Content-Type": "text/html"},
        ),
        "/federal-register-publications/2025-fdic-federal-register-publications-and-public-comments": (
            200,
            "<html><body><main><table><tbody></tbody></table></main></body></html>".encode(),
            {"Content-Type": "text/html"},
        ),
        "/federal-register-publications/2020-fdic-federal-register-publications-and-public-comments": (
            200,
            _fixture("index_2020_4col.html").encode(),
            {"Content-Type": "text/html"},
        ),
        "/federal-register-publications/2009-fdic-federal-register-publications-and-public-comments": (
            200,
            _fixture("index_2009_4col.html").encode(),
            {"Content-Type": "text/html"},
        ),
        "/federal-register-publications/comments-rin-3064-ag35-november-4-2026": (
            200,
            _fixture("comments_2024_form_letters.html").encode(),
            {"Content-Type": "text/html"},
        ),
        # Simulate legacy 2020 & 2009 redirects to canonical URLs!
        "/resources/regulations/federal-register-publications/2020/2020-temporary-asset-thresholds-3064-af67.html": (
            301,
            b"",
            {"Location": "https://www.fdic.gov/federal-register-publications/fdic-federal-register-citations-8739"},
        ),
        "/federal-register-publications/fdic-federal-register-citations-8739": (
            200,
            _fixture("comments_2026_meetings.html").encode(),
            {"Content-Type": "text/html"},
        ),
        "/resources/regulations/federal-register-publications/2009/09comad49.html": (
            301,
            b"",
            {"Location": "https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad49"},
        ),
        "/federal-register-publications/comments-rin-3064-ad49": (
            200,
            _fixture("comments_2009_legacy_forms.html").encode(),
            {"Content-Type": "text/html"},
        ),
        # Extensionless /media/173756 returns PDF bytes!
        "/media/173756": (200, b"%PDF-1.6 Form letter B text", {"Content-Type": "application/pdf"}),
    }

    hits: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        hits.append(path)
        if path in routes:
            code, content, hdrs = routes[path]
            return httpx.Response(code, content=content, headers=hdrs)
        if path.endswith(".pdf") or "rin-3064" in path:
            return httpx.Response(200, content=b"%PDF-1.4 sample body", headers={"Content-Type": "application/pdf"})
        return httpx.Response(404)

    def make_reader(known: fdic.FdicKnownState, state: dict) -> fdic.FdicRulemakingsReader:
        return fdic.FdicRulemakingsReader(
            client=fdic.FdicRulemakingsClient(delay=0.0, transport=httpx.MockTransport(handler)),
            known=known,
            state=state,
            today=date(2026, 12, 25),
            pdf_extractor=lambda raw: (raw.decode("latin-1"), "ok"),
        )

    # --- Run 1: full 2009-2026 crawl ---
    priors1 = {name: bfdic._prior(tmp_path, name) for name in bfdic.OUTPUTS}
    _, state1 = bfdic._load_state(tmp_path)
    build1 = bfdic.build_fdic_rulemakings(tmp_path, reader=make_reader(bfdic._known(priors1), state1))
    assert build1.error is None

    # Shared comments_url (2026-22495 + 2026-24242) must only be fetched ONCE!
    assert hits.count("/federal-register-publications/comments-rin-3064-ag35-november-4-2026") == 1

    con = duckdb.connect()
    try:
        # Exact DuckDB schema parity with data_dictionary.DERIVED_SCHEMAS
        for table_name, filename in (
            ("fdic_rulemakings", bfdic.RULEMAKINGS_OUTPUT),
            ("fdic_comments", bfdic.COMMENTS_OUTPUT),
        ):
            desc = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{(tmp_path / filename).as_posix()}')").fetchall()
            assert [(r[0], r[1]) for r in desc] == dd.DERIVED_SCHEMAS[table_name]

        # Shared AG35 comment page counts appear on BOTH 2026-22495 and 2026-24242 without duplicating comment rows!
        ag35_rules = con.execute(
            f"""
            SELECT publication_id, comment_page_id, comment_count, meeting_memo_count,
                   form_letter_type_count, form_letter_total
            FROM read_parquet('{(tmp_path / bfdic.RULEMAKINGS_OUTPUT).as_posix()}')
            WHERE publication_id IN ('2026-22495', '2026-24242')
            ORDER BY publication_id
            """
        ).fetchall()
        assert ag35_rules == [
            ("2026-22495", "comments-rin-3064-ag35-november-4-2026", 2, 1, 2, 327),
            ("2026-24242", "comments-rin-3064-ag35-november-4-2026", 2, 1, 2, 327),
        ]

        # Redirected 2020 row normalized to canonical comment_page_id and got exact counts + summary!
        r20 = con.execute(
            f"""
            SELECT comment_page_id, comments_last_updated, comment_count, meeting_memo_count
            FROM read_parquet('{(tmp_path / bfdic.RULEMAKINGS_OUTPUT).as_posix()}')
            WHERE publication_id = '2020-26138'
            """
        ).fetchone()
        assert r20 == ("fdic-federal-register-citations-8739", "2026-12-03", 3, 1)

        # Extensionless /media/173756 had format resolved to "pdf" and text extracted!
        media_row = con.execute(
            f"""
            SELECT document_format, text_extraction_status, text_content
            FROM read_parquet('{(tmp_path / bfdic.COMMENTS_OUTPUT).as_posix()}')
            WHERE document_url = 'https://www.fdic.gov/media/173756'
            """
        ).fetchone()
        assert media_row is not None
        assert media_row[0] == "pdf"
        assert media_row[1] == "ok"
        assert "Form letter B text" in media_row[2]
    finally:
        con.close()

    st1 = json.loads(build1.state_file.read_text(encoding="utf-8"))
    assert st1["comment_parser_version"] == fdic.COMMENT_PARSER_VERSION
    assert st1["years_indexed"] == [2009, 2020, 2025]
    assert "comments-rin-3064-ad49" in st1["comment_pages_crawled"]
    assert st1["comment_page_parser_versions"]["comments-rin-3064-ad49"] == fdic.COMMENT_PARSER_VERSION

    # --- Run 2: incremental refresh skips historical 2009/2020 archive & comment pages, preserves /media/173756 text ---
    hits.clear()
    priors2 = {name: bfdic._prior(tmp_path, name) for name in bfdic.OUTPUTS}
    _, state2 = bfdic._load_state(tmp_path)
    build2 = bfdic.build_fdic_rulemakings(tmp_path, reader=make_reader(bfdic._known(priors2), state2))
    assert build2.error is None

    # Historical years 2020 & 2009 were NOT re-fetched; /media/173756 was NOT re-downloaded!
    assert "/federal-register-publications/2020-fdic-federal-register-publications-and-public-comments" not in hits
    assert "/federal-register-publications/2009-fdic-federal-register-publications-and-public-comments" not in hits
    assert "/media/173756" not in hits

    con = duckdb.connect()
    try:
        # Format ("pdf") and text_content on /media/173756 survived the active AG35 comment page refresh!
        media_row2 = con.execute(
            f"""
            SELECT document_format, text_extraction_status, text_content
            FROM read_parquet('{(tmp_path / bfdic.COMMENTS_OUTPUT).as_posix()}')
            WHERE document_url = 'https://www.fdic.gov/media/173756'
            """
        ).fetchone()
        assert media_row2 == ("pdf", "ok", "%PDF-1.6 Form letter B text")
    finally:
        con.close()


def test_rollup_publishes_tables_before_state_and_skips_state_on_publish_error(tmp_path, monkeypatch):
    from spicy_regs.pipelines.rollups import fdic_rulemakings as rollup_mod

    t1 = tmp_path / "fdic_rulemakings.parquet"
    t2 = tmp_path / "fdic_comments.parquet"
    st = tmp_path / "crawl_state" / "fdic_rulemakings.json"
    st.parent.mkdir(parents=True, exist_ok=True)
    for f in (t1, t2, st):
        f.write_text("x", encoding="utf-8")

    events: list[str] = []
    monkeypatch.setattr(
        rollup_mod,
        "build_fdic_rulemakings",
        lambda *args, **kwargs: bfdic.FdicRulemakingsBuild(tables=[t1, t2], state_file=st, error=None),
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

    FdicRulemakingsRollup(output_dir=tmp_path, skip_upload=False).run()
    assert events == ["publish:fdic_rulemakings", "publish:fdic_comments", f"state:{bfdic.STATE_KEY}"]

    events.clear()

    def boom(path, table_name, *, ingested_at=None):
        events.append(f"publish:{table_name}")
        if table_name == "fdic_comments":
            raise RuntimeError("r2 outage")

    monkeypatch.setattr(rollup_mod.immutable_publish, "publish_table_generation", boom)
    with pytest.raises(RuntimeError, match="r2 outage"):
        FdicRulemakingsRollup(output_dir=tmp_path, skip_upload=False).run()
    assert events == ["publish:fdic_rulemakings", "publish:fdic_comments"]


# --------------------------------------------------------------------------- #
# Legacy parser regression tests (mixed tables, form letters, pagination,
# soft-404 PDFs, and comment_parser_version automatic re-parse)
# --------------------------------------------------------------------------- #


def test_parse_comments_mixed_header_breadcrumb_and_nested_tables_8881():
    parsed = fdic.parse_comments_page(
        _fixture("comments_2012_mixed_8881.html"),
        comments_url="https://www.fdic.gov/federal-register-publications/fdic-federal-register-citations-8881",
        publication_id="2012-16757",
    )
    # Breadcrumb table must not emit any bogus rows; RIN recovered from preamble outside nested table.
    assert len(parsed.comments) == 8
    assert all(c["rin"] == "3064-AD95" for c in parsed.comments)
    assert not any("Home" in (c["commenter_name"] or "") for c in parsed.comments)

    by_num = {c["comment_number"]: c for c in parsed.comments}
    # Regular commenters (including names containing "Stafford") stay Public Comment.
    assert by_num[1]["comment_type"] == "Public Comment"
    assert by_num[842]["comment_type"] == "Public Comment"
    assert by_num[21]["comment_type"] == "Public Comment"
    # True staff disclosures become Meeting Memorandum.
    assert by_num[37]["comment_type"] == "Meeting Memorandum"
    assert by_num[35]["comment_type"] == "Meeting Memorandum"
    # Form letters with trailing parenthesized counts extract exact counts.
    assert (by_num[452]["comment_type"], by_num[452]["submission_count"]) == ("Form Letter", 78)
    assert (by_num[453]["comment_type"], by_num[453]["submission_count"]) == ("Form Letter", 178)
    assert (by_num[68]["comment_type"], by_num[68]["submission_count"]) == ("Form Letter", 22)


def test_parse_comments_stacked_headers_vs_midtable_divider():
    # Stacked <th>Forms</th> + <th>Submitted By</th> + <th>Staff Disclosures</th> (0 data rows between them).
    parsed_ad56 = fdic.parse_comments_page(
        _fixture("comments_2011_stacked_ad56.html"),
        comments_url="https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad56",
        publication_id="2011-08401",
    )
    assert len(parsed_ad56.comments) == 8
    by_url_tail = {c["document_url"].rsplit("/", 1)[-1]: c for c in parsed_ad56.comments}

    assert (
        by_url_tail["11formletterad56.pdf"]["comment_type"],
        by_url_tail["11formletterad56.pdf"]["submission_count"],
    ) == (
        "Form Letter",
        8631,
    )
    assert (by_url_tail["11formno2ad56.pdf"]["comment_type"], by_url_tail["11formno2ad56.pdf"]["submission_count"]) == (
        "Form Letter",
        2485,
    )
    assert by_url_tail["11c01ad56.pdf"]["comment_type"] == "Public Comment"
    assert by_url_tail["11c02ad56.pdf"]["comment_type"] == "Public Comment"
    assert by_url_tail["11c03ad56.pdf"]["comment_type"] == "Meeting Memorandum"
    assert by_url_tail["11c04ad56.pdf"]["comment_type"] == "Meeting Memorandum"
    # Trailing unnumbered Memo 1 / Memo 4 after numbered rows must be Meeting Memorandum, NOT Form Letter!
    assert by_url_tail["11cmeeting26ad74.pdf"]["comment_type"] == "Meeting Memorandum"
    assert by_url_tail["11cmeeting29ad74.pdf"]["comment_type"] == "Meeting Memorandum"

    # Stacked <th>Submitted By</th> + <th>Staff Disclosures</th> (ad70/ad79/call_reports style).
    stacked_html = """
    <html><body><main><table>
      <thead><tr><th>Submitted By</th></tr><tr><th>Staff Disclosures</th></tr></thead>
      <tbody>
        <tr><td>01. <a href="/2011/c1.pdf">Chris Barnard - PDF</a></td></tr>
        <tr><td>03. <a href="/2011/c3.pdf">FDIC staff met with the Ford Motor Credit Company - PDF</a></td></tr>
        <tr><td><a href="/2011/m1.pdf">Staff meeting with Morgan Stanley - PDF</a></td></tr>
        <tr><td><a href="/2011/m2.pdf">Memo 01. Meeting with ABA - PDF</a></td></tr>
      </tbody>
    </table></main></body></html>
    """
    parsed_stacked = fdic.parse_comments_page(
        stacked_html,
        comments_url="https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad79",
        publication_id="2011-12345",
    )
    assert [(c["comment_type"], c["comment_number"]) for c in parsed_stacked.comments] == [
        ("Public Comment", 1),
        ("Meeting Memorandum", 3),
        ("Meeting Memorandum", None),
        ("Meeting Memorandum", None),
    ]

    # Real mid-table <th>Staff Disclosures</th> AFTER data rows (8808) switches the section cleanly.
    parsed_8808 = fdic.parse_comments_page(
        _fixture("comments_2016_midtable_8808.html"),
        comments_url="https://www.fdic.gov/federal-register-publications/fdic-federal-register-citations-8808",
        publication_id="2016-11548",
    )
    assert [(c["comment_type"], c["comment_number"]) for c in parsed_8808.comments] == [
        ("Public Comment", 1),
        ("Public Comment", 2),
        ("Meeting Memorandum", 1),
        ("Meeting Memorandum", 2),
    ]


@pytest.mark.parametrize(
    ("text", "expected_type", "expected_count"),
    [
        ("Standard Letter no. 1 (6,225 comments)", "Form Letter", 6225),
        ("Standard Letter no. 2 - Members of the Community Bankers of Illinois (483 comments)", "Form Letter", 483),
        ("Standard Letter No 1 - Tough Regulations (3190 comments)", "Form Letter", 3190),
        ("Safety Index (Form Letter) - PDF (total received: 8631 letters)", "Form Letter", 8631),
        ("Form Letter from Americans for Financial Reform - PDF (total received: 2485 letters)", "Form Letter", 2485),
        ("Form Letter - PDF (78 comments)", "Form Letter", 78),
        ("Form letter - PDF (15,845 received)", "Form Letter", 15845),
        ("Form letter from Americans for Financial Reform - PDF (603 received)", "Form Letter", 603),
        ("Form letter from 9,724 commenters", "Form Letter", 9724),
        ("Form Letter A from approximately 3,500 commenters", "Form Letter", 3500),
        ("Form Letter A from 45 individuals and organizations", "Form Letter", 45),
        ("Form Letter A from 34 Employees of Farmers State Bank", "Form Letter", 34),
        ("Form Letter from 557 Community Bankers, Retired Banker, & Trade Assn. Executive", "Form Letter", 557),
        ("Form Letter A with 27 additional commenters", "Form Letter", 28),
        ("Form Letter A with 7 commenters", "Form Letter", 7),
        ("River City Housing, Rebecca Roehrig and 28 other Form Letters", "Form Letter", 29),
        ("Appraisals Form Letter (91 similar letters received)", "Form Letter", 91),
        ("Form Letter - Extension Request (26 comments)", "Form Letter", 26),
        (
            "Comments from participants in the Neighborhood Assistance Corporation of America's "
            "Homeownership Program - PDF (515 comments)",
            "Form Letter",
            515,
        ),
        (
            "National Association of Realtors, Ron Phipps - PDF (13,254 Letters Received Supporting NAR position)",
            "Form Letter",
            13254,
        ),
        ("ICBA comment letters from 45 bankers", "Form Letter", 45),
        ("152 comment letters from individuals and banks", "Form Letter", 152),
        ("California Mortgage Bankers Association (11 letters)", "Form Letter", 11),
        ("Bank owned life insurance - PDF (13 received)", "Form Letter", 13),
        ("Form Letter 2 - PDF (78)", "Form Letter", 78),
        ("Form Letter 1 (22)", "Form Letter", 22),
        # Negative controls: multi-signatory joint letters, years, RINs, repeat commenter numbers.
        ("15 trade associations representing community banks", "Public Comment", 1),
        ("American Bankers Association and 40 other trade associations", "Public Comment", 1),
        ("Representative Andy Barr and 100 other members of Congress", "Public Comment", 1),
        ("Brittney C. Boyd, Cold Blood and Steel Consulting (2)", "Public Comment", 1),
        ("State Association Alliance (49) State Bankers", "Public Comment", 1),
        ("ANHD Sign On Member Organizations and Community Partners (29)", "Public Comment", 1),
        ("Community Bankers Association (2011)", "Public Comment", 1),
        ("RIN 3064-AD95 Commenter", "Public Comment", 1),
        ("Operation HOPE, John Hope Bryant (Statements Testimonials Received Not Included)", "Public Comment", 1),
        ("Private Equity Commenters", "Public Comment", 1),
    ],
)
def test_legacy_form_letter_count_patterns_and_negative_cases(text, expected_type, expected_count):
    assert fdic._detect_form_letter_and_count(text, "Public Comment") == (expected_type, expected_count)


def test_parse_and_follow_paginated_comment_subpages_ad35():
    p1 = fdic.parse_comments_page(
        _fixture("comments_2009_paginated_ad35_p1.html"),
        comments_url="https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad35",
        publication_id="fdic-2009-ad35",
    )
    # Pagination links collected into extra_page_urls instead of bogus "Page 2" comment rows.
    assert p1.extra_page_urls == [
        "https://www.fdic.gov/resources/regulations/federal-register-publications/2009/09compage2ad35.html"
    ]
    assert len(p1.comments) == 4
    assert not any("Page 2" in (c["commenter_name"] or "") for c in p1.comments)
    # Standard Letter no. 2 broken double-<a> collapsed cleanly with count=483!
    sl2 = [c for c in p1.comments if "Standard Letter no. 2" in (c["commenter_name"] or "")][0]
    assert sl2["comment_type"] == "Form Letter"
    assert sl2["submission_count"] == 483
    assert sl2["document_url"].endswith("/09cform2ad35.pdf")

    # End-to-end reader crawl follows Page 2 (via redirect) and merges under parent comment_page_id without looping!
    hits: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        hits.append(path)
        if path == "/federal-register-publications":
            return httpx.Response(200, text="<html><body><main><table><tbody></tbody></table></main></body></html>")
        if path == "/federal-register-publications/publication-archive":
            return httpx.Response(
                200,
                text='<a href="/federal-register-publications/2009-fdic-federal-register-publications-and-public-comments">2009</a>',
            )
        if path == "/federal-register-publications/2009-fdic-federal-register-publications-and-public-comments":
            return httpx.Response(
                200,
                text=(
                    "<html><body><main><table><tbody><tr>"
                    "<td>03/04/09</td><td>Assessments RIN 3064-AD35 Interim Rule</td>"
                    '<td><a href="/regulations/laws/federal/2009/09interimad35.pdf">PDF</a></td>'
                    '<td><a href="/resources/regulations/federal-register-publications/2009/09comad35.html">Read Comments</a></td>'
                    "</tr></tbody></table></main></body></html>"
                ),
            )
        if path == "/resources/regulations/federal-register-publications/2009/09comad35.html":
            return httpx.Response(
                301, headers={"Location": "https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad35"}
            )
        if path == "/federal-register-publications/comments-rin-3064-ad35":
            return httpx.Response(200, text=_fixture("comments_2009_paginated_ad35_p1.html"))
        if path == "/resources/regulations/federal-register-publications/2009/09compage2ad35.html":
            return httpx.Response(
                301, headers={"Location": "https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad35-0"}
            )
        if path == "/federal-register-publications/comments-rin-3064-ad35-0":
            return httpx.Response(200, text=_fixture("comments_2009_paginated_ad35_p2.html"))
        return httpx.Response(404)

    reader = fdic.FdicRulemakingsReader(
        client=fdic.FdicRulemakingsClient(delay=0.0, transport=httpx.MockTransport(handler)),
        today=date(2026, 12, 26),
        max_document_fetches=0,
    )
    records = list(reader.iter_records())
    comments = [r for r in records if r["kind"] == "comment"]
    assert len(comments) == 6
    assert {c["comment_page_id"] for c in comments} == {"comments-rin-3064-ad35"}
    assert {c["comments_url"] for c in comments} == {
        "https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad35"
    }
    assert {c["comment_number"] for c in comments} == {None, 1, 9, 500, 541}
    # Page 1 was NOT re-fetched from Page 2's back-link (cycle guard via visited_subpages + url_redirects).
    assert hits.count("/federal-register-publications/comments-rin-3064-ad35") == 1
    assert hits.count("/federal-register-publications/comments-rin-3064-ad35-0") == 1


def test_pdf_returning_html_404_and_soft_404_never_corrupts_format_or_text():
    # Helper itself refuses to downgrade explicit .pdf to html on error responses.
    assert (
        fdic.infer_document_format(
            "https://www.fdic.gov/resources/regulations/federal-register-publications/2016/2016_staff-001.pdf",
            content_type="text/html; charset=UTF-8",
        )
        == "pdf"
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/federal-register-publications":
            return httpx.Response(200, text="<html><body><main><table><tbody></tbody></table></main></body></html>")
        if request.url.path == "/federal-register-publications/publication-archive":
            return httpx.Response(
                200,
                text='<a href="/federal-register-publications/2025-fdic-federal-register-publications-and-public-comments">2025</a>',
            )
        if (
            request.url.path
            == "/federal-register-publications/2025-fdic-federal-register-publications-and-public-comments"
        ):
            return httpx.Response(200, text="<html><body><main><table><tbody></tbody></table></main></body></html>")
        if request.url.path == "/real-404.pdf":
            return httpx.Response(
                404,
                text="<html><head><title>Page not found | FDIC.gov</title></head><body>404</body></html>",
                headers={"Content-Type": "text/html; charset=UTF-8"},
            )
        if request.url.path == "/soft-404.pdf":
            return httpx.Response(
                200,
                text="<!DOCTYPE html><html><head><title>Page not found | FDIC.gov</title></head><body>Missing</body></html>",
                headers={"Content-Type": "text/html; charset=UTF-8"},
            )
        if request.url.path == "/html-error.pdf":
            return httpx.Response(
                200,
                text="<!DOCTYPE html><html><head><title>FDIC Home</title></head><body>Redirected</body></html>",
                headers={"Content-Type": "text/html; charset=UTF-8"},
            )
        if request.url.path == "/real.pdf":
            return httpx.Response(
                200, content=b"%PDF-1.4 Real comment text", headers={"Content-Type": "application/pdf"}
            )
        return httpx.Response(404)

    known = fdic.FdicKnownState(
        pending_documents=[
            fdic.PendingFdicDocument(
                comment_id=f"p::{name}",
                comment_page_id="p",
                publication_id="pub-1",
                rin="3064-AE44",
                comments_url="https://www.fdic.gov/federal-register-publications/p",
                comment_number=idx,
                comment_type="Meeting Memorandum",
                commenter_name=name,
                submission_count=1,
                document_url=f"https://www.fdic.gov/{name}",
                document_format="pdf",
                source_year=2016,
            )
            for idx, name in enumerate(["real-404.pdf", "soft-404.pdf", "html-error.pdf", "real.pdf"], 1)
        ]
    )
    reader = fdic.FdicRulemakingsReader(
        client=fdic.FdicRulemakingsClient(delay=0.0, transport=httpx.MockTransport(handler)),
        known=known,
        state={"years_indexed": [2025]},
        today=date(2026, 12, 26),
        pdf_extractor=lambda raw: (raw.decode("latin-1"), "ok"),
    )
    docs = {r["comment_id"]: r for r in reader.iter_records() if r["kind"] == "comment"}

    assert (docs["p::real-404.pdf"]["document_format"], docs["p::real-404.pdf"]["text_extraction_status"]) == (
        "pdf",
        "not_found",
    )
    assert docs["p::real-404.pdf"]["text_content"] is None

    assert (docs["p::soft-404.pdf"]["document_format"], docs["p::soft-404.pdf"]["text_extraction_status"]) == (
        "pdf",
        "not_found",
    )
    assert docs["p::soft-404.pdf"]["text_content"] is None

    assert (docs["p::html-error.pdf"]["document_format"], docs["p::html-error.pdf"]["text_extraction_status"]) == (
        "pdf",
        "error",
    )
    assert docs["p::html-error.pdf"]["text_content"] is None

    assert (docs["p::real.pdf"]["document_format"], docs["p::real.pdf"]["text_extraction_status"]) == ("pdf", "ok")
    assert "Real comment text" in docs["p::real.pdf"]["text_content"]


def test_comment_parser_version_triggers_recrawl_and_repairs_prior_parquet(tmp_path, monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq

    monkeypatch.setattr(bfdic.r2, "download", lambda key, dest: False)

    # Seed v1 prior Parquet tables + v1 crawl state (no comment_page_parser_versions -> defaults to v1).
    prior_rules = [
        bfdic._shape_rulemaking(
            {
                "publication_id": "2011-08401",
                "source_year": 2011,
                "publication_date": "2011-04-14",
                "title": "Incentive-Based Compensation Arrangements",
                "rin": "3064-AD56",
                "comment_page_id": "comments-rin-3064-ad56",
                "comments_url": "https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad56",
            },
            "2026-12-25T00:00:00Z",
        ),
        bfdic._shape_rulemaking(
            {
                "publication_id": "fdic-2009-ad35",
                "source_year": 2009,
                "publication_date": "2009-03-04",
                "title": "Assessments",
                "rin": "3064-AD35",
                "comment_page_id": "comments-rin-3064-ad35",
                "comments_url": "https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad35",
            },
            "2026-12-25T00:00:00Z",
        ),
    ]
    pq.write_table(
        pa.Table.from_pylist(prior_rules, schema=bfdic.RULEMAKING_SCHEMA),
        tmp_path / bfdic.RULEMAKINGS_OUTPUT,
    )

    prior_comments = [
        # Previously misclassified as Meeting Memorandum WITH real extracted PDF text (must preserve text, fix type!).
        bfdic._shape_comment(
            {
                "comment_id": "comments-rin-3064-ad56::2011/11c01ad56.pdf",
                "comment_page_id": "comments-rin-3064-ad56",
                "publication_id": "2011-08401",
                "rin": "3064-AD56",
                "comments_url": "https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad56",
                "comment_number": 1,
                "comment_type": "Meeting Memorandum",
                "commenter_name": "U.S. Senators Robert Menendez, Jeff Merkley, & Frank Lautenberg",
                "submission_count": 1,
                "document_url": "https://www.fdic.gov/regulations/laws/federal/2011/11c01ad56.pdf",
                "document_format": "pdf",
                "text_content": "Preserved senator comment text",
                "text_extraction_status": "ok",
            },
            "2026-12-25T00:00:00Z",
        ),
        # Previously misclassified as Meeting Memorandum AND still pending PDF extraction
        # (Phase 3 must NOT overwrite Phase 2's repaired comment_type!).
        bfdic._shape_comment(
            {
                "comment_id": "comments-rin-3064-ad56::2011/11c02ad56.pdf",
                "comment_page_id": "comments-rin-3064-ad56",
                "publication_id": "2011-08401",
                "rin": "3064-AD56",
                "comments_url": "https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad56",
                "comment_number": 2,
                "comment_type": "Meeting Memorandum",
                "commenter_name": "Chris Barnard",
                "submission_count": 1,
                "document_url": "https://www.fdic.gov/regulations/laws/federal/2011/11c02ad56.pdf",
                "document_format": "pdf",
                "text_content": None,
                "text_extraction_status": None,
            },
            "2026-12-25T00:00:00Z",
        ),
        # Previously missed Form Letter count (had submission_count=1 -> must become 8631!).
        bfdic._shape_comment(
            {
                "comment_id": "comments-rin-3064-ad56::2011/11formletterad56.pdf",
                "comment_page_id": "comments-rin-3064-ad56",
                "publication_id": "2011-08401",
                "rin": "3064-AD56",
                "comments_url": "https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad56",
                "comment_number": None,
                "comment_type": "Form Letter",
                "commenter_name": "Safety Index (Form Letter) - PDF (total received: 8631 letters)",
                "submission_count": 1,
                "document_url": "https://www.fdic.gov/regulations/laws/federal/2011/11formletterad56.pdf",
                "document_format": "pdf",
                "text_content": "Safety index letter body",
                "text_extraction_status": "ok",
            },
            "2026-12-25T00:00:00Z",
        ),
        # Previously mis-tagged .pdf URL with bogus extracted HTML error-page text (must drop bogus text!).
        bfdic._shape_comment(
            {
                "comment_id": "comments-rin-3064-ad56::2011/11cmeeting26ad74.pdf",
                "comment_page_id": "comments-rin-3064-ad56",
                "publication_id": "2011-08401",
                "rin": "3064-AD56",
                "comments_url": "https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad56",
                "comment_number": None,
                "comment_type": "Meeting Memorandum",
                "commenter_name": "Memo 1. Meeting with Mercer",
                "submission_count": 1,
                "document_url": "https://www.fdic.gov/regulations/laws/federal/2011/11cmeeting26ad74.pdf",
                "document_format": "html",
                "text_content": "Page not found | FDIC.gov",
                "text_extraction_status": "ok",
            },
            "2026-12-25T00:00:00Z",
        ),
        # Previously emitted bogus "Page 2" row on ad35 (must be pruned after complete re-crawl!).
        bfdic._shape_comment(
            {
                "comment_id": "comments-rin-3064-ad35::2009/09compage2ad35.html",
                "comment_page_id": "comments-rin-3064-ad35",
                "publication_id": "fdic-2009-ad35",
                "rin": "3064-AD35",
                "comments_url": "https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad35",
                "comment_number": None,
                "comment_type": "Public Comment",
                "commenter_name": "Page 2",
                "submission_count": 1,
                "document_url": "https://www.fdic.gov/resources/regulations/federal-register-publications/2009/09compage2ad35.html",
                "document_format": "html",
                "text_content": None,
                "text_extraction_status": None,
            },
            "2026-12-25T00:00:00Z",
        ),
    ]
    pq.write_table(
        pa.Table.from_pylist(prior_comments, schema=bfdic.COMMENT_SCHEMA),
        tmp_path / bfdic.COMMENTS_OUTPUT,
    )

    state_file = tmp_path / bfdic.STATE_KEY
    state_file.parent.mkdir(parents=True, exist_ok=True)
    state_file.write_text(
        json.dumps(
            {
                "years_indexed": [2009, 2011, 2025],
                "comment_pages_crawled": ["comments-rin-3064-ad35", "comments-rin-3064-ad56"],
                "url_redirects": {},
            }
        ),
        encoding="utf-8",
    )

    hits: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        hits.append(path)
        if path in (
            "/federal-register-publications",
            "/federal-register-publications/2025-fdic-federal-register-publications-and-public-comments",
        ):
            return httpx.Response(200, text="<html><body><main><table><tbody></tbody></table></main></body></html>")
        if path == "/federal-register-publications/publication-archive":
            return httpx.Response(
                200,
                text='<a href="/federal-register-publications/2025-fdic-federal-register-publications-and-public-comments">2025</a>',
            )
        if path == "/federal-register-publications/comments-rin-3064-ad56":
            return httpx.Response(200, text=_fixture("comments_2011_stacked_ad56.html"))
        if path == "/federal-register-publications/comments-rin-3064-ad35":
            return httpx.Response(200, text=_fixture("comments_2009_paginated_ad35_p1.html"))
        if path == "/resources/regulations/federal-register-publications/2009/09compage2ad35.html":
            return httpx.Response(200, text=_fixture("comments_2009_paginated_ad35_p2.html"))
        if path == "/resources/regulations/federal-register-publications/2009/09comad35.html":
            return httpx.Response(
                301, headers={"Location": "https://www.fdic.gov/federal-register-publications/comments-rin-3064-ad35"}
            )
        if path.endswith("11cmeeting26ad74.pdf"):
            return httpx.Response(
                404,
                text="<html><head><title>Page not found | FDIC.gov</title></head></html>",
                headers={"Content-Type": "text/html; charset=UTF-8"},
            )
        if path.endswith(".pdf"):
            return httpx.Response(200, content=b"%PDF-1.4 fresh pdf body", headers={"Content-Type": "application/pdf"})
        return httpx.Response(404)

    def make_reader(known: fdic.FdicKnownState, state: dict) -> fdic.FdicRulemakingsReader:
        return fdic.FdicRulemakingsReader(
            client=fdic.FdicRulemakingsClient(delay=0.0, transport=httpx.MockTransport(handler)),
            known=known,
            state=state,
            today=date(2026, 12, 26),
            pdf_extractor=lambda raw: (raw.decode("latin-1"), "ok"),
        )

    # Run 1: v1 state triggers automatic re-crawl of BOTH historical pages!
    priors1 = {name: bfdic._prior(tmp_path, name) for name in bfdic.OUTPUTS}
    _, state1 = bfdic._load_state(tmp_path)
    build1 = bfdic.build_fdic_rulemakings(tmp_path, reader=make_reader(bfdic._known(priors1), state1))
    assert build1.error is None
    assert "/federal-register-publications/comments-rin-3064-ad56" in hits
    assert "/federal-register-publications/comments-rin-3064-ad35" in hits
    assert "/resources/regulations/federal-register-publications/2009/09compage2ad35.html" in hits

    con = duckdb.connect()
    try:
        rows = {
            r[0]: r[1:]
            for r in con.execute(
                f"""
                SELECT comment_id, comment_type, submission_count, document_format,
                       text_extraction_status, text_content
                FROM read_parquet('{(tmp_path / bfdic.COMMENTS_OUTPUT).as_posix()}')
                """
            ).fetchall()
        }
        # 1. Previously extracted real PDF text preserved, comment_type repaired!
        assert rows["comments-rin-3064-ad56::2011/11c01ad56.pdf"] == (
            "Public Comment",
            1,
            "pdf",
            "ok",
            "Preserved senator comment text",
        )
        # 2. Previously pending row got Phase 3 text extraction AND kept Phase 2's repaired Public Comment type!
        assert rows["comments-rin-3064-ad56::2011/11c02ad56.pdf"][:4] == ("Public Comment", 1, "pdf", "ok")
        # 3. Form letter submission_count upgraded 1 -> 8631 while preserving cached PDF text!
        assert rows["comments-rin-3064-ad56::2011/11formletterad56.pdf"] == (
            "Form Letter",
            8631,
            "pdf",
            "ok",
            "Safety index letter body",
        )
        # 4. Mis-tagged .pdf row dropped bogus HTML text, restored format='pdf', and recorded 'not_found'!
        assert rows["comments-rin-3064-ad56::2011/11cmeeting26ad74.pdf"] == (
            "Meeting Memorandum",
            1,
            "pdf",
            "not_found",
            None,
        )
        # 5. Bogus "Page 2" row was pruned AND Page 2's real comments (500, 541) landed under parent page!
        assert "comments-rin-3064-ad35::2009/09compage2ad35.html" not in rows
        assert "comments-rin-3064-ad35::2009/09c500ad35.pdf" in rows
        assert rows["comments-rin-3064-ad35::2009/09c541ad35.pdf"][:2] == ("Form Letter", 10)

        # 6. Parent fdic_rulemakings counts recomputed accurately!
        rule_counts = {
            r[0]: r[1:]
            for r in con.execute(
                f"""
                SELECT publication_id, comment_count, meeting_memo_count, form_letter_type_count, form_letter_total
                FROM read_parquet('{(tmp_path / bfdic.RULEMAKINGS_OUTPUT).as_posix()}')
                """
            ).fetchall()
        }
        assert rule_counts["2011-08401"] == (2, 4, 2, 11116)
        assert rule_counts["fdic-2009-ad35"] == (2, 0, 4, 6778)
    finally:
        con.close()

    # Run 2: v2 state skips BOTH historical pages (no redundant re-crawl!).
    hits.clear()
    priors2 = {name: bfdic._prior(tmp_path, name) for name in bfdic.OUTPUTS}
    _, state2 = bfdic._load_state(tmp_path)
    assert state2["comment_page_parser_versions"]["comments-rin-3064-ad56"] == fdic.COMMENT_PARSER_VERSION
    assert state2["comment_page_parser_versions"]["comments-rin-3064-ad35"] == fdic.COMMENT_PARSER_VERSION
    build2 = bfdic.build_fdic_rulemakings(tmp_path, reader=make_reader(bfdic._known(priors2), state2))
    assert build2.error is None
    assert "/federal-register-publications/comments-rin-3064-ad56" not in hits
    assert "/federal-register-publications/comments-rin-3064-ad35" not in hits


def test_fdic_client_skips_malformed_drupal_typo_urls():
    called: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        called.append(str(request.url))
        return httpx.Response(200, content=b"%PDF-1.4 ok")

    client = fdic.FdicRulemakingsClient(
        delay=0.0,
        transport=httpx.MockTransport(handler),
        sleep=lambda _s: None,
    )
    try:
        # Real Drupal editor typos observed on comments-rin-3064-ag31-august-12-2026 & legacy pages.
        for bad_url in (
            "https://media/195646",
            "https://Montgomery MSA, Alabama, Patti Adams - RIN 3064-AG31",
            "https://" + "a" * 70 + ".fdic.gov/file.pdf",
        ):
            data, ct, reason = client.get_document(bad_url)
            assert data is None
            assert ct is None
            assert reason == "error"
        assert called == []
    finally:
        client.close()


def test_shape_comment_scrubs_lone_surrogates_so_the_parquet_write_succeeds() -> None:
    import pyarrow as pa

    from spicy_regs.transforms.build_fdic_rulemakings import COMMENT_SCHEMA, _shape_comment

    row = _shape_comment(
        {
            "comment_id": "c1",
            "comment_page_id": "p1",
            "publication_id": "pub1",
            "comment_type": "comment",
            "text_content": "text from a bad ToUnicode map \udc8f\ud835 here",
            "text_extraction_status": "ok",
        },
        "2026-12-28T00:00:00Z",
    )
    assert row["text_content"] == "text from a bad ToUnicode map \ufffd\ufffd here"
    # Before the scrub, this raised UnicodeEncodeError ("surrogates not allowed").
    table = pa.Table.from_pylist([row], schema=COMMENT_SCHEMA)
    assert table.num_rows == 1
