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
    assert st1["years_indexed"] == [2009, 2020, 2025]
    assert "comments-rin-3064-ad49" in st1["comment_pages_crawled"]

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
