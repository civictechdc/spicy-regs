"""Hermetic unit tests for the PCAOB rulemaking & public-comment ingestion pipeline."""

from __future__ import annotations

import importlib
import json
from datetime import date
from pathlib import Path

import duckdb
import httpx
import pytest

from spicy_regs import data_dictionary as dd
from spicy_regs.pipelines.rollups.pcaob_rulemakings import PcaobRulemakingsRollup
from spicy_regs.sources import pcaob_rulemakings as pcaob

bpcaob = importlib.import_module("spicy_regs.transforms.build_pcaob_rulemakings")

FIXTURES = Path(__file__).parent / "fixtures" / "pcaob"


def _fixture(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


# --------------------------------------------------------------------------- #
# Pure helper tests
# --------------------------------------------------------------------------- #


def test_parse_pcaob_date_and_identifiers():
    assert pcaob.parse_pcaob_date("2026-11-19") == "2026-11-19"
    assert pcaob.parse_pcaob_date("Nov. 24, 2026") == "2026-11-24"
    assert pcaob.parse_pcaob_date("Jun. 7, 2023") == "2023-06-07"
    assert pcaob.parse_pcaob_date("May 15, 2007") == "2007-05-15"
    assert pcaob.parse_pcaob_date("Sept. 8, 2004") == "2004-09-08"
    assert pcaob.parse_pcaob_date("11/19/2026") == "2026-11-19"
    assert pcaob.parse_pcaob_date("not a date") is None

    assert pcaob.canonicalize_docket_id(
        "059", "https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/docket-059"
    ) == (
        "docket-059",
        "059",
    )
    assert pcaob.canonicalize_docket_id(
        "041", "https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/docket-41"
    ) == (
        "docket-041",
        "041",
    )
    assert pcaob.canonicalize_docket_id(
        "N/A", "https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/interim-standards"
    ) == ("interim-standards", None)
    assert pcaob.canonicalize_docket_id(
        "N/A", "https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/bylaws"
    ) == ("bylaws", None)

    assert pcaob.normalize_release_number("2003-09:") == "2003-09"
    assert pcaob.normalize_comment_round("Comment Letters (Proposed Rule)") == "Proposed Rule"
    assert (
        pcaob.normalize_comment_round("Comment Letters (Second Supplemental Request)") == "Second Supplemental Request"
    )
    assert (
        pcaob.normalize_comment_round(
            "Comment Letters (Release No. 2007-008), Proposed Rule for 3526 and 3523 Amendments"
        )
        == "Release No. 2007-008, Proposed Rule for 3526 and 3523 Amendments"
    )
    assert pcaob.normalize_comment_round("Comment Letters") == "Comment Letters"

    assert pcaob.extract_sec_release_numbers(
        "Release No. 34-48180A (Jul. 22, 2003) Release No. 34-48180 (Jul. 16, 2003)"
    ) == ["34-48180A", "34-48180"]
    assert pcaob.extract_sec_release_numbers("SEC 34-48755 (Nov. 7, 2003)") == ["34-48755"]


def test_make_comment_id_strips_sfvrsn_and_infers_format():
    id1 = pcaob.make_comment_id(
        "docket-059",
        "https://assets.pcaobus.org/pcaob-dev/docs/default-source/rulemaking/docket-059/1_stranger.pdf?sfvrsn=90d38dd_2",
        comment_round="Proposed Rule",
        comment_number=1,
        author="Thom Stranger",
        organization="Akram & Associates",
    )
    id2 = pcaob.make_comment_id(
        "docket-059",
        "https://assets.pcaobus.org/pcaob-dev/docs/default-source/rulemaking/docket-059/1_stranger.pdf?sfvrsn=9999999_9",
        comment_round="Proposed Rule",
        comment_number=1,
        author="Thom Stranger",
        organization="Akram & Associates",
    )
    assert id1 == id2 == "docket-059::docket-059/1_stranger.pdf"

    assert pcaob.infer_document_format("https://assets.pcaobus.org/a/1.pdf?sfvrsn=abc_2") == "pdf"
    assert pcaob.infer_document_format("https://assets.pcaobus.org/a/no-ext", link_class="with-pdf") == "pdf"
    assert pcaob.infer_document_format("https://assets.pcaobus.org/a/no-ext", content_type="application/pdf") == "pdf"
    assert pcaob.infer_document_format("https://assets.pcaobus.org/a/no-ext", magic=b"%PDF-1.7\n") == "pdf"


# --------------------------------------------------------------------------- #
# Page parser tests across docket eras & comment-page layouts
# --------------------------------------------------------------------------- #


def test_parse_dockets_index_handles_all_slug_styles():
    entries = pcaob.parse_dockets_index(_fixture("dockets_index.html"))
    assert len(entries) == 8
    by_id = {e["docket_id"]: e for e in entries}

    assert by_id["docket-059"]["docket_number"] == "059"
    assert by_id["docket-059"]["status"] == "Comment Period Open"
    assert by_id["docket-041"]["docket_number"] == "041"
    assert by_id["docket-041"]["docket_url"].endswith("/docket-41")
    assert by_id["docket-001"]["docket_url"].endswith("/docket-001-registration-system-for-public-accounting-firms")
    assert by_id["interim-standards"]["docket_number"] is None
    assert by_id["bylaws"]["docket_number"] is None

    with pytest.raises(pcaob.PcaobParseError):
        pcaob.parse_dockets_index("<html><body>no table</body></html>")


def test_parse_docket_page_variants():
    # Modern open docket (059)
    d59 = pcaob.parse_docket_page(
        _fixture("docket_059.html"),
        docket_url="https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/docket-059",
        docket_id="docket-059",
        docket_number="059",
    )
    assert d59.status == "Comment Period Open"
    assert d59.release_numbers == ["2026-009"]
    assert d59.sec_file_numbers == []
    assert d59.sec_release_numbers == []
    assert d59.first_release_date == "2026-11-19"
    assert d59.latest_release_date == "2026-11-19"
    assert d59.comments_urls == [
        "https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/docket-059/comment-letters"
    ]

    # Withdrawn docket with rich-text Kendo table & blank col 0 SEC release link (055)
    d55 = pcaob.parse_docket_page(
        _fixture("docket_055_withdrawn.html"),
        docket_url="https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/docket-055",
        docket_id="docket-055",
        docket_number="055",
    )
    assert d55.status == "Adopted, Withdrawn"
    assert d55.release_numbers == ["2024-013", "2024-003"]
    assert d55.sec_release_numbers == ["34-102399"]
    assert d55.first_release_date == "2024-04-09"
    assert d55.latest_release_date == "2025-02-11"
    assert len(d55.releases) == 3

    # Multi-nav SEC-approved docket (034): Comment Letters + Public Meeting Statements
    d34 = pcaob.parse_docket_page(
        _fixture("docket_034_multinav.html"),
        docket_url="https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/docket-034-auditing-standards-on-the-auditors-report-and-the-auditors-responsibilities-regarding-other-information-and-related-amendments",
        docket_id="docket-034",
        docket_number="034",
    )
    assert d34.status == "Approved by SEC"
    assert d34.release_numbers == ["2017-001", "2016-003", "2011-003"]
    assert d34.sec_file_numbers == ["PCAOB-2017-01"]
    assert d34.sec_release_numbers == ["34-81916"]
    assert d34.sec_approval_date == "2017-10-23"
    assert d34.first_release_date == "2011-06-21"
    assert d34.latest_release_date == "2017-07-19"
    assert len(d34.comments_urls) == 2
    assert d34.comments_urls[0].endswith("/comment-letters")
    assert d34.comments_urls[1].endswith("/public-meeting-statements")

    # Legacy 2003 docket (001): trailing colon in 2003-03:, two SEC Action releases
    d01 = pcaob.parse_docket_page(
        _fixture("docket_001_old.html"),
        docket_url="https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/docket-001-registration-system-for-public-accounting-firms",
        docket_id="docket-001",
        docket_number="001",
    )
    assert d01.sec_file_numbers == ["PCAOB-2003-03"]
    assert d01.release_numbers == ["2003-007", "2003-001"]
    assert d01.sec_release_numbers == ["34-48180A", "34-48180"]
    assert d01.sec_approval_date == "2003-07-22"
    assert d01.first_release_date == "2003-03-07"
    assert d01.latest_release_date == "2003-05-06"

    # Docket with no comment-letters subpage (050)
    d50 = pcaob.parse_docket_page(
        _fixture("docket_050_nocomments.html"),
        docket_url="https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/docket-050",
        docket_id="docket-050",
        docket_number="050",
    )
    assert d50.comments_url is None
    assert d50.comments_urls == []
    assert d50.sec_file_numbers == ["PCAOB-2023-01"]
    assert d50.sec_release_numbers == ["34-97514"]


def test_parse_comments_single_multiround_and_public_meeting_statements():
    c59 = pcaob.parse_comments_page(
        _fixture("comments_059_single.html"),
        comments_url="https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/docket-059/comment-letters",
        docket_id="docket-059",
        docket_number="059",
    )
    assert len(c59) == 3
    assert c59[0]["comment_number"] == 1
    assert c59[0]["comment_round"] == "Proposed Rule"
    assert c59[0]["author"] == "Thom Stranger, CPA, Audit Partner"
    assert c59[0]["organization"] == "Akram & Associates"
    assert c59[0]["comment_date"] == "2026-11-24"
    assert c59[0]["document_format"] == "pdf"
    # Blank author (firm-signed)
    assert c59[1]["comment_number"] == 4
    assert c59[1]["author"] is None
    assert c59[1]["organization"] == "Lilling & Company LLP"
    # Blank organization (individual)
    assert c59[2]["comment_number"] == 9
    assert c59[2]["author"] == "Gustavo Henrique Rodrigues Pessoa"
    assert c59[2]["organization"] is None

    # Multi-round comment letters where comment numbers restart at 1
    c_multi = pcaob.parse_comments_page(
        _fixture("comments_multiround.html"),
        comments_url="https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/docket-034/comment-letters",
        docket_id="docket-034",
        docket_number="034",
    )
    assert len(c_multi) == 3
    assert c_multi[0]["comment_round"] == "Reproposed Rule"
    assert c_multi[0]["comment_number"] == 1
    assert c_multi[1]["comment_round"] == "Release No. 2007-008, Proposed Rule for 3526 and 3523 Amendments"
    assert c_multi[1]["comment_number"] == 1
    assert c_multi[0]["comment_id"] != c_multi[1]["comment_id"]
    assert "Withdrawn" in c_multi[2]["author"]

    # Public Meeting Statements (Name | Title | Organization | Date)
    pms = pcaob.parse_comments_page(
        _fixture("public_meeting_statements_034.html"),
        comments_url="https://pcaobus.org/about/rules-rulemaking/rulemaking-dockets/docket-034/public-meeting-statements",
        docket_id="docket-034",
        docket_number="034",
        default_round="Public Meeting Statements",
    )
    assert len(pms) == 2
    assert pms[0]["comment_number"] is None
    assert pms[0]["comment_round"] == "Public Meeting Statements"
    assert pms[0]["author"] == "Jeremy Perler, Director of Research"
    assert pms[0]["organization"] == "Schilit Forensics"
    assert pms[0]["comment_date"] == "2014-04-03"
    assert pms[0]["document_format"] == "pdf"


# --------------------------------------------------------------------------- #
# Client retry & error handling tests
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
    client = pcaob.PcaobRulemakingsClient(delay=0.0, transport=httpx.MockTransport(handler), sleep=sleeps.append)
    try:
        html_doc, _ = client.get_page("/retry")
        assert html_doc == "ok"
        assert len(sleeps) == 1
        assert client.get_document("https://assets.pcaobus.org/missing.pdf")[2] == "not_found"
        assert client.get_document("https://assets.pcaobus.org/huge.pdf", max_bytes=1024)[2] == "too_large"
    finally:
        client.close()


# --------------------------------------------------------------------------- #
# End-to-end incremental build, 404 resilience, schema parity, and publish order
# --------------------------------------------------------------------------- #


def test_build_pcaob_rulemakings_end_to_end_and_incremental_refresh(tmp_path, monkeypatch):
    monkeypatch.setattr(bpcaob.r2, "download", lambda key, dest: False)

    d34_slug = "/about/rules-rulemaking/rulemaking-dockets/docket-034-auditing-standards-on-the-auditors-report-and-the-auditors-responsibilities-regarding-other-information-and-related-amendments"
    d01_slug = "/about/rules-rulemaking/rulemaking-dockets/docket-001-registration-system-for-public-accounting-firms"

    routes: dict[str, tuple[int, bytes, dict[str, str]]] = {
        "/about/rules-rulemaking/rulemaking-dockets": (
            200,
            _fixture("dockets_index.html").encode(),
            {"Content-Type": "text/html"},
        ),
        "/about/rules-rulemaking/rulemaking-dockets/docket-059": (
            200,
            _fixture("docket_059.html").encode(),
            {"Content-Type": "text/html"},
        ),
        "/about/rules-rulemaking/rulemaking-dockets/docket-059/comment-letters": (
            200,
            _fixture("comments_059_single.html").encode(),
            {"Content-Type": "text/html"},
        ),
        "/about/rules-rulemaking/rulemaking-dockets/docket-055": (
            200,
            _fixture("docket_055_withdrawn.html").encode(),
            {"Content-Type": "text/html"},
        ),
        # Simulate a 404 on docket-055/comment-letters to confirm non-fatal handling!
        "/about/rules-rulemaking/rulemaking-dockets/docket-055/comment-letters": (
            404,
            b"Not Found",
            {"Content-Type": "text/html"},
        ),
        "/about/rules-rulemaking/rulemaking-dockets/docket-050": (
            200,
            _fixture("docket_050_nocomments.html").encode(),
            {"Content-Type": "text/html"},
        ),
        "/about/rules-rulemaking/rulemaking-dockets/docket-41": (
            200,
            _fixture("docket_050_nocomments.html")
            .replace("Docket 050", "Docket 041")
            .replace("docket-050", "docket-41")
            .encode(),
            {"Content-Type": "text/html"},
        ),
        d34_slug: (
            200,
            _fixture("docket_034_multinav.html").encode(),
            {"Content-Type": "text/html"},
        ),
        f"{d34_slug}/comment-letters": (
            200,
            _fixture("comments_multiround.html").encode(),
            {"Content-Type": "text/html"},
        ),
        f"{d34_slug}/public-meeting-statements": (
            200,
            _fixture("public_meeting_statements_034.html").encode(),
            {"Content-Type": "text/html"},
        ),
        d01_slug: (
            200,
            _fixture("docket_001_old.html").encode(),
            {"Content-Type": "text/html"},
        ),
        f"{d01_slug}/comment-letters": (
            200,
            _fixture("comments_059_single.html").replace("docket-059", "docket_001").encode(),
            {"Content-Type": "text/html"},
        ),
        "/about/rules-rulemaking/rulemaking-dockets/interim-standards": (
            200,
            _fixture("docket_050_nocomments.html").replace("Docket 050", "Interim Standards").encode(),
            {"Content-Type": "text/html"},
        ),
        "/about/rules-rulemaking/rulemaking-dockets/bylaws": (
            200,
            _fixture("docket_050_nocomments.html").replace("Docket 050", "Bylaws").encode(),
            {"Content-Type": "text/html"},
        ),
    }

    hits: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        hits.append(path)
        if path in routes:
            code, content, hdrs = routes[path]
            return httpx.Response(code, content=content, headers=hdrs)
        if request.url.host == "assets.pcaobus.org" and path.endswith(".pdf"):
            return httpx.Response(
                200, content=f"%PDF-1.4 body for {path}".encode(), headers={"Content-Type": "application/pdf"}
            )
        return httpx.Response(404)

    def make_reader(known: pcaob.PcaobKnownState, state: dict) -> pcaob.PcaobRulemakingsReader:
        return pcaob.PcaobRulemakingsReader(
            client=pcaob.PcaobRulemakingsClient(delay=0.0, transport=httpx.MockTransport(handler)),
            known=known,
            state=state,
            today=date(2026, 12, 26),
            pdf_extractor=lambda raw: (raw.decode("latin-1"), "ok"),
        )

    # --- Run 1: full crawl of all 8 fixture dockets ---
    priors1 = {name: bpcaob._prior(tmp_path, name) for name in bpcaob.OUTPUTS}
    _, state1 = bpcaob._load_state(tmp_path)
    build1 = bpcaob.build_pcaob_rulemakings(tmp_path, reader=make_reader(bpcaob._known(priors1), state1))
    assert build1.error is None

    con = duckdb.connect()
    try:
        # Exact DuckDB schema parity with data_dictionary.DERIVED_SCHEMAS
        for table_name, filename in (
            ("pcaob_rulemakings", bpcaob.RULEMAKINGS_OUTPUT),
            ("pcaob_comments", bpcaob.COMMENTS_OUTPUT),
        ):
            desc = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{(tmp_path / filename).as_posix()}')").fetchall()
            assert [(r[0], r[1]) for r in desc] == dd.DERIVED_SCHEMAS[table_name]

        rm_rows = dict(
            con.execute(
                f"""
                SELECT docket_id, comment_count
                FROM read_parquet('{(tmp_path / bpcaob.RULEMAKINGS_OUTPUT).as_posix()}')
                """
            ).fetchall()
        )
        assert len(rm_rows) == 8
        assert rm_rows["docket-059"] == 3
        assert rm_rows["docket-034"] == 5  # 3 comment letters + 2 public meeting statements
        assert rm_rows["docket-050"] == 0
        assert rm_rows["docket-055"] == 0  # 404 on comment-letters handled cleanly!
        assert rm_rows["docket-001"] == 3

        # Verify PDF text extraction succeeded across all 11 comments
        extracted = con.execute(
            f"""
            SELECT COUNT(*), COUNT(*) FILTER (WHERE text_extraction_status = 'ok')
            FROM read_parquet('{(tmp_path / bpcaob.COMMENTS_OUTPUT).as_posix()}')
            """
        ).fetchone()
        assert extracted == (11, 11)
    finally:
        con.close()

    st1 = json.loads(build1.state_file.read_text(encoding="utf-8"))
    assert "docket-059" in st1["dockets_crawled"]
    assert "docket-034" in st1["dockets_crawled"]
    assert "docket-001" in st1["dockets_crawled"]

    # --- Run 2: incremental refresh skips historical SEC-approved dockets, preserves text even on sfvrsn bump ---
    hits.clear()
    routes["/about/rules-rulemaking/rulemaking-dockets/docket-059/comment-letters"] = (
        200,
        _fixture("comments_059_single.html").replace("sfvrsn=90d38dd_2", "sfvrsn=bbbbbbb_9").encode(),
        {"Content-Type": "text/html"},
    )
    priors2 = {name: bpcaob._prior(tmp_path, name) for name in bpcaob.OUTPUTS}
    _, state2 = bpcaob._load_state(tmp_path)
    build2 = bpcaob.build_pcaob_rulemakings(tmp_path, reader=make_reader(bpcaob._known(priors2), state2))
    assert build2.error is None

    # Open docket-059 refreshed; historical SEC-approved dockets skipped; PDFs NOT re-downloaded!
    assert "/about/rules-rulemaking/rulemaking-dockets/docket-059" in hits
    assert "/about/rules-rulemaking/rulemaking-dockets/docket-059/comment-letters" in hits
    assert d34_slug not in hits
    assert d01_slug not in hits
    assert "/about/rules-rulemaking/rulemaking-dockets/docket-050" not in hits
    assert not any(p.endswith(".pdf") for p in hits)

    con = duckdb.connect()
    try:
        # Text content survived refresh despite ?sfvrsn= bump!
        row = con.execute(
            f"""
            SELECT document_format, text_extraction_status, text_content
            FROM read_parquet('{(tmp_path / bpcaob.COMMENTS_OUTPUT).as_posix()}')
            WHERE comment_id = 'docket-059::docket-059/1_stranger.pdf'
            """
        ).fetchone()
        assert row is not None
        assert row[0] == "pdf"
        assert row[1] == "ok"
        assert "1_stranger.pdf" in row[2]
    finally:
        con.close()


def test_rollup_publishes_tables_before_state_and_skips_state_on_publish_error(tmp_path, monkeypatch):
    from spicy_regs.pipelines.rollups import pcaob_rulemakings as rollup_mod

    t1 = tmp_path / "pcaob_rulemakings.parquet"
    t2 = tmp_path / "pcaob_comments.parquet"
    st = tmp_path / "crawl_state" / "pcaob_rulemakings.json"
    st.parent.mkdir(parents=True, exist_ok=True)
    for f in (t1, t2, st):
        f.write_text("x", encoding="utf-8")

    events: list[str] = []
    monkeypatch.setattr(
        rollup_mod,
        "build_pcaob_rulemakings",
        lambda *args, **kwargs: bpcaob.PcaobRulemakingsBuild(tables=[t1, t2], state_file=st, error=None),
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

    PcaobRulemakingsRollup(output_dir=tmp_path, skip_upload=False).run()
    assert events == ["publish:pcaob_rulemakings", "publish:pcaob_comments", f"state:{bpcaob.STATE_KEY}"]

    events.clear()

    def boom(path, table_name, *, ingested_at=None):
        events.append(f"publish:{table_name}")
        if table_name == "pcaob_comments":
            raise RuntimeError("r2 outage")

    monkeypatch.setattr(rollup_mod.immutable_publish, "publish_table_generation", boom)
    with pytest.raises(RuntimeError, match="r2 outage"):
        PcaobRulemakingsRollup(output_dir=tmp_path, skip_upload=False).run()
    assert events == ["publish:pcaob_rulemakings", "publish:pcaob_comments"]
