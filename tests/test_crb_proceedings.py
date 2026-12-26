"""Hermetic unit tests for the Copyright Royalty Board (eCRB) ingestion pipeline."""

from __future__ import annotations

import importlib
import json
from pathlib import Path
from urllib.parse import parse_qs

import duckdb
import httpx
import pytest

from spicy_regs import data_dictionary as dd
from spicy_regs.pipelines.rollups.crb_proceedings import CrbProceedingsRollup
from spicy_regs.sources import crb_proceedings as crb

bcrb = importlib.import_module("spicy_regs.transforms.build_crb_proceedings")

FIXTURES = Path(__file__).parent / "fixtures" / "crb"


def _fixture(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


# --------------------------------------------------------------------------- #
# Pure helper tests
# --------------------------------------------------------------------------- #


def test_parse_crb_datetime():
    assert crb.parse_crb_datetime("09/27/2022 11:56 AM EDT") == (
        "2022-09-27",
        "2022-09-27T11:56:00-04:00",
    )
    assert crb.parse_crb_datetime("12/23/2026 11:14 AM EST") == (
        "2026-12-23",
        "2026-12-23T11:14:00-05:00",
    )
    assert crb.parse_crb_datetime("03/16/2020 06:55 PM EDT") == (
        "2020-03-16",
        "2020-03-16T18:55:00-04:00",
    )
    assert crb.parse_crb_datetime("04/06/2006 12:00 PM EDT") == (
        "2006-04-06",
        "2006-04-06T12:00:00-04:00",
    )
    assert crb.parse_crb_datetime("01/01/2025 12:05 AM EST") == (
        "2025-01-01",
        "2025-01-01T00:05:00-05:00",
    )
    assert crb.parse_crb_datetime("2025-06-01") == ("2025-06-01", "2025-06-01")
    assert crb.parse_crb_datetime("not a date") == (None, "not a date")
    assert crb.parse_crb_datetime(None) == (None, None)


def test_infer_proceeding_type_covers_modern_and_legacy_dockets():
    assert crb.infer_proceeding_type("26-CRB-0011-COLA NSS (2027)", "Cost of Living Adjustment to Royalty Rates") == (
        "Cost of Living Adjustment"
    )
    assert (
        crb.infer_proceeding_type(
            "19-CRB-0014-RM",
            "Categorization of Claims for Cable or Satellite Royalty Funds and Treatment of Ineligible Claims",
        )
        == "Rulemaking"
    )
    assert crb.infer_proceeding_type("25-CRB-0025-AU (SiriusXM)", "Notice of Intent to Audit SiriusXM") == "Audit"
    assert crb.infer_proceeding_type("23-CRB-0001-AA", "Determination of Administrative Assessment") == (
        "Administrative Assessment"
    )
    assert crb.infer_proceeding_type("26-CRB-0001-DART-MWF(P)", "Distribution Proceeding - DART") == (
        "Distribution - DART"
    )
    assert crb.infer_proceeding_type("16-CRB-0009-CD/SD (2014-17)", "Distribution of Cable Royalty Funds") == (
        "Distribution"
    )
    assert crb.infer_proceeding_type("25-CRB-0013-PR (2028-2032)", "Determination of Rates (Phonorecords V)") == (
        "Rate Setting"
    )
    assert crb.infer_proceeding_type("2005-5 CRB DTNSRA", "Digital Performance Right", "DTNSRA") == "Rate Setting"
    assert crb.infer_proceeding_type("CRT 90-4-90 JL", "Determination of Negotiated Jukebox Licenses") == "Rate Setting"
    assert crb.infer_proceeding_type("2014 Satellite Claims", "DO NOT USE", "DO NOT USE") == "Other"
    assert crb.infer_proceeding_type("unused", "unused", "none") == "Other"


def test_infer_document_format_and_extraction_priority():
    assert crb.infer_document_format(url="https://app.crb.gov/document/download/21703") is None
    assert crb.infer_document_format(url="https://app.crb.gov/petitionToParticipate/view/77988") == "html"
    assert (
        crb.infer_document_format(
            url="https://app.crb.gov/document/download/21703",
            content_disposition='inline; filename="Comments of PBS.pdf"',
        )
        == "pdf"
    )
    assert (
        crb.infer_document_format(
            url="https://app.crb.gov/document/download/999",
            content_disposition="attachment; filename*=UTF-8''rate%20table.xlsx",
        )
        == "xlsx"
    )
    assert crb.infer_document_format(content_type="application/pdf") == "pdf"
    assert crb.infer_document_format(magic=b"%PDF-1.7\n") == "pdf"

    assert crb.filing_extraction_priority("Comment") == 0
    assert crb.filing_extraction_priority("Comment - Reply") == 0
    assert crb.filing_extraction_priority("Final Determination") == 1
    assert crb.filing_extraction_priority("Final Rule Publication") == 1
    assert crb.filing_extraction_priority("Order") == 2
    assert crb.filing_extraction_priority("Motion") == 3
    assert crb.filing_extraction_priority("Notice of Appearance") == 4


# --------------------------------------------------------------------------- #
# Page parser tests
# --------------------------------------------------------------------------- #


def test_parse_cases_index_active_and_archive_skips_restricted_cue_sheets():
    active = crb.parse_cases_index(_fixture("cases_active.html"), archived=False)
    assert len(active) == 5
    by_dn = {r["docket_number"]: r for r in active}

    assert by_dn["26-CRB-0011-COLA NSS (2027)"]["proceeding_type"] == "Cost of Living Adjustment"
    assert by_dn["26-CRB-0011-COLA NSS (2027)"]["status"] == "Open"
    assert by_dn["25-CRB-0014-SR/PSSR (2028-2032)"]["case_url"] == (
        "https://app.crb.gov/case/detail/25-CRB-0014-SR/PSSR%20%282028-2032%29"
    )
    assert by_dn["16-CRB-0009-CD/SD (2014-17)"]["consolidated_dockets"] == [
        "16-CRB-0009-CD (2014-17)",
        "16-CRB-0010-SD (2014-17)",
    ]

    archived = crb.parse_cases_index(
        _fixture("cases_archive.html"),
        archived=True,
        page_url="https://app.crb.gov/search/archive",
    )
    assert len(archived) == 2
    arch_by_dn = {r["docket_number"]: r for r in archived}
    assert arch_by_dn["21-CRB-0007-RM"]["status"] == "Archived"
    assert arch_by_dn["2005?6 CRB NCBRA"]["case_url"] == "https://app.crb.gov/case/detail/2005%3F6%20CRB%20NCBRA"

    with pytest.raises(crb.CrbParseError):
        crb.parse_cases_index("<html><body>Login required</body></html>")


def test_parse_case_detail_rm_paginated_consolidated_and_empty():
    rm = crb.parse_case_detail_page(
        _fixture("case_detail_rm.html"),
        docket_number="19-CRB-0014-RM",
        page_url="https://app.crb.gov/case/detail/19-CRB-0014-RM",
    )
    assert rm.docket_id == "387"
    assert rm.status == "Open"
    assert rm.has_next_page is False
    assert len(rm.filings) == 4
    assert rm.filings[0]["doc_id"] == "27262"
    assert rm.filings[0]["title"] == "Notice of Appearance [Keane Barger]"
    assert rm.filings[0]["document_url"] == "https://app.crb.gov/document/download/27262"
    assert rm.filings[0]["filing_date"] == "2022-09-27"
    assert rm.filings[0]["filing_timestamp"] == "2022-09-27T11:56:00-04:00"
    assert rm.filings[3]["filing_type"] == "Comment - Reply"

    p1 = crb.parse_case_detail_page(
        _fixture("case_detail_paginated_p1.html"),
        docket_number="25-CRB-0014-SR/PSSR (2028-2032)",
        page_url="https://app.crb.gov/case/detail/25-CRB-0014-SR/PSSR%20%282028-2032%29",
    )
    assert p1.docket_id == "491"
    assert p1.has_next_page is True
    assert p1.next_offset == 2
    assert len(p1.filings) == 2
    assert p1.filings[0]["document_url"] == "https://app.crb.gov/petitionToParticipate/view/77988"
    assert p1.filings[0]["document_format"] == "html"
    assert p1.filings[0]["title"] == "Petition to Participate"
    assert p1.filings[1]["doc_id"] == "80181"
    assert p1.filings[1]["document_url"] is None
    assert p1.filings[1]["text_extraction_status"] == "restricted"

    child = crb.parse_case_detail_page(
        _fixture("case_detail_consolidated_child.html"),
        docket_number="16-CRB-0010-SD (2014-17)",
        page_url="https://app.crb.gov/case/detail/16-CRB-0010-SD%20%282014-17%29",
    )
    assert child.status == "Inactive"
    assert child.phase == "On Appeal"
    assert child.consolidated_into == "16-CRB-0009-CD/SD (2014-17)"
    assert child.consolidated_dockets == [
        "18-CRB-0010-SD 2017",
        "17-CRB-0016-SD 2016",
        "17-CRB-0011-SD (2015)",
    ]

    empty = crb.parse_case_detail_page(
        _fixture("case_detail_empty.html"),
        docket_number="2005?6 CRB NCBRA",
        page_url="https://app.crb.gov/case/detail/2005%3F6%20CRB%20NCBRA",
    )
    assert empty.status == "Archived"
    assert empty.filings == []
    assert empty.has_next_page is False

    arch_rm = crb.parse_case_detail_page(
        _fixture("case_detail_archived_rm.html"),
        docket_number="21-CRB-0007-RM",
        page_url="https://app.crb.gov/case/detail/21-CRB-0007-RM",
    )
    assert arch_rm.filings[0]["party"] is None
    assert arch_rm.filings[1]["party"] == "Copyright Royalty Board"

    with pytest.raises(crb.CrbParseError):
        crb.parse_case_detail_page("<html><body>Unexpected error</body></html>", docket_number="X", page_url="u")


# --------------------------------------------------------------------------- #
# Client retry & nonfatal document errors
# --------------------------------------------------------------------------- #


def test_client_retries_429_and_handles_403_404_and_oversized():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        if request.url.path == "/retry":
            calls += 1
            if calls == 1:
                return httpx.Response(429)
            return httpx.Response(200, text="ok")
        if request.url.path == "/document/download/403":
            return httpx.Response(403)
        if request.url.path == "/document/download/404":
            return httpx.Response(404)
        if request.url.path == "/document/download/big":
            return httpx.Response(200, content=b"x" * 2048, headers={"Content-Length": "2048"})
        return httpx.Response(500)

    sleeps: list[float] = []
    client = crb.CrbProceedingsClient(delay=0.0, transport=httpx.MockTransport(handler), sleep=sleeps.append)
    try:
        html_doc, _ = client.get_page("/retry")
        assert html_doc == "ok"
        assert len(sleeps) == 1
        assert client.get_document("https://app.crb.gov/document/download/403")[3] == "restricted"
        assert client.get_document("https://app.crb.gov/document/download/404")[3] == "not_found"
        assert client.get_document("https://app.crb.gov/document/download/big", max_bytes=1024)[3] == "too_large"
    finally:
        client.close()


# --------------------------------------------------------------------------- #
# End-to-end resumable pagination, text extraction priority & schema parity
# --------------------------------------------------------------------------- #


def test_build_crb_proceedings_resumable_pagination_and_schema_parity(tmp_path, monkeypatch):
    monkeypatch.setattr(bcrb.r2, "download", lambda key, dest: False)

    hits: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.raw_path.decode("ascii").split("?", 1)[0]
        raw_query = (
            request.url.query.decode("ascii") if isinstance(request.url.query, bytes) else str(request.url.query)
        )
        qs = parse_qs(raw_query)
        offset = int(qs.get("offset", ["0"])[0])
        hits.append((path, raw_query))

        if path == "/search/cases":
            return httpx.Response(200, text=_fixture("cases_active.html"), headers={"Content-Type": "text/html"})
        if path == "/search/archive":
            return httpx.Response(200, text=_fixture("cases_archive.html"), headers={"Content-Type": "text/html"})
        if path == "/case/detail/26-CRB-0011-COLA%20NSS%20%282027%29":
            return httpx.Response(
                200,
                text=_fixture("case_detail_empty.html")
                .replace("Archived", "Open")
                .replace("2005?6 CRB NCBRA", "26-CRB-0011-COLA NSS (2027)"),
                headers={"Content-Type": "text/html"},
            )
        if path == "/case/detail/25-CRB-0014-SR/PSSR%20%282028-2032%29":
            if offset == 0:
                return httpx.Response(
                    200, text=_fixture("case_detail_paginated_p1.html"), headers={"Content-Type": "text/html"}
                )
            return httpx.Response(
                200, text=_fixture("case_detail_paginated_p2.html"), headers={"Content-Type": "text/html"}
            )
        if path == "/case/detail/19-CRB-0014-RM":
            return httpx.Response(200, text=_fixture("case_detail_rm.html"), headers={"Content-Type": "text/html"})
        if path == "/case/detail/16-CRB-0009-CD/SD%20%282014-17%29":
            return httpx.Response(
                200,
                text=_fixture("case_detail_empty.html")
                .replace("Archived", "Open")
                .replace("2005?6 CRB NCBRA", "16-CRB-0009-CD/SD (2014-17)"),
                headers={"Content-Type": "text/html"},
            )
        if path == "/case/detail/16-CRB-0010-SD%20%282014-17%29":
            return httpx.Response(
                200,
                text=_fixture("case_detail_consolidated_child.html"),
                headers={"Content-Type": "text/html"},
            )
        if path == "/case/detail/21-CRB-0007-RM":
            return httpx.Response(
                200, text=_fixture("case_detail_archived_rm.html"), headers={"Content-Type": "text/html"}
            )
        if path == "/case/detail/2005%3F6%20CRB%20NCBRA":
            return httpx.Response(200, text=_fixture("case_detail_empty.html"), headers={"Content-Type": "text/html"})
        if path == "/petitionToParticipate/view/77988":
            return httpx.Response(200, text=_fixture("petition_view.html"), headers={"Content-Type": "text/html"})
        if path.startswith("/document/download/"):
            doc_id = path.rsplit("/", 1)[-1]
            return httpx.Response(
                200,
                content=f"%PDF-1.6 body for doc {doc_id}".encode(),
                headers={
                    "Content-Type": "application/pdf",
                    "Content-Disposition": f'inline; filename="filing-{doc_id}.pdf"',
                },
            )
        return httpx.Response(404)

    def make_reader(
        known: crb.CrbKnownState,
        state: dict,
        *,
        max_case_pages: int | None = None,
        max_document_fetches: int | None = None,
    ) -> crb.CrbProceedingsReader:
        return crb.CrbProceedingsReader(
            client=crb.CrbProceedingsClient(delay=0.0, transport=httpx.MockTransport(handler)),
            known=known,
            state=state,
            page_size=2,
            pdf_extractor=lambda raw: (raw.decode("latin-1"), "ok"),
            max_case_pages=max_case_pages,
            max_document_fetches=max_document_fetches,
        )

    # --- Run 1: cap at 2 case pages so 25-CRB-0014-SR/PSSR stops after offset=0 (mid-pagination!) ---
    priors1 = {name: bcrb._prior(tmp_path, name) for name in bcrb.OUTPUTS}
    _, state1 = bcrb._load_state(tmp_path)
    build1 = bcrb.build_crb_proceedings(
        tmp_path,
        reader=make_reader(bcrb._known(priors1), state1, max_case_pages=2, max_document_fetches=1),
    )
    assert build1.error is None

    st1 = json.loads(build1.state_file.read_text(encoding="utf-8"))
    assert st1["cases"]["26-CRB-0011-COLA NSS (2027)"] == {"next_offset": 0, "complete": True}
    # Paused mid-pagination on 25-CRB-0014-SR/PSSR after offset=0!
    assert st1["cases"]["25-CRB-0014-SR/PSSR (2028-2032)"] == {"next_offset": 2, "complete": False}

    # --- Run 2: resume from offset=2 and finish all active + archived cases & extract remaining docs ---
    hits.clear()
    priors2 = {name: bcrb._prior(tmp_path, name) for name in bcrb.OUTPUTS}
    _, state2 = bcrb._load_state(tmp_path)
    build2 = bcrb.build_crb_proceedings(
        tmp_path,
        reader=make_reader(bcrb._known(priors2), state2),
    )
    assert build2.error is None

    # Resumed 25-CRB-0014-SR/PSSR at offset=2 (never re-fetched offset=0 during backfill!).
    sr_queries = [q for p, q in hits if p == "/case/detail/25-CRB-0014-SR/PSSR%20%282028-2032%29"]
    assert sr_queries == ["max=2&offset=2&sort=id&order=asc"]

    # Check extraction priority order: Comments (21703, 21699) & Final Rules/Determinations (58371, 25334, 23833)
    # were downloaded BEFORE Order (80263, 23857) and Notice of Appearance (27262)!
    downloaded_ids = [p.rsplit("/", 1)[-1] for p, _ in hits if p.startswith("/document/download/")]
    assert downloaded_ids.index("21703") < downloaded_ids.index("23857") < downloaded_ids.index("27262")
    assert downloaded_ids.index("58371") < downloaded_ids.index("27262")

    con = duckdb.connect()
    try:
        # Exact DuckDB schema parity with data_dictionary.DERIVED_SCHEMAS
        for table_name, filename in (
            ("crb_proceedings", bcrb.PROCEEDINGS_OUTPUT),
            ("crb_filings", bcrb.FILINGS_OUTPUT),
        ):
            desc = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{(tmp_path / filename).as_posix()}')").fetchall()
            assert [(r[0], r[1]) for r in desc] == dd.DERIVED_SCHEMAS[table_name]

        # Verify 19-CRB-0014-RM counts both Comment and Comment - Reply
        rm_row = con.execute(
            f"""
            SELECT docket_id, status, first_filing_date, latest_filing_date, filing_count, comment_count
            FROM read_parquet('{(tmp_path / bcrb.PROCEEDINGS_OUTPUT).as_posix()}')
            WHERE docket_number = '19-CRB-0014-RM'
            """
        ).fetchone()
        assert rm_row == ("387", "Open", "2020-03-16", "2022-09-27", 4, 2)

        # Verify consolidated child 16-CRB-0010-SD captured Inactive, On Appeal, consolidated_into & children
        sd_row = con.execute(
            f"""
            SELECT status, phase, consolidated_into, consolidated_dockets_json, filing_count
            FROM read_parquet('{(tmp_path / bcrb.PROCEEDINGS_OUTPUT).as_posix()}')
            WHERE docket_number = '16-CRB-0010-SD (2014-17)'
            """
        ).fetchone()
        assert sd_row is not None
        assert sd_row[0] == "Inactive"
        assert sd_row[1] == "On Appeal"
        assert sd_row[2] == "16-CRB-0009-CD/SD (2014-17)"
        assert "18-CRB-0010-SD 2017" in json.loads(sd_row[3])
        assert sd_row[4] == 1

        # Verify HTML petition view (77988) and restricted filing (80181) in crb_filings
        filings_map = {
            row[0]: row[1:]
            for row in con.execute(
                f"""
                SELECT doc_id, document_format, text_extraction_status, text_content
                FROM read_parquet('{(tmp_path / bcrb.FILINGS_OUTPUT).as_posix()}')
                WHERE doc_id IN ('77988', '80181', '80263')
                """
            ).fetchall()
        }
        assert filings_map["77988"][0] == "html"
        assert filings_map["77988"][1] == "ok"
        assert "SoundExchange Joint Petitioners" in filings_map["77988"][2]
        assert filings_map["80181"] == (None, "restricted", None)
        assert filings_map["80263"] == ("pdf", "ok", "%PDF-1.6 body for doc 80263")
    finally:
        con.close()

    # --- Run 3: incremental steady-state skips archived cases & preserves extracted text ---
    hits.clear()
    priors3 = {name: bcrb._prior(tmp_path, name) for name in bcrb.OUTPUTS}
    _, state3 = bcrb._load_state(tmp_path)
    build3 = bcrb.build_crb_proceedings(
        tmp_path,
        reader=make_reader(bcrb._known(priors3), state3),
    )
    assert build3.error is None

    visited_paths = [p for p, _ in hits]
    # Completed archived cases are never re-fetched!
    assert "/case/detail/21-CRB-0007-RM" not in visited_paths
    assert "/case/detail/2005%3F6%20CRB%20NCBRA" not in visited_paths
    # Already-extracted PDFs and petition views are never re-downloaded!
    assert not any(p.startswith("/document/download/") for p in visited_paths)
    assert "/petitionToParticipate/view/77988" not in visited_paths
    # Active complete case refreshed newest-first and stopped after page 0 (0 unseen doc_ids)!
    sr_queries3 = [q for p, q in hits if p == "/case/detail/25-CRB-0014-SR/PSSR%20%282028-2032%29"]
    assert sr_queries3 == ["max=2&offset=0&sort=submittedDate&order=desc"]

    con = duckdb.connect()
    try:
        # Extracted text and resolved document_format survived Run 3 refresh!
        survived = con.execute(
            f"""
            SELECT document_format, text_extraction_status, text_content
            FROM read_parquet('{(tmp_path / bcrb.FILINGS_OUTPUT).as_posix()}')
            WHERE doc_id = '80263'
            """
        ).fetchone()
        assert survived == ("pdf", "ok", "%PDF-1.6 body for doc 80263")
    finally:
        con.close()


def test_rollup_publishes_tables_before_state_and_skips_state_on_publish_error(tmp_path, monkeypatch):
    from spicy_regs.pipelines.rollups import crb_proceedings as rollup_mod

    t1 = tmp_path / "crb_proceedings.parquet"
    t2 = tmp_path / "crb_filings.parquet"
    st = tmp_path / "crawl_state" / "crb_proceedings.json"
    st.parent.mkdir(parents=True, exist_ok=True)
    for f in (t1, t2, st):
        f.write_text("x", encoding="utf-8")

    events: list[str] = []
    monkeypatch.setattr(
        rollup_mod,
        "build_crb_proceedings",
        lambda *args, **kwargs: bcrb.CrbProceedingsBuild(tables=[t1, t2], state_file=st, error=None),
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

    CrbProceedingsRollup(output_dir=tmp_path, skip_upload=False).run()
    assert events == ["publish:crb_proceedings", "publish:crb_filings", f"state:{bcrb.STATE_KEY}"]

    events.clear()

    def boom(path, table_name, *, ingested_at=None):
        events.append(f"publish:{table_name}")
        if table_name == "crb_filings":
            raise RuntimeError("r2 outage")

    monkeypatch.setattr(rollup_mod.immutable_publish, "publish_table_generation", boom)
    with pytest.raises(RuntimeError, match="r2 outage"):
        CrbProceedingsRollup(output_dir=tmp_path, skip_upload=False).run()
    assert events == ["publish:crb_proceedings", "publish:crb_filings"]
