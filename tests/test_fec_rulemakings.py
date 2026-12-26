"""Hermetic unit tests for the FEC rulemakings & rulemaking documents ingestion pipeline."""

from __future__ import annotations

import importlib
import json
from pathlib import Path

import duckdb
import httpx
import pytest

from spicy_regs import data_dictionary as dd
from spicy_regs.pipelines.rollups.fec_rulemakings import FecRulemakingsRollup
from spicy_regs.sources import fec_rulemakings as fec

bfec = importlib.import_module("spicy_regs.transforms.build_fec_rulemakings")

FIXTURES = Path(__file__).parent / "fixtures" / "fec"


def _fixture_json(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


# --------------------------------------------------------------------------- #
# Pure helper tests (API key resolution, redaction, citations, classification)
# --------------------------------------------------------------------------- #


def test_resolve_api_key_fallback_chain_and_redaction(monkeypatch):
    for var in fec.API_KEY_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    assert fec._resolve_api_key() == fec.DEFAULT_API_KEY

    monkeypatch.setenv("REGULATIONS_GOV_API_KEY", "reg-key")
    assert fec._resolve_api_key() == "reg-key"

    monkeypatch.setenv("DATA_GOV_API_KEY", "data-gov-key")
    assert fec._resolve_api_key() == "data-gov-key"

    monkeypatch.setenv("FEC_API_KEY", "fec-specific-key")
    assert fec._resolve_api_key() == "fec-specific-key"

    redacted = fec.redact_api_key(
        "GET https://api.open.fec.gov/v1/rulemaking/search/?api_key=super-secret-123&from_hit=0 failed"
    )
    assert "super-secret-123" not in redacted
    assert "api_key=REDACTED&from_hit=0" in redacted


def test_extract_cfr_fr_citations_and_rins():
    assert fec.extract_cfr_parts("Proposed NPRM on 11 CFR 100.26 and 11 CFR Parts 110, 114") == [
        "11 CFR Part 110",
        "11 CFR Part 114",
        "11 CFR Part 100",
    ]
    assert fec.extract_cfr_parts("Amending 11 CFR § 104.3(b) reporting") == ["11 CFR Part 104"]

    assert fec.extract_fr_citations("Published at 89 FR 93215 and 90 Fed. Reg. 210") == [
        "89 FR 93215",
        "90 FR 210",
    ]
    # Even-page Federal Register PDF header
    fr_even = "210 Federal Register / Vol. 90, No. 2 / Friday, January 3, 2025 / Rules and Regulations"
    assert fec.extract_fr_citations(fr_even, include_page_header=True) == ["90 FR 210"]
    # Odd-page Federal Register PDF header
    fr_odd = "Federal Register / Vol. 89, No. 228 / Tuesday, November 26, 2024 / Proposed Rules 93215\n"
    assert fec.extract_fr_citations(fr_odd, include_page_header=True) == ["89 FR 93215"]
    # Without include_page_header, header alone is not matched
    assert fec.extract_fr_citations(fr_even, include_page_header=False) == []

    assert fec.extract_rins("RIN 3209–AA01 and 3209-ab02") == ["3209-AA01", "3209-AB02"]


def test_classification_urls_and_format_helpers():
    assert fec.canonical_rulemaking_url("2024-10") == "https://www.fec.gov/legal/rulemakings/2024-10/"
    assert fec.canonical_rulemaking_url(None) is None
    assert (
        fec.canonical_document_url("/files/legal/rulemakings/2024-10/425670/doc.pdf")
        == "https://www.fec.gov/files/legal/rulemakings/2024-10/425670/doc.pdf"
    )
    assert fec.canonical_document_url("https://sers.fec.gov/fosers/showpdf.htm?docid=425741") == (
        "https://sers.fec.gov/fosers/showpdf.htm?docid=425741"
    )

    assert fec.infer_document_format("https://www.fec.gov/files/doc.pdf") == "pdf"
    assert fec.infer_document_format("https://www.fec.gov/files/no-ext", content_type="application/pdf") == "pdf"
    assert fec.infer_document_format("https://www.fec.gov/files/no-ext", magic=b"%PDF-1.7\n") == "pdf"

    assert fec.is_public_comment_doc(
        doc_category_label="Comments and Ex Parte Communications",
        doc_type_label="Comments",
        level_2_label="Comments",
    )
    assert not fec.is_public_comment_doc(
        doc_category_label="Comments and Ex Parte Communications",
        doc_type_label="Ex Parte Communication",
        level_2_label="Ex parte",
    )
    assert not fec.is_public_comment_doc(
        doc_category_label="Federal Register Document",
        doc_type_label="Final Rules and E&J",
        level_2_label="Final Rules and E&J",
    )


# --------------------------------------------------------------------------- #
# Rulemaking payload & document tree flattening tests
# --------------------------------------------------------------------------- #


def test_parse_rulemaking_flattens_tree_dedups_key_docs_and_handles_no_tier():
    page1 = _fixture_json("search_page_1.json")
    rms = {r["rm_no"]: r for r in page1["rulemakings"]}

    # 2024-10: top FR doc + 2 nested level_2_docs + key_documents duplicate (425670)
    rm10, docs10 = fec.parse_rulemaking(rms["2024-10"])
    assert rm10["rm_id"] == 3479145
    assert rm10["rm_no"] == "2024-10"
    assert rm10["rm_year"] == 2024
    assert rm10["rulemaking_url"] == "https://www.fec.gov/legal/rulemakings/2024-10/"
    assert rm10["document_count"] == 3
    assert rm10["comment_count"] == 0
    assert {d["doc_id"] for d in docs10} == {425670, 425669, 425658}
    d425670 = next(d for d in docs10 if d["doc_id"] == 425670)
    assert d425670["is_key_document"] is True
    assert d425670["doc_category_label"] == "Federal Register Document"
    assert d425670["level_1_label"] == "Final Rules and E&J"

    # 2024-09: includes no_tier_documents (425582) and extracts 11 CFR Part 100 from filename
    rm09, docs09 = fec.parse_rulemaking(rms["2024-09"])
    assert {d["doc_id"] for d in docs09} == {425583, 425582}
    d425582 = next(d for d in docs09 if d["doc_id"] == 425582)
    assert d425582["is_key_document"] is True
    assert d425582["doc_category_label"] == "Votes"
    assert d425582["level_1_label"] is None
    assert rm09["cfr_parts"] == ["11 CFR Part 100"]

    # 2024-08: deduped commenters, petitioner, counsel, and doc_entities preserved
    rm08, docs08 = fec.parse_rulemaking(rms["2024-08"])
    assert rm08["petitioner_names"] == ["Paxton, Ken"]
    assert rm08["commenter_names"] == ["Jones, Tracey", "Langer, Andrew", "The Innovative Payments Association"]
    assert rm08["counsel_names"] == ["Baird Holm LLP", "Rosenberg, Eli"]
    assert rm08["comment_count"] == 3
    d425781 = next(d for d in docs08 if d["doc_id"] == 425781)
    assert d425781["is_public_comment"] is True
    assert d425781["entities"] == [{"name": "Yarbrough, Marilou", "role": "Officer/Representative"}]


def test_parse_rulemaking_traverses_null_doc_id_tier_container_and_distinguishes_ex_parte():
    page2 = _fixture_json("search_page_2.json")
    rms = {r["rm_no"]: r for r in page2["rulemakings"]}

    # 2024-04 has a synthetic documents[] tier container with doc_id=None holding nested Votes/Agenda docs
    rm04, docs04 = fec.parse_rulemaking(rms["2024-04"])
    assert all(d["doc_id"] is not None for d in docs04)
    # Child under the null-doc_id Final Rules and E&J container MUST be captured!
    final_children = [d for d in docs04 if d["level_1_label"] == "Final Rules and E&J"]
    assert len(final_children) >= 1
    assert rm04["document_count"] == len(docs04)

    # 2024-06 has an authentic Ex Parte Communication (425655) alongside Public Comments
    rm06, docs06 = fec.parse_rulemaking(rms["2024-06"])
    ex_parte = next(d for d in docs06 if d["doc_id"] == 425655)
    assert ex_parte["doc_category_label"] == "Comments and Ex Parte Communications"
    assert ex_parte["doc_type_label"] == "Ex Parte Communication"
    assert ex_parte["is_public_comment"] is False
    public_comments = [d for d in docs06 if d["is_public_comment"]]
    assert len(public_comments) == 2
    assert rm06["comment_count"] == 2


def test_parse_rulemaking_unescapes_html_entities_handles_key_only_stub_and_rejects_bad_input():
    synthetic = {
        "rm_id": 99999,
        "rm_no": "2025-01",
        "rm_year": 2025,
        "rm_name": "Press &amp; Guidance Test",
        "documents": [
            {
                "doc_id": 1001,
                "doc_category_label": "Press &amp; Public Guidance",
                "doc_type_label": "Press Release",
                "filename": "Guidance &amp; FAQ",
                "url": "/files/legal/rulemakings/2025-01/1001/faq.pdf",
                "level_2_labels": [],
            }
        ],
        "key_documents": [
            {
                "doc_id": 1002,
                "doc_date": "2025-02-01",
                "doc_type_label": "NPRM",
                "filename": "Key Only NPRM",
                "url": "/files/legal/rulemakings/2025-01/1002/nprm.pdf",
            }
        ],
    }
    rm, docs = fec.parse_rulemaking(synthetic)
    assert rm["rm_name"] == "Press & Guidance Test"
    by_id = {d["doc_id"]: d for d in docs}
    assert by_id[1001]["doc_category_label"] == "Press & Public Guidance"
    assert by_id[1001]["filename"] == "Guidance & FAQ"
    assert by_id[1002]["is_key_document"] is True
    assert by_id[1002]["filename"] == "Key Only NPRM"

    with pytest.raises(fec.FecRulemakingsParseError):
        fec.parse_rulemaking({"rm_no": "2025-01"})  # missing rm_id


# --------------------------------------------------------------------------- #
# Client retry, rate-limit, error redaction, and priority-queue tests
# --------------------------------------------------------------------------- #


def test_client_retries_429_respects_retry_after_redacts_api_key_and_handles_pdf_errors():
    api_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal api_calls
        if request.url.path == "/v1/rulemaking/search/":
            if request.url.params.get("from_hit") == "999":
                return httpx.Response(403, text="Forbidden")
            api_calls += 1
            if api_calls == 1:
                return httpx.Response(429, headers={"Retry-After": "3"})
            return httpx.Response(200, json={"total_rulemakings": 0, "rulemakings": []})
        if request.url.path == "/missing.pdf":
            return httpx.Response(404)
        if request.url.path == "/huge.pdf":
            return httpx.Response(200, content=b"x" * 2048, headers={"Content-Length": "2048"})
        return httpx.Response(500)

    sleeps: list[float] = []
    secret_key = "SUPER_SECRET_FEC_KEY_XYZ"
    client = fec.FecRulemakingsClient(
        api_key=secret_key,
        api_delay=0.0,
        pdf_delay=0.0,
        transport=httpx.MockTransport(handler),
        sleep=sleeps.append,
    )
    try:
        payload = client.search_rulemakings(from_hit=0, hits_returned=10)
        assert payload == {"total_rulemakings": 0, "rulemakings": []}
        assert sleeps == [3.0]

        with pytest.raises(fec.FecRulemakingsUnavailable) as exc_info:
            client.search_rulemakings(from_hit=999, hits_returned=10)
        assert secret_key not in str(exc_info.value)

        assert client.get_document("https://www.fec.gov/missing.pdf")[2] == "not_found"
        assert client.get_document("https://www.fec.gov/huge.pdf", max_bytes=1024)[2] == "too_large"
    finally:
        client.close()


def test_document_priority_queue_orders_fr_and_comments_newest_first():
    def _pending(doc_id: int, rm_no: str, rm_year: int, cat: str, is_comment: bool) -> fec.PendingFecDocument:
        return fec.PendingFecDocument(
            doc_id=doc_id,
            rm_id=rm_year * 100,
            rm_no=rm_no,
            rm_year=rm_year,
            doc_date=f"{rm_year}-06-01",
            doc_category_label=cat,
            doc_type_label="Comments" if is_comment else cat,
            level_1_label=None,
            level_2_label=None,
            is_public_comment=is_comment,
            is_key_document=False,
            is_comment_eligible=False,
            filename=f"doc-{doc_id}",
            doc_description=None,
            entities=[],
            document_url=f"https://www.fec.gov/files/{doc_id}.pdf",
            document_format="pdf",
        )

    items = [
        _pending(1, "2024-10", 2024, "Votes", False),
        _pending(2, "2022-01", 2022, "Comments and Ex Parte Communications", True),
        _pending(3, "2024-08", 2024, "Comments and Ex Parte Communications", True),
        _pending(4, "2024-08", 2024, "Federal Register Document", False),
        _pending(5, "2024-10", 2024, "Federal Register Document", False),
        _pending(6, "2024-06", 2024, "Comments and Ex Parte Communications", False),  # Ex parte
    ]
    ordered = [d.doc_id for d in sorted(items, key=fec._doc_priority_key)]
    # Tier 0 newest-first: 2024-10 FR (5), 2024-08 FR (4), 2024-08 Comment (3), 2022-01 Comment (2)
    # Tier 1: 2024-06 Ex parte (6)
    # Tier 2: 2024-10 Votes (1)
    assert ordered == [5, 4, 3, 2, 6, 1]


# --------------------------------------------------------------------------- #
# End-to-end incremental build, schema parity, citation enrichment, and rollup
# --------------------------------------------------------------------------- #


def test_build_fec_rulemakings_end_to_end_incremental_and_schema_parity(tmp_path, monkeypatch):
    monkeypatch.setattr(bfec.r2, "download", lambda key, dest: False)

    page1 = _fixture_json("search_page_1.json")
    page2 = _fixture_json("search_page_2.json")

    pdf_hits: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/rulemaking/search/":
            from_hit = int(request.url.params.get("from_hit", "0"))
            if from_hit == 0:
                return httpx.Response(200, json=page1)
            if from_hit == len(page1["rulemakings"]):
                return httpx.Response(200, json=page2)
            return httpx.Response(200, json={"total_rulemakings": page1["total_rulemakings"], "rulemakings": []})
        pdf_hits.append(request.url.path)
        if "/425670/" in request.url.path:
            # Simulate real multi-column FR PDF: preceding NRC 10 CFR Part 72 tail BEFORE
            # FEDERAL ELECTION COMMISSION and trailing FAA 14 CFR Part 39 AFTER [FR Doc. ...]
            # must NOT leak into 2024-10!
            body = (
                b"%PDF-1.4\n210 Federal Register / Vol. 90, No. 2 / Friday, January 3, 2025\n"
                b"List of Subjects in 10 CFR Part 72\nRIN 3150-AK00\n"
                b"FEDERAL ELECTION COMMISSION\n11 CFR Part 111\nRIN 3209-AA99\nCivil Monetary Penalties\n"
                b"[FR Doc. 2025-00001 Filed 1-2-25; 8:45 am]\n"
                b"DEPARTMENT OF TRANSPORTATION\n14 CFR Part 39\nRIN 2120-AA64"
            )
            return httpx.Response(200, content=body, headers={"Content-Type": "application/pdf"})
        return httpx.Response(
            200,
            content=f"%PDF-1.4\nExtracted body for {request.url.path}".encode(),
            headers={"Content-Type": "application/pdf"},
        )

    def make_reader(known: fec.FecKnownState, state: dict, max_docs: int) -> fec.FecRulemakingsReader:
        return fec.FecRulemakingsReader(
            client=fec.FecRulemakingsClient(
                api_key="test-key",
                api_delay=0.0,
                pdf_delay=0.0,
                transport=httpx.MockTransport(handler),
            ),
            known=known,
            state=state,
            page_size=3,
            max_document_fetches=max_docs,
            pdf_extractor=lambda raw: (raw.decode("latin-1"), "ok"),
        )

    # --- Run 1: fetch all 5 fixture rulemakings (2 API pages) & extract first 4 priority PDFs ---
    priors1 = {name: bfec._prior(tmp_path, name) for name in bfec.OUTPUTS}
    _, state1 = bfec._load_state(tmp_path)
    build1 = bfec.build_fec_rulemakings(tmp_path, reader=make_reader(bfec._known(priors1), state1, max_docs=4))
    assert build1.error is None
    assert len(pdf_hits) == 4
    # First priority PDF MUST be 2024-10's FR Final Rule (425670)!
    assert "/425670/" in pdf_hits[0]

    con = duckdb.connect()
    try:
        # Exact DuckDB schema parity with data_dictionary.DERIVED_SCHEMAS
        for table_name, filename in (
            ("fec_rulemakings", bfec.RULEMAKINGS_OUTPUT),
            ("fec_rulemaking_documents", bfec.DOCUMENTS_OUTPUT),
        ):
            desc = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{(tmp_path / filename).as_posix()}')").fetchall()
            assert [(r[0], r[1]) for r in desc] == dd.DERIVED_SCHEMAS[table_name]

        # Verify 2024-10 got enriched from its extracted FR PDF preamble (90 FR 210, 11 CFR Part 111, RIN 3209-AA99)!
        rm10_row = con.execute(
            f"""
            SELECT rm_no, cfr_parts_json, fr_citations_json, rin, document_count, comment_count
            FROM read_parquet('{(tmp_path / bfec.RULEMAKINGS_OUTPUT).as_posix()}')
            WHERE rm_id = 3479145
            """
        ).fetchone()
        assert rm10_row is not None
        assert rm10_row[0] == "2024-10"
        assert json.loads(rm10_row[1]) == ["11 CFR Part 111"]
        assert json.loads(rm10_row[2]) == ["90 FR 210"]
        assert rm10_row[3] == "3209-AA99"
        assert rm10_row[4] == 3
        assert rm10_row[5] == 0

        # Verify document_count and comment_count across all 5 rulemakings match fec_rulemaking_documents exactly
        mismatches = con.execute(
            f"""
            WITH doc_agg AS (
                SELECT rm_id, COUNT(*) AS dc, COUNT(*) FILTER (WHERE is_public_comment) AS cc
                FROM read_parquet('{(tmp_path / bfec.DOCUMENTS_OUTPUT).as_posix()}')
                GROUP BY rm_id
            )
            SELECT r.rm_no, r.document_count, d.dc, r.comment_count, d.cc
            FROM read_parquet('{(tmp_path / bfec.RULEMAKINGS_OUTPUT).as_posix()}') r
            JOIN doc_agg d USING (rm_id)
            WHERE r.document_count <> d.dc OR r.comment_count <> d.cc
            """
        ).fetchall()
        assert mismatches == []
    finally:
        con.close()

    st1 = json.loads(build1.state_file.read_text(encoding="utf-8"))
    assert st1["rulemakings_indexed"] == 5
    assert st1["documents_extracted"] == 4
    assert st1["documents_pending"] == st1["documents_indexed"] - 4
    assert st1["api_sync_complete"] is True

    # --- Run 2: refresh catalog & extract next 4 PDFs without re-downloading Run 1's 4 PDFs! ---
    run1_paths = set(pdf_hits)
    pdf_hits.clear()
    priors2 = {name: bfec._prior(tmp_path, name) for name in bfec.OUTPUTS}
    _, state2 = bfec._load_state(tmp_path)
    build2 = bfec.build_fec_rulemakings(tmp_path, reader=make_reader(bfec._known(priors2), state2, max_docs=4))
    assert build2.error is None
    assert len(pdf_hits) == 4
    assert run1_paths.isdisjoint(set(pdf_hits))

    con = duckdb.connect()
    try:
        # Run 1's 425670 text MUST survive the Run 2 metadata refresh untouched!
        row_425670 = con.execute(
            f"""
            SELECT text_extraction_status, text_content
            FROM read_parquet('{(tmp_path / bfec.DOCUMENTS_OUTPUT).as_posix()}')
            WHERE doc_id = 425670
            """
        ).fetchone()
        assert row_425670 is not None
        assert row_425670[0] == "ok"
        assert "Civil Monetary Penalties" in row_425670[1]

        extracted_row = con.execute(
            f"""
            SELECT COUNT(*)
            FROM read_parquet('{(tmp_path / bfec.DOCUMENTS_OUTPUT).as_posix()}')
            WHERE text_extraction_status = 'ok'
            """
        ).fetchone()
        assert extracted_row is not None
        assert extracted_row[0] == 8
    finally:
        con.close()


def test_rollup_publishes_tables_before_state_and_skips_state_on_publish_error(tmp_path, monkeypatch):
    from spicy_regs.pipelines.rollups import fec_rulemakings as rollup_mod

    t1 = tmp_path / "fec_rulemakings.parquet"
    t2 = tmp_path / "fec_rulemaking_documents.parquet"
    st = tmp_path / "crawl_state" / "fec_rulemakings.json"
    st.parent.mkdir(parents=True, exist_ok=True)
    for f in (t1, t2, st):
        f.write_text("x", encoding="utf-8")

    events: list[str] = []
    monkeypatch.setattr(
        rollup_mod,
        "build_fec_rulemakings",
        lambda *args, **kwargs: bfec.FecRulemakingsBuild(tables=[t1, t2], state_file=st, error=None),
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

    FecRulemakingsRollup(output_dir=tmp_path, skip_upload=False).run()
    assert events == ["publish:fec_rulemakings", "publish:fec_rulemaking_documents", f"state:{bfec.STATE_KEY}"]

    events.clear()

    def boom(path, table_name, *, ingested_at=None):
        events.append(f"publish:{table_name}")
        if table_name == "fec_rulemaking_documents":
            raise RuntimeError("r2 outage")

    monkeypatch.setattr(rollup_mod.immutable_publish, "publish_table_generation", boom)
    with pytest.raises(RuntimeError, match="r2 outage"):
        FecRulemakingsRollup(output_dir=tmp_path, skip_upload=False).run()
    assert events == ["publish:fec_rulemakings", "publish:fec_rulemaking_documents"]


def test_fec_client_treats_http_505_and_malformed_urls_as_per_document_error():
    hits: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hits.append(str(request.url))
        return httpx.Response(
            505,
            headers={"content-type": "application/xml"},
            content=b"<Error><Code>HttpVersionNotSupported</Code></Error>",
        )

    client = fec.FecRulemakingsClient(
        api_key="test-key",
        api_delay=0.0,
        pdf_delay=0.0,
        transport=httpx.MockTransport(handler),
        sleep=lambda _s: None,
    )
    try:
        # Permanent S3/CloudFront HTTP 505 on unencoded filename fails cleanly in 1 attempt (no retry storm).
        data, _ct, reason = client.get_document(
            "https://www.fec.gov/files/legal/rulemakings/2023-02/423838/Submission-to-FEC-%E2%80%93%20Stability-AI.pdf"
        )
        assert data is None
        assert reason == "error"
        assert len(hits) == 1

        # Malformed hostname does not hit transport at all.
        data2, _ct2, reason2 = client.get_document("https://" + "x" * 70 + ".fec.gov/bad.pdf")
        assert data2 is None
        assert reason2 == "error"
        assert len(hits) == 1
    finally:
        client.close()
