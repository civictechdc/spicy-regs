"""Hermetic tests for the ``state_program_approvals`` rollup (no network).

Body fixtures are trimmed from real federalregister.gov full-text HTML:
2026-07885 (Virginia, 9VAC5-10-20) and 2026-20635 (Maryland, COMAR 26.11.08).
"""

from __future__ import annotations

import hashlib
import importlib
import json
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import data_dictionary as dd
from spicy_regs.sources.fr_bodies import FrBodyUnavailable
from spicy_regs.transforms.state_programs import (
    CITATION_STATES,
    PARSER_VERSIONS,
    STATE_CODES,
    extract_citations,
    program_for,
    states_in_title,
    title_citations,
)

# The package re-exports the build function under the module's own name.
bspa = importlib.import_module("spicy_regs.transforms.build_state_program_approvals")

# -- CFR allow-list -----------------------------------------------------------


@pytest.mark.parametrize(
    "refs, expected",
    [
        ([{"title": 40, "part": 52}], ("sip", 40, 52)),
        ([{"title": "40", "part": "52"}], ("sip", 40, 52)),  # string-typed part (recent rows)
        ([{"title": 40, "part": "271"}], ("rcra", 40, 271)),
        ([{"title": 30, "part": 946}], ("smcra", 30, 946)),
        ([{"title": 29, "part": "1952"}], ("osha_state_plan", 29, 1952)),
        # First allow-listed reference wins; non-listed ones before it are skipped.
        ([{"title": 40, "part": 81}, {"title": 40, "part": 52}, {"title": 40, "part": 70}], ("sip", 40, 52)),
    ],
)
def test_program_for_allow_listed(refs, expected):
    assert program_for(refs) == expected


@pytest.mark.parametrize(
    "refs",
    [
        None,
        [],
        [{"title": 33, "part": 165}],  # Coast Guard safety zone: names a state, isn't a state program
        [{"title": 33, "part": 117}],  # drawbridge
        [{"title": 40, "part": 63}],  # NESHAP delegation, deliberately excluded
        [{"title": 40, "part": None}],
        [{"title": 40, "part": "52a"}],
        ["not a dict"],
    ],
)
def test_program_for_rejects(refs):
    assert program_for(refs) is None


# -- State matching -----------------------------------------------------------


@pytest.mark.parametrize(
    "title, expected",
    [
        ("Air Plan Approval; Virginia; Definition of Volatile Organic Compound", ["VA"]),
        ("Air Plan Approval; West Virginia; Regional Haze", ["WV"]),
        (
            "Approval and Promulgation of Air Quality Implementation Plans; District of Columbia, Maryland, "
            "and Virginia; Attainment Demonstration",
            ["DC", "MD", "VA"],
        ),
        ("State Implementation Plans; States of Arizona, California, and Nevada; Correction", ["AZ", "CA", "NV"]),
        ("Approval of Air Quality Implementation Plans; State of Utah; Logan, Utah-Idaho PM2.5", ["UT"]),
        ("Air Plan Approval; FL; GA; KY: Definition of Chemical Process Plants", ["FL", "GA", "KY"]),
        ("Air Plan Approval; NC; Miscellaneous NSR Revisions", ["NC"]),
        ("Air Plan Approval; ID, Updates to Incorporations by Reference", ["ID"]),
        ("Air Plan Approval; OR; Regional Haze Plan", ["OR"]),
        ("Approval of State Plans for Designated Facilities; City of Memphis, TN; Hospital Incinerators", ["TN"]),
        # The list can be part of a sentence, as in E9-26325.
        (
            "Approval and Promulgation of Implementation Plans; Corrections to the Arizona and Nevada "
            "State Implementation Plans",
            ["AZ", "NV"],
        ),
        ("Approval of the District of Columbia, Maryland, and Virginia State Implementation Plans", ["DC", "MD", "VA"]),
        # No segment: first mention wins.
        ("Revisions to the California State Implementation Plan, South Coast AQMD", ["CA"]),
        ("Virginia Regulatory Program", ["VA"]),
        ("Approval and Promulgation of Implementation Plans Kentucky: 1-Hour Ozone Maintenance Plan", ["KY"]),
        # Area and company names don't add states.
        (
            "Air Plan Approval; Indiana; Redesignation of the Indiana Portion of the Cincinnati, "
            "Ohio-Kentucky-Indiana Area",
            ["IN"],
        ),
        ("Air Plan Approval; Virginia; Source-Specific Permits in the Metropolitan Washington Area", ["VA"]),
        ("Air Plan Approval; Virginia; Opacity Limit for Dryer Stacks at Georgia-Pacific Corporation", ["VA"]),
        ("Determination of Attainment; Washington, DC-MD-VA Nonattainment Area", ["DC"]),
        ("Ozone Maintenance Plan for the Kansas City Area, Missouri", ["MO"]),
        ("Air Plan Approval; Washington; Spokane Carbon Monoxide", ["WA"]),
        # National rules name no state.
        ("Finding of Failure To Submit State Implementation Plans for the 2015 Ozone NAAQS", []),
        ("", []),
        (None, []),
    ],
)
def test_states_in_title(title, expected):
    assert states_in_title(title) == expected


# -- Citation extraction ------------------------------------------------------

_VA_BODY = """
<div class="body">
<p>Revision A23 updates the definition of VOC in the Virginia SIP (9 VAC 5-10-20 (General Definitions)).
The Virginia State Air Pollution Control Board adopted the revision on September 13, 2023, and the revision
became effective on April 11, 2024.</p>
<p>DATES: This final rule is effective on May 26, 2026.</p>
<p>... adding the entry "Section 5-10-20" after the entry (with the state effective day of 5/19/17) ...</p>
<table class="wide"><caption><p>EPA&mdash;Approved Virginia Regulations and Statutes</p></caption>
<thead><tr><th>State citation</th><th>Title/subject</th><th>State
   effective
   date</th><th>EPA approval date</th><th>Explanation [former SIP citation]</th></tr></thead>
<tbody>
<tr><td colspan="5"><strong>9 VAC 5, Chapter 10 General Definitions [Part I]</strong></td></tr>
<tr><td>&emsp;</td><td></td><td></td><td></td><td></td></tr>
<tr><td colspan="5">* * * * * * *</td></tr>
<tr><td>5-10-20</td><td>Terms Defined</td><td>04/11/24</td><td>4/23/2026, 90 FR [INSERT PAGE]</td><td>Revised.</td></tr>
</tbody></table>
</div>
"""

_MD_BODY = """
<p>Code of Maryland Regulations (COMAR) 26.11.08.01 defines large combustors.</p>
<p>See also COMAR 26.11.09.08 and 40 CFR 52.1070.</p>
<p>2. Amend &sect; 52.1070, the table in paragraph (c) by revising the entries for "10.18.08/26.11.08.01".</p>
<table><thead><tr><th>Citation</th><th>Title/subject</th><th>State effective date</th>
<th>EPA approval date</th><th>Additional explanation</th></tr></thead>
<tbody>
<tr><td colspan="5"><strong>Code of Maryland Administrative Regulations (COMAR)</strong></td></tr>
<tr><td colspan="5"><strong>26.11.08 Control of Incinerators</strong></td></tr>
<tr><td>10.18.08/26.11.08.01</td><td>Definitions</td><td>5/4/2020</td><td>10/8/2026</td><td></td></tr>
<tr><td>26.11.08.07</td><td>Small Municipal Waste Combustors</td><td>12/06/2018</td><td>10/8/2026</td><td>Added.</td></tr>
</tbody></table>
<table><tr><th>Pollutant</th><th>Limit</th></tr><tr><td>26.11.99.99</td><td>5 ppm</td></tr></table>
"""

# Retained title of the proposed rule dated 2020-03-13.
_UT_TITLE = (
    "Approval and Promulgation of Air Quality Implementation Plans; State of Utah; "
    "Revisions to the Utah Division of Administrative Rules; R307-101-3"
)


def test_title_matches_only_its_own_state():
    assert title_citations("UT", _UT_TITLE) == ["R307-101-3"]
    assert title_citations("VA", _UT_TITLE) == []
    assert title_citations("UT", "R307-101-3-4 and R307-101-3.5") == []
    assert title_citations("MD", "Maryland; Revisions to Visible Emissions COMAR 26.11.06.02") == ["COMAR 26.11.06.02"]


def test_extract_virginia():
    citations, effective = extract_citations("VA", _VA_BODY)
    assert citations == ["9VAC5-10-20"]
    # From the amendatory table, not the prose about the *prior* entry (5/19/17)
    # or the federal rule's own effective date.
    assert effective == "2024-04-11"


def test_extract_virginia_relative_table_cells_and_chapters():
    body = (
        "<p>See 9VAC5-140 and 9 VAC 5-40-7800.</p>"
        "<table><tr><th>State citation</th><th>Title</th><th>State effective date</th></tr>"
        "<tr><td colspan='3'>9 VAC 5, Chapter 40</td></tr>"
        "<tr><td>5-40-7810</td><td>Applicability</td><td>01/01/2020</td></tr></table>"
    )
    citations, _ = extract_citations("VA", body)
    assert citations == ["9VAC5-140", "9VAC5-40-7800", "9VAC5-40-7810"]


def test_extract_maryland():
    citations, effective = extract_citations("MD", _MD_BODY)
    # Prose (COMAR-prefixed) + amendatory-table cells, renumbered entries split.
    # The non-amendatory table's "26.11.99.99" is ignored.
    assert citations == [
        "COMAR 10.18.08",
        "COMAR 26.11.08.01",
        "COMAR 26.11.08.07",
        "COMAR 26.11.09.08",
    ]
    assert effective == "2020-05-04"  # latest date in the state-effective-date column


def test_non_document_markup_cannot_supply_citations_or_dates():
    body = (
        f"<html><head><title>COMAR 26.11.04</title></head><body><template>{_MD_BODY}</template>"
        "<table><tr><th>State citation</th><th>State effective date</th></tr>"
        "<tr><td><script>26.11.99</script>26.11.27</td><td><style>7/2/2023</style>7/6/2021</td></tr>"
        "</table><noscript>COMAR 26.11.22</noscript></body></html>"
    )
    assert extract_citations("MD", body) == (["COMAR 26.11.27"], "2021-07-06")


def test_extract_proposed_rule_prose_date_and_empty():
    body = "<p>The regulation became effective on March 3, 2025 in Maryland.</p><p>No citations here.</p>"
    assert extract_citations("MD", body) == ([], "2025-03-03")
    assert extract_citations("VA", "<p>nothing</p>") == ([], None)


def test_extract_prose_dates_can_be_disabled():
    body = "<p>The regulation became effective on November 10, 2025.</p>"
    assert extract_citations("MD", body, prose_dates=False) == ([], None)
    assert extract_citations("MD", body) == ([], "2025-11-10")


@pytest.mark.parametrize(
    "state, title, expected",
    [
        ("MA", "Massachusetts; Amendment to 310 CMR 7.06, Visible Emissions Rule", ["310 CMR 7.06"]),
        ("MO", "Missouri; Revisions to Existing Rule 10 CSR 10-5.570", ["10 CSR 10-5.570"]),
        ("MT", "Montana Administrative Rule Revisions: 17.8.334", ["17.8.334"]),
        (
            "NH",
            "New Hampshire; Env-A 800 Testing, Env-A 619.03 PSD, and Env-A 1200 VOC RACT",
            ["Env-A 1200", "Env-A 619.03", "Env-A 800"],
        ),
        ("OH", "Ohio; OAC Chapter 3745-17 Particulate Matter", ["OAC Chapter 3745-17"]),
        (
            "OH",
            "Ohio Administrative Code Rule 3742-21-17 Portable Fuel Containers",
            ["Ohio Administrative Code Rule 3742-21-17"],
        ),
        ("WY", "Wyoming; Class I Areas Under 40 CFR 51.309", []),
        ("MA", "Massachusetts; 310 CMR 7.06.2 and PM2.5", []),
        ("MO", "Missouri; 310 CMR 7.06", []),
        ("VA", "West Virginia Administrative Code Rule 12-3", []),
        ("MT", "Montana and Idaho; Administrative Rule Revisions: 17.8.334", []),
    ],
)
def test_state_title_references(state, title, expected):
    assert title_citations(state, title) == expected


def test_explicitly_named_codes_follow_the_jurisdiction():
    for name, code in STATE_CODES.items():
        label = f"{name} Administrative Code Section 12.34"
        assert title_citations(code, f"{label}, {label}") == [label]
        assert title_citations(code, f"{label}(c)") == []
    assert title_citations("DC", "District of Columbia Municipal Regulations § 20.5") == [
        "District of Columbia Municipal Regulations § 20.5"
    ]


def test_title_only_does_not_queue_a_body_or_supply_a_date():
    row = _row("2026-06832", "MO") | {"title": "Missouri; Revisions to Existing Rule 10 CSR 10-5.570"}
    assert bspa.attach_citations([row], {}, lambda url: pytest.fail(url)) == (0, 0)
    assert row["body_status"] == "unsupported"
    assert row["state_effective_date"] is None
    assert row["title_citations_json"] == row["state_citations_json"] == '["10 CSR 10-5.570"]'
    assert row["title_sha256"] == hashlib.sha256(row["title"].encode()).hexdigest()


def test_extract_unsupported_state():
    assert "TX" not in CITATION_STATES
    with pytest.raises(KeyError):
        extract_citations("TX", "<p></p>")


# -- Phase 2 orchestration ----------------------------------------------------


def _row(doc: str, state: str, url: str | None = None) -> dict:
    return {
        "document_number": doc,
        "publication_date": "2026-01-01",
        "title": "State program",
        "program": "sip",
        "document_type": "Rule",
        "cfr_title": 40,
        "cfr_part": 52,
        "docket_ids_json": None,
        "html_url": None,
        "jurisdiction": state,
        "state_citations_json": None,
        "state_effective_date": None,
        "_body_html_url": url if url is not None else f"https://fr.test/{doc}.html",
    }


def _prior(tmp_path, rows):
    path = tmp_path / "prior.parquet"
    bspa.write_table(rows, path)
    return bspa.load_prior_citations(path)


def _unavailable(url):
    raise FrBodyUnavailable(f"{url}: HTTP 404")


def test_attach_citations_reuses_prior_and_fetches_each_body_once(tmp_path):
    rows = [_row("A", "VA"), _row("B", "VA"), _row("B", "MD"), _row("C", "TX")]
    bspa.attach_citations(rows[:1], {}, lambda _: "<p>9VAC5-1-1</p>")
    prior = _prior(tmp_path, rows[:1])
    calls: list[str] = []

    def fetch(url: str) -> str:
        calls.append(url)
        return _VA_BODY + _MD_BODY

    fetched, failed = bspa.attach_citations(rows, prior, fetch, pause_s=0)
    assert (fetched, failed) == (1, 0)
    assert calls == ["https://fr.test/B.html"]  # A reused; B fetched once for VA + MD; TX unsupported
    by_key = {(r["document_number"], r["jurisdiction"]): r for r in rows}
    assert by_key["A", "VA"]["state_citations_json"] == '["9VAC5-1-1"]'
    assert json.loads(by_key["B", "VA"]["state_citations_json"]) == ["9VAC5-10-20"]
    assert "COMAR 26.11.08.07" in json.loads(by_key["B", "MD"]["state_citations_json"])
    assert by_key["C", "TX"]["state_citations_json"] is None
    assert [r["body_status"] for r in rows] == ["prior", "checked", "checked", "unsupported"]
    assert rows[3]["title_citations_json"] == "[]"
    assert rows[3]["citation_parser_version"] is None
    assert (
        json.loads(rows[1]["body_evidence_json"])["sha256"]
        == hashlib.sha256((_VA_BODY + _MD_BODY).encode()).hexdigest()
    )


def test_attach_citations_caps_fetches_newest_first():
    rows = [_row(f"D{i}", "VA") | {"publication_date": f"2026-01-{i + 1:02d}"} for i in range(5)]
    calls: list[str] = []

    def fetch(url: str) -> str:
        calls.append(url)
        return _VA_BODY

    assert bspa.attach_citations(rows, {}, fetch, pause_s=0, max_fetches=2) == (2, 0)
    assert calls == ["https://fr.test/D4.html", "https://fr.test/D3.html"]
    assert [r["state_citations_json"] is not None for r in rows] == [False, False, False, True, True]
    assert [r["body_status"] for r in rows] == ["deferred"] * 3 + ["checked"] * 2


def test_body_limit_applies_even_to_a_larger_requested_batch():
    rows = [_row(str(i), "MD") for i in range(201)]
    assert bspa.attach_citations(rows, {}, lambda _: "<p>No match</p>", pause_s=0, max_fetches=201) == (200, 0)
    assert sum(row["body_status"] == "deferred" for row in rows) == 1


def test_attach_citations_tolerates_isolated_failures():
    rows = [_row(str(i), "VA") for i in range(100)]

    def fetch(url: str) -> str:
        if url.endswith("/7.html"):
            raise FrBodyUnavailable(f"{url}: HTTP 404")
        return _VA_BODY

    fetched, failed = bspa.attach_citations(rows, {}, fetch, pause_s=0)
    assert (fetched, failed) == (99, 1)
    assert rows[7]["state_citations_json"] is None  # retried next run
    assert rows[7]["body_status"] == "failed"
    assert rows[8]["state_citations_json"] == '["9VAC5-10-20"]'


def test_attach_citations_drops_effective_dates_after_publication():
    body = "<p>The revision became effective on March 3, 2026.</p>"
    sip = _row("S", "VA") | {"program": "sip", "publication_date": "2026-04-01"}
    late = _row("L", "VA") | {"program": "sip", "publication_date": "2026-02-01"}
    ust = _row("U", "VA") | {"program": "ust", "publication_date": "2026-04-01"}
    bspa.attach_citations([sip, late, ust], {}, lambda url: body, pause_s=0)
    assert sip["state_effective_date"] == "2026-03-03"
    assert late["state_effective_date"] is None  # after publication: the federal action's date
    assert ust["state_effective_date"] is None  # no prose fallback outside CAA programs


def test_dates_filter_before_ranking_and_fallback():
    table = "<table><tr><th>State effective date</th></tr><tr><td>7/6/2021</td></tr><tr><td>4/5/2024</td></tr></table>"
    prose = (
        "<p>The revision became effective on April 1, 2024.</p><p>Another revision became effective on May 2, 2024.</p>"
    )
    bodies = {"table": table + prose, "fallback": table.replace("7/6/2021", "") + prose}
    rows = [_row(name, "MD", name) | {"publication_date": "2024-04-01"} for name in bodies]
    bspa.attach_citations(rows, {}, bodies.__getitem__, pause_s=0)
    assert [r["state_citations_json"] for r in rows] == ["[]", "[]"]
    assert [r["state_effective_date"] for r in rows] == ["2021-07-06", "2024-04-01"]
    for row in rows:
        assert json.loads(row["body_evidence_json"])["state_effective_date"] == row["state_effective_date"]


def test_shared_document_only_uses_dates_tied_to_the_state():
    body = (
        "<p>Maryland's rule COMAR 26.11.08.10 became effective on July 5, 2022.</p>"
        "<p>Utah proposes amending R307-101-3.</p>"
        "<table><tr><th>State citation</th><th>State effective date</th></tr>"
        "<tr><td>9 VAC 5-10-20</td><td>04/11/2024</td></tr>"
        "<tr><td>Regional haze</td><td>7/6/2025</td></tr></table>"
    )
    rows = [
        _row("A", state) | {"title": "Air Plan Approval; Maryland, Virginia, and Utah"} for state in ("MD", "VA", "UT")
    ]
    assert bspa.attach_citations(rows, {}, lambda _: body) == (1, 0)
    for row, citation, day in zip(
        rows, ["COMAR 26.11.08.10", "9VAC5-10-20", "R307-101-3"], ["2022-07-05", "2024-04-11", None], strict=True
    ):
        assert json.loads(row["state_citations_json"]) == [citation]
        assert row["state_effective_date"] == json.loads(row["body_evidence_json"])["state_effective_date"] == day


def test_date_scope_depends_on_the_title_even_when_documents_share_a_url(tmp_path):
    md = _row("A", "MD", "fixture") | {"title": "Air Plan Approval; Maryland"}
    va = _row("B", "VA", "fixture") | {"title": "Air Plan Approval; Virginia and Texas"}

    def fetch(_):
        return "<table><tr><th>State effective date</th></tr><tr><td>12/05/1999</td></tr></table>"

    first = [md.copy()]
    bspa.attach_citations(first, {}, fetch)
    assert first[0]["state_effective_date"] == "1999-12-05"
    for prior in (_prior(tmp_path, first), {}):
        rows = [md.copy(), va.copy()]
        assert bspa.attach_citations(rows, prior, fetch) == (1, 0)
        assert [row["state_effective_date"] for row in rows] == ["1999-12-05", None]


@pytest.mark.parametrize(
    "title",
    [
        "Approval of the Maryland and Virginia State Implementation Plans",
        "Approval of the Maryland and the Commonwealth of Virginia State Implementation Plans",
        "Approval of the Maryland and VA State Implementation Plans",
        "Air Plan Approval; Maryland and Virginia State Implementation Plans",
        "Air Plan Approval; MD and VA State Implementation Plans",
    ],
)
def test_inline_plan_list_separates_dates_in_tables_and_prose(title):
    body = (
        "<table><tr><th>State citation</th><th>State effective date</th></tr>"
        "<tr><td>9 VAC 5-10-20</td><td>04/11/2024</td></tr></table>"
    )
    rows = [_row("A", state) | {"title": title} for state in states_in_title(title)]
    assert bspa.attach_citations(rows, {}, lambda _: body) == (1, 0)
    assert {r["jurisdiction"]: r["state_effective_date"] for r in rows} == {"MD": None, "VA": "2024-04-11"}

    prose = "<p>COMAR 26.11.27 became effective on July 6, 2021.</p>"
    assert bspa.attach_citations(rows, {}, lambda _: prose) == (1, 0)
    assert {r["jurisdiction"]: r["state_effective_date"] for r in rows} == {"MD": "2021-07-06", "VA": None}


def test_other_jurisdictions_require_a_date_citation_but_area_and_company_names_do_not():
    title = (
        "State and Local Jurisdictions Where a Federal Operating Permits Program Became Effective "
        "on December 1, 2001-Connecticut; Maryland"
    )
    rows = [
        _row("02-2834", "MD") | {"title": title, "publication_date": "2002-02-06"},
        _row("B", "VA") | {"title": "Air Plan Approval; Virginia; Source-Specific Permits in Metropolitan Washington"},
        _row("C", "VA") | {"title": "Air Plan Approval; Virginia; Opacity Limit at Georgia-Pacific Corporation"},
    ]
    body = "<p>The revision became effective on July 31, 1996.</p>"
    assert bspa.attach_citations(rows, {}, lambda _: body, pause_s=0) == (3, 0)
    assert [r["state_effective_date"] for r in rows] == [None, "1996-07-31", "1996-07-31"]


def test_foreign_citations_cannot_supply_dates_even_if_the_title_selects_one_state():
    table = (
        "<table><tr><th>State citation</th><th>State effective date</th></tr>"
        "<tr><td>9 VAC 5-10-20</td><td>04/11/2024</td></tr></table>"
    )
    prose = (
        "<p>9 VAC 5-10-20 became effective on April 11, 2024.</p>"
        "<p>COMAR 26.11.27 became effective on July 6, 2021.</p>"
    )
    assert extract_citations("MD", table) == ([], None)
    assert extract_citations("MD", prose) == (["COMAR 26.11.27"], "2021-07-06")
    assert extract_citations("VA", prose.replace("2021", "2025")) == (["9VAC5-10-20"], "2024-04-11")
    assert extract_citations("MD", table + prose) == (["COMAR 26.11.27"], "2021-07-06")
    assert extract_citations("MD", table.replace("9 VAC 5-10-20", "R307-101-3")) == ([], None)


def test_federal_prose_and_unattributed_utah_dates():
    federal = "<p>The prior federal rule became effective on July 5, 2022.</p>"
    approval = "<p>A program revision application was approved by EPA and became effective on November 10, 2025.</p>"
    assert extract_citations("VA", federal) == ([], None)
    assert extract_citations("MD", approval) == ([], None)
    assert extract_citations("UT", federal + "<p>R307-101-3</p>" + _MD_BODY) == (["R307-101-3"], None)


def test_textless_responses_count_toward_the_outage_limit():
    rows = [_row(str(i), "MD") for i in range(6)]
    with pytest.raises(RuntimeError, match="6 of 6 body fetches failed"):
        bspa.attach_citations(rows, {}, lambda _: "<script>window.location.reload()</script>", pause_s=0)


def test_attach_citations_aborts_on_widespread_failure():
    rows = [_row(str(i), "VA") for i in range(20)]

    def fetch(url: str) -> str:
        raise FrBodyUnavailable(f"{url}: HTTP 503 after 4 attempts")

    with pytest.raises(RuntimeError, match="refusing to write"):
        bspa.attach_citations(rows, {}, fetch, pause_s=0)


# -- End to end ---------------------------------------------------------------


def _write_fr(path: Path) -> None:
    def doc(num, title, refs, dtype="Rule", date="2026-04-23"):
        return {
            "document_number": num,
            "title": title,
            "document_type": dtype,
            "publication_date": date,
            "cfr_references_json": json.dumps(refs),
            "docket_ids_json": json.dumps([f"EPA-{num}"]),
            "html_url": f"https://www.federalregister.gov/d/{num}",
            "body_html_url": f"https://fr.test/{num}.html",
        }

    rows = [
        doc("2020-05004", _UT_TITLE, [{"title": 40, "part": 52}], dtype="Proposed Rule", date="2020-03-13")
        | {"body_html_url": None},
        doc("2026-07885", "Air Plan Approval; Virginia; Definition of VOC", [{"title": 40, "part": 52}]),
        doc(
            "2025-05913",
            "Air Plan Approval; District of Columbia, Maryland, Virginia; Clean Data Determination",
            [{"title": "40", "part": "52"}],
            date="2025-04-04",
        ),
        doc("2024-00001", "Texas: Final Authorization of State Hazardous Waste", [{"title": 40, "part": 271}]),
        doc("2024-00002", "Safety Zone; James River, Virginia", [{"title": 33, "part": 165}]),
        doc("2024-00003", "Air Plan Approval; Virginia; Notice only", [{"title": 40, "part": 52}], dtype="Notice"),
    ]
    pq.write_table(pa.Table.from_pylist(rows), path)


def test_build_end_to_end(tmp_path, monkeypatch):
    _write_fr(tmp_path / "federal_register.parquet")
    monkeypatch.setattr(bspa.r2, "download", lambda key, dest: False)
    monkeypatch.setattr(bspa, "FETCH_PAUSE_S", 0)

    fetched: list[str] = []

    def fetch(url: str) -> str:
        fetched.append(url)
        return _VA_BODY + _MD_BODY

    out = bspa.build_state_program_approvals(tmp_path, fetch=fetch)
    table = pq.read_table(out)

    # Schema matches what the data dictionary documents.
    con = duckdb.connect()
    described = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{out}')").fetchall()
    assert [(c[0], c[1]) for c in described] == dd.DERIVED_SCHEMAS["state_program_approvals"]

    rows = table.to_pylist()
    keys = [(r["jurisdiction"], r["document_number"]) for r in rows]
    # Sorted by jurisdiction, newest first within a state. Safety zone and the
    # Notice are excluded.
    assert keys == [
        ("DC", "2025-05913"),
        ("MD", "2025-05913"),
        ("TX", "2024-00001"),
        ("UT", "2020-05004"),
        ("VA", "2026-07885"),
        ("VA", "2025-05913"),
    ]
    by_key = {(r["jurisdiction"], r["document_number"]): r for r in rows}
    va = by_key["VA", "2026-07885"]
    assert va["program"] == "sip" and (va["cfr_title"], va["cfr_part"]) == (40, 52)
    assert va["state_citations_json"] == '["9VAC5-10-20"]'
    assert va["state_effective_date"] == "2024-04-11"
    assert by_key["TX", "2024-00001"]["program"] == "rcra"
    assert by_key["TX", "2024-00001"]["state_citations_json"] is None
    assert by_key["DC", "2025-05913"]["state_citations_json"] is None
    assert sorted(fetched) == ["https://fr.test/2025-05913.html", "https://fr.test/2026-07885.html"]

    utah = by_key["UT", "2020-05004"]
    assert (utah["publication_date"], utah["document_type"]) == ("2020-03-13", "Proposed Rule")
    assert utah["title_sha256"] == hashlib.sha256(_UT_TITLE.encode()).hexdigest()
    assert utah["title_citations_json"] == utah["state_citations_json"] == '["R307-101-3"]'
    assert utah["body_status"] == "missing_locator"
    assert utah["state_effective_date"] is utah["body_evidence_json"] is None
    assert utah["citation_parser_version"] == PARSER_VERSIONS["UT"]

    # A second run with the first output as the prior table fetches nothing.
    prior = tmp_path / "_state_program_approvals_prior.parquet"
    out.rename(prior)
    fetched.clear()
    bspa.build_state_program_approvals(tmp_path, fetch=fetch)
    assert fetched == []
    assert not prior.exists()
    # Offline repeat with only the local output available.
    bspa.build_state_program_approvals(tmp_path, fetch=fetch)
    assert fetched == []


def _legacy_prior(tmp_path, rows):
    legacy = tmp_path / "legacy.parquet"
    table = pa.Table.from_pylist(rows, schema=pa.schema(list(bspa.SCHEMA)[:12]))
    pq.write_table(table.replace_schema_metadata({b"spicy_regs.citation_parser_version": b"1"}), legacy)
    return bspa.load_prior_citations(legacy)


def test_legacy_results_are_preserved_until_checked_without_fabricating_a_source(tmp_path):
    # Published results include a Maryland date with an explicitly empty citation list.
    rows = [
        _row("2026-24043", "VA")
        | {
            "publication_date": "2026-11-27",
            "state_citations_json": '["9VAC5-80-10", "9VAC5-80-1105", "9VAC5-80-120"]',
            "state_effective_date": "2025-07-30",
        },
        _row("2026-24042", "MD") | {"publication_date": "2026-11-27", "state_citations_json": '["COMAR 26.11.27"]'},
        _row("2024-06415", "MD")
        | {
            "publication_date": "2024-04-01",
            "state_citations_json": "[]",
            "state_effective_date": "2021-07-06",
        },
    ]
    prior = _legacy_prior(tmp_path, rows)
    expected = [(r["state_citations_json"], r["state_effective_date"]) for r in rows]
    for row in rows:
        row.update(state_citations_json=None, state_effective_date=None)
    assert bspa.attach_citations(rows, prior, _unavailable, max_fetches=1) == (0, 1)
    assert [(r["state_citations_json"], r["state_effective_date"]) for r in rows] == expected
    assert sorted(r["body_status"] for r in rows) == ["deferred", "deferred", "failed"]
    for row in rows:
        evidence = json.loads(row["body_evidence_json"])
        assert evidence["url"] is evidence["sha256"] is evidence["checked_at"] is None
        assert evidence["parser_version"] == 1 and evidence["used"]
    assert bspa.attach_citations(rows, _prior(tmp_path, rows), lambda _: _MD_BODY, max_fetches=1) == (1, 0)
    assert rows[1]["body_status"] == "checked"
    assert json.loads(rows[1]["body_evidence_json"])["sha256"] == hashlib.sha256(_MD_BODY.encode()).hexdigest()
    assert rows[2]["state_effective_date"] == "2021-07-06"


def test_legacy_multistate_date_needs_a_state_specific_check(tmp_path, monkeypatch):
    rows = [_row("A", state) | {"title": "Air Plan Approval; Maryland and Virginia"} for state in ("MD", "VA")]
    citations = ["[]", '["9VAC5-10-20"]']
    legacy = [
        row | {"state_citations_json": c, "state_effective_date": "2004-06-15"}
        for row, c in zip(rows, citations, strict=True)
    ]
    prior = _legacy_prior(tmp_path, legacy)
    for limit, status in [(0, "deferred"), (1, "failed")]:
        assert bspa.attach_citations(rows, prior, _unavailable, max_fetches=limit) == (0, limit)
        assert [r["state_citations_json"] for r in rows] == citations
        for row in rows:
            assert row["body_status"] == status and row["state_effective_date"] is None
            evidence = json.loads(row["body_evidence_json"])
            assert evidence["state_effective_date"] == "2004-06-15"
            assert evidence["used"] and evidence["date_used"] is False
        prior = _prior(tmp_path, rows)

    body = "<p>COMAR 26.11.27 became effective on July 6, 2021.</p>"
    assert bspa.attach_citations(rows, prior, lambda _: body) == (1, 0)
    assert [r["state_effective_date"] for r in rows] == ["2021-07-06", None]
    assert [r["body_status"] for r in rows] == ["checked", "checked"]
    qualified = rows[0]["body_evidence_json"]
    assert "date_used" not in json.loads(qualified)
    monkeypatch.setitem(PARSER_VERSIONS, "MD", PARSER_VERSIONS["MD"] + 1)
    assert bspa.attach_citations(rows, _prior(tmp_path, rows), _unavailable) == (0, 1)
    assert rows[0]["state_effective_date"] == "2021-07-06" and rows[0]["body_evidence_json"] == qualified


def test_prior_utah_date_is_withheld_then_rechecked_even_when_bytes_match(tmp_path):
    row = _row("A", "UT") | {"title": "Air Plan Approval; Utah"}
    body = "<p>R307-101-3 became effective on December 5, 1999.</p>"
    bspa.attach_citations([row], {}, lambda _: body)
    draft = json.loads(row["body_evidence_json"]) | {"parser_version": 1, "state_effective_date": "1999-12-05"}
    row["body_evidence_json"] = json.dumps(draft)
    assert bspa.attach_citations([row], _prior(tmp_path, [row]), _unavailable) == (0, 1)
    assert row["state_effective_date"] is None and row["state_citations_json"] == '["R307-101-3"]'
    assert json.loads(row["body_evidence_json"]) == draft | {"date_used": False}
    assert bspa.attach_citations([row], _prior(tmp_path, [row]), lambda _: body) == (1, 0)
    assert row["state_effective_date"] is json.loads(row["body_evidence_json"])["state_effective_date"] is None


@pytest.mark.parametrize(
    "title, version",
    [
        ("Approval of the Maryland and Virginia State Implementation Plans", 1),
        ("Approval of the Maryland and Virginia State Implementation Plans", 2),
        ("Approval of the Maryland State Implementation Plan and the Virginia State Implementation Plan", 2),
    ],
)
def test_inline_plan_list_withholds_old_date_until_recheck(tmp_path, title, version):
    row = _row("A", "MD") | {"title": title}
    body = "<p>9 VAC 5-10-20 became effective on April 11, 2024.</p>"
    bspa.attach_citations([row], {}, lambda _: body)
    old = json.loads(row["body_evidence_json"]) | {"parser_version": version, "state_effective_date": "2024-04-11"}
    row["body_evidence_json"] = json.dumps(old)
    assert bspa.attach_citations([row], _prior(tmp_path, [row]), _unavailable, max_fetches=0) == (0, 0)
    assert row["body_status"] == "deferred" and row["state_effective_date"] is None
    assert json.loads(row["body_evidence_json"]) == old | {"date_used": False}
    assert bspa.attach_citations([row], _prior(tmp_path, [row]), lambda _: body) == (1, 0)
    assert row["state_effective_date"] is json.loads(row["body_evidence_json"])["state_effective_date"] is None


def test_prior_check_that_already_required_a_citation_keeps_its_date(tmp_path):
    row = _row("A", "MD") | {"title": "Air Plan Approval; Maryland and Virginia"}
    bspa.attach_citations([row], {}, lambda _: "<p>COMAR 26.11.27 became effective on July 6, 2021.</p>")
    old = json.loads(row["body_evidence_json"]) | {"parser_version": 2}
    row["body_evidence_json"] = json.dumps(old)
    assert bspa.attach_citations([row], _prior(tmp_path, [row]), _unavailable) == (0, 1)
    assert row["state_effective_date"] == "2021-07-06"
    assert json.loads(row["body_evidence_json"]) == old


def test_parser_change_rechecks_only_affected_state_preserving_old_success(tmp_path, monkeypatch):
    rows = [_row("A", "VA"), _row("B", "VA"), _row("C", "MD")]

    def unchanged(_):
        return _VA_BODY + _MD_BODY

    bspa.attach_citations(rows, {}, unchanged, pause_s=0)
    old = [r["body_evidence_json"] for r in rows]
    monkeypatch.setitem(PARSER_VERSIONS, "VA", PARSER_VERSIONS["VA"] + 1)
    assert bspa.attach_citations(rows, _prior(tmp_path, rows), unchanged, max_fetches=1) == (1, 0)
    assert [r["body_status"] for r in rows] == ["checked", "deferred", "prior"]
    assert rows[1]["body_evidence_json"] == old[1]
    assert rows[1]["state_citations_json"] == '["9VAC5-10-20"]'
    assert rows[1]["state_effective_date"] == "2024-04-11"
    assert json.loads(old[1])["parser_version"] < rows[1]["citation_parser_version"]
    assert bspa.attach_citations(rows, _prior(tmp_path, rows), unchanged, max_fetches=1) == (1, 0)
    assert [r["body_status"] for r in rows] == ["prior", "checked", "prior"]
    assert json.loads(rows[1]["body_evidence_json"])["parser_version"] == PARSER_VERSIONS["VA"]
    assert rows[2]["body_evidence_json"] == old[2]


def test_same_url_recheck_detects_correction_and_skips_unchanged_parse(tmp_path, monkeypatch):
    rows = [_row("A", "UT") | {"title": _UT_TITLE}]
    row = rows[0]
    original = "<p>R307-101-3 and R307-101-4</p>"
    bspa.attach_citations(rows, {}, lambda _: original)
    first = json.loads(row["body_evidence_json"])
    assert first["citations"] == ["R307-101-3", "R307-101-4"]
    assert json.loads(row["state_citations_json"]) == first["citations"]  # no double counting the title hit
    assert datetime.fromisoformat(row["body_due_at"]) - datetime.fromisoformat(first["checked_at"]) == timedelta(
        days=30
    )

    with monkeypatch.context() as m:
        m.setattr(bspa, "extract_citations", lambda *_args, **_kw: pytest.fail("unchanged HTML parsed again"))
        assert bspa.attach_citations(rows, _prior(tmp_path, rows), _unavailable) == (0, 0)
        assert row["body_status"] == "prior" and json.loads(row["body_evidence_json"]) == first
        row["body_due_at"] = first["checked_at"]
        assert bspa.attach_citations(rows, _prior(tmp_path, rows), lambda _: original) == (1, 0)
        assert row["body_status"] == "checked"
        assert json.loads(row["body_evidence_json"])["checked_at"] > first["checked_at"]

    row["body_due_at"] = first["checked_at"]
    corrected = "<p>R307-101-5</p>"
    bspa.attach_citations(rows, _prior(tmp_path, rows), lambda _: corrected)
    assert json.loads(row["state_citations_json"]) == ["R307-101-3", "R307-101-5"]
    evidence = json.loads(row["body_evidence_json"])
    assert evidence["sha256"] == hashlib.sha256(corrected.encode()).hexdigest()
    assert evidence["citations"] == ["R307-101-5"]


@pytest.mark.parametrize(
    "change",
    [
        {"title": "Air Plan Approval; Virginia; 9VAC5-20-1"},
        {"program": "ust"},
        {"_body_html_url": "https://fr.test/new"},
    ],
)
def test_changed_input_keeps_old_evidence_out_of_public_results(tmp_path, change):
    row = _row("A", "VA")
    bspa.attach_citations([row], {}, lambda _: _VA_BODY)
    prior = _prior(tmp_path, [row])
    row.update(change)
    assert bspa.attach_citations([row], prior, _unavailable) == (0, 1)
    assert row["body_status"] == "failed"
    assert row["state_citations_json"] == ('["9VAC5-20-1"]' if "title" in change else None)
    assert row["state_effective_date"] is None
    old = json.loads(row["body_evidence_json"])
    assert old["used"] is False
    assert old["citations"] == ["9VAC5-10-20"] and old["state_effective_date"] == "2024-04-11"
    assert bspa.attach_citations([row], _prior(tmp_path, [row]), lambda _: "<p>Revised rule</p>") == (1, 0)
    assert row["body_status"] == "checked"
    assert json.loads(row["body_evidence_json"])["citations"] == []


@pytest.mark.parametrize(
    "empty_html",
    [
        "<div><p>&nbsp;</p></div>",
        "<html><body><script>document.body.innerHTML = '';</script></body></html>",
        "<style>body {color: red}</style>",
        "<head><title>Loading...</title><style>body {color: red}</style></head><body></body>",
    ],
)
def test_failed_recheck_preserves_success_without_starving_backlog(tmp_path, empty_html):
    rows = [_row("A", "MD"), _row("B", "MD")]
    bspa.attach_citations(rows, {}, lambda _: _MD_BODY, max_fetches=1)
    evidence = rows[0]["body_evidence_json"]
    rows[0]["body_due_at"] = rows[1]["body_due_at"]
    assert bspa.attach_citations(rows, _prior(tmp_path, rows), lambda _: empty_html, max_fetches=1) == (0, 1)
    assert [r["body_status"] for r in rows] == ["failed", "deferred"]
    assert rows[0]["body_evidence_json"] == evidence and rows[0]["state_effective_date"] == "2020-05-04"
    rows.append(_row("C", "MD") | {"publication_date": "2026-12-01"})
    calls = []

    def fetch(url):
        calls.append(url)
        return "<p>Nothing cited.</p>"

    bspa.attach_citations(rows, _prior(tmp_path, rows[:2]), fetch, max_fetches=1)
    assert calls == [rows[1]["_body_html_url"]]
    assert [r["body_status"] for r in rows] == ["deferred", "checked", "deferred"]
    assert rows[1]["state_citations_json"] == "[]"
    assert rows[2]["title_citations_json"] == "[]" and rows[2]["state_citations_json"] is None
    bspa.attach_citations(rows, _prior(tmp_path, rows), fetch, max_fetches=1)
    assert calls[-1] == rows[0]["_body_html_url"]
    assert rows[0]["state_citations_json"] == "[]" and rows[0]["state_effective_date"] is None


def test_citation_cache_does_not_cross_issue_dates(tmp_path):
    first = _row("00-111", "VA", "https://fr.test/14") | {"publication_date": "2000-01-14"}
    second = _row("00-111", "VA", "https://fr.test/18") | {"publication_date": "2000-01-18"}
    bspa.attach_citations([first], {}, lambda _: "<p>9VAC5-1-14</p>")
    rows = [first, second]
    assert bspa.attach_citations(rows, _prior(tmp_path, [first]), lambda _: "<p>9VAC5-1-18</p>") == (1, 0)
    assert [r["state_citations_json"] for r in rows] == ['["9VAC5-1-14"]', '["9VAC5-1-18"]']
    assert bspa.attach_citations(rows, _prior(tmp_path, rows), _unavailable) == (0, 0)


def test_failed_write_leaves_prior_and_output_available_for_retry(tmp_path, monkeypatch):
    _write_fr(tmp_path / "federal_register.parquet")
    prior = tmp_path / "_state_program_approvals_prior.parquet"
    pq.write_table(pa.Table.from_pylist([], schema=bspa.SCHEMA), prior)
    out = tmp_path / bspa.OUTPUT
    out.write_bytes(prior.read_bytes())

    def interrupted(table, path, **kwargs):
        path.write_bytes(b"partial")
        raise OSError("interrupted")

    monkeypatch.setattr(bspa.pq, "write_table", interrupted)
    with pytest.raises(OSError, match="interrupted"):
        bspa.build_state_program_approvals(tmp_path, fetch=lambda _: _VA_BODY)
    assert out.read_bytes() == prior.read_bytes()
    assert not list(tmp_path.glob("*.tmp"))
