"""Hermetic tests for the OIRA EO 12866 ingest (no network).

Covers the parts with real logic: picking exports off reginfo.gov's report
list page, parsing review and meeting XML into normalized dicts (including the
quirks of the real files: no ``<?xml`` declaration in old files, double-escaped
entities and ``DD-MON-YY`` dates in the meeting log, a missing ``MEETING_ID``),
dropping YTD rows that a per-year file already covers, shaping into the
published columns, and failing loudly when an export is missing. HTTP is served
by ``httpx.MockTransport``.
"""

from __future__ import annotations

from datetime import date
import json
import os
import subprocess
import sys
from collections.abc import Callable
from io import StringIO
from pathlib import Path

import httpx
import pyarrow.parquet as pq
import pytest
import yaml

from spicy_regs.sources import oira
from spicy_regs.sources.oira import (
    OiraMeetingsReader,
    OiraReviewsReader,
    OiraUnavailable,
    _is_xml,
    meeting_files,
    parse_report_list,
    review_files,
)
from spicy_regs.transforms.build_oira import (
    MEETING_COLUMNS,
    REVIEW_COLUMNS,
    build_oira_meetings,
    build_oira_reviews,
    meeting_originals_for_upload,
)

_REPORT_LIST = """
<html><body>
<a href="/public/do/XMLViewFileAction?f=REGINFO_RIN_DATA_202510.xml">agenda</a>
<a href="/public/do/XMLViewFileAction?f=AGY_AGENCY_LIST.xml">agencies</a>
<a href="/public/do/XMLViewFileAction?f=EO_RULE_COMPLETED_1995.xml">1995</a>
<a href="/public/do/XMLViewFileAction?f=EO_RULE_COMPLETED_2025.xml">2025</a>
<a href="/public/do/XMLViewFileAction?f=EO_RULE_COMPLETED_YTD.xml">ytd</a>
<a href="/public/do/XMLViewFileAction?f=EO_RULE_COMPLETED_30_DAYS.xml">30 days</a>
<a href="/public/do/XMLViewFileAction?f=EO_RULES_UNDER_REVIEW.xml">pending</a>
<a href="/public/do/XMLViewFileAction?f=EO_12866_Meeting_Data_First_Half_2024.xml">m1</a>
<a href="/public/do/XMLViewFileAction?f=EO_12866_Meeting_Data_Second_Half_2024.xml">m2</a>
</body></html>
"""

_AGENCIES = b"""<?xml version="1.0" encoding="UTF-8"?>
<OIRA_DATA RUNDATE="2026-11-12">
<AGENCY><NAME>Office of Air and Radiation</NAME><ACRONYM>OAR</ACRONYM><AGENCY_CODE>2060</AGENCY_CODE></AGENCY>
<AGENCY><NAME>Agricultural Marketing Service</NAME><ACRONYM>AMS</ACRONYM><AGENCY_CODE>0581</AGENCY_CODE></AGENCY>
</OIRA_DATA>
"""

# Old files open directly on the root element, with no XML declaration.
_REVIEWS_1995 = b"""<OIRA_DATA
xmlns:xsi="http://www.w3.org/2000/10/XMLSchema-instance">
<REGACT>
<AGENCY_CODE>2060</AGENCY_CODE>
<RIN>2060-AA01</RIN>
<TITLE>An Old
  Rule </TITLE>
<STAGE>Final Rule</STAGE>
<ECONOMICALLY_SIGNIFICANT>No</ECONOMICALLY_SIGNIFICANT>
<DATE_RECEIVED>1994-12-01</DATE_RECEIVED>
<LEGAL_DEADLINE>None</LEGAL_DEADLINE>
<DATE_COMPLETED>1995-01-30</DATE_COMPLETED>
<DECISION>Consistent w/no change</DECISION>
<DATE_PUBLISHED>1995-02-15</DATE_PUBLISHED>
</REGACT>
</OIRA_DATA>
"""

_REVIEWS_2025 = b"""<?xml version="1.0" encoding="UTF-8"?>
<OIRA_DATA RUNDATE="2025-12-31">
<REGACT>
<AGENCY_CODE>9999</AGENCY_CODE>
<RIN>9999-AA01</RIN>
<TITLE>Unknown Agency Rule</TITLE>
<STAGE>Proposed Rule</STAGE>
<ECONOMICALLY_SIGNIFICANT>Yes</ECONOMICALLY_SIGNIFICANT>
<DATE_RECEIVED>2025-03-01</DATE_RECEIVED>
<LEGAL_DEADLINE>Statutory</LEGAL_DEADLINE>
<DATE_COMPLETED>2025-06-01</DATE_COMPLETED>
<DECISION>Consistent with Change</DECISION>
<DATE_PUBLISHED></DATE_PUBLISHED>
<MAJOR>Yes</MAJOR>
<UNFUNDED_MANDATES>No</UNFUNDED_MANDATES>
<TCJA>No</TCJA>
</REGACT>
</OIRA_DATA>
"""

# The first record concluded in 2025, which has its own file: it must be dropped.
_REVIEWS_YTD = b"""<?xml version="1.0" encoding="UTF-8"?>
<OIRA_DATA RUNDATE="2026-01-05">
<REGACT>
<AGENCY_CODE>9999</AGENCY_CODE>
<RIN>9999-AA01</RIN>
<TITLE>Unknown Agency Rule</TITLE>
<STAGE>Proposed Rule</STAGE>
<DATE_RECEIVED>2025-03-01</DATE_RECEIVED>
<DATE_COMPLETED>2025-06-01</DATE_COMPLETED>
<DECISION>Consistent with Change</DECISION>
</REGACT>
<REGACT>
<AGENCY_CODE>2060</AGENCY_CODE>
<RIN>2060-AV12</RIN>
<TITLE>A New Rule</TITLE>
<STAGE>Final Rule</STAGE>
<DATE_RECEIVED>2025-12-20</DATE_RECEIVED>
<DATE_COMPLETED>2026-01-02</DATE_COMPLETED>
<DECISION>Withdrawn</DECISION>
<MAJOR> </MAJOR>
</REGACT>
</OIRA_DATA>
"""

_REVIEWS_PENDING = b"""<?xml version="1.0" encoding="UTF-8"?>
<OIRA_DATA RUNDATE="2026-01-05">
<REGACT>
<AGENCY_CODE>2060</AGENCY_CODE>
<RIN>2060-AV99</RIN>
<TITLE>Pending Rule</TITLE>
<STAGE>Proposed Rule</STAGE>
<ECONOMICALLY_SIGNIFICANT>No</ECONOMICALLY_SIGNIFICANT>
<DATE_RECEIVED>2026-01-03</DATE_RECEIVED>
<LEGAL_DEADLINE>None</LEGAL_DEADLINE>
</REGACT>
</OIRA_DATA>
"""

# The first-half file has no MEETING_ID; text is double-escaped in both.
_MEETINGS_H1 = b"""<?xml version='1.0'  encoding='Cp1252' ?>
<RESULTS>
	<ROW>
		<RIN>0581-AE30</RIN>
		<TITLE>Fed Cattle</TITLE>
		<AGENCYSUBAGENCYACRONYM>0581-USDA/AMS</AGENCYSUBAGENCYACRONYM>
		<RULE_STAGE_DESC>Prerule Stage</RULE_STAGE_DESC>
		<MEETINGDATETIME>08-MAY-24</MEETINGDATETIME>
		<REQUESTOR>Ranchers &amp;#040;R-CALF&amp;#041; &amp;amp; Friends</REQUESTOR>
		<REQUESTOR_NAME>Jane  Doe</REQUESTOR_NAME>
		<TYPE_CD>C</TYPE_CD>
		<MEETING_TYPE>Completed</MEETING_TYPE>
		<SUMMARY></SUMMARY>
	</ROW>
	<ROW>
		<RIN>0581-AE30</RIN>
		<TITLE>Fed Cattle</TITLE>
		<AGENCYSUBAGENCYACRONYM>0581-USDA/AMS</AGENCYSUBAGENCYACRONYM>
		<RULE_STAGE_DESC>Prerule Stage</RULE_STAGE_DESC>
		<MEETINGDATETIME>08-MAY-24</MEETINGDATETIME>
		<REQUESTOR>Second Group</REQUESTOR>
		<REQUESTOR_NAME>John Roe</REQUESTOR_NAME>
		<TYPE_CD>C</TYPE_CD>
		<MEETING_TYPE>Completed</MEETING_TYPE>
		<SUMMARY></SUMMARY>
	</ROW>
</RESULTS>
"""

_MEETINGS_H2 = b"""<?xml version='1.0'  encoding='Cp1252' ?>
<RESULTS>
	<ROW>
		<RIN>1018-BH58</RIN>
		<MEETING_ID>516723</MEETING_ID>
		<TITLE>Critical Habitat</TITLE>
		<AGENCYSUBAGENCYACRONYM>1018-DOI/FWS</AGENCYSUBAGENCYACRONYM>
		<RULE_STAGE_DESC>Proposed Rule Stage</RULE_STAGE_DESC>
		<MEETINGDATETIME>11-JUL-24</MEETINGDATETIME>
		<REQUESTOR>Center for Biological Diversity</REQUESTOR>
		<REQUESTOR_NAME>Stephanie Kurose</REQUESTOR_NAME>
		<TYPE_CD>N</TYPE_CD>
		<MEETING_TYPE>No Show</MEETING_TYPE>
		<SUMMARY>Discussed habitat.</SUMMARY>
	</ROW>
</RESULTS>
"""

_HTML_ERROR = b"\n\n\n<html lang='en'><head><title>Error</title></head></html>"

_FILES = {
    "AGY_AGENCY_LIST.xml": _AGENCIES,
    "EO_RULE_COMPLETED_1995.xml": _REVIEWS_1995,
    "EO_RULE_COMPLETED_2025.xml": _REVIEWS_2025,
    "EO_RULE_COMPLETED_YTD.xml": _REVIEWS_YTD,
    "EO_RULES_UNDER_REVIEW.xml": _REVIEWS_PENDING,
    "EO_12866_Meeting_Data_First_Half_2024.xml": _MEETINGS_H1,
    "EO_12866_Meeting_Data_Second_Half_2024.xml": _MEETINGS_H2,
}


@pytest.fixture(autouse=True)
def _no_delay(monkeypatch):
    monkeypatch.delenv("OIRA_MEETING_ORIGINALS_DIR", raising=False)
    monkeypatch.setattr(oira, "_REQUEST_DELAY_S", 0)
    monkeypatch.setattr(oira.time, "sleep", lambda _s: None)


def _client(
    files: dict[str, bytes] | None = None,
    *,
    on_file: Callable[[str], httpx.Response] | None = None,
    report: str = _REPORT_LIST,
):
    files = _FILES if files is None else files
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/XMLReportList"):
            return httpx.Response(200, text=report)
        name = request.url.params["f"]
        requested.append(name)
        if on_file is not None:
            return on_file(name)
        # reginfo.gov answers a missing file with 200 + an HTML error page.
        return httpx.Response(200, content=files.get(name, _HTML_ERROR))

    return httpx.Client(transport=httpx.MockTransport(handler)), requested


# --------------------------------------------------------------------------- #
# File discovery
# --------------------------------------------------------------------------- #


def test_parse_report_list_and_select_files():
    listed = parse_report_list(_REPORT_LIST)
    assert "EO_RULE_COMPLETED_30_DAYS.xml" in listed
    # Per-year files oldest-first, then YTD, then pending; the 30-day subset is skipped.
    assert review_files(listed) == [
        "EO_RULE_COMPLETED_1995.xml",
        "EO_RULE_COMPLETED_2025.xml",
        "EO_RULE_COMPLETED_YTD.xml",
        "EO_RULES_UNDER_REVIEW.xml",
    ]
    assert meeting_files(listed) == [
        "EO_12866_Meeting_Data_First_Half_2024.xml",
        "EO_12866_Meeting_Data_Second_Half_2024.xml",
    ]


def test_select_files_raise_when_exports_vanish():
    with pytest.raises(OiraUnavailable):
        review_files(["EO_RULE_COMPLETED_2025.xml"])  # no YTD / pending
    with pytest.raises(OiraUnavailable):
        review_files(["EO_RULE_COMPLETED_YTD.xml", "EO_RULES_UNDER_REVIEW.xml"])  # no years
    with pytest.raises(OiraUnavailable):
        meeting_files(["EO_RULE_COMPLETED_YTD.xml"])


def test_review_files_allow_missing_ytd_after_new_year():
    # Jan 1, 2027: reginfo.gov listed no YTD file. Last year's own file covers 2026.
    listed = ["EO_RULE_COMPLETED_2025.xml", "EO_RULE_COMPLETED_2026.xml", "EO_RULES_UNDER_REVIEW.xml"]
    assert review_files(listed, today=date(2027, 1, 2)) == [
        "EO_RULE_COMPLETED_2025.xml",
        "EO_RULE_COMPLETED_2026.xml",
        "EO_RULES_UNDER_REVIEW.xml",
    ]


def test_review_files_refuse_missing_ytd_without_last_years_file():
    # Without a 2026 file, skipping YTD would drop every review concluded in 2026.
    listed = ["EO_RULE_COMPLETED_2025.xml", "EO_RULES_UNDER_REVIEW.xml"]
    with pytest.raises(OiraUnavailable, match="EO_RULE_COMPLETED_2026.xml"):
        review_files(listed, today=date(2027, 1, 2))


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (b'<?xml version="1.0"?><OIRA_DATA/>', True),
        (b"\n<OIRA_DATA\nxmlns:xsi='x'>", True),  # 1981-style, no declaration
        (_HTML_ERROR, False),
        (b"<!DOCTYPE html><html></html>", False),
        (b"", False),
    ],
)
def test_is_xml(body, expected):
    assert _is_xml(body) is expected


# --------------------------------------------------------------------------- #
# Readers
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "content",
    [
        _MEETINGS_H1,
        _AGENCIES,
        b"<OIRA_DATA><ERROR>unavailable</ERROR></OIRA_DATA>",
        b"<OIRA_DATA><REGACT/>unexpected_marker</OIRA_DATA>",
        b"<OIRA_DATA><REGACT></OIRA_DATA>",
    ],
)
def test_wrong_annual_export_cannot_silently_drop_concluded_reviews(tmp_path, content):
    annual = "EO_RULE_COMPLETED_2025.xml"
    client, _ = _client({**_FILES, annual: content})
    with pytest.raises(OiraUnavailable, match=annual) as error:
        build_oira_reviews(tmp_path, reader=OiraReviewsReader(client=client))
    assert "unexpected_marker" not in str(error.value)
    assert not list(tmp_path.iterdir())


def test_reviews_reader_parses_and_drops_ytd_overlap():
    client, requested = _client()
    reader = OiraReviewsReader(client=client)
    docs = list(reader.iter_records())

    assert [d["rin"] for d in docs] == ["2060-AA01", "9999-AA01", "2060-AV12", "2060-AV99"]
    # The YTD copy of 9999-AA01 (concluded 2025, which has its own file) is dropped.
    assert reader.file_counts["EO_RULE_COMPLETED_YTD.xml"] == 1
    assert "EO_RULE_COMPLETED_30_DAYS.xml" not in requested
    assert reader.agencies["2060"] == ("OAR", "Office of Air and Radiation")

    old, recent, ytd, pending = docs
    assert old["title"] == "An Old Rule"  # whitespace collapsed
    assert old["decision"] == "Consistent w/no change"
    assert old["flags"] == {}
    assert recent["flags"] == {"tcja": "No", "unfunded_mandates": "No"}
    assert recent["published_date"] is None  # empty tag
    assert ytd["major"] is None  # whitespace-only tag
    assert pending["under_review"] is True
    assert pending["concluded_date"] is None and pending["decision"] is None


def test_meetings_reader_handles_missing_id_and_entities():
    client, _ = _client()
    docs = list(OiraMeetingsReader(client=client).iter_records())

    assert len(docs) == 3  # two requestors for one meeting stay as two rows
    first = docs[0]
    assert first["meeting_id"] is None
    assert first["requestor_organization"] == "Ranchers (R-CALF) & Friends"
    assert first["requestor_name"] == "Jane Doe"
    assert first["meeting_date"] == "2024-05-08"
    assert (first["agency_number"], first["agency_acronym"]) == ("0581", "USDA/AMS")
    assert docs[2]["meeting_id"] == "516723"
    assert docs[2]["meeting_status"] == "No Show"


def test_missing_export_fails_the_whole_fetch():
    files = dict(_FILES)
    del files["EO_RULE_COMPLETED_2025.xml"]  # listed, but serves the HTML error page
    client, _ = _client(files)
    with pytest.raises(OiraUnavailable, match="EO_RULE_COMPLETED_2025.xml did not return XML"):
        list(OiraReviewsReader(client=client).iter_records())


def test_transient_errors_are_retried():
    attempts: dict[str, int] = {}

    def flaky(name: str) -> httpx.Response:
        attempts[name] = attempts.get(name, 0) + 1
        if attempts[name] == 1:
            return httpx.Response(503)
        return httpx.Response(200, content=_FILES.get(name, _HTML_ERROR))

    client, _ = _client(on_file=flaky)
    docs = list(OiraMeetingsReader(client=client).iter_records())
    assert len(docs) == 3
    assert all(n == 2 for n in attempts.values())


def test_agency_list_failure_is_not_fatal():
    files = dict(_FILES)
    del files["AGY_AGENCY_LIST.xml"]
    client, _ = _client(files)
    reader = OiraReviewsReader(client=client)
    assert len(list(reader.iter_records())) == 4
    assert reader.agencies == {}


# --------------------------------------------------------------------------- #
# Builds
# --------------------------------------------------------------------------- #


def test_build_oira_reviews(tmp_path):
    client, _ = _client()
    out = build_oira_reviews(tmp_path, reader=OiraReviewsReader(client=client))
    table = pq.read_table(out)
    assert tuple(table.column_names) == REVIEW_COLUMNS
    rows = {r["rin"]: r for r in table.to_pylist()}

    old = rows["2060-AA01"]
    assert (old["agency_code"], old["agency_name"]) == ("OAR", "Office of Air and Radiation")
    assert old["review_status"] == "Concluded"
    assert old["review_days"] == 60
    assert old["review_outcome"] == "Consistent w/no change"
    assert old["flags_json"] is None
    assert old["source_file"] == "EO_RULE_COMPLETED_1995.xml"

    unknown = rows["9999-AA01"]
    assert (unknown["agency_code"], unknown["agency_name"]) == ("9999", None)  # not in agency list
    assert json.loads(unknown["flags_json"]) == {"tcja": "No", "unfunded_mandates": "No"}

    pending = rows["2060-AV99"]
    assert pending["review_status"] == "Under Review"
    assert pending["review_days"] is None and pending["review_outcome"] is None

    # Newest received first.
    assert table.column("received_date").to_pylist()[0] == "2026-01-03"


def test_build_keeps_expedited_review_separate_from_review_extended(tmp_path):
    name = "EO_RULE_COMPLETED_2018.xml"
    xml = b"""<OIRA_DATA>
    <REGACT><RIN>2060-AA01</RIN><EXPEDITED_REVIEW>Yes</EXPEDITED_REVIEW><TCJA>Yes</TCJA></REGACT>
    <REGACT><RIN>2060-AA02</RIN><EXPEDITED_REVIEW>No</EXPEDITED_REVIEW><REVIEW_EXTENDED>Yes</REVIEW_EXTENDED></REGACT>
    <REGACT><RIN>2060-AA03</RIN><REVIEW_EXTENDED>No</REVIEW_EXTENDED></REGACT>
    <REGACT><RIN>2060-AA04</RIN><EXPEDITED_REVIEW> </EXPEDITED_REVIEW></REGACT>
    </OIRA_DATA>"""
    client, _ = _client({name: xml, "AGY_AGENCY_LIST.xml": _AGENCIES})
    out = build_oira_reviews(tmp_path, reader=OiraReviewsReader(files=[name], client=client))
    rows = {r["rin"]: r for r in pq.read_table(out).to_pylist()}

    assert json.loads(rows["2060-AA01"]["flags_json"]) == {"expedited_review": "Yes", "tcja": "Yes"}
    assert rows["2060-AA01"]["review_extended"] is None
    assert json.loads(rows["2060-AA02"]["flags_json"]) == {"expedited_review": "No"}
    assert rows["2060-AA02"]["review_extended"] == "Yes"
    assert rows["2060-AA03"]["flags_json"] is None
    assert rows["2060-AA03"]["review_extended"] == "No"
    assert rows["2060-AA04"]["flags_json"] is None


def test_build_oira_meetings(tmp_path):
    client, _ = _client()
    out = build_oira_meetings(tmp_path, reader=OiraMeetingsReader(client=client))
    table = pq.read_table(out)
    assert tuple(table.column_names) == MEETING_COLUMNS
    rows = table.to_pylist()
    assert len(rows) == 3

    fws = next(r for r in rows if r["rin"] == "1018-BH58")
    # FWS is not in the fixture agency list: fall back to the acronym's last segment.
    assert (fws["agency_code"], fws["agency_name"]) == ("FWS", None)
    assert fws["url"] == (
        "https://www.reginfo.gov/public/do/viewEO12866Meeting?viewRule=true&rin=1018-BH58&meetingId=516723"
    )
    ams = [r for r in rows if r["rin"] == "0581-AE30"]
    assert {r["agency_code"] for r in ams} == {"AMS"}
    assert all(r["url"] is None for r in ams)  # no meeting_id in the first-half file


def test_build_raises_when_nothing_fetched(tmp_path):
    empty = b'<?xml version="1.0"?><OIRA_DATA></OIRA_DATA>'
    files = {name: (empty if name.startswith("EO_RULE") else body) for name, body in _FILES.items()}
    client, _ = _client(files)
    with pytest.raises(OiraUnavailable, match="no EO 12866 review records"):
        build_oira_reviews(tmp_path, reader=OiraReviewsReader(client=client))
    assert not (tmp_path / "oira_reviews.parquet").exists()


@pytest.mark.parametrize("table", ["meetings", "reviews"])
def test_source_check_tracks_exact_bytes_and_original_positions(tmp_path, monkeypatch, table):
    from datetime import datetime, timezone
    from hashlib import sha256

    monkeypatch.setenv("GITHUB_RUN_ID", "4567")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "2")
    monkeypatch.setenv("GITHUB_SHA", "b" * 40)
    files = dict(_FILES)
    first = "EO_12866_Meeting_Data_First_Half_2024.xml"
    # The first record lacks a RIN. The next two are identical.
    row = b"<ROW><RIN>9999-AB12</RIN></ROW>"
    files[first] = b"<RESULTS><ROW/>" + row * 2 + b"</RESULTS>"
    client, requested = _client(files)
    start = datetime.now(timezone.utc)
    if table == "meetings":
        path = build_oira_meetings(tmp_path, reader=OiraMeetingsReader(client=client))
    else:
        path = build_oira_reviews(tmp_path, reader=OiraReviewsReader(client=client))
    end = datetime.now(timezone.utc)
    check = json.loads(path.with_suffix(".source-check.json").read_text())
    assert check["success"] is True
    assert check["run_id"] == "4567" and check["run_attempt"] == "2" and check["revision"] == "b" * 40
    assert start <= datetime.fromisoformat(check["checked_at"]) <= end
    assert check["output"] == path.name
    assert check["parquet_sha256"] == sha256(path.read_bytes()).hexdigest()
    assert check["original_sha256"] == {
        "XMLReportList.html": sha256(_REPORT_LIST.encode()).hexdigest(),
        **{name: sha256(files[name]).hexdigest() for name in requested},
    }
    rows = pq.read_table(path).to_pylist()
    positions = list(zip((r["source_file"] for r in rows), check["xml_positions"], strict=True))
    assert len(set(positions)) == len(rows)
    if table == "meetings":
        assert [n for name, n in positions if name == first] == [2, 3]
    else:
        assert [n for name, n in positions if name == oira.REVIEWS_YTD_FILE] == [2]


def test_new_run_changes_original_hash_and_cannot_leave_stale_success(tmp_path, monkeypatch):
    monkeypatch.setenv("GITHUB_RUN_ID", "4567")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "1")
    monkeypatch.setenv("GITHUB_SHA", "b" * 40)
    files = dict(_FILES)
    client, _ = _client(files)
    reader = OiraMeetingsReader(client=client)
    result = build_oira_meetings(tmp_path, reader=reader).with_suffix(".source-check.json")
    old = json.loads(result.read_text())
    name = "EO_12866_Meeting_Data_First_Half_2024.xml"
    files[name] += b"\n"
    build_oira_meetings(tmp_path, reader=reader)
    new = json.loads(result.read_text())
    assert old["original_sha256"][name] != new["original_sha256"][name]
    assert old["xml_positions"] == new["xml_positions"]
    del files[oira.AGENCY_LIST_FILE]
    build_oira_meetings(tmp_path, reader=reader)
    assert json.loads(result.read_text())["success"] is False
    del files[name]
    with pytest.raises(OiraUnavailable):
        build_oira_meetings(tmp_path, reader=reader)
    assert not result.exists()


@pytest.fixture
def meeting_run(tmp_output, monkeypatch):
    monkeypatch.setenv("GITHUB_RUN_ID", "4567")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "2")
    monkeypatch.setenv("GITHUB_SHA", "b" * 40)
    originals = tmp_output.parent / "oira-meetings-4567-2"
    monkeypatch.setenv("OIRA_MEETING_ORIGINALS_DIR", str(originals))
    return tmp_output, originals


@pytest.mark.parametrize(
    "body",
    [
        _AGENCIES,
        b"<RESULTS><ERROR/></RESULTS>",
        b"<RESULTS><ROW><RIN>1234-AA01</RIN></ROW><ERROR/></RESULTS>",
        b"<RESULTS>Unavailable</RESULTS>",
    ],
    ids=["wrong-root", "unexpected-child", "mixed-children", "error-text"],
)
def test_unexpected_meeting_xml_blocks_partial_build(meeting_run, body):
    output, originals = meeting_run
    second = meeting_files(parse_report_list(_REPORT_LIST))[1]
    client, _ = _client({**_FILES, second: body})
    with pytest.raises(OiraUnavailable, match=second):
        build_oira_meetings(output, reader=OiraMeetingsReader(client=client))
    assert not list(output.iterdir())
    assert not originals.exists()


@pytest.mark.parametrize(
    "body",
    [
        _AGENCIES.replace(b"OIRA_DATA", b"unexpected_marker"),
        b"<html>unexpected_marker</html>",
        b'<?xml version="1.0" encoding="unexpected_marker"?><OIRA_DATA/>',
    ],
    ids=["wrong-root-with-agencies", "html-error", "invalid-encoding"],
)
def test_unexpected_agency_response_uses_fallback_without_logging_body(meeting_run, body):
    output, originals = meeting_run
    client, _ = _client({**_FILES, oira.AGENCY_LIST_FILE: body})
    warnings = StringIO()
    sink = oira.logger.add(warnings, level="WARNING", format="{message}")
    try:
        path = build_oira_meetings(output, reader=OiraMeetingsReader(client=client))
    finally:
        oira.logger.remove(sink)
    table = pq.read_table(path)
    assert table["agency_name"].to_pylist() == [None, None, None]
    assert table["agency_code"].to_pylist() == ["FWS", "AMS", "AMS"]
    receipt = json.loads(path.with_suffix(".source-check.json").read_bytes())
    assert receipt["success"] is False
    assert oira.AGENCY_LIST_FILE not in receipt["original_sha256"]
    assert not originals.exists()
    message = warnings.getvalue()
    assert oira.AGENCY_LIST_FILE in message and f"{len(body)} bytes" in message
    assert "unexpected_marker" not in message


def test_meeting_originals_match_sorted_rows_once_per_attempt(meeting_run, monkeypatch):
    output, originals = meeting_run
    first, second = meeting_files(parse_report_list(_REPORT_LIST))
    files = dict(_FILES)
    client, _ = _client(files)
    calls = []
    client.event_hooks["request"].append(lambda req: calls.append(req.url.params.get("f", oira.REPORT_LIST_FILE)))
    reader = OiraMeetingsReader(client=client)

    for attempt, stage in enumerate([originals, originals.parent / "retry"], start=2):
        monkeypatch.setenv("GITHUB_RUN_ATTEMPT", str(attempt))
        monkeypatch.setenv("OIRA_MEETING_ORIGINALS_DIR", str(stage))
        path = build_oira_meetings(output, reader=reader)
        receipt = path.with_suffix(".source-check.json")
        assert meeting_originals_for_upload(output, stage)
        assert calls == [oira.REPORT_LIST_FILE, oira.AGENCY_LIST_FILE, first, second]
        assert {p.name for p in output.iterdir()} == {path.name, receipt.name}
        assert {p.name: p.read_bytes() for p in stage.iterdir()} == {
            receipt.name: receipt.read_bytes(),
            oira.REPORT_LIST_FILE: _REPORT_LIST.encode(),
            **{name: files[name] for name in calls[1:]},
        }
        rows = pq.read_table(path).to_pylist()
        positions = json.loads(receipt.read_bytes())["xml_positions"]
        located = [(row["source_file"], pos) for row, pos in zip(rows, positions, strict=True)]
        if attempt == 2:
            assert located == [(second, 1), (first, 2), (first, 1)]
            # A valid empty XML still belongs in this attempt's complete inventory.
            files[second] = b"<RESULTS/>"
            calls.clear()
        else:
            assert located == [(first, 2), (first, 1)]
            with pytest.raises(ValueError, match="originals or check"):
                meeting_originals_for_upload(output, originals)
    assert (originals / second).read_bytes() == _MEETINGS_H2


def test_meeting_originals_reject_substitution_and_stale_attempt(meeting_run, monkeypatch):
    output, originals = meeting_run
    client, _ = _client()
    path = build_oira_meetings(output, reader=OiraMeetingsReader(client=client))
    for variable in ("GITHUB_RUN_ATTEMPT", "GITHUB_RUN_ID", "GITHUB_SHA"):
        with monkeypatch.context() as changed:
            changed.setenv(variable, "3")
            with pytest.raises(ValueError, match="attempt"):
                meeting_originals_for_upload(output, originals)
    first, second = meeting_files(parse_report_list(_REPORT_LIST))
    (originals / first).write_bytes((originals / second).read_bytes())
    with pytest.raises(ValueError, match=first):
        meeting_originals_for_upload(output, originals)
    (originals / first).unlink()
    with pytest.raises(ValueError, match="originals"):
        meeting_originals_for_upload(output, originals)
    (originals / first).write_bytes(_MEETINGS_H1)
    (originals / "extra").touch()
    with pytest.raises(ValueError, match="originals"):
        meeting_originals_for_upload(output, originals)
    (originals / "extra").unlink()
    path.write_bytes(b"different output")
    with pytest.raises(ValueError, match="attempt and output"):
        meeting_originals_for_upload(output, originals)
    with pytest.raises(FileExistsError, match="fresh"):
        build_oira_meetings(output, reader=OiraMeetingsReader(client=client))


def test_no_meeting_bundle_for_fallback_missing_xml_or_reviews(meeting_run):
    output, originals = meeting_run
    files = dict(_FILES)
    del files[oira.AGENCY_LIST_FILE]
    client, _ = _client(files)
    reader = OiraMeetingsReader(client=client)
    path = build_oira_meetings(output, reader=reader)
    assert not meeting_originals_for_upload(output, originals)
    assert not originals.exists()
    files[oira.AGENCY_LIST_FILE] = _AGENCIES
    files[meeting_files(parse_report_list(_REPORT_LIST))[0]] = b""
    with pytest.raises(OiraUnavailable, match="did not return XML"):
        build_oira_meetings(output, reader=reader)
    assert not path.with_suffix(".source-check.json").exists()
    build_oira_reviews(output, reader=OiraReviewsReader(client=client))
    assert list(output.parent.iterdir()) == [output]


def test_meeting_stage_rejects_paths_outside_the_originals_directory(meeting_run):
    output, originals = meeting_run
    name = "../elsewhere.xml"
    client, _ = _client({**_FILES, name: _MEETINGS_H1})
    with pytest.raises(ValueError, match="filename"):
        build_oira_meetings(output, reader=OiraMeetingsReader(client=client, files=[name]))
    assert not originals.exists() and not (output.parent / "elsewhere.xml").exists()


def test_private_capture_withholds_session_urls_without_rewriting_them(meeting_run):
    output, originals = meeting_run
    page = _REPORT_LIST + '<link href="style;JSESSIONID=placeholder">'
    client, _ = _client(report=page)
    build_oira_meetings(output, reader=OiraMeetingsReader(client=client))
    assert not meeting_originals_for_upload(output, originals)
    assert (originals / oira.REPORT_LIST_FILE).read_bytes() == page.encode()


def test_rollup_only_releases_originals_after_opted_in_meetings_upload(meeting_run):
    output, originals = meeting_run
    client, _ = _client()
    build_oira_meetings(output, reader=OiraMeetingsReader(client=client))
    workflow = Path(__file__).parents[1] / ".github/workflows/_rollup.yml"
    steps = yaml.safe_load(workflow.read_bytes())["jobs"]["rollup"]["steps"]
    run = next(step for step in steps if step.get("id") == "rollup")
    save = next(step for step in steps if step.get("with", {}).get("name", "").startswith("oira-meeting-originals-"))
    assert "success()" in save["if"] and "steps.rollup.outputs.originals != ''" in save["if"]
    assert save["with"]["path"] == "${{ steps.rollup.outputs.originals }}"
    # Execute the real shell with a stub for the rollup's exit status. Use the
    # actual verifier on the files above. No network or real upload.
    script = """
    uv() {
        if [ "$2" = python ]; then "$PYTHON" -; else return "$UPLOAD_STATUS"; fi
    }
    """ + run["run"]
    result = output.parent / "step-output"
    for command, skip, enabled, status in [
        ("meetings", "true", "true", 0),
        ("reviews", "false", "true", 0),
        ("meetings", "false", "", 0),
        ("meetings", "false", "true", 1),
        ("meetings", "false", "true", 0),
    ]:
        result.write_text("")
        env = dict(
            os.environ,
            COMMAND=f"run-rollup-oira-{command}",
            SKIP_UPLOAD=skip,
            OIRA_MEETING_ORIGINALS_ENABLED=enabled,
            RUNNER_TEMP=str(output.parent),
            GITHUB_OUTPUT=str(result),
            UPLOAD_STATUS=str(status),
            R2_ACCESS_KEY_ID="fake",
            PYTHON=sys.executable,
        )
        proc = subprocess.run(["bash", "-ec", script], cwd=output.parent, env=env)
        assert proc.returncode == status
        expected = command == "meetings" and skip == "false" and enabled == "true" and status == 0
        assert result.read_text() == (f"originals={originals}\n" if expected else "")
