"""Hermetic tests for the Maryland Register ingest (no network).

The pages here are made up, but their markup copies the real ones: Word's
paragraph classes, its hidden contents fields and anchors, zero-width spaces in
the index, and the slips real issues contain (a deadline with last year's date,
headings without the heading class).
"""

from __future__ import annotations

import importlib
import json

import httpx
import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.rollups.md_register import MdRegisterRollup
from spicy_regs.sources import md_register as md
from spicy_regs.sources.md_register import INDEX_URL, Issue, MdRegisterReader, parse_index, parse_issue
from spicy_regs.sources.state_register import (
    RegisterBlocked,
    RegisterClient,
    RegisterParseError,
    RegisterUnavailable,
    iso_date,
)
from spicy_regs.transforms import state_notices as notices
from spicy_regs.transforms.build_md_register import OUTPUT, SCHEMA, build_md_register

# The transforms package re-exports the build function under the module's name.
build = importlib.import_module("spicy_regs.transforms.build_md_register")

ISSUE = Issue(53, 26, "2026-12-28")


def p(css: str, text: str) -> str:
    return f'<p class="{css}" style="margin-top:7.0pt">{text}<o:p></o:p></p>\n'


def toc(name: str, anchor: str, level: int = 4) -> str:
    """A contents field the way Word exports it: hidden, with a visible anchor."""
    return (
        "<!--[if supportFields]><span style='mso-element:field-begin'></span> TC &quot;"
        f"<span style='mso-bookmark:{anchor}'>{name}</span>&quot; \\f P \\l &quot;{level}&quot; <![endif]-->"
        f'<!--[if !supportNestedAnchors]--><a name="{anchor}"></a><!--[endif]-->'
    )


def proposal(docket: str, *, name: str = "Widget Safety", chapter: str = "09.12.99", ends: str, extra: str = "") -> str:
    return (
        p("CH", f"{toc(name, '_Toc100')}<i>{chapter} </i>{name}")
        + p("AU", "Authority: Labor Article, §1-101, Annotated Code of Maryland")
        + p("Notice", "Notice of Proposed Action")
        + p("DN", f"[{docket}] ")
        + p(
            "P1", f"The Secretary proposes to adopt new Regulations <b>.01—.07</b> under <b>COMAR {chapter} {name}</b>."
        )
        + p("Notice", "Statement of Purpose")
        + p("P1", "The purpose of this action is to make widgets safer, as in COMAR 10.01.01.")
        + p("Notice", "Estimate of Economic Impact")
        + p("P1", "I. Summary. Widgets cost more.")
        + p("Notice", "Opportunity for Public Comment")
        + p(
            "P1", f"Comments may be sent to Pat Staff, 1 Main Street. Comments will be accepted through {ends}. {extra}"
        )
        + p("RT", "<b><i>.01 Scope.</i></b>")
        + p("P1", "A. This chapter applies to widgets under COMAR 11.11.11 Other Rules.")
        + p("Sig", "PAT STAFF<br>Secretary of Labor")
    )


def final(docket: str) -> str:
    return (
        p("CH", f"{toc('Gadget Fees', '_Toc200')}11.11.05 Gadget Fees")
        + p("Notice", "Notice of Final Action")
        + p("DN", f"[{docket}]")
        + p(
            "P1",
            "On December 15, 2026, the Administrator adopted amendments to Regulation .04 under COMAR 11.11.05 Gadget"
            " Fees. This action, which was proposed for adoption in 53:22 Md. R. 1100 (October 30, 2026), has been"
            " adopted as proposed.",
        )
        + p("NR1", "<b>Effective Date: January 7, 2027.</b>")
        + p("Sig", "PAT STAFF")
    )


def page(*, proposed: str = "", finals: str = "", emergency: str = "", withdrawn: str = "", after: str = "") -> str:
    labor = p("TI", f"{toc('09 DEPARTMENT OF LABOR', '_Toc1', 2)}Title 09<br>\nDEPARTMENT OF LABOR")
    subtitle = p("ST", "Subtitle 12 DIVISION OF WIDGETS")
    return (
        "<html><head><style>p.DN {color:red}</style></head><body>"
        + p("DN", "[26-26-10]")  # an executive order's number, before the rules
        + p("ST", "Emergency Action on Regulations")
        + (labor + emergency if emergency else "")
        + p("ST", "Final Action on Regulations")
        + (labor + subtitle + finals if finals else "")
        + p("ST", "Withdrawal of Regulations")
        + (labor + withdrawn if withdrawn else "")
        + p("ST", "Proposed Action on Regulations")
        + (labor + subtitle + proposed if proposed else "")
        + p("ST", "Special Documents")
        + after
        + "</body></html>"
    )


def one(html: str) -> dict:
    records = parse_issue(html, ISSUE)
    assert len(records) == 1
    return records[0]


# --------------------------------------------------------------------------- #
# Parsers
# --------------------------------------------------------------------------- #


def link(volume: int, number: int, label: str) -> str:
    return f'<li><a href="https://dsd.maryland.gov/MDRIssues/{volume}{number:02d}/Assembled.aspx">{label}</a></li>'


def test_parse_index_reads_labels_split_by_zero_width_spaces():
    html = (
        '<a href="/Pages/MDRegisterMore.aspx">General information</a>'
        + link(53, 26, "Volume 53 Issue \u200b\u200b26 – \u200bDecember 28\u200b, 2026\u200b")
        + link(53, 9, "Volume 5\u200b3 Iss\u200bue 9 –\u200b May 1, 2026")
    )
    assert parse_index(html) == [Issue(53, 9, "2026-05-01"), Issue(53, 26, "2026-12-28")]
    assert Issue(53, 9, "2026-05-01").url == "https://dsd.maryland.gov/MDRIssues/5309/Assembled.aspx"


def test_parse_index_without_issues_raises():
    with pytest.raises(RegisterParseError):
        parse_index("<html><body>Down for maintenance</body></html>")


def test_parse_proposal():
    notice = one(page(proposed=proposal("26-241-P", ends="January 27, 2027")))
    assert notice["notice_id"] == "53-26-26-241-P"
    assert (notice["docket_number"], notice["docket_suffix"]) == ("26-241", "P")
    assert notice["notice_type"] == "proposed"
    assert notice["title"] == "Widget Safety"
    assert notice["agency"] == "DEPARTMENT OF LABOR"
    assert notice["subtitle"] == "12 DIVISION OF WIDGETS"
    # Chapters named in the purpose or the rule text are not what it changes.
    assert notice["comar_chapters"] == ["09.12.99"]
    assert notice["action"] == (
        "The Secretary proposes to adopt new Regulations .01—.07 under COMAR 09.12.99 Widget Safety."
    )
    assert notice["purpose"].startswith("The purpose of this action is to make widgets safer")
    assert notice["comment_end_date"] == notice["comment_end_date_printed"] == "2027-01-27"
    assert notice["hearing"] is None
    assert notice["effective_date"] is None
    assert notice["url"] == "https://dsd.maryland.gov/MDRIssues/5326/Assembled.aspx#_Toc100"


def test_proposal_leaves_out_staff_impact_and_rule_text():
    notice = one(page(proposed=proposal("26-241-P", ends="January 27, 2027")))
    stored = json.dumps(notice)
    for left_out in ("Pat Staff", "PAT STAFF", "Widgets cost more", "This chapter applies"):
        assert left_out not in stored


@pytest.mark.parametrize(
    ("printed", "expected", "flag"),
    [
        ("January 27, 2027", "2027-01-27", None),
        ("January 27, 2026", "2027-01-27", "year_corrected"),  # last year's date on a December notice
        ("December 1, 2026", "2026-12-01", "before_publication"),  # a year later would be too far off
        ("January 27, 2029", "2029-01-27", "too_far_out"),
    ],
)
def test_comment_deadline_that_looks_wrong(printed, expected, flag):
    notice = one(page(proposed=proposal("26-241-P", ends=printed)))
    assert (notice["comment_end_date"], notice["comment_end_date_flag"]) == (expected, flag)
    assert notice["comment_end_date_printed"] == iso_date(printed)


def test_hearing_is_kept_only_when_there_is_one():
    ends = "January 27, 2027"
    none = one(page(proposed=proposal("26-241-P", ends=ends, extra="A public hearing has not been scheduled.")))
    assert none["hearing"] is None
    held = one(
        page(
            proposed=proposal("26-241-P", ends=ends, extra="The Board will hold a public hearing on January 13, 2027.")
        )
    )
    assert held["hearing"] == "The Board will hold a public hearing on January 13, 2027."


def test_headings_without_the_heading_class_still_split_the_notice():
    html = page(proposed=proposal("26-241-P", ends="January 27, 2027")).replace('class="Notice"', 'class="MsoNormal"')
    notice = one(html)
    assert notice["notice_type"] == "proposed"
    assert notice["purpose"].startswith("The purpose of this action")
    assert notice["comment_end_date"] == "2027-01-27"
    assert "Statement of Purpose" not in notice["action"]


def test_agency_headings_without_their_class_are_still_read():
    html = page(proposed=proposal("26-241-P", ends="January 27, 2027"))
    html = html.replace('class="TI"', 'class="MsoNormal"').replace(
        '<p class="ST" style="margin-top:7.0pt">Subtitle', '<p class="MsoNormal">Subtitle'
    )
    notice = one(html)
    assert (notice["agency"], notice["subtitle"]) == ("DEPARTMENT OF LABOR", "12 DIVISION OF WIDGETS")


def test_title_falls_back_to_the_name_in_the_text():
    html = page(
        proposed=p("Notice", "Notice of Proposed Action")
        + p("DN", "[26-155-P]")
        + p("P1", "The Secretary proposes to:")
        + p("P1", "(1) Amend Regulation .03 under COMAR 21.05.03 Sealed Proposals;")
        + p("P1", "(2) Adopt new Regulation .33 under COMAR 21.07.01 Contracts—All; and")
        + p("P1", "(3) Adopt new Regulations .01—.06 under a new chapter, COMAR 21.11.18 Apprenticeships.")
    )
    notice = one(html)
    assert notice["title"] == "Sealed Proposals; Contracts—All; Apprenticeships"
    assert notice["comar_chapters"] == ["21.05.03", "21.07.01", "21.11.18"]
    assert "#" not in notice["url"]


def test_parse_final_points_back_to_its_proposal():
    notice = one(page(finals=final("26-185-F")))
    assert notice["notice_type"] == "final"
    assert notice["docket_number"] == "26-185"
    assert notice["effective_date"] == "2027-01-07"
    assert notice["prior_issues"] == ["53:22"]
    assert notice["comment_end_date"] is None


def test_parse_emergency_reads_dates_and_the_note_after_the_signature():
    html = page(
        emergency=p("Notice", "Notice of Emergency Action")
        + p("DN", "[26-174-E]")
        + p("NR1", "The Committee has granted emergency status to amendments under COMAR 36.07.01 General.")
        + p("NR1", "Emergency status began: November 27, 2026.")
        + p("NR1", "Emergency status expires: May 26, 2027.")
        + p("Sig", "PAT STAFF")
        + p("MsoNormal", "Editor’s Note: The text appeared as a Notice of Proposed Action in 53:21 Md. R. 1091.")
        + p("MsoNormal", "Editor’s Note on Incorporation by Reference: see 53:1 Md. R. 9 (January 9, 2026).")
    )
    notice = one(html)
    assert notice["notice_type"] == "emergency"
    assert (notice["emergency_start_date"], notice["emergency_expires_date"]) == ("2026-11-27", "2027-05-26")
    assert notice["prior_issues"] == ["53:21"]


@pytest.mark.parametrize(
    ("heading", "docket", "expected"),
    [
        ("Notice of Extension of Emergency Status", "25-138-E-2", "emergency_extension"),
        ("Notice of Change to Opportunity for Public Comment", "26-147-P", "change"),
        ("Notice of Proposed Action", "26-197-P-I", notices.PROPOSED),
        ("Notice of Proposed Action", "26-080-R", notices.PROPOSED),
        ("Notice of Emergency Action", "26-174-E", notices.EMERGENCY),
        ("Notice of Final Action", "26-115-E-F", notices.FINAL),
        ("Notice of Withdrawal", "26-175-W", "withdrawal"),
        ("Notice of Something New", "26-300-X", notices.OTHER),
    ],
)
def test_notice_types(heading, docket, expected):
    html = page(withdrawn=p("Notice", heading) + p("DN", f"[{docket}]") + p("P1", "The Secretary acts."))
    assert one(html)["notice_type"] == expected


def test_notices_do_not_run_into_each_other_or_past_the_rules():
    html = page(
        finals=final("26-185-F"),
        proposed=proposal("26-241-P", ends="January 27, 2027")
        + proposal("26-242-P", name="Phones", chapter="13A.08.08", ends="January 28, 2027"),
        after=p("P1", "Comments will be accepted through March 1, 2027.") + p("DN", "[26-999-P]"),
    )
    records = parse_issue(html, ISSUE)
    assert [r["docket_number"] for r in records] == ["26-185", "26-241", "26-242"]
    assert [r["comment_end_date"] for r in records] == [None, "2027-01-27", "2027-01-28"]
    assert records[2]["comar_chapters"] == ["13A.08.08"]


def test_a_docket_printed_twice_keeps_both_notices():
    twice = proposal("26-241-P", ends="January 27, 2027") * 2
    assert [r["notice_id"] for r in parse_issue(page(proposed=twice), ISSUE)] == [
        "53-26-26-241-P",
        "53-26-26-241-P-2",
    ]


def test_long_purpose_is_cut_to_an_excerpt():
    assert md._excerpt(["a" * 600, "b" * 600], 1_000) == "a" * 600
    cut = md._excerpt(["word " * 400], 1_000)
    assert cut is not None and cut.endswith("word ...") and len(cut) <= 1_004
    assert md._excerpt([]) is None


def test_issue_without_notices_raises():
    with pytest.raises(RegisterParseError):
        parse_issue("<html><body><p>Down for maintenance</p></body></html>", ISSUE)


# --------------------------------------------------------------------------- #
# Reader
# --------------------------------------------------------------------------- #


def test_pages_are_decoded_as_utf8_then_windows_1252():
    text = "Tenant’s §1—2"
    assert md._decode(text.encode()) == md._decode(text.encode("cp1252")) == text


ISSUES = {
    n: f"{d}, 2026" for n, d in ((22, "October 30"), (23, "November 13"), (24, "November 30"), (25, "December 11"))
}


class FakeSite(RegisterClient):
    """Serves an index of :data:`ISSUES` and one proposal per issue."""

    def __init__(self, *, down: tuple[int, ...] = (), blocked: tuple[int, ...] = ()) -> None:
        super().__init__(client=httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(500))))
        self.down = down
        self.blocked = blocked
        self.read: list[int] = []

    def get(self, url: str) -> httpx.Response:
        if url == INDEX_URL:
            index = "".join(link(53, n, f"Volume 53 Issue {n} – {day}") for n, day in ISSUES.items())
            return httpx.Response(200, content=index.encode())
        number = int(url.split("/MDRIssues/53")[1][:2])
        if number in self.blocked:
            raise RegisterBlocked(f"{url}: refused")
        if number in self.down:
            raise RegisterUnavailable(f"{url}: HTTP 500")
        self.read.append(number)
        html = page(proposed=proposal(f"26-{number:03d}-P", ends="January 27, 2027"))
        return httpx.Response(200, content=html.encode())


def test_reader_reads_new_issues_and_the_latest_again():
    site = FakeSite()
    reader = MdRegisterReader(known={(53, 22), (53, 24), (53, 25)}, client=site, refresh=1)
    assert [r["docket_number"] for r in reader.iter_records()] == ["26-023", "26-025"]
    assert site.read == [23, 25]


def test_reader_skips_an_issue_it_cannot_read():
    reader = MdRegisterReader(client=FakeSite(down=(23,)))
    assert [r["register_issue"] for r in reader.iter_records()] == [22, 24, 25]
    assert [i.number for i in reader.issues_read] == [22, 24, 25]
    assert len(reader.errors) == 1 and "HTTP 500" in reader.errors[0]


def test_reader_stops_when_the_site_refuses_it():
    site = FakeSite(blocked=(23,))
    reader = MdRegisterReader(client=site)
    assert [r["register_issue"] for r in reader.iter_records()] == [22]
    assert site.read == [22]
    assert len(reader.errors) == 1 and "refused" in reader.errors[0]


# --------------------------------------------------------------------------- #
# Table
# --------------------------------------------------------------------------- #


@pytest.fixture
def no_r2(monkeypatch):
    monkeypatch.setattr(notices.r2, "download", lambda *_a, **_k: False)


def test_build(tmp_path, no_r2):
    result = build_md_register(tmp_path, reader=MdRegisterReader(client=FakeSite()))
    assert result.error is None and result.new_rows == 4
    assert pq.read_schema(result.table).names == SCHEMA.names
    rows = pq.read_table(result.table).to_pylist()
    assert [r["register_issue"] for r in rows] == [25, 24, 23, 22]
    assert {r["jurisdiction"] for r in rows} == {"MD"}
    assert rows[0]["docket_number"] == "26-025"
    assert rows[0]["comment_end_date"] == "2027-01-27"
    assert json.loads(rows[0]["comar_chapters_json"]) == ["COMAR 09.12.99"]


def test_second_build_reads_what_is_missing_and_keeps_issues_no_longer_online(tmp_path, no_r2, monkeypatch):
    first = build_md_register(tmp_path, reader=MdRegisterReader(client=FakeSite(down=(23,))))
    assert first.new_rows == 3 and first.error and "HTTP 500" in first.error

    monkeypatch.delitem(ISSUES, 22)
    site = FakeSite()
    monkeypatch.setattr(build, "MdRegisterReader", lambda **kwargs: MdRegisterReader(client=site, refresh=1, **kwargs))
    second = build_md_register(tmp_path)
    assert second.error is None
    assert site.read == [23, 25]
    assert pq.read_table(second.table).column("register_issue").to_pylist() == [25, 24, 23, 22]


def test_an_empty_first_table_is_refused(tmp_path, no_r2):
    with pytest.raises(RuntimeError, match="no notices read"):
        build_md_register(tmp_path, reader=MdRegisterReader(client=FakeSite(down=tuple(ISSUES))))
    assert not (tmp_path / OUTPUT).exists()


def test_rollup_writes_its_own_file():
    assert (MdRegisterRollup.name, MdRegisterRollup.output) == ("md-register", "state_md_notices.parquet")
