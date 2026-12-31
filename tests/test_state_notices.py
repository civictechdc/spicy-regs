"""Tests for the parts shared by state register readers and their ``state_<xx>_notices`` tables (no network)."""

from __future__ import annotations

import io
import struct
import zipfile
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.rollups import state_notices as rollup
from spicy_regs.sources import state_register
from spicy_regs.sources.state_register import (
    BEFORE_PUBLICATION,
    CONFLICTING_DATES,
    TOO_FAR_OUT,
    RegisterBlocked,
    RegisterClient,
    RegisterUnavailable,
    UnreadableDocument,
    document_text,
    find_comment_deadline,
    find_emergency_expiry,
    iso_date,
)
from spicy_regs.transforms.state_notices import COMMON_FIELDS, NoticesBuild, merge_notices, notice_schema

_W = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"


def docx(*paragraphs: str) -> bytes:
    """A minimal Word file. Each paragraph is split over two runs, as Word often does."""
    body = "".join(
        f"<w:p><w:r><w:t>{p[:7]}</w:t></w:r><w:r><w:t xml:space='preserve'>{p[7:]}</w:t></w:r></w:p>"
        for p in paragraphs
    )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("word/document.xml", f"<w:document xmlns:w='{_W}'><w:body>{body}</w:body></w:document>")
    return buffer.getvalue()


# --------------------------------------------------------------------------- #
# Dates in notice text. The wording is from notices in the DC Register, 2026.
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("text", "published", "end_date", "days"),
    [
        (
            "Comments must be received no later than thirty (30) days after publication of this notice in the Register.",
            "2026-12-04",
            "2027-01-03",
            30,
        ),
        (
            "All persons desiring to comment should file comments in writing not later than forty-five (45) days after "
            "the date of publication of this notice in the District of Columbia Register.",
            "2026-12-25",
            "2027-02-08",
            45,
        ),
        (
            "To be considered, all comments must be received or postmarked no later than January 8, 2027.",
            "2026-12-04",
            "2027-01-08",
            None,
        ),
        (
            "Comments on this proposed rulemaking should be submitted in writing to J. Doe, 1899 9th Street, NE, "
            "Washington, DC 20018, within thirty (30) days after the date of publication of this notice.",
            "2026-12-18",
            "2027-01-17",
            30,
        ),
        ("Written comments are due by 5:00 p.m. on Friday, January 15, 2027.", "2026-12-18", "2027-01-15", None),
        ("Send comments within 30 days of the date on which this notice is published.", "2026-12-18", "2027-01-17", 30),
    ],
)
def test_comment_deadline(text, published, end_date, days):
    deadline = find_comment_deadline(text, published)
    assert deadline is not None
    assert (deadline.end_date, deadline.days, deadline.flag) == (end_date, days, None)
    assert deadline.text in text


def test_the_date_an_agency_may_act_is_not_a_comment_deadline():
    text = (
        "The Director gives notice of intent to take final rulemaking action in not less than thirty (30) days after "
        "publication of this notice. The first notice received no comments."
    )
    assert find_comment_deadline(text, "2026-12-04") is None


def test_a_deadline_with_no_mention_of_comments_is_ignored():
    text = "The owner shall return the deposit no later than January 8, 2027."
    assert find_comment_deadline(text, "2026-12-04") is None


def test_an_earlier_round_of_comments_does_not_hide_the_current_one():
    text = (
        "Comments on the first notice were due no later than July 16, 2024. All persons desiring to comment should "
        "do so not later than thirty (30) days after publication of this notice."
    )
    deadline = find_comment_deadline(text, "2026-12-25")
    assert deadline is not None
    assert (deadline.end_date, deadline.flag) == ("2027-01-24", None)


@pytest.mark.parametrize(
    ("text", "flag"),
    [
        ("Comments are due by January 8, 2026.", BEFORE_PUBLICATION),
        ("Comments are due by January 8, 2029.", TOO_FAR_OUT),
        ("Comments are due by January 8, 2027. Mail comments by January 15, 2027.", CONFLICTING_DATES),
    ],
)
def test_doubtful_deadlines_are_kept_and_flagged(text, flag):
    deadline = find_comment_deadline(text, "2026-12-25")
    assert deadline is not None and deadline.flag == flag


def test_emergency_expiry():
    text = (
        "This emergency rulemaking was adopted on August 30, 2026 and became effective immediately. The emergency "
        "rules will remain in effect for one hundred twenty (120) days, until December 28, 2026, unless superseded."
    )
    assert find_emergency_expiry(text, "2026-09-25") == "2026-12-28"
    assert find_emergency_expiry("The rules expire 120 days after adoption.", "2026-09-25") is None


def test_iso_date():
    assert iso_date(" December 04, 2026") == "2026-12-04"
    assert iso_date("12/4/2026") == "2026-12-04"
    assert iso_date("soon") is None


# --------------------------------------------------------------------------- #
# Documents
# --------------------------------------------------------------------------- #


def test_document_text_reads_word_files_by_paragraph():
    assert document_text(docx("NOTICE OF PROPOSED RULEMAKING", "Comments are due.")) == (
        "NOTICE OF PROPOSED RULEMAKING\nComments are due."
    )


def test_document_text_reads_word_97_files():
    """The fixture is a made-up notice worded like the Housing Authority's, saved as .doc by LibreOffice."""
    text = document_text((Path(__file__).parent / "fixtures/dc_register/housing_notice.doc").read_bytes())
    lines = text.splitlines()
    assert lines[:2] == ["THE DISTRICT OF COLUMBIA HOUSING AUTHORITY", "NOTICE OF SECOND PROPOSED RULEMAKING"]
    assert "Code § 6-203" in text and "DCHA’s own changes" in text
    assert "Subsection" in lines and "5202.7" in lines  # table cells
    assert "by email to comments@example.gov. Copies" in text  # the link's text, not its address
    deadline = find_comment_deadline(text, "2026-12-25")
    assert deadline and (deadline.end_date, deadline.days, deadline.flag) == ("2027-01-24", 30, None)


def _doc_streams(*pieces: tuple[str, bool], length: int | None = None) -> tuple[bytes, bytes]:
    """The two streams of a .doc whose text is saved as ``(text, one byte per character)`` pieces."""
    main = bytearray(0x200)
    bounds, descriptors = [0], b""
    for text, compressed in pieces:
        where = len(main) * 2 | 0x40000000 if compressed else len(main)
        main += text.encode("cp1252" if compressed else "utf-16-le")
        bounds.append(bounds[-1] + len(text))
        descriptors += struct.pack("<HIH", 0, where, 0)
    plc = struct.pack(f"<{len(bounds)}i", *bounds) + descriptors
    table = b"\x01\x02\x00xx" + b"\x02" + struct.pack("<I", len(plc)) + plc  # formatting comes first
    struct.pack_into("<HH", main, 0, 0xA5EC, 0xC1)
    struct.pack_into("<i", main, 0x4C, bounds[-1] if length is None else length)
    struct.pack_into("<II", main, 0x1A2, 0, len(table))
    return bytes(main), table


class FakeOle:
    def __init__(self, main: bytes, table: bytes) -> None:
        self.streams = {"WordDocument": main, "0Table": table}

    def __enter__(self) -> FakeOle:
        return self

    def __exit__(self, *_exc: object) -> None:
        pass

    def openstream(self, name: str) -> io.BytesIO:
        if name not in self.streams:
            raise OSError(f"no stream {name}")
        return io.BytesIO(self.streams[name])


def _read_doc(monkeypatch, main: bytes, table: bytes) -> str:
    monkeypatch.setattr(state_register.olefile, "OleFileIO", lambda _data: FakeOle(main, table))
    return document_text(state_register.olefile.MAGIC)


def test_doc_pieces_are_joined_in_order_without_footnotes_or_field_codes(monkeypatch):
    body = [
        ("The agency’s rule\r", True),
        ("see \x13 TOC \x14part \x13 HYPERLINK x \x14one\x15\x15\x02,", True),
        (" non\x1ebreaking “§”\r", False),
    ]
    length = sum(len(t) for t, _ in body)
    text = _read_doc(monkeypatch, *_doc_streams(*body, ("a footnote", True), length=length))
    assert text == "The agency’s rule\nsee part one, non-breaking “§”"
    assert "footnote" not in text


@pytest.mark.parametrize(
    ("offset", "value", "reason"),
    [
        (0x02, 0x65, "before Word 97"),
        (0x0A, 0x0100, "password"),
        (0x0A, 0x0200, "1Table"),
        (0x1A2, 0x7FFF, "piece table"),
    ],
)
def test_doc_files_that_cannot_be_read_say_why(monkeypatch, offset, value, reason):
    main, table = _doc_streams(("Comments are due.", True))
    main = bytearray(main)
    struct.pack_into("<H", main, offset, value)
    with pytest.raises(UnreadableDocument, match=reason):
        _read_doc(monkeypatch, bytes(main), table)


@pytest.mark.parametrize(
    "data",
    [
        b"\xd0\xcf\x11\xe0 an old .doc",
        state_register.olefile.MAGIC + b" cut short",
        b"<html>sorry</html>",
        b"PK\x03\x04 broken",
        docx(),
    ],
)
def test_document_text_refuses_what_it_cannot_read(data):
    with pytest.raises(UnreadableDocument):
        document_text(data)


# --------------------------------------------------------------------------- #
# Client
# --------------------------------------------------------------------------- #


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def _client(handler, clock: FakeClock | None = None) -> RegisterClient:
    clock = clock or FakeClock()
    return RegisterClient(
        delay=5.0, client=httpx.Client(transport=httpx.MockTransport(handler)), sleep=clock.sleep, clock=clock
    )


def test_client_spaces_requests():
    clock = FakeClock()

    def handler(_request: httpx.Request) -> httpx.Response:
        clock.now += 1.0
        return httpx.Response(200, text="ok")

    client = _client(handler, clock)
    for _ in range(3):
        client.get("https://register.example/")
    assert clock.sleeps == [4.0, 4.0]


@pytest.mark.parametrize(
    "response",
    [httpx.Response(403), httpx.Response(503, headers={"cf-mitigated": "challenge"})],
)
def test_client_stops_at_once_when_refused(response):
    client = _client(lambda _request: response)
    with pytest.raises(RegisterBlocked):
        client.get("https://register.example/")
    assert client.requests == 1


def test_client_retries_outages_but_not_missing_pages():
    answers = iter([httpx.Response(502), httpx.Response(200, text="fine"), httpx.Response(404)])
    client = _client(lambda _request: next(answers))
    assert client.get("https://register.example/").text == "fine"
    assert client.requests == 2
    with pytest.raises(RegisterUnavailable, match="404"):
        client.get("https://register.example/")
    assert client.requests == 3


# --------------------------------------------------------------------------- #
# Table and rollup
# --------------------------------------------------------------------------- #

SCHEMA = notice_schema(("docket_number", pa.string()))


def _row(notice_id: str, title: str, register_date: str = "2026-12-04") -> dict:
    return {"jurisdiction": "XX", "notice_id": notice_id, "title": title, "register_date": register_date}


def test_schema_puts_the_common_columns_first():
    assert SCHEMA.names[: len(COMMON_FIELDS)] == [name for name, _ in COMMON_FIELDS]
    assert SCHEMA.names[-1] == "docket_number"


def test_merge_keeps_the_newest_row_for_each_notice(tmp_path: Path):
    name = "state_xx_notices.parquet"
    merge_notices(tmp_path, name, SCHEMA, [_row("1", "old"), _row("2", "kept")], None)
    out = merge_notices(
        tmp_path, name, SCHEMA, [_row("1", "corrected"), _row("3", "new", "2026-12-11")], tmp_path / name
    )
    rows = pq.read_table(out).to_pylist()
    assert [(r["notice_id"], r["title"]) for r in rows] == [("3", "new"), ("2", "kept"), ("1", "corrected")]
    assert pq.read_schema(out).names == SCHEMA.names
    assert [p.name for p in tmp_path.iterdir()] == [name]


@pytest.mark.parametrize("skip_upload", [True, False])
def test_rollup_publishes_then_fails_when_incomplete(tmp_path, monkeypatch, skip_upload):
    published = []

    class XxRollup(rollup.StateNoticesRollup):
        name = "xx"
        output = "state_xx_notices.parquet"

        def build_notices(self, output_dir: Path) -> NoticesBuild:
            return NoticesBuild(table=output_dir / self.output, error="read stopped early: boom")

    monkeypatch.setattr(
        rollup.immutable_publish, "publish_table_generation", lambda path, table, **_k: published.append(table)
    )
    with pytest.raises(RuntimeError, match="boom"):
        XxRollup(output_dir=tmp_path, skip_upload=skip_upload).run()
    assert published == ([] if skip_upload else ["state_xx_notices"])
