"""Shared parts for reading a state register: a polite client, and dates out of notice text.

A state register is a government gazette. Each notice in one is a proposed,
final or emergency rule, and most states publish nothing more structured than
that. The pieces here do not depend on any one register's page layout, so each
state's reader (:mod:`spicy_regs.sources.dc_register` is the first) only has to
describe its own pages. The matching table shape and merge live in
:mod:`spicy_regs.transforms.state_notices`.

* :class:`RegisterClient` spaces requests out, retries outages, and stops at
  once when the site turns it away. It never tries to get past a block.
* :func:`document_text` reads the text of a Word or PDF notice.
* :func:`find_comment_deadline` and :func:`find_emergency_expiry` pull the two
  dates people ask about out of that text.
"""

from __future__ import annotations

import html
import io
import re
import struct
import time
import zipfile
from collections.abc import Callable
from datetime import date, datetime, timedelta
from itertools import pairwise
from typing import NamedTuple
from xml.etree import ElementTree

import httpx
import olefile
from loguru import logger

USER_AGENT = "spicy-regs/1.0 (+https://github.com/civictechdc/spicy-regs)"

#: Seconds between requests. Used when a register's robots.txt sets no delay.
DEFAULT_DELAY_S = 5.0

#: Uncompressed size above which a Word file's text is not read.
MAX_DOCUMENT_XML_BYTES = 50 * 1024 * 1024

#: A comment deadline further out than this is flagged as probably wrong.
MAX_COMMENT_DAYS = 365

_TIMEOUT = httpx.Timeout(120.0, connect=30.0)
_MAX_RETRIES = 4


class RegisterUnavailable(RuntimeError):
    """The register could not be reached after retries."""


class RegisterBlocked(RegisterUnavailable):
    """The register refused this client, for example with a bot check."""


class RegisterParseError(ValueError):
    """A page did not have the shape the parser expects."""


class UnreadableDocument(ValueError):
    """A notice's document is in a format its text cannot be read from."""


class RegisterClient:
    """GET pages at least ``delay`` seconds apart, retrying outages but never a refusal."""

    def __init__(
        self,
        *,
        delay: float = DEFAULT_DELAY_S,
        client: httpx.Client | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = client or httpx.Client(
            timeout=_TIMEOUT, follow_redirects=True, headers={"User-Agent": USER_AGENT}
        )
        self._delay = delay
        self._sleep = sleep
        self._clock = clock
        self._last: float | None = None
        self.requests = 0

    def get(self, url: str) -> httpx.Response:
        problem = ""
        for attempt in range(1, _MAX_RETRIES + 1):
            self._wait()
            self.requests += 1
            try:
                response = self._client.get(url)
            except httpx.TransportError as exc:
                problem = f"{type(exc).__name__}: {exc}"
            except httpx.HTTPError as exc:  # e.g. a redirect loop: retrying won't help
                raise RegisterUnavailable(f"{url}: {type(exc).__name__}: {exc}") from exc
            else:
                if response.status_code in (401, 403) or response.headers.get("cf-mitigated"):
                    raise RegisterBlocked(f"{url}: the site refused this client (HTTP {response.status_code})")
                if response.is_success:
                    return response
                problem = f"HTTP {response.status_code}"
                if response.status_code != 429 and response.status_code < 500:
                    raise RegisterUnavailable(f"{url}: {problem}")
            if attempt < _MAX_RETRIES:
                logger.warning("{}: {} (attempt {}/{})", url, problem, attempt, _MAX_RETRIES)
                self._sleep(self._delay * 2**attempt)
        raise RegisterUnavailable(f"{url}: giving up after {_MAX_RETRIES} attempts: {problem}")

    def _wait(self) -> None:
        if self._last is not None:
            remaining = self._delay - (self._clock() - self._last)
            if remaining > 0:
                self._sleep(remaining)
        self._last = self._clock()


# --------------------------------------------------------------------------- #
# Text
# --------------------------------------------------------------------------- #

_TAG = re.compile(r"<[^>]+>")
_WS = re.compile(r"\s+")


def strip_tags(fragment: str | None) -> str:
    """Tags removed, entities decoded, whitespace (including ``&nbsp;``) collapsed."""
    return _WS.sub(" ", html.unescape(_TAG.sub(" ", fragment or ""))).strip()


def iso_date(value: str | None) -> str | None:
    """``12/4/2026`` or ``December 4, 2026`` to ``2026-12-04``; None if it is neither."""
    value = _WS.sub(" ", value or "").strip()
    for fmt in ("%m/%d/%Y", "%B %d, %Y", "%b %d, %Y"):
        try:
            return datetime.strptime(value, fmt).date().isoformat()
        except ValueError:
            continue
    return None


_W = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"


def docx_text(data: bytes) -> str:
    """The text of a ``.docx`` file, one line per paragraph. Tracked deletions are left out."""
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            if archive.getinfo("word/document.xml").file_size > MAX_DOCUMENT_XML_BYTES:
                raise UnreadableDocument("Word document is too large to read")
            root = ElementTree.fromstring(archive.read("word/document.xml"))
    except (zipfile.BadZipFile, KeyError, ElementTree.ParseError) as exc:
        raise UnreadableDocument(f"not a readable Word document: {exc}") from exc
    lines = []
    for paragraph in root.iter(f"{_W}p"):
        parts = []
        for node in paragraph.iter():
            if node.tag == f"{_W}t":
                parts.append(node.text or "")
            elif node.tag in (f"{_W}tab", f"{_W}br"):
                parts.append(" ")
        lines.append("".join(parts))
    return "\n".join(lines).strip()


# Offsets into the header of a Word 97-2003 file's "WordDocument" stream. They
# are the same in every version since Word 97 (MS-DOC, section 2.5).
_DOC_MAGIC = 0xA5EC
_DOC_WORD_97 = 0xC1
_DOC_FLAGS, _DOC_TEXT_LENGTH, _DOC_PIECES = 0x0A, 0x4C, 0x1A2
_DOC_ENCRYPTED, _DOC_TABLE_1 = 0x0100, 0x0200

# A field is "\x13 instructions \x14 what the reader sees \x15", and can hold others.
_DOC_FIELD_CODE = re.compile(r"\x13[^\x13\x14\x15]*(?:\x14([^\x13\x14\x15]*))?\x15")
# Paragraph, table cell and page or section ends; line breaks and tabs; hyphens.
_DOC_CHARACTERS = str.maketrans({"\r": "\n", "\x07": "\n", "\x0c": "\n", "\x0b": " ", "\t": " ", "\x1e": "-"})
_DOC_CONTROLS = re.compile(r"[\x00-\x08\x0e-\x1f]")


def doc_text(data: bytes) -> str:
    """The text of a Word 97-2003 ``.doc`` file, one line per paragraph.

    Headers, footers and footnotes are left out, as :func:`docx_text` leaves
    them out. Unlike there, text deleted with tracked changes on but not yet
    accepted is kept: the format records that only in its styling.
    """
    try:
        with olefile.OleFileIO(io.BytesIO(data)) as ole:
            main = ole.openstream("WordDocument").read()
            magic, version = struct.unpack_from("<HH", main)
            if magic != _DOC_MAGIC or version < _DOC_WORD_97:
                raise UnreadableDocument("a Word file from before Word 97")
            (flags,) = struct.unpack_from("<H", main, _DOC_FLAGS)
            if flags & _DOC_ENCRYPTED:
                raise UnreadableDocument("a password-protected Word file")
            table = ole.openstream("1Table" if flags & _DOC_TABLE_1 else "0Table").read()
        text = _doc_pieces(main, table)
    except (OSError, struct.error) as exc:
        raise UnreadableDocument(f"not a readable Word document: {exc}") from exc
    # Innermost first, so a link inside a table of contents is unwrapped too.
    while (unwrapped := _DOC_FIELD_CODE.sub(lambda m: m.group(1) or "", text)) != text:
        text = unwrapped
    return _DOC_CONTROLS.sub("", text.translate(_DOC_CHARACTERS)).strip()


def _doc_pieces(main: bytes, table: bytes) -> str:
    """Put a ``.doc`` file's body together from the pieces its piece table lists.

    Word saves text as it was edited, in runs scattered through the stream. The
    piece table gives their order, and whether each is stored at one byte or two
    to a character.
    """
    (length,) = struct.unpack_from("<i", main, _DOC_TEXT_LENGTH)
    start, size = struct.unpack_from("<II", main, _DOC_PIECES)
    end = start + size
    while start < end and table[start : start + 1] == b"\x01":  # formatting, listed ahead of the pieces
        start += 3 + struct.unpack_from("<H", table, start + 1)[0]
    if table[start : start + 1] != b"\x02":
        raise UnreadableDocument("a Word file with no piece table")
    (size,) = struct.unpack_from("<I", table, start + 1)
    count = (size - 4) // 12
    bounds = struct.unpack_from(f"<{count + 1}i", table, start + 5)
    parts = []
    for n, (first, last) in enumerate(pairwise(bounds)):
        chars = min(last, length) - first  # past ``length`` come footnotes and headers
        if chars <= 0:
            break
        (where,) = struct.unpack_from("<I", table, start + 5 + 4 * (count + 1) + 8 * n + 2)
        if where & 0x40000000:
            where = (where & 0x3FFFFFFF) // 2
            parts.append(main[where : where + chars].decode("cp1252", errors="replace"))
        else:
            parts.append(main[where : where + 2 * chars].decode("utf-16-le", errors="replace"))
    return "".join(parts)


def document_text(data: bytes) -> str:
    """The text of a notice's document, by what the bytes are rather than their label."""
    if data.startswith(b"PK\x03\x04"):
        text = docx_text(data)
    elif data.startswith(olefile.MAGIC):
        text = doc_text(data)
    elif data.startswith(b"%PDF-"):
        # Imported here: the transforms package imports the readers.
        from spicy_regs.transforms.pdf_text import extract_pdf_text

        text = extract_pdf_text(data).text
    else:
        raise UnreadableDocument(f"not a Word file or a PDF (starts with {data[:8]!r})")
    if not text.strip():
        raise UnreadableDocument("no text in the document")
    return text


# --------------------------------------------------------------------------- #
# Dates in notice text
# --------------------------------------------------------------------------- #

_MONTH = (
    r"(?:January|February|March|April|May|June|July|August|September|October|November|December)"
    r"\s+\d{1,2},\s+\d{4}"
)
# What may stand between "no later than" and the date itself.
_BEFORE_DATE = (
    r"(?:\s|,|\d{1,2}(?::\d{2})?\s*[ap]\.?\s?m\.?|noon|midnight|close of business|"
    r"(?:Mon|Tues|Wednes|Thurs|Fri|Satur|Sun)day|E[SD]?T|\b(?:on|at|of|the)\b)*"
)
_NUMBER_WORDS = {"ten": 10, "fifteen": 15, "twenty": 20, "thirty": 30, "forty-five": 45, "sixty": 60, "ninety": 90}
_COUNT = rf"(?:(?:[a-z]+(?:[-\s][a-z]+){{0,3}}\s*)?\(\s*(\d{{1,3}})\s*\)|(\d{{1,3}})|({'|'.join(_NUMBER_WORDS)}))"

# "not less than thirty days after publication" is when the agency may act, not
# when comments close, so only wording that sets a latest day counts.
_LATEST = r"\b(?:(?:no|not)\s+later\s+than|within|on\s+or\s+before|before|by|prior\s+to|until)\b"

_DEADLINE = re.compile(
    rf"{_LATEST}(?:"
    rf"{_BEFORE_DATE}(?P<date>{_MONTH})"
    rf"|\s+{_COUNT}(?:\s*-\s*|\s+)(?:calendar\s+)?days?\s+(?:after|of|from|following)\s+(?:\w+\s+){{0,8}}?publi(?:cation|shed)"
    r")",
    re.IGNORECASE,
)
_COMMENT = re.compile(r"\bcomment", re.IGNORECASE)
_EXPIRY = re.compile(rf"\b(?:remains?\s+in\s+effect|expires?)\b[^;]{{0,200}}?({_MONTH})", re.IGNORECASE)

# How far from the word "comment" a deadline may sit. Notices often put the
# agency's postal address in between.
_COMMENT_BEFORE = 600
_COMMENT_AFTER = 120

BEFORE_PUBLICATION = "before_publication"
TOO_FAR_OUT = "too_far_out"
CONFLICTING_DATES = "conflicting_dates"


class CommentDeadline(NamedTuple):
    """When comments close, and the wording it was read from."""

    end_date: str
    #: The number of days the notice allows, or None when it names a date.
    days: int | None
    text: str
    flag: str | None


def deadline_flag(end_date: str | None, published: str | None) -> str | None:
    """Why ``end_date`` is probably not the real deadline, or None when it looks fine."""
    if not end_date or not published:
        return None
    if end_date < published:
        return BEFORE_PUBLICATION
    if date.fromisoformat(end_date) > date.fromisoformat(published) + timedelta(days=MAX_COMMENT_DAYS):
        return TOO_FAR_OUT
    return None


def find_comment_deadline(text: str, published: str) -> CommentDeadline | None:
    """The comment deadline stated in a notice published on ``published``, or None.

    A notice either names a date or allows a number of days after publication.
    The second kind is counted from ``published`` and not moved off a weekend or
    holiday, so it is never later than the real deadline.

    The last deadline in the text wins, because the instructions for commenting
    come at the end. Dates before publication usually describe an earlier round
    of comments, so one is returned (and flagged) only when there is no other.
    """
    text = _WS.sub(" ", text)
    # "in effect until December 28, 2026" is when an emergency rule lapses.
    expiries = {m.start(1) for m in _EXPIRY.finditer(text)}
    found: list[CommentDeadline] = []
    for m in _DEADLINE.finditer(text):
        if m.start("date") in expiries:
            continue
        nearby = text[max(0, m.start() - _COMMENT_BEFORE) : m.end() + _COMMENT_AFTER]
        if not _COMMENT.search(nearby):
            continue
        days = None
        if m.group("date"):
            end = iso_date(m.group("date"))
        else:
            digits = m.group(2) or m.group(3)
            days = int(digits) if digits else _NUMBER_WORDS[m.group(4).lower()]
            end = (date.fromisoformat(published) + timedelta(days=days)).isoformat()
        if end:
            found.append(CommentDeadline(end, days, m.group(0), deadline_flag(end, published)))
    current = [d for d in found if d.flag != BEFORE_PUBLICATION]
    if not current:
        return found[-1] if found else None
    last = current[-1]
    if last.flag is None and any(d.end_date != last.end_date for d in current):
        return last._replace(flag=CONFLICTING_DATES)
    return last


def find_emergency_expiry(text: str, published: str) -> str | None:
    """The date an emergency rule lapses, when the notice names one after ``published``."""
    for m in _EXPIRY.finditer(_WS.sub(" ", text)):
        expires = iso_date(m.group(1))
        if expires and expires > published:
            return expires
    return None
