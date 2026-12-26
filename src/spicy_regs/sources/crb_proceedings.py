"""Copyright Royalty Board (app.crb.gov / eCRB) proceedings and filings reader.

The U.S. Copyright Royalty Board (Library of Congress) conducts statutory
license rate-setting proceedings, royalty distribution proceedings, cost-of-living
adjustments, audits, and rulemakings outside regulations.gov. All public case
dockets (active and archived back to 1978 CRT/CARP/CRB proceedings) and their
electronic filings live on ``https://app.crb.gov`` (eCRB).

Operational design:

* **No HTML parser dependency.** Uses stdlib :mod:`html.parser` and :mod:`re`.
* **Complete active + archived discovery.** ``/search/cases`` lists all active
  proceedings on a single page and ``/search/archive`` lists all archived
  proceedings on a single page (no pagination needed for case indexes; non-case
  restricted cue-sheet rows without ``/case/detail/`` links are ignored).
* **Resumable ascending backfill + fast descending refresh.** Case detail pages
  support stateless GET pagination (``?max=150&offset=<N>&sort=...&order=...``).
  Initial backfill of any proceeding pages ascending by immutable numeric
  ``doc_id`` (``sort=id&order=asc``) while persisting ``next_offset`` and
  ``complete`` per docket in ``crawl_state/crb_proceedings.json`` so large
  multi-thousand-filing rate proceedings resume across runs without offset
  drift. Once complete, archived proceedings are skipped and active proceedings
  are refreshed newest-first (``sort=submittedDate&order=desc``), stopping as
  soon as a page contains no unseen ``doc_id``s.
* **Extensionless downloads & restricted filings.** Public filing downloads at
  ``/document/download/<doc_id>`` omit extensions in the URL, so file format is
  resolved from ``%PDF-`` magic bytes, ``Content-Disposition`` filename, and
  HTTP ``Content-Type``. HTML view pages (such as
  ``/petitionToParticipate/view/<doc_id>``) are also extracted. Restricted
  filings marked with a lock tooltip and no public link are recorded with
  ``text_extraction_status = "restricted"``.
"""

from __future__ import annotations

import html
import re
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import datetime
from html.parser import HTMLParser
from typing import Any, NamedTuple, TypeVar
from urllib.parse import unquote, urljoin, urlparse, urlsplit, urlunsplit

import httpx
from loguru import logger

from spicy_regs.sources.base import Reader

BASE_URL = "https://app.crb.gov"
ACTIVE_CASES_PATH = "/search/cases"
ARCHIVE_CASES_PATH = "/search/archive"

#: Maximum rows per page supported by eCRB case detail pagination.
DEFAULT_PAGE_SIZE = 150

#: Polite default delay between HTTP requests to app.crb.gov.
DEFAULT_REQUEST_DELAY_S = 0.5

#: Cap individual filing document fetches to avoid OOM on giant trial exhibits.
MAX_DOCUMENT_BYTES = 25 * 1024 * 1024

DEFAULT_USER_AGENT = "spicy-regs/1.0 (+https://github.com/civictechdc/spicy-regs)"

TEXT_FORMATS = frozenset({"htm", "html", "txt"})
PDF_FORMATS = frozenset({"pdf"})

_TIMEOUT = httpx.Timeout(60.0, connect=20.0)
_MAX_RETRIES = 4
_FLAGS = re.IGNORECASE | re.DOTALL

_T = TypeVar("_T")


class CrbUnavailable(RuntimeError):
    """app.crb.gov could not be reached after retries."""


class CrbParseError(ValueError):
    """A non-empty app.crb.gov page did not match expected eCRB markup."""


# --------------------------------------------------------------------------- #
# Text, date, format, and classification helpers
# --------------------------------------------------------------------------- #

_INLINE_TAG_RE = re.compile(r"</?(?:a|span|strong|b|em|i|u|small|sup|sub|font)\b[^>]*>", re.IGNORECASE)
_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")
_SCRIPT_STYLE_RE = re.compile(r"(?is)<(script|style|svg)\b.*?</\1>")
_VISUALLY_HIDDEN_RE = re.compile(
    r'<span\b[^>]*\bclass="[^"]*\bvisually-hidden\b[^"]*"[^>]*>.*?</span>',
    _FLAGS,
)
_STATUS_MSG_RE = re.compile(
    r'<span\b[^>]*\bclass="[^"]*\bstatus-message\b[^"]*"[^>]*>.*?</span>',
    _FLAGS,
)
_BLANK_LINES_RE = re.compile(r"\n\s*\n+")
_CRB_DT_RE = re.compile(
    r"^\s*(\d{1,2}/\d{1,2}/\d{4})\s+(\d{1,2}:\d{2})\s+(AM|PM)(?:\s+([A-Z]{2,5}))?\s*$",
    re.IGNORECASE,
)
_ISO_DATE_RE = re.compile(r"(?<!\d)(\d{4}-\d{2}-\d{2})(?!\d)")
_SLASH_DATE_RE = re.compile(r"(?<!\d)(\d{1,2})/(\d{1,2})/(\d{4})(?!\d)")
_TZ_OFFSETS = {
    "EST": "-05:00",
    "EDT": "-04:00",
    "UTC": "+00:00",
    "GMT": "+00:00",
}
_CONTENT_TYPE_MAP = {
    "application/pdf": "pdf",
    "text/html": "html",
    "application/xhtml+xml": "html",
    "text/plain": "txt",
    "application/msword": "doc",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": "docx",
    "application/vnd.ms-excel": "xls",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "xlsx",
    "application/zip": "zip",
    "application/x-zip-compressed": "zip",
    "text/csv": "csv",
}


def _strip(fragment: str | None) -> str:
    if not fragment:
        return ""
    cleaned = _INLINE_TAG_RE.sub("", _SCRIPT_STYLE_RE.sub(" ", fragment))
    text = html.unescape(_TAG_RE.sub(" ", cleaned))
    return _WS_RE.sub(" ", text.replace("\xa0", " ")).strip()


def _or_none(value: str | None) -> str | None:
    cleaned = (value or "").strip()
    return cleaned or None


def _dedupe_preserve(items: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        cleaned = item.strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            out.append(cleaned)
    return out


def _extract_attr(tag_open: str, name: str) -> str | None:
    m = re.search(rf'\b{name}\s*=\s*"([^"]*)"', tag_open, re.IGNORECASE)
    if m:
        return html.unescape(m.group(1))
    m = re.search(rf"\b{name}\s*=\s*'([^']*)'", tag_open, re.IGNORECASE)
    if m:
        return html.unescape(m.group(1))
    return None


def _abs_url(href: str | None, *, base: str = BASE_URL) -> str | None:
    if not href:
        return None
    cleaned = html.unescape(href.strip())
    if not cleaned or cleaned.lower().startswith(("mailto:", "javascript:", "#")):
        return None
    return urljoin(base, cleaned)


class _TextExtractor(HTMLParser):
    """Plain text from an HTML fragment, preserving line/paragraph boundaries."""

    _BLOCK = frozenset("p div br li tr h1 h2 h3 h4 h5 h6 blockquote pre hr table ul ol dd dt".split())
    _SKIP = frozenset({"script", "style", "head", "title", "noscript", "svg"})

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._skip = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        if tag in self._SKIP:
            self._skip += 1
        elif tag == "li":
            self.parts.append("\n- ")
        elif tag in self._BLOCK:
            self.parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag in self._SKIP:
            self._skip = max(0, self._skip - 1)
        elif tag in self._BLOCK:
            self.parts.append("\n")

    def handle_data(self, data: str) -> None:
        if not self._skip:
            self.parts.append(data)


def html_to_text(fragment: str) -> str:
    parser = _TextExtractor()
    parser.feed(fragment)
    parser.close()
    lines = [_WS_RE.sub(" ", line.replace("\xa0", " ")).strip() for line in "".join(parser.parts).split("\n")]
    return _BLANK_LINES_RE.sub("\n\n", "\n".join(lines)).strip()


def parse_crb_datetime(value: str | None) -> tuple[str | None, str | None]:
    """Parse an eCRB ``Date`` cell into ``(filing_date, filing_timestamp)``.

    Handles eCRB timestamps like ``"09/27/2022 11:56 AM EDT"`` ->
    ``("2022-09-27", "2022-09-27T11:56:00-04:00")``, falling back to ISO/slash
    dates and cleaned raw text when no timezone or time is present.
    """
    raw = _or_none(value)
    if not raw:
        return None, None

    m = _CRB_DT_RE.match(raw)
    if m:
        date_part, time_part, ampm, tz_abbr = m.groups()
        try:
            dt = datetime.strptime(f"{date_part} {time_part} {ampm.upper()}", "%m/%d/%Y %I:%M %p")
        except ValueError:
            return None, raw
        iso_date = dt.date().isoformat()
        tz_offset = _TZ_OFFSETS.get((tz_abbr or "").upper())
        iso_ts = f"{dt.strftime('%Y-%m-%dT%H:%M:%S')}{tz_offset}" if tz_offset else raw
        return iso_date, iso_ts

    iso_m = _ISO_DATE_RE.search(raw)
    if iso_m:
        return iso_m.group(1), raw

    slash_m = _SLASH_DATE_RE.search(raw)
    if slash_m:
        try:
            dt = datetime(int(slash_m.group(3)), int(slash_m.group(1)), int(slash_m.group(2)))
            return dt.date().isoformat(), raw
        except ValueError:
            return None, raw

    return None, raw


def infer_proceeding_type(
    docket_number: str,
    caption: str | None = None,
    short_name: str | None = None,
) -> str:
    """Classify a CRB proceeding into a normalized proceeding category."""
    dn_u = (docket_number or "").upper()
    cap_u = (caption or "").upper()
    sn_u = (short_name or "").upper()

    if (
        cap_u in {"DO NOT USE", "UNUSED"}
        or sn_u in {"DO NOT USE", "OFFICE USE ONLY"}
        or dn_u.startswith("UNUSED")
        or "LEGACY UPLOAD" in cap_u
    ):
        return "Other"

    if "COLA" in dn_u or "COST OF LIVING" in cap_u or "COST-OF-LIVING" in cap_u:
        return "Cost of Living Adjustment"

    if (
        re.search(r"(?:^|[\s\-/(])(?:RM|RULE)(?:$|[\s\-/)])", dn_u)
        or re.match(r"^RM\d", dn_u)
        or "RULEMAKING" in cap_u
        or "RULE MAKING" in cap_u
        or "REGULATION" in cap_u
        or "RULEMAKING" in sn_u
    ):
        return "Rulemaking"

    if re.search(r"-(?:AU|AUDT)\b", dn_u) or "AUDIT" in cap_u or sn_u.startswith("NOIA "):
        return "Audit"

    if "ADMINISTRATIVE ASSESSMENT" in cap_u or re.search(r"-AA\b", dn_u):
        return "Administrative Assessment"

    if "DART" in dn_u or "DART" in cap_u or "DIGITAL AUDIO RECORDING" in cap_u or re.search(r"\bDD\b", dn_u):
        return "Distribution - DART"

    if re.search(r"-(?:CD|SD)\b|CD/SD|\bCD\b|\bSD\b", dn_u) or "DISTRIBUTION" in cap_u or "CLAIMS" in cap_u:
        return "Distribution"

    if (
        any(
            tok in dn_u
            for tok in (
                "-WR",
                "-PR",
                "-PB",
                "-SR",
                "-PSSR",
                "-BER",
                "-JR",
                "-NSR",
                "-CRA",
                "-SRA",
                "DTRA",
                "DSTRA",
                "DTNSRA",
                "PBR",
                "NCEB",
                "SDARS",
                "PSS",
                "NCBRA",
                "PBRA",
                "JUKEBOX",
            )
        )
        or re.search(r"\b(?:PR|JL|JB|NSS)\b", dn_u)
        or any(
            kw in cap_u or kw in sn_u
            for kw in (
                "RATE",
                "ROYALTY",
                "PHONORECORD",
                "WEBCAST",
                "BROADCASTING",
                "SATELLITE",
                "CABLE",
                "NEW SUBSCRIPTION",
                "JUKEBOX",
                "DETERMINATION OF",
            )
        )
    ):
        return "Rate Setting"

    return "Other"


def _docket_sort_year(docket_number: str) -> int:
    """Extract an approximate 4-digit initiation year from a CRB/CARP/CRT docket number."""
    dn = (docket_number or "").strip()
    m = re.match(r"^(\d{2})-CRB-", dn, re.IGNORECASE)
    if m:
        yy = int(m.group(1))
        return (1900 + yy) if yy >= 70 else (2000 + yy)
    m = re.search(r"(?:^|\b)(19\d{2}|20\d{2})(?:\b|[-?])", dn)
    if m:
        return int(m.group(1))
    m = re.match(r"^(?:CRT\s+|RM)?(\d{2})[- ]", dn, re.IGNORECASE)
    if m:
        yy = int(m.group(1))
        return (1900 + yy) if yy >= 70 else (2000 + yy)
    return 0


def _extension_from_filename(filename: str | None) -> str | None:
    if not filename:
        return None
    tail = filename.strip().strip('"').strip("'").rsplit("/", 1)[-1].rsplit("\\", 1)[-1]
    if "." not in tail:
        return None
    ext = tail.rsplit(".", 1)[-1].strip().lower()
    return ext if ext and len(ext) <= 8 and ext.isalnum() else None


def _filename_from_content_disposition(header: str | None) -> str | None:
    if not header:
        return None
    # RFC 5987 filename*=UTF-8''...
    m = re.search(r"filename\*\s*=\s*(?:[^']*'[^']*')?([^;\s]+)", header, re.IGNORECASE)
    if m:
        return unquote(m.group(1).strip().strip('"'))
    m = re.search(r'filename\s*=\s*"([^"]+)"', header, re.IGNORECASE)
    if m:
        return m.group(1).strip()
    m = re.search(r"filename\s*=\s*([^;\s]+)", header, re.IGNORECASE)
    if m:
        return m.group(1).strip().strip('"')
    return None


def infer_document_format(
    *,
    url: str | None = None,
    content_type: str | None = None,
    content_disposition: str | None = None,
    magic: bytes | None = None,
) -> str | None:
    """Resolve document format from magic bytes, ``Content-Disposition``, ``Content-Type``, or URL."""
    if magic and magic.startswith(b"%PDF-"):
        return "pdf"

    cd_ext = _extension_from_filename(_filename_from_content_disposition(content_disposition))
    if cd_ext:
        return cd_ext

    if content_type:
        ct = content_type.split(";", 1)[0].strip().lower()
        if ct in _CONTENT_TYPE_MAP:
            return _CONTENT_TYPE_MAP[ct]

    if url:
        path = urlparse(url).path
        if "/petitionToParticipate/view/" in path:
            return "html"
        url_ext = _extension_from_filename(path)
        if url_ext:
            return url_ext

    return None


def filing_extraction_priority(filing_type: str | None) -> int:
    """Rank filing types for PDF/HTML text extraction (lower number = higher priority).

    0: Public comments (``Comment``, ``Comment - Reply``)
    1: Determinations, rulemakings, and Federal Register publications
    2: CRB orders and substantive notices
    3: Written statements, petitions, motions, briefs, and responses
    4: Procedural / appearance / attachment filings
    """
    ft = (filing_type or "").strip().lower()
    if not ft:
        return 4
    if "comment" in ft:
        return 0
    if (
        any(
            kw in ft
            for kw in (
                "determination",
                "final rule",
                "final signed rule",
                "proposed rulemaking",
                "petition for rulemaking",
                "federal register",
                "notice of inquiry",
            )
        )
        or ft == "publication"
    ):
        return 1
    if (
        ("order" in ft and "proposed order" not in ft)
        or any(
            kw in ft
            for kw in (
                "notice of settlement",
                "notice of controversy",
                "notice of intent to audit",
                "published notice",
            )
        )
        or ft in {"notice", "notice - other"}
    ):
        return 2
    if any(
        kw in ft
        for kw in (
            "statement",
            "petition for",
            "petition to initiate",
            "brief",
            "motion",
            "reply",
            "response",
            "stipulation",
            "proposed order",
            "memorandum",
            "testimony",
        )
    ):
        return 3
    return 4


def _case_page_url(
    case_url: str,
    *,
    max_rows: int = DEFAULT_PAGE_SIZE,
    offset: int = 0,
    sort: str = "submittedDate",
    order: str = "desc",
) -> str:
    """Append eCRB pagination query params without re-encoding special chars in the docket path."""
    parts = urlsplit(case_url)
    query = f"max={max_rows}&offset={offset}&sort={sort}&order={order}"
    return urlunsplit((parts.scheme, parts.netloc, parts.path, query, ""))


def extract_html_or_txt_filing(data: bytes, fmt: str) -> tuple[str | None, str]:
    if not data:
        return None, "empty"
    try:
        raw = data.decode("utf-8")
    except UnicodeDecodeError:
        raw = data.decode("latin-1", errors="replace")
    if fmt in {"htm", "html"}:
        main_m = re.search(r"<main\b[^>]*>(.*?)</main>", raw, _FLAGS)
        fragment = main_m.group(1) if main_m else raw
        text = html_to_text(fragment)
    else:
        text = raw.replace("\r\n", "\n").strip()
    if not text:
        return None, "empty"
    return text, "ok"


# --------------------------------------------------------------------------- #
# Page parsers (pure functions over HTML)
# --------------------------------------------------------------------------- #


def parse_cases_index(
    page: str,
    *,
    archived: bool = False,
    page_url: str = BASE_URL + ACTIVE_CASES_PATH,
) -> list[dict[str, Any]]:
    """Parse ``/search/cases`` or ``/search/archive`` into proceeding dicts."""
    if not page or not page.strip():
        raise CrbParseError(f"empty cases index page: {page_url}")

    table_m = re.search(r'<table\b[^>]*\bid="docket-search-results"[^>]*>(.*?)</table>', page, _FLAGS)
    if not table_m:
        raise CrbParseError(f"cases index missing docket-search-results table: {page_url}")

    tbody_m = re.search(r"<tbody[^>]*>(.*?)</tbody>", table_m.group(1), _FLAGS)
    body_html = tbody_m.group(1) if tbody_m else table_m.group(1)

    rows: list[dict[str, Any]] = []
    seen_dockets: set[str] = set()

    for tr_m in re.finditer(r"<tr\b[^>]*>(.*?)</tr>", body_html, _FLAGS):
        tr = tr_m.group(1)
        # Skip non-case restricted Cue Sheet rows that have no /case/detail/ link.
        link_m = re.search(r'<a\b[^>]*\bhref="(/case/detail/[^"]+)"', tr, re.IGNORECASE)
        if not link_m:
            continue

        tds = [m.group(1) for m in re.finditer(r"<td\b[^>]*>(.*?)</td>", tr, _FLAGS)]
        if len(tds) < 3:
            continue

        case_url = _abs_url(link_m.group(1), base=page_url)
        caption = _or_none(_strip(_VISUALLY_HIDDEN_RE.sub("", tds[0])))
        short_name = _or_none(_strip(tds[1]))
        docket_number = _or_none(_strip(tds[2]))
        if not docket_number or docket_number in seen_dockets:
            continue
        seen_dockets.add(docket_number)

        consolidated: list[str] = []
        if len(tds) >= 4:
            li_items = [_strip(m.group(1)) for m in re.finditer(r"<li\b[^>]*>(.*?)</li>", tds[3], _FLAGS)]
            consolidated = _dedupe_preserve(li_items)

        rows.append(
            {
                "kind": "proceeding",
                "docket_number": docket_number,
                "docket_id": None,
                "caption": caption,
                "short_name": short_name,
                "proceeding_type": infer_proceeding_type(docket_number, caption, short_name),
                "status": "Archived" if archived else "Open",
                "phase": None,
                "consolidated_into": None,
                "consolidated_dockets": consolidated,
                "case_url": case_url,
                "_archived": archived,
            }
        )

    if not rows:
        raise CrbParseError(f"cases index produced zero proceedings: {page_url}")

    return rows


@dataclass(frozen=True)
class ParsedCrbCasePage:
    """Result of parsing one eCRB ``/case/detail/<docket>`` page."""

    docket_number: str
    docket_id: str | None
    caption: str | None
    short_name: str | None
    status: str | None
    phase: str | None
    consolidated_into: str | None
    consolidated_dockets: list[str]
    filings: list[dict[str, Any]]
    has_next_page: bool
    next_offset: int | None


def _parse_section_details(page: str) -> dict[str, str]:
    sec_m = re.search(r'<section\b[^>]*\bclass="[^"]*\bsection-details\b[^"]*"[^>]*>(.*?)</section>', page, _FLAGS)
    if not sec_m:
        return {}
    sec = sec_m.group(1)
    parts = re.split(r'<h3\b[^>]*\bclass="[^"]*\bdetail-label\b[^"]*"[^>]*>(.*?)</h3>', sec, flags=_FLAGS)
    out: dict[str, str] = {}
    for idx in range(1, len(parts) - 1, 2):
        label = _strip(parts[idx]).lower()
        val_m = re.search(r'<div\b[^>]*\bclass="[^"]*\bdetail-value\b[^"]*"[^>]*>(.*?)</div>', parts[idx + 1], _FLAGS)
        if val_m:
            cleaned = _strip(val_m.group(1))
            if cleaned:
                out[label] = cleaned
    return out


def _parse_section_misc(page: str) -> tuple[str | None, str | None, str | None, list[str]]:
    """Extract ``(status, phase, consolidated_into, consolidated_dockets)`` from ``section-misc``."""
    sec_m = re.search(r'<section\b[^>]*\bclass="[^"]*\bsection-misc\b[^"]*"[^>]*>(.*?)</section>', page, _FLAGS)
    if not sec_m:
        return None, None, None, []
    sec = sec_m.group(1)
    parts = re.split(r'<span\b[^>]*\bclass="[^"]*\bdetail-label\b[^"]*"[^>]*>(.*?)</span>', sec, flags=_FLAGS)

    status: str | None = None
    phase: str | None = None
    consolidated_into: str | None = None
    consolidated_dockets: list[str] = []

    for idx in range(1, len(parts) - 1, 2):
        label = _strip(parts[idx]).lower()
        chunk = parts[idx + 1]
        if label == "status":
            cleaned_chunk = _STATUS_MSG_RE.sub("", chunk)
            val_m = re.search(
                r'<span\b[^>]*\bclass="[^"]*\bdetail-value\b[^"]*"[^>]*>(.*?)</span>',
                cleaned_chunk,
                _FLAGS,
            )
            status = _or_none(_strip(val_m.group(1) if val_m else cleaned_chunk))
        elif label == "phase":
            val_m = re.search(
                r'<span\b[^>]*\bclass="[^"]*\bdetail-value\b[^"]*"[^>]*>(.*?)</span>',
                chunk,
                _FLAGS,
            )
            phase = _or_none(_strip(val_m.group(1) if val_m else chunk))
        elif label == "consolidated into":
            a_m = re.search(r'<a\b[^>]*\bhref="/case/detail/[^"]*"[^>]*>(.*?)</a>', chunk, _FLAGS)
            consolidated_into = _or_none(_strip(a_m.group(1))) if a_m else _or_none(_strip(chunk))
        elif label == "consolidated cases":
            links = [
                _strip(m.group(1))
                for m in re.finditer(r'<a\b[^>]*\bhref="/case/detail/[^"]*"[^>]*>(.*?)</a>', chunk, _FLAGS)
            ]
            consolidated_dockets = _dedupe_preserve(links)

    return status, phase, consolidated_into, consolidated_dockets


def parse_case_detail_page(
    page: str,
    *,
    docket_number: str,
    page_url: str,
) -> ParsedCrbCasePage:
    """Parse an eCRB ``/case/detail/<docket>`` page into proceeding metadata and filing rows."""
    if not page or not page.strip():
        raise CrbParseError(f"empty case detail page: {page_url}")

    has_details = bool(re.search(r'class="[^"]*\bsection-details\b', page, re.IGNORECASE))
    has_docs_container = bool(re.search(r'id="documents-content"', page, re.IGNORECASE))
    if not has_details and not has_docs_container:
        raise CrbParseError(f"case detail page missing eCRB structure: {page_url}")

    details = _parse_section_details(page)
    parsed_docket = details.get("docket number") or docket_number
    caption = details.get("caption")
    short_name = details.get("short name")
    status, phase, consolidated_into, consolidated_dockets = _parse_section_misc(page)

    docket_id_m = re.search(r"\bdocketId=(\d+)\b", page)
    docket_id = docket_id_m.group(1) if docket_id_m else None

    table_m = re.search(r'<table\b[^>]*\bid="document-table"[^>]*>(.*?)</table>', page, _FLAGS)
    if not table_m:
        if "no documents to show" in page.lower() or has_docs_container:
            return ParsedCrbCasePage(
                docket_number=parsed_docket,
                docket_id=docket_id,
                caption=caption,
                short_name=short_name,
                status=status,
                phase=phase,
                consolidated_into=consolidated_into,
                consolidated_dockets=consolidated_dockets,
                filings=[],
                has_next_page=False,
                next_offset=None,
            )
        raise CrbParseError(f"case detail page missing document-table: {page_url}")

    table_html = table_m.group(1)
    tbody_m = re.search(r"<tbody[^>]*>(.*?)</tbody>", table_html, _FLAGS)
    body_html = tbody_m.group(1) if tbody_m else table_html

    filings: list[dict[str, Any]] = []
    seen_doc_ids: set[str] = set()

    for tr_m in re.finditer(r"<tr\b[^>]*>(.*?)</tr>", body_html, _FLAGS):
        tds = [m.group(1) for m in re.finditer(r"<td\b[^>]*>(.*?)</td>", tr_m.group(1), _FLAGS)]
        if len(tds) < 5:
            continue

        doc_id = _or_none(_strip(tds[0]))
        if not doc_id or doc_id in seen_doc_ids:
            continue
        seen_doc_ids.add(doc_id)

        title_cell = tds[1]
        document_url: str | None = None
        for a_m in re.finditer(r"<a\b([^>]*)>", title_cell, _FLAGS):
            href = _extract_attr(a_m.group(1), "href")
            abs_u = _abs_url(href, base=page_url)
            if abs_u:
                document_url = abs_u
                break

        cleaned_title = _or_none(_strip(_VISUALLY_HIDDEN_RE.sub("", title_cell)))
        is_restricted = document_url is None and any(
            marker in title_cell.lower() for marker in ("restricted", "feather-lock", "not-allowed")
        )
        doc_format = infer_document_format(url=document_url) if document_url else None
        extraction_status = "restricted" if is_restricted else None

        filing_type = _or_none(_strip(tds[2]))
        party = _or_none(_strip(tds[3]))
        filing_date, filing_timestamp = parse_crb_datetime(_strip(tds[4]))

        filings.append(
            {
                "kind": "filing",
                "doc_id": doc_id,
                "docket_number": parsed_docket,
                "title": cleaned_title,
                "filing_type": filing_type,
                "party": party,
                "filing_date": filing_date,
                "filing_timestamp": filing_timestamp,
                "document_url": document_url,
                "document_format": doc_format,
                "text_content": None,
                "text_extraction_status": extraction_status,
            }
        )

    has_next_page = False
    next_offset: int | None = None
    tfoot_m = re.search(r"<tfoot[^>]*>(.*?)</tfoot>", table_html, _FLAGS)
    if tfoot_m:
        tfoot_html = tfoot_m.group(1)
        for a_m in re.finditer(r"<a\b([^>]*)>", tfoot_html, _FLAGS):
            attrs = a_m.group(1)
            cls = _extract_attr(attrs, "class") or ""
            if "nextlink" in cls.lower():
                has_next_page = True
                href = _extract_attr(attrs, "href") or ""
                off_m = re.search(r"(?:^|[?&])offset=(\d+)\b", href)
                if off_m:
                    next_offset = int(off_m.group(1))
                break

    return ParsedCrbCasePage(
        docket_number=parsed_docket,
        docket_id=docket_id,
        caption=caption,
        short_name=short_name,
        status=status,
        phase=phase,
        consolidated_into=consolidated_into,
        consolidated_dockets=consolidated_dockets,
        filings=filings,
        has_next_page=has_next_page,
        next_offset=next_offset,
    )


# --------------------------------------------------------------------------- #
# HTTP client
# --------------------------------------------------------------------------- #


class CrbProceedingsClient:
    """Polite, rate-limited HTTP client for ``app.crb.gov``."""

    def __init__(
        self,
        *,
        user_agent: str = DEFAULT_USER_AGENT,
        delay: float = DEFAULT_REQUEST_DELAY_S,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = httpx.Client(
            headers={"User-Agent": user_agent, "Accept-Encoding": "gzip, deflate"},
            timeout=_TIMEOUT,
            follow_redirects=True,
            transport=transport,
        )
        self._delay = delay
        self._sleep = sleep
        self._clock = clock
        self._last = 0.0
        self.requests = 0

    def close(self) -> None:
        self._client.close()

    def _wait(self) -> None:
        if self._last and self._delay > 0:
            gap = self._delay - (self._clock() - self._last)
            if gap > 0:
                self._sleep(gap)
        self._last = self._clock()

    def _fetch(
        self,
        url_or_path: str,
        *,
        max_bytes: int | None = None,
        allow_forbidden: bool = False,
    ) -> tuple[bytes | None, str | None, str | None, str | None, str | None]:
        """Return ``(bytes_or_none, final_url, content_type, content_disposition, nonfatal_reason)``."""
        url = url_or_path if url_or_path.startswith(("http://", "https://")) else urljoin(BASE_URL, url_or_path)
        last: Exception | None = None
        for attempt in range(1, _MAX_RETRIES + 1):
            self._wait()
            self.requests += 1
            try:
                if max_bytes is None:
                    resp = self._client.get(url)
                    ct = resp.headers.get("content-type")
                    cd = resp.headers.get("content-disposition")
                    if resp.status_code in (404, 410):
                        return None, str(resp.url), ct, cd, "not_found"
                    if allow_forbidden and resp.status_code == 403:
                        return None, str(resp.url), ct, cd, "restricted"
                    if resp.status_code == 429 or resp.status_code >= 500:
                        raise httpx.HTTPStatusError("retryable", request=resp.request, response=resp)
                    resp.raise_for_status()
                    return resp.content, str(resp.url), ct, cd, None

                with self._client.stream("GET", url) as resp:
                    ct = resp.headers.get("content-type")
                    cd = resp.headers.get("content-disposition")
                    if resp.status_code in (404, 410):
                        return None, str(resp.url), ct, cd, "not_found"
                    if allow_forbidden and resp.status_code == 403:
                        return None, str(resp.url), ct, cd, "restricted"
                    if resp.status_code == 429 or resp.status_code >= 500:
                        raise httpx.HTTPStatusError("retryable", request=resp.request, response=resp)
                    resp.raise_for_status()
                    cl = resp.headers.get("content-length")
                    if cl and cl.isdigit() and int(cl) > max_bytes:
                        return None, str(resp.url), ct, cd, "too_large"
                    chunks: list[bytes] = []
                    total = 0
                    for chunk in resp.iter_bytes():
                        total += len(chunk)
                        if total > max_bytes:
                            return None, str(resp.url), ct, cd, "too_large"
                        chunks.append(chunk)
                    return b"".join(chunks), str(resp.url), ct, cd, None
            except httpx.HTTPStatusError as exc:
                code = exc.response.status_code
                if code < 500 and code != 429:
                    raise CrbUnavailable(f"{url}: HTTP {code}") from exc
                last = exc
            except httpx.HTTPError as exc:
                last = exc
            if attempt < _MAX_RETRIES:
                backoff = min(2**attempt * 5, 120)
                logger.warning(
                    "CRB: {} failed ({}), attempt {}/{}, retrying in {}s",
                    url,
                    last,
                    attempt,
                    _MAX_RETRIES,
                    backoff,
                )
                self._sleep(backoff)
        raise CrbUnavailable(f"{url}: giving up after {_MAX_RETRIES} attempts: {last}") from last

    def get_page(self, url_or_path: str) -> tuple[str | None, str]:
        """Fetch an HTML page; returns ``(html_or_none, final_url)``."""
        data, final_url, _, _, _ = self._fetch(url_or_path)
        resolved = final_url or (
            url_or_path if url_or_path.startswith(("http://", "https://")) else urljoin(BASE_URL, url_or_path)
        )
        if data is None:
            return None, resolved
        return data.decode("utf-8", errors="replace"), resolved

    def get_document(
        self, url: str, *, max_bytes: int = MAX_DOCUMENT_BYTES
    ) -> tuple[bytes | None, str | None, str | None, str | None]:
        """Fetch a filing document; returns ``(bytes_or_none, content_type, content_disposition, reason)``."""
        data, _final_url, content_type, content_disposition, reason = self._fetch(
            url,
            max_bytes=max_bytes,
            allow_forbidden=True,
        )
        return data, content_type, content_disposition, reason


# --------------------------------------------------------------------------- #
# Known state & resumable Reader
# --------------------------------------------------------------------------- #


class StoredProceeding(NamedTuple):
    """Subset of a stored ``crb_proceedings`` row used for incremental decisions."""

    docket_id: str | None
    status: str | None
    phase: str | None
    consolidated_into: str | None
    case_url: str | None


class PendingCrbFiling(NamedTuple):
    """A stored ``crb_filings`` row whose document text has not yet been extracted."""

    doc_id: str
    docket_number: str
    title: str | None
    filing_type: str | None
    party: str | None
    filing_date: str | None
    filing_timestamp: str | None
    document_url: str
    document_format: str | None


@dataclass
class CrbKnownState:
    """What the prior ``crb_proceedings`` and ``crb_filings`` tables hold."""

    proceedings: dict[str, StoredProceeding] = field(default_factory=dict)
    filing_ids: set[str] = field(default_factory=set)
    pending_filings: list[PendingCrbFiling] = field(default_factory=list)


PdfExtractor = Callable[[bytes], tuple[str | None, str]]


class CrbProceedingsReader(Reader):
    """Resumable, time-bounded crawler for CRB proceedings and filings on ``app.crb.gov``.

    Three phases run within the time budget:

    1. **Index discovery:** fetches ``/search/cases`` (active) and
       ``/search/archive`` (archived) to discover all proceedings and their
       canonical ``case_url``s.
    2. **Case detail pagination:** crawls ``/case/detail/<slug>?max=150&offset=<N>``
       pages. Incomplete cases backfill ascending by ``doc_id`` (``sort=id&order=asc``)
       tracking ``next_offset`` and ``complete`` per docket; already-complete
       active cases refresh newest-first (``sort=submittedDate&order=desc``)
       until an entire page is already known; completed archived cases are skipped.
    3. **Document text extraction:** spends remaining budget downloading and
       extracting PDF/HTML text for filings, prioritizing comments, determinations,
       rulemakings, and orders (newest first).
    """

    def __init__(
        self,
        *,
        client: CrbProceedingsClient | None = None,
        known: CrbKnownState | None = None,
        state: dict[str, Any] | None = None,
        deadline: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        page_size: int = DEFAULT_PAGE_SIZE,
        pdf_extractor: PdfExtractor | None = None,
        max_case_pages: int | None = None,
        max_document_fetches: int | None = None,
    ) -> None:
        self._owns_client = client is None
        self.client = client or CrbProceedingsClient()
        self.known = known or CrbKnownState()
        prior = state or {}
        self.case_cursors: dict[str, dict[str, Any]] = {
            str(k): {
                "next_offset": int(v.get("next_offset") or 0),
                "complete": bool(v.get("complete")),
            }
            for k, v in (prior.get("cases") or {}).items()
            if isinstance(v, dict)
        }
        self.deadline = deadline
        self._clock = clock
        self.page_size = page_size
        self._pdf_extractor = pdf_extractor
        self._max_case_pages = max_case_pages
        self._max_document_fetches = max_document_fetches

        self.error: CrbUnavailable | None = None
        self.parse_failures: list[str] = []
        self.pages = 0
        self.case_pages_fetched = 0
        self.documents_fetched = 0

        self._session_proceedings: dict[str, dict[str, Any]] = {}
        self._seen_filing_ids: set[str] = set(self.known.filing_ids)
        self._new_pending_filings: list[PendingCrbFiling] = []

    def export_state(self) -> dict[str, Any]:
        return {
            "cases": {
                k: {
                    "next_offset": int(v["next_offset"]),
                    "complete": bool(v["complete"]),
                }
                for k, v in sorted(self.case_cursors.items())
            }
        }

    def _time_left(self) -> bool:
        return self.deadline is None or self._clock() < self.deadline

    def _fetch_and_parse(
        self,
        label: str,
        url_or_path: str,
        parse: Callable[[str, str], _T],
    ) -> _T | None:
        html_doc, final_url = self.client.get_page(url_or_path)
        if html_doc is None:
            return None
        self.pages += 1
        try:
            return parse(html_doc, final_url)
        except CrbParseError as exc:
            logger.warning("CRB: could not parse {}: {}", label, exc)
            self.parse_failures.append(label)
            return None

    def _crawl_case_indexes(self) -> Iterator[dict[str, Any]]:
        for label, path, archived in (
            ("active cases index", ACTIVE_CASES_PATH, False),
            ("archived cases index", ARCHIVE_CASES_PATH, True),
        ):
            if not self._time_left():
                return
            rows = self._fetch_and_parse(
                label,
                path,
                lambda doc, url, arch=archived: parse_cases_index(doc, archived=arch, page_url=url),
            )
            if not rows:
                continue
            for proc in rows:
                dn = proc["docket_number"]
                if dn in self._session_proceedings:
                    continue
                prior_proc = self.known.proceedings.get(dn)
                if prior_proc is not None:
                    proc["docket_id"] = prior_proc.docket_id
                    proc["phase"] = prior_proc.phase
                    proc["consolidated_into"] = prior_proc.consolidated_into
                    if not archived and prior_proc.status and prior_proc.status != "Archived":
                        proc["status"] = prior_proc.status
                self._session_proceedings[dn] = proc
                yield proc

    def _ordered_case_targets(self) -> list[dict[str, Any]]:
        """Order proceedings for Phase 2: active newest-first, then incomplete archived newest-first."""
        active_incomplete: list[dict[str, Any]] = []
        active_complete: list[dict[str, Any]] = []
        archived_incomplete: list[dict[str, Any]] = []

        for dn, proc in self._session_proceedings.items():
            if not proc.get("case_url"):
                continue
            cursor = self.case_cursors.get(dn) or {}
            complete = bool(cursor.get("complete"))
            archived = bool(proc.get("_archived"))
            if not archived:
                if not complete:
                    active_incomplete.append(proc)
                else:
                    active_complete.append(proc)
            elif not complete:
                archived_incomplete.append(proc)

        def _sort_key(proc: dict[str, Any]) -> tuple[int, int, str]:
            dn = proc["docket_number"]
            cursor = self.case_cursors.get(dn) or {}
            # Resume partially paginated cases (next_offset > 0) ahead of unstarted cases.
            in_progress = 1 if int(cursor.get("next_offset") or 0) > 0 else 0
            return (in_progress, _docket_sort_year(dn), dn)

        active_incomplete.sort(key=_sort_key, reverse=True)
        active_complete.sort(key=lambda p: (_docket_sort_year(p["docket_number"]), p["docket_number"]), reverse=True)
        archived_incomplete.sort(key=_sort_key, reverse=True)
        return active_incomplete + active_complete + archived_incomplete

    def _crawl_case_details(self) -> Iterator[dict[str, Any]]:
        for proc in self._ordered_case_targets():
            if not self._time_left():
                return
            if self._max_case_pages is not None and self.case_pages_fetched >= self._max_case_pages:
                return

            dn = proc["docket_number"]
            case_url = str(proc["case_url"])
            cursor = self.case_cursors.get(dn) or {"next_offset": 0, "complete": False}
            is_complete = bool(cursor.get("complete"))
            offset = 0 if is_complete else int(cursor.get("next_offset") or 0)
            sort_field, sort_order = ("submittedDate", "desc") if is_complete else ("id", "asc")
            emitted_meta = False

            while self._time_left():
                if self._max_case_pages is not None and self.case_pages_fetched >= self._max_case_pages:
                    return

                page_url = _case_page_url(
                    case_url,
                    max_rows=self.page_size,
                    offset=offset,
                    sort=sort_field,
                    order=sort_order,
                )
                parsed = self._fetch_and_parse(
                    f"case {dn} offset={offset}",
                    page_url,
                    lambda doc, url, d=dn: parse_case_detail_page(doc, docket_number=d, page_url=url),
                )
                self.case_pages_fetched += 1
                if parsed is None:
                    break

                if not emitted_meta:
                    emitted_meta = True
                    caption_val = parsed.caption or proc.get("caption")
                    short_name_val = parsed.short_name or proc.get("short_name")
                    updated_proc: dict[str, Any] = {
                        **proc,
                        "docket_id": parsed.docket_id or proc.get("docket_id"),
                        "caption": caption_val,
                        "short_name": short_name_val,
                        "status": parsed.status or proc.get("status"),
                        "phase": parsed.phase if parsed.phase is not None else proc.get("phase"),
                        "consolidated_into": (
                            parsed.consolidated_into
                            if parsed.consolidated_into is not None
                            else proc.get("consolidated_into")
                        ),
                        "consolidated_dockets": _dedupe_preserve(
                            list(proc.get("consolidated_dockets") or []) + list(parsed.consolidated_dockets)
                        ),
                        "proceeding_type": infer_proceeding_type(
                            dn,
                            caption_val if isinstance(caption_val, str) else None,
                            short_name_val if isinstance(short_name_val, str) else None,
                        ),
                    }
                    self._session_proceedings[dn] = updated_proc
                    yield updated_proc

                new_in_page = 0
                for filing in parsed.filings:
                    # Anchor docket_number to the indexed docket key to prevent subtle whitespace drift.
                    filing["docket_number"] = dn
                    doc_id = filing["doc_id"]
                    is_new = doc_id not in self._seen_filing_ids
                    if is_new:
                        new_in_page += 1
                        self._seen_filing_ids.add(doc_id)
                        if filing.get("document_url") and filing.get("text_extraction_status") is None:
                            self._new_pending_filings.append(self._to_pending(filing))
                    yield filing

                next_off = (
                    parsed.next_offset
                    if parsed.next_offset is not None
                    else (offset + self.page_size if parsed.has_next_page else None)
                )

                if not is_complete:
                    if parsed.has_next_page and next_off is not None and next_off > offset:
                        self.case_cursors[dn] = {"next_offset": next_off, "complete": False}
                        offset = next_off
                    else:
                        self.case_cursors[dn] = {"next_offset": 0, "complete": True}
                        break
                else:
                    # Active refresh: keep paging newest-first only if this page had unseen doc_ids.
                    if parsed.has_next_page and new_in_page > 0 and next_off is not None and next_off > offset:
                        offset = next_off
                    else:
                        break

    @staticmethod
    def _to_pending(filing: dict[str, Any]) -> PendingCrbFiling:
        return PendingCrbFiling(
            doc_id=filing["doc_id"],
            docket_number=filing["docket_number"],
            title=filing.get("title"),
            filing_type=filing.get("filing_type"),
            party=filing.get("party"),
            filing_date=filing.get("filing_date"),
            filing_timestamp=filing.get("filing_timestamp"),
            document_url=filing["document_url"],
            document_format=filing.get("document_format"),
        )

    def _crawl_filing_documents(self) -> Iterator[dict[str, Any]]:
        by_id: dict[str, PendingCrbFiling] = {}
        for doc in self.known.pending_filings:
            by_id[doc.doc_id] = doc
        for doc in self._new_pending_filings:
            by_id[doc.doc_id] = doc

        def _doc_numeric(doc_id: str) -> int:
            return int(doc_id) if doc_id.isdigit() else 0

        # Newest filings first within each priority tier (Comments -> Determinations/Rules -> Orders -> Other).
        queue = sorted(
            by_id.values(),
            key=lambda d: (d.filing_date or "", _doc_numeric(d.doc_id), d.doc_id),
            reverse=True,
        )
        queue.sort(key=lambda d: filing_extraction_priority(d.filing_type))

        for doc in queue:
            if not self._time_left():
                return
            if self._max_document_fetches is not None and self.documents_fetched >= self._max_document_fetches:
                return

            fmt = (doc.document_format or "").lower() or None
            known_unsupported = fmt is not None and fmt not in TEXT_FORMATS and fmt not in PDF_FORMATS
            if known_unsupported or (fmt in PDF_FORMATS and self._pdf_extractor is None):
                text, status, resolved_fmt = None, "unsupported", fmt
            else:
                data, content_type, content_disposition, reason = self.client.get_document(doc.document_url)
                self.documents_fetched += 1
                resolved_fmt = (
                    infer_document_format(
                        url=doc.document_url,
                        content_type=content_type,
                        content_disposition=content_disposition,
                        magic=data[:8] if data else None,
                    )
                    or fmt
                )
                if data is None:
                    text, status = None, reason or "error"
                elif resolved_fmt in TEXT_FORMATS:
                    text, status = extract_html_or_txt_filing(data, resolved_fmt)
                elif resolved_fmt in PDF_FORMATS and self._pdf_extractor is not None:
                    text, status = self._pdf_extractor(data)
                else:
                    text, status = None, "unsupported"

            yield {
                "kind": "filing",
                "doc_id": doc.doc_id,
                "docket_number": doc.docket_number,
                "title": doc.title,
                "filing_type": doc.filing_type,
                "party": doc.party,
                "filing_date": doc.filing_date,
                "filing_timestamp": doc.filing_timestamp,
                "document_url": doc.document_url,
                "document_format": resolved_fmt,
                "text_content": text,
                "text_extraction_status": status,
            }

    def iter_records(self) -> Iterator[dict[str, Any]]:
        try:
            yield from self._crawl_case_indexes()
            yield from self._crawl_case_details()
            yield from self._crawl_filing_documents()
        except CrbUnavailable as exc:
            logger.error("CRB: crawl stopped early: {}", exc)
            self.error = exc
        finally:
            if self._owns_client:
                self.client.close()
        completed = sum(1 for v in self.case_cursors.values() if v.get("complete"))
        logger.info(
            "CRB: {} pages ({} case detail pages), {} docs extracted ({} requests), "
            "{} proceedings indexed ({} complete), {} parse failures",
            self.pages,
            self.case_pages_fetched,
            self.documents_fetched,
            self.client.requests,
            len(self._session_proceedings),
            completed,
            len(self.parse_failures),
        )
