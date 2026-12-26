"""FDIC Federal Register publications and public-comment reader (fdic.gov).

The Federal Deposit Insurance Corporation does not participate in
regulations.gov; its Federal Register notices, proposed/final rules, ex-parte
meeting memoranda, form-letter tallies, and public comments live on
``www.fdic.gov`` under ``/federal-register-publications`` and annual archive
pages back to 2009 (1997–2008 also exist in legacy per-category pages; this
reader targets ``MIN_ARCHIVE_YEAR = 2009`` forward).

Operational constraints honored here:

* **robots.txt Crawl-delay: 1.** ``https://www.fdic.gov/robots.txt`` permits
  crawling ``/federal-register-publications`` and
  ``/resources/regulations/federal-register-publications/`` with a 1-second
  crawl delay; :data:`CRAWL_DELAY_S` defaults to ``1.05`` s.
* **No HTML parser dependency.** Uses stdlib :mod:`html.parser` and :mod:`re`.
* **Extensionless PDFs.** Modern Drupal media aliases truncate at 100 chars and
  sometimes use ``/media/<id>`` URLs without a ``.pdf`` extension, so document
  format is resolved from URL extension, ``<a type="pdf">``, HTTP
  ``Content-Type``, and ``%PDF-`` magic bytes.
"""

from __future__ import annotations

import hashlib
import html
import re
import time
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from html.parser import HTMLParser
from typing import Any, NamedTuple, TypeVar
from urllib.parse import urljoin, urlparse

import httpx
from loguru import logger

from spicy_regs.sources.base import Reader

BASE_URL = "https://www.fdic.gov"
CURRENT_INDEX_PATH = "/federal-register-publications"
ARCHIVE_INDEX_PATH = "/federal-register-publications/publication-archive"

#: Earliest archive year ingested (annual unified pages begin in 2009).
MIN_ARCHIVE_YEAR = 2009

#: Respects fdic.gov/robots.txt ``Crawl-delay: 1``.
CRAWL_DELAY_S = 1.05

#: Refresh comment pages for publications from the last year (or with open comment windows).
ACTIVE_REFRESH_DAYS = 365

#: Cap individual comment document fetches to avoid OOM on giant attachments.
MAX_COMMENT_BYTES = 15 * 1024 * 1024

#: Bump whenever ``parse_comments_page`` fixes materially change historical comment output.
COMMENT_PARSER_VERSION = 2

#: Safety cap on pagination subpages followed for a single parent comment page.
MAX_SUBPAGES_PER_COMMENT_PAGE = 50

USER_AGENT = "spicy-regs/1.0 (+https://github.com/civictechdc/spicy-regs)"

TEXT_FORMATS = frozenset({"htm", "html", "txt"})
PDF_FORMATS = frozenset({"pdf"})

_TIMEOUT = httpx.Timeout(60.0, connect=20.0)
_MAX_RETRIES = 4
_FLAGS = re.IGNORECASE | re.DOTALL

_T = TypeVar("_T")


class FdicUnavailable(RuntimeError):
    """fdic.gov could not be reached after retries."""


class FdicParseError(ValueError):
    """A non-empty fdic.gov page did not match expected publication/comment markup."""


# --------------------------------------------------------------------------- #
# Text, date, and identifier helpers
# --------------------------------------------------------------------------- #

_INLINE_TAG_RE = re.compile(r"</?(?:a|span|strong|b|em|i|u|small|sup|sub|font)\b[^>]*>", re.IGNORECASE)
_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")
_SCRIPT_STYLE_RE = re.compile(r"(?is)<(script|style)\b.*?</\1>")
_BLANK_LINES_RE = re.compile(r"\n\s*\n+")
_ISO_DATE_RE = re.compile(r"(?<!\d)(\d{4}-\d{2}-\d{2})(?!\d)")
_SLASH_DATE_RE = re.compile(r"(?<!\d)(\d{1,2})/(\d{1,2})/(\d{2,4})(?!\d)")
_MONTH_DATE_RE = re.compile(
    r"\b(Jan(?:uary)?\.?|Feb(?:ruary)?\.?|Mar(?:ch)?\.?|Apr(?:il)?\.?|May|"
    r"June?\.?|July?\.?|Aug(?:ust)?\.?|Sept?(?:ember)?\.?|Oct(?:ober)?\.?|"
    r"Nov(?:ember)?\.?|Dec(?:ember)?\.?)\s+(\d{1,2})(?:st|nd|rd|th)?,\s*(\d{4})\b",
    re.IGNORECASE,
)
_MONTHS = {
    "jan": 1,
    "january": 1,
    "feb": 2,
    "february": 2,
    "mar": 3,
    "march": 3,
    "apr": 4,
    "april": 4,
    "may": 5,
    "jun": 6,
    "june": 6,
    "jul": 7,
    "july": 7,
    "aug": 8,
    "august": 8,
    "sep": 9,
    "sept": 9,
    "september": 9,
    "oct": 10,
    "october": 10,
    "nov": 11,
    "november": 11,
    "dec": 12,
    "december": 12,
}

# Match FDIC RINs like 3064-AG35, 3064–ZA56 (en/em dash), 3064-AC99 (and occasional typos like 3062-AD40).
_RIN_RE = re.compile(r"\b(\d{4})\s*[-–—‐‑]\s*([A-Z]{2}\d{2})\b", re.IGNORECASE)
# Match OMB control numbers (e.g. 3064-0225, 7100-0032), avoiding 4-digit years followed by 4-digit numbers.
_OMB_CONTEXT_RE = re.compile(
    r"(?:OMB(?:\s+Control)?\s+Numbers?|Control\s+Numbers?|\b3064\s*[-–—]\s*\d{4})\s*:?\s*([^\n<;.]*)",
    re.IGNORECASE,
)
_OMB_NUM_RE = re.compile(r"\b(\d{4})\s*[-–—‐‑]\s*(\d{4})\b")
_FR_PKG_DOC_RE = re.compile(
    r"/pkg/FR-\d{4}-\d{2}-\d{2}/(?:pdf|html|xml)/([A-Za-z0-9-]+)\.(?:pdf|htm|html|xml)",
    re.IGNORECASE,
)
_CFR_LINE_RE = re.compile(r"\b(\d+)\s+CFR\s+(?:Parts?|Section|Chapter)?\s*([0-9IVX.,\s]+(?:and\s+[0-9]+)?)", re.I)
_ARCHIVE_YEAR_HREF_RE = re.compile(
    r"/federal-register-publications/(20\d{2})-fdic-federal-register-publications-and-public-comments/?$",
    re.IGNORECASE,
)
_LEAD_NUM_RE = re.compile(r"^\s*(\d{1,5})\s*\.\s*")
_TRAIL_PDF_RE = re.compile(r"(?:\s*[-–—]\s*PDF|\s*\(\s*PDF\s*\))\s*$", re.IGNORECASE)
_FORM_OTHER_COUNT_RE = re.compile(
    r"\b(\d[\d,]*)\s+(?:other|additional)\s+(?:commenters?|form\s+letters?|standard\s+letters?|comments?|letters?)\b",
    re.IGNORECASE,
)
_PAREN_EXPLICIT_COUNT_RE = re.compile(
    r"\(\s*(?:total\s+received\s*:?\s*|approximately\s+|approx\.?\s+)?"
    r"(\d[\d,]*)\s+"
    r"(?:(?:similar|identical|substantially\s+identical|form|standard|comment)\s+)?"
    r"(?:comments?|letters?|commenters?|received)\b[^)]*\)",
    re.IGNORECASE,
)
_FORM_COMMENTS_COUNT_RE = re.compile(
    r"[-–—]\s*(\d[\d,]*)\s+(?:comments?|letters?|received)\b",
    re.IGNORECASE,
)
_FORM_FROM_COUNT_RE = re.compile(
    r"\b(?:from|with)\s+(?:approximately\s+|approx\.?\s+|over\s+|more\s+than\s+|nearly\s+)?(\d[\d,]*)\b(?=\s+[A-Za-z])",
    re.IGNORECASE,
)
_FORM_TRAILING_PAREN_COUNT_RE = re.compile(r"\(\s*(\d[\d,]*)\s*\)\s*$")
_COMMENT_LETTERS_COUNT_RE = re.compile(
    r"(?:"
    r"\b(\d[\d,]*)\s+(?:identical\s+|similar\s+|form\s+|standard\s+)?comment\s+letters?\b"
    r"|\bcomment\s+letters?\s+from\s+(?:approximately\s+|approx\.?\s+)?(\d[\d,]*)\b"
    r")",
    re.IGNORECASE,
)
_MEETING_MEMO_ROW_RE = re.compile(
    r"(?:"
    r"^\s*memo\s*\d+\s*\."
    r"|^\s*staff\s+disclosure\b"
    r"|^\s*(?:fdic\s+)?staff\s+(?:met\b|meeting\b|memorand\w*\b|telephone\s+conference\b|conference\s+call\b|call\b|briefing\b)"
    r"|^\s*meeting\s+(?:notice\b|memorand\w*\b|with\b|among\b|between\b)"
    r"|^\s*(?:virtual\s+|summary\s+of\s+)?meeting\s+(?:with|among|between)\b"
    r"|^\s*(?:telephone\s+)?conference\s+call\s+with\b"
    r"|^\s*memorandum\s+memorializing\b"
    r"|\bex[\s-]parte\b"
    r"|\bmeeting\s+memorandum\b"
    r"|\bstaff\s+disclosure\s*:"
    r"|\bfdic\s+staff\s+(?:met\s+with|memorandum)\b"
    r"|\bmeeting\s+with\s+(?:fdic|agency)\s+(?:staff|acting\s+chairman|chairman)\b"
    r")",
    re.IGNORECASE,
)
_PAGINATION_LABEL_RE = re.compile(r"^(?:page\s*\d+|next\s+page|prev(?:ious)?\s+page)$", re.IGNORECASE)
_COUNT_ONLY_LINK_RE = re.compile(
    r"^\(\s*(?:total\s+received\s*:?\s*|approximately\s+|approx\.?\s+)?"
    r"\d[\d,]*\s*(?:(?:similar|identical|form|standard|comment)\s+)?"
    r"(?:comments?|letters?|commenters?|received)?\s*\)$",
    re.IGNORECASE,
)
_BREADCRUMB_TEXT_RE = re.compile(r"\bhome\s*>", re.IGNORECASE)
_NAV_PATHS = frozenset(
    {
        "/",
        "/regulations",
        "/regulations/",
        "/regulations/laws",
        "/regulations/laws/",
        "/federal-register-publications",
        "/federal-register-publications/",
        "/resources/regulations/federal-register-publications",
        "/resources/regulations/federal-register-publications/",
    }
)
_HTML_TITLE_404_RE = re.compile(
    r"<title\b[^>]*>[^<]*(?:page\s+not\s+found|file\s+not\s+found|404\b)[^<]*</title>",
    re.IGNORECASE,
)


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


class _TextExtractor(HTMLParser):
    """Plain text from an HTML fragment, keeping line/paragraph boundaries."""

    _BLOCK = frozenset("p div br li tr h1 h2 h3 h4 h5 h6 blockquote pre hr table ul ol".split())
    _SKIP = frozenset({"script", "style", "head", "title", "noscript"})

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


def parse_fdic_date(value: str | None) -> str | None:
    """Parse ISO, ``MM/DD/YY``, ``MM/DD/YYYY``, or ``Month DD, YYYY`` dates to ``YYYY-MM-DD``."""
    if not value:
        return None
    m = _ISO_DATE_RE.search(value)
    if m:
        return m.group(1)
    m = _MONTH_DATE_RE.search(value)
    if m:
        month = _MONTHS.get(m.group(1).rstrip(".").lower())
        if month is not None:
            try:
                return date(int(m.group(3)), month, int(m.group(2))).isoformat()
            except ValueError:
                return None
    m = _SLASH_DATE_RE.search(value)
    if m:
        month_i, day_i, year_i = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if year_i < 100:
            year_i += 1900 if year_i >= 90 else 2000
        try:
            return date(year_i, month_i, day_i).isoformat()
        except ValueError:
            return None
    return None


def _abs_url(href: str | None, *, base: str = BASE_URL) -> str | None:
    if not href:
        return None
    cleaned = html.unescape(href.strip())
    if not cleaned or cleaned.lower().startswith(("mailto:", "javascript:", "#")):
        return None
    return urljoin(base, cleaned)


def _is_valid_fetch_url(url: str) -> bool:
    """Return True if ``url`` has an HTTP(S) scheme and a DNS-resolvable hostname.

    Legacy FDIC Drupal comment pages occasionally contain editor typos where a
    commenter name or relative media path was entered as a full URL (e.g.
    ``https://media/195646`` or ``https://Montgomery MSA, Alabama...``), which
    otherwise raise ``UnicodeError: label too long`` in ``socket.getaddrinfo``.
    """
    try:
        parsed = urlparse(url)
    except ValueError:
        return False
    if parsed.scheme not in {"http", "https"}:
        return False
    host = parsed.hostname
    if not host or "." not in host or any(ch.isspace() for ch in host):
        return False
    try:
        encoded = host.encode("idna").decode("ascii")
    except UnicodeError:
        return False
    labels = encoded.rstrip(".").split(".")
    return all(1 <= len(lbl) <= 63 for lbl in labels)


def _extract_attr(tag_open: str, name: str) -> str | None:
    m = re.search(rf'\b{name}\s*=\s*"([^"]*)"', tag_open, re.IGNORECASE)
    if m:
        return html.unescape(m.group(1))
    m = re.search(rf"\b{name}\s*=\s*'([^']*)'", tag_open, re.IGNORECASE)
    if m:
        return html.unescape(m.group(1))
    return None


def extract_fr_doc_number(url: str | None) -> str | None:
    """Extract Federal Register document number from a ``govinfo.gov`` or ``gpo.gov`` PDF URL."""
    if not url:
        return None
    m = _FR_PKG_DOC_RE.search(url)
    return m.group(1).upper() if m else None


def extract_rins(text: str) -> list[str]:
    return _dedupe_preserve([f"{p}-{s.upper()}" for p, s in _RIN_RE.findall(text)])


def extract_omb_numbers(text: str) -> list[str]:
    nums: list[str] = []
    # Match explicit 4-digit-4-digit numbers appearing with OMB or FDIC prefix 3064/7100/1557.
    for m in _OMB_NUM_RE.finditer(text):
        prefix, suffix = m.group(1), m.group(2)
        if prefix in {"3064", "7100", "1557", "1550", "3133"}:
            nums.append(f"{prefix}-{suffix}")
    # Also handle abbreviated lists like "OMB 3064-0149; -0198" or "(3064–0072, –0093, –0095)".
    for ctx_m in re.finditer(r"3064\s*[-–—]\s*\d{4}(?:\s*[,;&and]+\s*[-–—]\s*\d{4})+", text, re.IGNORECASE):
        for tail in re.findall(r"[-–—]\s*(\d{4})", ctx_m.group(0)):
            nums.append(f"3064-{tail}")
    return _dedupe_preserve(nums)


def extract_cfr_parts(text: str) -> list[str]:
    parts: list[str] = []
    for title_num, rest in _CFR_LINE_RE.findall(text):
        if "chapter" in text.lower() and re.match(r"^[IVX]+$", rest.strip(), re.I):
            parts.append(f"{title_num} CFR Chapter {rest.strip().upper()}")
            continue
        for pnum in re.findall(r"\b(\d{1,4})\b", rest):
            parts.append(f"{title_num} CFR Part {pnum}")
    return _dedupe_preserve(parts)


def make_comment_page_id(comments_url: str) -> str:
    """Build a canonical identifier for an FDIC comment page URL."""
    path = urlparse(comments_url).path.strip("/").lower()
    for prefix in (
        "federal-register-publications/",
        "resources/regulations/federal-register-publications/",
    ):
        if path.startswith(prefix):
            path = path[len(prefix) :]
            break
    if path.endswith(".html"):
        path = path[:-5]
    elif path.endswith(".htm"):
        path = path[:-4]
    return path or comments_url


def make_publication_id(
    *,
    fr_document_number: str | None,
    fdic_node_id: str | None,
    source_year: int,
    publication_date: str | None,
    fr_pdf_url: str | None,
    title: str | None,
) -> str:
    """Build a deterministic primary key for one FDIC Federal Register publication."""
    if fr_document_number:
        return fr_document_number.strip().upper()
    if fdic_node_id:
        return f"fdic-{fdic_node_id}"
    basename = urlparse(fr_pdf_url).path.rsplit("/", 1)[-1].lower() if fr_pdf_url else ""
    digest = hashlib.sha1(f"{publication_date or ''}|{basename}|{title or ''}".encode()).hexdigest()[:12]
    return f"fdic-{source_year}-{publication_date or 'nodate'}-{digest}"


def make_comment_id(
    comment_page_id: str,
    document_url: str | None,
    *,
    comment_type: str,
    comment_number: int | None,
    commenter_name: str | None,
) -> str:
    """Build a deterministic primary key for one FDIC comment / memo / form-letter row."""
    if document_url:
        path = urlparse(document_url).path.lstrip("/").lower()
        for prefix in (
            "federal-register-publications/",
            "resources/regulations/federal-register-publications/",
            "regulations/laws/federal/",
        ):
            if path.startswith(prefix):
                path = path[len(prefix) :]
                break
        if path:
            return f"{comment_page_id}::{path}"
    digest = hashlib.sha1(f"{comment_type}|{comment_number or ''}|{commenter_name or ''}".encode()).hexdigest()[:16]
    return f"{comment_page_id}::row::{digest}"


def _url_extension(url: str | None) -> str | None:
    if not url:
        return None
    tail = urlparse(url).path.rsplit("/", 1)[-1]
    if "." not in tail:
        return None
    ext = tail.rsplit(".", 1)[-1].strip().lower()
    return ext if ext and len(ext) <= 8 and ext.isalnum() else None


def infer_document_format(
    url: str | None,
    *,
    link_type_attr: str | None = None,
    link_text: str | None = None,
    content_type: str | None = None,
    magic: bytes | None = None,
) -> str | None:
    """Resolve document format across URL extension, ``type="pdf"``, headers, and magic bytes."""
    if magic and b"%PDF-" in magic[:1024]:
        return "pdf"
    ext = _url_extension(url)
    if content_type:
        ct = content_type.split(";", 1)[0].strip().lower()
        if ct == "application/pdf":
            return "pdf"
        if ct in {"text/html", "application/xhtml+xml"}:
            # Never downgrade an explicit .pdf URL to "html" on a 404 or soft-404 error page.
            return ext if ext in PDF_FORMATS else "html"
        if ct == "text/plain":
            return "txt"
    if ext:
        return ext
    if link_type_attr and link_type_attr.strip().lower() == "pdf":
        return "pdf"
    if link_text and _TRAIL_PDF_RE.search(link_text.strip()):
        return "pdf"
    return None


def _is_soft_404_html(data: bytes, content_type: str | None) -> bool:
    """Return True when ``data`` looks like an FDIC HTML 404 / page-not-found error page."""
    ct = (content_type or "").split(";", 1)[0].strip().lower()
    head = data[:4096].decode("utf-8", errors="replace")
    is_html = ct in {"text/html", "application/xhtml+xml"} or bool(
        re.match(r"^\s*(?:<!doctype\s+html|<html\b)", head, re.IGNORECASE)
    )
    return is_html and bool(_HTML_TITLE_404_RE.search(head))


def _classify_document_type(lines: list[str], full_text: str) -> str | None:
    """Infer a concise rulemaking document_type label from FDIC's publication description."""
    lower = full_text.lower()
    checks = (
        ("advance notice of proposed rulemaking", "Advance Notice of Proposed Rulemaking"),
        ("advanced notice of proposed rulemaking", "Advance Notice of Proposed Rulemaking"),
        ("interim final rule", "Interim Final Rule"),
        ("interim rule", "Interim Final Rule"),
        ("notice of proposed rulemaking", "Proposed Rule"),
        ("joint proposed rule", "Proposed Rule"),
        ("proposed rule", "Proposed Rule"),
        ("joint final rule", "Final Rule"),
        ("final rule", "Final Rule"),
        ("request for information", "Request for Information"),
        ("statement of policy", "Statement of Policy"),
        ("final guidance", "Guidance"),
        ("proposed interagency guidance", "Proposed Guidance"),
        ("proposed guidance", "Proposed Guidance"),
        ("interagency guidance", "Guidance"),
        ("correcting amendment", "Correction"),
        ("cfr correction", "Correction"),
        ("sunshine act", "Sunshine Act Notice"),
        ("agency information collection", "Information Collection Notice"),
        ("notice of termination of receivership", "Receivership Notice"),
        ("notice", "Notice"),
    )
    for needle, label in checks:
        if needle in lower:
            return label
    return None


def _extract_labeled_date(text: str, label_pattern: str) -> str | None:
    m = re.search(label_pattern + r"\s*:?\s*([^\n]+)", text, re.IGNORECASE)
    if not m:
        return None
    line = m.group(1).strip()
    return parse_fdic_date(line) or _or_none(line)


# --------------------------------------------------------------------------- #
# Page parsers (pure functions over HTML)
# --------------------------------------------------------------------------- #


def parse_archive_index(page: str, *, min_year: int = MIN_ARCHIVE_YEAR) -> dict[int, str]:
    """Parse ``/federal-register-publications/publication-archive`` into ``{year: url}``."""
    if not page or not page.strip():
        raise FdicParseError("empty publication-archive page")
    years: dict[int, str] = {}
    for m in re.finditer(r'<a\b[^>]*\bhref="([^"]+)"', page, re.IGNORECASE):
        href = html.unescape(m.group(1).strip())
        ym = _ARCHIVE_YEAR_HREF_RE.search(urlparse(href).path)
        if not ym:
            continue
        year = int(ym.group(1))
        if year >= min_year:
            abs_u = _abs_url(href)
            if abs_u:
                years[year] = abs_u
    if not years:
        raise FdicParseError("publication-archive: found no annual archive links")
    return dict(sorted(years.items(), reverse=True))


def _extract_main(page: str) -> str:
    m = re.search(r"<main\b[^>]*>(.*?)</main>", page, _FLAGS)
    return m.group(1) if m else page


def _extract_last_updated(page: str) -> str | None:
    m = re.search(r"Last\s+Updated\s*:\s*([^<\n]+)", page, re.IGNORECASE)
    return parse_fdic_date(m.group(1)) if m else None


def parse_publications_page(
    page: str,
    *,
    source_year: int | None = None,
    page_url: str = BASE_URL + CURRENT_INDEX_PATH,
) -> list[dict[str, Any]]:
    """Parse an FDIC annual Federal Register publications page (2009–2026).

    Handles both the modern 3-column layout (2021–2026: Date | Body | Volume/Page)
    and the 2009–2020 4-column layout (FR Date | Body | Read Publication |
    Submit / Read Comments).
    """
    if not page or not page.strip():
        raise FdicParseError(f"empty publications page: {page_url}")
    main = _extract_main(page)
    table_m = re.search(r"<table\b[^>]*>(.*?)</table>", main, _FLAGS)
    if not table_m:
        raise FdicParseError(f"publications page missing table: {page_url}")

    table_html = table_m.group(1)
    tbody_m = re.search(r"<tbody[^>]*>(.*?)</tbody>", table_html, _FLAGS)
    body_html = tbody_m.group(1) if tbody_m else table_html

    rows: list[dict[str, Any]] = []
    seen_ids: dict[str, int] = {}

    for tr_m in re.finditer(r"<tr\b[^>]*>(.*?)</tr>", body_html, _FLAGS):
        tr = tr_m.group(1)
        tds = [m.group(1) for m in re.finditer(r"<td\b[^>]*>(.*?)</td>", tr, _FLAGS)]
        if len(tds) < 3:
            continue

        date_html = tds[0]
        body_cell = tds[1]
        pub_link_cell = tds[2]
        comments_col_html = tds[3] if len(tds) >= 4 else None

        # Parse publication date (prefer <time datetime>, else first slash date in cell).
        time_m = re.search(r'<time\b[^>]*\bdatetime="([^"]+)"', date_html, re.IGNORECASE)
        pub_date = parse_fdic_date(time_m.group(1)) if time_m else parse_fdic_date(_strip(date_html))

        inferred_year = source_year
        if inferred_year is None and pub_date:
            inferred_year = int(pub_date[:4])
        if inferred_year is None:
            inferred_year = date.today().year

        # Internal FDIC node ID anchor (2024–2026 Drupal Views pages).
        anchor_m = re.search(r'\bid="federal-register-publication-(\d+)"', body_cell, re.IGNORECASE)
        fdic_node_id = anchor_m.group(1) if anchor_m else None

        # Extract Volume/Page citation and FR PDF link (Col 2).
        fr_pdf_url: str | None = None
        fr_citation: str | None = None
        fr_doc_num: str | None = None
        for a_m in re.finditer(r"<a\b([^>]*)>(.*?)</a>", pub_link_cell, _FLAGS):
            href = _abs_url(_extract_attr(a_m.group(1), "href"), base=page_url)
            if not href:
                continue
            if fr_pdf_url is None:
                fr_pdf_url = href
            doc_num = extract_fr_doc_number(href)
            if doc_num and fr_doc_num is None:
                fr_doc_num = doc_num
            link_label = _strip(a_m.group(2))
            if link_label and link_label.upper() != "PDF" and fr_citation is None:
                fr_citation = link_label

        # Extract "Read Comments" link (Col 3 on 2009–2020, or inside Col 1 on 2021–2026).
        comments_url: str | None = None
        direct_comment_pdf: tuple[str, str] | None = None
        search_area = comments_col_html if comments_col_html is not None else body_cell
        for a_m in re.finditer(r"<a\b([^>]*)>(.*?)</a>", search_area, _FLAGS):
            href = _abs_url(_extract_attr(a_m.group(1), "href"), base=page_url)
            if not href:
                continue
            label = _strip(a_m.group(2))
            label_l = label.lower()
            if "read comment" in label_l:
                comments_url = href
                break
            if comments_col_html is not None and "comment" in label_l:
                if _url_extension(href) == "pdf":
                    direct_comment_pdf = (href, label)
                else:
                    comments_url = href
                break

        # Strip action buttons ("Submit Comment", "Read Comments") before parsing body text.
        cleaned_body_html = re.sub(
            r'<a\b[^>]*\bclass="[^"]*\busa-button\b[^"]*"[^>]*>.*?</a>',
            "",
            body_cell,
            flags=_FLAGS,
        )
        body_text = html_to_text(cleaned_body_html)
        lines = [ln.strip() for ln in body_text.splitlines() if ln.strip()]

        # On 2024+ Drupal Views rows, <div class="field__item"> isolates the main notice body
        # from any top cross-reference banner like "11/30/26 - Extension of Comment Period - 91 FR 77014".
        item_m = re.search(
            r'<div\b[^>]*\bclass="[^"]*\bfield__item\b[^"]*"[^>]*>(.*?)</div>', cleaned_body_html, _FLAGS
        )
        title_lines = (
            [ln.strip() for ln in html_to_text(item_m.group(1)).splitlines() if ln.strip()] if item_m else lines
        )

        # Title is the first non-extension/non-date/non-citation line.
        title: str | None = None
        for ln in title_lines:
            if re.match(r"^\d{1,2}/\d{1,2}/\d{2,4}\s*[-–—]", ln):
                continue
            if re.match(r"^[-–—]?\s*(?:\d+\s+FR\s+\d+|FR\s+\d+\s+\d+)\b", ln, re.IGNORECASE):
                continue
            if ln.lower().startswith(("extension of comment period", "comment period end")):
                continue
            title = ln
            break
        if not title and lines:
            title = lines[0]

        rins = extract_rins(body_text)
        omb_numbers = extract_omb_numbers(body_text)
        cfr_parts = extract_cfr_parts(body_text)
        doc_type = _classify_document_type(lines, body_text)

        comment_end = _extract_labeled_date(body_text, r"(?<!Extended\s)Comment\s+Period\s+End")
        if comment_end and not _ISO_DATE_RE.match(comment_end):
            comment_end = parse_fdic_date(comment_end)
        ext_comment_end = _extract_labeled_date(body_text, r"Extended\s+Comment\s+Period\s+End")
        if ext_comment_end and not _ISO_DATE_RE.match(ext_comment_end):
            ext_comment_end = parse_fdic_date(ext_comment_end)
        effective_date = _extract_labeled_date(body_text, r"(?:Effective|Applicable|Rescind)\s+Dates?")

        pub_id = make_publication_id(
            fr_document_number=fr_doc_num,
            fdic_node_id=fdic_node_id,
            source_year=inferred_year,
            publication_date=pub_date,
            fr_pdf_url=fr_pdf_url,
            title=title,
        )
        if pub_id in seen_ids:
            seen_ids[pub_id] += 1
            pub_id = f"{pub_id}::{seen_ids[pub_id]}"
        else:
            seen_ids[pub_id] = 1

        comment_page_id = (
            make_comment_page_id(comments_url) if comments_url else (pub_id if direct_comment_pdf else None)
        )

        rows.append(
            {
                "kind": "rulemaking",
                "publication_id": pub_id,
                "fdic_node_id": fdic_node_id,
                "source_year": inferred_year,
                "publication_date": pub_date,
                "title": title,
                "summary": _or_none(body_text),
                "document_type": doc_type,
                "cfr_parts": cfr_parts,
                "rin": rins[0] if rins else None,
                "rins": rins,
                "omb_numbers": omb_numbers,
                "fr_citation": fr_citation,
                "fr_document_number": fr_doc_num,
                "fr_pdf_url": fr_pdf_url,
                "comment_end_date": comment_end,
                "extended_comment_end_date": ext_comment_end,
                "effective_date": effective_date,
                "comment_page_id": comment_page_id,
                "comments_url": comments_url,
                "comments_last_updated": None,
                "_direct_comment_pdf": direct_comment_pdf,
            }
        )

    return rows


@dataclass(frozen=True)
class ParsedFdicCommentsPage:
    """Result of parsing one FDIC ``Read Comments`` HTML page."""

    comment_page_id: str
    canonical_comments_url: str
    summary: str | None
    last_updated: str | None
    comments: list[dict[str, Any]]
    extra_page_urls: list[str] = field(default_factory=list)


def _extract_leaf_tables(fragment: str) -> list[tuple[int, str]]:
    """Return ``(start_offset, inner_html)`` for every innermost ``<table>`` with no nested ``<table>``."""
    stack: list[tuple[int, int, bool]] = []
    leaves: list[tuple[int, str]] = []
    for m in re.finditer(r"<(/?)table\b[^>]*>", fragment, re.IGNORECASE):
        if not m.group(1):
            if stack:
                s_start, i_start, _ = stack[-1]
                stack[-1] = (s_start, i_start, True)
            stack.append((m.start(), m.end(), False))
        elif stack:
            s_start, i_start, has_child = stack.pop()
            if not has_child:
                leaves.append((s_start, fragment[i_start : m.start()]))
    leaves.sort(key=lambda item: item[0])
    return leaves


def _is_breadcrumb_table(table_html: str) -> bool:
    """Return True for legacy site-navigation breadcrumb tables (e.g. ``Home > Regulation & Examinations``)."""
    if re.search(r"<th\b", table_html, re.IGNORECASE):
        return False
    text = _strip(table_html)
    if not text:
        return True
    if _BREADCRUMB_TEXT_RE.search(text):
        return True
    hrefs = [_extract_attr(m.group(1), "href") for m in re.finditer(r"<a\b([^>]*)>", table_html, re.IGNORECASE)]
    paths = [urlparse(h).path.lower() for h in hrefs if h]
    return bool(paths) and all(p in _NAV_PATHS for p in paths)


def _is_breadcrumb_row(text: str, anchors: Sequence[tuple[str, str | None, str]]) -> bool:
    if _BREADCRUMB_TEXT_RE.search(text):
        return True
    paths = [urlparse(href).path.lower() for _, href, _ in anchors if href]
    return bool(paths) and all(p in _NAV_PATHS for p in paths)


def _is_pagination_anchor(href: str | None, label: str) -> bool:
    if not href or not _PAGINATION_LABEL_RE.fullmatch(label.strip()):
        return False
    ext = _url_extension(href)
    return ext is None or ext in {"htm", "html"}


def _is_meeting_memo_row(text: str) -> bool:
    return bool(_MEETING_MEMO_ROW_RE.search(text))


def _section_from_header(text: str) -> str | None:
    lower = text.strip().lower()
    if not lower:
        return None
    has_meeting = any(k in lower for k in ("meeting memorand", "staff disclosure", "ex parte"))
    has_comment = any(k in lower for k in ("submitted by", "public comment", "comment"))
    has_form = any(k in lower for k in ("form letter", "standard letter")) or lower in {
        "forms",
        "form letters",
        "standard letters",
    }
    if has_comment and has_meeting:
        return "Mixed"
    if has_meeting:
        return "Meeting Memorandum"
    if has_form:
        return "Form Letter"
    if has_comment:
        return "Public Comment"
    return None


def _detect_form_letter_and_count(
    text: str,
    section: str,
    *,
    is_unnumbered: bool = False,
) -> tuple[str, int]:
    """Return ``(comment_type, submission_count)`` for one parsed row."""
    lower = text.lower()
    is_form_phrase = any(
        kw in lower for kw in ("form letter", "standard letter", "identical comment", "substantially identical")
    )
    is_form_ctx = section == "Form Letter" or is_form_phrase

    # 1. Additive "+N other/additional commenters/form letters" (1 + N total).
    m_other = _FORM_OTHER_COUNT_RE.search(text)
    if m_other and is_form_ctx:
        return "Form Letter", 1 + int(m_other.group(1).replace(",", ""))

    # 2. Explicit parenthesized counts like "(6,225 comments)", "(total received: 8631 letters)",
    #    "(15,845 received)", "(91 similar letters received)", "(13,254 Letters Received Supporting NAR position)".
    m_paren = _PAREN_EXPLICIT_COUNT_RE.search(text)
    if m_paren:
        n = int(m_paren.group(1).replace(",", ""))
        if is_form_ctx or n > 1:
            return "Form Letter", n

    # 3. Legacy dash-separated counts like "- 681 comments" or "- 41 comments".
    m_comm = _FORM_COMMENTS_COUNT_RE.search(text)
    if m_comm and (is_form_ctx or is_unnumbered or not _LEAD_NUM_RE.match(text)):
        return "Form Letter", int(m_comm.group(1).replace(",", ""))

    # 4. Explicit form/standard letter with "from [approximately] N ..." / "with N ..." or trailing "(N)".
    if is_form_ctx:
        m_from = _FORM_FROM_COUNT_RE.search(text)
        if m_from:
            n = int(m_from.group(1).replace(",", ""))
            if n >= 1:
                return "Form Letter", n
        m_trail = _FORM_TRAILING_PAREN_COUNT_RE.search(text)
        if m_trail:
            raw = m_trail.group(1)
            n = int(raw.replace(",", ""))
            if n >= 1 and not ("," not in raw and 1900 <= n <= 2099):
                return "Form Letter", n
        return "Form Letter", 1

    # 5. Non-form-phrase batch comment rows explicitly stating "N comment letters" or "comment letters from N ...".
    m_cl = _COMMENT_LETTERS_COUNT_RE.search(text)
    if m_cl:
        raw = m_cl.group(1) or m_cl.group(2)
        n = int(raw.replace(",", ""))
        if n > 1:
            return "Form Letter", n

    # 6. Dedicated Meeting Memorandum section OR clear per-row staff disclosure / ex-parte meeting text.
    if section == "Meeting Memorandum" or _is_meeting_memo_row(text):
        return "Meeting Memorandum", 1

    return "Public Comment", 1


def parse_comments_page(
    page: str,
    *,
    comments_url: str,
    publication_id: str,
    rin: str | None = None,
    base_url: str | None = None,
) -> ParsedFdicCommentsPage:
    """Parse an FDIC ``Read Comments`` page (2009–2026) into individual comments, memos, and form letters."""
    if not page or not page.strip():
        raise FdicParseError(f"empty comments page: {comments_url}")

    link_base = base_url or comments_url
    main = _extract_main(page)
    leaf_tables = _extract_leaf_tables(main)
    comment_tables = [(pos, tbl) for pos, tbl in leaf_tables if not _is_breadcrumb_table(tbl)]
    if not comment_tables:
        # Rare valid comment page where FDIC notes no comments have been posted yet.
        if any(kw in main.lower() for kw in ("comment", "submitted", "federal register", "rin 3064")):
            return ParsedFdicCommentsPage(
                comment_page_id=make_comment_page_id(comments_url),
                canonical_comments_url=comments_url,
                summary=None,
                last_updated=_extract_last_updated(page),
                comments=[],
            )
        raise FdicParseError(f"comments page missing comment table: {comments_url}")

    comment_page_id = make_comment_page_id(comments_url)
    last_updated = _extract_last_updated(page)

    # Extract explicit "Summary: ..." paragraph above the first comment table if present.
    summary: str | None = None
    preamble = main[: comment_tables[0][0]]
    sum_m = re.search(r"<p[^>]*>\s*<strong>\s*Summary\s*:?\s*</strong>(.*?)</p>", preamble, _FLAGS)
    if sum_m:
        summary = _or_none(_strip(sum_m.group(1)))

    # Fallback RIN from preamble if parent row lacked one.
    if not rin:
        preamble_rins = extract_rins(_strip(preamble))
        rin = preamble_rins[0] if preamble_rins else None

    records: list[dict[str, Any]] = []
    seen_comment_ids: set[str] = set()
    extra_page_urls: list[str] = []
    self_urls = {comments_url, link_base}

    def _add_extra_page(url: str | None) -> None:
        if url and url not in self_urls and url not in extra_page_urls:
            extra_page_urls.append(url)

    for _pos, tbl in comment_tables:
        section = "Public Comment"
        has_form_header = False
        data_rows_seen = 0
        seen_numbered_row = False
        header_sections_before_data: set[str] = set()

        for tr_m in re.finditer(r"<tr\b[^>]*>(.*?)</tr>", tbl, _FLAGS):
            tr = tr_m.group(1)
            ths = [_strip(m.group(1)) for m in re.finditer(r"<th\b[^>]*>(.*?)</th>", tr, _FLAGS)]
            tds = [m.group(1) for m in re.finditer(r"<td\b[^>]*>(.*?)</td>", tr, _FLAGS)]

            if ths and not tds:
                hdr_text = " ".join(ths)
                detected = _section_from_header(hdr_text)
                if data_rows_seen == 0:
                    # Stacked top headers (e.g. <th>Submitted By</th> + <th>Staff Disclosures</th> with
                    # 0 data rows between them) indicate a mixed table, not a dedicated memo section.
                    if detected == "Form Letter":
                        has_form_header = True
                        header_sections_before_data.add("Form Letter")
                    elif detected == "Mixed":
                        header_sections_before_data.update({"Public Comment", "Meeting Memorandum"})
                    elif detected:
                        header_sections_before_data.add(detected)

                    if {"Public Comment", "Meeting Memorandum"} <= header_sections_before_data:
                        section = "Public Comment"
                    elif "Meeting Memorandum" in header_sections_before_data:
                        section = "Meeting Memorandum"
                    elif "Public Comment" in header_sections_before_data:
                        section = "Public Comment"
                    elif "Form Letter" in header_sections_before_data:
                        section = "Form Letter"
                else:
                    # Real mid-table section switch after comment rows (e.g. 8808 Staff Disclosures).
                    if detected == "Mixed":
                        section = "Public Comment"
                    elif detected == "Form Letter":
                        has_form_header = True
                        section = "Form Letter"
                    elif detected:
                        section = detected
                continue

            if not tds:
                continue

            # Pick the primary cell containing the submission text/link (usually td[0]).
            cell_html = tds[0]
            anchors = [
                (m.group(1), _abs_url(_extract_attr(m.group(1), "href"), base=link_base), _strip(m.group(2)))
                for m in re.finditer(r"<a\b([^>]*)>(.*?)</a>", cell_html, _FLAGS)
            ]
            # Filter out non-document anchors (e.g. acrobat help or empty).
            doc_anchors = [
                (attrs, href, text)
                for attrs, href, text in anchors
                if href and "acrobat.html" not in href.lower() and "/pdf-help" not in href.lower()
            ]

            full_cell_text = _strip(cell_html)
            if _is_breadcrumb_row(full_cell_text, doc_anchors):
                continue

            # Detect legacy paginated comment subpage rows (e.g. "Page1 - Page 2 - Page 3 - Page 4").
            if doc_anchors and all(_is_pagination_anchor(href, text) for _, href, text in doc_anchors):
                for _, href, _ in doc_anchors:
                    _add_extra_page(href)
                continue

            if not doc_anchors:
                # Linkless divider rows like <td><p><strong>Meeting Memoranda</strong></p></td>
                # or <td>Comments and Staff Disclosures Applicable to AD95 and AD96</td>.
                divider_section = _section_from_header(full_cell_text)
                if divider_section == "Mixed":
                    section = "Public Comment"
                elif divider_section == "Form Letter":
                    has_form_header = True
                    section = "Form Letter"
                elif divider_section:
                    section = divider_section
                continue

            # Drop broken wrapped count-only secondary anchors (e.g. Standard Letter no. 2 having
            # "(483 comments) - PDF" wrapped in a second <a> pointing to Standard Letter no. 1).
            if len(doc_anchors) > 1:
                kept = [doc_anchors[0]]
                for item in doc_anchors[1:]:
                    cleaned_lbl = _TRAIL_PDF_RE.sub("", item[2]).strip()
                    if not _COUNT_ONLY_LINK_RE.fullmatch(cleaned_lbl):
                        kept.append(item)
                doc_anchors = kept

            # Extract leading sequence number ("01. ", "173. "), if present.
            num_m = _LEAD_NUM_RE.match(full_cell_text)
            comment_number = int(num_m.group(1)) if num_m else None
            unnumbered_text = _LEAD_NUM_RE.sub("", full_cell_text).strip()

            # Legacy 2009-2011 pages had top <th>Form Letters</th> / <th>Forms</th> / <th>Standard Letters</th>
            # followed by unnumbered form-letter rows BEFORE "01. ..."; unnumbered rows AFTER numbered rows
            # (such as "Memo 1. Meeting with Mercer" on ad56) must not be forced into Form Letter.
            effective_section = (
                "Form Letter"
                if (
                    has_form_header
                    and comment_number is None
                    and not seen_numbered_row
                    and not _is_meeting_memo_row(unnumbered_text)
                )
                else section
            )
            comment_type, submission_count = _detect_form_letter_and_count(
                unnumbered_text,
                effective_section,
                is_unnumbered=(comment_number is None),
            )
            data_rows_seen += 1
            if comment_number is not None:
                seen_numbered_row = True

            # Single-link row: use full cell text (recovers typos like "19. I<a>CBA...</a>").
            if len(doc_anchors) == 1:
                attrs, doc_url, link_label = doc_anchors[0]
                name = _TRAIL_PDF_RE.sub("", unnumbered_text).strip() or _TRAIL_PDF_RE.sub("", link_label).strip()
                fmt = infer_document_format(
                    doc_url,
                    link_type_attr=_extract_attr(attrs, "type"),
                    link_text=full_cell_text,
                )
                cid = make_comment_id(
                    comment_page_id,
                    doc_url,
                    comment_type=comment_type,
                    comment_number=comment_number,
                    commenter_name=name,
                )
                if cid not in seen_comment_ids:
                    seen_comment_ids.add(cid)
                    records.append(
                        {
                            "kind": "comment",
                            "comment_id": cid,
                            "comment_page_id": comment_page_id,
                            "publication_id": publication_id,
                            "rin": rin,
                            "comments_url": comments_url,
                            "comment_number": comment_number,
                            "comment_type": comment_type,
                            "commenter_name": _or_none(name),
                            "submission_count": submission_count,
                            "document_url": doc_url,
                            "document_format": fmt,
                            "text_content": None,
                            "text_extraction_status": None,
                        }
                    )
            else:
                # Multi-link row (e.g. primary comment + "Second Comment" / "Follow-up" / "Supplement").
                primary_name = _TRAIL_PDF_RE.sub("", doc_anchors[0][2]).strip()
                for idx, (attrs, doc_url, link_label) in enumerate(doc_anchors):
                    clean_lbl = _TRAIL_PDF_RE.sub("", link_label).strip()
                    name = primary_name if idx == 0 else f"{primary_name} — {clean_lbl}" if clean_lbl else primary_name
                    fmt = infer_document_format(
                        doc_url,
                        link_type_attr=_extract_attr(attrs, "type"),
                        link_text=link_label,
                    )
                    cid = make_comment_id(
                        comment_page_id,
                        doc_url,
                        comment_type=comment_type,
                        comment_number=comment_number,
                        commenter_name=name,
                    )
                    if cid not in seen_comment_ids:
                        seen_comment_ids.add(cid)
                        records.append(
                            {
                                "kind": "comment",
                                "comment_id": cid,
                                "comment_page_id": comment_page_id,
                                "publication_id": publication_id,
                                "rin": rin,
                                "comments_url": comments_url,
                                "comment_number": comment_number,
                                "comment_type": comment_type,
                                "commenter_name": _or_none(name),
                                "submission_count": submission_count if idx == 0 else 1,
                                "document_url": doc_url,
                                "document_format": fmt,
                                "text_content": None,
                                "text_extraction_status": None,
                            }
                        )

    # Also capture any pagination links placed outside the table (e.g. above/below the table).
    for m in re.finditer(r"<a\b([^>]*)>(.*?)</a>", main, _FLAGS):
        href = _abs_url(_extract_attr(m.group(1), "href"), base=link_base)
        label = _strip(m.group(2))
        if _is_pagination_anchor(href, label):
            _add_extra_page(href)

    return ParsedFdicCommentsPage(
        comment_page_id=comment_page_id,
        canonical_comments_url=comments_url,
        summary=summary,
        last_updated=last_updated,
        comments=records,
        extra_page_urls=extra_page_urls,
    )


def extract_html_or_txt_comment(data: bytes, fmt: str) -> tuple[str | None, str]:
    if not data:
        return None, "empty"
    try:
        raw = data.decode("utf-8")
    except UnicodeDecodeError:
        raw = data.decode("latin-1", errors="replace")
    text = html_to_text(raw) if fmt in {"htm", "html"} else raw.replace("\r\n", "\n").strip()
    if not text:
        return None, "empty"
    return text, "ok"


# --------------------------------------------------------------------------- #
# HTTP client
# --------------------------------------------------------------------------- #


class FdicRulemakingsClient:
    """Rate-limited HTTP client for ``www.fdic.gov`` honoring ``Crawl-delay: 1``."""

    def __init__(
        self,
        *,
        user_agent: str = USER_AGENT,
        delay: float = CRAWL_DELAY_S,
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
    ) -> tuple[bytes | None, str | None, str | None, str | None]:
        """Return ``(bytes_or_none, final_url, content_type, nonfatal_reason)``."""
        url = url_or_path if url_or_path.startswith(("http://", "https://")) else urljoin(BASE_URL, url_or_path)
        if not _is_valid_fetch_url(url):
            logger.warning("FDIC: skipping malformed URL {!r}", url)
            return None, url, None, "error"
        last: Exception | None = None
        for attempt in range(1, _MAX_RETRIES + 1):
            self._wait()
            self.requests += 1
            try:
                if max_bytes is None:
                    resp = self._client.get(url)
                    if resp.status_code in (404, 410):
                        return None, str(resp.url), resp.headers.get("content-type"), "not_found"
                    if resp.status_code == 429 or resp.status_code >= 500:
                        raise httpx.HTTPStatusError("retryable", request=resp.request, response=resp)
                    resp.raise_for_status()
                    return resp.content, str(resp.url), resp.headers.get("content-type"), None
                with self._client.stream("GET", url) as resp:
                    if resp.status_code in (404, 410):
                        return None, str(resp.url), resp.headers.get("content-type"), "not_found"
                    if resp.status_code == 429 or resp.status_code >= 500:
                        raise httpx.HTTPStatusError("retryable", request=resp.request, response=resp)
                    resp.raise_for_status()
                    ct = resp.headers.get("content-type")
                    cl = resp.headers.get("content-length")
                    if cl and cl.isdigit() and int(cl) > max_bytes:
                        return None, str(resp.url), ct, "too_large"
                    chunks: list[bytes] = []
                    total = 0
                    for chunk in resp.iter_bytes():
                        total += len(chunk)
                        if total > max_bytes:
                            return None, str(resp.url), ct, "too_large"
                        chunks.append(chunk)
                    return b"".join(chunks), str(resp.url), ct, None
            except (UnicodeError, ValueError) as exc:
                logger.warning("FDIC: skipping invalid URL {!r}: {}", url, exc)
                return None, url, None, "error"
            except httpx.HTTPStatusError as exc:
                code = exc.response.status_code
                if code < 500 and code != 429:
                    raise FdicUnavailable(f"{url}: HTTP {code}") from exc
                last = exc
            except httpx.HTTPError as exc:
                last = exc
            if attempt < _MAX_RETRIES:
                backoff = min(2**attempt * 5, 120)
                logger.warning(
                    "FDIC: {} failed ({}), attempt {}/{}, retrying in {}s",
                    url,
                    last,
                    attempt,
                    _MAX_RETRIES,
                    backoff,
                )
                self._sleep(backoff)
        raise FdicUnavailable(f"{url}: giving up after {_MAX_RETRIES} attempts: {last}") from last

    def get_page(self, url_or_path: str) -> tuple[str | None, str]:
        """Fetch an HTML page; returns ``(html_or_none, final_url)``."""
        data, final_url, _, _ = self._fetch(url_or_path)
        resolved = final_url or (
            url_or_path if url_or_path.startswith(("http://", "https://")) else urljoin(BASE_URL, url_or_path)
        )
        if data is None:
            return None, resolved
        return data.decode("utf-8", errors="replace"), resolved

    def get_document(
        self, url: str, *, max_bytes: int = MAX_COMMENT_BYTES
    ) -> tuple[bytes | None, str | None, str | None]:
        """Fetch a comment document; returns ``(bytes_or_none, content_type, reason)``."""
        data, _final_url, content_type, reason = self._fetch(url, max_bytes=max_bytes)
        return data, content_type, reason


# --------------------------------------------------------------------------- #
# Known state & resumable Reader
# --------------------------------------------------------------------------- #


class StoredPublication(NamedTuple):
    """Subset of a stored ``fdic_rulemakings`` row used for incremental decisions."""

    source_year: int | None
    publication_date: str | None
    rin: str | None
    comment_end_date: str | None
    extended_comment_end_date: str | None
    comment_page_id: str | None
    comments_url: str | None


class PendingFdicDocument(NamedTuple):
    """A stored ``fdic_comments`` row whose body text has not yet been extracted."""

    comment_id: str
    comment_page_id: str
    publication_id: str
    rin: str | None
    comments_url: str | None
    comment_number: int | None
    comment_type: str
    commenter_name: str | None
    submission_count: int
    document_url: str
    document_format: str | None
    source_year: int | None = None


@dataclass
class FdicKnownState:
    """What the prior ``fdic_rulemakings`` and ``fdic_comments`` tables hold."""

    publications: dict[str, StoredPublication] = field(default_factory=dict)
    comment_ids: set[str] = field(default_factory=set)
    pending_documents: list[PendingFdicDocument] = field(default_factory=list)


PdfExtractor = Callable[[bytes], tuple[str | None, str]]


class FdicRulemakingsReader(Reader):
    """Resumable, time-bounded crawler for FDIC Federal Register publications and public comments.

    Three phases run within the time budget:

    1. **Annual publication indexes (2009–current):** always refreshes the current
       publications page (and prior calendar year) and backfills unvisited
       historical years from ``publication-archive`` (newest first).
    2. **Comment pages:** refreshes active/recent comment pages and backfills
       unvisited historical comment pages (newest first), normalizing redirected
       legacy URLs to canonical ``comment_page_id`` / ``comments_url``.
    3. **Comment document text extraction:** with remaining budget, fetches
       pending comment PDFs/HTMLs (form letters first, then newest comments) and
       extracts plain text via HTML parser or ``pdf_extractor``.
    """

    def __init__(
        self,
        *,
        client: FdicRulemakingsClient | None = None,
        known: FdicKnownState | None = None,
        state: dict[str, Any] | None = None,
        deadline: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        today: date | None = None,
        min_year: int = MIN_ARCHIVE_YEAR,
        pdf_extractor: PdfExtractor | None = None,
        max_archive_years: int | None = None,
        max_comment_pages: int | None = None,
        max_document_fetches: int | None = None,
    ) -> None:
        self._owns_client = client is None
        self.client = client or FdicRulemakingsClient()
        self.known = known or FdicKnownState()
        prior = state or {}
        self.years_indexed: set[int] = {int(y) for y in (prior.get("years_indexed") or ())}
        raw_crawled = prior.get("comment_pages_crawled") or ()
        if isinstance(raw_crawled, dict):
            self.comment_pages_crawled: set[str] = {str(k) for k in raw_crawled}
            self.comment_page_parser_versions: dict[str, int] = {str(k): int(v) for k, v in raw_crawled.items()}
        else:
            self.comment_pages_crawled = {str(k) for k in raw_crawled}
            self.comment_page_parser_versions = {cpid: 1 for cpid in self.comment_pages_crawled}
        for k, v in (prior.get("comment_page_parser_versions") or {}).items():
            cpid_s = str(k)
            self.comment_page_parser_versions[cpid_s] = int(v)
            self.comment_pages_crawled.add(cpid_s)
        self.url_redirects: dict[str, str] = {str(k): str(v) for k, v in (prior.get("url_redirects") or {}).items()}
        self.deadline = deadline
        self._clock = clock
        self.today = today or date.today()
        self.min_year = min_year
        self._pdf_extractor = pdf_extractor
        self._max_archive_years = max_archive_years
        self._max_comment_pages = max_comment_pages
        self._max_document_fetches = max_document_fetches

        self.error: FdicUnavailable | None = None
        self.parse_failures: list[str] = []
        self.pages = 0
        self.documents_fetched = 0

        self._session_pubs: dict[str, dict[str, Any]] = {}
        self._seen_comment_ids: set[str] = set(self.known.comment_ids)
        self._known_pending_ids: set[str] = {doc.comment_id for doc in self.known.pending_documents}
        self._new_pending_docs: list[PendingFdicDocument] = []
        self._pub_year_by_page: dict[str, int] = {}
        #: Comment pages completely crawled (including all subpages) with >= 1 row in this run.
        self.recrawled_page_ids: set[str] = set()
        self._emitted_ids_by_page: dict[str, set[str]] = {}
        #: Maps canonical comments_url -> (canonical comment_page_id, last_updated, summary)
        self.page_metadata: dict[str, tuple[str, str | None, str | None]] = {}

    def export_state(self) -> dict[str, Any]:
        return {
            "comment_parser_version": COMMENT_PARSER_VERSION,
            "years_indexed": sorted(self.years_indexed),
            "comment_pages_crawled": sorted(self.comment_pages_crawled),
            "comment_page_parser_versions": dict(sorted(self.comment_page_parser_versions.items())),
            "url_redirects": dict(sorted(self.url_redirects.items())),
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
        except FdicParseError as exc:
            logger.warning("FDIC: could not parse {}: {}", label, exc)
            self.parse_failures.append(label)
            return None

    def _emit_direct_pdf_comment(self, pub: dict[str, Any]) -> Iterator[dict[str, Any]]:
        direct = pub.get("_direct_comment_pdf")
        if not direct:
            return
        doc_url, label = direct
        cpid = pub["comment_page_id"] or pub["publication_id"]
        cid = make_comment_id(
            cpid,
            doc_url,
            comment_type="Public Comment",
            comment_number=1,
            commenter_name=label,
        )
        rec = {
            "kind": "comment",
            "comment_id": cid,
            "comment_page_id": cpid,
            "publication_id": pub["publication_id"],
            "rin": pub.get("rin"),
            "comments_url": doc_url,
            "comment_number": 1,
            "comment_type": "Public Comment",
            "commenter_name": _TRAIL_PDF_RE.sub("", label).strip() or "Public Comment",
            "submission_count": 1,
            "document_url": doc_url,
            "document_format": "pdf",
            "text_content": None,
            "text_extraction_status": None,
        }
        if cid not in self._seen_comment_ids:
            self._seen_comment_ids.add(cid)
            self._new_pending_docs.append(self._to_pending(rec, source_year=pub.get("source_year")))
        yield rec

    def _crawl_index_pages(self) -> Iterator[dict[str, Any]]:
        # 1a. Always refresh current year's live publications page.
        current_pubs = self._fetch_and_parse(
            "current publications",
            CURRENT_INDEX_PATH,
            lambda doc, url: parse_publications_page(doc, source_year=None, page_url=url),
        )
        current_years_seen: set[int] = set()
        if current_pubs:
            for pub in current_pubs:
                if pub.get("source_year"):
                    current_years_seen.add(int(pub["source_year"]))
                self._register_pub(pub)
                yield pub
                yield from self._emit_direct_pdf_comment(pub)

        if not self._time_left():
            return

        # 1b. Discover historical archive year URLs from publication-archive.
        archive_map = self._fetch_and_parse(
            "publication-archive",
            ARCHIVE_INDEX_PATH,
            lambda doc, _url: parse_archive_index(doc, min_year=self.min_year),
        )
        if not archive_map:
            return

        # Always refresh the most recent archive year (in case late-year comments keep arriving),
        # plus any unindexed years >= min_year, newest first.
        latest_archive_year = max(archive_map)
        target_years = [
            yr for yr in sorted(archive_map, reverse=True) if yr == latest_archive_year or yr not in self.years_indexed
        ]

        fetched_archive = 0
        for year in target_years:
            if not self._time_left():
                return
            if self._max_archive_years is not None and fetched_archive >= self._max_archive_years:
                return
            pubs = self._fetch_and_parse(
                f"archive {year}",
                archive_map[year],
                lambda doc, url, y=year: parse_publications_page(doc, source_year=y, page_url=url),
            )
            fetched_archive += 1
            if pubs is None:
                continue
            for pub in pubs:
                self._register_pub(pub)
                yield pub
                yield from self._emit_direct_pdf_comment(pub)
            if year < latest_archive_year or year in current_years_seen:
                self.years_indexed.add(year)
            else:
                # Latest archive year can still accumulate comments early in the next year,
                # so mark it indexed while still refreshing it above on future runs.
                self.years_indexed.add(year)

    def _register_pub(self, pub: dict[str, Any]) -> None:
        curl = pub.get("comments_url")
        if curl and curl in self.url_redirects:
            canonical = self.url_redirects[curl]
            pub["comments_url"] = canonical
            pub["comment_page_id"] = make_comment_page_id(canonical)
        self._session_pubs[pub["publication_id"]] = pub
        cpid = pub.get("comment_page_id")
        if cpid and pub.get("source_year"):
            prev = self._pub_year_by_page.get(cpid, 0)
            self._pub_year_by_page[cpid] = max(prev, int(pub["source_year"]))

    def _comment_page_candidates(self) -> list[tuple[str, str, str | None, str | None, int, bool]]:
        """Return deduplicated ``(comments_url, primary_pub_id, rin, pub_date, source_year, is_active)``."""
        active_cutoff = (self.today - timedelta(days=ACTIVE_REFRESH_DAYS)).isoformat()
        open_cutoff = (self.today - timedelta(days=90)).isoformat()

        # Group all known + session publications sharing a comments_url so each page is fetched ONCE.
        by_url: dict[str, tuple[str, str | None, str | None, int, bool]] = {}

        def _consider(
            pub_id: str,
            curl: str | None,
            rin: str | None,
            pub_date: str | None,
            source_year: int | None,
            end_date: str | None,
            ext_end: str | None,
        ) -> None:
            if not curl:
                return
            canonical = self.url_redirects.get(curl, curl)
            yr = int(source_year or (int(pub_date[:4]) if pub_date else 0))
            is_active = bool(
                (pub_date and pub_date >= active_cutoff)
                or (end_date and end_date >= open_cutoff)
                or (ext_end and ext_end >= open_cutoff)
            )
            existing = by_url.get(canonical)
            if existing is None:
                by_url[canonical] = (pub_id, rin, pub_date, yr, is_active)
            else:
                ex_pid, ex_rin, ex_date, ex_yr, ex_active = existing
                # Prefer the earlier NPRM's publication_id as primary while keeping newest date/active flag.
                chosen_pid = pub_id if (pub_date and ex_date and pub_date < ex_date) else ex_pid
                chosen_rin = ex_rin or rin
                chosen_date = max(d for d in (ex_date, pub_date) if d) if (ex_date or pub_date) else None
                by_url[canonical] = (chosen_pid, chosen_rin, chosen_date, max(ex_yr, yr), ex_active or is_active)

        for pid, sp in self.known.publications.items():
            _consider(
                pid,
                sp.comments_url,
                sp.rin,
                sp.publication_date,
                sp.source_year,
                sp.comment_end_date,
                sp.extended_comment_end_date,
            )
        for pid, pub in self._session_pubs.items():
            _consider(
                pid,
                pub.get("comments_url"),
                pub.get("rin"),
                pub.get("publication_date"),
                pub.get("source_year"),
                pub.get("comment_end_date"),
                pub.get("extended_comment_end_date"),
            )

        priority: list[tuple[str, str, str | None, str | None, int, bool]] = []
        stale_parser: list[tuple[str, str, str | None, str | None, int, bool]] = []
        backfill: list[tuple[str, str, str | None, str | None, int, bool]] = []
        for curl, (pid, rin, pdate, yr, is_active) in by_url.items():
            cpid = make_comment_page_id(curl)
            if is_active:
                priority.append((curl, pid, rin, pdate, yr, True))
            elif cpid in self.comment_pages_crawled:
                if self.comment_page_parser_versions.get(cpid, 1) < COMMENT_PARSER_VERSION:
                    stale_parser.append((curl, pid, rin, pdate, yr, False))
            else:
                backfill.append((curl, pid, rin, pdate, yr, False))

        priority.sort(key=lambda t: (t[3] or "", t[0]), reverse=True)
        stale_parser.sort(key=lambda t: (t[3] or "", t[0]), reverse=True)
        backfill.sort(key=lambda t: (t[3] or "", t[0]), reverse=True)
        return priority + stale_parser + backfill

    def _crawl_comment_pages(self) -> Iterator[dict[str, Any]]:
        crawled_count = 0
        for curl, primary_pid, rin, _pdate, yr, _is_active in self._comment_page_candidates():
            if not self._time_left():
                return
            if self._max_comment_pages is not None and crawled_count >= self._max_comment_pages:
                return

            parsed = self._fetch_and_parse(
                f"comments {make_comment_page_id(curl)}",
                curl,
                lambda doc, final_url, pid=primary_pid, r=rin: parse_comments_page(
                    doc,
                    comments_url=final_url,
                    publication_id=pid,
                    rin=r,
                ),
            )
            crawled_count += 1
            if parsed is None:
                continue

            if parsed.canonical_comments_url != curl:
                self.url_redirects[curl] = parsed.canonical_comments_url
                old_cpid = make_comment_page_id(curl)
                if old_cpid != parsed.comment_page_id:
                    self.comment_page_parser_versions.pop(old_cpid, None)

            all_comments: list[dict[str, Any]] = list(parsed.comments)
            seen_in_page: set[str] = {c["comment_id"] for c in all_comments}

            # Follow legacy paginated comment subpages (e.g. Page 2 / Page 3 / Page 4 on ad35)
            # under the SAME parent comment_page_id and publication_id.
            subpages_complete = True
            if parsed.extra_page_urls:
                visited_subpages: set[str] = {curl, parsed.canonical_comments_url}
                pending_subpages: list[str] = list(parsed.extra_page_urls)
                subpages_fetched = 0
                while pending_subpages and subpages_fetched < MAX_SUBPAGES_PER_COMMENT_PAGE:
                    if not self._time_left():
                        subpages_complete = False
                        break
                    sub_url = pending_subpages.pop(0)
                    resolved_known = self.url_redirects.get(sub_url, sub_url)
                    if sub_url in visited_subpages or resolved_known in visited_subpages:
                        continue
                    visited_subpages.add(sub_url)
                    sub_html, sub_final_url = self.client.get_page(sub_url)
                    subpages_fetched += 1
                    if sub_final_url != sub_url:
                        self.url_redirects[sub_url] = sub_final_url
                    if sub_html is None:
                        continue
                    if sub_final_url != sub_url and sub_final_url in visited_subpages:
                        continue
                    visited_subpages.add(sub_final_url)
                    self.pages += 1
                    try:
                        sub_parsed = parse_comments_page(
                            sub_html,
                            comments_url=parsed.canonical_comments_url,
                            publication_id=primary_pid,
                            rin=rin,
                            base_url=sub_final_url,
                        )
                    except FdicParseError as exc:
                        logger.warning("FDIC: could not parse comment subpage {}: {}", sub_final_url, exc)
                        self.parse_failures.append(f"comments-subpage {make_comment_page_id(sub_final_url)}")
                        continue
                    for c in sub_parsed.comments:
                        if c["comment_id"] not in seen_in_page:
                            seen_in_page.add(c["comment_id"])
                            all_comments.append(c)
                    for next_url in sub_parsed.extra_page_urls:
                        if (
                            next_url not in visited_subpages
                            and self.url_redirects.get(next_url, next_url) not in visited_subpages
                            and next_url not in pending_subpages
                        ):
                            pending_subpages.append(next_url)

            self.page_metadata[parsed.canonical_comments_url] = (
                parsed.comment_page_id,
                parsed.last_updated,
                parsed.summary,
            )
            if subpages_complete:
                self.comment_pages_crawled.add(parsed.comment_page_id)
                self.comment_page_parser_versions[parsed.comment_page_id] = COMMENT_PARSER_VERSION
                if all_comments:
                    self.recrawled_page_ids.add(parsed.comment_page_id)
            self._pub_year_by_page[parsed.comment_page_id] = max(
                self._pub_year_by_page.get(parsed.comment_page_id, 0),
                yr,
            )

            # Yield rulemaking update records for any publications pointing to this comment page
            # so canonical comment_page_id, comments_url, summary, and last_updated stay aligned.
            for pub in self._session_pubs.values():
                if pub.get("comments_url") in (curl, parsed.canonical_comments_url):
                    changed = False
                    if pub.get("comments_url") != parsed.canonical_comments_url:
                        pub["comments_url"] = parsed.canonical_comments_url
                        pub["comment_page_id"] = parsed.comment_page_id
                        changed = True
                    if parsed.last_updated and pub.get("comments_last_updated") != parsed.last_updated:
                        pub["comments_last_updated"] = parsed.last_updated
                        changed = True
                    if parsed.summary and (not pub.get("summary") or len(parsed.summary) > len(pub["summary"])):
                        pub["summary"] = parsed.summary
                        changed = True
                    if changed:
                        yield pub

            emitted_set = self._emitted_ids_by_page.setdefault(parsed.comment_page_id, set())
            for c in all_comments:
                cid = c["comment_id"]
                emitted_set.add(cid)
                is_new = cid not in self._seen_comment_ids
                self._seen_comment_ids.add(cid)
                # Refresh pending metadata when a previously-pending row is re-parsed so Phase 3
                # cannot overwrite freshly repaired comment_type / submission_count with stale values.
                if (is_new or cid in self._known_pending_ids) and c.get("document_url"):
                    self._new_pending_docs.append(self._to_pending(c, source_year=yr))
                yield c

    @staticmethod
    def _to_pending(comment: dict[str, Any], *, source_year: int | None = None) -> PendingFdicDocument:
        return PendingFdicDocument(
            comment_id=comment["comment_id"],
            comment_page_id=comment["comment_page_id"],
            publication_id=comment["publication_id"],
            rin=comment.get("rin"),
            comments_url=comment.get("comments_url"),
            comment_number=comment.get("comment_number"),
            comment_type=comment["comment_type"],
            commenter_name=comment.get("commenter_name"),
            submission_count=int(comment.get("submission_count") or 1),
            document_url=comment["document_url"],
            document_format=comment.get("document_format"),
            source_year=source_year,
        )

    def _crawl_comment_documents(self) -> Iterator[dict[str, Any]]:
        by_id: dict[str, PendingFdicDocument] = {}
        for doc in self.known.pending_documents:
            # Skip stale rows removed by a complete Phase 2 re-parse (e.g. bogus "Page 2" links).
            if doc.comment_page_id in self.recrawled_page_ids and doc.comment_id not in self._emitted_ids_by_page.get(
                doc.comment_page_id, ()
            ):
                continue
            by_id[doc.comment_id] = doc
        for doc in self._new_pending_docs:
            by_id[doc.comment_id] = doc

        # Prioritize: Form Letters (largest submission_count first), then Meeting Memoranda,
        # then Public Comments — newest source_year first within each tier.
        type_rank = {"Form Letter": 0, "Meeting Memorandum": 1, "Public Comment": 2}
        queue = sorted(
            by_id.values(),
            key=lambda d: (
                d.submission_count,
                d.source_year or self._pub_year_by_page.get(d.comment_page_id, 0),
                d.comment_id,
            ),
            reverse=True,
        )
        queue.sort(key=lambda d: type_rank.get(d.comment_type, 2))

        for doc in queue:
            if not self._time_left():
                return
            if self._max_document_fetches is not None and self.documents_fetched >= self._max_document_fetches:
                return

            fmt = (doc.document_format or "").lower() or None
            # Skip known binary formats we don't parse (e.g. xlsx/zip), but DO fetch unknown/extensionless URLs
            # because FDIC Drupal media paths like /media/173756 serve application/pdf!
            known_unsupported = fmt is not None and fmt not in TEXT_FORMATS and fmt not in PDF_FORMATS
            if known_unsupported or (fmt in PDF_FORMATS and self._pdf_extractor is None):
                text, status, resolved_fmt = None, "unsupported", fmt
            else:
                data, content_type, reason = self.client.get_document(doc.document_url)
                self.documents_fetched += 1
                url_ext = _url_extension(doc.document_url)
                if data is None:
                    # Do not let a 404/410 HTML error page's Content-Type overwrite a .pdf format.
                    resolved_fmt = fmt or infer_document_format(doc.document_url)
                    text, status = None, reason or "error"
                elif url_ext in PDF_FORMATS and b"%PDF-" not in data[:1024]:
                    # Explicit .pdf URL returned non-PDF content (e.g. FDIC soft-404 HTML error page).
                    resolved_fmt = "pdf"
                    text = None
                    status = "not_found" if _is_soft_404_html(data, content_type) else "error"
                else:
                    resolved_fmt = (
                        infer_document_format(
                            doc.document_url,
                            content_type=content_type,
                            magic=data[:1024],
                        )
                        or fmt
                    )
                    if resolved_fmt in TEXT_FORMATS:
                        if _is_soft_404_html(data, content_type):
                            text, status = None, "not_found"
                        else:
                            text, status = extract_html_or_txt_comment(data, resolved_fmt)
                    elif resolved_fmt in PDF_FORMATS and self._pdf_extractor is not None:
                        text, status = self._pdf_extractor(data)
                    else:
                        text, status = None, "unsupported"

            yield {
                "kind": "comment",
                "comment_id": doc.comment_id,
                "comment_page_id": doc.comment_page_id,
                "publication_id": doc.publication_id,
                "rin": doc.rin,
                "comments_url": doc.comments_url,
                "comment_number": doc.comment_number,
                "comment_type": doc.comment_type,
                "commenter_name": doc.commenter_name,
                "submission_count": doc.submission_count,
                "document_url": doc.document_url,
                "document_format": resolved_fmt,
                "text_content": text,
                "text_extraction_status": status,
            }

    def iter_records(self) -> Iterator[dict[str, Any]]:
        try:
            yield from self._crawl_index_pages()
            yield from self._crawl_comment_pages()
            yield from self._crawl_comment_documents()
        except FdicUnavailable as exc:
            logger.error("FDIC: crawl stopped early: {}", exc)
            self.error = exc
        finally:
            if self._owns_client:
                self.client.close()
        logger.info(
            "FDIC: {} pages, {} comment docs ({} requests), {} archive years indexed, "
            "{} comment pages crawled, {} parse failures",
            self.pages,
            self.documents_fetched,
            self.client.requests,
            len(self.years_indexed),
            len(self.comment_pages_crawled),
            len(self.parse_failures),
        )
