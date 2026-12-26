"""PCAOB rulemaking dockets and public comment letters reader (pcaobus.org).

The Public Company Accounting Oversight Board does not participate in
regulations.gov; its rulemaking dockets, releases, SEC Form 19b-4 rule filings,
public comment letters, and public meeting statements (2003–present) live on
``pcaobus.org`` under ``/about/rules-rulemaking/rulemaking-dockets``, with
comment PDFs hosted on ``assets.pcaobus.org``.

Operational constraints honored here:

* **Polite pacing.** ``https://pcaobus.org/robots.txt`` has an empty
  ``Disallow:`` and no crawl-delay directive; we pace requests politely at
  :data:`DEFAULT_REQUEST_DELAY_S` (``0.35`` s, overrideable via
  ``PCAOB_REQUEST_DELAY_S``) with exponential backoff on ``429``/``5xx``.
* **No HTML parser dependency.** Uses stdlib :mod:`html.parser` and :mod:`re`.
* **All docket eras handled cleanly.** Newer dockets use short slugs
  (``/docket-059``), older dockets use long descriptive slugs
  (``/docket-001-registration-system-for-public-accounting-firms``), one docket
  omits leading zero in its URL (``/docket-41``), two unnumbered dockets use
  ``/interim-standards`` and ``/bylaws``, six dockets have no comment-letter
  subpages at all, and two dockets (034 and 037) carry both ``comment-letters``
  and ``public-meeting-statements`` subpages. Comment-page URLs are discovered
  from each docket page rather than guessed, and ``404``/``410`` responses are
  handled gracefully.
"""

from __future__ import annotations

import hashlib
import html
import os
import re
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import date, timedelta
from html.parser import HTMLParser
from typing import Any, NamedTuple, TypeVar
from urllib.parse import urljoin, urlparse

import httpx
from loguru import logger

from spicy_regs.sources.base import Reader

BASE_URL = "https://pcaobus.org"
DOCKETS_INDEX_PATH = "/about/rules-rulemaking/rulemaking-dockets"

#: Polite request pacing against pcaobus.org and assets.pcaobus.org.
DEFAULT_REQUEST_DELAY_S = 0.35

#: Refresh dockets whose latest release is within this window (in addition to non-terminal dockets).
ACTIVE_REFRESH_DAYS = 365

#: Cap individual comment document fetches to avoid OOM on giant attachments.
MAX_COMMENT_BYTES = 15 * 1024 * 1024

DEFAULT_USER_AGENT = "spicy-regs/1.0 (+https://github.com/civictechdc/spicy-regs)"

TEXT_FORMATS = frozenset({"htm", "html", "txt"})
PDF_FORMATS = frozenset({"pdf"})

#: Statuses that do not receive new public comments once finalized.
TERMINAL_STATUSES = frozenset({"approved by sec", "adopted, withdrawn"})

_TIMEOUT = httpx.Timeout(60.0, connect=20.0)
_MAX_RETRIES = 4
_FLAGS = re.IGNORECASE | re.DOTALL

_T = TypeVar("_T")


class PcaobUnavailable(RuntimeError):
    """pcaobus.org could not be reached after retries."""


class PcaobParseError(ValueError):
    """A non-empty pcaobus.org page did not match expected docket/comment markup."""


# --------------------------------------------------------------------------- #
# Runtime environment helpers
# --------------------------------------------------------------------------- #


def resolve_user_agent(user_agent: str | None = None) -> str:
    if user_agent and user_agent.strip():
        return user_agent.strip()
    env_ua = os.environ.get("PCAOB_USER_AGENT", "").strip()
    return env_ua or DEFAULT_USER_AGENT


def resolve_request_delay(delay: float | None = None) -> float:
    if delay is not None:
        return delay
    raw = os.environ.get("PCAOB_REQUEST_DELAY_S", "").strip()
    if not raw:
        return DEFAULT_REQUEST_DELAY_S
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"PCAOB_REQUEST_DELAY_S must be a number, got {raw!r}") from exc


# --------------------------------------------------------------------------- #
# Text, date, and identifier helpers
# --------------------------------------------------------------------------- #

_VISUALLY_HIDDEN_RE = re.compile(
    r'<span\b[^>]*\bclass="[^"]*\bvisually-hidden\b[^"]*"[^>]*>.*?</span>',
    _FLAGS,
)
_SCRIPT_STYLE_RE = re.compile(r"(?is)<(script|style)\b.*?</\1>")
_INLINE_TAG_RE = re.compile(r"</?(?:a|span|strong|b|em|i|u|small|sup|sub|font)\b[^>]*>", re.IGNORECASE)
_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")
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

_DOCKET_PREFIX_RE = re.compile(r"^\s*Docket\s+(?:No\.?\s*)?\d+\s*[:\-–—]\s*", re.IGNORECASE)
_PCAOB_RELEASE_RE = re.compile(r"^(\d{4}-\d{3}[A-Z]?)$", re.IGNORECASE)
_FORM_19B4_RE = re.compile(r"^(\d{4}-\d{2}[A-Z]?)$", re.IGNORECASE)
_SEC_RELEASE_RE = re.compile(r"\b(3[34]-\d{4,7}[A-Z]?)\b", re.IGNORECASE)
_ROUND_PARENS_RE = re.compile(r"^Comment\s+Letters\s*\((.+)\)\s*$", re.IGNORECASE)
_ROUND_RELEASE_RE = re.compile(r"^Comment\s+Letters\s*\(([^)]+)\)\s*,\s*(.+)$", re.IGNORECASE)
_DIGITS_RE = re.compile(r"(\d+)")


def _strip(fragment: str | None) -> str:
    """Strip Sitefinity visually-hidden labels, scripts, tags, and collapse whitespace."""
    if not fragment:
        return ""
    cleaned = _VISUALLY_HIDDEN_RE.sub(" ", _SCRIPT_STYLE_RE.sub(" ", fragment))
    cleaned = _INLINE_TAG_RE.sub("", cleaned)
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


def parse_pcaob_date(value: str | None) -> str | None:
    """Parse ISO, AP-style ``Mon. DD, YYYY``, full ``Month DD, YYYY``, or ``MM/DD/YYYY`` dates to ``YYYY-MM-DD``."""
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


def _extract_attr(tag_open: str, name: str) -> str | None:
    m = re.search(rf'\b{name}\s*=\s*"([^"]*)"', tag_open, re.IGNORECASE)
    if m:
        return html.unescape(m.group(1))
    m = re.search(rf"\b{name}\s*=\s*'([^']*)'", tag_open, re.IGNORECASE)
    if m:
        return html.unescape(m.group(1))
    return None


def _canonical_url_key(url: str) -> str:
    """Normalized scheme-less host+path string for comparing pcaobus.org URLs."""
    parsed = urlparse(url)
    return f"{parsed.netloc.lower()}{parsed.path.rstrip('/').lower()}"


def canonicalize_docket_id(raw_number: str | None, docket_url: str) -> tuple[str, str | None]:
    """Return ``(docket_id, docket_number)`` for a PCAOB rulemaking docket.

    Numbered dockets always normalize to zero-padded 3-digit identifiers
    (e.g. ``("docket-041", "041")`` even when PCAOB's URL slug is ``/docket-41``).
    Unnumbered dockets (``N/A`` in the index table) use their URL slug
    (e.g. ``("interim-standards", None)``, ``("bylaws", None)``).
    """
    raw = (raw_number or "").strip()
    m = _DIGITS_RE.search(raw) if raw and raw.upper() != "N/A" else None
    if m:
        num = f"{int(m.group(1)):03d}"
        return f"docket-{num}", num
    slug = urlparse(docket_url).path.rstrip("/").rsplit("/", 1)[-1].strip().lower()
    if not slug:
        slug = hashlib.sha1(docket_url.encode()).hexdigest()[:12]
    return slug, None


def normalize_release_number(raw: str | None) -> str | None:
    """Trim whitespace and stray trailing punctuation (e.g. ``2003-09:`` -> ``2003-09``)."""
    cleaned = (raw or "").strip().rstrip(":;,.")
    return cleaned or None


def normalize_comment_round(heading: str | None, *, fallback: str = "Comment Letters") -> str:
    """Extract a concise comment-round label from a PCAOB section heading."""
    cleaned = (heading or "").strip()
    if not cleaned:
        return fallback
    m_rel = _ROUND_RELEASE_RE.match(cleaned)
    if m_rel:
        return f"{m_rel.group(1).strip()}, {m_rel.group(2).strip()}"
    m_par = _ROUND_PARENS_RE.match(cleaned)
    if m_par:
        return m_par.group(1).strip()
    return cleaned


def extract_sec_release_numbers(text: str) -> list[str]:
    """Extract normalized SEC Exchange/Securities Act release numbers (e.g. ``34-106791``, ``34-48180A``)."""
    return _dedupe_preserve([m.upper() for m in _SEC_RELEASE_RE.findall(text)])


def make_comment_id(
    docket_id: str,
    document_url: str | None,
    *,
    comment_round: str | None,
    comment_number: int | None,
    author: str | None,
    organization: str | None,
) -> str:
    """Build a deterministic primary key for one PCAOB comment letter or meeting statement.

    Strips Sitefinity's volatile ``?sfvrsn=...`` query string so CMS metadata
    re-saves never mint duplicate comment IDs for the same PDF.
    """
    if document_url:
        path = urlparse(document_url).path.lstrip("/").lower()
        for prefix in (
            "pcaob-dev/docs/default-source/rulemaking/",
            "docs/default-source/rulemaking/",
        ):
            if path.startswith(prefix):
                path = path[len(prefix) :]
                break
        if path:
            return f"{docket_id}::{path}"
    digest = hashlib.sha1(
        f"{comment_round or ''}|{comment_number or ''}|{author or ''}|{organization or ''}".encode()
    ).hexdigest()[:16]
    return f"{docket_id}::row::{digest}"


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
    link_class: str | None = None,
    content_type: str | None = None,
    magic: bytes | None = None,
) -> str | None:
    """Resolve document format from magic bytes, HTTP ``Content-Type``, URL path, or CSS class."""
    if magic and magic.startswith(b"%PDF-"):
        return "pdf"
    if content_type:
        ct = content_type.split(";", 1)[0].strip().lower()
        if ct == "application/pdf":
            return "pdf"
        if ct in {"text/html", "application/xhtml+xml"}:
            return "html"
        if ct == "text/plain":
            return "txt"
    ext = _url_extension(url)
    if ext:
        return ext
    if link_class and "with-pdf" in link_class.lower():
        return "pdf"
    return None


def is_terminal_status(status: str | None) -> bool:
    return (status or "").strip().lower() in TERMINAL_STATUSES


# --------------------------------------------------------------------------- #
# Page parsers (pure functions over HTML)
# --------------------------------------------------------------------------- #


def _extract_main(page: str) -> str:
    m = re.search(r"<main\b[^>]*>(.*?)</main>", page, _FLAGS)
    return m.group(1) if m else page


def _split_main_and_nav(main_html: str) -> tuple[str, str]:
    """Return ``(content_html, left_nav_html)`` from a PCAOB two-column docket page."""
    nav_m = re.search(r'<nav\b[^>]*\bclass="[^"]*\bsection-nav\b[^"]*"[^>]*>(.*?)</nav>', main_html, _FLAGS)
    nav_html = nav_m.group(1) if nav_m else ""
    left_idx = main_html.find("rail-content-region--left-nav")
    content_html = main_html[:left_idx] if left_idx > 0 else main_html
    return content_html, nav_html


def parse_dockets_index(
    page: str,
    *,
    page_url: str = BASE_URL + DOCKETS_INDEX_PATH,
) -> list[dict[str, Any]]:
    """Parse ``/about/rules-rulemaking/rulemaking-dockets`` into index entries."""
    if not page or not page.strip():
        raise PcaobParseError(f"empty rulemaking dockets index page: {page_url}")

    main = _extract_main(page)
    listing_m = re.search(r'<div\b[^>]*\bclass="[^"]*\bdocket-listing\b[^"]*"[^>]*>(.*?)</div>', main, _FLAGS)
    search_html = listing_m.group(1) if listing_m else main
    table_m = re.search(r"<table\b[^>]*>(.*?)</table>", search_html, _FLAGS)
    if not table_m:
        raise PcaobParseError(f"rulemaking dockets index missing table: {page_url}")

    table_html = table_m.group(1)
    tbody_m = re.search(r"<tbody[^>]*>(.*?)</tbody>", table_html, _FLAGS)
    body_html = tbody_m.group(1) if tbody_m else table_html

    entries: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for tr_m in re.finditer(r"<tr\b[^>]*>(.*?)</tr>", body_html, _FLAGS):
        tds = [m.group(1) for m in re.finditer(r"<td\b[^>]*>(.*?)</td>", tr_m.group(1), _FLAGS)]
        if len(tds) < 3:
            continue
        a_m = re.search(r"<a\b([^>]*)>(.*?)</a>", tds[0], _FLAGS)
        if not a_m:
            continue
        docket_url = _abs_url(_extract_attr(a_m.group(1), "href"), base=page_url)
        if not docket_url:
            continue
        raw_num = _strip(a_m.group(2))
        docket_id, docket_number = canonicalize_docket_id(raw_num, docket_url)
        if docket_id in seen_ids:
            continue
        seen_ids.add(docket_id)

        entries.append(
            {
                "docket_id": docket_id,
                "docket_number": docket_number,
                "title": _or_none(_strip(tds[1])),
                "status": _or_none(_strip(tds[2])),
                "docket_url": docket_url,
            }
        )

    if not entries:
        raise PcaobParseError(f"rulemaking dockets index parsed zero dockets: {page_url}")
    return entries


@dataclass(frozen=True)
class ParsedPcaobDocket:
    """Result of parsing one PCAOB docket detail page."""

    docket_id: str
    docket_number: str | None
    title: str | None
    status: str | None
    release_numbers: list[str]
    sec_file_numbers: list[str]
    sec_release_numbers: list[str]
    sec_approval_date: str | None
    first_release_date: str | None
    latest_release_date: str | None
    releases: list[dict[str, Any]]
    docket_url: str
    comments_url: str | None
    comments_urls: list[str]
    comment_subpages: list[tuple[str, str]]  # [(url, link_label), ...]


def _parse_releases_table(table_html: str, *, page_url: str) -> list[dict[str, Any]]:
    tbody_m = re.search(r"<tbody[^>]*>(.*?)</tbody>", table_html, _FLAGS)
    body_html = tbody_m.group(1) if tbody_m else table_html
    rows: list[dict[str, Any]] = []
    for tr_m in re.finditer(r"<tr\b[^>]*>(.*?)</tr>", body_html, _FLAGS):
        tds = [m.group(1) for m in re.finditer(r"<td\b[^>]*>(.*?)</td>", tr_m.group(1), _FLAGS)]
        if len(tds) < 2:
            continue
        rel_num = normalize_release_number(_strip(tds[0]))
        description = _or_none(_strip(tds[1]))
        rel_date = parse_pcaob_date(_strip(tds[2])) if len(tds) >= 3 else None

        rel_url: str | None = None
        for cell in (tds[0], tds[1]):
            a_m = re.search(r"<a\b([^>]*)>", cell, _FLAGS)
            if a_m:
                rel_url = _abs_url(_extract_attr(a_m.group(1), "href"), base=page_url)
                if rel_url:
                    break

        if not (rel_num or description or rel_url):
            continue
        rows.append(
            {
                "release_number": rel_num,
                "description": description,
                "date": rel_date,
                "url": rel_url,
            }
        )
    return rows


def parse_docket_page(
    page: str,
    *,
    docket_url: str,
    docket_id: str | None = None,
    docket_number: str | None = None,
    index_title: str | None = None,
    index_status: str | None = None,
) -> ParsedPcaobDocket:
    """Parse a PCAOB rulemaking docket detail page."""
    if not page or not page.strip():
        raise PcaobParseError(f"empty docket detail page: {docket_url}")

    main = _extract_main(page)
    content_html, nav_html = _split_main_and_nav(main)

    # 1. Header title & metadata (<dl class="article-detail__metadata">).
    h1_m = re.search(r"<h1\b[^>]*>(.*?)</h1>", content_html, _FLAGS)
    h1_text = _strip(h1_m.group(1)) if h1_m else ""
    if not docket_id:
        num_m = re.match(r"^\s*Docket\s+(?:No\.?\s*)?(\d+)\b", h1_text, re.IGNORECASE)
        docket_id, docket_number = canonicalize_docket_id(num_m.group(1) if num_m else None, docket_url)

    cleaned_h1 = _or_none(_DOCKET_PREFIX_RE.sub("", h1_text))
    title = _or_none(index_title) or cleaned_h1

    status = _or_none(index_status)
    sec_release_numbers: list[str] = []
    sec_dates: list[str] = []

    dl_m = re.search(
        r'<dl\b[^>]*\bclass="[^"]*\barticle-detail__metadata\b[^"]*"[^>]*>(.*?)</dl>', content_html, _FLAGS
    )
    if dl_m:
        dl_html = dl_m.group(1)
        for pair_m in re.finditer(r"<dt\b[^>]*>(.*?)</dt>\s*<dd\b[^>]*>(.*?)</dd>", dl_html, _FLAGS):
            dt_label = _strip(pair_m.group(1)).lower().rstrip(":")
            dd_html = pair_m.group(2)
            dd_text = _strip(dd_html)
            if "docket status" in dt_label and dd_text:
                status = dd_text
            elif "sec action" in dt_label and dd_text:
                sec_release_numbers.extend(extract_sec_release_numbers(dd_text))
                for href_m in re.finditer(r'\bhref="([^"]+)"', dd_html, re.IGNORECASE):
                    sec_release_numbers.extend(extract_sec_release_numbers(html.unescape(href_m.group(1))))
                for dt_m in _MONTH_DATE_RE.finditer(dd_text):
                    parsed_d = parse_pcaob_date(dt_m.group(0))
                    if parsed_d:
                        sec_dates.append(parsed_d)

    if not h1_text and not dl_m and "<table" not in content_html.lower():
        raise PcaobParseError(f"docket detail page missing header/metadata/tables: {docket_url}")

    # 2. Releases and Rule Filings table.
    # Handles both the standard Sitefinity widget (<div class="...releases-rule-filings...">)
    # and rich-text Kendo tables (e.g. Dockets 055 and 041) by checking table column headers.
    releases: list[dict[str, Any]] = []
    rel_div_m = re.search(
        r'<div\b[^>]*\bclass="[^"]*\breleases-rule-filings\b[^"]*"[^>]*>(.*?)</div>',
        content_html,
        _FLAGS,
    )
    if rel_div_m:
        tbl_m = re.search(r"<table\b[^>]*>(.*?)</table>", rel_div_m.group(1), _FLAGS)
        if tbl_m:
            releases = _parse_releases_table(tbl_m.group(1), page_url=docket_url)

    if not releases:
        for tbl_m in re.finditer(r"<table\b[^>]*>(.*?)</table>", content_html, _FLAGS):
            tbl_html = tbl_m.group(1)
            ths = [_strip(m.group(1)).lower() for m in re.finditer(r"<th\b[^>]*>(.*?)</th>", tbl_html, _FLAGS)]
            if any("release or rule filing" in h or "release no" in h for h in ths):
                releases = _parse_releases_table(tbl_html, page_url=docket_url)
                if releases:
                    break

    release_numbers: list[str] = []
    sec_file_numbers: list[str] = []
    release_dates: list[str] = []

    for rel in releases:
        rno = rel.get("release_number")
        rdesc = (rel.get("description") or "").lower()
        rurl = rel.get("url") or ""
        rdate = rel.get("date")
        if rdate:
            release_dates.append(rdate)
        if rno:
            if _PCAOB_RELEASE_RE.match(rno):
                release_numbers.append(rno.upper())
            elif _FORM_19B4_RE.match(rno):
                sec_file_numbers.append(f"PCAOB-{rno.upper()}")
            elif "19b-4" in rdesc or "19-b4" in rdesc:
                sec_file_numbers.append(f"PCAOB-{rno.upper()}" if not rno.upper().startswith("PCAOB-") else rno.upper())
            else:
                release_numbers.append(rno.upper())
        # Some withdrawn filings link directly to sec.gov/files/rules/pcaob/.../34-102399.pdf.
        rhost = (urlparse(rurl).hostname or "").lower()
        if rhost == "sec.gov" or rhost.endswith(".sec.gov"):
            sec_release_numbers.extend(extract_sec_release_numbers(rurl))

    release_numbers = _dedupe_preserve(release_numbers)
    sec_file_numbers = _dedupe_preserve(sec_file_numbers)
    sec_release_numbers = _dedupe_preserve(sec_release_numbers)

    first_release_date = min(release_dates) if release_dates else None
    latest_release_date = max(release_dates) if release_dates else None
    sec_approval_date = max(sec_dates) if sec_dates else None

    # 3. Discover ALL comment-letter / public-meeting-statement subpages from side menu.
    self_key = _canonical_url_key(docket_url)
    docket_path_prefix = urlparse(docket_url).path.rstrip("/").lower() + "/"
    comment_subpages: list[tuple[str, str]] = []
    seen_sub_keys: set[str] = set()

    def _add_subpage(raw_href: str | None, label: str) -> None:
        abs_u = _abs_url(raw_href, base=docket_url)
        if not abs_u:
            return
        parsed_u = urlparse(abs_u)
        if parsed_u.netloc.lower() not in {"pcaobus.org", "www.pcaobus.org"}:
            return
        path_l = parsed_u.path.lower().rstrip("/")
        if not path_l.startswith(DOCKETS_INDEX_PATH + "/"):
            return
        if "open-for-public-comment" in path_l or "typical-path" in path_l:
            return
        # Accept only child pages under this docket or explicitly comment/statement subpages.
        if not (path_l.startswith(docket_path_prefix) or "comment" in path_l or "statement" in path_l):
            return
        key = _canonical_url_key(abs_u)
        if key == self_key or key in seen_sub_keys:
            return
        seen_sub_keys.add(key)
        comment_subpages.append((abs_u, label or "Comment Letters"))

    if nav_html:
        # Exclude the parent docket title link (<div class="section-nav__title">...</div>).
        sub_nav_html = re.sub(
            r'<div\b[^>]*\bclass="[^"]*\bsection-nav__title\b[^"]*"[^>]*>.*?</div>',
            "",
            nav_html,
            flags=_FLAGS,
        )
        for a_m in re.finditer(r"<a\b([^>]*)>(.*?)</a>", sub_nav_html, _FLAGS):
            _add_subpage(_extract_attr(a_m.group(1), "href"), _strip(a_m.group(2)))
    else:
        # Fallback: scan main content for subpage links nested under this docket's path.
        for a_m in re.finditer(r"<a\b([^>]*)>(.*?)</a>", content_html, _FLAGS):
            href = _extract_attr(a_m.group(1), "href")
            abs_u = _abs_url(href, base=docket_url)
            if abs_u and urlparse(abs_u).path.lower().startswith(docket_path_prefix):
                _add_subpage(abs_u, _strip(a_m.group(2)))

    # Prefer comment-letters before public-meeting-statements in deterministic order.
    comment_subpages.sort(key=lambda pair: (0 if "comment" in pair[0].lower() else 1, pair[0]))
    comments_urls = [u for u, _ in comment_subpages]
    comments_url = comments_urls[0] if comments_urls else None

    return ParsedPcaobDocket(
        docket_id=docket_id,
        docket_number=docket_number,
        title=title,
        status=status,
        release_numbers=release_numbers,
        sec_file_numbers=sec_file_numbers,
        sec_release_numbers=sec_release_numbers,
        sec_approval_date=sec_approval_date,
        first_release_date=first_release_date,
        latest_release_date=latest_release_date,
        releases=releases,
        docket_url=docket_url,
        comments_url=comments_url,
        comments_urls=comments_urls,
        comment_subpages=comment_subpages,
    )


def parse_comments_page(
    page: str,
    *,
    comments_url: str,
    docket_id: str,
    docket_number: str | None,
    default_round: str = "Comment Letters",
) -> list[dict[str, Any]]:
    """Parse a PCAOB ``Comment Letters`` or ``Public Meeting Statements`` page.

    Supports single-round and multi-round comment pages (preserving the section
    heading in ``comment_round`` for each table) as well as the 4-column
    ``Public Meeting Statements`` layout (``Name | Title | Organization | Date``).
    """
    if not page or not page.strip():
        raise PcaobParseError(f"empty comments page: {comments_url}")

    main = _extract_main(page)
    content_html, _ = _split_main_and_nav(main)

    tokens = re.findall(r"<(h[2-4]|table)\b[^>]*>(.*?)</\1>", content_html, _FLAGS)
    tables_found = [tok for tok in tokens if tok[0].lower() == "table"]
    if not tables_found:
        if any(kw in content_html.lower() for kw in ("comment letters", "public meeting statements", "docket")):
            return []
        raise PcaobParseError(f"comments page missing comment table: {comments_url}")

    current_round = normalize_comment_round(default_round, fallback=default_round)
    records: list[dict[str, Any]] = []
    seen_ids: dict[str, int] = {}

    for tag, inner in tokens:
        if tag.lower().startswith("h"):
            heading_text = _strip(inner)
            if heading_text:
                current_round = normalize_comment_round(heading_text, fallback=default_round)
            continue

        ths = [_strip(m.group(1)).lower() for m in re.finditer(r"<th\b[^>]*>(.*?)</th>", inner, _FLAGS)]
        if any("release or rule filing" in h for h in ths):
            continue
        is_meeting_table = (len(ths) >= 4 and "name" in ths[0] and "title" in ths[1] and "organization" in ths[2]) or (
            "public-meeting-statements" in comments_url.lower() and not (ths and "no." in ths[0])
        )

        tbody_m = re.search(r"<tbody[^>]*>(.*?)</tbody>", inner, _FLAGS)
        body_html = tbody_m.group(1) if tbody_m else inner

        for tr_m in re.finditer(r"<tr\b[^>]*>(.*?)</tr>", body_html, _FLAGS):
            tr_html = tr_m.group(1)
            tds = [m.group(1) for m in re.finditer(r"<td\b[^>]*>(.*?)</td>", tr_html, _FLAGS)]
            if len(tds) < 3:
                continue

            if is_meeting_table:
                # Layout: Name | Title | Organization | Date
                name_text = _strip(tds[0])
                title_text = _strip(tds[1])
                author = _or_none(
                    f"{name_text}, {title_text}" if (name_text and title_text) else (name_text or title_text)
                )
                organization = _or_none(_strip(tds[2]))
                comment_date = parse_pcaob_date(_strip(tds[3])) if len(tds) >= 4 else None
                comment_number: int | None = None

                doc_url: str | None = None
                link_class: str | None = None
                a_m = re.search(r"<a\b([^>]*)>", tr_html, _FLAGS)
                if a_m:
                    doc_url = _abs_url(_extract_attr(a_m.group(1), "href"), base=comments_url)
                    link_class = _extract_attr(a_m.group(1), "class")
            else:
                # Standard layout: No. | Author | Company/Organization | Date
                num_text = _strip(tds[0])
                num_m = _DIGITS_RE.search(num_text)
                comment_number = int(num_m.group(1)) if num_m else None
                author = _or_none(_strip(tds[1]))
                organization = _or_none(_strip(tds[2]))
                comment_date = parse_pcaob_date(_strip(tds[3])) if len(tds) >= 4 else None

                doc_url = None
                link_class = None
                a_m = re.search(r"<a\b([^>]*)>", tds[0], _FLAGS) or re.search(r"<a\b([^>]*)>", tr_html, _FLAGS)
                if a_m:
                    doc_url = _abs_url(_extract_attr(a_m.group(1), "href"), base=comments_url)
                    link_class = _extract_attr(a_m.group(1), "class")

            if not (doc_url or author or organization):
                continue

            fmt = infer_document_format(doc_url, link_class=link_class)
            cid = make_comment_id(
                docket_id,
                doc_url,
                comment_round=current_round,
                comment_number=comment_number,
                author=author,
                organization=organization,
            )
            if cid in seen_ids:
                seen_ids[cid] += 1
                cid = f"{cid}::{seen_ids[cid]}"
            else:
                seen_ids[cid] = 1

            records.append(
                {
                    "kind": "comment",
                    "comment_id": cid,
                    "docket_id": docket_id,
                    "docket_number": docket_number,
                    "comment_number": comment_number,
                    "comment_round": current_round,
                    "author": author,
                    "organization": organization,
                    "comment_date": comment_date,
                    "comments_url": comments_url,
                    "document_url": doc_url,
                    "document_format": fmt,
                    "text_content": None,
                    "text_extraction_status": None,
                }
            )

    return records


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


class PcaobRulemakingsClient:
    """Politely rate-limited HTTP client for ``pcaobus.org`` and ``assets.pcaobus.org``."""

    def __init__(
        self,
        *,
        user_agent: str | None = None,
        delay: float | None = None,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = httpx.Client(
            headers={"User-Agent": resolve_user_agent(user_agent), "Accept-Encoding": "gzip, deflate"},
            timeout=_TIMEOUT,
            follow_redirects=True,
            transport=transport,
        )
        self._delay = resolve_request_delay(delay)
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
            except httpx.HTTPStatusError as exc:
                code = exc.response.status_code
                if code < 500 and code != 429:
                    raise PcaobUnavailable(f"{url}: HTTP {code}") from exc
                last = exc
            except httpx.HTTPError as exc:
                last = exc
            if attempt < _MAX_RETRIES:
                backoff = min(2**attempt * 5, 120)
                logger.warning(
                    "PCAOB: {} failed ({}), attempt {}/{}, retrying in {}s",
                    url,
                    last,
                    attempt,
                    _MAX_RETRIES,
                    backoff,
                )
                self._sleep(backoff)
        raise PcaobUnavailable(f"{url}: giving up after {_MAX_RETRIES} attempts: {last}") from last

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


class StoredDocket(NamedTuple):
    """Subset of a stored ``pcaob_rulemakings`` row used for incremental decisions."""

    docket_number: str | None
    status: str | None
    latest_release_date: str | None
    docket_url: str
    comments_urls: tuple[str, ...]


class PendingPcaobDocument(NamedTuple):
    """A stored ``pcaob_comments`` row whose body text has not yet been extracted."""

    comment_id: str
    docket_id: str
    docket_number: str | None
    comment_number: int | None
    comment_round: str | None
    author: str | None
    organization: str | None
    comment_date: str | None
    comments_url: str | None
    document_url: str
    document_format: str | None


@dataclass
class PcaobKnownState:
    """What the prior ``pcaob_rulemakings`` and ``pcaob_comments`` tables hold."""

    dockets: dict[str, StoredDocket] = field(default_factory=dict)
    comment_ids: set[str] = field(default_factory=set)
    pending_documents: list[PendingPcaobDocument] = field(default_factory=list)


PdfExtractor = Callable[[bytes], tuple[str | None, str]]


class PcaobRulemakingsReader(Reader):
    """Resumable, time-bounded crawler for PCAOB rulemaking dockets and public comments.

    Three phases run within the time budget:

    1. **Rulemaking dockets index & detail pages:** fetches the live index of
       all ~61 dockets, refreshes active/recent/status-changed dockets, and
       backfills unvisited historical dockets (newest first).
    2. **Comment letter & public meeting statement pages:** refreshes comment
       pages for active/recent/status-changed dockets and backfills unvisited
       historical subpages discovered on each docket page (handling 404s cleanly).
    3. **Comment PDF text extraction:** with remaining budget, fetches pending
       comment PDFs newest-first from ``assets.pcaobus.org`` and extracts plain
       text via ``pdf_extractor``.
    """

    def __init__(
        self,
        *,
        client: PcaobRulemakingsClient | None = None,
        known: PcaobKnownState | None = None,
        state: dict[str, Any] | None = None,
        deadline: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        today: date | None = None,
        pdf_extractor: PdfExtractor | None = None,
        max_dockets: int | None = None,
        max_comment_pages: int | None = None,
        max_document_fetches: int | None = None,
    ) -> None:
        self._owns_client = client is None
        self.client = client or PcaobRulemakingsClient()
        self.known = known or PcaobKnownState()
        prior = state or {}
        self.dockets_crawled: set[str] = set(prior.get("dockets_crawled") or ())
        self.comment_pages_crawled: set[str] = set(prior.get("comment_pages_crawled") or ())
        self.deadline = deadline
        self._clock = clock
        self.today = today or date.today()
        self._pdf_extractor = pdf_extractor
        self._max_dockets = max_dockets
        self._max_comment_pages = max_comment_pages
        self._max_document_fetches = max_document_fetches

        self.error: PcaobUnavailable | None = None
        self.parse_failures: list[str] = []
        self.pages = 0
        self.documents_fetched = 0

        self._session_dockets: dict[str, ParsedPcaobDocket] = {}
        self._active_docket_ids: set[str] = set()
        self._seen_comment_ids: set[str] = set(self.known.comment_ids)
        self._new_pending_docs: list[PendingPcaobDocument] = []

    def export_state(self) -> dict[str, Any]:
        return {
            "dockets_crawled": sorted(self.dockets_crawled),
            "comment_pages_crawled": sorted(self.comment_pages_crawled),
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
            logger.info("PCAOB: {} returned 404/410 ({})", label, url_or_path)
            return None
        self.pages += 1
        try:
            return parse(html_doc, final_url)
        except PcaobParseError as exc:
            logger.warning("PCAOB: could not parse {}: {}", label, exc)
            self.parse_failures.append(label)
            return None

    def _is_active_docket(
        self,
        docket_id: str,
        *,
        status: str | None,
        latest_release_date: str | None,
        prior_status: str | None = None,
    ) -> bool:
        if not is_terminal_status(status):
            return True
        if prior_status is not None and (prior_status or "").strip().lower() != (status or "").strip().lower():
            return True
        if latest_release_date:
            cutoff = (self.today - timedelta(days=ACTIVE_REFRESH_DAYS)).isoformat()
            if latest_release_date >= cutoff:
                return True
        return False

    def _crawl_dockets(self) -> Iterator[dict[str, Any]]:
        index_entries = self._fetch_and_parse(
            "rulemaking-dockets index",
            DOCKETS_INDEX_PATH,
            lambda doc, url: parse_dockets_index(doc, page_url=url),
        )
        if not index_entries:
            return

        # Index is already newest-first (docket-059 down to docket-001, plus bylaws/interim-standards).
        fetched_dockets = 0
        for entry in index_entries:
            if not self._time_left():
                return
            docket_id = entry["docket_id"]
            stored = self.known.dockets.get(docket_id)
            prior_status = stored.status if stored else None
            prior_latest = stored.latest_release_date if stored else None

            is_active = self._is_active_docket(
                docket_id,
                status=entry.get("status"),
                latest_release_date=prior_latest,
                prior_status=prior_status,
            )
            if is_active:
                self._active_docket_ids.add(docket_id)

            needs_fetch = is_active or (docket_id not in self.dockets_crawled) or (stored is None)
            if not needs_fetch:
                continue
            if self._max_dockets is not None and fetched_dockets >= self._max_dockets:
                continue

            parsed = self._fetch_and_parse(
                f"docket {docket_id}",
                entry["docket_url"],
                lambda doc, final_url, e=entry: parse_docket_page(
                    doc,
                    docket_url=final_url,
                    docket_id=e["docket_id"],
                    docket_number=e["docket_number"],
                    index_title=e["title"],
                    index_status=e["status"],
                ),
            )
            fetched_dockets += 1
            if parsed is None:
                continue

            if self._is_active_docket(
                docket_id,
                status=parsed.status,
                latest_release_date=parsed.latest_release_date,
                prior_status=prior_status,
            ):
                self._active_docket_ids.add(docket_id)

            self._session_dockets[docket_id] = parsed
            self.dockets_crawled.add(docket_id)
            yield {
                "kind": "rulemaking",
                "docket_id": parsed.docket_id,
                "docket_number": parsed.docket_number,
                "title": parsed.title,
                "status": parsed.status,
                "release_numbers": parsed.release_numbers,
                "sec_file_numbers": parsed.sec_file_numbers,
                "sec_release_numbers": parsed.sec_release_numbers,
                "sec_approval_date": parsed.sec_approval_date,
                "first_release_date": parsed.first_release_date,
                "latest_release_date": parsed.latest_release_date,
                "releases": parsed.releases,
                "docket_url": parsed.docket_url,
                "comments_url": parsed.comments_url,
                "comments_urls": parsed.comments_urls,
            }

    def _comment_page_candidates(self) -> list[tuple[str, str, str | None, str, str | None, bool]]:
        """Return deduplicated ``(url, docket_id, docket_number, default_round, sort_date, is_active)``."""
        by_key: dict[str, tuple[str, str, str | None, str, str | None, bool]] = {}

        def _consider(
            url: str,
            docket_id: str,
            docket_number: str | None,
            label: str,
            sort_date: str | None,
            is_active: bool,
        ) -> None:
            key = _canonical_url_key(url)
            if key not in by_key:
                by_key[key] = (url, docket_id, docket_number, label, sort_date, is_active)
            elif is_active and not by_key[key][5]:
                prev = by_key[key]
                by_key[key] = (prev[0], prev[1], prev[2], prev[3], sort_date or prev[4], True)

        for did, pd in self._session_dockets.items():
            is_active = did in self._active_docket_ids
            for sub_url, sub_label in pd.comment_subpages:
                _consider(sub_url, did, pd.docket_number, sub_label, pd.latest_release_date, is_active)

        for did, sd in self.known.dockets.items():
            if did in self._session_dockets:
                continue
            is_active = did in self._active_docket_ids or self._is_active_docket(
                did, status=sd.status, latest_release_date=sd.latest_release_date
            )
            for sub_url in sd.comments_urls:
                label = (
                    "Public Meeting Statements" if "public-meeting-statements" in sub_url.lower() else "Comment Letters"
                )
                _consider(sub_url, did, sd.docket_number, label, sd.latest_release_date, is_active)

        priority: list[tuple[str, str, str | None, str, str | None, bool]] = []
        backfill: list[tuple[str, str, str | None, str, str | None, bool]] = []
        for item in by_key.values():
            url = item[0]
            if item[5]:
                priority.append(item)
            elif url not in self.comment_pages_crawled:
                backfill.append(item)

        priority.sort(key=lambda t: (t[4] or "", t[1], t[0]), reverse=True)
        backfill.sort(key=lambda t: (t[4] or "", t[1], t[0]), reverse=True)
        return priority + backfill

    def _crawl_comment_pages(self) -> Iterator[dict[str, Any]]:
        crawled = 0
        for sub_url, docket_id, docket_number, default_round, _sort_date, _is_active in self._comment_page_candidates():
            if not self._time_left():
                return
            if self._max_comment_pages is not None and crawled >= self._max_comment_pages:
                return

            rows = self._fetch_and_parse(
                f"comments {docket_id} ({default_round})",
                sub_url,
                lambda doc, final_url, did=docket_id, dnum=docket_number, dr=default_round: parse_comments_page(
                    doc,
                    comments_url=final_url,
                    docket_id=did,
                    docket_number=dnum,
                    default_round=dr,
                ),
            )
            crawled += 1
            if rows is None:
                continue

            self.comment_pages_crawled.add(sub_url)
            for c in rows:
                cid = c["comment_id"]
                is_new = cid not in self._seen_comment_ids
                self._seen_comment_ids.add(cid)
                if is_new and c.get("document_url"):
                    self._new_pending_docs.append(self._to_pending(c))
                yield c

    @staticmethod
    def _to_pending(comment: dict[str, Any]) -> PendingPcaobDocument:
        return PendingPcaobDocument(
            comment_id=comment["comment_id"],
            docket_id=comment["docket_id"],
            docket_number=comment.get("docket_number"),
            comment_number=comment.get("comment_number"),
            comment_round=comment.get("comment_round"),
            author=comment.get("author"),
            organization=comment.get("organization"),
            comment_date=comment.get("comment_date"),
            comments_url=comment.get("comments_url"),
            document_url=comment["document_url"],
            document_format=comment.get("document_format"),
        )

    def _crawl_comment_documents(self) -> Iterator[dict[str, Any]]:
        by_id: dict[str, PendingPcaobDocument] = {}
        for doc in self.known.pending_documents:
            by_id[doc.comment_id] = doc
        for doc in self._new_pending_docs:
            by_id[doc.comment_id] = doc

        # Newest dockets and newest comment dates first so recent rulemakings get full text immediately.
        queue = sorted(
            by_id.values(),
            key=lambda d: (d.docket_id, d.comment_date or "", d.comment_id),
            reverse=True,
        )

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
                data, content_type, reason = self.client.get_document(doc.document_url)
                self.documents_fetched += 1
                resolved_fmt = (
                    infer_document_format(
                        doc.document_url,
                        content_type=content_type,
                        magic=data[:8] if data else None,
                    )
                    or fmt
                )
                if data is None:
                    text, status = None, reason or "error"
                elif resolved_fmt in TEXT_FORMATS:
                    text, status = extract_html_or_txt_comment(data, resolved_fmt)
                elif resolved_fmt in PDF_FORMATS and self._pdf_extractor is not None:
                    text, status = self._pdf_extractor(data)
                else:
                    text, status = None, "unsupported"

            yield {
                "kind": "comment",
                "comment_id": doc.comment_id,
                "docket_id": doc.docket_id,
                "docket_number": doc.docket_number,
                "comment_number": doc.comment_number,
                "comment_round": doc.comment_round,
                "author": doc.author,
                "organization": doc.organization,
                "comment_date": doc.comment_date,
                "comments_url": doc.comments_url,
                "document_url": doc.document_url,
                "document_format": resolved_fmt,
                "text_content": text,
                "text_extraction_status": status,
            }

    def iter_records(self) -> Iterator[dict[str, Any]]:
        try:
            yield from self._crawl_dockets()
            yield from self._crawl_comment_pages()
            yield from self._crawl_comment_documents()
        except PcaobUnavailable as exc:
            logger.error("PCAOB: crawl stopped early: {}", exc)
            self.error = exc
        finally:
            if self._owns_client:
                self.client.close()
        logger.info(
            "PCAOB: {} pages, {} comment docs ({} requests), {} dockets crawled, "
            "{} comment pages crawled, {} parse failures",
            self.pages,
            self.documents_fetched,
            self.client.requests,
            len(self.dockets_crawled),
            len(self.comment_pages_crawled),
            len(self.parse_failures),
        )
