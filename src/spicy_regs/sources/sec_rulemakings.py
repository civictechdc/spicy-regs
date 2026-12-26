"""SEC rulemaking and public-comment reader (sec.gov).

The Securities and Exchange Commission does not participate in regulations.gov;
its proposed/final rules, ex-parte meeting memos, staff studies, form-letter
tallies, and public comments live on ``www.sec.gov`` under
``/rules-regulations/rulemaking-activity`` and each rule's ``View Received
Comments`` page.

Two operational constraints shape this module:

* **SEC Fair Access Policy.** Automated clients must send a descriptive
  ``User-Agent`` in the SEC-documented ``OrgName email@domain`` format (plain
  text without parentheses or URLs — SEC's WAF rejects parenthesized bot UAs
  with HTTP 403) and stay well below 10 requests/second. We default to
  :data:`CRAWL_DELAY_S` (0.3 s ≈ 3.3 req/s) and read an optional
  ``SEC_USER_AGENT`` override at runtime.
* **No HTML parser dependency.** As in :mod:`spicy_regs.sources.va_townhall`,
  all parsing uses stdlib :mod:`html.parser` and :mod:`re`.

The reader is incremental and time-bounded so a nightly job both stays current
on active rulemakings and steadily backfills historical rules, comment tables,
and comment letter text across runs via persisted state.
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

BASE_URL = "https://www.sec.gov"
ACTIVITY_PATH = "/rules-regulations/rulemaking-activity"

#: Plain SEC Fair Access format (no parentheses or URLs). Override via ``SEC_USER_AGENT``.
DEFAULT_USER_AGENT = "CivicTechDC contact@civictechdc.org"

#: Polite pacing well under SEC's 10 req/s Fair Access limit (~3.3 req/s).
CRAWL_DELAY_S = 0.3

#: Refresh comments on rulemakings whose latest issue_date is within this window.
ACTIVE_REFRESH_DAYS = 180

#: Cap individual comment document fetches to avoid OOM on giant attachments.
MAX_COMMENT_BYTES = 10 * 1024 * 1024

#: Extensions we know how to extract plain text from.
TEXT_FORMATS = frozenset({"htm", "html", "txt"})
PDF_FORMATS = frozenset({"pdf"})

_TIMEOUT = httpx.Timeout(60.0, connect=20.0)
_MAX_RETRIES = 4
_FLAGS = re.IGNORECASE | re.DOTALL

_T = TypeVar("_T")


class SecUnavailable(RuntimeError):
    """sec.gov could not be reached (or kept throttling) after retries."""


class SecParseError(ValueError):
    """A non-empty sec.gov page did not have the expected Drupal markup."""


# --------------------------------------------------------------------------- #
# Text, date, and URL helpers
# --------------------------------------------------------------------------- #

_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")
_SCRIPT_STYLE_RE = re.compile(r"(?is)<(script|style)\b.*?</\1>")
_BLANK_LINES_RE = re.compile(r"\n\s*\n+")
_ISO_DATE_RE = re.compile(r"(?<!\d)(\d{4}-\d{2}-\d{2})(?!\d)")
_AP_DATE_RE = re.compile(
    r"\b(Jan\.?|Feb\.?|Mar\.?|March|Apr\.?|April|May|June?|July?|Aug\.?|Sept?\.?|Oct\.?|Nov\.?|Dec\.?)"
    r"\s+(\d{1,2}),\s*(\d{4})\b",
    re.IGNORECASE,
)
_MONTHS = {
    "jan": 1,
    "feb": 2,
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
    "sep": 9,
    "sept": 9,
    "oct": 10,
    "nov": 11,
    "dec": 12,
}
_RIN_RE = re.compile(r"\b(\d{4})\s*-\s*([A-Z0-9]{4})\b", re.IGNORECASE)
_FR_DOC_PATTERNS = (
    re.compile(r"/documents/\d{4}/\d{2}/\d{2}/([A-Za-z0-9-]+)", re.IGNORECASE),
    re.compile(r"/public-inspection/([A-Za-z0-9-]+)", re.IGNORECASE),
    re.compile(r"/[da]/([A-Za-z0-9-]+)", re.IGNORECASE),
)
_FORM_LETTER_LABEL_RE = re.compile(
    r"^(?:(?:letter\s+)?type\s+)?([A-Za-z0-9_-]+)\s*[:\-]\s*([\d,]+)\b",
    re.IGNORECASE,
)
_FORM_LETTER_HREF_RE = re.compile(r"type([a-z0-9]+)\.[a-z0-9]+$", re.IGNORECASE)


def _strip(fragment: str | None) -> str:
    if not fragment:
        return ""
    text = html.unescape(_TAG_RE.sub(" ", _SCRIPT_STYLE_RE.sub(" ", fragment)))
    return _WS_RE.sub(" ", text).strip()


def _or_none(value: str | None) -> str | None:
    cleaned = (value or "").strip()
    return cleaned or None


class _TextExtractor(HTMLParser):
    """Plain text from an HTML fragment, preserving paragraph breaks and dropping scripts."""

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
    """Convert an HTML comment or overview fragment to clean plain text."""
    parser = _TextExtractor()
    parser.feed(fragment)
    parser.close()
    lines = [_WS_RE.sub(" ", line.replace("\xa0", " ")).strip() for line in "".join(parser.parts).split("\n")]
    return _BLANK_LINES_RE.sub("\n\n", "\n".join(lines)).strip()


def parse_sec_date(value: str | None) -> str | None:
    """Parse an ISO timestamp/date or AP-style SEC date (e.g. ``Sept. 29, 2026``) to ``YYYY-MM-DD``."""
    if not value:
        return None
    m = _ISO_DATE_RE.search(value)
    if m:
        return m.group(1)
    m = _AP_DATE_RE.search(value)
    if m:
        month = _MONTHS.get(m.group(1).rstrip(".").lower())
        if month is not None:
            try:
                return date(int(m.group(3)), month, int(m.group(2))).isoformat()
            except ValueError:
                return None
    return None


def _abs_url(href: str | None, *, base: str = BASE_URL) -> str | None:
    if not href:
        return None
    cleaned = html.unescape(href.strip())
    if not cleaned:
        return None
    return urljoin(base, cleaned)


def _strip_fragment(url: str) -> str:
    return url.split("#", 1)[0]


def _extract_time_or_date(fragment: str | None) -> str | None:
    if not fragment:
        return None
    m = re.search(r'<time\b[^>]*\bdatetime="([^"]+)"', fragment, re.IGNORECASE)
    if m:
        parsed = parse_sec_date(m.group(1))
        if parsed:
            return parsed
    return parse_sec_date(_strip(fragment))


def _extract_fr_doc_number(fr_url: str | None) -> str | None:
    """Extract the Federal Register document number from a federalregister.gov URL."""
    if not fr_url:
        return None
    parsed = urlparse(fr_url)
    if "federalregister.gov" not in parsed.netloc.lower():
        return None
    for pat in _FR_DOC_PATTERNS:
        m = pat.search(parsed.path)
        if m:
            return m.group(1).upper()
    return None


def _normalize_file_number(raw: str | None) -> str | None:
    if not raw:
        return None
    parts = [p.strip().upper() for p in re.split(r"[,;]+", raw) if p.strip()]
    if not parts:
        return None
    seen: list[str] = []
    for part in parts:
        if part not in seen:
            seen.append(part)
    return ", ".join(seen)


def _dedupe_preserve(items: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        cleaned = item.strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            out.append(cleaned)
    return out


def make_rulemaking_id(
    file_number: str | None,
    release_numbers: list[str],
    rule_url: str,
) -> str:
    """Build a deterministic primary key for one SEC rulemaking.

    Uses the normalized SEC file number when present (stable across Proposed ->
    Final transitions even when the rule's URL path changes), falling back to
    the first release number for non-S7 rules, and finally the URL path slug.
    """
    norm_fn = _normalize_file_number(file_number)
    if norm_fn:
        return norm_fn
    if release_numbers:
        return release_numbers[0].strip().upper()
    path = urlparse(rule_url).path.strip("/")
    prefix = "rules-regulations/"
    if path.lower().startswith(prefix):
        path = path[len(prefix) :]
    return path or rule_url


def make_comment_id(
    rulemaking_id: str,
    document_url: str | None,
    *,
    date_received: str | None = None,
    letter_type: str | None = None,
    commenter_name: str | None = None,
) -> str:
    """Build a deterministic primary key for one individual SEC comment row."""
    if document_url:
        path = urlparse(document_url).path.lstrip("/").lower()
        if path.startswith("comments/"):
            path = path[len("comments/") :]
        if path:
            return f"{rulemaking_id}::{path}"
    digest = hashlib.sha1(f"{date_received or ''}|{letter_type or ''}|{commenter_name or ''}".encode()).hexdigest()[:16]
    return f"{rulemaking_id}::row::{digest}"


def _doc_format(document_url: str | None) -> str | None:
    if not document_url:
        return None
    path = urlparse(document_url).path
    if "." not in path.rsplit("/", 1)[-1]:
        return None
    ext = path.rsplit(".", 1)[-1].strip().lower()
    return ext if ext and len(ext) <= 10 and ext.isalnum() else None


def _extract_attr(tag_open: str, name: str) -> str | None:
    m = re.search(rf'\b{name}\s*=\s*"([^"]*)"', tag_open, re.IGNORECASE)
    if m:
        return html.unescape(m.group(1))
    m = re.search(rf"\b{name}\s*=\s*'([^']*)'", tag_open, re.IGNORECASE)
    if m:
        return html.unescape(m.group(1))
    return None


def _class_attr_re(token: str) -> str:
    """Regex fragment matching an HTML ``class="..."`` attribute containing exact CSS class ``token``."""
    return rf'\bclass="(?:[^"]*\s)?{re.escape(token)}(?:\s[^"]*)?"'


def _extract_div_block(page: str, class_token: str) -> str | None:
    """Return the outer HTML of the first ``<div>`` whose class list contains ``class_token``."""
    pattern = re.compile(rf"<div\b[^>]*{_class_attr_re(class_token)}[^>]*>", re.IGNORECASE)
    m = pattern.search(page)
    if not m:
        return None
    return _balanced_block(page, m.start(), "div")


def _balanced_block(html_text: str, start: int, tag: str) -> str:
    """Return balanced ``<tag ...>...</tag>`` starting at ``start``."""
    token_re = re.compile(rf"<(/?){tag}\b[^>]*>", re.IGNORECASE)
    depth = 0
    for m in token_re.finditer(html_text, start):
        if m.group(1) == "/":
            depth -= 1
            if depth == 0:
                return html_text[start : m.end()]
        else:
            if not m.group(0).rstrip().endswith("/>"):
                depth += 1
    return html_text[start:]


def _parse_pagination(fragment: str) -> tuple[int | None, int | None]:
    """Extract ``(next_page, last_page)`` 0-indexed page integers from a USWDS pagination nav."""
    nav_m = re.search(rf"<nav\b[^>]*{_class_attr_re('usa-pagination')}[^>]*>(.*?)</nav>", fragment, _FLAGS)
    if not nav_m:
        return None, None
    nav = nav_m.group(1)
    next_page: int | None = None
    last_page: int | None = None
    max_page: int | None = None
    for a_m in re.finditer(r"<a\b([^>]*)>", nav, _FLAGS):
        attrs = a_m.group(1)
        href = _extract_attr(attrs, "href") or ""
        page_m = re.search(r"[?&]page=(\d+)", href)
        if not page_m:
            continue
        page_num = int(page_m.group(1))
        max_page = page_num if max_page is None else max(max_page, page_num)
        cls_tokens = set((_extract_attr(attrs, "class") or "").lower().split())
        rel = (_extract_attr(attrs, "rel") or "").lower()
        if "usa-pagination__next-page" in cls_tokens or rel == "next":
            next_page = page_num
        if "usa-pagination__last-page" in cls_tokens:
            last_page = page_num
    return next_page, last_page if last_page is not None else max_page


# --------------------------------------------------------------------------- #
# Page parsers (pure functions over HTML)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class ActivityRow:
    """One row from ``/rules-regulations/rulemaking-activity``."""

    rule_url: str
    file_number: str | None
    title: str | None
    division_office: str | None
    status: str | None
    issue_date: str | None
    release_numbers: tuple[str, ...]
    rulemaking_id: str


def parse_activity_page(page: str) -> tuple[list[ActivityRow], int | None, int | None]:
    """Parse one page of ``/rules-regulations/rulemaking-activity``."""
    if not page or not page.strip():
        raise SecParseError("empty rulemaking-activity page")
    table_m = re.search(r'<table\b[^>]*class="[^"]*\bviews-view-table\b[^"]*"[^>]*>(.*?)</table>', page, _FLAGS)
    if not table_m:
        raise SecParseError("rulemaking-activity: missing views-view-table")
    tbody_m = re.search(r"<tbody[^>]*>(.*?)</tbody>", table_m.group(1), _FLAGS)
    body = tbody_m.group(1) if tbody_m else table_m.group(1)

    rows: list[ActivityRow] = []
    for tr_m in re.finditer(r"<tr\b[^>]*>(.*?)</tr>", body, _FLAGS):
        tr = tr_m.group(1)
        if "<th" in tr.lower() and "<td" not in tr.lower():
            continue

        cells: dict[str, str] = {}
        for td_m in re.finditer(r"<td\b([^>]*)>(.*?)</td>", tr, _FLAGS):
            cls_tokens = set((_extract_attr(td_m.group(1), "class") or "").split())
            content = td_m.group(2)
            for key in (
                "views-field-field-publish-date",
                "views-field-field-release-file-number",
                "views-field-nothing-1",
                "views-field-nothing",
            ):
                if key in cls_tokens:
                    cells[key] = content

        status_cell = cells.get("views-field-nothing", "")
        link_m = re.search(
            rf"<a\b([^>]*{_class_attr_re('info-button')}[^>]*)>(.*?)</a>",
            status_cell,
            _FLAGS,
        )
        if not link_m:
            continue
        href = _extract_attr(link_m.group(1), "href")
        abs_href = _abs_url(href)
        if not abs_href:
            continue
        rule_url = _strip_fragment(abs_href)
        link_inner = link_m.group(2)

        issue_date = _extract_time_or_date(cells.get("views-field-field-publish-date"))
        file_number = _normalize_file_number(_strip(cells.get("views-field-field-release-file-number")))

        rm_cell = cells.get("views-field-nothing-1", "")
        div_m = re.search(r'<div\b[^>]*class="[^"]*\bdivision\b[^"]*"[^>]*>(.*?)</div>', rm_cell, _FLAGS)
        division_office = _or_none(_strip(div_m.group(1))) if div_m else None
        title_raw = re.sub(r'<div\b[^>]*class="[^"]*\bdivision\b[^"]*"[^>]*>.*?</div>', "", rm_cell, flags=_FLAGS)
        title = _or_none(_strip(title_raw))
        if not title:
            nt_m = re.search(
                r'<div\b[^>]*class="[^"]*\bregulation-node-title\b[^"]*"[^>]*>(.*?)</div>', link_inner, _FLAGS
            )
            title = _or_none(_strip(nt_m.group(1))) if nt_m else None

        top_m = re.search(r'<span\b[^>]*class="[^"]*\binfo-button__top\b[^"]*"[^>]*>(.*?)</span>', link_inner, _FLAGS)
        status = _or_none(_strip(top_m.group(1))) if top_m else None

        rel_block_m = re.search(
            r'<span\b[^>]*class="[^"]*\bregulation-node-release-number\b[^"]*"[^>]*>(.*?)</span>\s*</div>',
            link_inner,
            _FLAGS,
        )
        release_numbers: list[str] = []
        if rel_block_m:
            rel_text = _strip(rel_block_m.group(1))
            release_numbers = _dedupe_preserve([p.strip() for p in re.split(r"[,;]+", rel_text) if p.strip()])

        rulemaking_id = make_rulemaking_id(file_number, release_numbers, rule_url)
        rows.append(
            ActivityRow(
                rule_url=rule_url,
                file_number=file_number,
                title=title,
                division_office=division_office,
                status=status,
                issue_date=issue_date,
                release_numbers=tuple(release_numbers),
                rulemaking_id=rulemaking_id,
            )
        )

    next_page, last_page = _parse_pagination(page)
    return rows, next_page, last_page


def _iter_field_blocks(article_html: str) -> Iterator[tuple[str, str | None, str]]:
    """Yield ``(field_class_str, label_or_none, block_html)`` for Drupal ``field--name-*`` divs."""
    pattern = re.compile(r'<div\b[^>]*\bclass="([^"]*\bfield--name-[^"]*)"[^>]*>', re.IGNORECASE)
    for m in pattern.finditer(article_html):
        block = _balanced_block(article_html, m.start(), "div")
        label_m = re.search(r'<div\b[^>]*class="[^"]*\bfield__label\b[^"]*"[^>]*>(.*?)</div>', block, _FLAGS)
        label = _or_none(_strip(label_m.group(1))) if label_m else None
        yield m.group(1), label, block


def _field_items(block_html: str) -> list[str]:
    """Extract cleaned text values of ``.field__item`` divs within a Drupal field block."""
    items: list[str] = []
    # Remove label div before extracting items.
    cleaned = re.sub(r'<div\b[^>]*class="[^"]*\bfield__label\b[^"]*"[^>]*>.*?</div>', "", block_html, flags=_FLAGS)
    item_re = re.compile(r'<div\b[^>]*class="[^"]*\bfield__item\b[^"]*"[^>]*>', re.IGNORECASE)
    matches = list(item_re.finditer(cleaned))
    if not matches:
        return items
    # Skip the outer container itself if it carries field__item (single-value fields have class="field ... field__item").
    for m in matches:
        if m.start() == 0 and len(matches) > 1:
            continue
        inner = _balanced_block(cleaned, m.start(), "div")
        # Strip outer <div ...> and closing </div>.
        val = _or_none(_strip(inner))
        if val:
            items.append(val)
    return items


def _parse_regulation_article(article_html: str, *, is_current: bool) -> dict[str, Any]:
    """Parse one ``<article class="node node--type-regulation ...">`` block."""
    file_numbers: list[str] = []
    release_numbers: list[str] = []
    rins: list[str] = []
    rule_type: str | None = None
    issue_date: str | None = None
    fr_publish_date: str | None = None
    effective_date: str | None = None
    release_pdf_url: str | None = None
    fr_url: str | None = None
    action_title: str | None = None
    action_overview: str | None = None

    for cls, label, block in _iter_field_blocks(article_html):
        label_lower = (label or "").lower()
        if "field--name-field-file-number" in cls:
            for item in _field_items(block):
                for part in re.split(r"[,;]+", item):
                    if part.strip():
                        file_numbers.append(part.strip().upper())
        elif "field--name-field-rule-type" in cls:
            items = _field_items(block)
            if items:
                rule_type = items[0]
        elif "field--name-field-release-number" in cls:
            # SEC Drupal reuses field--name-field-release-number for accordion "Title" blocks!
            if label_lower == "title":
                items = _field_items(block)
                if items:
                    action_title = items[0]
            else:
                for item in _field_items(block):
                    for part in re.split(r"[,;]+", item):
                        if part.strip():
                            release_numbers.append(part.strip())
        elif "field--name-field-publish-date" in cls:
            issue_date = _extract_time_or_date(block) or issue_date
        elif "field--name-field-federal-register-publish-d" in cls:
            fr_publish_date = _extract_time_or_date(block) or fr_publish_date
        elif "field--name-field-rin" in cls:
            for item in _field_items(block):
                found = _RIN_RE.findall(item)
                if found:
                    rins.extend(f"{prefix}-{suffix.upper()}" for prefix, suffix in found)
                elif item:
                    rins.append(re.sub(r"\s+", "", item).upper())
        elif "field--name-field-effective-date" in cls:
            # Preserve date text (may be ISO date or prose like "180 Days After ...").
            parsed_time = None
            t_m = re.search(r'<time\b[^>]*\bdatetime="([^"]+)"', block, re.IGNORECASE)
            if t_m:
                parsed_time = parse_sec_date(t_m.group(1))
            if parsed_time:
                effective_date = parsed_time
            else:
                items = _field_items(block)
                if items:
                    effective_date = parse_sec_date(items[0]) or items[0]
        elif "field--name-field-release-file" in cls:
            href_m = re.search(r'<a\b[^>]*\bhref="([^"]+)"', block, re.IGNORECASE)
            if href_m:
                release_pdf_url = _abs_url(href_m.group(1))
        elif "field--name-field-federal-register-version" in cls:
            href_m = re.search(r'<a\b[^>]*\bhref="([^"]+)"', block, re.IGNORECASE)
            if href_m:
                fr_url = _abs_url(href_m.group(1))
        elif "field--name-field-releases-overview" in cls:
            cleaned = re.sub(r'<div\b[^>]*class="[^"]*\bfield__label\b[^"]*"[^>]*>.*?</div>', "", block, flags=_FLAGS)
            action_overview = _or_none(html_to_text(cleaned))

    return {
        "is_current": is_current,
        "rule_type": rule_type,
        "title": action_title,
        "file_numbers": _dedupe_preserve(file_numbers),
        "release_numbers": _dedupe_preserve(release_numbers),
        "issue_date": issue_date,
        "fr_publish_date": fr_publish_date,
        "effective_date": effective_date,
        "rins": _dedupe_preserve(rins),
        "release_pdf_url": release_pdf_url,
        "fr_url": fr_url,
        "fr_document_number": _extract_fr_doc_number(fr_url),
        "overview": action_overview,
    }


def parse_rule_page(
    page: str,
    rule_url: str,
    *,
    activity_hint: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Parse an individual SEC rule page into a structured rulemaking record."""
    if not page or not page.strip():
        raise SecParseError(f"empty rule page: {rule_url}")
    main_m = re.search(r"<main\b[^>]*>(.*?)</main>", page, _FLAGS)
    content = main_m.group(1) if main_m else page

    if not any(
        marker in content
        for marker in ("node--type-rule", "node--type-regulation", "page-title__heading", "side-details")
    ):
        raise SecParseError(f"rule page missing expected SEC rule markers: {rule_url}")

    hint = activity_hint or {}
    h1_m = re.search(r'<h1\b[^>]*class="[^"]*\bpage-title__heading\b[^"]*"[^>]*>(.*?)</h1>', content, _FLAGS)
    title = (_or_none(_strip(h1_m.group(1))) if h1_m else None) or hint.get("title")

    cat_m = re.search(r'<div\b[^>]*class="[^"]*\bpage-title___page-category\b[^"]*"[^>]*>(.*?)</div>', content, _FLAGS)
    status = (_or_none(_strip(cat_m.group(1))) if cat_m else None) or hint.get("status")

    comments_url: str | None = None
    cr_block = _extract_div_block(content, "field--name-field-comments-received")
    if cr_block:
        href_m = re.search(r'<a\b[^>]*\bhref="([^"]+)"', cr_block, re.IGNORECASE)
        if href_m:
            comments_url = _abs_url(href_m.group(1), base=rule_url)

    overview: str | None = None
    ov_block = _extract_div_block(content, "rule-overview")
    if ov_block:
        ov_cleaned = re.sub(r"<h[1-6]\b[^>]*>.*?</h[1-6]>", "", ov_block, count=1, flags=_FLAGS)
        overview = _or_none(html_to_text(ov_cleaned))

    last_updated: str | None = None
    mod_block = _extract_div_block(content, "date-modified")
    if mod_block:
        last_updated = parse_sec_date(_strip(mod_block))

    # Extract all regulation articles (current right-rail + prior-action accordions).
    article_re = re.compile(r"<article\b([^>]*\bnode--type-regulation\b[^>]*)>", re.IGNORECASE)
    current_action: dict[str, Any] | None = None
    prior_actions: list[dict[str, Any]] = []
    for m in article_re.finditer(content):
        cls = (_extract_attr(m.group(1), "class") or "").lower()
        block = _balanced_block(content, m.start(), "article")
        is_current = "node--view-mode-details" in cls
        parsed = _parse_regulation_article(block, is_current=is_current)
        if is_current and current_action is None:
            current_action = parsed
        else:
            prior_actions.append(parsed)

    # Try to enrich accordion prior actions with their accordion button label (e.g. "Proposed Rule (34-105655)").
    button_labels = [
        _strip(bm.group(1))
        for bm in re.finditer(
            r'<button\b[^>]*class="[^"]*\busa-accordion__button\b[^"]*"[^>]*>(.*?)</button>',
            content,
            _FLAGS,
        )
        if "more in this section" not in bm.group(1).lower()
    ]
    for idx, act in enumerate(prior_actions):
        if not act["rule_type"] and idx < len(button_labels):
            label_type = re.sub(r"\s*\([^)]*\)\s*$", "", button_labels[idx]).strip()
            if label_type:
                act["rule_type"] = label_type

    ordered_actions: list[dict[str, Any]] = []
    if current_action is not None:
        ordered_actions.append(current_action)
    ordered_actions.extend(prior_actions)

    all_file_numbers: list[str] = []
    all_releases: list[str] = []
    all_rins: list[str] = []
    all_fr_docs: list[str] = []
    for act in ordered_actions:
        all_file_numbers.extend(act["file_numbers"])
        all_releases.extend(act["release_numbers"])
        all_rins.extend(act["rins"])
        if act["fr_document_number"]:
            all_fr_docs.append(act["fr_document_number"])

    if hint.get("file_number"):
        for part in re.split(r"[,;]+", str(hint["file_number"])):
            if part.strip():
                all_file_numbers.append(part.strip().upper())
    for rel in hint.get("release_numbers") or ():
        if rel:
            all_releases.append(str(rel))

    file_numbers = _dedupe_preserve(all_file_numbers)
    file_number = ", ".join(file_numbers) if file_numbers else None
    release_numbers = _dedupe_preserve(all_releases)
    rins = _dedupe_preserve(all_rins)
    fr_document_numbers = _dedupe_preserve(all_fr_docs)

    issue_date = (current_action or {}).get("issue_date") or hint.get("issue_date")
    if not issue_date:
        dates = [a["issue_date"] for a in ordered_actions if a.get("issue_date")]
        issue_date = max(dates) if dates else None

    fr_publish_date = (current_action or {}).get("fr_publish_date")
    if not fr_publish_date:
        fr_dates = [a["fr_publish_date"] for a in ordered_actions if a.get("fr_publish_date")]
        fr_publish_date = max(fr_dates) if fr_dates else None

    effective_date = (current_action or {}).get("effective_date")
    if not effective_date:
        for act in ordered_actions:
            if act.get("effective_date"):
                effective_date = act["effective_date"]
                break

    if not status and current_action and current_action.get("rule_type"):
        status = current_action["rule_type"]
    if not overview:
        for act in ordered_actions:
            if act.get("overview"):
                overview = act["overview"]
                break

    rulemaking_id = make_rulemaking_id(file_number, release_numbers, rule_url)

    compact_actions = [
        {
            "is_current": act["is_current"],
            "rule_type": act["rule_type"],
            "release_numbers": act["release_numbers"],
            "issue_date": act["issue_date"],
            "fr_publish_date": act["fr_publish_date"],
            "effective_date": act["effective_date"],
            "rins": act["rins"],
            "release_pdf_url": act["release_pdf_url"],
            "fr_url": act["fr_url"],
            "fr_document_number": act["fr_document_number"],
        }
        for act in ordered_actions
    ]

    return {
        "kind": "rulemaking",
        "rulemaking_id": rulemaking_id,
        "file_number": file_number,
        "title": title,
        "overview": overview,
        "status": status,
        "division_office": hint.get("division_office"),
        "issue_date": issue_date,
        "fr_publish_date": fr_publish_date,
        "effective_date": effective_date,
        "last_updated": last_updated,
        "rin": rins[0] if rins else None,
        "rins": rins,
        "release_numbers": release_numbers,
        "fr_document_numbers": fr_document_numbers,
        "actions": compact_actions,
        "rule_url": _strip_fragment(rule_url),
        "comments_url": comments_url,
    }


@dataclass(frozen=True)
class ParsedCommentsPage:
    """Result of parsing one page of an SEC ``View Received Comments`` view."""

    comments: list[dict[str, Any]]
    form_letters: list[dict[str, Any]]
    next_page: int | None
    last_page: int | None


def _parse_form_letters_block(
    block: str,
    *,
    rulemaking_id: str,
    file_number: str | None,
    comments_url: str,
) -> list[dict[str, Any]]:
    tbody_m = re.search(r"<tbody[^>]*>(.*?)</tbody>", block, _FLAGS)
    body = tbody_m.group(1) if tbody_m else block
    out: list[dict[str, Any]] = []
    for tr_m in re.finditer(r"<tr\b[^>]*>(.*?)</tr>", body, _FLAGS):
        tr = tr_m.group(1)
        a_m = re.search(r"<a\b([^>]*)>(.*?)</a>", tr, _FLAGS)
        if not a_m:
            continue
        href = _extract_attr(a_m.group(1), "href")
        doc_url = _abs_url(href, base=comments_url)
        label = _strip(a_m.group(2))
        m = _FORM_LETTER_LABEL_RE.match(label)
        if m:
            letter_code = m.group(1).upper()
            count = int(m.group(2).replace(",", ""))
        else:
            href_m = _FORM_LETTER_HREF_RE.search(doc_url or "")
            letter_code = href_m.group(1).upper() if href_m else re.sub(r"[^A-Za-z0-9]+", "_", label).strip("_").upper()
            digits_m = re.search(r"(\d[\d,]*)", label)
            count = int(digits_m.group(1).replace(",", "")) if digits_m else 1
        if not letter_code:
            continue
        out.append(
            {
                "kind": "comment",
                "comment_id": f"{rulemaking_id}::form_letter::{letter_code}",
                "rulemaking_id": rulemaking_id,
                "file_number": file_number,
                "date_received": None,
                "letter_type": "Form Letter",
                "release_number": None,
                "commenter_name": f"Form Letter Type {letter_code}",
                "form_letter_type": letter_code,
                "submission_count": count,
                "document_url": doc_url,
                "document_format": _doc_format(doc_url),
                "text_content": None,
                "text_extraction_status": None,
            }
        )
    return out


def parse_comments_page(
    page: str,
    *,
    rulemaking_id: str,
    file_number: str | None,
    comments_url: str,
) -> ParsedCommentsPage:
    """Parse one page of an SEC ``View Received Comments`` listing (3-col or 4-col)."""
    if not page or not page.strip():
        raise SecParseError(f"empty comments page: {comments_url}")

    form_block = _extract_div_block(page, "view-comment-letters-display-form-letters")
    form_letters = (
        _parse_form_letters_block(
            form_block,
            rulemaking_id=rulemaking_id,
            file_number=file_number,
            comments_url=comments_url,
        )
        if form_block
        else []
    )

    main_view = _extract_div_block(page, "view-comment-letters-display")
    if main_view is None:
        if "node--type-comment-letter-page" in page or "view-empty" in page:
            return ParsedCommentsPage(comments=[], form_letters=form_letters, next_page=None, last_page=None)
        raise SecParseError(f"comments page missing view-comment-letters-display: {comments_url}")

    table_m = re.search(r'<table\b[^>]*class="[^"]*\bviews-view-table\b[^"]*"[^>]*>(.*?)</table>', main_view, _FLAGS)
    if not table_m:
        # Valid comments page with zero comments (e.g. brand-new proposal).
        return ParsedCommentsPage(comments=[], form_letters=form_letters, next_page=None, last_page=None)

    tbody_m = re.search(r"<tbody[^>]*>(.*?)</tbody>", table_m.group(1), _FLAGS)
    body = tbody_m.group(1) if tbody_m else table_m.group(1)

    comments: list[dict[str, Any]] = []
    for tr_m in re.finditer(r"<tr\b[^>]*>(.*?)</tr>", body, _FLAGS):
        tr = tr_m.group(1)
        if "<th" in tr.lower() and "<td" not in tr.lower():
            continue

        date_html: str | None = None
        type_html: str | None = None
        release_html: str | None = None
        commenter_html: str | None = None

        for td_m in re.finditer(r"<td\b([^>]*)>(.*?)</td>", tr, _FLAGS):
            cls_tokens = set((_extract_attr(td_m.group(1), "class") or "").split())
            inner = td_m.group(2)
            if "views-field-field-comment-date" in cls_tokens:
                date_html = inner
            elif any(t.startswith("views-field-field-comment-letter-type") for t in cls_tokens):
                type_html = inner
            elif "views-field-field-release-no" in cls_tokens:
                release_html = inner
            elif "views-field-nothing" in cls_tokens or "views-field-field-commenter" in cls_tokens:
                commenter_html = inner

        if commenter_html is None and date_html is None:
            continue

        date_received = _extract_time_or_date(date_html)
        letter_type = _or_none(_strip(type_html))
        release_number = _or_none(_strip(release_html))

        doc_url: str | None = None
        commenter_name: str | None = None
        if commenter_html:
            a_m = re.search(r"<a\b([^>]*)>(.*?)</a>", commenter_html, _FLAGS)
            if a_m:
                doc_url = _abs_url(_extract_attr(a_m.group(1), "href"), base=comments_url)
                commenter_name = _or_none(_strip(a_m.group(2)))
            if not commenter_name:
                commenter_name = _or_none(_strip(commenter_html))

        comment_id = make_comment_id(
            rulemaking_id,
            doc_url,
            date_received=date_received,
            letter_type=letter_type,
            commenter_name=commenter_name,
        )
        comments.append(
            {
                "kind": "comment",
                "comment_id": comment_id,
                "rulemaking_id": rulemaking_id,
                "file_number": file_number,
                "date_received": date_received,
                "letter_type": letter_type,
                "release_number": release_number,
                "commenter_name": commenter_name,
                "form_letter_type": None,
                "submission_count": 1,
                "document_url": doc_url,
                "document_format": _doc_format(doc_url),
                "text_content": None,
                "text_extraction_status": None,
            }
        )

    next_page, last_page = _parse_pagination(main_view)
    return ParsedCommentsPage(
        comments=comments,
        form_letters=form_letters,
        next_page=next_page,
        last_page=last_page,
    )


def extract_html_or_txt_comment(data: bytes, fmt: str) -> tuple[str | None, str]:
    """Decode and extract plain text from an HTML or plain-text SEC comment."""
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


def _is_sec_rate_limit(resp: httpx.Response) -> bool:
    if resp.status_code == 429:
        return True
    if resp.status_code == 403:
        snippet = resp.text[:1024].lower()
        return "rate threshold" in snippet or "request rate" in snippet
    return False


class SecRulemakingsClient:
    """Rate-limited HTTP client for ``www.sec.gov`` respecting SEC Fair Access."""

    def __init__(
        self,
        *,
        user_agent: str | None = None,
        delay: float = CRAWL_DELAY_S,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        ua = (user_agent or os.environ.get("SEC_USER_AGENT") or DEFAULT_USER_AGENT).strip()
        self._client = httpx.Client(
            headers={"User-Agent": ua, "Accept-Encoding": "gzip, deflate"},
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

    def _request_bytes(
        self,
        url_or_path: str,
        *,
        params: dict[str, Any] | None = None,
        max_bytes: int | None = None,
    ) -> tuple[bytes | None, str | None]:
        """Fetch URL bytes; returns ``(bytes, None)`` or ``(None, reason)`` for non-fatal 404/too_large."""
        url = url_or_path if url_or_path.startswith(("http://", "https://")) else urljoin(BASE_URL, url_or_path)
        last: Exception | None = None
        for attempt in range(1, _MAX_RETRIES + 1):
            self._wait()
            self.requests += 1
            try:
                if max_bytes is None:
                    resp = self._client.get(url, params=params)
                    if resp.status_code in (404, 410):
                        return None, "not_found"
                    if _is_sec_rate_limit(resp) or resp.status_code >= 500:
                        raise httpx.HTTPStatusError("retryable", request=resp.request, response=resp)
                    resp.raise_for_status()
                    return resp.content, None
                with self._client.stream("GET", url, params=params) as resp:
                    if resp.status_code in (404, 410):
                        return None, "not_found"
                    if resp.status_code == 429 or resp.status_code >= 500:
                        raise httpx.HTTPStatusError("retryable", request=resp.request, response=resp)
                    if resp.status_code == 403:
                        resp.read()
                        if _is_sec_rate_limit(resp):
                            raise httpx.HTTPStatusError("retryable", request=resp.request, response=resp)
                        resp.raise_for_status()
                    resp.raise_for_status()
                    cl = resp.headers.get("content-length")
                    if cl and cl.isdigit() and int(cl) > max_bytes:
                        return None, "too_large"
                    chunks: list[bytes] = []
                    total = 0
                    for chunk in resp.iter_bytes():
                        total += len(chunk)
                        if total > max_bytes:
                            return None, "too_large"
                        chunks.append(chunk)
                    return b"".join(chunks), None
            except httpx.HTTPStatusError as exc:
                code = exc.response.status_code
                if code < 500 and code != 429 and not _is_sec_rate_limit(exc.response):
                    raise SecUnavailable(f"{url}: HTTP {code}") from exc
                last = exc
            except httpx.HTTPError as exc:
                last = exc
            if attempt < _MAX_RETRIES:
                backoff = min(2**attempt * 5, 120)
                logger.warning(
                    "SEC: {} failed ({}), attempt {}/{}, retrying in {}s",
                    url,
                    last,
                    attempt,
                    _MAX_RETRIES,
                    backoff,
                )
                self._sleep(backoff)
        raise SecUnavailable(f"{url}: giving up after {_MAX_RETRIES} attempts: {last}") from last

    def get_text(self, url_or_path: str, *, params: dict[str, Any] | None = None) -> str | None:
        data, _ = self._request_bytes(url_or_path, params=params)
        if data is None:
            return None
        return data.decode("utf-8", errors="replace")

    def get_document(self, url: str, *, max_bytes: int = MAX_COMMENT_BYTES) -> tuple[bytes | None, str | None]:
        return self._request_bytes(url, max_bytes=max_bytes)


# --------------------------------------------------------------------------- #
# Known state & resumable Reader
# --------------------------------------------------------------------------- #


class StoredRulemaking(NamedTuple):
    """Subset of a stored ``sec_rulemakings`` row used for incremental decisions."""

    issue_date: str | None
    status: str | None
    release_numbers_json: str | None
    rule_url: str | None
    comments_url: str | None
    file_number: str | None
    division_office: str | None = None


class PendingDocument(NamedTuple):
    """A stored ``sec_comments`` row whose body text has not yet been extracted."""

    comment_id: str
    rulemaking_id: str
    file_number: str | None
    date_received: str | None
    letter_type: str | None
    release_number: str | None
    commenter_name: str | None
    form_letter_type: str | None
    submission_count: int
    document_url: str
    document_format: str | None


@dataclass
class SecKnownState:
    """What the prior ``sec_rulemakings`` and ``sec_comments`` tables hold."""

    rulemakings: dict[str, StoredRulemaking] = field(default_factory=dict)
    #: Stored comment_ids per rulemaking_id (used to stop comment-table refreshes early).
    comment_ids_by_rule: dict[str, set[str]] = field(default_factory=dict)
    #: Comments that still have ``text_extraction_status IS NULL`` and a ``document_url``.
    pending_documents: list[PendingDocument] = field(default_factory=list)


PdfExtractor = Callable[[bytes], tuple[str | None, str]]


class SecRulemakingsReader(Reader):
    """Resumable, time-bounded crawler for SEC rulemakings and public comments.

    Three phases run in priority order inside the run's time budget:

    1. **Rulemakings index & detail pages:** walks ``rulemaking-activity`` from
       page 0 until hitting an already-current page, then continues historical
       index backfill from ``state["activity_cursor"]``. Fetches each new or
       updated canonical rule page once to extract overview, RINs, Federal
       Register links, prior actions, and ``comments_url``.
    2. **Comment index tables:** refreshes active/recently-updated rulemakings
       (stopping as soon as a full page of already-stored ``comment_id``s is
       reached) and backfills older rulemakings' comment pages, persisting per-
       rulemaking page resume cursors in ``state["comment_page_cursors"]`` and
       completed rule IDs in ``state["comments_backfilled"]``.
    3. **Comment body text:** with any remaining budget, fetches comment letters
       and form-letter templates (form letters and HTML/TXT first, then PDFs)
       and extracts plain text.
    """

    def __init__(
        self,
        *,
        client: SecRulemakingsClient | None = None,
        known: SecKnownState | None = None,
        state: dict[str, Any] | None = None,
        deadline: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        today: date | None = None,
        pdf_extractor: PdfExtractor | None = None,
        max_activity_pages: int | None = None,
        max_comment_pages_per_rule: int | None = None,
        max_document_fetches: int | None = None,
    ) -> None:
        self._owns_client = client is None
        self.client = client or SecRulemakingsClient()
        self.known = known or SecKnownState()
        prior_state = state or {}
        self.activity_cursor: int = int(prior_state.get("activity_cursor", 0))
        self.activity_backfill_complete: bool = bool(prior_state.get("activity_backfill_complete", False))
        self.comments_backfilled: set[str] = set(prior_state.get("comments_backfilled") or ())
        self.comment_page_cursors: dict[str, int] = {
            str(k): int(v) for k, v in (prior_state.get("comment_page_cursors") or {}).items()
        }
        self.deadline = deadline
        self._clock = clock
        self.today = today or date.today()
        self._pdf_extractor = pdf_extractor
        self._max_activity_pages = max_activity_pages
        self._max_comment_pages_per_rule = max_comment_pages_per_rule
        self._max_document_fetches = max_document_fetches

        self.error: SecUnavailable | None = None
        self.parse_failures: list[str] = []
        self.pages = 0
        self.documents_fetched = 0

        self._touched_rules: dict[str, dict[str, Any]] = {}
        self._new_pending_docs: list[PendingDocument] = []
        self._seen_comment_ids: dict[str, set[str]] = {
            rid: set(cids) for rid, cids in self.known.comment_ids_by_rule.items()
        }

    def export_state(self) -> dict[str, Any]:
        return {
            "activity_cursor": self.activity_cursor,
            "activity_backfill_complete": self.activity_backfill_complete,
            "comments_backfilled": sorted(self.comments_backfilled),
            "comment_page_cursors": dict(sorted(self.comment_page_cursors.items())),
        }

    def _time_left(self) -> bool:
        return self.deadline is None or self._clock() < self.deadline

    def _fetch_and_parse(
        self,
        label: str,
        fetch: Callable[[], str | None],
        parse: Callable[[str], _T],
    ) -> _T | None:
        page = fetch()
        if page is None:
            return None
        self.pages += 1
        try:
            return parse(page)
        except SecParseError as exc:
            logger.warning("SEC: could not parse {}: {}", label, exc)
            self.parse_failures.append(label)
            return None

    def _rule_is_unchanged(self, row: ActivityRow) -> bool:
        stored = self.known.rulemakings.get(row.rulemaking_id)
        if stored is None:
            return False
        if stored.rule_url != row.rule_url:
            return False
        if row.issue_date and stored.issue_date:
            if row.issue_date > stored.issue_date:
                return False
            if row.issue_date == stored.issue_date and row.status and stored.status != row.status:
                return False
        elif row.issue_date and not stored.issue_date:
            return False
        if row.division_office and not stored.division_office:
            return False
        if row.release_numbers:
            if not stored.release_numbers_json:
                return False
            for rel in row.release_numbers:
                if rel not in stored.release_numbers_json:
                    return False
        return True

    def _merge_activity_hints(self, rows: list[ActivityRow]) -> list[dict[str, Any]]:
        """Collapse multiple release rows for the same rulemaking into one detail-fetch hint."""
        grouped: dict[str, dict[str, Any]] = {}
        order: list[str] = []
        for row in rows:
            existing = grouped.get(row.rulemaking_id)
            if existing is None:
                grouped[row.rulemaking_id] = {
                    "rulemaking_id": row.rulemaking_id,
                    "rule_url": row.rule_url,
                    "file_number": row.file_number,
                    "title": row.title,
                    "division_office": row.division_office,
                    "status": row.status,
                    "issue_date": row.issue_date,
                    "release_numbers": list(row.release_numbers),
                    "needs_fetch": not self._rule_is_unchanged(row),
                }
                order.append(row.rulemaking_id)
            else:
                if not existing["division_office"] and row.division_office:
                    existing["division_office"] = row.division_office
                if not existing["title"] and row.title:
                    existing["title"] = row.title
                for rel in row.release_numbers:
                    if rel not in existing["release_numbers"]:
                        existing["release_numbers"].append(rel)
                # Keep newest issue_date/status/rule_url if an out-of-order row is newer.
                if row.issue_date and (not existing["issue_date"] or row.issue_date > existing["issue_date"]):
                    existing["issue_date"] = row.issue_date
                    existing["status"] = row.status or existing["status"]
                    existing["rule_url"] = row.rule_url
                if not self._rule_is_unchanged(row):
                    existing["needs_fetch"] = True
        return [grouped[rid] for rid in order]

    def _fetch_rules_for_page(
        self,
        rows: list[ActivityRow],
        fetched_urls: set[str],
    ) -> tuple[list[dict[str, Any]], bool]:
        """Fetch detail pages for all new/updated rulemakings on one activity page.

        Returns ``(records, page_completed)`` where ``page_completed`` is False if
        the time budget expired mid-page (so the caller does not advance the cursor).
        """
        records: list[dict[str, Any]] = []
        hints = self._merge_activity_hints(rows)
        for hint in hints:
            if not hint["needs_fetch"] or hint["rule_url"] in fetched_urls:
                continue
            if not self._time_left():
                return records, False
            fetched_urls.add(hint["rule_url"])
            record = self._fetch_and_parse(
                f"rule {hint['rulemaking_id']}",
                lambda u=hint["rule_url"]: self.client.get_text(u),
                lambda html_doc, u=hint["rule_url"], h=hint: parse_rule_page(html_doc, u, activity_hint=h),
            )
            if record is not None:
                self._touched_rules[record["rulemaking_id"]] = record
                records.append(record)
        return records, True

    def _crawl_activity_head(
        self,
        visited_pages: set[int],
        fetched_urls: set[str],
        pages_counter: list[int],
    ) -> Iterator[dict[str, Any]]:
        """Phase 1a: refresh newest ``rulemaking-activity`` pages starting at page 0."""
        page_num = 0
        has_prior = bool(self.known.rulemakings)
        while self._time_left():
            if self._max_activity_pages is not None and pages_counter[0] >= self._max_activity_pages:
                return
            parsed = self._fetch_and_parse(
                f"rulemaking-activity?page={page_num}",
                lambda p=page_num: self.client.get_text(ACTIVITY_PATH, params={"page": p}),
                parse_activity_page,
            )
            visited_pages.add(page_num)
            pages_counter[0] += 1
            if parsed is None:
                return
            rows, next_page, _last_page = parsed
            records, completed = self._fetch_rules_for_page(rows, fetched_urls)
            yield from records
            if not completed:
                return
            if not self.activity_backfill_complete and page_num >= self.activity_cursor:
                if next_page is None or not rows:
                    self.activity_backfill_complete = True
                    self.activity_cursor = page_num
                else:
                    self.activity_cursor = next_page
            if not rows or next_page is None:
                self.activity_backfill_complete = True
                return
            # On a fresh run (no prior rules), stop head refresh after page 0 so active
            # comments get crawled before historical rule backfill runs.
            if not has_prior:
                return
            if all(self._rule_is_unchanged(r) for r in rows):
                return
            page_num = next_page

    def _crawl_activity_backfill(
        self,
        visited_pages: set[int],
        fetched_urls: set[str],
        pages_counter: list[int],
    ) -> Iterator[dict[str, Any]]:
        """Phase 1b: walk older ``rulemaking-activity`` pages from ``activity_cursor``."""
        while not self.activity_backfill_complete and self._time_left():
            if self._max_activity_pages is not None and pages_counter[0] >= self._max_activity_pages:
                return
            cursor = self.activity_cursor
            if cursor in visited_pages:
                self.activity_cursor = cursor + 1
                continue
            parsed = self._fetch_and_parse(
                f"rulemaking-activity?page={cursor}",
                lambda p=cursor: self.client.get_text(ACTIVITY_PATH, params={"page": p}),
                parse_activity_page,
            )
            visited_pages.add(cursor)
            pages_counter[0] += 1
            if parsed is None:
                return
            rows, next_page, _last_page = parsed
            records, completed = self._fetch_rules_for_page(rows, fetched_urls)
            yield from records
            if not completed:
                return
            if next_page is None or not rows:
                self.activity_backfill_complete = True
                return
            self.activity_cursor = next_page

    def _rule_catalog_for_comments(self, *, priority_only: bool) -> list[tuple[str, str | None, str, str | None, bool]]:
        """Return ``(rulemaking_id, file_number, comments_url, issue_date, is_priority)`` candidates."""
        cutoff = (self.today - timedelta(days=ACTIVE_REFRESH_DAYS)).isoformat()
        merged: dict[str, tuple[str | None, str, str | None, bool]] = {}
        for rid, stored in self.known.rulemakings.items():
            if not stored.comments_url:
                continue
            is_active = bool(stored.issue_date and stored.issue_date >= cutoff)
            merged[rid] = (stored.file_number, stored.comments_url, stored.issue_date, is_active)
        for rid, rec in self._touched_rules.items():
            if not rec.get("comments_url"):
                continue
            is_active = bool(rec.get("issue_date") and rec["issue_date"] >= cutoff)
            merged[rid] = (
                rec.get("file_number"),
                rec["comments_url"],
                rec.get("issue_date"),
                is_active or priority_only,
            )

        selected: list[tuple[str, str | None, str, str | None, bool]] = []
        for rid, (fn, curl, idate, is_prio) in merged.items():
            if priority_only:
                if is_prio:
                    selected.append((rid, fn, curl, idate, True))
            else:
                if rid not in self.comments_backfilled:
                    selected.append((rid, fn, curl, idate, False))

        selected.sort(key=lambda t: (t[3] or "", t[0]), reverse=True)
        return selected

    def _crawl_rule_comments(
        self,
        rulemaking_id: str,
        file_number: str | None,
        comments_url: str,
        *,
        is_refresh: bool,
    ) -> Iterator[dict[str, Any]]:
        known_ids = self._seen_comment_ids.setdefault(rulemaking_id, set())
        already_backfilled = rulemaking_id in self.comments_backfilled

        # On refresh of an already-backfilled rule, start at page 0 and stop once a page is all-known.
        # On an unfinished backfill, resume from the saved page cursor (or 0 if fresh).
        if is_refresh and already_backfilled:
            start_page = 0
            stop_on_known_page = True
        else:
            start_page = self.comment_page_cursors.get(rulemaking_id, 0)
            stop_on_known_page = False

        page_num = start_page
        pages_for_rule = 0
        completed = False

        while self._time_left():
            if self._max_comment_pages_per_rule is not None and pages_for_rule >= self._max_comment_pages_per_rule:
                break
            parsed = self._fetch_and_parse(
                f"comments {rulemaking_id} page {page_num}",
                lambda u=comments_url, p=page_num: self.client.get_text(u, params={"page": p} if p > 0 else None),
                lambda html_doc, rid=rulemaking_id, fn=file_number, u=comments_url: parse_comments_page(
                    html_doc,
                    rulemaking_id=rid,
                    file_number=fn,
                    comments_url=u,
                ),
            )
            pages_for_rule += 1
            if parsed is None:
                break

            if page_num == 0:
                for fl in parsed.form_letters:
                    cid = fl["comment_id"]
                    is_new = cid not in known_ids
                    known_ids.add(cid)
                    if is_new and fl.get("document_url"):
                        self._new_pending_docs.append(self._to_pending(fl))
                    yield fl

            new_on_page = 0
            for c in parsed.comments:
                cid = c["comment_id"]
                if cid not in known_ids:
                    known_ids.add(cid)
                    new_on_page += 1
                    if c.get("document_url"):
                        self._new_pending_docs.append(self._to_pending(c))
                    yield c

            if parsed.next_page is None or not parsed.comments:
                completed = True
                break
            if stop_on_known_page and new_on_page == 0:
                completed = True
                break

            page_num = parsed.next_page
            if not already_backfilled:
                self.comment_page_cursors[rulemaking_id] = page_num

        if completed and not already_backfilled:
            self.comments_backfilled.add(rulemaking_id)
            self.comment_page_cursors.pop(rulemaking_id, None)

    @staticmethod
    def _to_pending(comment: dict[str, Any]) -> PendingDocument:
        return PendingDocument(
            comment_id=comment["comment_id"],
            rulemaking_id=comment["rulemaking_id"],
            file_number=comment.get("file_number"),
            date_received=comment.get("date_received"),
            letter_type=comment.get("letter_type"),
            release_number=comment.get("release_number"),
            commenter_name=comment.get("commenter_name"),
            form_letter_type=comment.get("form_letter_type"),
            submission_count=int(comment.get("submission_count") or 1),
            document_url=comment["document_url"],
            document_format=comment.get("document_format"),
        )

    def _crawl_comment_texts(self) -> Iterator[dict[str, Any]]:
        # Deduplicate pending docs (new docs from this run + still-pending docs from prior table).
        by_id: dict[str, PendingDocument] = {}
        for doc in self.known.pending_documents:
            by_id[doc.comment_id] = doc
        for doc in self._new_pending_docs:
            by_id[doc.comment_id] = doc

        def _sort_key(d: PendingDocument) -> tuple[int, int, str, str]:
            # Priority: (1) form-letter templates, (2) fast HTML/TXT, (3) PDFs; newest date_received first.
            is_form = 0 if d.letter_type == "Form Letter" else 1
            fmt = (d.document_format or "").lower()
            fmt_rank = 0 if fmt in TEXT_FORMATS else (1 if fmt in PDF_FORMATS else 2)
            # Invert date_received string for descending sort using tuple key below.
            return (is_form, fmt_rank, d.date_received or "", d.comment_id)

        # Sort primarily ascending by (is_form, fmt_rank), secondarily descending by
        # (submission_count, date_received, comment_id) so largest form-letter campaigns
        # and newest comments get body text first.
        queue = sorted(
            by_id.values(),
            key=lambda d: (d.submission_count, d.date_received or "", d.comment_id),
            reverse=True,
        )
        queue.sort(key=lambda d: (_sort_key(d)[0], _sort_key(d)[1]))

        for doc in queue:
            if not self._time_left():
                return
            if self._max_document_fetches is not None and self.documents_fetched >= self._max_document_fetches:
                return

            fmt = (doc.document_format or "").lower()
            if fmt not in TEXT_FORMATS and not (fmt in PDF_FORMATS and self._pdf_extractor is not None):
                status = "unsupported"
                text = None
            else:
                data, reason = self.client.get_document(doc.document_url)
                self.documents_fetched += 1
                if data is None:
                    text, status = None, reason or "error"
                elif fmt in TEXT_FORMATS:
                    text, status = extract_html_or_txt_comment(data, fmt)
                elif fmt in PDF_FORMATS and self._pdf_extractor is not None:
                    text, status = self._pdf_extractor(data)
                else:
                    text, status = None, "unsupported"

            yield {
                "kind": "comment",
                "comment_id": doc.comment_id,
                "rulemaking_id": doc.rulemaking_id,
                "file_number": doc.file_number,
                "date_received": doc.date_received,
                "letter_type": doc.letter_type,
                "release_number": doc.release_number,
                "commenter_name": doc.commenter_name,
                "form_letter_type": doc.form_letter_type,
                "submission_count": doc.submission_count,
                "document_url": doc.document_url,
                "document_format": doc.document_format,
                "text_content": text,
                "text_extraction_status": status,
            }

    def iter_records(self) -> Iterator[dict[str, Any]]:
        visited_pages: set[int] = set()
        fetched_urls: set[str] = set()
        pages_counter = [0]
        refreshed_comment_rules: set[str] = set()
        try:
            # Phase 1a: refresh head of rulemaking-activity + fetch new/updated rule pages.
            yield from self._crawl_activity_head(visited_pages, fetched_urls, pages_counter)
            # Phase 2a: refresh comments on active / newly touched rules.
            for rid, fn, curl, _idate, _prio in self._rule_catalog_for_comments(priority_only=True):
                if not self._time_left():
                    break
                refreshed_comment_rules.add(rid)
                yield from self._crawl_rule_comments(rid, fn, curl, is_refresh=True)
            # Phase 1b: backfill older rulemaking-activity pages & their rule detail pages.
            yield from self._crawl_activity_backfill(visited_pages, fetched_urls, pages_counter)
            # Phase 2b: backfill comments on historical rules not yet fully crawled.
            for rid, fn, curl, _idate, _prio in self._rule_catalog_for_comments(priority_only=False):
                if not self._time_left():
                    break
                if rid in refreshed_comment_rules:
                    continue
                yield from self._crawl_rule_comments(rid, fn, curl, is_refresh=False)
            # Phase 3: extract comment letter / form-letter body text with remaining budget.
            yield from self._crawl_comment_texts()
        except SecUnavailable as exc:
            logger.error("SEC: crawl stopped early: {}", exc)
            self.error = exc
        finally:
            if self._owns_client:
                self.client.close()
        logger.info(
            "SEC: {} pages, {} comment docs ({} requests), activity_cursor={} (complete={}), "
            "{} comment backfills complete, {} parse failures",
            self.pages,
            self.documents_fetched,
            self.client.requests,
            self.activity_cursor,
            self.activity_backfill_complete,
            len(self.comments_backfilled),
            len(self.parse_failures),
        )
