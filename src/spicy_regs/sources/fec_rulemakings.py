"""OpenFEC rulemakings and rulemaking documents/comments reader.

The Federal Election Commission (FEC) does not participate in regulations.gov;
its rulemaking proceedings, Federal Register notices, petitions, public
comments, ex-parte communications, hearing transcripts, agenda documents, and
votes live in the FEC's Searchable Electronic Rulemaking System (SERS) and are
exposed via the official OpenFEC JSON endpoint:

    GET https://api.open.fec.gov/v1/rulemaking/search/

Operational constraints honored here:

* **OpenFEC API key reuse with ``DEMO_KEY`` fallback.** Resolves the first
  non-empty key from ``FEC_API_KEY``, ``DATA_GOV_API_KEY``, or
  ``REGULATIONS_GOV_API_KEY`` (matching :mod:`spicy_regs.sources.fec_committees`
  and GitHub Actions' ``_rollup.yml``), falling back to ``DEMO_KEY`` when unset.
  Fetching all ~185 rulemakings takes only ~4 API calls at ``hits_returned=50``.
  The API key is redacted from every log message and raised exception.
* **Polite pacing & backoff.** Respects OpenFEC rate limits (``DEMO_KEY`` is
  40 req/hr; a real ``api.data.gov`` key is 1,000 req/hr) and paces PDF
  downloads from ``www.fec.gov`` at :data:`FEC_PDF_DELAY_S` (``0.5`` s) with
  ``Retry-After`` / exponential backoff on HTTP 429 and 5xx.
* **Full document-tree flattening.** Walks each rulemaking's ``documents[]``,
  nested ``level_2_labels[].level_2_docs[]`` (including children under
  placeholder tier headers where top-level ``doc_id`` is ``null``),
  ``no_tier_documents[]``, and ``key_documents[]``, deduplicated by ``doc_id``.
* **Incremental PDF text extraction.** Within the caller's ``deadline``,
  downloads pending PDFs (prioritizing Public Comments and Federal Register
  Documents, newest rulemakings first) and extracts embedded text via the
  injected ``pdf_extractor`` callback.
"""

from __future__ import annotations

import html
import os
import re
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from html.parser import HTMLParser
from typing import Any, NamedTuple
from urllib.parse import urljoin, urlparse

import httpx
from loguru import logger

from spicy_regs.sources.base import Reader

API_BASE = "https://api.open.fec.gov/v1"
SEARCH_ENDPOINT = f"{API_BASE}/rulemaking/search/"
FEC_WEB_BASE = "https://www.fec.gov"

#: Env vars checked in order for an api.data.gov / OpenFEC key before falling back to DEMO_KEY.
API_KEY_ENV_VARS = (
    "FEC_API_KEY",
    "DATA_GOV_API_KEY",
    "REGULATIONS_GOV_API_KEY",
)
DEFAULT_API_KEY = "DEMO_KEY"

#: Number of rulemakings requested per OpenFEC ``/rulemaking/search/`` call (~4 calls for all ~185).
DEFAULT_HITS_RETURNED = 50

#: Polite pacing between OpenFEC API calls (real key vs DEMO_KEY) and PDF downloads on www.fec.gov.
FEC_API_DELAY_S = 0.5
FEC_DEMO_API_DELAY_S = 1.5
FEC_PDF_DELAY_S = 0.5

#: Cap individual PDF downloads to avoid OOM on giant rulemaking filings.
MAX_DOCUMENT_BYTES = 15 * 1024 * 1024

USER_AGENT = "spicy-regs/1.0 (+https://github.com/civictechdc/spicy-regs)"

TEXT_FORMATS = frozenset({"htm", "html", "txt"})
PDF_FORMATS = frozenset({"pdf"})

_TIMEOUT = httpx.Timeout(60.0, connect=20.0)
_MAX_RETRIES = 4
_MAX_PAGES = 200

_API_KEY_RE = re.compile(r"(api_key=)([^&\s'\"<>]+)", re.IGNORECASE)
_WS_RE = re.compile(r"\s+")
_BLANK_LINES_RE = re.compile(r"\n\s*\n+")

# Regulatory citation extractors (great join keys to federal_register / cfr_sections / unified_agenda).
_CFR_PARTS_RE = re.compile(
    r"\b(\d{1,2})\s+CFR\s+Parts?\s+((?:\d{1,4})(?:\s*(?:,|and|&)\s*\d{1,4})*)\b",
    re.IGNORECASE,
)
_CFR_SECTION_RE = re.compile(
    r"\b(\d{1,2})\s+CFR\s+(?:§+\s*|Sec(?:tion|\.)?\s*)?(\d{1,4})\.\d+",
    re.IGNORECASE,
)
_FR_CITE_RE = re.compile(r"\b(\d{2,3})\s+(?:FR|Fed\.?\s*Reg\.?)\s+(\d{1,6})\b", re.IGNORECASE)
_FR_HEADER_EVEN_RE = re.compile(
    r"(?:^|\n)\s*(\d{1,6})\s+Federal\s+Register\s*/\s*Vol\.\s*(\d{2,3})\s*,\s*No\.\s*\d+",
    re.IGNORECASE,
)
_FR_HEADER_ODD_RE = re.compile(
    r"Federal\s+Register\s*/\s*Vol\.\s*(\d{2,3})\s*,\s*No\.\s*\d+[^\n]{0,140}?\b(\d{1,6})\s*(?:\n|$)",
    re.IGNORECASE,
)
_FEC_NOTICE_HEADING_RE = re.compile(r"\bFEDERAL\s+ELECTION\s+COMMISSION\b")
_FR_DOC_END_RE = re.compile(r"\[FR\s+Doc\.", re.IGNORECASE)
_RIN_RE = re.compile(r"\b(\d{4})\s*[-–—‐‑]\s*([A-Z]{2}\d{2})\b", re.IGNORECASE)


class FecRulemakingsUnavailable(RuntimeError):
    """OpenFEC or fec.gov could not be reached after retries."""


class FecRulemakingsParseError(ValueError):
    """An OpenFEC rulemaking payload was missing required identifiers or structure."""


# --------------------------------------------------------------------------- #
# Security, text, URL, and citation helpers
# --------------------------------------------------------------------------- #


def _resolve_api_key() -> str:
    """Return the first non-empty API key in :data:`API_KEY_ENV_VARS`, else ``DEMO_KEY``."""
    for var in API_KEY_ENV_VARS:
        value = os.environ.get(var, "").strip()
        if value:
            return value
    return DEFAULT_API_KEY


def redact_api_key(text: str) -> str:
    """Strip any ``api_key=...`` query parameter before logging or raising."""
    return _API_KEY_RE.sub(r"\1REDACTED", text)


def _clean_text(value: Any) -> str | None:
    if value is None:
        return None
    text = html.unescape(str(value)).replace("\xa0", " ")
    text = _WS_RE.sub(" ", text).strip()
    return text or None


def _clean_date_str(value: Any) -> str | None:
    text = _clean_text(value)
    return text or None


def _dedupe_preserve(items: Iterable[str | None]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        cleaned = _clean_text(item)
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            out.append(cleaned)
    return out


def canonical_rulemaking_url(rm_no: str | None) -> str | None:
    """Return the canonical ``www.fec.gov`` rulemaking page URL for ``rm_no`` (e.g. ``2024-10``)."""
    cleaned = _clean_text(rm_no)
    if not cleaned:
        return None
    return f"{FEC_WEB_BASE}/legal/rulemakings/{cleaned}/"


def canonical_document_url(raw_url: str | None) -> str | None:
    """Resolve a relative ``/files/legal/rulemakings/...`` path to an absolute ``www.fec.gov`` URL."""
    cleaned = _clean_text(raw_url)
    if not cleaned:
        return None
    if cleaned.lower().startswith(("http://", "https://")):
        return cleaned
    return urljoin(FEC_WEB_BASE, cleaned)


def _is_valid_fetch_url(url: str) -> bool:
    """Return True if ``url`` has an HTTP(S) scheme and a DNS-resolvable hostname."""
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
    content_type: str | None = None,
    magic: bytes | None = None,
) -> str | None:
    """Resolve document format from PDF magic bytes, HTTP ``Content-Type``, or URL extension."""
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
    return _url_extension(url)


def is_public_comment_doc(
    *,
    doc_category_label: str | None,
    doc_type_label: str | None,
    level_2_label: str | None,
) -> bool:
    """Return True when a document represents a public comment submission (excluding ex-parte memos)."""
    cat = (doc_category_label or "").strip().lower()
    dtype = (doc_type_label or "").strip().lower()
    l2 = (level_2_label or "").strip().lower()
    if "ex parte" in dtype or "ex parte" in l2:
        return False
    if dtype in {"comments", "comment", "public comment", "public comments"} or l2 in {"comments", "public comments"}:
        return True
    if "public comment" in cat:
        return True
    if cat == "comments and ex parte communications":
        return True
    return False


def extract_cfr_parts(text: str | None) -> list[str]:
    """Extract normalized CFR part citations (e.g. ``11 CFR Part 100``) from titles, filenames, or PDF text."""
    if not text:
        return []
    parts: list[str] = []
    for title_s, rest in _CFR_PARTS_RE.findall(text):
        title_i = int(title_s)
        if not (1 <= title_i <= 50):
            continue
        for pnum_s in re.findall(r"\b(\d{1,4})\b", rest):
            pnum_i = int(pnum_s)
            if 1 <= pnum_i <= 1999:
                parts.append(f"{title_i} CFR Part {pnum_i}")
    for title_s, part_s in _CFR_SECTION_RE.findall(text):
        title_i, part_i = int(title_s), int(part_s)
        if 1 <= title_i <= 50 and 1 <= part_i <= 1999:
            parts.append(f"{title_i} CFR Part {part_i}")
    return _dedupe_preserve(parts)


def extract_fr_citations(text: str | None, *, include_page_header: bool = False) -> list[str]:
    """Extract Federal Register volume/page citations (e.g. ``90 FR 210``).

    When ``include_page_header=True``, also parses the page-1 Federal Register PDF
    header (e.g. ``210 Federal Register / Vol. 90, No. 2`` -> ``90 FR 210``).
    """
    if not text:
        return []
    cites: list[str] = []
    if include_page_header:
        head = text[:600]
        m_even = _FR_HEADER_EVEN_RE.search(head)
        if m_even:
            page_i, vol_i = int(m_even.group(1)), int(m_even.group(2))
            if 30 <= vol_i <= 130 and page_i >= 1:
                cites.append(f"{vol_i} FR {page_i}")
        else:
            m_odd = _FR_HEADER_ODD_RE.search(head)
            if m_odd:
                vol_i, page_i = int(m_odd.group(1)), int(m_odd.group(2))
                if 30 <= vol_i <= 130 and page_i >= 1:
                    cites.append(f"{vol_i} FR {page_i}")
    for vol_s, page_s in _FR_CITE_RE.findall(text):
        vol_i, page_i = int(vol_s), int(page_s)
        if 30 <= vol_i <= 130 and page_i >= 1:
            cites.append(f"{vol_i} FR {page_i}")
    return _dedupe_preserve(cites)


def slice_fec_notice_preamble(text: str | None) -> str:
    """Return text bounded to the FEC's own Federal Register notice if present.

    Federal Register PDFs are printed multi-column, so page 1 often starts with
    the tail of an unrelated preceding agency's notice (e.g. NRC's ``10 CFR Part
    72``) and the final page often continues into the following agency's notice
    after ``[FR Doc. ...]`` (e.g. FAA's ``14 CFR Part 39``). Slicing between the
    ``FEDERAL ELECTION COMMISSION`` heading and the next ``[FR Doc.`` marker
    isolates only the FEC's CFR parts and RINs.
    """
    if not text:
        return ""
    m_start = _FEC_NOTICE_HEADING_RE.search(text)
    sliced = text[m_start.start() :] if m_start else text
    m_end = _FR_DOC_END_RE.search(sliced)
    return sliced[: m_end.start()] if m_end else sliced


def extract_rins(text: str | None) -> list[str]:
    """Extract normalized Regulation Identifier Numbers (e.g. ``3209-AA01``), if present."""
    if not text:
        return []
    return _dedupe_preserve(f"{p}-{s.upper()}" for p, s in _RIN_RE.findall(text))


class _TextExtractor(HTMLParser):
    """Plain text from an HTML fragment (fallback if FEC ever serves an HTML document)."""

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


def extract_html_or_txt_document(data: bytes, fmt: str) -> tuple[str | None, str]:
    if not data:
        return None, "empty"
    try:
        raw = data.decode("utf-8")
    except UnicodeDecodeError:
        raw = data.decode("latin-1", errors="replace")
    if fmt in {"htm", "html"}:
        parser = _TextExtractor()
        parser.feed(raw)
        parser.close()
        lines = [_WS_RE.sub(" ", line.replace("\xa0", " ")).strip() for line in "".join(parser.parts).split("\n")]
        text = _BLANK_LINES_RE.sub("\n\n", "\n".join(lines)).strip()
    else:
        text = raw.replace("\r\n", "\n").strip()
    if not text:
        return None, "empty"
    return text, "ok"


# --------------------------------------------------------------------------- #
# Rulemaking payload parsing & document-tree flattening
# --------------------------------------------------------------------------- #


def _clean_entities(raw_entities: Any) -> list[dict[str, str]]:
    if not isinstance(raw_entities, list):
        return []
    seen: set[tuple[str, str]] = set()
    out: list[dict[str, str]] = []
    for item in raw_entities:
        if not isinstance(item, dict):
            continue
        name = _clean_text(item.get("name"))
        role = _clean_text(item.get("role")) or ""
        if not name:
            continue
        key = (name, role)
        if key not in seen:
            seen.add(key)
            entry: dict[str, str] = {"name": name}
            if role:
                entry["role"] = role
            out.append(entry)
    return out


def _coerce_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def parse_rulemaking(raw: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Parse one OpenFEC ``/rulemaking/search/`` result into a rulemaking record and flattened documents.

    Traverses ``documents[]``, nested ``level_2_labels[].level_2_docs[]`` (even
    when the parent tier element has ``doc_id: null``), ``no_tier_documents[]``,
    and ``key_documents[]``, deduplicating cleanly by ``doc_id`` while preserving
    fuller metadata over ``key_documents`` stubs.
    """
    if not isinstance(raw, dict):
        raise FecRulemakingsParseError("rulemaking entry is not a JSON object")

    rm_id = _coerce_int(raw.get("rm_id"))
    rm_no = _clean_text(raw.get("rm_no"))
    if rm_id is None or not rm_no:
        raise FecRulemakingsParseError(f"rulemaking missing rm_id ({rm_id!r}) or rm_no ({rm_no!r})")

    rm_year = _coerce_int(raw.get("rm_year"))
    if rm_year is None and len(rm_no) >= 4 and rm_no[:4].isdigit():
        rm_year = int(rm_no[:4])

    rm_name = _clean_text(raw.get("rm_name"))
    rm_number = _clean_text(raw.get("rm_number")) or f"REG {rm_no}"
    description = _clean_text(raw.get("description")) or _clean_text(raw.get("title"))

    docs_by_id: dict[int, dict[str, Any]] = {}

    def _register_doc(
        d: Any,
        *,
        inherited_l1: str | None = None,
        inherited_l2: str | None = None,
        from_key_docs: bool = False,
    ) -> None:
        if not isinstance(d, dict):
            return
        doc_id = _coerce_int(d.get("doc_id"))
        if doc_id is None:
            return

        doc_url = canonical_document_url(d.get("url"))
        doc_cat = _clean_text(d.get("doc_category_label"))
        doc_type = _clean_text(d.get("doc_type_label"))
        l1 = _clean_text(d.get("level_1_label")) or inherited_l1
        l2 = _clean_text(d.get("level_2_label")) or inherited_l2
        doc_date = _clean_date_str(d.get("doc_date"))
        filename = _clean_text(d.get("filename"))
        doc_desc = _clean_text(d.get("doc_description"))
        entities = _clean_entities(d.get("doc_entities"))
        is_key = bool(d.get("is_key_document")) or from_key_docs
        is_elig = bool(d.get("is_comment_eligible")) if d.get("is_comment_eligible") is not None else False

        existing = docs_by_id.get(doc_id)
        if existing is None:
            docs_by_id[doc_id] = {
                "kind": "document",
                "doc_id": doc_id,
                "rm_id": rm_id,
                "rm_no": rm_no,
                "rm_year": rm_year,
                "doc_date": doc_date,
                "doc_category_label": doc_cat,
                "doc_type_label": doc_type,
                "level_1_label": l1,
                "level_2_label": l2,
                "is_public_comment": is_public_comment_doc(
                    doc_category_label=doc_cat,
                    doc_type_label=doc_type,
                    level_2_label=l2,
                ),
                "is_key_document": is_key,
                "is_comment_eligible": is_elig,
                "filename": filename,
                "doc_description": doc_desc,
                "entities": entities,
                "document_url": doc_url,
                "document_format": infer_document_format(doc_url),
                "text_content": None,
                "text_extraction_status": None,
            }
        else:
            # Merge missing fields without clobbering richer tree metadata with key_documents stubs.
            if is_key:
                existing["is_key_document"] = True
            if is_elig:
                existing["is_comment_eligible"] = True
            if not existing["doc_date"] and doc_date:
                existing["doc_date"] = doc_date
            if not existing["doc_category_label"] and doc_cat:
                existing["doc_category_label"] = doc_cat
            if not existing["doc_type_label"] and doc_type:
                existing["doc_type_label"] = doc_type
            if not existing["level_1_label"] and l1:
                existing["level_1_label"] = l1
            if not existing["level_2_label"] and l2:
                existing["level_2_label"] = l2
            if not existing["filename"] and filename:
                existing["filename"] = filename
            if not existing["doc_description"] and doc_desc:
                existing["doc_description"] = doc_desc
            if not existing["entities"] and entities:
                existing["entities"] = entities
            if not existing["document_url"] and doc_url:
                existing["document_url"] = doc_url
                existing["document_format"] = infer_document_format(doc_url)
            existing["is_public_comment"] = is_public_comment_doc(
                doc_category_label=existing["doc_category_label"],
                doc_type_label=existing["doc_type_label"],
                level_2_label=existing["level_2_label"],
            )

    # 1. Primary tiered document tree: documents[] and nested level_2_labels[].level_2_docs[].
    for top in raw.get("documents") or ():
        if not isinstance(top, dict):
            continue
        top_l1 = _clean_text(top.get("level_1_label"))
        _register_doc(top, inherited_l1=top_l1)
        for l2_group in top.get("level_2_labels") or ():
            if not isinstance(l2_group, dict):
                continue
            grp_l2 = _clean_text(l2_group.get("level_2_label"))
            for sub in l2_group.get("level_2_docs") or ():
                _register_doc(sub, inherited_l1=top_l1, inherited_l2=grp_l2)

    # 2. Untiered documents (often votes or legacy documents without level_1/level_2).
    for nt in raw.get("no_tier_documents") or ():
        _register_doc(nt)

    # 3. Key document stubs (ensure is_key_document=True and capture any doc absent from the tree).
    for kd in raw.get("key_documents") or ():
        _register_doc(kd, from_key_docs=True)

    documents = list(docs_by_id.values())

    # Extract initial CFR parts, FR citations, and RINs from rulemaking + document metadata.
    meta_blobs = [rm_name or "", description or ""]
    for doc in documents:
        if doc["filename"]:
            meta_blobs.append(doc["filename"])
        if doc["doc_description"]:
            meta_blobs.append(doc["doc_description"])
    combined_meta = "\n".join(b for b in meta_blobs if b)
    cfr_parts = extract_cfr_parts(combined_meta)
    fr_citations = extract_fr_citations(combined_meta)
    rins = extract_rins(combined_meta)

    rulemaking = {
        "kind": "rulemaking",
        "rm_id": rm_id,
        "rm_no": rm_no,
        "rm_number": rm_number,
        "rm_year": rm_year,
        "rm_name": rm_name,
        "description": description,
        "is_open_for_comment": bool(raw.get("is_open_for_comment")),
        "comment_close_date": _clean_date_str(raw.get("comment_close_date")),
        "calculated_comment_close_date": _clean_date_str(raw.get("calculated_comment_close_date")),
        "admin_close_date": _clean_date_str(raw.get("admin_close_date")),
        "fr_publication_dates": _dedupe_preserve(raw.get("fr_publication_dates") or ()),
        "hearing_dates": _dedupe_preserve(raw.get("hearing_dates") or ()),
        "vote_dates": _dedupe_preserve(raw.get("vote_dates") or ()),
        "petitioner_names": _dedupe_preserve(raw.get("petitioner_names") or ()),
        "commenter_names": _dedupe_preserve(raw.get("commenter_names") or ()),
        "counsel_names": _dedupe_preserve(raw.get("counsel_names") or ()),
        "cfr_parts": cfr_parts,
        "fr_citations": fr_citations,
        "rin": rins[0] if rins else None,
        "last_updated": _clean_date_str(raw.get("last_updated")),
        "rulemaking_url": canonical_rulemaking_url(rm_no),
        "document_count": len(documents),
        "comment_count": sum(1 for d in documents if d["is_public_comment"]),
    }
    return rulemaking, documents


# --------------------------------------------------------------------------- #
# Polite HTTP client (OpenFEC API + www.fec.gov PDFs)
# --------------------------------------------------------------------------- #


def _retry_after_seconds(resp: httpx.Response) -> float | None:
    raw = resp.headers.get("retry-after", "").strip()
    if not raw:
        return None
    try:
        secs = float(raw)
    except ValueError:
        return None
    return max(0.0, min(secs, 120.0))


class FecRulemakingsClient:
    """Rate-limited HTTP client for OpenFEC ``/v1/rulemaking/search/`` and ``www.fec.gov`` PDFs."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        api_delay: float | None = None,
        pdf_delay: float = FEC_PDF_DELAY_S,
        user_agent: str = USER_AGENT,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._api_key = (api_key or "").strip() or _resolve_api_key()
        self.using_demo_key = self._api_key == DEFAULT_API_KEY
        self._api_delay = (
            (FEC_DEMO_API_DELAY_S if self.using_demo_key else FEC_API_DELAY_S) if api_delay is None else api_delay
        )
        self._pdf_delay = pdf_delay
        self._client = httpx.Client(
            headers={"User-Agent": user_agent, "Accept-Encoding": "gzip, deflate"},
            timeout=_TIMEOUT,
            follow_redirects=True,
            transport=transport,
        )
        self._sleep = sleep
        self._clock = clock
        self._last_api = 0.0
        self._last_pdf = 0.0
        self.api_requests = 0
        self.pdf_requests = 0

    def close(self) -> None:
        self._client.close()

    def _wait_api(self) -> None:
        if self._last_api and self._api_delay > 0:
            gap = self._api_delay - (self._clock() - self._last_api)
            if gap > 0:
                self._sleep(gap)
        self._last_api = self._clock()

    def _wait_pdf(self) -> None:
        if self._last_pdf and self._pdf_delay > 0:
            gap = self._pdf_delay - (self._clock() - self._last_pdf)
            if gap > 0:
                self._sleep(gap)
        self._last_pdf = self._clock()

    def search_rulemakings(
        self,
        *,
        from_hit: int = 0,
        hits_returned: int = DEFAULT_HITS_RETURNED,
    ) -> dict[str, Any]:
        """Fetch one page from ``GET /v1/rulemaking/search/`` with retry/backoff."""
        params: dict[str, Any] = {
            "api_key": self._api_key,
            "from_hit": from_hit,
            "hits_returned": hits_returned,
        }
        last_msg = ""
        for attempt in range(1, _MAX_RETRIES + 1):
            self._wait_api()
            self.api_requests += 1
            retry_after: float | None = None
            try:
                resp = self._client.get(SEARCH_ENDPOINT, params=params, headers={"Accept": "application/json"})
                if resp.status_code == 429 or resp.status_code >= 500:
                    retry_after = _retry_after_seconds(resp)
                    raise httpx.HTTPStatusError(
                        f"HTTP {resp.status_code}",
                        request=resp.request,
                        response=resp,
                    )
                resp.raise_for_status()
                payload = resp.json()
                if not isinstance(payload, dict):
                    raise ValueError("expected JSON object from OpenFEC rulemaking search")
                return payload
            except httpx.HTTPStatusError as exc:
                code = exc.response.status_code
                last_msg = redact_api_key(f"HTTP {code} on {SEARCH_ENDPOINT}")
                if code < 500 and code != 429:
                    raise FecRulemakingsUnavailable(last_msg) from None
            except (httpx.HTTPError, ValueError) as exc:
                last_msg = redact_api_key(f"{type(exc).__name__}: {exc}")

            if attempt < _MAX_RETRIES:
                backoff = retry_after if retry_after is not None else min(2**attempt * 5, 120)
                logger.warning(
                    "FEC rulemakings API: from_hit={} failed ({}), attempt {}/{}, retrying in {:.1f}s",
                    from_hit,
                    last_msg,
                    attempt,
                    _MAX_RETRIES,
                    backoff,
                )
                self._sleep(backoff)
        raise FecRulemakingsUnavailable(
            f"OpenFEC rulemaking search (from_hit={from_hit}) failed after {_MAX_RETRIES} attempts: {last_msg}"
        )

    def get_document(
        self,
        url: str,
        *,
        max_bytes: int = MAX_DOCUMENT_BYTES,
    ) -> tuple[bytes | None, str | None, str | None]:
        """Download one rulemaking PDF/document; returns ``(bytes_or_none, content_type, reason)``."""
        if not _is_valid_fetch_url(url):
            logger.warning("FEC PDF fetch: skipping malformed URL {!r}", redact_api_key(url))
            return None, None, "error"
        last_msg = ""
        for attempt in range(1, _MAX_RETRIES + 1):
            self._wait_pdf()
            self.pdf_requests += 1
            retry_after: float | None = None
            try:
                with self._client.stream("GET", url) as resp:
                    if resp.status_code in (404, 410):
                        return None, resp.headers.get("content-type"), "not_found"
                    # S3/CloudFront behind www.fec.gov permanently returns HTTP 505
                    # (HttpVersionNotSupported) for unencoded spaces in a few legacy PDF filenames.
                    if resp.status_code == 505:
                        logger.warning("FEC PDF fetch: permanent HTTP 505 on {}", redact_api_key(url))
                        return None, resp.headers.get("content-type"), "error"
                    if resp.status_code == 429 or resp.status_code >= 500:
                        retry_after = _retry_after_seconds(resp)
                        raise httpx.HTTPStatusError(
                            f"HTTP {resp.status_code}",
                            request=resp.request,
                            response=resp,
                        )
                    resp.raise_for_status()
                    ct = resp.headers.get("content-type")
                    cl = resp.headers.get("content-length")
                    if cl and cl.isdigit() and int(cl) > max_bytes:
                        return None, ct, "too_large"
                    chunks: list[bytes] = []
                    total = 0
                    for chunk in resp.iter_bytes():
                        total += len(chunk)
                        if total > max_bytes:
                            return None, ct, "too_large"
                        chunks.append(chunk)
                    return b"".join(chunks), ct, None
            except (UnicodeError, ValueError) as exc:
                logger.warning("FEC PDF fetch: skipping invalid URL {!r}: {}", redact_api_key(url), exc)
                return None, None, "error"
            except httpx.HTTPStatusError as exc:
                code = exc.response.status_code
                last_msg = redact_api_key(f"HTTP {code} on {url}")
                if code < 500 and code != 429:
                    return None, None, "error"
            except httpx.HTTPError as exc:
                last_msg = redact_api_key(f"{type(exc).__name__}: {exc}")

            if attempt < _MAX_RETRIES:
                backoff = retry_after if retry_after is not None else min(2**attempt * 5, 120)
                logger.warning(
                    "FEC PDF fetch: {} failed ({}), attempt {}/{}, retrying in {:.1f}s",
                    redact_api_key(url),
                    last_msg,
                    attempt,
                    _MAX_RETRIES,
                    backoff,
                )
                self._sleep(backoff)
        raise FecRulemakingsUnavailable(
            f"FEC document download ({redact_api_key(url)}) failed after {_MAX_RETRIES} attempts: {last_msg}"
        )


# --------------------------------------------------------------------------- #
# Known state & resumable Reader
# --------------------------------------------------------------------------- #


class PendingFecDocument(NamedTuple):
    """A ``fec_rulemaking_documents`` row whose PDF text has not yet been extracted."""

    doc_id: int
    rm_id: int
    rm_no: str
    rm_year: int | None
    doc_date: str | None
    doc_category_label: str | None
    doc_type_label: str | None
    level_1_label: str | None
    level_2_label: str | None
    is_public_comment: bool
    is_key_document: bool
    is_comment_eligible: bool
    filename: str | None
    doc_description: str | None
    entities: list[dict[str, str]]
    document_url: str
    document_format: str | None


@dataclass
class FecKnownState:
    """What the prior ``fec_rulemaking_documents`` table holds for incremental PDF extraction."""

    extracted_doc_ids: set[int] = field(default_factory=set)
    pending_documents: list[PendingFecDocument] = field(default_factory=list)


PdfExtractor = Callable[[bytes], tuple[str | None, str]]


def _doc_priority_key(doc: PendingFecDocument) -> tuple[int, int, str, int, str, int]:
    """Sort key prioritizing Public Comments and Federal Register Documents, newest rulemakings first.

    Returns a tuple ordered ascending (smallest = highest priority):
    - Tier 0: Public Comments & Federal Register Documents (grouped per rulemaking newest-first,
      with Federal Register Documents right ahead of Public Comments within the same rulemaking
      so each rulemaking gets its FR citations and comments extracted together).
    - Tier 1: Ex Parte Communications, Commencing Documents, and Hearings (newest first).
    - Tier 2: Agenda, Open Meeting, Votes, and other documents (newest first).
    """
    cat = (doc.doc_category_label or "").strip().lower()
    is_fr = cat == "federal register document"
    if doc.is_public_comment or is_fr:
        tier = 0
        sub_tier = 0 if is_fr else 1
    elif cat in {"comments and ex parte communications", "commencing document", "hearing"}:
        tier = 1
        sub_tier = 0
    else:
        tier = 2
        sub_tier = 0

    year_desc = -(doc.rm_year or 0)
    # Reverse lexicographical order for rm_no and doc_date using inverted code points is unnecessary
    # if we use a separate pass or negative numeric parts; invert ASCII chars cleanly for rm_no/doc_date.
    rm_no_desc = _invert_str(doc.rm_no or "")
    doc_date_desc = _invert_str(doc.doc_date or "")
    return (tier, year_desc, rm_no_desc, sub_tier, doc_date_desc, -doc.doc_id)


def _invert_str(value: str) -> str:
    """Invert printable string ordering so standard ascending sort yields descending order."""
    return "".join(chr(0x10FFFF - ord(ch)) for ch in value) + "\U0010ffff"


class FecRulemakingsReader(Reader):
    """Resumable, time-bounded reader for OpenFEC rulemakings and rulemaking PDF documents.

    Two phases run within the configured time budget:

    1. **Rulemaking catalog refresh:** walks ``/v1/rulemaking/search/`` (~4 API
       calls for all ~185 rulemakings), flattening every rulemaking's full
       document tree (``documents``, ``level_2_docs``, ``no_tier_documents``,
       ``key_documents``) deduplicated by ``doc_id``.
    2. **Incremental PDF text extraction:** with remaining budget, downloads
       pending PDFs (prioritizing Public Comments and Federal Register Documents,
       newest rulemakings first) and extracts embedded text via ``pdf_extractor``.
    """

    def __init__(
        self,
        *,
        client: FecRulemakingsClient | None = None,
        known: FecKnownState | None = None,
        state: dict[str, Any] | None = None,
        deadline: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        pdf_extractor: PdfExtractor | None = None,
        page_size: int = DEFAULT_HITS_RETURNED,
        max_rulemakings: int | None = None,
        max_document_fetches: int | None = None,
    ) -> None:
        self._owns_client = client is None
        self.client = client or FecRulemakingsClient()
        self.known = known or FecKnownState()
        self._prior_state = state or {}
        self.deadline = deadline
        self._clock = clock
        self._pdf_extractor = pdf_extractor
        self.page_size = max(1, page_size)
        self._max_rulemakings = max_rulemakings
        self._max_document_fetches = max_document_fetches

        self.error: FecRulemakingsUnavailable | None = None
        self.parse_failures: list[str] = []
        self.total_rulemakings_reported: int | None = None
        self.rulemakings_fetched = 0
        self.documents_discovered = 0
        self.documents_fetched = 0
        self.api_sync_complete = False

        self._new_pending_docs: dict[int, PendingFecDocument] = {}

    def _time_left(self) -> bool:
        return self.deadline is None or self._clock() < self.deadline

    @staticmethod
    def _to_pending(doc: dict[str, Any]) -> PendingFecDocument:
        return PendingFecDocument(
            doc_id=int(doc["doc_id"]),
            rm_id=int(doc["rm_id"]),
            rm_no=str(doc["rm_no"]),
            rm_year=doc.get("rm_year"),
            doc_date=doc.get("doc_date"),
            doc_category_label=doc.get("doc_category_label"),
            doc_type_label=doc.get("doc_type_label"),
            level_1_label=doc.get("level_1_label"),
            level_2_label=doc.get("level_2_label"),
            is_public_comment=bool(doc.get("is_public_comment")),
            is_key_document=bool(doc.get("is_key_document")),
            is_comment_eligible=bool(doc.get("is_comment_eligible")),
            filename=doc.get("filename"),
            doc_description=doc.get("doc_description"),
            entities=list(doc.get("entities") or []),
            document_url=str(doc["document_url"]),
            document_format=doc.get("document_format"),
        )

    def _fetch_catalog(self) -> Iterator[dict[str, Any]]:
        if self.client.using_demo_key:
            logger.info("FEC rulemakings: no API key in env — using DEMO_KEY (polite pacing enabled)")
        else:
            logger.info("FEC rulemakings: querying OpenFEC /v1/rulemaking/search/ with configured API key")

        from_hit = 0
        seen_rm_ids: set[int] = set()

        for _ in range(_MAX_PAGES):
            if not self._time_left():
                return
            remaining = None if self._max_rulemakings is None else self._max_rulemakings - self.rulemakings_fetched
            if remaining is not None and remaining <= 0:
                self.api_sync_complete = True
                return

            hits_req = self.page_size if remaining is None else min(self.page_size, remaining)
            payload = self.client.search_rulemakings(from_hit=from_hit, hits_returned=hits_req)

            reported = _coerce_int(payload.get("total_rulemakings"))
            if reported is not None:
                self.total_rulemakings_reported = reported

            batch = payload.get("rulemakings") or []
            if not isinstance(batch, list) or not batch:
                self.api_sync_complete = True
                return

            for idx, raw_rm in enumerate(batch):
                if self._max_rulemakings is not None and self.rulemakings_fetched >= self._max_rulemakings:
                    self.api_sync_complete = True
                    return
                try:
                    rm_rec, doc_recs = parse_rulemaking(raw_rm)
                except FecRulemakingsParseError as exc:
                    label = f"from_hit={from_hit}[{idx}]"
                    logger.warning("FEC rulemakings: skipping unparseable rulemaking {}: {}", label, exc)
                    self.parse_failures.append(label)
                    continue

                rm_id = int(rm_rec["rm_id"])
                if rm_id in seen_rm_ids:
                    continue
                seen_rm_ids.add(rm_id)
                self.rulemakings_fetched += 1
                yield rm_rec

                for doc in doc_recs:
                    self.documents_discovered += 1
                    doc_id = int(doc["doc_id"])
                    if doc_id not in self.known.extracted_doc_ids and doc.get("document_url"):
                        self._new_pending_docs[doc_id] = self._to_pending(doc)
                    yield doc

            from_hit += len(batch)
            if self.total_rulemakings_reported is not None and from_hit >= self.total_rulemakings_reported:
                self.api_sync_complete = True
                return
            if self._max_rulemakings is not None and self.rulemakings_fetched >= self._max_rulemakings:
                self.api_sync_complete = True
                return

    def _extract_pending_documents(self) -> Iterator[dict[str, Any]]:
        by_id: dict[int, PendingFecDocument] = {}
        for doc in self.known.pending_documents:
            if doc.doc_id not in self.known.extracted_doc_ids:
                by_id[doc.doc_id] = doc
        for doc_id, doc in self._new_pending_docs.items():
            by_id[doc_id] = doc

        queue = sorted(by_id.values(), key=_doc_priority_key)
        logger.info("FEC rulemakings: {:,} documents queued for text extraction", len(queue))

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
                    text, status = extract_html_or_txt_document(data, resolved_fmt)
                elif resolved_fmt in PDF_FORMATS and self._pdf_extractor is not None:
                    text, status = self._pdf_extractor(data)
                else:
                    text, status = None, "unsupported"

            yield {
                "kind": "document",
                "doc_id": doc.doc_id,
                "rm_id": doc.rm_id,
                "rm_no": doc.rm_no,
                "rm_year": doc.rm_year,
                "doc_date": doc.doc_date,
                "doc_category_label": doc.doc_category_label,
                "doc_type_label": doc.doc_type_label,
                "level_1_label": doc.level_1_label,
                "level_2_label": doc.level_2_label,
                "is_public_comment": doc.is_public_comment,
                "is_key_document": doc.is_key_document,
                "is_comment_eligible": doc.is_comment_eligible,
                "filename": doc.filename,
                "doc_description": doc.doc_description,
                "entities": doc.entities,
                "document_url": doc.document_url,
                "document_format": resolved_fmt,
                "text_content": text,
                "text_extraction_status": status,
            }

    def export_state(self) -> dict[str, Any]:
        return {
            "total_rulemakings_reported": (
                self.total_rulemakings_reported
                if self.total_rulemakings_reported is not None
                else self._prior_state.get("total_rulemakings_reported")
            ),
            "last_run_rulemakings_fetched": self.rulemakings_fetched,
            "last_run_documents_discovered": self.documents_discovered,
            "last_run_documents_extracted": self.documents_fetched,
            "api_sync_complete": self.api_sync_complete,
        }

    def iter_records(self) -> Iterator[dict[str, Any]]:
        try:
            yield from self._fetch_catalog()
            yield from self._extract_pending_documents()
        except FecRulemakingsUnavailable as exc:
            logger.error("FEC rulemakings: crawl stopped early: {}", exc)
            self.error = exc
        finally:
            if self._owns_client:
                self.client.close()
        logger.info(
            "FEC rulemakings: {} rulemakings ({} API calls), {} docs discovered, "
            "{} PDFs fetched ({} PDF calls), {} parse failures",
            self.rulemakings_fetched,
            self.client.api_requests,
            self.documents_discovered,
            self.documents_fetched,
            self.client.pdf_requests,
            len(self.parse_failures),
        )
