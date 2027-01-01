"""SereneDB (PostgreSQL wire protocol) read-only query, full-text, and vector search adapter.

Designed to stay dependency-light when imported by ``spicy_regs.mcp_server``:
uses only stdlib + ``httpx`` at import time, and imports ``psycopg`` /
``psycopg_pool`` lazily when a SereneDB DSN is configured.
"""

from __future__ import annotations

import atexit
import hashlib
import importlib
import logging
import math
import os
import re
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

import httpx

logger = logging.getLogger(__name__)

EMBEDDING_MODEL_CF = "@cf/baai/bge-small-en-v1.5"
EMBEDDING_MODEL_HF = "BAAI/bge-small-en-v1.5"
EMBEDDING_DIMS = 384
MAX_EMBED_QUERY_CHARS = 512
DEFAULT_DAILY_NEURON_BUDGET = 9000
NEURONS_PER_MILLION_TOKENS = 1841
DEFAULT_EMBED_CACHE_SIZE = 2048
DEFAULT_RRF_K = 60
DEFAULT_RRF_CANDIDATES = 50
DEFAULT_IVF_SEARCH_NPROBE = 2
DEFAULT_RO_ROLE = "spicy_mcp_ro"
# Memory limit for the index builder, about 55% of a 16 GB GitHub runner.
BUILD_MEMORY_LIMIT = "9GB"
VECTOR_CHUNKS_VIEW = "vec_chunks"
VECTOR_CHUNKS_INDEX = "idx_vec_chunks"

_SAFE_IDENT_RE = re.compile(r"\A[a-z][a-z0-9_]{0,62}\Z")
_SAFE_DATE_RE = re.compile(r"\A\d{4}-\d{2}-\d{2}\Z")
_STATE_CODE_RE = re.compile(r"\A[A-Z]{2}\Z")
_SAFE_CODE_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9_.\- /()]{0,127}\Z")
_DOLLAR_TAG_RE = re.compile(r"\$(?:[A-Za-z_\u0080-\uffff][A-Za-z0-9_\u0080-\uffff]*)?\$")
_WRAPPABLE_LEADING_KEYWORDS = frozenset({"SELECT", "WITH", "FROM", "VALUES", "TABLE"})
_ALLOWED_LEADING_KEYWORDS = frozenset(
    {
        "SELECT",
        "WITH",
        "FROM",
        "EXPLAIN",
        "DESCRIBE",
        "DESC",
        "SHOW",
        "SUMMARIZE",
        "VALUES",
        "TABLE",
    }
)
_BLOCKED_EXPLAIN_KEYWORDS = frozenset(
    {
        "INSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "CREATE",
        "DROP",
        "ALTER",
        "COPY",
        "TRUNCATE",
        "GRANT",
        "REVOKE",
        "SET",
        "RESET",
        "ATTACH",
        "DETACH",
        "CALL",
        "PRAGMA",
        "REINDEX",
        "VACUUM",
    }
)
_BLOCKED_FUNCTIONS = frozenset(
    {
        "SET_CONFIG",
        "PG_TERMINATE_BACKEND",
        "PG_CANCEL_BACKEND",
        "PG_RELOAD_CONF",
        "PG_ROTATE_LOGFILE",
        "LO_IMPORT",
        "LO_EXPORT",
        "LO_CREATE",
        "LO_UNLINK",
        "LO_PUT",
        "LO_FROM_BYTEA",
        "PG_READ_FILE",
        "PG_READ_BINARY_FILE",
        "PG_LS_DIR",
        "PG_STAT_FILE",
        "DBLINK",
        "DBLINK_EXEC",
        "DBLINK_CONNECT",
    }
)


@dataclass(frozen=True)
class CorpusSearchSpec:
    """Declarative specification for one view-backed SereneDB full-text index."""

    name: str
    index_name: str
    id_col: str
    text_cols: tuple[str, ...]
    exact_cols: tuple[str, ...]
    include_cols: tuple[str, ...]
    agency_col: str | None = None
    fixed_agency: str | None = None
    # Set only on state corpora: the USPS code of the one state (or DC) whose
    # records the corpus holds. Each state has its own tables and its own index,
    # so a search picks states by picking corpora. Never treat it as an agency
    # code: VA is also Veterans Affairs and DC is also the Denali Commission.
    jurisdiction: str | None = None
    # The value of ``corpus`` in the shared chunks index, when it isn't ``name``.
    chunk_corpus: str | None = None
    # Whether the corpus has chunks in that index. Without them only the word
    # searches can find it, and semantic_search says so.
    embedded: bool = True
    docket_col: str | None = None
    date_col: str | None = None
    title_col: str | None = None
    url_col: str | None = None


SEARCH_CORPORA: dict[str, CorpusSearchSpec] = {
    "comments": CorpusSearchSpec(
        name="comments",
        index_name="idx_comments",
        id_col="comment_id",
        text_cols=("organization", "title", "comment", "text_content"),
        exact_cols=("comment_id", "docket_id", "agency_code", "posted_date"),
        include_cols=("comment_id", "docket_id", "agency_code", "organization", "title", "posted_date"),
        agency_col="agency_code",
        docket_col="docket_id",
        date_col="posted_date",
        title_col="title",
    ),
    "dockets": CorpusSearchSpec(
        name="dockets",
        index_name="idx_dockets",
        id_col="docket_id",
        text_cols=("title", "abstract"),
        exact_cols=("docket_id", "agency_code", "docket_type", "modify_date"),
        include_cols=("docket_id", "agency_code", "title", "docket_type", "modify_date", "rin"),
        agency_col="agency_code",
        docket_col="docket_id",
        date_col="modify_date",
        title_col="title",
    ),
    "documents": CorpusSearchSpec(
        name="documents",
        index_name="idx_documents",
        id_col="document_id",
        text_cols=("title", "text_content"),
        exact_cols=("document_id", "docket_id", "agency_code", "document_type", "posted_date"),
        include_cols=(
            "document_id",
            "docket_id",
            "agency_code",
            "title",
            "document_type",
            "subtype",
            "posted_date",
            "fr_doc_num",
        ),
        agency_col="agency_code",
        docket_col="docket_id",
        date_col="posted_date",
        title_col="title",
    ),
    "federal_register": CorpusSearchSpec(
        name="federal_register",
        index_name="idx_federal_register",
        id_col="document_number",
        text_cols=("title", "abstract", "agency_slugs"),
        exact_cols=("document_number", "document_type", "publication_date"),
        include_cols=(
            "document_number",
            "title",
            "document_type",
            "publication_date",
            "agency_slugs",
            "html_url",
        ),
        date_col="publication_date",
        title_col="title",
        url_col="html_url",
    ),
    "state_va_comments": CorpusSearchSpec(
        name="state_va_comments",
        # The index and the embedded chunks predate per-state tables. Keeping
        # their names means no search gap before the next index build and no
        # re-embedding of 134,000 chunks.
        index_name="idx_state_comments",
        chunk_corpus="state_comments",
        id_col="comment_id",
        text_cols=("commenter", "organization", "title", "comment"),
        exact_cols=("jurisdiction", "comment_id", "forum_type", "posted_date"),
        include_cols=(
            "jurisdiction",
            "comment_id",
            "forum_type",
            "forum_id",
            "commenter",
            "organization",
            "title",
            "posted_date",
            "url",
        ),
        jurisdiction="VA",
        date_col="posted_date",
        title_col="title",
        url_col="url",
    ),
    # The states' rules themselves. None of these tables holds a rule's full
    # text: Virginia's and Maryland's carry a summary, DC's only its subject
    # line and the chapters it changes.
    "state_va_actions": CorpusSearchSpec(
        name="state_va_actions",
        index_name="idx_state_va_actions",
        id_col="action_id",
        text_cols=("title", "summary", "agency", "board", "chapter_title"),
        exact_cols=("jurisdiction", "action_id", "chapter_citation"),
        include_cols=(
            "jurisdiction",
            "action_id",
            "title",
            "agency",
            "board",
            "chapter_citation",
            "withdrawn_date",
            "url",
        ),
        jurisdiction="VA",
        embedded=False,
        title_col="title",
        url_col="url",
    ),
    "state_dc_notices": CorpusSearchSpec(
        name="state_dc_notices",
        index_name="idx_state_dc_notices",
        id_col="notice_id",
        # The title starts with the agency's name.
        text_cols=("title", "dcmr_titles_json", "dcmr_chapters_json"),
        exact_cols=("jurisdiction", "notice_id", "notice_type", "register_date"),
        include_cols=(
            "jurisdiction",
            "notice_id",
            "notice_type",
            "agency",
            "title",
            "comment_end_date",
            "register_date",
            "url",
        ),
        jurisdiction="DC",
        embedded=False,
        date_col="register_date",
        title_col="title",
        url_col="url",
    ),
    "state_md_notices": CorpusSearchSpec(
        name="state_md_notices",
        index_name="idx_state_md_notices",
        id_col="notice_id",
        text_cols=("title", "agency", "subtitle", "action", "purpose"),
        exact_cols=("jurisdiction", "notice_id", "notice_type", "docket_number", "register_date"),
        include_cols=(
            "jurisdiction",
            "notice_id",
            "notice_type",
            "agency",
            "subtitle",
            "title",
            "docket_number",
            "comment_end_date",
            "register_date",
            "url",
        ),
        jurisdiction="MD",
        embedded=False,
        docket_col="docket_number",
        date_col="register_date",
        title_col="title",
        url_col="url",
    ),
    "fcc_filings": CorpusSearchSpec(
        name="fcc_filings",
        index_name="idx_fcc_filings",
        id_col="id_submission",
        text_cols=("filers_json", "text_data"),
        exact_cols=("id_submission", "submission_type", "date_received"),
        include_cols=(
            "id_submission",
            "proceeding_names_json",
            "submission_type",
            "date_received",
            "filers_json",
            "filing_url",
        ),
        fixed_agency="FCC",
        date_col="date_received",
        url_col="filing_url",
    ),
    "sec_comments": CorpusSearchSpec(
        name="sec_comments",
        index_name="idx_sec_comments",
        id_col="comment_id",
        text_cols=("commenter_name", "text_content"),
        exact_cols=("comment_id", "rulemaking_id", "file_number", "letter_type", "date_received"),
        include_cols=(
            "comment_id",
            "rulemaking_id",
            "file_number",
            "date_received",
            "letter_type",
            "commenter_name",
            "submission_count",
            "document_url",
        ),
        fixed_agency="SEC",
        docket_col="file_number",
        date_col="date_received",
        title_col="commenter_name",
        url_col="document_url",
    ),
    "fdic_comments": CorpusSearchSpec(
        name="fdic_comments",
        index_name="idx_fdic_comments",
        id_col="comment_id",
        text_cols=("commenter_name", "text_content"),
        exact_cols=("comment_id", "comment_page_id", "rin", "comment_type"),
        include_cols=(
            "comment_id",
            "comment_page_id",
            "publication_id",
            "rin",
            "comment_type",
            "commenter_name",
            "submission_count",
            "document_url",
        ),
        fixed_agency="FDIC",
        docket_col="comment_page_id",
        title_col="commenter_name",
        url_col="document_url",
    ),
    "pcaob_comments": CorpusSearchSpec(
        name="pcaob_comments",
        index_name="idx_pcaob_comments",
        id_col="comment_id",
        text_cols=("author", "organization", "text_content"),
        exact_cols=("comment_id", "docket_id", "docket_number", "comment_date"),
        include_cols=(
            "comment_id",
            "docket_id",
            "docket_number",
            "comment_round",
            "author",
            "organization",
            "comment_date",
            "document_url",
        ),
        fixed_agency="PCAOB",
        docket_col="docket_id",
        date_col="comment_date",
        title_col="organization",
        url_col="document_url",
    ),
    "fec_rulemaking_documents": CorpusSearchSpec(
        name="fec_rulemaking_documents",
        index_name="idx_fec_rulemaking_documents",
        id_col="doc_id",
        text_cols=("filename", "doc_description", "entities_json", "text_content"),
        exact_cols=("doc_id", "rm_no", "doc_type_label", "doc_date"),
        include_cols=(
            "doc_id",
            "rm_id",
            "rm_no",
            "doc_date",
            "doc_type_label",
            "is_public_comment",
            "filename",
            "document_url",
        ),
        fixed_agency="FEC",
        docket_col="rm_no",
        date_col="doc_date",
        title_col="filename",
        url_col="document_url",
    ),
    "crb_filings": CorpusSearchSpec(
        name="crb_filings",
        index_name="idx_crb_filings",
        id_col="doc_id",
        text_cols=("title", "party", "text_content"),
        exact_cols=("doc_id", "docket_number", "filing_type", "filing_date"),
        include_cols=(
            "doc_id",
            "docket_number",
            "title",
            "filing_type",
            "party",
            "filing_date",
            "document_url",
        ),
        fixed_agency="CRB",
        docket_col="docket_number",
        date_col="filing_date",
        title_col="title",
        url_col="document_url",
    ),
}


def resolve_dsn() -> str | None:
    raw = os.environ.get("SERENEDB_DSN", "").strip()
    if not raw:
        return None
    if any(ch in raw for ch in ("\x00", "\n", "\r")):
        raise RuntimeError("SERENEDB_DSN contains illegal control characters")
    parsed = urlparse(raw)
    if parsed.scheme not in ("postgresql", "postgres") or not parsed.hostname:
        raise RuntimeError("SERENEDB_DSN must be a postgresql:// or postgres:// URI with a host")
    return raw


def is_configured() -> bool:
    return resolve_dsn() is not None


def resolve_sql_backend() -> str:
    """Resolve active MCP SQL backend: ``'serenedb'`` or ``'duckdb'``.

    Defaults to ``'serenedb'`` whenever ``SERENEDB_DSN`` is set (Option B),
    falling back to ``'duckdb'`` for zero-infra local stdio mode. Setting
    ``SPICY_REGS_SQL_BACKEND=duckdb`` provides an instant 1-env-var rollback
    even when ``SERENEDB_DSN`` is present.
    """
    explicit = os.environ.get("SPICY_REGS_SQL_BACKEND", "").strip().lower()
    if explicit:
        if explicit not in ("duckdb", "serenedb"):
            raise RuntimeError(f"SPICY_REGS_SQL_BACKEND must be 'duckdb' or 'serenedb', got: {explicit!r}")
        if explicit == "serenedb" and not is_configured():
            raise RuntimeError("SPICY_REGS_SQL_BACKEND=serenedb requires SERENEDB_DSN to be set")
        return explicit
    return "serenedb" if is_configured() else "duckdb"


# --- Zero-dependency SQL lexer & read-only guard -----------------------------


def _scan_single_quoted(sql: str, start: int, *, escape_backslash: bool) -> tuple[int, bool]:
    """Scan a single-quoted SQL string starting at the opening quote ``start``.

    Returns ``(next_index, closed)``. When ``escape_backslash`` is True (for
    PostgreSQL ``E'...'`` literals), ``\\`` escapes the following character.
    """
    n = len(sql)
    i = start + 1
    while i < n:
        ch = sql[i]
        if escape_backslash and ch == "\\":
            if i + 1 >= n:
                return n, False
            i += 2
            continue
        if ch == "'":
            if i + 1 < n and sql[i + 1] == "'":
                i += 2
                continue
            return i + 1, True
        i += 1
    return n, False


def _tokenize_sql_statements(sql: str) -> list[list[str]]:
    """Split ``sql`` into statements of uppercase tokens.

    Accurately lexes PostgreSQL ``--`` comments, nested ``/* ... */`` block
    comments, standard ``'...'`` strings, ``E'...'`` backslash-escape strings,
    double-quoted identifiers (preserving normalized names for function checks),
    and Unicode dollar-quoted literals (``$$...$$`` / ``$tag$...$tag$``).
    Unclosed constructs emit ``"<UNCLOSED>"`` so the guard fails closed.
    """
    statements: list[list[str]] = []
    current: list[str] = []
    n = len(sql)
    i = 0

    while i < n:
        ch = sql[i]
        if ch.isspace():
            i += 1
            continue
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            nl = sql.find("\n", i + 2)
            i = n if nl == -1 else nl + 1
            continue
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if sql[i] == "/" and i + 1 < n and sql[i + 1] == "*":
                    depth += 1
                    i += 2
                elif sql[i] == "*" and i + 1 < n and sql[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            if depth > 0:
                current.append("<UNCLOSED>")
            continue
        if (
            ch in ("e", "E")
            and i + 1 < n
            and sql[i + 1] == "'"
            and (i == 0 or not (sql[i - 1].isalnum() or sql[i - 1] == "_"))
        ):
            i, closed = _scan_single_quoted(sql, i + 1, escape_backslash=True)
            current.append("<STR>" if closed else "<UNCLOSED>")
            continue
        if ch == "'":
            i, closed = _scan_single_quoted(sql, i, escape_backslash=False)
            current.append("<STR>" if closed else "<UNCLOSED>")
            continue
        if ch == '"':
            i += 1
            ident_chars: list[str] = []
            closed = False
            while i < n:
                if sql[i] == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        ident_chars.append('"')
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                ident_chars.append(sql[i])
                i += 1
            if closed:
                current.append(f"<IDENT:{''.join(ident_chars).upper()}>")
            else:
                current.append("<UNCLOSED>")
            continue
        if ch == "$":
            tag_match = _DOLLAR_TAG_RE.match(sql, i)
            if tag_match:
                tag = tag_match.group(0)
                end = sql.find(tag, i + len(tag))
                if end == -1:
                    current.append("<UNCLOSED>")
                    i = n
                else:
                    current.append("<STR>")
                    i = end + len(tag)
                continue
        if ch == ";":
            if current:
                statements.append(current)
                current = []
            i += 1
            continue
        if ch.isalpha() or ch == "_":
            start = i
            i += 1
            while i < n and (sql[i].isalnum() or sql[i] == "_"):
                i += 1
            current.append(sql[start:i].upper())
            continue
        current.append(ch)
        i += 1

    if current:
        statements.append(current)
    return statements


def _token_ident(token: str) -> str:
    if token.startswith("<IDENT:") and token.endswith(">"):
        return token[7:-1]
    return token


def first_disallowed_statement(sql: str) -> str | None:
    """Return the first disallowed SQL construct in ``sql``, or ``None`` if read-only.

    Blocks:
    - writes, DDL, transactions, ``COPY``, ``ATTACH``, ``PRAGMA``, ``SET``/``RESET``
    - unclosed strings, comments, identifiers, or dollar-quoted literals
    - session/admin functions such as ``set_config(...)``, ``pg_terminate_backend(...)``,
      ``lo_import(...)``, and ``pg_read_file(...)``
    - data-modifying CTEs and write statements wrapped in ``EXPLAIN``
    - multi-statement SQL batches (single statement enforced)
    """
    statements = _tokenize_sql_statements(sql)
    for tokens in statements:
        if "<UNCLOSED>" in tokens:
            return "UNCLOSED_LITERAL"
        idx = 0
        while idx < len(tokens) and tokens[idx] == "(":
            idx += 1
        if idx >= len(tokens):
            continue
        verb = tokens[idx]
        if verb not in _ALLOWED_LEADING_KEYWORDS:
            return verb
        if verb == "EXPLAIN":
            for inner in tokens[idx + 1 :]:
                if inner in _BLOCKED_EXPLAIN_KEYWORDS:
                    return inner
        if verb == "WITH":
            for inner in tokens[idx + 1 :]:
                if inner in ("INSERT", "UPDATE", "DELETE", "MERGE"):
                    return inner
        for pos, tok in enumerate(tokens):
            ident = _token_ident(tok)
            if ident in _BLOCKED_FUNCTIONS and pos + 1 < len(tokens) and tokens[pos + 1] == "(":
                return ident
    if len(statements) > 1:
        return "MULTIPLE_STATEMENTS"
    return None


def _strip_trailing_semicolons(sql: str) -> str:
    """Remove trailing ``;`` outside comments/literals so a single query can be wrapped."""
    n = len(sql)
    i = 0
    last_semicolon = -1
    while i < n:
        ch = sql[i]
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            nl = sql.find("\n", i + 2)
            i = n if nl == -1 else nl + 1
            continue
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if sql[i] == "/" and i + 1 < n and sql[i + 1] == "*":
                    depth += 1
                    i += 2
                elif sql[i] == "*" and i + 1 < n and sql[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            continue
        if (
            ch in ("e", "E")
            and i + 1 < n
            and sql[i + 1] == "'"
            and (i == 0 or not (sql[i - 1].isalnum() or sql[i - 1] == "_"))
        ):
            i, _ = _scan_single_quoted(sql, i + 1, escape_backslash=True)
            continue
        if ch == "'":
            i, _ = _scan_single_quoted(sql, i, escape_backslash=False)
            continue
        if ch == '"':
            i += 1
            while i < n:
                if sql[i] == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "$":
            tag_match = _DOLLAR_TAG_RE.match(sql, i)
            if tag_match:
                tag = tag_match.group(0)
                end = sql.find(tag, i + len(tag))
                i = n if end == -1 else end + len(tag)
                continue
        if ch == ";":
            last_semicolon = i
            i += 1
            continue
        if not ch.isspace():
            last_semicolon = -1
        i += 1
    if last_semicolon != -1:
        return (sql[:last_semicolon] + sql[last_semicolon + 1 :]).strip()
    return sql.strip()


def wrap_bounded_query(sql: str, max_rows: int) -> str:
    """Wrap row-returning queries with a server-side ``LIMIT`` to prevent client OOM.

    SereneDB 26.12.1 does not support ``DECLARE ... CURSOR``, and psycopg's
    client-side cursor buffers the entire result set into RAM before
    ``fetchmany()`` runs. Wrapping ``SELECT`` / ``WITH`` / ``FROM`` / ``VALUES``
    / ``TABLE`` queries in ``SELECT * FROM (...) AS _mcp_bounded LIMIT N``
    caps work and memory server-side while preserving inner ``LIMIT`` clauses
    and leaving metadata commands (``DESCRIBE``, ``SHOW``, ``EXPLAIN``,
    ``SUMMARIZE``) unwrapped.
    """
    statements = _tokenize_sql_statements(sql)
    if len(statements) != 1:
        return sql
    tokens = statements[0]
    idx = 0
    while idx < len(tokens) and tokens[idx] == "(":
        idx += 1
    if idx >= len(tokens) or tokens[idx] not in _WRAPPABLE_LEADING_KEYWORDS:
        return sql
    inner = _strip_trailing_semicolons(sql)
    return f"SELECT * FROM (\n{inner}\n) AS _mcp_bounded LIMIT {int(max_rows)}"


def adapt_placeholders(sql: str) -> str:
    """Convert DuckDB-style ``?`` parameter placeholders to psycopg ``%s``.

    Ignores ``?`` inside single-quoted strings (including ``E'...'``),
    double-quoted identifiers, Unicode dollar-quoted literals, and SQL comments.
    Also escapes literal ``%`` as ``%%`` so psycopg does not misread
    ``ILIKE '%foo%'`` as a format specifier.
    """
    out: list[str] = []
    n = len(sql)
    i = 0
    while i < n:
        ch = sql[i]
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            nl = sql.find("\n", i + 2)
            end = n if nl == -1 else nl + 1
            out.append(sql[i:end].replace("%", "%%"))
            i = end
            continue
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            start = i
            depth = 1
            i += 2
            while i < n and depth > 0:
                if sql[i] == "/" and i + 1 < n and sql[i + 1] == "*":
                    depth += 1
                    i += 2
                elif sql[i] == "*" and i + 1 < n and sql[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            out.append(sql[start:i].replace("%", "%%"))
            continue
        if (
            ch in ("e", "E")
            and i + 1 < n
            and sql[i + 1] == "'"
            and (i == 0 or not (sql[i - 1].isalnum() or sql[i - 1] == "_"))
        ):
            start = i
            i, _ = _scan_single_quoted(sql, i + 1, escape_backslash=True)
            out.append(sql[start:i].replace("%", "%%"))
            continue
        if ch == "'":
            start = i
            i, _ = _scan_single_quoted(sql, i, escape_backslash=False)
            out.append(sql[start:i].replace("%", "%%"))
            continue
        if ch == '"':
            start = i
            i += 1
            while i < n:
                if sql[i] == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            out.append(sql[start:i].replace("%", "%%"))
            continue
        if ch == "$":
            tag_match = _DOLLAR_TAG_RE.match(sql, i)
            if tag_match:
                tag = tag_match.group(0)
                end = sql.find(tag, i + len(tag))
                stop = n if end == -1 else end + len(tag)
                out.append(sql[i:stop].replace("%", "%%"))
                i = stop
                continue
        if ch == "?":
            out.append("%s")
            i += 1
            continue
        if ch == "%":
            out.append("%%")
            i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


# --- Bot-protected query-time embedding client -------------------------------


class EmbeddingBudgetExceeded(RuntimeError):
    """Raised when the daily neuron budget circuit breaker trips."""


class EmbeddingUnavailableError(RuntimeError):
    """Raised when no query-time embedding backend is configured or reachable."""


def estimate_query_neurons(text: str) -> int:
    """Conservative neuron estimate for ``@cf/baai/bge-small-en-v1.5``.

    Counts ~4 chars per token (minimum 16 tokens) and bills at least 1 neuron
    per uncached live call so tiny repeated probes still count against the cap.
    """
    est_tokens = max(16, math.ceil(len(text) / 4))
    return max(1, math.ceil(est_tokens * NEURONS_PER_MILLION_TOKENS / 1_000_000))


class DailyNeuronBudget:
    """Thread-safe UTC daily neuron counter acting as an AI spend circuit breaker."""

    def __init__(
        self,
        daily_limit: int = DEFAULT_DAILY_NEURON_BUDGET,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        if daily_limit < 0:
            raise ValueError(f"daily_limit must be >= 0, got {daily_limit}")
        self.daily_limit = daily_limit
        self._now = now_fn or (lambda: datetime.now(timezone.utc))
        self._lock = threading.Lock()
        self._day = self._now().date()
        self._used = 0

    def _roll_day(self) -> None:
        today = self._now().date()
        if today != self._day:
            self._day = today
            self._used = 0

    def check_available(self, neurons: int) -> None:
        if neurons < 0:
            raise ValueError("neurons must be non-negative")
        with self._lock:
            self._roll_day()
            if self._used + neurons > self.daily_limit:
                raise EmbeddingBudgetExceeded(
                    f"Daily embedding neuron budget ({self.daily_limit}) exhausted for {self._day.isoformat()}"
                )

    def consume(self, neurons: int) -> int:
        if neurons < 0:
            raise ValueError("neurons must be non-negative")
        with self._lock:
            self._roll_day()
            if self._used + neurons > self.daily_limit:
                raise EmbeddingBudgetExceeded(
                    f"Daily embedding neuron budget ({self.daily_limit}) exhausted for {self._day.isoformat()}"
                )
            self._used += neurons
            return self._used

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            self._roll_day()
            return {
                "utc_day": self._day.isoformat(),
                "used": self._used,
                "limit": self.daily_limit,
                "remaining": max(0, self.daily_limit - self._used),
            }


def _normalize_query(text: str) -> str:
    cleaned = " ".join(text.strip().split())
    if len(cleaned) > MAX_EMBED_QUERY_CHARS:
        cleaned = cleaned[:MAX_EMBED_QUERY_CHARS].rstrip()
    return cleaned


def _l2_normalize(vec: Sequence[float]) -> list[float]:
    floats = [float(x) for x in vec]
    norm = math.sqrt(sum(x * x for x in floats))
    if norm <= 0.0:
        return floats
    return [x / norm for x in floats]


def _validate_embed_endpoint(url: str) -> str:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    if parsed.scheme == "https" and (
        host == "api.cloudflare.com" or host == "mcp.spicy-regs.dev" or host.endswith(".workers.dev")
    ):
        return url
    if parsed.scheme == "http" and host in ("127.0.0.1", "localhost"):
        return url
    raise EmbeddingUnavailableError(
        f"Refusing untrusted embedding endpoint host {host!r}; "
        "only api.cloudflare.com, mcp.spicy-regs.dev, *.workers.dev (https) or localhost allowed"
    )


_embed_http_lock = threading.Lock()
_embed_http_client: httpx.Client | None = None


def _get_embed_http_client() -> httpx.Client:
    global _embed_http_client
    with _embed_http_lock:
        if _embed_http_client is None or _embed_http_client.is_closed:
            _embed_http_client = httpx.Client(timeout=15.0)
        return _embed_http_client


def _call_workers_ai_embed(query: str) -> list[float]:
    """Encode one query via Worker-internal proxy or Cloudflare Workers AI REST API."""
    client = _get_embed_http_client()
    proxy_url = os.environ.get("SPICY_REGS_EMBED_URL", "").strip()
    if proxy_url:
        target = _validate_embed_endpoint(proxy_url)
        headers: dict[str, str] = {"Content-Type": "application/json"}
        shared_secret = os.environ.get("SPICY_REGS_EMBED_SECRET", "").strip()
        if shared_secret:
            headers["X-Embed-Token"] = shared_secret
        resp = client.post(target, json={"text": [query], "pooling": "cls"}, headers=headers, timeout=10.0)
        if resp.status_code == 429:
            try:
                err_body = resp.json()
            except ValueError:
                err_body = {}
            if isinstance(err_body, dict) and err_body.get("error") == "daily_neuron_budget_exceeded":
                raise EmbeddingBudgetExceeded("Global Worker daily embedding neuron budget exhausted")
        resp.raise_for_status()
        try:
            payload = resp.json()
        except ValueError as exc:
            raise EmbeddingUnavailableError("Non-JSON response from embedding proxy") from exc
    else:
        account_id = os.environ.get("CLOUDFLARE_ACCOUNT_ID", "").strip()
        token = os.environ.get("CLOUDFLARE_AI_TOKEN", "").strip() or os.environ.get("CLOUDFLARE_API_TOKEN", "").strip()
        if not (account_id and token):
            raise EmbeddingUnavailableError(
                "Workers AI embedding not configured (set SPICY_REGS_EMBED_URL or CLOUDFLARE_ACCOUNT_ID + CLOUDFLARE_AI_TOKEN)"
            )
        if not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", account_id):
            raise EmbeddingUnavailableError("CLOUDFLARE_ACCOUNT_ID contains invalid characters")
        url = _validate_embed_endpoint(
            f"https://api.cloudflare.com/client/v4/accounts/{account_id}/ai/run/{EMBEDDING_MODEL_CF}"
        )
        resp = client.post(
            url,
            json={"text": [query], "pooling": "cls"},
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            timeout=15.0,
        )
        resp.raise_for_status()
        try:
            payload = resp.json()
        except ValueError as exc:
            raise EmbeddingUnavailableError("Non-JSON response from Cloudflare Workers AI") from exc

    if not isinstance(payload, dict):
        raise EmbeddingUnavailableError("Unexpected response shape from Workers AI embedding endpoint")
    result_obj = payload.get("result")
    container = result_obj if isinstance(result_obj, dict) else payload
    data = container.get("data")
    if not isinstance(data, list) or not data or not isinstance(data[0], list):
        raise EmbeddingUnavailableError("Unexpected response shape from Workers AI embedding endpoint")
    vec = _l2_normalize(data[0])
    if len(vec) != EMBEDDING_DIMS:
        raise EmbeddingUnavailableError(f"Expected {EMBEDDING_DIMS}d embedding, got {len(vec)}d")
    return vec


class QueryEmbedder:
    """4-layer bot-protected query-time embedder (length cap + LRU cache + neuron cap + provider)."""

    def __init__(
        self,
        encode_fn: Callable[[str], list[float]] | None = None,
        *,
        daily_neuron_budget: int | None = None,
        cache_size: int = DEFAULT_EMBED_CACHE_SIZE,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        if daily_neuron_budget is None:
            raw_budget = os.environ.get("SPICY_REGS_DAILY_NEURON_BUDGET", "").strip()
            daily_neuron_budget = int(raw_budget) if raw_budget else DEFAULT_DAILY_NEURON_BUDGET
        self._encode_fn = encode_fn or _call_workers_ai_embed
        self.budget = DailyNeuronBudget(daily_limit=daily_neuron_budget, now_fn=now_fn)
        self._cache_size = max(1, cache_size)
        self._cache: OrderedDict[str, list[float]] = OrderedDict()
        self._lock = threading.Lock()

    def embed(self, raw_query: str) -> tuple[list[float], bool]:
        """Return ``(normalized_384d_vector, cache_hit)``."""
        query = _normalize_query(raw_query)
        if not query:
            raise ValueError("Search query must not be empty")
        key = hashlib.sha256(query.lower().encode("utf-8")).hexdigest()
        with self._lock:
            cached = self._cache.get(key)
            if cached is not None:
                self._cache.move_to_end(key)
                return cached, True

        neurons = estimate_query_neurons(query)
        # Check capacity before calling out, and debit only after a valid vector
        # returns so transient encoder outages never drain the daily budget.
        self.budget.check_available(neurons)
        vec = _l2_normalize(self._encode_fn(query))
        if len(vec) != EMBEDDING_DIMS:
            raise EmbeddingUnavailableError(f"Expected {EMBEDDING_DIMS}d embedding, got {len(vec)}d")
        self.budget.consume(neurons)
        with self._lock:
            self._cache[key] = vec
            self._cache.move_to_end(key)
            while len(self._cache) > self._cache_size:
                self._cache.popitem(last=False)
        return vec, False


def format_vector_literal(vec: Sequence[float]) -> str:
    """Format a float vector as a SereneDB/PostgreSQL array literal ``'[0.1,...]'``."""
    if len(vec) != EMBEDDING_DIMS:
        raise ValueError(f"Expected {EMBEDDING_DIMS}d vector, got {len(vec)}d")
    parts = []
    for val in vec:
        f = float(val)
        if not math.isfinite(f):
            raise ValueError("Vector contains non-finite value")
        parts.append(f"{f:.7g}")
    return "[" + ",".join(parts) + "]"


# --- SereneDB client & cursor adapter ----------------------------------------


class _QueryResult:
    """Thin DB-API-like wrapper matching DuckDB's ``cursor.execute(...).fetchall()`` idiom."""

    def __init__(self, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
        self.description = [(col,) for col in columns] if columns else None
        self._rows = rows
        self._pos = 0

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def fetchall(self) -> list[tuple[Any, ...]]:
        rest = self._rows[self._pos :]
        self._pos = len(self._rows)
        return rest

    def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        end = min(len(self._rows), self._pos + max(0, size))
        chunk = self._rows[self._pos : end]
        self._pos = end
        return chunk


def _parse_timeout_ms(raw: str | None, default_ms: int = 60_000) -> int:
    text = (raw or "").strip().lower()
    if not text:
        return default_ms
    match = re.fullmatch(r"(\d+)\s*(ms|s|m)?", text)
    if not match:
        return default_ms
    value = int(match.group(1))
    unit = match.group(2) or "ms"
    if unit == "ms":
        return max(100, value)
    if unit == "s":
        return max(100, value * 1000)
    return max(100, value * 60_000)


def _parse_ivf_nprobe(raw: str | None, default: int = DEFAULT_IVF_SEARCH_NPROBE) -> int:
    """Parse ``SPICY_REGS_SERENEDB_IVF_NPROBE`` (``-1`` for engine auto, or ``1..128``)."""
    text = (raw or "").strip()
    if not text:
        return default
    try:
        value = int(text)
    except ValueError:
        return default
    if value == -1:
        return -1
    if 1 <= value <= 128:
        return value
    return default


class SereneDBClient:
    """Read-only SereneDB client backed by psycopg (with hardened connection pool)."""

    def __init__(
        self,
        dsn: str,
        *,
        statement_timeout_ms: int | None = None,
        ivf_search_nprobe: int | None = None,
        pool_max_size: int | None = None,
        connect_fn: Callable[[str], Any] | None = None,
        enforce_tx_guard: bool | None = None,
    ) -> None:
        self.dsn = dsn
        self.statement_timeout_ms = (
            statement_timeout_ms
            if statement_timeout_ms is not None
            else _parse_timeout_ms(os.environ.get("SPICY_REGS_STATEMENT_TIMEOUT"), default_ms=60_000)
        )
        self.ivf_search_nprobe = (
            ivf_search_nprobe
            if ivf_search_nprobe is not None
            else _parse_ivf_nprobe(os.environ.get("SPICY_REGS_SERENEDB_IVF_NPROBE"))
        )
        if pool_max_size is None:
            raw_pool = os.environ.get("SPICY_REGS_SERENEDB_POOL_MAX", "").strip()
            pool_max_size = max(2, int(raw_pool)) if raw_pool else 16
        self._pool_max_size = pool_max_size
        self._connect_fn = connect_fn
        self._enforce_tx_guard = (connect_fn is None) if enforce_tx_guard is None else enforce_tx_guard
        self._pool: Any = None
        self._lock = threading.Lock()
        self._vec_index_checked_at = 0.0
        self._vec_index_exists: bool | None = None

    @staticmethod
    def _reset_connection(conn: Any) -> None:
        try:
            conn.rollback()
        except Exception:
            pass
        with conn.cursor() as cur:
            cur.execute("RESET ALL")
        conn.commit()

    def _get_pool(self) -> Any:
        if self._connect_fn is not None:
            return None
        with self._lock:
            if self._pool is None:
                try:
                    pool_mod = importlib.import_module("psycopg_pool")
                    self._pool = pool_mod.ConnectionPool(
                        conninfo=self.dsn,
                        min_size=1,
                        max_size=self._pool_max_size,
                        open=True,
                        check=pool_mod.ConnectionPool.check_connection,
                        reset=self._reset_connection,
                        kwargs={"autocommit": False, "connect_timeout": 5},
                    )
                except ImportError:
                    self._pool = False
            return self._pool if self._pool is not False else None

    def _open_direct(self) -> Any:
        if self._connect_fn is not None:
            return self._connect_fn(self.dsn)
        try:
            psycopg_mod = importlib.import_module("psycopg")
        except ImportError as exc:
            raise RuntimeError(
                "psycopg is required for SERENEDB_DSN; install with `pip install 'spicy-regs[serenedb]'`"
            ) from exc
        return psycopg_mod.connect(self.dsn, autocommit=False, connect_timeout=5)

    def execute_query(
        self,
        sql: str,
        params: Sequence[Any] | None = None,
        *,
        max_rows: int | None = None,
        adapt_qmark: bool = False,
        wrap_limit: bool = False,
        ivf_nprobe: int | None = None,
    ) -> _QueryResult:
        # Only adapt `?` -> `%s` and escape `%` -> `%%` when parameters are actually bound;
        # otherwise psycopg sends raw SQL without percent-interpolation.
        query_sql = adapt_placeholders(sql) if (adapt_qmark and params) else sql
        if wrap_limit and max_rows is not None:
            query_sql = wrap_bounded_query(query_sql, max_rows)
        pool = self._get_pool()
        if pool is not None:
            with pool.connection() as conn:
                return self._run_on_conn(conn, query_sql, params, max_rows=max_rows, ivf_nprobe=ivf_nprobe)
        conn = self._open_direct()
        try:
            return self._run_on_conn(conn, query_sql, params, max_rows=max_rows, ivf_nprobe=ivf_nprobe)
        finally:
            conn.close()

    def _run_on_conn(
        self,
        conn: Any,
        sql: str,
        params: Sequence[Any] | None,
        *,
        max_rows: int | None,
        ivf_nprobe: int | None = None,
    ) -> _QueryResult:
        if not self._enforce_tx_guard:
            with conn.cursor() as cur:
                if params:
                    cur.execute(sql, tuple(params))
                else:
                    cur.execute(sql)
                desc = cur.description
                columns = [d[0] for d in desc] if desc else []
                if not columns:
                    return _QueryResult([], [])
                rows = cur.fetchmany(max_rows) if max_rows is not None else cur.fetchall()
                return _QueryResult(columns, list(rows))

        try:
            with conn.cursor() as cur:
                cur.execute("BEGIN TRANSACTION READ ONLY")
                if self.statement_timeout_ms:
                    cur.execute(f"SET LOCAL statement_timeout = '{int(self.statement_timeout_ms)}ms'")
                if ivf_nprobe is not None and ivf_nprobe > 0:
                    cur.execute(f"SET LOCAL sdb_ivf_search_nprobe = {int(ivf_nprobe)}")
                if params:
                    cur.execute(sql, tuple(params))
                else:
                    cur.execute(sql)
                desc = cur.description
                columns = [d[0] for d in desc] if desc else []
                if not columns:
                    return _QueryResult([], [])
                rows = cur.fetchmany(max_rows) if max_rows is not None else cur.fetchall()
                return _QueryResult(columns, list(rows))
        finally:
            try:
                conn.rollback()
            except Exception:
                pass

    def has_vector_index(self, *, ttl_seconds: float = 60.0) -> bool:
        """Return whether ``idx_vec_chunks`` is present (cached briefly to avoid wasted AI calls)."""
        if self._connect_fn is not None:
            return True
        now = time.monotonic()
        with self._lock:
            if self._vec_index_exists is not None and (now - self._vec_index_checked_at) < ttl_seconds:
                return self._vec_index_exists
        try:
            self.execute_query(f"SELECT 1 FROM {VECTOR_CHUNKS_INDEX} LIMIT 0")
            exists = True
        except Exception:
            exists = False
        with self._lock:
            self._vec_index_exists = exists
            self._vec_index_checked_at = now
        return exists

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> _QueryResult:
        """DuckDB-compatible ``cursor.execute(sql, params)`` shim for shared MCP helpers."""
        return self.execute_query(sql, params, adapt_qmark=True)

    def close(self) -> None:
        with self._lock:
            if self._pool and self._pool is not False:
                self._pool.close()
            self._pool = None


_client_lock = threading.Lock()
_cached_client: SereneDBClient | None = None
_cached_embedder: QueryEmbedder | None = None


def get_client() -> SereneDBClient:
    global _cached_client
    dsn = resolve_dsn()
    if dsn is None:
        raise RuntimeError("SERENEDB_DSN is not configured")
    with _client_lock:
        if _cached_client is None or _cached_client.dsn != dsn:
            if _cached_client is not None:
                _cached_client.close()
            _cached_client = SereneDBClient(dsn)
        return _cached_client


def get_embedder() -> QueryEmbedder:
    global _cached_embedder
    with _client_lock:
        if _cached_embedder is None:
            _cached_embedder = QueryEmbedder()
        return _cached_embedder


def reset_client_cache() -> None:
    global _cached_client, _cached_embedder, _embed_http_client
    with _client_lock:
        if _cached_client is not None:
            _cached_client.close()
        _cached_client = None
        _cached_embedder = None
    with _embed_http_lock:
        if _embed_http_client is not None:
            _embed_http_client.close()
            _embed_http_client = None


atexit.register(reset_client_cache)


# --- High-level search query builders & runners ------------------------------


def _validate_date(value: str | None, name: str) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    if not _SAFE_DATE_RE.fullmatch(cleaned):
        raise ValueError(f"{name} must be YYYY-MM-DD, got {value!r}")
    return cleaned


def _validate_code(value: str | None, name: str) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    if not _SAFE_CODE_RE.fullmatch(cleaned):
        raise ValueError(f"{name} contains invalid characters: {value!r}")
    return cleaned


@dataclass(frozen=True)
class JurisdictionScope:
    """Which records a search covers: federal ones, state ones, or both."""

    federal: bool
    states: bool
    codes: tuple[str, ...] = ()  # USPS codes; empty means every state

    @property
    def label(self) -> str:
        if self.federal:
            return "all" if self.states else "federal"
        return ",".join(self.codes) or "states"


def resolve_jurisdiction(value: str | None, corpus: str = "all") -> JurisdictionScope:
    """Parse a ``jurisdiction`` argument.

    Searches are federal unless the caller asks for a state, so state records
    never turn up in a federal answer by surprise. Naming a state corpus counts
    as asking.
    """
    cleaned = (value or "").strip()
    spec = SEARCH_CORPORA.get(corpus)
    if not cleaned:
        cleaned = (spec.jurisdiction if spec is not None else None) or "federal"
    keyword = cleaned.lower()
    if keyword == "federal":
        scope = JurisdictionScope(federal=True, states=False)
    elif keyword == "states":
        scope = JurisdictionScope(federal=False, states=True)
    elif keyword == "all":
        scope = JurisdictionScope(federal=True, states=True)
    else:
        codes = tuple(dict.fromkeys(part.strip().upper() for part in cleaned.split(",")))
        if not all(_STATE_CODE_RE.fullmatch(code) for code in codes):
            raise ValueError(
                f"jurisdiction must be 'federal', 'states', 'all', or USPS codes such as 'VA' or 'VA,DC', got {value!r}"
            )
        loaded = sorted({s.jurisdiction for s in SEARCH_CORPORA.values() if s.jurisdiction})
        if missing := [code for code in codes if code not in loaded]:
            raise ValueError(f"No searchable records for {', '.join(missing)} yet; available: {', '.join(loaded)}")
        scope = JurisdictionScope(federal=False, states=True, codes=codes)
    if spec is not None and not _in_scope(spec, scope):
        kind = spec.jurisdiction or "federal"
        raise ValueError(f"Corpus '{spec.name}' holds only {kind} records, so jurisdiction={value!r} matches nothing")
    return scope


def _in_scope(spec: CorpusSearchSpec, scope: JurisdictionScope) -> bool:
    if spec.jurisdiction is None:
        return scope.federal
    return scope.states and (not scope.codes or spec.jurisdiction in scope.codes)


def _check_agency_scope(agency: str | None, scope: JurisdictionScope) -> None:
    if agency and not scope.federal:
        raise ValueError(
            "agency_code matches federal agencies only and can't filter state records; use jurisdiction to pick a state"
        )


def _corpus_filter_status(
    spec: CorpusSearchSpec,
    *,
    agency: str | None,
    docket: str | None,
    since: str | None,
    until: str | None,
) -> tuple[str, str | None]:
    """Check whether ``spec`` can faithfully enforce the requested filters.

    Returns ``("match", None)``, ``("empty", None)`` (fixed-agency mismatch),
    or ``("unsupported", "<filter_name>")``.
    """
    if agency:
        if spec.agency_col:
            pass
        elif spec.fixed_agency:
            if agency.upper() != spec.fixed_agency:
                return "empty", None
        else:
            return "unsupported", "agency_code"
    if docket and not spec.docket_col:
        return "unsupported", "docket_id"
    if since and not spec.date_col:
        return "unsupported", "since_date"
    if until and not spec.date_col:
        return "unsupported", "until_date"
    return "match", None


def _chunk_corpus(spec: CorpusSearchSpec) -> str:
    return spec.chunk_corpus or spec.name


def build_fts_query(
    spec: CorpusSearchSpec,
    query: str,
    *,
    phrase: bool = False,
    agency_code: str | None = None,
    docket_id: str | None = None,
    since_date: str | None = None,
    until_date: str | None = None,
    limit: int = 20,
) -> tuple[str, list[Any]]:
    """Build a parameterized covering BM25 / ``ts_phrase`` query against ``idx_<corpus>``."""
    cleaned_query = _normalize_query(query)
    if not cleaned_query:
        raise ValueError("Search query must not be empty")
    if limit <= 0 or limit > 100:
        raise ValueError("limit must be between 1 and 100")

    agency = _validate_code(agency_code, "agency_code")
    docket = _validate_code(docket_id, "docket_id")
    since = _validate_date(since_date, "since_date")
    until = _validate_date(until_date, "until_date")

    status, unsupported = _corpus_filter_status(spec, agency=agency, docket=docket, since=since, until=until)
    if status == "unsupported":
        raise ValueError(f"Corpus '{spec.name}' does not support filtering by {unsupported}")

    idx = spec.index_name
    params: list[Any] = []
    fts_terms: list[str] = []
    for col in spec.text_cols:
        if phrase:
            fts_terms.append(f'"{col}" @@ ts_phrase(%s)')
        else:
            fts_terms.append(f'"{col}" @@ %s')
        params.append(cleaned_query)

    where_clauses = ["(" + " OR ".join(fts_terms) + ")"]
    if agency and spec.agency_col:
        where_clauses.append(f'"{spec.agency_col}" = %s')
        params.append(agency.upper() if spec.agency_col == "agency_code" else agency)
    elif agency and spec.fixed_agency and agency.upper() != spec.fixed_agency:
        where_clauses.append("FALSE")
    if docket and spec.docket_col:
        where_clauses.append(f'"{spec.docket_col}" = %s')
        params.append(docket)
    if since and spec.date_col:
        where_clauses.append(f'"{spec.date_col}" >= %s')
        params.append(since)
    if until and spec.date_col:
        # Lexicographically valid for both YYYY-MM-DD dates and ISO-8601 timestamps
        # (including comments, documents, dockets, and fcc_filings.date_received).
        where_clauses.append(f'"{spec.date_col}" <= %s')
        params.append(until + "T23:59:59Z")

    select_cols = ", ".join(f'"{c}"' for c in spec.include_cols)
    params.append(limit)
    sql = (
        f"SELECT {select_cols}, bm25({idx}.tableoid) AS bm25_score "
        f"FROM {idx} "
        f"WHERE {' AND '.join(where_clauses)} "
        f"ORDER BY bm25_score DESC "
        f"LIMIT %s"
    )
    return sql, params


def build_semantic_query(
    query: str,
    query_vector: Sequence[float] | None,
    *,
    corpus: str = "all",
    mode: str = "hybrid",
    agency_code: str | None = None,
    docket_id: str | None = None,
    since_date: str | None = None,
    until_date: str | None = None,
    jurisdiction: str | None = None,
    limit: int = 20,
    rrf_candidates: int = DEFAULT_RRF_CANDIDATES,
) -> tuple[str, list[Any]]:
    """Build a parameterized hybrid RRF or pure ANN query on ``idx_vec_chunks``.

    Preserves the Phase 0 2-step CTE pattern (``LIMIT`` inside ``lex_raw`` and
    ``vec_raw`` BEFORE ``ROW_NUMBER()``) so SereneDB keeps Top-K pushdown (~1.3 ms
    p50 instead of ~102 ms), and deduplicates multi-chunk hits to the highest-
    scoring passage per ``(corpus, parent_id)``.
    """
    cleaned_query = _normalize_query(query)
    if not cleaned_query:
        raise ValueError("Search query must not be empty")
    if mode not in ("hybrid", "vector", "fts"):
        raise ValueError("mode must be 'hybrid', 'vector', or 'fts'")
    if mode in ("hybrid", "vector") and query_vector is None:
        raise ValueError(f"mode={mode!r} requires a query_vector")
    if corpus != "all" and corpus not in SEARCH_CORPORA:
        raise ValueError(f"Unknown corpus {corpus!r}; valid: 'all' or {sorted(SEARCH_CORPORA)}")
    if limit <= 0 or limit > 100:
        raise ValueError("limit must be between 1 and 100")

    agency = _validate_code(agency_code, "agency_code")
    docket = _validate_code(docket_id, "docket_id")
    since = _validate_date(since_date, "since_date")
    until = _validate_date(until_date, "until_date")
    scope = resolve_jurisdiction(jurisdiction, corpus)
    _check_agency_scope(agency, scope)

    filter_clauses: list[str] = []
    filter_params: list[Any] = []
    state_specs = [spec for spec in SEARCH_CORPORA.values() if spec.jurisdiction and spec.embedded]
    if corpus != "all":
        if not SEARCH_CORPORA[corpus].embedded:
            raise ValueError(f"Corpus '{corpus}' has no embeddings; use search_corpus")
        filter_clauses.append("corpus = %s")
        filter_params.append(_chunk_corpus(SEARCH_CORPORA[corpus]))
    elif not scope.federal:
        wanted = [_chunk_corpus(spec) for spec in state_specs if _in_scope(spec, scope)]
        if not wanted:
            raise ValueError(f"No embedded records for jurisdiction={jurisdiction!r}; use search_corpus")
        filter_clauses.append(f"corpus IN ({', '.join(['%s'] * len(wanted))})")
        filter_params.extend(wanted)
    elif not scope.states or agency:
        # The chunks index stores a state row's jurisdiction in agency_code, so
        # an agency filter has to leave state rows out: 'VA' would match Virginia.
        for spec in state_specs:
            filter_clauses.append("corpus <> %s")
            filter_params.append(_chunk_corpus(spec))
    if agency:
        filter_clauses.append("agency_code = %s")
        filter_params.append(agency.upper())
    if docket:
        filter_clauses.append("docket_id = %s")
        filter_params.append(docket)
    if since:
        filter_clauses.append("posted_date >= %s")
        filter_params.append(since)
    if until:
        filter_clauses.append("posted_date <= %s")
        filter_params.append(until + "T23:59:59Z")

    filter_sql = (" AND " + " AND ".join(filter_clauses)) if filter_clauses else ""
    idx = VECTOR_CHUNKS_INDEX
    cols = "chunk_id, corpus, parent_id, chunk_index, agency_code, docket_id, posted_date, title, snippet, submission_count"
    cand_limit = max(rrf_candidates, limit * 3)

    if mode == "vector":
        if query_vector is None:
            raise ValueError("mode='vector' requires a query_vector")
        vec_lit = format_vector_literal(query_vector)
        where = f"WHERE {' AND '.join(filter_clauses)}" if filter_clauses else ""
        sql = (
            f"WITH vec_raw AS ("
            f"  SELECT {cols}, (embedding <=> %s::REAL[{EMBEDDING_DIMS}]) AS cosine_distance "
            f"  FROM {idx} {where} "
            f"  ORDER BY cosine_distance ASC LIMIT %s"
            f") "
            f"SELECT {cols}, cosine_distance "
            f"FROM vec_raw "
            f"QUALIFY ROW_NUMBER() OVER (PARTITION BY corpus, parent_id ORDER BY cosine_distance ASC) = 1 "
            f"ORDER BY cosine_distance ASC LIMIT %s"
        )
        return sql, [vec_lit, *filter_params, cand_limit, limit]

    if mode == "fts":
        sql = (
            f"WITH lex_raw AS ("
            f"  SELECT {cols}, bm25({idx}.tableoid) AS bm25_score "
            f"  FROM {idx} "
            f"  WHERE (title @@ %s OR chunk_text @@ %s){filter_sql} "
            f"  ORDER BY bm25_score DESC LIMIT %s"
            f") "
            f"SELECT {cols}, bm25_score "
            f"FROM lex_raw "
            f"QUALIFY ROW_NUMBER() OVER (PARTITION BY corpus, parent_id ORDER BY bm25_score DESC) = 1 "
            f"ORDER BY bm25_score DESC LIMIT %s"
        )
        return sql, [cleaned_query, cleaned_query, *filter_params, cand_limit, limit]

    # Hybrid BM25 + Vector Reciprocal Rank Fusion (2-step CTE preserving Top-K pushdown)
    if query_vector is None:
        raise ValueError("mode='hybrid' requires a query_vector")
    vec_lit = format_vector_literal(query_vector)
    vec_where = f"WHERE {' AND '.join(filter_clauses)}" if filter_clauses else ""
    sql = (
        f"WITH lex_raw AS ("
        f"  SELECT {cols}, bm25({idx}.tableoid) AS bm25_score "
        f"  FROM {idx} "
        f"  WHERE (title @@ %s OR chunk_text @@ %s){filter_sql} "
        f"  ORDER BY bm25_score DESC LIMIT %s"
        f"), "
        f"lex AS ("
        f"  SELECT *, ROW_NUMBER() OVER (ORDER BY bm25_score DESC) AS lex_rank FROM lex_raw"
        f"), "
        f"vec_raw AS ("
        f"  SELECT {cols}, (embedding <=> %s::REAL[{EMBEDDING_DIMS}]) AS cosine_distance "
        f"  FROM {idx} {vec_where} "
        f"  ORDER BY cosine_distance ASC LIMIT %s"
        f"), "
        f"vec AS ("
        f"  SELECT *, ROW_NUMBER() OVER (ORDER BY cosine_distance ASC) AS vec_rank FROM vec_raw"
        f"), "
        f"fused AS ("
        f"  SELECT "
        f"    COALESCE(l.chunk_id, v.chunk_id) AS chunk_id, "
        f"    COALESCE(l.corpus, v.corpus) AS corpus, "
        f"    COALESCE(l.parent_id, v.parent_id) AS parent_id, "
        f"    COALESCE(l.chunk_index, v.chunk_index) AS chunk_index, "
        f"    COALESCE(l.agency_code, v.agency_code) AS agency_code, "
        f"    COALESCE(l.docket_id, v.docket_id) AS docket_id, "
        f"    COALESCE(l.posted_date, v.posted_date) AS posted_date, "
        f"    COALESCE(l.title, v.title) AS title, "
        f"    COALESCE(l.snippet, v.snippet) AS snippet, "
        f"    COALESCE(l.submission_count, v.submission_count) AS submission_count, "
        f"    COALESCE(1.0 / ({DEFAULT_RRF_K} + l.lex_rank), 0.0) "
        f"      + COALESCE(1.0 / ({DEFAULT_RRF_K} + v.vec_rank), 0.0) AS rrf_score, "
        f"    l.bm25_score AS bm25_score, "
        f"    v.cosine_distance AS cosine_distance "
        f"  FROM lex l FULL OUTER JOIN vec v ON l.chunk_id = v.chunk_id"
        f") "
        f"SELECT * FROM fused "
        f"QUALIFY ROW_NUMBER() OVER (PARTITION BY corpus, parent_id ORDER BY rrf_score DESC) = 1 "
        f"ORDER BY rrf_score DESC LIMIT %s"
    )
    params: list[Any] = [
        cleaned_query,
        cleaned_query,
        *filter_params,
        cand_limit,
        vec_lit,
        *filter_params,
        cand_limit,
        limit,
    ]
    return sql, params


def search_corpus(
    client: SereneDBClient,
    query: str,
    *,
    corpus: str = "all",
    phrase: bool = False,
    agency_code: str | None = None,
    docket_id: str | None = None,
    since_date: str | None = None,
    until_date: str | None = None,
    jurisdiction: str | None = None,
    limit: int = 20,
    jsonify: Callable[[Any], Any] = lambda v: v,
) -> dict[str, Any]:
    """Run covering BM25 or ``ts_phrase`` search over one corpus or across all indexed corpora."""
    if corpus != "all" and corpus not in SEARCH_CORPORA:
        return {"error": f"Unknown corpus '{corpus}'", "available_corpora": sorted(SEARCH_CORPORA)}
    if limit <= 0 or limit > 100:
        raise ValueError("limit must be between 1 and 100")
    cleaned_query = _normalize_query(query)
    if not cleaned_query:
        raise ValueError("Search query must not be empty")

    agency = _validate_code(agency_code, "agency_code")
    docket = _validate_code(docket_id, "docket_id")
    since = _validate_date(since_date, "since_date")
    until = _validate_date(until_date, "until_date")
    scope = resolve_jurisdiction(jurisdiction, corpus)
    _check_agency_scope(agency, scope)

    targets = (
        [spec for spec in SEARCH_CORPORA.values() if _in_scope(spec, scope)]
        if corpus == "all"
        else [SEARCH_CORPORA[corpus]]
    )
    per_target_limit = limit if len(targets) == 1 else min(limit, max(5, math.ceil(limit / 2)))

    hits: list[dict[str, Any]] = []
    skipped: list[str] = []
    for spec in targets:
        status, unsupported = _corpus_filter_status(spec, agency=agency, docket=docket, since=since, until=until)
        if status == "empty":
            if len(targets) > 1:
                continue
            return {
                "engine": "serenedb",
                "corpus": corpus,
                "jurisdiction": scope.label,
                "phrase": phrase,
                "query": cleaned_query,
                "result_count": 0,
                "results": [],
            }
        if status == "unsupported":
            if len(targets) == 1:
                raise ValueError(f"Corpus '{spec.name}' does not support filtering by {unsupported}")
            skipped.append(spec.name)
            continue

        sql, params = build_fts_query(
            spec,
            cleaned_query,
            phrase=phrase,
            agency_code=agency,
            docket_id=docket,
            since_date=since,
            until_date=until,
            limit=per_target_limit,
        )
        try:
            res = client.execute_query(sql, params, max_rows=per_target_limit)
        except Exception as exc:
            if len(targets) == 1:
                if _is_missing_relation_error(exc, spec.index_name):
                    raise ValueError(
                        f"The search index for '{spec.name}' is not built yet; use query_sql on that table for now"
                    ) from exc
                raise
            logger.warning("Skipping corpus %s during fan-out search: %s", spec.name, type(exc).__name__)
            skipped.append(spec.name)
            continue
        cols = [d[0] for d in res.description] if res.description else []
        for row in res.fetchall():
            item = {col: jsonify(val) for col, val in zip(cols, row)}
            item["corpus"] = spec.name
            hits.append(item)

    hits.sort(key=lambda r: float(r.get("bm25_score") or 0.0), reverse=True)
    hits = hits[:limit]
    result: dict[str, Any] = {
        "engine": "serenedb",
        "corpus": corpus,
        "jurisdiction": scope.label,
        "phrase": phrase,
        "query": cleaned_query,
        "result_count": len(hits),
        "results": hits,
    }
    if skipped:
        result["skipped_corpora"] = skipped
    return result


def _is_missing_relation_error(exc: Exception, name: str) -> bool:
    return name in str(exc) and (type(exc).__name__ == "UndefinedTable" or "does not exist" in str(exc).lower())


def _is_missing_vector_index_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return (
        VECTOR_CHUNKS_INDEX in msg
        or VECTOR_CHUNKS_VIEW in msg
        or type(exc).__name__ == "UndefinedTable"
        or "does not exist" in msg
    )


def semantic_search(
    client: SereneDBClient,
    embedder: QueryEmbedder,
    query: str,
    *,
    corpus: str = "all",
    mode: str = "hybrid",
    agency_code: str | None = None,
    docket_id: str | None = None,
    since_date: str | None = None,
    until_date: str | None = None,
    jurisdiction: str | None = None,
    limit: int = 20,
    jsonify: Callable[[Any], Any] = lambda v: v,
) -> dict[str, Any]:
    """Run hybrid BM25 + vector RRF search with automatic BM25 fallback on budget/encoder/index errors."""
    if corpus != "all" and corpus not in SEARCH_CORPORA:
        return {"error": f"Unknown corpus '{corpus}'", "available_corpora": sorted(SEARCH_CORPORA)}
    if mode not in ("hybrid", "vector", "fts"):
        return {"error": "mode must be 'hybrid', 'vector', or 'fts'"}
    # Checked before the query is embedded, so a bad argument costs no AI budget.
    scope = resolve_jurisdiction(jurisdiction, corpus)
    _check_agency_scope(_validate_code(agency_code, "agency_code"), scope)

    def _degrade(reason: str) -> dict[str, Any]:
        fallback_result = search_corpus(
            client,
            query,
            corpus=corpus,
            phrase=False,
            agency_code=agency_code,
            docket_id=docket_id,
            since_date=since_date,
            until_date=until_date,
            jurisdiction=jurisdiction,
            limit=limit,
            jsonify=jsonify,
        )
        fallback_result["requested_mode"] = mode
        fallback_result["effective_mode"] = "fts"
        fallback_result["semantic_fallback"] = reason
        return fallback_result

    searched = [
        spec for spec in SEARCH_CORPORA.values() if (spec.name == corpus if corpus != "all" else _in_scope(spec, scope))
    ]
    if not any(spec.embedded for spec in searched):
        return _degrade("bm25_corpus_not_embedded")
    if not client.has_vector_index():
        return _degrade("bm25_vector_index_not_built")

    query_vec: list[float] | None = None
    cache_hit = False
    effective_mode = mode

    if mode in ("hybrid", "vector"):
        try:
            query_vec, cache_hit = embedder.embed(query)
        except EmbeddingBudgetExceeded:
            return _degrade("bm25_daily_budget_reached")
        except (EmbeddingUnavailableError, httpx.HTTPError) as exc:
            logger.warning("Query encoder unavailable (%s); degrading semantic_search to BM25", type(exc).__name__)
            return _degrade("bm25_encoder_unavailable")

    sql, params = build_semantic_query(
        query,
        query_vec,
        corpus=corpus,
        mode=effective_mode,
        agency_code=agency_code,
        docket_id=docket_id,
        since_date=since_date,
        until_date=until_date,
        jurisdiction=jurisdiction,
        limit=limit,
    )
    try:
        nprobe = client.ivf_search_nprobe if effective_mode in ("hybrid", "vector") else None
        res = client.execute_query(sql, params, max_rows=limit, ivf_nprobe=nprobe)
    except Exception as exc:
        if _is_missing_vector_index_error(exc):
            logger.warning("Vector index unavailable (%s); degrading semantic_search to BM25", type(exc).__name__)
            return _degrade("bm25_vector_index_not_built")
        raise
    cols = [d[0] for d in res.description] if res.description else []
    rows = [{col: jsonify(val) for col, val in zip(cols, row)} for row in res.fetchall()]
    state_specs = {_chunk_corpus(spec): spec for spec in SEARCH_CORPORA.values() if spec.jurisdiction}
    for item in rows:
        if spec := state_specs.get(str(item.get("corpus"))):
            # Report Virginia as a jurisdiction, not as the agency code of Veterans Affairs.
            item["corpus"] = spec.name
            item["jurisdiction"] = spec.jurisdiction
            item["agency_code"] = None
    result: dict[str, Any] = {
        "engine": "serenedb",
        "corpus": corpus,
        "jurisdiction": scope.label,
        "mode": effective_mode,
        "query": _normalize_query(query),
        "embed_cache_hit": cache_hit,
        "result_count": len(rows),
        "results": rows,
    }
    not_embedded = [spec.name for spec in searched if not spec.embedded]
    if not_embedded and not agency_code:  # an agency filter leaves state records out anyway
        result["skipped_corpora"] = not_embedded
        result["skipped_hint"] = "These have no embeddings. Use search_corpus to search them by words."
    return result


# --- Declarative bootstrap SQL renderer (for R2 tablespace builder) ----------


def _sql_quote(value: str) -> str:
    if any(ch in value for ch in ("\x00", "\n", "\r")):
        raise ValueError("SQL literal contains illegal control characters")
    return "'" + value.replace("'", "''") + "'"


def _validate_identifier(name: str, label: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(name):
        raise ValueError(f"Unsafe {label}: {name!r}")
    return name


def _build_bootstrap_ddl(
    *,
    tables: Sequence[str],
    r2_bucket: str,
    r2_endpoint_host: str,
    r2_id_lit: str,
    r2_val_lit: str,
    rw_id_lit: str | None = None,
    rw_val_lit: str | None = None,
    tablespace_bucket: str | None = None,
    tablespace_prefix: str | None = None,
    basin_uri: str | None = None,
    basin_warehouse: str | None = None,
    basin_auth_lit: str | None = None,
    basin_namespace: str = "default",
    embeddings_glob: str | None = None,
    ro_role: str = DEFAULT_RO_ROLE,
    ro_auth_lit: str | None = None,
    lock_superuser: bool = True,
    ro_statement_timeout: str = "60s",
    corpora: Sequence[str] | None = None,
    include_vector_index: bool = False,
) -> list[str]:
    _validate_identifier(ro_role, "ro_role")
    _validate_identifier(basin_namespace, "basin_namespace")
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", r2_bucket):
        raise ValueError(f"Unsafe r2_bucket: {r2_bucket!r}")
    idx_bucket = tablespace_bucket or r2_bucket
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", idx_bucket):
        raise ValueError(f"Unsafe tablespace_bucket: {idx_bucket!r}")

    use_ephemeral_rw = bool(rw_id_lit and rw_val_lit)
    stmts: list[str] = []
    if use_ephemeral_rw:
        stmts.append(
            "CREATE SECRET r2_build_s3 ("
            f"TYPE s3, KEY_ID {rw_id_lit}, "
            f"SECRET {rw_val_lit}, "
            f"ENDPOINT {_sql_quote(r2_endpoint_host)}, "
            "URL_STYLE 'path', USE_SSL true, REGION 'auto')"
        )
    else:
        stmts.append(
            "CREATE PERSISTENT SECRET IF NOT EXISTS r2_s3_secret ("
            f"TYPE s3, KEY_ID {r2_id_lit}, "
            f"SECRET {r2_val_lit}, "
            f"ENDPOINT {_sql_quote(r2_endpoint_host)}, "
            "URL_STYLE 'path', USE_SSL true, REGION 'auto')"
        )

    # Keep default enable_external_file_cache = on (Iceberg MOR positional-delete
    # scans rely on external file cache spilling to temp/) and preserve_insertion_order
    # (already off by default in SereneDB 26.12.1).
    stmts.append("SET compaction_interval = 0")
    # SereneDB's default memory limit is 80% of the machine, and some index work
    # runs past it, so on a 16 GB GitHub runner the server has been killed for
    # memory mid-build. Its docs advise 50-60% when that happens; the build
    # container is also capped at 13 GB by the workflow.
    stmts.append(f"SET GLOBAL memory_limit = {_sql_quote(BUILD_MEMORY_LIMIT)}")
    stmts.append(
        "CREATE TEXT SEARCH DICTIONARY english_pos AS "
        "split_text(case := 'lower') | normalize_tokens('en_US.UTF-8', accent := false) | stem_words('en') "
        "WITH (frequency, position)"
    )

    ts_clause = ""
    if tablespace_prefix:
        clean_prefix = tablespace_prefix.strip("/")
        if not clean_prefix or ".." in clean_prefix:
            raise ValueError(f"Unsafe tablespace_prefix: {tablespace_prefix!r}")
        stmts.append(f"CREATE TABLESPACE r2_idx LOCATION {_sql_quote(f's3://{idx_bucket}/{clean_prefix}')}")
        ts_clause = " TABLESPACE r2_idx"

    use_basin = bool(basin_uri and basin_warehouse and basin_auth_lit)
    if use_basin:
        stmts.append(
            "CREATE SERVER r2_basin FOREIGN DATA WRAPPER iceberg_fdw OPTIONS ("
            f"warehouse {_sql_quote(basin_warehouse or '')}, "
            f"uri {_sql_quote(basin_uri or '')}, "
            "authorization_type 'oauth2', "
            f"token {basin_auth_lit})"
        )

    for table in tables:
        _validate_identifier(table, "table")
        if table in ("comments", "dockets") and use_basin:
            # Query Basin Iceberg tables directly without QUALIFY ROW_NUMBER():
            # Iceberg MERGE INTO MOR positional deletes already enforce unique
            # comment_id, and SereneDB 26.12.1 rejects CREATE INDEX on views
            # containing window functions.
            stmts.append(
                f'CREATE OR REPLACE VIEW public."{table}" AS SELECT * FROM r2_basin."{basin_namespace}"."{table}"'
            )
        elif table == "comments":
            stmts.append(
                f'CREATE OR REPLACE VIEW public."{table}" AS '
                f"SELECT * FROM read_parquet({_sql_quote(f's3://{r2_bucket}/comments/agency/agency_code=*/part-0.parquet')}, hive_partitioning=false)"
            )
        else:
            stmts.append(
                f'CREATE OR REPLACE VIEW public."{table}" AS '
                f"SELECT * FROM read_parquet({_sql_quote(f's3://{r2_bucket}/{table}.parquet')})"
            )

    selected_corpora = list(corpora) if corpora is not None else list(SEARCH_CORPORA)
    tiered_compaction_with = (
        " WITH ("
        "compaction_interval = 500, "
        "compaction_max_segments = 16, "
        "compaction_max_segments_bytes = 2147483648, "
        "segment_memory_max = 1073741824"
        ")"
    )
    tiered_indexes: list[str] = []
    # Bound FTS build concurrency too. With the default thread count (one per
    # core, 4 on a 16 GB runner) idx_comments ran out of memory at the engine's
    # 12.4 GiB limit in 3 of 5 builds on 2026-12-29/30 (runs 52609727341,
    # 52614420101, 52663848217) while the same statement passed in the others,
    # so its peak sits right at the limit. Two threads, as the vector build
    # below already uses, leave headroom for its 1 GiB segments and tiered
    # compaction running alongside.
    stmts.append("SET threads = 2")
    for name in selected_corpora:
        if name not in SEARCH_CORPORA:
            raise ValueError(f"Unknown search corpus: {name!r}")
        spec = SEARCH_CORPORA[name]
        idx_cols = [*spec.exact_cols, *(f'"{c}" english_pos' for c in spec.text_cols)]
        formatted_idx_cols = [f'"{c}"' if " " not in c else c for c in idx_cols]
        include_cols = ", ".join(f'"{c}"' for c in spec.include_cols)
        if name == "comments":
            # SereneDB 26.12.1 VACUUM (COMPACT_INDEX) always merges into 1 segment,
            # which overflows each segment's uint32_t::max (~4.29B) term-frequency
            # cap on 27M+ comments (~5.2B tokens). Use tiered 2 GiB-capped compaction
            # during build (~5-10 consolidated segments) and disable it via ALTER INDEX
            # after compaction settles so RO replicas never emit 403 R2 writes.
            stmts.append(
                f'CREATE INDEX {spec.index_name} ON public."{spec.name}" '
                f"USING inverted ({', '.join(formatted_idx_cols)}) "
                f"INCLUDE ({include_cols}){tiered_compaction_with}{ts_clause}"
            )
            tiered_indexes.append(spec.index_name)
        else:
            stmts.append(
                f'CREATE INDEX {spec.index_name} ON public."{spec.name}" '
                f"USING inverted ({', '.join(formatted_idx_cols)}) "
                f"INCLUDE ({include_cols}){ts_clause}"
            )
            # Compact smaller corpora into 1 single R2 segment while background
            # compaction stays disabled (compaction_interval = 0).
            stmts.append(f"VACUUM (COMPACT_INDEX) {spec.index_name}")

    # Freeze FTS tiered indexes (e.g. idx_comments) BEFORE starting the large
    # 26M-vector IVF build so background FTS compaction never competes for RAM.
    for idx_name in tiered_indexes:
        stmts.append(f"ALTER INDEX {idx_name} SET (compaction_interval = 0)")

    if include_vector_index and embeddings_glob:
        # Build 26M+ SQ8 IVF segments with bounded concurrency, smaller k-means
        # sample factor, 250k-doc/128 MiB segment caps, and compaction off, then
        # run deferred tiered 2 GiB compaction after scan/build buffers free up.
        vec_compaction_with = (
            " WITH ("
            "compaction_interval = 0, "
            "compaction_max_segments = 16, "
            "compaction_max_segments_bytes = 2147483648, "
            "segment_memory_max = 134217728, "
            "segment_docs_max = 250000"
            ")"
        )
        # One thread: two ran the 26M-vector build out of memory on Jan 1, 2027.
        stmts.append("SET threads = 1")
        stmts.append("SET sdb_ivf_sample_factor = 0.05")
        stmts.append(
            f'CREATE OR REPLACE VIEW public."{VECTOR_CHUNKS_VIEW}" AS '
            "SELECT chunk_id, corpus, parent_id, chunk_index, "
            "COALESCE("
            "NULLIF(agency_code, ''), "
            r"NULLIF(regexp_extract(filename, 'agency_code=([^/]+)\.parquet$', 1), '')"
            ") AS agency_code, "
            "docket_id, posted_date, title, chunk_text, snippet, submission_count, "
            f"CAST(embedding AS FLOAT[{EMBEDDING_DIMS}]) AS embedding "
            f"FROM read_parquet({_sql_quote(embeddings_glob)}, union_by_name=true, filename=true)"
        )
        stmts.append(
            f'CREATE INDEX {VECTOR_CHUNKS_INDEX} ON public."{VECTOR_CHUNKS_VIEW}" '
            "USING inverted ("
            "chunk_id, corpus, parent_id, agency_code, docket_id, posted_date, "
            "title english_pos, chunk_text english_pos, "
            "embedding ivf (metric = 'cosine', quant = 'sq8')"
            ") INCLUDE ("
            "chunk_id, corpus, parent_id, chunk_index, agency_code, docket_id, "
            "posted_date, title, snippet, submission_count"
            f"){vec_compaction_with}{ts_clause}"
        )
        stmts.append(f"ALTER INDEX {VECTOR_CHUNKS_INDEX} SET (compaction_interval = 500)")
        stmts.append(f"ALTER INDEX {VECTOR_CHUNKS_INDEX} SET (compaction_interval = 0)")

    if use_ephemeral_rw:
        stmts.extend(
            [
                "DROP SECRET r2_build_s3",
                (
                    "CREATE PERSISTENT SECRET r2_s3_secret ("
                    f"TYPE s3, KEY_ID {r2_id_lit}, "
                    f"SECRET {r2_val_lit}, "
                    f"ENDPOINT {_sql_quote(r2_endpoint_host)}, "
                    "URL_STYLE 'path', USE_SSL true, REGION 'auto')"
                ),
            ]
        )

    role_clause = f"LOGIN PASSWORD {ro_auth_lit}" if ro_auth_lit else "LOGIN"
    stmts.extend(
        [
            f"CREATE ROLE {ro_role} {role_clause}",
            f"ALTER ROLE {ro_role} SET default_transaction_read_only = on",
            f"ALTER ROLE {ro_role} SET statement_timeout = {_sql_quote(ro_statement_timeout)}",
            f"ALTER ROLE {ro_role} SET sdb_ivf_search_nprobe = {DEFAULT_IVF_SEARCH_NPROBE}",
            "REVOKE TEMP ON DATABASE postgres FROM PUBLIC",
            "REVOKE ALL ON SCHEMA public FROM PUBLIC",
            f"GRANT USAGE ON SCHEMA public TO {ro_role}",
            *[f'GRANT SELECT ON public."{t}" TO {ro_role}' for t in tables],
        ]
    )
    if include_vector_index and embeddings_glob:
        stmts.append(f'GRANT SELECT ON public."{VECTOR_CHUNKS_VIEW}" TO {ro_role}')
    if lock_superuser:
        stmts.append("ALTER ROLE postgres NOLOGIN")
    stmts.append("CHECKPOINT")
    return stmts


def render_bootstrap_sql_dry_run(
    *,
    tables: Sequence[str],
    r2_bucket: str,
    r2_endpoint_host: str,
    tablespace_bucket: str | None = None,
    tablespace_prefix: str | None = None,
    basin_uri: str | None = None,
    basin_warehouse: str | None = None,
    include_basin: bool = False,
    basin_namespace: str = "default",
    embeddings_glob: str | None = None,
    ro_role: str = DEFAULT_RO_ROLE,
    lock_superuser: bool = True,
    ro_statement_timeout: str = "60s",
    corpora: Sequence[str] | None = None,
    include_vector_index: bool = False,
) -> list[str]:
    """Render bootstrap DDL using only static redacted placeholders (safe to print)."""
    return _build_bootstrap_ddl(
        tables=tables,
        r2_bucket=r2_bucket,
        r2_endpoint_host=r2_endpoint_host,
        r2_id_lit="'<REDACTED_RO>'",
        r2_val_lit="'<REDACTED_RO>'",
        rw_id_lit="'<REDACTED_RW>'",
        rw_val_lit="'<REDACTED_RW>'",
        tablespace_bucket=tablespace_bucket,
        tablespace_prefix=tablespace_prefix,
        basin_uri=basin_uri,
        basin_warehouse=basin_warehouse,
        basin_auth_lit="'<REDACTED>'" if include_basin else None,
        basin_namespace=basin_namespace,
        embeddings_glob=embeddings_glob,
        ro_role=ro_role,
        ro_auth_lit="'<REDACTED>'",
        lock_superuser=lock_superuser,
        ro_statement_timeout=ro_statement_timeout,
        corpora=corpora,
        include_vector_index=include_vector_index,
    )


def render_bootstrap_sql(
    *,
    tables: Sequence[str],
    r2_bucket: str,
    r2_endpoint_host: str,
    r2_access_key_id: str,
    r2_secret_access_key: str,
    rw_access_key_id: str | None = None,
    rw_secret_access_key: str | None = None,
    tablespace_bucket: str | None = None,
    tablespace_prefix: str | None = None,
    basin_uri: str | None = None,
    basin_warehouse: str | None = None,
    basin_token: str | None = None,
    basin_namespace: str = "default",
    embeddings_glob: str | None = None,
    ro_role: str = DEFAULT_RO_ROLE,
    ro_password: str = "",
    allow_empty_ro_password: bool = False,
    lock_superuser: bool = True,
    ro_statement_timeout: str = "60s",
    corpora: Sequence[str] | None = None,
    include_vector_index: bool = False,
) -> list[str]:
    """Generate ordered, Phase-0-verified DDL statements to initialize a SereneDB index build.

    Uses every verified SereneDB 26.12.1 quirk from Phase 0:
    - When ``rw_access_key_id`` / ``rw_secret_access_key`` are provided, creates an
      in-memory **non-persistent** ``CREATE SECRET r2_build_s3`` during index build,
      drops it when done, and persists ONLY the read-only ``r2_s3_secret`` so RW
      secret bytes never touch SereneDB's WAL or snapshot.
    - Basin ``iceberg_fdw`` with ``authorization_type 'oauth2'`` queried via 3-part name
    - ``stem_words('en')`` + ``WITH (frequency, position)`` (omitting ``offset`` cuts disk ~50%)
    - Covering ``INCLUDE (...)`` on every index
    - Optional ``CREATE TABLESPACE r2_idx LOCATION 's3://...'`` (in dedicated private
      ``tablespace_bucket`` when provided) so 100% of segments live in R2
    - Hardened ``spicy_mcp_ro`` with ``REVOKE TEMP ON DATABASE postgres FROM PUBLIC``,
      optional ``ALTER ROLE postgres NOLOGIN``, and trailing ``CHECKPOINT``
    """
    if not ro_password and not allow_empty_ro_password:
        raise ValueError("ro_password must be non-empty (set allow_empty_ro_password=True only for local dev)")
    return _build_bootstrap_ddl(
        tables=tables,
        r2_bucket=r2_bucket,
        r2_endpoint_host=r2_endpoint_host,
        r2_id_lit=_sql_quote(r2_access_key_id),
        r2_val_lit=_sql_quote(r2_secret_access_key),
        rw_id_lit=_sql_quote(rw_access_key_id) if (rw_access_key_id and rw_secret_access_key) else None,
        rw_val_lit=_sql_quote(rw_secret_access_key) if (rw_access_key_id and rw_secret_access_key) else None,
        tablespace_bucket=tablespace_bucket,
        tablespace_prefix=tablespace_prefix,
        basin_uri=basin_uri,
        basin_warehouse=basin_warehouse,
        basin_auth_lit=_sql_quote(basin_token) if basin_token else None,
        basin_namespace=basin_namespace,
        embeddings_glob=embeddings_glob,
        ro_role=ro_role,
        ro_auth_lit=_sql_quote(ro_password) if ro_password else None,
        lock_superuser=lock_superuser,
        ro_statement_timeout=ro_statement_timeout,
        corpora=corpora,
        include_vector_index=include_vector_index,
    )
