#!/usr/bin/env python3
"""Multi-chunk deduplicated embedding pipeline for Spicy Regs -> SereneDB (R2).

Supports all 11 text-heavy regulatory corpora with:
- Body-only SHA-256 deduplication (explicitly excluding ``comments.title``,
  which holds commenter names like "Comment from Jane Doe" and breaks form-letter
  dedup) while tracking ``submission_count``.
- Overlapping ~512-token (~1,600-char) chunking for long comments and extracted
  PDF attachments so deep passages remain semantically searchable.
- Incremental ``chunk_hash`` deduplication against prior embeddings Parquet so
  nightly runs only encode newly arrived unique chunks.
- Dual backends: local GPU ``sentence-transformers`` (historical backfill) and
  Cloudflare Workers AI ``@cf/baai/bge-small-en-v1.5`` (free-tier nightly deltas),
  plus a ``--verify-parity`` cosine-similarity check between the two.
"""

from __future__ import annotations

import argparse
import hashlib
import html
import json
import math
import os
import re
import sys
import time
from array import array
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from tqdm import tqdm

from spicy_regs.serenedb import (
    EMBEDDING_DIMS,
    EMBEDDING_MODEL_CF,
    EMBEDDING_MODEL_HF,
    NEURONS_PER_MILLION_TOKENS,
)

MODEL_PRESETS: dict[str, dict[str, Any]] = {
    "small": {
        "name": EMBEDDING_MODEL_HF,
        "dims": EMBEDDING_DIMS,
        "desc": "Default — exact match to Cloudflare Workers AI @cf/baai/bge-small-en-v1.5",
    },
    "base": {
        "name": "BAAI/bge-base-en-v1.5",
        "dims": 768,
        "desc": "Balanced quality/speed (768d)",
    },
    "large": {
        "name": "BAAI/bge-large-en-v1.5",
        "dims": 1024,
        "desc": "Highest quality, slowest (1024d)",
    },
    "minilm": {
        "name": "sentence-transformers/all-MiniLM-L6-v2",
        "dims": 384,
        "desc": "Lightweight 384d",
    },
    "nomic": {
        "name": "nomic-ai/nomic-embed-text-v1.5",
        "dims": 768,
        "desc": "Long context 8192 tokens (768d)",
    },
}

DEFAULT_PRESET = "small"
DEFAULT_CHUNK_MAX_CHARS = 1600
DEFAULT_CHUNK_OVERLAP_CHARS = 200
SNIPPET_MAX_CHARS = 400
WORKERS_AI_BATCH_SIZE = 100

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WHITESPACE_RE = re.compile(r"\s+")
_SENTENCE_BREAK_RE = re.compile(r"(?<=[.!?])\s+")


@dataclass(frozen=True)
class CorpusEmbedSpec:
    """Extraction rules for turning a published Parquet table into embeddable chunks."""

    corpus: str  # label stored on every chunk; differs from the table name only for state_va_comments
    id_col: str
    body_cols: tuple[str, ...]
    title_col: str | None = None
    agency_col: str | None = None
    docket_col: str | None = None
    date_col: str | None = None
    count_col: str | None = None


CORPUS_SPECS: dict[str, CorpusEmbedSpec] = {
    "comments": CorpusEmbedSpec(
        corpus="comments",
        id_col="comment_id",
        # Exclude `title` from body hash: regulations.gov stores "Comment from <Name>"
        # in title, which inflated uniqueness from 54.9% to 73.5% in Phase 0 Gate 3.
        body_cols=("comment", "text_content"),
        title_col="title",
        agency_col="agency_code",
        docket_col="docket_id",
        date_col="posted_date",
    ),
    "dockets": CorpusEmbedSpec(
        corpus="dockets",
        id_col="docket_id",
        body_cols=("title", "abstract"),
        title_col="title",
        agency_col="agency_code",
        docket_col="docket_id",
        date_col="modify_date",
    ),
    "documents": CorpusEmbedSpec(
        corpus="documents",
        id_col="document_id",
        body_cols=("title", "text_content"),
        title_col="title",
        agency_col="agency_code",
        docket_col="docket_id",
        date_col="posted_date",
    ),
    "federal_register": CorpusEmbedSpec(
        corpus="federal_register",
        id_col="document_number",
        body_cols=("title", "abstract"),
        title_col="title",
        agency_col="agency_slugs",
        docket_col="regulations_dot_gov_docket_id",
        date_col="publication_date",
    ),
    "state_va_comments": CorpusEmbedSpec(
        # The label these chunks were first embedded under. serenedb.SEARCH_CORPORA
        # filters on it, so changing one means changing both and re-embedding.
        corpus="state_comments",
        id_col="comment_id",
        body_cols=("comment",),
        title_col="title",
        agency_col="jurisdiction",
        docket_col="forum_id",
        date_col="posted_date",
    ),
    "fcc_filings": CorpusEmbedSpec(
        corpus="fcc_filings",
        id_col="id_submission",
        body_cols=("text_data",),
        agency_col=None,
        docket_col="proceeding_names_json",
        date_col="date_received",
    ),
    "sec_comments": CorpusEmbedSpec(
        corpus="sec_comments",
        id_col="comment_id",
        body_cols=("text_content",),
        title_col="commenter_name",
        docket_col="file_number",
        date_col="date_received",
        count_col="submission_count",
    ),
    "fdic_comments": CorpusEmbedSpec(
        corpus="fdic_comments",
        id_col="comment_id",
        body_cols=("text_content",),
        title_col="commenter_name",
        docket_col="comment_page_id",
        count_col="submission_count",
    ),
    "pcaob_comments": CorpusEmbedSpec(
        corpus="pcaob_comments",
        id_col="comment_id",
        body_cols=("text_content",),
        title_col="organization",
        docket_col="docket_id",
        date_col="comment_date",
    ),
    "fec_rulemaking_documents": CorpusEmbedSpec(
        corpus="fec_rulemaking_documents",
        id_col="doc_id",
        body_cols=("filename", "doc_description", "text_content"),
        title_col="filename",
        docket_col="rm_no",
        date_col="doc_date",
    ),
    "crb_filings": CorpusEmbedSpec(
        corpus="crb_filings",
        id_col="doc_id",
        body_cols=("title", "text_content"),
        title_col="title",
        docket_col="docket_number",
        date_col="filing_date",
    ),
}

# Backward-compatible aliases kept for callers/tests inspecting old constants.
TEXT_FIELDS = {name: list(spec.body_cols) for name, spec in CORPUS_SPECS.items()}
ID_FIELDS = {name: spec.id_col for name, spec in CORPUS_SPECS.items()}


def normalize_body_text(raw: str | None) -> str:
    """Strip HTML tags, unescape entities, and collapse whitespace."""
    if not raw or not isinstance(raw, str):
        return ""
    cleaned = html.unescape(raw)
    cleaned = _HTML_TAG_RE.sub(" ", cleaned)
    return _WHITESPACE_RE.sub(" ", cleaned).strip()


def body_sha256(text: str) -> str:
    return hashlib.sha256(text.lower().encode("utf-8")).hexdigest()


def chunk_text(
    text: str,
    *,
    max_chars: int = DEFAULT_CHUNK_MAX_CHARS,
    overlap_chars: int = DEFAULT_CHUNK_OVERLAP_CHARS,
) -> list[str]:
    """Split normalized text into overlapping ~512-token chunks respecting boundaries."""
    cleaned = normalize_body_text(text)
    if not cleaned:
        return []
    if max_chars <= 0:
        raise ValueError("max_chars must be positive")
    if overlap_chars < 0 or overlap_chars >= max_chars:
        raise ValueError("overlap_chars must be in [0, max_chars)")
    if len(cleaned) <= max_chars:
        return [cleaned]

    chunks: list[str] = []
    start = 0
    n = len(cleaned)
    while start < n:
        hard_end = min(start + max_chars, n)
        if hard_end == n:
            tail = cleaned[start:n].strip()
            if tail:
                chunks.append(tail)
            break

        window = cleaned[start:hard_end]
        cut = hard_end
        # Prefer a sentence boundary in the back half of the window, else last space.
        sentence_breaks = [m.end() for m in _SENTENCE_BREAK_RE.finditer(window) if m.end() >= max_chars // 2]
        if sentence_breaks:
            cut = start + sentence_breaks[-1]
        else:
            last_space = window.rfind(" ")
            if last_space >= max_chars // 2:
                cut = start + last_space

        piece = cleaned[start:cut].strip()
        if piece:
            chunks.append(piece)

        # Guarantee at least half the emitted window of forward progress even
        # when callers pass large overlap_chars values.
        min_next = start + max(1, (cut - start) // 2)
        next_start = max(min_next, cut - overlap_chars)
        # Snap overlap start forward to a word boundary so we don't slice mid-word.
        if next_start < n and next_start > 0 and not cleaned[next_start - 1].isspace():
            space_after = cleaned.find(" ", next_start)
            if space_after != -1 and space_after < cut:
                next_start = space_after + 1
        start = next_start

    return chunks


def _normalize_docket_value(raw: Any, corpus: str) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    if corpus == "fcc_filings" and text.startswith("["):
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list) and parsed:
                first = str(parsed[0]).strip()
                return first or None
        except ValueError:
            pass
    return text


def _normalize_agency_value(raw: Any, corpus: str) -> str | None:
    if raw is None:
        if corpus in ("sec_comments", "fdic_comments", "pcaob_comments", "fcc_filings", "crb_filings"):
            return corpus.split("_", 1)[0].upper()
        if corpus == "fec_rulemaking_documents":
            return "FEC"
        return None
    text = str(raw).strip()
    if not text:
        return None
    if corpus == "federal_register":
        first = text.split(",", 1)[0].strip()
        return first.upper() if first else None
    return text.upper()


def get_text_for_embedding(row: dict[str, Any], data_type: str) -> str:
    """Combine normalized body text fields for one record."""
    spec = CORPUS_SPECS[data_type]
    parts: list[str] = []
    for field in spec.body_cols:
        norm = normalize_body_text(row.get(field))
        if norm:
            parts.append(norm)
    return "\n\n".join(parts)


def build_deduped_chunks(
    rows: Iterable[dict[str, Any]],
    corpus: str,
    *,
    max_chars: int = DEFAULT_CHUNK_MAX_CHARS,
    overlap_chars: int = DEFAULT_CHUNK_OVERLAP_CHARS,
    default_agency: str | None = None,
) -> list[dict[str, Any]]:
    """Deduplicate records by ``(agency_code, docket_id, body_sha256)`` and emit chunks.

    Scoping dedup by ``(agency_code, docket_id)`` ensures identical form-letter
    campaigns collapse cleanly within each rulemaking without dropping
    cross-docket or cross-agency attribution. Downstream ``embed_parquet`` still
    reuses computed 384d vectors globally by ``chunk_hash`` so duplicate text
    across dockets is only embedded once.
    """
    spec = CORPUS_SPECS[corpus]
    unique_bodies: dict[tuple[str | None, str | None, str], dict[str, Any]] = {}

    for row in rows:
        parent_id = row.get(spec.id_col)
        if parent_id is None or str(parent_id).strip() == "":
            continue
        body = get_text_for_embedding(row, corpus)
        if not body:
            continue
        bhash = body_sha256(body)

        raw_count = row.get(spec.count_col) if spec.count_col else None
        try:
            count = max(1, int(raw_count)) if raw_count is not None else 1
        except (TypeError, ValueError):
            count = 1

        raw_agency = row.get(spec.agency_col) if spec.agency_col else None
        agency_code = _normalize_agency_value(raw_agency if raw_agency not in (None, "") else default_agency, corpus)
        docket_id = _normalize_docket_value(row.get(spec.docket_col) if spec.docket_col else None, corpus)
        body_key = (agency_code, docket_id, bhash)

        existing = unique_bodies.get(body_key)
        if existing is not None:
            existing["submission_count"] += count
            continue

        unique_bodies[body_key] = {
            "parent_id": str(parent_id),
            "agency_code": agency_code,
            "docket_id": docket_id,
            "posted_date": str(row[spec.date_col]) if spec.date_col and row.get(spec.date_col) is not None else None,
            "title": normalize_body_text(row.get(spec.title_col))[:300] if spec.title_col else None,
            "body": body,
            "submission_count": count,
        }

    chunks_by_scope: dict[tuple[str | None, str | None, str], dict[str, Any]] = {}
    for meta in unique_bodies.values():
        pieces = chunk_text(meta["body"], max_chars=max_chars, overlap_chars=overlap_chars)
        seen_in_parent: set[str] = set()
        for chunk_idx, piece in enumerate(pieces):
            chash = body_sha256(piece)
            if chash in seen_in_parent:
                continue
            seen_in_parent.add(chash)
            scope_key = (meta["agency_code"], meta["docket_id"], chash)
            prev = chunks_by_scope.get(scope_key)
            if prev is not None:
                prev["submission_count"] += meta["submission_count"]
                continue
            id_digest = hashlib.sha256(
                f"{spec.corpus}|{meta['agency_code'] or ''}|{meta['docket_id'] or ''}|{chash}".encode("utf-8")
            ).hexdigest()[:24]
            chunks_by_scope[scope_key] = {
                "chunk_id": f"{spec.corpus}:{id_digest}",
                "chunk_hash": chash,
                "corpus": spec.corpus,
                "parent_id": meta["parent_id"],
                "chunk_index": chunk_idx,
                "agency_code": meta["agency_code"],
                "docket_id": meta["docket_id"],
                "posted_date": meta["posted_date"],
                "title": meta["title"] or None,
                "chunk_text": piece,
                "snippet": piece[:SNIPPET_MAX_CHARS],
                "submission_count": meta["submission_count"],
            }

    return list(chunks_by_scope.values())


def _l2_normalize(vec: Sequence[float]) -> list[float]:
    floats = [float(x) for x in vec]
    norm = math.sqrt(sum(x * x for x in floats))
    if norm <= 0.0:
        return floats
    return [x / norm for x in floats]


def cosine_similarity(a: Sequence[float], b: Sequence[float]) -> float:
    if len(a) != len(b) or not a:
        raise ValueError("Vectors must be non-empty and equal length")
    dot = sum(float(x) * float(y) for x, y in zip(a, b))
    na = math.sqrt(sum(float(x) * float(x) for x in a))
    nb = math.sqrt(sum(float(y) * float(y) for y in b))
    if na == 0.0 or nb == 0.0:
        return 0.0
    return dot / (na * nb)


def _resolve_torch_dtype(device: str, dtype: str) -> Any:
    """Resolve requested precision string (``auto|fp32|fp16|bf16``) to a ``torch.dtype``."""
    import torch  # ty: ignore[unresolved-import]

    norm = dtype.strip().lower()
    if norm == "auto":
        if device.startswith("cuda") and torch.cuda.is_available():
            return torch.bfloat16 if torch.cuda.is_bf16_supported() else torch.float16
        return torch.float32
    mapping = {
        "fp32": torch.float32,
        "float32": torch.float32,
        "fp16": torch.float16,
        "float16": torch.float16,
        "bf16": torch.bfloat16,
        "bfloat16": torch.bfloat16,
    }
    if norm not in mapping:
        raise ValueError(f"Unsupported dtype {dtype!r}; expected auto, fp32, fp16, or bf16")
    return mapping[norm]


def load_local_encoder(
    model_name: str,
    device: str,
    *,
    dtype: str = "auto",
) -> tuple[Callable[[list[str]], list[list[float]]], int]:
    try:
        from sentence_transformers import SentenceTransformer  # ty: ignore[unresolved-import]
    except ImportError as exc:
        raise RuntimeError(
            "Local GPU/CPU embedding requires `pip install 'spicy-regs[embed]'` (sentence-transformers + torch)"
        ) from exc
    torch_dtype = _resolve_torch_dtype(device, dtype)
    model_kwargs: dict[str, Any] = {}
    if str(torch_dtype) != "torch.float32":
        model_kwargs["torch_dtype"] = torch_dtype
    model = SentenceTransformer(model_name, device=device, model_kwargs=model_kwargs or None)
    dim_fn = getattr(model, "get_embedding_dimension", model.get_sentence_embedding_dimension)
    dims = int(dim_fn() or EMBEDDING_DIMS)

    def encode_batch(texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        arr = model.encode(
            texts,
            batch_size=len(texts),
            show_progress_bar=False,
            convert_to_numpy=True,
            normalize_embeddings=True,
        )
        return [row.tolist() for row in arr]

    return encode_batch, dims


_load_local_encoder = load_local_encoder


def _make_workers_ai_encoder(
    *,
    account_id: str | None = None,
    api_token: str | None = None,
    max_neurons: int | None = None,
) -> tuple[Callable[[list[str]], list[list[float]]], int]:
    acct = (account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")).strip()
    tok = (
        api_token
        or os.environ.get("CLOUDFLARE_AI_TOKEN", "")
        or os.environ.get("CLOUDFLARE_CONTAINERS_API_TOKEN", "")
        or os.environ.get("CLOUDFLARE_API_TOKEN", "")
    ).strip()
    if not (acct and tok):
        raise RuntimeError("Workers AI backend requires CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_AI_TOKEN")
    if not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", acct):
        raise RuntimeError("CLOUDFLARE_ACCOUNT_ID contains invalid characters")

    url = f"https://api.cloudflare.com/client/v4/accounts/{acct}/ai/run/{EMBEDDING_MODEL_CF}"
    parsed = urlparse(url)
    if parsed.scheme != "https" or (parsed.hostname or "").lower() != "api.cloudflare.com":
        raise RuntimeError("Refusing untrusted Workers AI endpoint")

    neurons_spent = {"total": 0}
    client = httpx.Client(timeout=60.0)

    def encode_batch(texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        est_tokens = sum(max(1, math.ceil(len(t) / 4)) for t in texts)
        est_neurons = max(1, math.ceil(est_tokens * NEURONS_PER_MILLION_TOKENS / 1_000_000))
        if max_neurons is not None and neurons_spent["total"] + est_neurons > max_neurons:
            raise RuntimeError(
                f"Stopping Workers AI batch: projected {neurons_spent['total'] + est_neurons} neurons "
                f"exceeds --max-neurons cap ({max_neurons})"
            )
        last_exc: Exception | None = None
        payload: Any = None
        for attempt in range(5):
            try:
                resp = client.post(
                    url,
                    json={"text": texts, "pooling": "cls"},
                    headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
                )
                if resp.status_code in (429, 500, 502, 503, 504) and attempt < 4:
                    retry_after = resp.headers.get("retry-after")
                    wait = (
                        float(retry_after) if retry_after and retry_after.replace(".", "", 1).isdigit() else 2**attempt
                    )
                    time.sleep(min(wait, 30.0))
                    continue
                resp.raise_for_status()
                payload = resp.json()
                break
            except (httpx.TransportError, httpx.TimeoutException) as exc:
                last_exc = exc
                if attempt < 4:
                    time.sleep(float(2**attempt))
                    continue
                raise
        if payload is None:
            raise RuntimeError(f"Workers AI request failed after retries: {last_exc}")

        result_obj = payload.get("result") if isinstance(payload, dict) else None
        container = result_obj if isinstance(result_obj, dict) else (payload if isinstance(payload, dict) else {})
        data = container.get("data")
        if not isinstance(data, list) or len(data) != len(texts):
            raise RuntimeError(
                f"Workers AI returned {len(data) if isinstance(data, list) else 'invalid'} vectors for {len(texts)} texts"
            )
        neurons_spent["total"] += est_neurons
        return [_l2_normalize(vec) for vec in data]

    return encode_batch, EMBEDDING_DIMS


def verify_encoder_parity(
    sample_texts: Sequence[str],
    local_encode: Callable[[list[str]], list[list[float]]],
    remote_encode: Callable[[list[str]], list[list[float]]],
    *,
    min_cosine: float = 0.999,
) -> dict[str, Any]:
    """Verify local HF weights match Cloudflare Workers AI embeddings before bulk backfill."""
    texts = list(sample_texts)
    local_vecs = local_encode(texts)
    remote_vecs = remote_encode(texts)
    sims = [cosine_similarity(a, b) for a, b in zip(local_vecs, remote_vecs)]
    min_sim = min(sims)
    return {
        "samples": len(texts),
        "min_cosine": min_sim,
        "mean_cosine": sum(sims) / len(sims),
        "passed": min_sim >= min_cosine,
        "threshold": min_cosine,
        "per_sample": sims,
    }


def _chunks_arrow_schema(dims: int) -> pa.Schema:
    return pa.schema(
        [
            ("chunk_id", pa.string()),
            ("chunk_hash", pa.string()),
            ("corpus", pa.string()),
            ("parent_id", pa.string()),
            ("chunk_index", pa.int32()),
            ("agency_code", pa.string()),
            ("docket_id", pa.string()),
            ("posted_date", pa.string()),
            ("title", pa.string()),
            ("chunk_text", pa.string()),
            ("snippet", pa.string()),
            ("submission_count", pa.int64()),
            ("embedding", pa.list_(pa.float32(), dims)),
        ]
    )


def _pack_f32(vec: Sequence[float]) -> bytes:
    return array("f", vec).tobytes()


def _unpack_f32(raw: bytes) -> list[float]:
    arr = array("f")
    arr.frombytes(raw)
    return arr.tolist()


def _spec_columns(spec: CorpusEmbedSpec, available: set[str]) -> list[str]:
    wanted = [spec.id_col, *spec.body_cols]
    for opt in (spec.title_col, spec.agency_col, spec.docket_col, spec.date_col, spec.count_col):
        if opt:
            wanted.append(opt)
    # Preserve order while deduplicating and filtering to columns present in the file
    seen: set[str] = set()
    result: list[str] = []
    for col in wanted:
        if col in available and col not in seen:
            seen.add(col)
            result.append(col)
    return result


def _iter_source_rows(
    input_path: Path, spec: CorpusEmbedSpec, sample: int | None
) -> tuple[int, Iterable[dict[str, Any]]]:
    """Stream source rows with column projection to avoid materializing 27M Python dicts."""
    pf = pq.ParquetFile(input_path)
    cols = _spec_columns(spec, set(pf.schema_arrow.names))
    total_rows = pf.metadata.num_rows
    del pf
    if sample is not None and sample < total_rows:
        df = pl.read_parquet(input_path, columns=cols).sample(n=sample, seed=42)
        return len(df), df.iter_rows(named=True)

    def _gen() -> Iterable[dict[str, Any]]:
        reader = pq.ParquetFile(input_path)
        try:
            for batch in reader.iter_batches(batch_size=50_000, columns=cols):
                names = batch.schema.names
                col_lists = [batch.column(i).to_pylist() for i in range(batch.num_columns)]
                for idx in range(batch.num_rows):
                    yield {names[c]: col_lists[c][idx] for c in range(len(names))}
        finally:
            del reader

    return total_rows, _gen()


def _load_prior_vectors(prior_path: Path | None, dims: int) -> dict[str, bytes]:
    """Load prior ``chunk_hash -> packed float32 bytes`` streaming by batch (~1.5 KiB/vec)."""
    prior: dict[str, bytes] = {}
    if prior_path is None or not prior_path.exists():
        return prior
    pf = pq.ParquetFile(prior_path)
    names = set(pf.schema_arrow.names)
    if "chunk_hash" not in names or "embedding" not in names:
        return prior
    for batch in pf.iter_batches(batch_size=50_000, columns=["chunk_hash", "embedding"]):
        hashes = batch.column(0).to_pylist()
        vecs = batch.column(1).to_pylist()
        for chash, vec in zip(hashes, vecs):
            if chash and vec is not None and len(vec) == dims:
                prior[chash] = _pack_f32(vec)
    return prior


def write_chunks_parquet(
    chunks: Sequence[dict[str, Any]],
    output_path: Path,
    *,
    dims: int = EMBEDDING_DIMS,
    row_group_size: int = 50_000,
) -> Path:
    """Write embedded chunks as Zstd Parquet in streaming row groups (``float32[dims]``)."""
    schema = _chunks_arrow_schema(dims)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(output_path.suffix + ".tmp")
    with pq.ParquetWriter(tmp_path, schema, compression="zstd") as writer:
        for start in range(0, len(chunks), row_group_size):
            slice_rows = chunks[start : start + row_group_size]
            columns: dict[str, list[Any]] = {field.name: [] for field in schema}
            for row in slice_rows:
                for field in schema:
                    columns[field.name].append(row.get(field.name))
            arrays = [pa.array(columns[field.name], type=field.type) for field in schema]
            writer.write_table(pa.table(arrays, schema=schema))
    tmp_path.replace(output_path)
    return output_path


def embed_parquet(
    input_path: Path,
    output_path: Path,
    data_type: str,
    encode_batch: Callable[[list[str]], list[list[float]]],
    *,
    dims: int = EMBEDDING_DIMS,
    batch_size: int = 256,
    sample: int | None = None,
    prior_path: Path | None = None,
    max_chars: int = DEFAULT_CHUNK_MAX_CHARS,
    overlap_chars: int = DEFAULT_CHUNK_OVERLAP_CHARS,
    default_agency: str | None = None,
) -> dict[str, int]:
    """Stream source Parquet, deduplicate & chunk bodies, reuse vectors globally by ``chunk_hash``, write Parquet."""
    spec = CORPUS_SPECS[data_type]
    source_rows, row_iter = _iter_source_rows(input_path, spec, sample)
    chunks = build_deduped_chunks(
        row_iter,
        data_type,
        max_chars=max_chars,
        overlap_chars=overlap_chars,
        default_agency=default_agency,
    )
    del row_iter

    # Global vector cache by chunk_hash (packed float32 bytes): reuses both prior
    # runs AND identical chunks shared across different dockets/agencies so each
    # unique text is encoded at most once.
    vec_by_hash = _load_prior_vectors(prior_path, dims)

    unique_to_encode: dict[str, str] = {}
    reused = 0
    for chunk in chunks:
        chash = chunk["chunk_hash"]
        if chash in vec_by_hash:
            reused += 1
        elif chash not in unique_to_encode:
            unique_to_encode[chash] = chunk["chunk_text"]

    encode_items = list(unique_to_encode.items())
    # Sort descending by text length so each GPU batch groups similar-length
    # chunks (avoiding quadratic padding waste) and hits peak VRAM on batch 0
    # without altering output Parquet row order.
    encode_items.sort(key=lambda item: len(item[1]), reverse=True)
    for i in tqdm(range(0, len(encode_items), batch_size), desc=f"Embedding {data_type}"):
        batch = encode_items[i : i + batch_size]
        vecs = encode_batch([text for _, text in batch])
        if len(vecs) != len(batch):
            raise RuntimeError(f"Encoder returned {len(vecs)} vectors for batch of {len(batch)} chunks")
        for (chash, _), vec in zip(batch, vecs):
            if len(vec) != dims:
                raise RuntimeError(f"Encoder returned {len(vec)}d vector, expected {dims}d")
            vec_by_hash[chash] = _pack_f32(vec)

    schema = _chunks_arrow_schema(dims)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(output_path.suffix + ".tmp")
    row_group_size = 50_000
    with pq.ParquetWriter(tmp_path, schema, compression="zstd") as writer:
        for start in range(0, len(chunks), row_group_size):
            slice_rows = chunks[start : start + row_group_size]
            columns: dict[str, list[Any]] = {field.name: [] for field in schema}
            for row in slice_rows:
                for field in schema:
                    if field.name == "embedding":
                        columns["embedding"].append(_unpack_f32(vec_by_hash[row["chunk_hash"]]))
                    else:
                        columns[field.name].append(row.get(field.name))
            arrays = [pa.array(columns[field.name], type=field.type) for field in schema]
            writer.write_table(pa.table(arrays, schema=schema))
    tmp_path.replace(output_path)

    return {
        "source_rows": source_rows,
        "total_chunks": len(chunks),
        "reused_chunks": reused,
        "newly_embedded": len(encode_items),
    }


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    preset_help = "Model presets:\n" + "".join(
        f"    {k:8} - {v['desc']} ({v['dims']}d)\n" for k, v in MODEL_PRESETS.items()
    )

    parser = argparse.ArgumentParser(
        description="Generate multi-chunk deduplicated embeddings for Spicy Regs Parquet corpora",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=preset_help,
    )
    parser.add_argument("--data-type", choices=sorted(CORPUS_SPECS), help="Corpus to embed")
    parser.add_argument("--backend", choices=["local", "workers-ai"], default="local")
    parser.add_argument("--preset", choices=list(MODEL_PRESETS), default=DEFAULT_PRESET)
    parser.add_argument("--model", default=None, help="Custom HuggingFace model (local backend only)")
    parser.add_argument("--input-dir", type=Path, default=Path("output"))
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--prior", type=Path, default=None, help="Prior embeddings Parquet for incremental reuse")
    parser.add_argument("--device", default="cuda", help="Torch device for local backend (cuda, cpu, mps)")
    parser.add_argument(
        "--dtype",
        choices=["auto", "fp32", "fp16", "bf16"],
        default="auto",
        help="Model precision for local backend (auto picks bf16/fp16 on CUDA, fp32 on CPU/MPS)",
    )
    parser.add_argument("--batch-size", type=int, default=256)
    parser.add_argument("--max-chars", type=int, default=DEFAULT_CHUNK_MAX_CHARS)
    parser.add_argument("--overlap-chars", type=int, default=DEFAULT_CHUNK_OVERLAP_CHARS)
    parser.add_argument("--max-neurons", type=int, default=9000, help="Neuron safety cap for workers-ai backend")
    parser.add_argument("--sample", type=int, default=None)
    parser.add_argument(
        "--verify-parity",
        action="store_true",
        help="Check cosine similarity (>= 0.999) between local bge-small-en-v1.5 and Cloudflare Workers AI",
    )
    args = parser.parse_args(argv)

    if args.verify_parity:
        samples = [
            "Proposed rule limiting PFAS forever chemicals in municipal drinking water systems.",
            "Comment opposing higher capital adequacy ratios for community banks under FDIC oversight.",
            "Public submission regarding Medicare Part D prescription drug negotiation timelines.",
            "SEC rulemaking on climate-related financial disclosures for public registrants.",
            "Copyright Royalty Board determination of webcasting statutory license rates.",
        ]
        local_enc, _ = _load_local_encoder(EMBEDDING_MODEL_HF, args.device, dtype=args.dtype)
        cf_enc, _ = _make_workers_ai_encoder(max_neurons=100)
        report = verify_encoder_parity(samples, local_enc, cf_enc)
        print(
            f"Parity check: min_cosine={report['min_cosine']:.6f}, "
            f"mean_cosine={report['mean_cosine']:.6f}, passed={report['passed']}"
        )
        return 0 if report["passed"] else 1

    if not args.data_type:
        parser.error("--data-type is required unless --verify-parity is set")

    input_path = args.input_dir / f"{args.data_type}.parquet"
    if not input_path.exists():
        print(f"Error: Input file not found: {input_path}", file=sys.stderr)
        return 1

    output_dir = args.output_dir or args.input_dir
    output_path = output_dir / f"{args.data_type}_chunks_embeddings.parquet"
    prior_path = args.prior if args.prior is not None else (output_path if output_path.exists() else None)

    if args.backend == "workers-ai":
        encode_fn, dims = _make_workers_ai_encoder(max_neurons=args.max_neurons)
        batch_size = min(args.batch_size, WORKERS_AI_BATCH_SIZE)
    else:
        model_name = args.model or MODEL_PRESETS[args.preset]["name"]
        encode_fn, dims = _load_local_encoder(model_name, args.device, dtype=args.dtype)
        batch_size = args.batch_size

    stats = embed_parquet(
        input_path=input_path,
        output_path=output_path,
        data_type=args.data_type,
        encode_batch=encode_fn,
        dims=dims,
        batch_size=batch_size,
        sample=args.sample,
        prior_path=prior_path,
        max_chars=args.max_chars,
        overlap_chars=args.overlap_chars,
    )
    print(
        f"Done ({args.data_type}): {stats['source_rows']:,} rows -> {stats['total_chunks']:,} chunks "
        f"(reused={stats['reused_chunks']:,}, newly_embedded={stats['newly_embedded']:,}) -> {output_path}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
