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
import math
import os
import re
import sys
from collections.abc import Callable, Sequence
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

    corpus: str
    id_col: str
    body_cols: tuple[str, ...]
    title_col: str | None = None
    agency_col: str | None = None
    docket_col: str | None = None
    date_col: str | None = None
    count_col: str | None = None
    include_title_in_body: bool = True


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
        include_title_in_body=False,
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
    "state_comments": CorpusEmbedSpec(
        corpus="state_comments",
        id_col="comment_id",
        body_cols=("comment",),
        title_col="title",
        agency_col="jurisdiction",
        docket_col="forum_id",
        date_col="posted_date",
        include_title_in_body=False,
    ),
    "fcc_filings": CorpusEmbedSpec(
        corpus="fcc_filings",
        id_col="id_submission",
        body_cols=("text_data",),
        agency_col=None,
        docket_col="proceeding_names_json",
        date_col="date_received",
        include_title_in_body=False,
    ),
    "sec_comments": CorpusEmbedSpec(
        corpus="sec_comments",
        id_col="comment_id",
        body_cols=("text_content",),
        title_col="commenter_name",
        docket_col="file_number",
        date_col="date_received",
        count_col="submission_count",
        include_title_in_body=False,
    ),
    "fdic_comments": CorpusEmbedSpec(
        corpus="fdic_comments",
        id_col="comment_id",
        body_cols=("text_content",),
        title_col="commenter_name",
        docket_col="comment_page_id",
        count_col="submission_count",
        include_title_in_body=False,
    ),
    "pcaob_comments": CorpusEmbedSpec(
        corpus="pcaob_comments",
        id_col="comment_id",
        body_cols=("text_content",),
        title_col="organization",
        docket_col="docket_id",
        date_col="comment_date",
        include_title_in_body=False,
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

        next_start = max(start + 1, cut - overlap_chars)
        # Snap overlap start forward to a word boundary so we don't slice mid-word.
        if next_start < n and next_start > 0 and not cleaned[next_start - 1].isspace():
            space_after = cleaned.find(" ", next_start)
            if space_after != -1 and space_after < cut:
                next_start = space_after + 1
        start = next_start

    return chunks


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
    rows: Sequence[dict[str, Any]],
    corpus: str,
    *,
    max_chars: int = DEFAULT_CHUNK_MAX_CHARS,
    overlap_chars: int = DEFAULT_CHUNK_OVERLAP_CHARS,
) -> list[dict[str, Any]]:
    """Deduplicate records by normalized body SHA-256 and emit overlapping chunks.

    Form-letter campaigns collapse to one representative ``parent_id`` carrying
    the summed ``submission_count``, then split into overlapping chunks for long
    bodies/PDFs. Identical chunks across parents are further deduplicated by
    ``chunk_hash`` while preserving highest ``submission_count``.
    """
    spec = CORPUS_SPECS[corpus]
    unique_bodies: dict[str, dict[str, Any]] = {}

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

        existing = unique_bodies.get(bhash)
        if existing is not None:
            existing["submission_count"] += count
            continue

        agency_val = row.get(spec.agency_col) if spec.agency_col else None
        if agency_val is None and corpus in (
            "sec_comments",
            "fdic_comments",
            "pcaob_comments",
            "fcc_filings",
            "crb_filings",
        ):
            agency_val = corpus.split("_", 1)[0].upper()
        elif agency_val is None and corpus == "fec_rulemaking_documents":
            agency_val = "FEC"

        unique_bodies[bhash] = {
            "parent_id": str(parent_id),
            "agency_code": str(agency_val) if agency_val is not None else None,
            "docket_id": str(row[spec.docket_col])
            if spec.docket_col and row.get(spec.docket_col) is not None
            else None,
            "posted_date": str(row[spec.date_col]) if spec.date_col and row.get(spec.date_col) is not None else None,
            "title": normalize_body_text(row.get(spec.title_col))[:300] if spec.title_col else None,
            "body": body,
            "submission_count": count,
        }

    chunks_by_hash: dict[str, dict[str, Any]] = {}
    for meta in unique_bodies.values():
        pieces = chunk_text(meta["body"], max_chars=max_chars, overlap_chars=overlap_chars)
        for chunk_idx, piece in enumerate(pieces):
            chash = body_sha256(piece)
            prev = chunks_by_hash.get(chash)
            if prev is not None:
                prev["submission_count"] += meta["submission_count"]
                continue
            chunks_by_hash[chash] = {
                "chunk_id": f"{corpus}:{chash[:24]}",
                "chunk_hash": chash,
                "corpus": corpus,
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

    return list(chunks_by_hash.values())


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


def _load_local_encoder(model_name: str, device: str) -> tuple[Callable[[list[str]], list[list[float]]], int]:
    try:
        from sentence_transformers import SentenceTransformer  # ty: ignore[unresolved-import]
    except ImportError as exc:
        raise RuntimeError(
            "Local GPU/CPU embedding requires `pip install 'spicy-regs[embed]'` (sentence-transformers + torch)"
        ) from exc
    model = SentenceTransformer(model_name, device=device)
    dims = int(model.get_sentence_embedding_dimension() or EMBEDDING_DIMS)

    def encode_batch(texts: list[str]) -> list[list[float]]:
        arr = model.encode(
            texts,
            show_progress_bar=False,
            convert_to_numpy=True,
            normalize_embeddings=True,
        )
        return [row.tolist() for row in arr]

    return encode_batch, dims


def _make_workers_ai_encoder(
    *,
    account_id: str | None = None,
    api_token: str | None = None,
    max_neurons: int | None = None,
) -> tuple[Callable[[list[str]], list[list[float]]], int]:
    acct = (account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")).strip()
    tok = (api_token or os.environ.get("CLOUDFLARE_AI_TOKEN", "") or os.environ.get("CLOUDFLARE_API_TOKEN", "")).strip()
    if not (acct and tok):
        raise RuntimeError("Workers AI backend requires CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_AI_TOKEN")
    if not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", acct):
        raise RuntimeError("CLOUDFLARE_ACCOUNT_ID contains invalid characters")

    url = f"https://api.cloudflare.com/client/v4/accounts/{acct}/ai/run/{EMBEDDING_MODEL_CF}"
    parsed = urlparse(url)
    if parsed.scheme != "https" or (parsed.hostname or "").lower() != "api.cloudflare.com":
        raise RuntimeError("Refusing untrusted Workers AI endpoint")

    neurons_spent = {"total": 0}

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
        with httpx.Client(timeout=60.0) as client:
            resp = client.post(
                url,
                json={"text": texts},
                headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
            )
            resp.raise_for_status()
            payload = resp.json()
        data = payload.get("result", payload).get("data")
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


def write_chunks_parquet(chunks: Sequence[dict[str, Any]], output_path: Path, *, dims: int = EMBEDDING_DIMS) -> Path:
    """Write embedded chunks as Zstd Parquet with fixed-size ``float32[dims]`` embeddings."""
    schema = _chunks_arrow_schema(dims)
    columns: dict[str, list[Any]] = {field.name: [] for field in schema}
    for row in chunks:
        for field in schema:
            columns[field.name].append(row.get(field.name))

    arrays = [pa.array(columns[field.name], type=field.type) for field in schema]
    table = pa.table(arrays, schema=schema)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(output_path.suffix + ".tmp")
    pq.write_table(table, tmp_path, compression="zstd", row_group_size=50_000)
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
) -> dict[str, int]:
    """Read source Parquet, deduplicate & chunk bodies, incrementally embed new chunks, write Parquet."""
    df = pl.read_parquet(input_path)
    if sample and sample < len(df):
        df = df.sample(n=sample, seed=42)

    chunks = build_deduped_chunks(df.to_dicts(), data_type, max_chars=max_chars, overlap_chars=overlap_chars)

    prior_by_hash: dict[str, dict[str, Any]] = {}
    if prior_path is not None and prior_path.exists():
        prior_table = pq.read_table(prior_path)
        for prior_row in prior_table.to_pylist():
            chash = prior_row.get("chunk_hash")
            if chash and prior_row.get("embedding") is not None:
                prior_by_hash[chash] = prior_row

    to_encode: list[dict[str, Any]] = []
    reused = 0
    for chunk in chunks:
        prior = prior_by_hash.get(chunk["chunk_hash"])
        if prior is not None and len(prior["embedding"]) == dims:
            chunk["embedding"] = prior["embedding"]
            reused += 1
        else:
            to_encode.append(chunk)

    for i in tqdm(range(0, len(to_encode), batch_size), desc=f"Embedding {data_type}"):
        batch = to_encode[i : i + batch_size]
        vecs = encode_batch([item["chunk_text"] for item in batch])
        for item, vec in zip(batch, vecs):
            item["embedding"] = vec

    write_chunks_parquet(chunks, output_path, dims=dims)
    return {
        "source_rows": len(df),
        "total_chunks": len(chunks),
        "reused_chunks": reused,
        "newly_embedded": len(to_encode),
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
        local_enc, _ = _load_local_encoder(EMBEDDING_MODEL_HF, args.device)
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
        encode_fn, dims = _load_local_encoder(model_name, args.device)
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
