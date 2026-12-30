#!/usr/bin/env python3
"""Resumable per-corpus & per-agency GPU embedding backfill runner for R2 -> SereneDB.

Streams published Parquet corpora directly from R2 (the 10 flat corpora plus all
~182 ``comments/agency/agency_code=*/part-0.parquet`` shards), embeds unique
deduplicated ~512-token chunks once on a local GPU (e.g. NVIDIA RTX 5070 in
``bf16``/``fp16``), and uploads Zstd float32 Parquet shards straight to:

    s3://${R2_BUCKET_NAME}/embeddings/chunks/<corpus>/part-0.parquet
    s3://${R2_BUCKET_NAME}/embeddings/chunks/comments/agency_code=<AGENCY>.parquet

Design goals:
- **Resumable:** checks existing R2 keys under ``embeddings/chunks/`` at startup
  and skips any non-empty shard already uploaded (pass ``--force`` to re-embed).
- **Low RAM & disk:** processes one agency shard at a time (largest shard is EPA
  at ~365 MiB) and deletes local temp files after each verified upload so peak
  RAM stays <2 GiB and local disk stays <3 GiB.
- **Fast on modern GPUs:** loads ``BAAI/bge-small-en-v1.5`` once in ``bf16``
  (or ``fp16``) via ``--dtype auto`` with configurable ``--batch-size`` (default
  512) and full-batch ``model.encode()`` dispatch.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from loguru import logger

from spicy_regs.serenedb import EMBEDDING_MODEL_HF
from spicy_regs.sources import r2
from spicy_regs.vectordb.embed import (
    CORPUS_SPECS,
    DEFAULT_CHUNK_MAX_CHARS,
    DEFAULT_CHUNK_OVERLAP_CHARS,
    DEFAULT_PRESET,
    MODEL_PRESETS,
    _make_workers_ai_encoder,
    embed_parquet,
    load_local_encoder,
    verify_encoder_parity,
)

FLAT_CORPORA: tuple[str, ...] = tuple(name for name in CORPUS_SPECS if name != "comments")
DEFAULT_EMBEDDINGS_PREFIX = "embeddings/chunks"
_COMMENTS_SHARD_RE = re.compile(r"\Acomments/agency/agency_code=([A-Za-z0-9_.\-]{1,64})/part-0\.parquet\Z")


@dataclass(frozen=True)
class BackfillJob:
    """One atomic download -> dedup/chunk/embed -> upload unit."""

    corpus: str
    label: str
    source_key: str
    dest_key: str
    source_bytes: int
    agency: str | None = None


def discover_jobs(
    s3_client: Any,
    *,
    bucket: str,
    corpora: list[str],
    dest_prefix: str = DEFAULT_EMBEDDINGS_PREFIX,
    agencies: set[str] | None = None,
    order: str = "smallest-first",
) -> list[BackfillJob]:
    """Discover flat corpus files and ``comments`` agency shards from R2."""
    clean_prefix = dest_prefix.strip("/")
    flat_jobs: list[BackfillJob] = []
    comment_jobs: list[BackfillJob] = []

    for corpus in corpora:
        if corpus == "comments":
            paginator = s3_client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket, Prefix="comments/agency/"):
                for obj in page.get("Contents", []):
                    key = obj.get("Key", "")
                    match = _COMMENTS_SHARD_RE.fullmatch(key)
                    if not match:
                        continue
                    agency = match.group(1)
                    if agencies is not None and agency.upper() not in agencies:
                        continue
                    comment_jobs.append(
                        BackfillJob(
                            corpus="comments",
                            label=f"comments/{agency}",
                            source_key=key,
                            dest_key=f"{clean_prefix}/comments/agency_code={agency}.parquet",
                            source_bytes=int(obj.get("Size", 0)),
                            agency=agency,
                        )
                    )
        else:
            source_key = f"{corpus}.parquet"
            meta = s3_client.head_object(Bucket=bucket, Key=source_key)
            flat_jobs.append(
                BackfillJob(
                    corpus=corpus,
                    label=corpus,
                    source_key=source_key,
                    dest_key=f"{clean_prefix}/{CORPUS_SPECS[corpus].corpus}/part-0.parquet",
                    source_bytes=int(meta.get("ContentLength", 0)),
                )
            )

    reverse = order == "largest-first"
    flat_jobs.sort(key=lambda j: (j.source_bytes, j.label), reverse=reverse)
    comment_jobs.sort(key=lambda j: (j.source_bytes, j.label), reverse=reverse)
    # Run flat corpora first (~0.30 GiB total) so all 10 non-comment corpora land
    # in minutes before streaming through the 182 comments agency shards.
    return flat_jobs + comment_jobs


def list_existing_dest_keys(s3_client: Any, *, bucket: str, dest_prefix: str) -> dict[str, int]:
    """Return ``{key: size_bytes}`` for already-uploaded shards under ``dest_prefix``."""
    prefix = f"{dest_prefix.strip('/')}/"
    existing: dict[str, int] = {}
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj.get("Key", "")
            size = int(obj.get("Size", 0))
            if key.endswith(".parquet") and size > 0:
                existing[key] = size
    return existing


def _run_parity_gate(encode_fn: Any) -> None:
    samples = [
        "Proposed rule limiting PFAS forever chemicals in municipal drinking water systems.",
        "Comment opposing higher capital adequacy ratios for community banks under FDIC oversight.",
        "Public submission regarding Medicare Part D prescription drug negotiation timelines.",
        "SEC rulemaking on climate-related financial disclosures for public registrants.",
        "Copyright Royalty Board determination of webcasting statutory license rates.",
    ]
    cf_enc, _ = _make_workers_ai_encoder(max_neurons=100)
    report = verify_encoder_parity(samples, encode_fn, cf_enc)
    logger.info(
        "Parity check vs Workers AI: min_cosine={:.6f}, mean_cosine={:.6f}, passed={}",
        report["min_cosine"],
        report["mean_cosine"],
        report["passed"],
    )
    if not report["passed"]:
        raise RuntimeError(
            f"Encoder parity failed (min_cosine={report['min_cosine']:.6f} < {report['threshold']}); "
            "retry with --dtype fp32 or check model weights."
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Resumable per-corpus & per-agency R2 -> GPU -> R2 embedding backfill runner."
    )
    parser.add_argument(
        "--corpora",
        nargs="+",
        choices=sorted(CORPUS_SPECS),
        default=None,
        help="Subset of corpora to embed (default: all 11 corpora; flat corpora first, then comments)",
    )
    parser.add_argument(
        "--skip-comments",
        action="store_true",
        help="Embed only the 10 non-comment flat corpora (~0.30 GiB)",
    )
    parser.add_argument(
        "--agencies",
        nargs="+",
        default=None,
        help="Optional list of comment agency codes (e.g. EPA HHS) when embedding comments",
    )
    parser.add_argument(
        "--bucket",
        default=None,
        help="R2 bucket holding source tables and embeddings/chunks/ (default: R2_BUCKET_NAME or spicy-regs)",
    )
    parser.add_argument(
        "--dest-prefix",
        default=DEFAULT_EMBEDDINGS_PREFIX,
        help=f"Destination key prefix on R2 (default: {DEFAULT_EMBEDDINGS_PREFIX})",
    )
    parser.add_argument("--preset", choices=list(MODEL_PRESETS), default=DEFAULT_PRESET)
    parser.add_argument("--device", default="cuda", help="Torch device (cuda, mps, cpu)")
    parser.add_argument(
        "--dtype",
        choices=["auto", "fp32", "fp16", "bf16"],
        default="auto",
        help="Precision (auto uses bf16/fp16 on CUDA, fp32 on CPU/MPS)",
    )
    parser.add_argument("--batch-size", type=int, default=512, help="GPU encode batch size (default: 512)")
    parser.add_argument("--max-chars", type=int, default=DEFAULT_CHUNK_MAX_CHARS)
    parser.add_argument("--overlap-chars", type=int, default=DEFAULT_CHUNK_OVERLAP_CHARS)
    parser.add_argument(
        "--order",
        choices=["smallest-first", "largest-first"],
        default="smallest-first",
        help="Shard processing order within flat corpora and within comments (default: smallest-first)",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=None,
        help="Optional scratch directory (default: system temp dir, cleaned after each shard)",
    )
    parser.add_argument("--force", action="store_true", help="Re-embed shards even if destination exists on R2")
    parser.add_argument(
        "--verify-parity",
        action="store_true",
        help="Run a 5-sample cosine parity check (>=0.999) against Workers AI before encoding",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List pending vs already-uploaded shards and exit without downloading or encoding",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    args = build_parser().parse_args(argv)

    bucket = (args.bucket or os.environ.get("R2_BUCKET_NAME", "spicy-regs")).strip()
    if args.corpora is not None:
        corpora = list(dict.fromkeys(args.corpora))
    elif args.skip_comments:
        corpora = list(FLAT_CORPORA)
    else:
        corpora = [*FLAT_CORPORA, "comments"]
    if args.skip_comments and "comments" in corpora:
        corpora = [c for c in corpora if c != "comments"]

    agency_filter = {a.strip().upper() for a in args.agencies if a.strip()} if args.agencies else None
    s3_client = r2.get_r2_client()

    jobs = discover_jobs(
        s3_client,
        bucket=bucket,
        corpora=corpora,
        dest_prefix=args.dest_prefix,
        agencies=agency_filter,
        order=args.order,
    )
    existing = {} if args.force else list_existing_dest_keys(s3_client, bucket=bucket, dest_prefix=args.dest_prefix)
    pending = [j for j in jobs if j.dest_key not in existing]
    skipped = len(jobs) - len(pending)

    total_pending_mib = sum(j.source_bytes for j in pending) / (1024**2)
    logger.info(
        "Discovered {} shard(s) across {} corpus(es): {} pending ({:.1f} MiB source), {} already on R2",
        len(jobs),
        len(corpora),
        len(pending),
        total_pending_mib,
        skipped,
    )
    if args.dry_run:
        for job in pending[:30]:
            logger.info(
                "  PENDING {:28s} ({:6.1f} MiB) -> s3://{}/{}",
                job.label,
                job.source_bytes / (1024**2),
                bucket,
                job.dest_key,
            )
        if len(pending) > 30:
            logger.info("  ... (+{} more pending shards)", len(pending) - 30)
        return 0

    if not pending:
        logger.info(
            "All {} requested shard(s) are already uploaded under s3://{}/{}/",
            len(jobs),
            bucket,
            args.dest_prefix.strip("/"),
        )
        return 0

    model_name = MODEL_PRESETS[args.preset]["name"]
    logger.info(
        "Loading {} on device={} dtype={} batch_size={}...", model_name, args.device, args.dtype, args.batch_size
    )
    encode_fn, dims = load_local_encoder(model_name, args.device, dtype=args.dtype)
    if args.verify_parity:
        if model_name != EMBEDDING_MODEL_HF:
            raise RuntimeError(f"--verify-parity only applies to {EMBEDDING_MODEL_HF}, not {model_name}")
        _run_parity_gate(encode_fn)

    started_all = time.monotonic()
    total_rows = 0
    total_chunks = 0
    total_embedded = 0
    total_uploaded_bytes = 0

    if args.work_dir is not None:
        args.work_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix="spicy-regs-embed-",
        dir=str(args.work_dir) if args.work_dir else None,
        ignore_cleanup_errors=True,
    ) as tmp_root:
        tmp_path = Path(tmp_root)
        for idx, job in enumerate(pending, start=1):
            t0 = time.monotonic()
            safe_name = job.label.replace("/", "_")
            src_local = tmp_path / f"{safe_name}.src.parquet"
            out_local = tmp_path / f"{safe_name}.emb.parquet"
            try:
                logger.info(
                    "[{}/{}] Downloading s3://{}/{} ({:.1f} MiB)...",
                    idx,
                    len(pending),
                    bucket,
                    job.source_key,
                    job.source_bytes / (1024**2),
                )
                s3_client.download_file(bucket, job.source_key, str(src_local))

                stats = embed_parquet(
                    input_path=src_local,
                    output_path=out_local,
                    data_type=job.corpus,
                    encode_batch=encode_fn,
                    dims=dims,
                    batch_size=args.batch_size,
                    max_chars=args.max_chars,
                    overlap_chars=args.overlap_chars,
                    default_agency=job.agency,
                )
                out_size = out_local.stat().st_size
                if out_size <= 0:
                    raise RuntimeError(f"Generated empty Parquet output for {job.label}")

                s3_client.upload_file(
                    str(out_local),
                    bucket,
                    job.dest_key,
                    ExtraArgs={
                        "ContentType": "application/vnd.apache.parquet",
                        "CacheControl": "public, max-age=3600",
                    },
                )
                head = s3_client.head_object(Bucket=bucket, Key=job.dest_key)
                if int(head.get("ContentLength", -1)) != out_size:
                    raise RuntimeError(
                        f"Upload size mismatch for {job.dest_key}: local={out_size}, remote={head.get('ContentLength')}"
                    )

                total_rows += stats["source_rows"]
                total_chunks += stats["total_chunks"]
                total_embedded += stats["newly_embedded"]
                total_uploaded_bytes += out_size
                dt = time.monotonic() - t0
                rate = stats["newly_embedded"] / max(dt, 0.001)
                logger.info(
                    "[{}/{}] Uploaded {} -> s3://{}/{} ({:.1f} MiB, {:,} rows -> {:,} chunks, {:,} embedded in {:.1f}s, {:.0f} chunks/s)",
                    idx,
                    len(pending),
                    job.label,
                    bucket,
                    job.dest_key,
                    out_size / (1024**2),
                    stats["source_rows"],
                    stats["total_chunks"],
                    stats["newly_embedded"],
                    dt,
                    rate,
                )
            finally:
                for p in (src_local, out_local):
                    try:
                        p.unlink(missing_ok=True)
                    except PermissionError:
                        pass

    elapsed = time.monotonic() - started_all
    glob_uri = f"s3://{bucket}/{args.dest_prefix.strip('/')}/**/*.parquet"
    logger.info(
        "Backfill complete: {} shard(s) uploaded ({:.2f} GiB), {:,} source rows -> {:,} chunks ({:,} embedded) in {:.1f} min",
        len(pending),
        total_uploaded_bytes / (1024**3),
        total_rows,
        total_chunks,
        total_embedded,
        elapsed / 60.0,
    )
    logger.info(
        "Next step: rebuild SereneDB index with embeddings via:\n"
        "  gh workflow run build-serenedb-index.yml --ref main -f embeddings_glob='{}'",
        glob_uri,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
