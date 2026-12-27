#!/usr/bin/env python3
"""Ephemeral SereneDB R2-tablespace index builder & private metadata publisher.

Builds all curated views, covering full-text inverted indexes, optional
multi-chunk 384d IVF vector index, and hardened ``spicy_mcp_ro`` role against an
ephemeral SereneDB server writing segments into a dedicated **private** R2 bucket
(``R2_SERENEDB_BUCKET``, default ``spicy-regs-serenedb``) under an immutable
version prefix (``serenedb/vYYYY-MM-DD-HHMMSS/``).

Security invariants:
- Refuses to publish ``meta.tar.zst`` into the public ``R2_BUCKET_NAME`` bucket
  (because SereneDB's local catalog holds persistent secrets) unless explicitly
  overridden with ``--allow-shared-bucket``.
- When ``R2_RO_ACCESS_KEY_ID`` + ``R2_RO_SECRET_ACCESS_KEY`` are set, downgrades
  ``r2_s3_secret`` to read-only credentials BEFORE archiving ``meta.tar.zst`` so
  serving replicas can never mutate R2 index segments.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from dotenv import load_dotenv
from loguru import logger

from spicy_regs.mcp_server import TABLES
from spicy_regs.sources import r2
from spicy_regs.serenedb import (
    DEFAULT_RO_ROLE,
    SEARCH_CORPORA,
    _sql_quote,
    render_bootstrap_sql,
)

DEFAULT_SERENEDB_BUCKET = "spicy-regs-serenedb"


def _endpoint_host(raw_endpoint: str) -> str:
    parsed = urlparse(raw_endpoint)
    return parsed.netloc or raw_endpoint.replace("https://", "").replace("http://", "").rstrip("/")


def _default_version() -> str:
    return datetime.now(timezone.utc).strftime("v%Y-%m-%d-%H%M%S")


def _render_downgrade_secret_sql(
    *,
    ro_access_key_id: str,
    ro_secret_access_key: str,
    r2_endpoint_host: str,
) -> list[str]:
    return [
        "DROP PERSISTENT SECRET IF EXISTS r2_s3_secret",
        (
            "CREATE PERSISTENT SECRET r2_s3_secret ("
            f"TYPE s3, KEY_ID {_sql_quote(ro_access_key_id)}, "
            f"SECRET {_sql_quote(ro_secret_access_key)}, "
            f"ENDPOINT {_sql_quote(r2_endpoint_host)}, "
            "URL_STYLE 'path', USE_SSL true, REGION 'auto')"
        ),
    ]


def _archive_metadata(data_dir: Path, out_archive: Path) -> tuple[Path, str, int]:
    """Create a zstd-compressed tarball of SereneDB's local catalog/WAL metadata."""
    out_archive.parent.mkdir(parents=True, exist_ok=True)
    cmd = ["tar", "--zstd", "-cf", str(out_archive), "-C", str(data_dir), "."]
    subprocess.run(cmd, check=True)
    digest = hashlib.sha256(out_archive.read_bytes()).hexdigest()
    return out_archive, digest, out_archive.stat().st_size


def _publish_metadata(
    archive_path: Path,
    *,
    index_bucket: str,
    version: str,
    tablespace_prefix: str,
    sha256: str,
    size_bytes: int,
    corpora: list[str],
    include_vector_index: bool,
) -> dict[str, object]:
    """Upload immutable ``meta.tar.zst`` and flip ``serenedb/latest.json`` in private R2."""
    client = r2.get_r2_client()
    meta_key = f"{tablespace_prefix}/meta.tar.zst"
    latest_key = "serenedb/latest.json"

    r2._upload_file(
        client,
        index_bucket,
        archive_path,
        meta_key,
        cache_control="private, max-age=31536000, immutable",
        purge=False,
        extra_metadata={"sha256": sha256, "serenedb-version": version},
        check_shrink=False,
    )

    manifest: dict[str, object] = {
        "format": "spicy-regs-serenedb-index/1",
        "version": version,
        "published_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "bucket": index_bucket,
        "tablespace_prefix": tablespace_prefix,
        "meta_key": meta_key,
        "meta_sha256": sha256,
        "meta_bytes": size_bytes,
        "corpora": corpora,
        "include_vector_index": include_vector_index,
    }
    body = (json.dumps(manifest, indent=2) + "\n").encode("utf-8")
    client.put_object(
        Bucket=index_bucket,
        Key=latest_key,
        Body=body,
        ContentType="application/json",
        CacheControl="private, no-cache, must-revalidate",
        Metadata={"serenedb-version": version},
    )
    logger.info("Published s3://{}/{} -> {} ({} bytes)", index_bucket, latest_key, meta_key, size_bytes)
    return manifest


def _execute_statements(admin_dsn: str, statements: list[str]) -> None:
    try:
        psycopg_mod: Any = importlib.import_module("psycopg")
    except ImportError as exc:
        raise RuntimeError("Install serenedb extra first: `uv sync --extra serenedb`") from exc

    with psycopg_mod.connect(admin_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            for idx, stmt in enumerate(statements, start=1):
                started = time.monotonic()
                label = stmt.split("\n", 1)[0][:72]
                logger.info("[{}/{}] {}", idx, len(statements), label)
                cur.execute(stmt)
                logger.info("  done in {:.2f}s", time.monotonic() - started)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Build a versioned Spicy Regs SereneDB R2-tablespace index.")
    parser.add_argument("--admin-dsn", default=os.environ.get("SERENEDB_ADMIN_DSN", ""), help="Superuser SereneDB DSN")
    parser.add_argument("--version", default=None, help="Immutable release version (default: vYYYY-MM-DD-HHMMSS)")
    parser.add_argument(
        "--index-bucket",
        default=None,
        help=f"Private R2 bucket for SereneDB tablespace & meta.tar.zst (default: R2_SERENEDB_BUCKET or {DEFAULT_SERENEDB_BUCKET})",
    )
    parser.add_argument(
        "--allow-shared-bucket",
        action="store_true",
        help="Allow writing SereneDB index metadata into the same bucket as R2_BUCKET_NAME (unsafe if bucket is public)",
    )
    parser.add_argument(
        "--corpora",
        nargs="+",
        choices=sorted(SEARCH_CORPORA),
        default=None,
        help="Subset of FTS corpora to index (default: all 11)",
    )
    parser.add_argument(
        "--embeddings-glob",
        default=None,
        help="Optional s3:// glob for multi-chunk 384d embeddings Parquet (enables idx_vec_chunks)",
    )
    parser.add_argument("--no-tablespace", action="store_true", help="Store index on local disk instead of S3/R2")
    parser.add_argument("--ro-role", default=DEFAULT_RO_ROLE, help="Read-only serving role name")
    parser.add_argument("--ro-password", default=None, help="Password for read-only serving role")
    parser.add_argument("--ro-timeout", default="60s", help="statement_timeout for read-only serving role")
    parser.add_argument("--data-dir", type=Path, default=None, help="Local /var/lib/serenedb path to archive")
    parser.add_argument(
        "--archive-only",
        action="store_true",
        help="Skip SQL build and only archive/publish an already-stopped --data-dir (crash-consistent WAL)",
    )
    parser.add_argument("--output-meta", type=Path, default=Path("output/serenedb_meta.tar.zst"))
    parser.add_argument("--dry-run", action="store_true", help="Print rendered SQL (redacting secrets) and exit")
    parser.add_argument("--skip-upload", action="store_true", help="Do not upload meta.tar.zst / latest.json to R2")
    return parser


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    args = build_parser().parse_args(argv)

    version = args.version or _default_version()
    data_bucket = os.environ.get("R2_BUCKET_NAME", "spicy-regs")
    index_bucket = args.index_bucket or os.environ.get("R2_SERENEDB_BUCKET", DEFAULT_SERENEDB_BUCKET)
    if not args.dry_run and not args.skip_upload and index_bucket == data_bucket and not args.allow_shared_bucket:
        logger.error(
            "Refusing to publish meta.tar.zst into public data bucket {!r}; "
            "set R2_SERENEDB_BUCKET to a private bucket (e.g. {!r}) or pass --allow-shared-bucket.",
            index_bucket,
            DEFAULT_SERENEDB_BUCKET,
        )
        return 2

    tablespace_prefix = None if args.no_tablespace else f"serenedb/{version}"
    corpora = args.corpora if args.corpora is not None else list(SEARCH_CORPORA)
    include_vectors = bool(args.embeddings_glob)

    if args.archive_only:
        if args.data_dir is None:
            logger.error("--archive-only requires --data-dir")
            return 2
        archive, sha256, size_bytes = _archive_metadata(args.data_dir, args.output_meta)
        logger.info("Archived SereneDB metadata: {} ({} bytes, sha256={})", archive, size_bytes, sha256[:12])
        if not args.skip_upload and tablespace_prefix is not None:
            _publish_metadata(
                archive,
                index_bucket=index_bucket,
                version=version,
                tablespace_prefix=tablespace_prefix,
                sha256=sha256,
                size_bytes=size_bytes,
                corpora=corpora,
                include_vector_index=include_vectors,
            )
        return 0

    endpoint = _endpoint_host(os.environ.get("R2_ENDPOINT", "example.r2.cloudflarestorage.com"))
    access_key = os.environ.get("R2_ACCESS_KEY_ID", "<R2_ACCESS_KEY_ID>" if args.dry_run else "")
    secret_key = os.environ.get("R2_SECRET_ACCESS_KEY", "<R2_SECRET_ACCESS_KEY>" if args.dry_run else "")
    ro_access_key = os.environ.get("R2_RO_ACCESS_KEY_ID", "").strip()
    ro_secret_key = os.environ.get("R2_RO_SECRET_ACCESS_KEY", "").strip()
    ro_password = args.ro_password or os.environ.get("SERENEDB_RO_PASSWORD", "")

    statements = render_bootstrap_sql(
        tables=TABLES,
        r2_bucket=data_bucket,
        r2_endpoint_host=endpoint,
        r2_access_key_id="<REDACTED>" if args.dry_run else access_key,
        r2_secret_access_key="<REDACTED>" if args.dry_run else secret_key,
        tablespace_bucket=index_bucket,
        tablespace_prefix=tablespace_prefix,
        basin_uri=os.environ.get("R2_CATALOG_URI") or None,
        basin_warehouse=os.environ.get("R2_CATALOG_WAREHOUSE") or None,
        basin_token="<REDACTED>"
        if (args.dry_run and os.environ.get("R2_CATALOG_TOKEN"))
        else os.environ.get("R2_CATALOG_TOKEN") or None,
        basin_namespace=os.environ.get("R2_CATALOG_NAMESPACE") or "default",
        embeddings_glob=args.embeddings_glob,
        ro_role=args.ro_role,
        ro_password="<REDACTED>" if (args.dry_run and ro_password) else ro_password,
        ro_statement_timeout=args.ro_timeout,
        corpora=corpora,
        include_vector_index=include_vectors,
    )

    if ro_access_key and ro_secret_key:
        statements.extend(
            _render_downgrade_secret_sql(
                ro_access_key_id="<REDACTED_RO>" if args.dry_run else ro_access_key,
                ro_secret_access_key="<REDACTED_RO>" if args.dry_run else ro_secret_key,
                r2_endpoint_host=endpoint,
            )
        )

    if args.dry_run:
        for stmt in statements:
            print(stmt + ";\n")
        return 0

    if not args.admin_dsn:
        logger.error("--admin-dsn or SERENEDB_ADMIN_DSN is required unless --dry-run is set")
        return 2
    if not (access_key and secret_key):
        logger.error("R2_ACCESS_KEY_ID and R2_SECRET_ACCESS_KEY must be set")
        return 2

    _execute_statements(args.admin_dsn, statements)

    if args.data_dir is not None:
        archive, sha256, size_bytes = _archive_metadata(args.data_dir, args.output_meta)
        logger.info("Archived SereneDB metadata: {} ({} bytes, sha256={})", archive, size_bytes, sha256[:12])
        if not args.skip_upload and tablespace_prefix is not None:
            _publish_metadata(
                archive,
                index_bucket=index_bucket,
                version=version,
                tablespace_prefix=tablespace_prefix,
                sha256=sha256,
                size_bytes=size_bytes,
                corpora=corpora,
                include_vector_index=include_vectors,
            )

    return 0


if __name__ == "__main__":
    sys.exit(main())
