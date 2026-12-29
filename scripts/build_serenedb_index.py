#!/usr/bin/env python3
"""Ephemeral SereneDB R2-tablespace index builder & private metadata publisher.

Builds all curated views, covering full-text inverted indexes, optional
multi-chunk 384d IVF vector index, and hardened ``spicy_mcp_ro`` role against an
ephemeral SereneDB server writing segments into a dedicated **private** R2 bucket
(``R2_SERENEDB_BUCKET``, default ``spicy-regs-serenedb``) under an immutable
version prefix (``serenedb/vYYYY-MM-DD-HHMMSS/``).

Security invariants:
- Refuses to publish ``meta.tar.zst`` into the public ``R2_BUCKET_NAME`` bucket
  unless explicitly overridden with ``--allow-shared-bucket``.
- Uses an **in-memory non-persistent** ``CREATE SECRET r2_build_s3`` for RW
  credentials during build, drops it, and persists ONLY ``R2_RO_*`` credentials
  into ``r2_s3_secret`` so RW secret bytes never enter SereneDB's WAL or snapshot.
- Locks the ``postgres`` superuser role (``ALTER ROLE postgres NOLOGIN``) and
  requires a non-empty ``SERENEDB_RO_PASSWORD`` unless ``--allow-empty-ro-password``.
- Runs a mandatory pre-archive binary scan over ``--data-dir`` that aborts if
  raw RW secret bytes appear anywhere on disk.
- Never logs raw credential-bearing DDL statements.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import os
import re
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
from spicy_regs.serenedb import (
    DEFAULT_RO_ROLE,
    SEARCH_CORPORA,
    render_bootstrap_sql,
    render_bootstrap_sql_dry_run,
)
from spicy_regs.sources import r2

DEFAULT_SERENEDB_BUCKET = "spicy-regs-serenedb"
DEFAULT_KEEP_VERSIONS = 7
_SAFE_VERSION_RE = re.compile(r"\Av[A-Za-z0-9._-]{1,64}\Z")


def _endpoint_host(raw_endpoint: str) -> str:
    parsed = urlparse(raw_endpoint)
    return parsed.netloc or raw_endpoint.replace("https://", "").replace("http://", "").rstrip("/")


def _default_version() -> str:
    return datetime.now(timezone.utc).strftime("v%Y-%m-%d-%H%M%S")


def _validate_version(version: str) -> str:
    if not _SAFE_VERSION_RE.fullmatch(version) or ".." in version:
        raise ValueError(f"Unsafe index version {version!r}; must match {_SAFE_VERSION_RE.pattern}")
    return version


def _safe_statement_label(stmt: str) -> str:
    """Return a compile-time constant summary label for DDL logging.

    Returning only constant string literals guarantees zero credential bytes
    (and zero taint) can ever flow from rendered SQL into CI logs.
    """
    if stmt.startswith("CREATE SECRET "):
        return "CREATE SECRET (ephemeral build)"
    if stmt.startswith("DROP SECRET "):
        return "DROP SECRET (ephemeral build)"
    if stmt.startswith("CREATE PERSISTENT SECRET "):
        return "CREATE PERSISTENT SECRET (read-only)"
    if stmt.startswith("DROP PERSISTENT SECRET "):
        return "DROP PERSISTENT SECRET"
    if stmt.startswith("CREATE SERVER "):
        return "CREATE SERVER (r2_basin)"
    if stmt.startswith("CREATE TABLESPACE "):
        return "CREATE TABLESPACE"
    if stmt.startswith("CREATE TEXT SEARCH DICTIONARY "):
        return "CREATE TEXT SEARCH DICTIONARY"
    if stmt.startswith("CREATE OR REPLACE VIEW "):
        return "CREATE OR REPLACE VIEW"
    if stmt.startswith("CREATE INDEX "):
        return "CREATE INDEX"
    if stmt.startswith("ALTER INDEX "):
        if "compaction_interval = 0" in stmt:
            return "ALTER INDEX (disable compaction)"
        return "ALTER INDEX (enable compaction)"
    if stmt.startswith("VACUUM "):
        return "VACUUM (COMPACT_INDEX)"
    if stmt.startswith("CREATE ROLE "):
        return "CREATE ROLE"
    if stmt.startswith("ALTER ROLE "):
        return "ALTER ROLE"
    if stmt.startswith("REVOKE "):
        return "REVOKE"
    if stmt.startswith("GRANT USAGE "):
        return "GRANT USAGE"
    if stmt.startswith("GRANT SELECT "):
        return "GRANT SELECT"
    if stmt == "CHECKPOINT":
        return "CHECKPOINT"
    if stmt.startswith("SET "):
        return "SET session parameter"
    return "DDL statement"


def verify_no_leaked_secrets(data_dir: Path, forbidden_values: list[tuple[str, str]]) -> None:
    """Abort if any forbidden secret byte sequence appears in catalog files under ``data_dir``."""
    needles = [(name, val.encode("utf-8")) for name, val in forbidden_values if val and len(val) >= 6]
    if not needles:
        return
    for path in sorted(data_dir.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(data_dir)
        # Skip ephemeral temp/ spill & R2 block cache files (excluded from meta.tar.zst)
        if rel.parts and rel.parts[0] == "temp":
            continue
        blob = path.read_bytes()
        for name, needle in needles:
            if needle in blob:
                raise RuntimeError(f"Refusing to archive {data_dir}: forbidden secret {name} bytes found in {rel}")


def _archive_metadata(
    data_dir: Path,
    out_archive: Path,
    *,
    forbidden_secrets: list[tuple[str, str]] | None = None,
) -> tuple[Path, str, int]:
    """Verify no RW secrets on disk, then create a zstd-compressed metadata tarball.

    Excludes ``temp/*`` (ephemeral query spill and evicted R2 block cache files,
    which grow to gigabytes during full 30M-row index builds) so ``meta.tar.zst``
    stays ~5-50 KiB for <1s cold container boot.
    """
    if forbidden_secrets:
        verify_no_leaked_secrets(data_dir, forbidden_secrets)
    out_archive.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        "tar",
        "--zstd",
        "--exclude=./temp/*",
        "--exclude=temp/*",
        "-cf",
        str(out_archive),
        "-C",
        str(data_dir),
        ".",
    ]
    subprocess.run(cmd, check=True)
    digest = hashlib.sha256(out_archive.read_bytes()).hexdigest()
    return out_archive, digest, out_archive.stat().st_size


def _prune_old_versions(
    client: Any,
    *,
    index_bucket: str,
    active_version: str,
    keep_versions: int,
) -> list[str]:
    """Delete retired ``serenedb/v*`` prefixes after a verified publish, keeping ``keep_versions``."""
    if keep_versions <= 0:
        return []
    paginator = client.get_paginator("list_objects_v2")
    prefixes: set[str] = set()
    for page in paginator.paginate(Bucket=index_bucket, Prefix="serenedb/v", Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            pfx = cp.get("Prefix", "")
            if pfx:
                prefixes.add(pfx)

    active_prefix = f"serenedb/{active_version}/"
    ordered = sorted(prefixes, reverse=True)
    keep = set(ordered[:keep_versions])
    keep.add(active_prefix)
    to_delete = sorted(p for p in ordered if p not in keep)

    deleted_prefixes: list[str] = []
    for pfx in to_delete:
        keys: list[dict[str, str]] = []
        for page in paginator.paginate(Bucket=index_bucket, Prefix=pfx):
            for obj in page.get("Contents", []):
                keys.append({"Key": obj["Key"]})
                if len(keys) == 1000:
                    client.delete_objects(Bucket=index_bucket, Delete={"Objects": keys})
                    keys = []
        if keys:
            client.delete_objects(Bucket=index_bucket, Delete={"Objects": keys})
        deleted_prefixes.append(pfx)
        logger.info("Pruned retired SereneDB index prefix s3://{}/{}", index_bucket, pfx)
    return deleted_prefixes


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
    keep_versions: int = DEFAULT_KEEP_VERSIONS,
) -> dict[str, object]:
    """Upload immutable ``meta.tar.zst``, flip ``serenedb/latest.json``, and prune old generations."""
    client = r2.get_r2_client()
    meta_key = f"{tablespace_prefix}/meta.tar.zst"
    latest_key = "serenedb/latest.json"

    client.upload_file(
        str(archive_path),
        index_bucket,
        meta_key,
        ExtraArgs={
            "ContentType": "application/zstd",
            "CacheControl": "private, max-age=31536000, immutable",
            "Metadata": {"sha256": sha256, "serenedb-version": version},
        },
    )
    logger.info("Uploaded private metadata archive s3://{}/{} ({} bytes)", index_bucket, meta_key, size_bytes)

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
    _prune_old_versions(
        client,
        index_bucket=index_bucket,
        active_version=version,
        keep_versions=keep_versions,
    )
    return manifest


def _list_tablespace_idx_keys(client: Any, index_bucket: str, tablespace_prefix: str) -> frozenset[str]:
    prefix = f"{tablespace_prefix.strip('/')}/segments/"
    keys: set[str] = set()
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=index_bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj.get("Key", "")
            if key.endswith(".idx"):
                keys.add(key)
    return frozenset(keys)


def _wait_for_compaction_quiescence(
    index_bucket: str,
    tablespace_prefix: str,
    *,
    quiet_seconds: float = 60.0,
    poll_seconds: float = 5.0,
    max_wait_seconds: float = 900.0,
) -> None:
    """Wait until tiered background compaction stops modifying R2 segments before freezing indexes."""
    client = r2.get_r2_client()
    started = time.monotonic()
    last_keys = _list_tablespace_idx_keys(client, index_bucket, tablespace_prefix)
    stable_since = started
    logger.info(
        "Waiting for tiered compaction quiescence ({} .idx segments currently in tablespace)...", len(last_keys)
    )
    while (time.monotonic() - started) < max_wait_seconds:
        time.sleep(poll_seconds)
        current_keys = _list_tablespace_idx_keys(client, index_bucket, tablespace_prefix)
        now = time.monotonic()
        if current_keys != last_keys:
            logger.info("  compaction active: {} -> {} .idx segments", len(last_keys), len(current_keys))
            last_keys = current_keys
            stable_since = now
            continue
        if (now - stable_since) >= quiet_seconds:
            logger.info(
                "Tiered compaction settled at {} .idx segments after {:.1f}s",
                len(current_keys),
                now - started,
            )
            return
    logger.warning(
        "Tiered compaction quiescence wait hit {:.0f}s cap ({} .idx segments); freezing compaction_interval = 0",
        max_wait_seconds,
        len(last_keys),
    )


def _execute_statements(
    admin_dsn: str,
    statements: list[str],
    *,
    index_bucket: str | None = None,
    tablespace_prefix: str | None = None,
) -> None:
    try:
        psycopg_mod: Any = importlib.import_module("psycopg")
    except ImportError as exc:
        raise RuntimeError("Install serenedb extra first: `uv sync --extra serenedb`") from exc

    total = len(statements)
    with psycopg_mod.connect(admin_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            for idx, stmt in enumerate(statements, start=1):
                if (
                    stmt.startswith("ALTER INDEX ")
                    and "compaction_interval = 0" in stmt
                    and index_bucket
                    and tablespace_prefix
                ):
                    wait_cap = 1800.0 if "idx_vec_chunks" in stmt else 900.0
                    _wait_for_compaction_quiescence(index_bucket, tablespace_prefix, max_wait_seconds=wait_cap)
                started = time.monotonic()
                label = _safe_statement_label(stmt)
                logger.info("[{}/{}] {}", idx, total, label)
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
        "--allow-rw-secret",
        action="store_true",
        help="Allow persisting RW R2 credentials when R2_RO_* is unset (local dev only; unsafe for production)",
    )
    parser.add_argument(
        "--allow-empty-ro-password",
        action="store_true",
        help="Allow creating passwordless spicy_mcp_ro role (local dev only)",
    )
    parser.add_argument(
        "--allow-live-archive",
        action="store_true",
        help="Allow archiving --data-dir without --archive-only (unsafe while serened is running)",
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
    parser.add_argument(
        "--publish-only",
        action="store_true",
        help="Upload an already-created --output-meta archive and flip serenedb/latest.json (post-smoke-test)",
    )
    parser.add_argument("--output-meta", type=Path, default=Path("output/serenedb_meta.tar.zst"))
    parser.add_argument(
        "--keep-versions",
        type=int,
        default=DEFAULT_KEEP_VERSIONS,
        help=f"Number of recent serenedb/v* index generations to retain after publish (default: {DEFAULT_KEEP_VERSIONS})",
    )
    parser.add_argument("--dry-run", action="store_true", help="Print rendered SQL (redacting secrets) and exit")
    parser.add_argument("--skip-upload", action="store_true", help="Do not upload meta.tar.zst / latest.json to R2")
    return parser


def _forbidden_secret_list() -> list[tuple[str, str]]:
    """Collect RW/admin secrets that must NEVER appear inside ``meta.tar.zst``."""
    ro_ak = os.environ.get("R2_RO_ACCESS_KEY_ID", "").strip()
    ro_sk = os.environ.get("R2_RO_SECRET_ACCESS_KEY", "").strip()
    rw_ak = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
    rw_sk = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()
    ro_cat = os.environ.get("R2_RO_CATALOG_TOKEN", "").strip()
    rw_cat = os.environ.get("R2_CATALOG_TOKEN", "").strip()
    builder_pw = os.environ.get("BUILDER_ADMIN_PW", "").strip()

    forbidden: list[tuple[str, str]] = []
    if rw_sk and rw_sk != ro_sk:
        forbidden.append(("R2_SECRET_ACCESS_KEY", rw_sk))
    if rw_ak and rw_ak != ro_ak:
        forbidden.append(("R2_ACCESS_KEY_ID", rw_ak))
    if rw_cat and ro_cat and rw_cat != ro_cat:
        forbidden.append(("R2_CATALOG_TOKEN", rw_cat))
    if builder_pw:
        forbidden.append(("BUILDER_ADMIN_PW", builder_pw))
    return forbidden


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    args = build_parser().parse_args(argv)

    try:
        version = _validate_version(args.version or _default_version())
    except ValueError as exc:
        logger.error("{}", exc)
        return 2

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

    if args.publish_only:
        if not args.output_meta.exists():
            logger.error("--publish-only archive not found: {}", args.output_meta)
            return 2
        if tablespace_prefix is None:
            logger.error("--publish-only cannot be combined with --no-tablespace")
            return 2
        digest = hashlib.sha256(args.output_meta.read_bytes()).hexdigest()
        size_bytes = args.output_meta.stat().st_size
        _publish_metadata(
            args.output_meta,
            index_bucket=index_bucket,
            version=version,
            tablespace_prefix=tablespace_prefix,
            sha256=digest,
            size_bytes=size_bytes,
            corpora=corpora,
            include_vector_index=include_vectors,
            keep_versions=args.keep_versions,
        )
        return 0

    if args.archive_only:
        if args.data_dir is None:
            logger.error("--archive-only requires --data-dir")
            return 2
        archive, sha256, size_bytes = _archive_metadata(
            args.data_dir,
            args.output_meta,
            forbidden_secrets=_forbidden_secret_list(),
        )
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
                keep_versions=args.keep_versions,
            )
        return 0

    if args.data_dir is not None and not args.allow_live_archive and not args.dry_run:
        logger.error(
            "Refusing to archive --data-dir while serened is running; stop serened cleanly and run --archive-only "
            "(or pass --allow-live-archive for local testing)."
        )
        return 2

    endpoint = _endpoint_host(os.environ.get("R2_ENDPOINT", "example.r2.cloudflarestorage.com"))
    basin_uri = os.environ.get("R2_CATALOG_URI") or None
    basin_warehouse = os.environ.get("R2_CATALOG_WAREHOUSE") or None
    basin_namespace = os.environ.get("R2_CATALOG_NAMESPACE") or "default"

    if args.dry_run:
        has_basin_cfg = bool(basin_uri and basin_warehouse)
        dry_run_statements = render_bootstrap_sql_dry_run(
            tables=TABLES,
            r2_bucket=data_bucket,
            r2_endpoint_host=endpoint,
            tablespace_bucket=index_bucket,
            tablespace_prefix=tablespace_prefix,
            basin_uri=basin_uri,
            basin_warehouse=basin_warehouse,
            include_basin=has_basin_cfg,
            basin_namespace=basin_namespace,
            embeddings_glob=args.embeddings_glob,
            ro_role=args.ro_role,
            lock_superuser=True,
            ro_statement_timeout=args.ro_timeout,
            corpora=corpora,
            include_vector_index=include_vectors,
        )
        for stmt in dry_run_statements:
            print(stmt + ";\n")
        return 0

    rw_access_key = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
    rw_secret_key = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()
    ro_access_key = os.environ.get("R2_RO_ACCESS_KEY_ID", "").strip()
    ro_secret_key = os.environ.get("R2_RO_SECRET_ACCESS_KEY", "").strip()
    ro_password = (
        args.ro_password if args.ro_password is not None else os.environ.get("SERENEDB_RO_PASSWORD", "")
    ).strip()

    has_ro_r2 = bool(ro_access_key and ro_secret_key)
    if not has_ro_r2 and not args.allow_rw_secret:
        logger.error(
            "R2_RO_ACCESS_KEY_ID and R2_RO_SECRET_ACCESS_KEY are required so read-write R2 credentials are never "
            "persisted into meta.tar.zst (pass --allow-rw-secret only for local dev)."
        )
        return 2

    if not ro_password and not args.allow_empty_ro_password:
        logger.error(
            "SERENEDB_RO_PASSWORD (or --ro-password) must be non-empty (pass --allow-empty-ro-password only for local dev)."
        )
        return 2

    ro_catalog_token = os.environ.get("R2_RO_CATALOG_TOKEN", "").strip()
    rw_catalog_token = os.environ.get("R2_CATALOG_TOKEN", "").strip()
    basin_token = ro_catalog_token or rw_catalog_token or None
    if basin_token and not ro_catalog_token:
        logger.warning(
            "Using R2_CATALOG_TOKEN for r2_basin because R2_RO_CATALOG_TOKEN is unset; "
            "configure a dedicated read-only R2_RO_CATALOG_TOKEN for production builds."
        )

    if not args.admin_dsn:
        logger.error("--admin-dsn or SERENEDB_ADMIN_DSN is required unless --dry-run is set")
        return 2
    if not (rw_access_key and rw_secret_key):
        logger.error("R2_ACCESS_KEY_ID and R2_SECRET_ACCESS_KEY must be set")
        return 2

    statements = render_bootstrap_sql(
        tables=TABLES,
        r2_bucket=data_bucket,
        r2_endpoint_host=endpoint,
        r2_access_key_id=ro_access_key if has_ro_r2 else rw_access_key,
        r2_secret_access_key=ro_secret_key if has_ro_r2 else rw_secret_key,
        rw_access_key_id=rw_access_key if has_ro_r2 else None,
        rw_secret_access_key=rw_secret_key if has_ro_r2 else None,
        tablespace_bucket=index_bucket,
        tablespace_prefix=tablespace_prefix,
        basin_uri=basin_uri,
        basin_warehouse=basin_warehouse,
        basin_token=basin_token,
        basin_namespace=basin_namespace,
        embeddings_glob=args.embeddings_glob,
        ro_role=args.ro_role,
        ro_password=ro_password,
        allow_empty_ro_password=args.allow_empty_ro_password,
        lock_superuser=True,
        ro_statement_timeout=args.ro_timeout,
        corpora=corpora,
        include_vector_index=include_vectors,
    )

    _execute_statements(
        args.admin_dsn,
        statements,
        index_bucket=index_bucket,
        tablespace_prefix=tablespace_prefix,
    )

    if args.data_dir is not None:
        archive, sha256, size_bytes = _archive_metadata(
            args.data_dir,
            args.output_meta,
            forbidden_secrets=_forbidden_secret_list(),
        )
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
                keep_versions=args.keep_versions,
            )

    return 0


if __name__ == "__main__":
    sys.exit(main())
