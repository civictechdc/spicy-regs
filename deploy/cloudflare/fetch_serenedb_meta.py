#!/usr/bin/env python3
"""Minimal zero-boto3 R2 metadata fetcher for stateless SereneDB v2 containers.

Fetches ``serenedb/latest.json`` and the immutable ``meta.tar.zst`` (~5–50 KiB)
from the private ``R2_SERENEDB_BUCKET`` using stdlib AWS SigV4 + ``httpx``,
verifies manifest fields, download size cap, and SHA-256 checksum, then safely
extracts via ``zstd -dc`` + ``tarfile(..., filter="data")`` into a staging
directory before atomically populating ``SERENEDB_DATA_DIR``.

``--watch`` runs beside the server and exits 0 once ``latest.json`` names another
version, so ``start-v2.sh`` can stop the container and let it boot on that one.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import random
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlparse

import httpx

_EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()
_SHA256_RE = re.compile(r"\A[0-9a-f]{64}\Z")
MAX_META_ARCHIVE_BYTES = 50 * 1024 * 1024  # 50 MiB ceiling (typical meta.tar.zst is 5-50 KiB)
DEFAULT_WATCH_SECONDS = 300.0
#: Tells the next boot to fetch again even if the disk outlived the container.
STALE_MARKER = ".stale"
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _normalize_endpoint(endpoint: str) -> tuple[str, str]:
    parsed = urlparse(endpoint if "://" in endpoint else f"https://{endpoint}")
    scheme = (parsed.scheme or "https").lower()
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("R2 endpoint must not embed credentials")
    hostname = (parsed.hostname or "").lower()
    if not hostname:
        raise ValueError(f"Invalid R2 endpoint: {endpoint!r}")
    if scheme == "http" and hostname not in _LOOPBACK_HOSTS:
        raise ValueError(f"Refusing plaintext HTTP R2 endpoint for non-loopback host {hostname!r}")
    if scheme not in ("https", "http"):
        raise ValueError(f"Invalid R2 endpoint scheme: {scheme!r}")
    port = parsed.port
    default_port = 443 if scheme == "https" else 80
    if ":" in hostname and not hostname.startswith("["):
        host_fmt = f"[{hostname}]"
    else:
        host_fmt = hostname
    canonical_host = f"{host_fmt}:{port}" if (port is not None and port != default_port) else host_fmt
    return scheme, canonical_host


def sign_s3_get(
    *,
    endpoint: str,
    bucket: str,
    key: str,
    access_key_id: str,
    secret_access_key: str,
    region: str = "auto",
    now: datetime | None = None,
) -> tuple[str, dict[str, str]]:
    """Build a path-style SigV4-signed URL and headers for an S3/R2 GET request."""
    scheme, host = _normalize_endpoint(endpoint)

    clean_key = key.lstrip("/")
    encoded_path = "/" + quote(bucket, safe="-_.~") + "/" + quote(clean_key, safe="/-_.~")
    ts = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    amz_date = ts.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = ts.strftime("%Y%m%d")

    canonical_headers = f"host:{host}\nx-amz-content-sha256:{_EMPTY_SHA256}\nx-amz-date:{amz_date}\n"
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join(["GET", encoded_path, "", canonical_headers, signed_headers, _EMPTY_SHA256])

    scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        ["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical_request.encode("utf-8")).hexdigest()]
    )

    k_date = _sign(("AWS4" + secret_access_key).encode("utf-8"), date_stamp)
    k_region = _sign(k_date, region)
    k_service = _sign(k_region, "s3")
    k_signing = _sign(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    headers = {
        "Host": host,
        "x-amz-content-sha256": _EMPTY_SHA256,
        "x-amz-date": amz_date,
        "Authorization": (
            f"AWS4-HMAC-SHA256 Credential={access_key_id}/{scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        ),
    }
    return f"{scheme}://{host}{encoded_path}", headers


def _r2_get_bytes(
    endpoint: str,
    bucket: str,
    key: str,
    access_key: str,
    secret_key: str,
    *,
    max_bytes: int = MAX_META_ARCHIVE_BYTES,
    retries: int = 4,
) -> bytes:
    last_exc: Exception | None = None
    for attempt in range(retries):
        url, headers = sign_s3_get(
            endpoint=endpoint,
            bucket=bucket,
            key=key,
            access_key_id=access_key,
            secret_access_key=secret_key,
        )
        try:
            with httpx.Client(timeout=30.0) as client:
                with client.stream("GET", url, headers=headers) as resp:
                    if resp.status_code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                        time.sleep(min(2.0**attempt, 8.0))
                        continue
                    resp.raise_for_status()
                    buf = bytearray()
                    for chunk in resp.iter_bytes():
                        buf.extend(chunk)
                        if len(buf) > max_bytes:
                            raise RuntimeError(f"Object {key!r} exceeds maximum allowed size ({max_bytes} bytes)")
                    return bytes(buf)
        except (httpx.TransportError, httpx.TimeoutException) as exc:
            last_exc = exc
            if attempt < retries - 1:
                time.sleep(min(2.0**attempt, 8.0))
                continue
            raise
    raise RuntimeError(f"Failed to fetch {key!r} after {retries} attempts: {last_exc}")


def _validate_meta_key(meta_key: str) -> str:
    if (
        not meta_key.startswith("serenedb/")
        or not meta_key.endswith(".tar.zst")
        or "\\" in meta_key
        or ".." in meta_key.split("/")
    ):
        raise RuntimeError(f"Unsafe manifest meta_key: {meta_key!r}")
    return meta_key


def _safe_extract_tar_zst(archive_path: Path, staging_dir: Path) -> None:
    """Decompress zstd archive and extract safely using Python's ``filter='data'``."""
    staging_dir.mkdir(parents=True, exist_ok=True)
    proc = subprocess.Popen(
        ["zstd", "-dc", str(archive_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    assert proc.stdout is not None
    try:
        with tarfile.open(fileobj=proc.stdout, mode="r|") as tar:
            tar.extractall(path=staging_dir, filter="data")
    finally:
        proc.stdout.close()
        stderr = proc.stderr.read().decode("utf-8", errors="replace") if proc.stderr else ""
        if proc.stderr:
            proc.stderr.close()
        rc = proc.wait()
    if rc != 0:
        raise RuntimeError(f"zstd decompression failed (rc={rc}): {stderr.strip()}")


def _read_manifest(
    endpoint: str, bucket: str, access_key: str, secret_key: str, manifest_key: str = "serenedb/latest.json"
) -> dict[str, object]:
    raw_manifest = _r2_get_bytes(endpoint, bucket, manifest_key, access_key, secret_key, max_bytes=1024 * 1024)
    manifest = json.loads(raw_manifest.decode("utf-8"))
    if not isinstance(manifest, dict) or manifest.get("format") != "spicy-regs-serenedb-index/1":
        raise RuntimeError(
            f"Unsupported manifest format: {manifest.get('format') if isinstance(manifest, dict) else None!r}"
        )
    return manifest


def bootstrap_data_dir(
    *,
    data_dir: Path,
    endpoint: str,
    bucket: str,
    access_key: str,
    secret_key: str,
    manifest_key: str = "serenedb/latest.json",
) -> dict[str, object]:
    """Fetch latest.json + meta.tar.zst, verify SHA-256, and atomically populate ``data_dir``."""
    manifest = _read_manifest(endpoint, bucket, access_key, secret_key, manifest_key)
    meta_key = _validate_meta_key(str(manifest.get("meta_key", "")))
    expected_sha = str(manifest.get("meta_sha256", "")).lower()
    if not _SHA256_RE.fullmatch(expected_sha):
        raise RuntimeError(f"Invalid manifest meta_sha256: {expected_sha!r}")

    archive_bytes = _r2_get_bytes(endpoint, bucket, meta_key, access_key, secret_key)
    actual_sha = hashlib.sha256(archive_bytes).hexdigest()
    if actual_sha != expected_sha:
        raise RuntimeError(f"SHA-256 mismatch for {meta_key}: expected {expected_sha}, got {actual_sha}")

    data_dir.mkdir(parents=True, exist_ok=True)
    staging_dir = data_dir / f".staging-{os.getpid()}"
    shutil.rmtree(staging_dir, ignore_errors=True)
    with tempfile.TemporaryDirectory(prefix="serenedb-meta-") as tmp_dir:
        archive_path = Path(tmp_dir) / "meta.tar.zst"
        archive_path.write_bytes(archive_bytes)
        try:
            _safe_extract_tar_zst(archive_path, staging_dir)
            if not ((staging_dir / "global").exists() or (staging_dir / "PG_VERSION").exists()):
                raise RuntimeError("Extracted SereneDB metadata archive is missing expected catalog files")

            for child in list(data_dir.iterdir()):
                if child == staging_dir:
                    continue
                if child.is_dir() and not child.is_symlink():
                    shutil.rmtree(child)
                else:
                    child.unlink()
            for child in list(staging_dir.iterdir()):
                child.rename(data_dir / child.name)
            staging_dir.rmdir()
            (data_dir / ".ready").write_text(f"{manifest.get('version', '')}\n", encoding="utf-8")
        except Exception:
            shutil.rmtree(staging_dir, ignore_errors=True)
            raise
    return manifest


def _settings() -> tuple[str, str, str, str] | None:
    """``(endpoint, bucket, access_key, secret_key)`` from the environment, or None if any is missing."""
    endpoint = os.environ.get("R2_ENDPOINT", "").strip()
    bucket = os.environ.get("R2_SERENEDB_BUCKET", "spicy-regs-serenedb").strip()
    access_key = (os.environ.get("R2_RO_ACCESS_KEY_ID") or os.environ.get("R2_ACCESS_KEY_ID") or "").strip()
    secret_key = (os.environ.get("R2_RO_SECRET_ACCESS_KEY") or os.environ.get("R2_SECRET_ACCESS_KEY") or "").strip()
    if not (endpoint and bucket and access_key and secret_key):
        print(
            "fetch_serenedb_meta: R2_ENDPOINT / R2_SERENEDB_BUCKET / R2_RO_* credentials missing",
            file=sys.stderr,
        )
        return None
    return endpoint, bucket, access_key, secret_key


def watch(data_dir: Path, settings: tuple[str, str, str, str], interval: float = DEFAULT_WATCH_SECONDS) -> str:
    """Block until ``latest.json`` names a version other than the loaded one, and return that version.

    Waits vary by up to half the interval so replicas started together don't
    restart together. A failed check only waits for the next one: serving an
    older index beats stopping because R2 had a bad minute.
    """
    loaded = (data_dir / ".ready").read_text(encoding="utf-8").strip()
    while True:
        time.sleep(interval * random.uniform(1.0, 1.5))
        try:
            latest = str(_read_manifest(*settings).get("version") or "")
        except Exception as exc:
            print(f"fetch_serenedb_meta: version check failed: {type(exc).__name__}: {exc}", file=sys.stderr)
            continue
        if latest and latest != loaded:
            (data_dir / STALE_MARKER).touch()
            print(f"fetch_serenedb_meta: {latest} replaces {loaded or 'an unknown version'}", flush=True)
            return latest


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    data_dir = Path(os.environ.get("SERENEDB_DATA_DIR", "/var/lib/serenedb"))

    if args == ["--watch"]:
        settings = _settings()
        if settings is None:
            return 2
        watch(data_dir, settings, float(os.environ.get("SERENEDB_WATCH_SECONDS") or DEFAULT_WATCH_SECONDS))
        return 0

    initialized = (data_dir / ".ready").exists() or (
        (data_dir / "PG_VERSION").exists() and (data_dir / "global").exists()
    )
    if initialized and not (data_dir / STALE_MARKER).exists():
        print(f"fetch_serenedb_meta: {data_dir} already initialized; skipping fetch", flush=True)
        return 0

    settings = _settings()
    if settings is None:
        return 2
    endpoint, bucket, access_key, secret_key = settings
    manifest = bootstrap_data_dir(
        data_dir=data_dir,
        endpoint=endpoint,
        bucket=bucket,
        access_key=access_key,
        secret_key=secret_key,
    )
    print(
        f"fetch_serenedb_meta: restored version={manifest['version']} ({manifest['meta_bytes']} bytes) into {data_dir}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
