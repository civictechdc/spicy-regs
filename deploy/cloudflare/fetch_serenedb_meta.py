#!/usr/bin/env python3
"""Minimal zero-boto3 R2 metadata fetcher for stateless SereneDB v2 containers.

Fetches ``serenedb/latest.json`` and the immutable ``meta.tar.zst`` (~5–50 KiB)
from the private ``R2_SERENEDB_BUCKET`` using stdlib AWS SigV4 + ``httpx``,
verifies the SHA-256 checksum, and extracts into ``SERENEDB_DATA_DIR`` so
``serened --require_existing`` boots in <1s without pulling boto3 into the image.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlparse

import httpx

_EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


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
    parsed = urlparse(endpoint if "://" in endpoint else f"https://{endpoint}")
    host = parsed.netloc
    scheme = parsed.scheme or "https"
    if scheme not in ("https", "http") or not host:
        raise ValueError(f"Invalid R2 endpoint: {endpoint!r}")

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


def _r2_get_bytes(endpoint: str, bucket: str, key: str, access_key: str, secret_key: str) -> bytes:
    url, headers = sign_s3_get(
        endpoint=endpoint,
        bucket=bucket,
        key=key,
        access_key_id=access_key,
        secret_access_key=secret_key,
    )
    with httpx.Client(timeout=30.0) as client:
        resp = client.get(url, headers=headers)
        resp.raise_for_status()
        return resp.content


def bootstrap_data_dir(
    *,
    data_dir: Path,
    endpoint: str,
    bucket: str,
    access_key: str,
    secret_key: str,
    manifest_key: str = "serenedb/latest.json",
) -> dict[str, object]:
    """Fetch latest.json + meta.tar.zst, verify SHA-256, and extract into ``data_dir``."""
    raw_manifest = _r2_get_bytes(endpoint, bucket, manifest_key, access_key, secret_key)
    manifest = json.loads(raw_manifest.decode("utf-8"))
    if manifest.get("format") != "spicy-regs-serenedb-index/1":
        raise RuntimeError(f"Unsupported manifest format: {manifest.get('format')!r}")

    meta_key = str(manifest["meta_key"])
    expected_sha = str(manifest["meta_sha256"]).lower()
    archive_bytes = _r2_get_bytes(endpoint, bucket, meta_key, access_key, secret_key)
    actual_sha = hashlib.sha256(archive_bytes).hexdigest()
    if actual_sha != expected_sha:
        raise RuntimeError(f"SHA-256 mismatch for {meta_key}: expected {expected_sha}, got {actual_sha}")

    data_dir.mkdir(parents=True, exist_ok=True)
    archive_path = data_dir.parent / "serenedb_meta.tar.zst"
    archive_path.write_bytes(archive_bytes)
    try:
        subprocess.run(
            ["tar", "--zstd", "-xf", str(archive_path), "-C", str(data_dir)],
            check=True,
        )
    finally:
        archive_path.unlink(missing_ok=True)
    return manifest


def main() -> int:
    data_dir = Path(os.environ.get("SERENEDB_DATA_DIR", "/var/lib/serenedb"))
    if (data_dir / "global").exists() or (data_dir / "wal").exists():
        print(f"fetch_serenedb_meta: {data_dir} already initialized; skipping fetch", flush=True)
        return 0

    endpoint = os.environ.get("R2_ENDPOINT", "").strip()
    bucket = os.environ.get("R2_SERENEDB_BUCKET", "spicy-regs-serenedb").strip()
    access_key = (os.environ.get("R2_RO_ACCESS_KEY_ID") or os.environ.get("R2_ACCESS_KEY_ID") or "").strip()
    secret_key = (os.environ.get("R2_RO_SECRET_ACCESS_KEY") or os.environ.get("R2_SECRET_ACCESS_KEY") or "").strip()

    if not (endpoint and bucket and access_key and secret_key):
        print(
            "fetch_serenedb_meta: R2_ENDPOINT / R2_SERENEDB_BUCKET / R2_RO_* credentials missing",
            file=sys.stderr,
        )
        return 2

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
