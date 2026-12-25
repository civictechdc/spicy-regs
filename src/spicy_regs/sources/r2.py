"""Cloudflare R2 storage connector.

The project's single home for R2 — both bookends of an incremental run: pulling
existing datasets down so a run can append to them (:func:`download_from_r2`),
and publishing finished Parquet, partitions, and the manifest back to the bucket
(:func:`upload_file` / :func:`upload_dataset` / :func:`upload_comments_mirror`).
This lets a pipeline treat "load" as one composable stage instead of reaching
into storage internals.

Downloads use the public ``R2_PUBLIC_URL`` over HTTPS; uploads use the S3 API
with ``R2_*`` credentials. Uploads are guarded against catastrophic shrink (see
:func:`_assert_upload_safe`) — the safeguard added after the March 2026 incident
where a transient download error produced an empty local file that overwrote the
3.3 GB historical ``comments.parquet`` on R2.
"""

import hashlib
import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from os import getenv
from pathlib import Path
from typing import Any
from uuid import uuid4

import boto3
import httpx
from loguru import logger

from spicy_regs.sources.cloudflare import purge_urls

COMMENTS_ETAGS = b"spicy_regs.comments_etags"
COMMENTS_DAILY = "docket_daily_comment_volume.parquet"
COMMENTS_INDEX = "comments_index.parquet"


def mirror_owns_daily() -> bool:
    """Enable only after storage and readers support restoring a full comments release."""
    value = (getenv("COMMENTS_MIRROR_DAILY") or "").lower()
    if value not in {"true", "false", ""}:
        raise ValueError("COMMENTS_MIRROR_DAILY must be true or false")
    return value == "true"


# --- download (public URL) -------------------------------------------------

# httpx's default 5 s read timeout is too tight for multi-GB objects: a brief
# stall mid-stream aborted the whole ETL batch (run 44429554235). Allow longer
# stalls, and retry transient failures (network errors, timeouts, 5xx) from
# scratch with backoff before giving up.
#
# The retry budget has to outlast a short R2 outage, not just a blip: on
# 2026-11-22 R2 returned HTTP 500 for ~7 minutes and the old 4-attempt budget
# (~14 s of waiting) failed 12 ETL batches and a rollup (runs 44961875658,
# 44966053201). 12 attempts with backoff capped at 60 s waits ~7 minutes.
_DOWNLOAD_TIMEOUT = httpx.Timeout(120.0, connect=30.0)
_DOWNLOAD_MAX_ATTEMPTS = 12
_DOWNLOAD_MAX_BACKOFF_S = 60


class _TransientDownloadError(RuntimeError):
    """A retryable non-200/404 response (5xx, 429)."""


def download_from_r2(remote_key: str, local_path: Path) -> bool:
    """Download a file from R2 bucket using the public URL.

    Returns ``True`` if the file was downloaded, ``False`` if R2 is not
    configured or the file does not exist on R2 (HTTP 404). Any other
    error — 5xx responses, network failures, disk write errors — raises.
    Transient failures (network errors, timeouts, 5xx/429) are first retried
    up to ``_DOWNLOAD_MAX_ATTEMPTS`` times with backoff; only the last one
    raises.

    Silent failures here caused the March 2026 data-loss incident: a
    transient download error on the 3.3 GB ``comments.parquet`` returned
    ``False``, the merge step then wrote a fresh empty file, and the
    upload step overwrote the historical data on R2. Raising forces the
    pipeline to abort before the upload step instead of continuing with
    an empty input.

    The download is atomic: bytes are streamed to ``{local_path}.tmp``
    and the temp file is renamed into place only after a successful
    transfer. On any failure, the temp file is removed and any
    pre-existing file at ``local_path`` is left untouched.
    """
    public_url = getenv("R2_PUBLIC_URL")
    if not public_url:
        logger.warning("R2_PUBLIC_URL not set; cannot download {}", remote_key)
        return False

    url = f"{public_url}/{remote_key}"
    temp_path = local_path.with_suffix(local_path.suffix + ".tmp")

    for attempt in range(1, _DOWNLOAD_MAX_ATTEMPTS + 1):
        try:
            found = _download_once(url, remote_key, temp_path)
        except (httpx.TransportError, _TransientDownloadError) as exc:
            if attempt == _DOWNLOAD_MAX_ATTEMPTS:
                logger.error("Giving up on {} after {} attempts: {}", remote_key, attempt, exc)
                raise
            backoff = min(2**attempt, _DOWNLOAD_MAX_BACKOFF_S)
            logger.warning(
                "Download of {} failed ({}: {}), attempt {}/{}; retrying in {}s",
                remote_key,
                type(exc).__name__,
                exc,
                attempt,
                _DOWNLOAD_MAX_ATTEMPTS,
                backoff,
            )
            time.sleep(backoff)
            continue
        if not found:
            return False
        break

    temp_path.replace(local_path)
    logger.info("Downloaded {} from R2", remote_key)
    return True


def _download_once(url: str, remote_key: str, temp_path: Path) -> bool:
    """One streaming attempt into ``temp_path``; False on 404.

    Removes ``temp_path`` on any failure so a retry starts clean and nothing
    partial is left behind.
    """
    try:
        with httpx.stream("GET", url, follow_redirects=True, timeout=_DOWNLOAD_TIMEOUT) as response:
            if response.status_code == 404:
                logger.info("{} not found on R2 (404)", remote_key)
                return False
            if response.status_code == 429 or response.status_code >= 500:
                raise _TransientDownloadError(f"Failed to download {remote_key} from R2: HTTP {response.status_code}")
            if response.status_code != 200:
                raise RuntimeError(f"Failed to download {remote_key} from R2: HTTP {response.status_code}")
            with open(temp_path, "wb") as f:
                for chunk in response.iter_bytes():
                    f.write(chunk)
    except BaseException:
        if temp_path.exists():
            temp_path.unlink()
        raise
    return True


def download(remote_key: str, local_path: Path) -> bool:
    """Alias for :func:`download_from_r2` (the connector's download verb)."""
    return download_from_r2(remote_key, local_path)


# --- upload (S3 API) -------------------------------------------------------


def get_r2_client():
    """Create a thread-safe boto3 client configured for R2."""
    return boto3.session.Session().client(
        "s3",
        endpoint_url=getenv("R2_ENDPOINT"),
        aws_access_key_id=getenv("R2_ACCESS_KEY_ID"),
        aws_secret_access_key=getenv("R2_SECRET_ACCESS_KEY"),
        region_name="auto",
    )


def _get_remote_size(client, bucket: str, remote_key: str) -> int | None:
    """Return the existing R2 object size in bytes, or None if absent.

    Any other error (permissions, transient 5xx) propagates — callers
    must not guess at whether the remote object exists, since the
    upload guard depends on a correct answer to decide if a shrink is
    catastrophic.
    """
    from botocore.exceptions import ClientError

    try:
        resp = client.head_object(Bucket=bucket, Key=remote_key)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchKey", "NotFound"):
            return None
        raise
    return int(resp["ContentLength"])


def _assert_upload_safe(
    local_size: int,
    remote_size: int | None,
    remote_key: str,
) -> None:
    """Abort if the new upload would catastrophically shrink the remote.

    Controlled by ``R2_MIN_SIZE_RATIO`` (default ``0.5``) — the new file
    must be at least that fraction of the existing remote file. Set
    ``R2_ALLOW_SHRINK=1`` to bypass, except for the mirror's daily chart.
    """
    if remote_size is None or remote_size == 0:
        return
    # The mirror's recompression exception must never disable the daily chart guard.
    if getenv("R2_ALLOW_SHRINK") == "1" and not (remote_key == COMMENTS_DAILY and mirror_owns_daily()):
        logger.warning("R2_ALLOW_SHRINK=1: bypassing shrink guard for {}", remote_key)
        return

    ratio_env = getenv("R2_MIN_SIZE_RATIO", "0.5")
    try:
        min_ratio = float(ratio_env)
    except ValueError:
        raise RuntimeError(f"Invalid R2_MIN_SIZE_RATIO={ratio_env!r}; expected a float")

    ratio = local_size / remote_size
    if ratio < min_ratio:
        raise RuntimeError(
            f"Refusing to upload {remote_key}: new file would shrink remote "
            f"from {remote_size / 1024 / 1024:.1f} MB to "
            f"{local_size / 1024 / 1024:.1f} MB (ratio {ratio:.3f} < "
            f"threshold {min_ratio})."
        )


def upload_file(
    local_path: Path,
    remote_key: str | None = None,
    *,
    ingested_at: str | None = None,
    cache_control: str | None = None,
    purge: bool = True,
    extra_metadata: dict[str, str] | None = None,
    client: Any = None,
    check_shrink: bool = True,
) -> None:
    """Publish a single file to R2 (remote key defaults to the filename).

    Before overwriting an existing remote object, checks the current
    size and refuses to proceed if the new file is much smaller (see
    :func:`_assert_upload_safe`). This guards against the failure mode
    where an upstream error produces a near-empty local file that
    would otherwise silently wipe production data.

    Pass ``cache_control`` (overrides ``R2_CACHE_CONTROL``), ``purge=False``,
    ``extra_metadata``, a reusable ``client``, and ``check_shrink=False``
    (when the caller already validated shrink guards) for batch or
    content-addressed immutable publishing.
    """
    key = local_path.name if remote_key is None else remote_key
    if key in {"comments.parquet", COMMENTS_INDEX} or key.startswith("comments/agency/"):
        raise ValueError("Publish public comment files together with upload_comments_mirror")
    if key == COMMENTS_DAILY and mirror_owns_daily():
        raise ValueError("Publish daily counts together with upload_comments_mirror")

    if not getenv("R2_ACCESS_KEY_ID"):
        logger.warning("Skipping upload (R2 credentials not configured): {}", local_path.name)
        return

    if client is None:
        client = get_r2_client()
    bucket = getenv("R2_BUCKET_NAME", "spicy-regs")
    if key == COMMENTS_DAILY:
        # A manual CLI may lack the workflow's ownership setting. Never overwrite
        # a daily file already bound by the published index.
        from botocore.exceptions import ClientError

        try:
            head = client.head_object(Bucket=bucket, Key=COMMENTS_INDEX)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code", "") not in ("404", "NoSuchKey", "NotFound"):
                raise
            head = {}
        if head.get("Metadata", {}).get("comments-daily") == "true":
            raise ValueError("Publish daily counts together with upload_comments_mirror")
    _upload_file(
        client,
        bucket,
        local_path,
        key,
        ingested_at=ingested_at,
        cache_control=cache_control,
        purge=purge,
        extra_metadata=extra_metadata,
        check_shrink=check_shrink,
    )


def _upload_file(
    client,
    bucket: str,
    local_path: Path,
    remote_key: str,
    *,
    ingested_at: str | None = None,
    cache_control: str | None = None,
    purge: bool = True,
    extra_metadata: dict[str, str] | None = None,
    check_shrink: bool = True,
    comments_release: str | None = None,
) -> None:
    local_size_bytes = local_path.stat().st_size
    file_size = local_size_bytes / (1024 * 1024)
    logger.info("Uploading {} ({:.1f} MB) to R2...", local_path.name, file_size)

    if check_shrink:
        remote_size = _get_remote_size(client, bucket, remote_key)
        _assert_upload_safe(local_size_bytes, remote_size, remote_key)

    # Cache-Control policy. Parquet MUST NOT be edge-cached: DuckDB (both the MCP
    # server and the browser DuckDB-WASM UI) reads each file via many byte-range
    # requests, and an edge cache serving inconsistent bytes across those ranges
    # under concurrent load corrupts the read — observed as `utf-8 codec can't
    # decode` / ETag-mismatch failures at ~c=10+. (This is why parquet was
    # `no-cache` originally; a caching experiment reintroduced the corruption and
    # was reverted.) Non-parquet artifacts (e.g. the UI MiniSearch json.gz, which
    # is not read by DuckDB) may still be edge-cached. `R2_CACHE_CONTROL` overrides.
    # Explicit `cache_control` (used for immutable objects) overrides both.
    if cache_control is None:
        cache_control = getenv("R2_CACHE_CONTROL") or (
            "public, no-cache, must-revalidate"
            if remote_key.endswith(".parquet")
            else "public, max-age=3600, stale-while-revalidate=86400"
        )
    extra_args: dict[str, Any] = {"ContentType": "application/octet-stream", "CacheControl": cache_control}
    metadata = dict(extra_metadata) if extra_metadata else {}
    if ingested_at is not None:
        metadata["ingested-at"] = ingested_at
    if comments_release:
        metadata["comments-release"] = comments_release
    if metadata:
        extra_args["Metadata"] = metadata
    client.upload_file(
        str(local_path),
        bucket,
        remote_key,
        ExtraArgs=extra_args,
    )

    public_url = getenv("R2_PUBLIC_URL", "")
    logger.info("Uploaded: {}/{}", public_url, remote_key)

    # Invalidate the edge cache for exactly this object so the fresh version is
    # visible immediately. Best-effort and a no-op without Cloudflare creds; it
    # must never fail a publish that already wrote the data (see cloudflare.py).
    if purge and public_url:
        purge_urls([f"{public_url.rstrip('/')}/{remote_key}"])


def upload_directory_to_r2(local_dir: Path, remote_prefix: str | None = None) -> None:
    """Recursively upload a directory of Parquet to R2, preserving relative paths."""
    if not local_dir.is_dir():
        logger.warning("Skipping (not a directory): {}", local_dir)
        return

    if remote_prefix is None:
        remote_prefix = local_dir.name

    files = sorted(local_dir.rglob("*.parquet"))
    logger.info("Uploading {} files from {}/ to R2...", len(files), local_dir.name)

    for file_path in files:
        relative = file_path.relative_to(local_dir)
        remote_key = f"{remote_prefix}/{relative}"
        upload_file(file_path, remote_key=remote_key)

    logger.info("Uploaded {} files under {}/", len(files), remote_prefix)


def upload_dataset(output_dir: Path, data_types: list[str]) -> None:
    """Publish the merged ``{data_type}.parquet`` base tables (+ manifest) in parallel.

    Rollups (feed_summary, agency_stats, ...) are no longer published here — each
    is built and uploaded by its own decoupled ``run-rollup-*`` pipeline.

    Every upload is awaited and its outcome inspected. This used to be a bare
    ``executor.map(upload_file, files_to_upload)`` whose return value was
    discarded — and ``map`` yields a *lazy* iterator, so an exception raised in a
    worker is only re-raised when the results are consumed. Nothing consumed
    them, so every publish failure was swallowed and the ETL still exited 0.
    That masked an 8-week ``dockets`` outage: the shrink guard was correctly
    refusing a truncated ``dockets.parquet`` on every single run (the Iceberg
    dockets table was never seeded, so the exported snapshot held ~5k rows
    instead of ~276k) while the workflow stayed green and the published table sat
    frozen at 2026-07-02.

    Failures are collected rather than raised on the first one, so a broken table
    can never hide a second broken table behind it.
    """
    from spicy_regs.sources import immutable_publish

    files_to_upload = []
    for data_type in data_types:
        pf = output_dir / f"{data_type}.parquet"
        if pf.exists():
            files_to_upload.append(pf)

    manifest_file = output_dir / "manifest.parquet"
    if manifest_file.exists():
        files_to_upload.append(manifest_file)

    # ThreadPoolExecutor rejects max_workers=0, so an empty publish set would
    # otherwise raise ValueError rather than being the no-op it should be.
    if not files_to_upload:
        logger.warning("upload_dataset: no files to publish in {}", output_dir)
        return

    def _publish(pf: Path) -> None:
        if pf.name == "manifest.parquet":
            upload_file(pf)
        else:
            immutable_publish.publish_table_generation(pf, pf.stem)

    failures: list[tuple[Path, BaseException]] = []
    with ThreadPoolExecutor(max_workers=len(files_to_upload)) as executor:
        futures = {executor.submit(_publish, pf): pf for pf in files_to_upload}
        for future in as_completed(futures):
            if (error := future.exception()) is not None:
                failures.append((futures[future], error))

    if failures:
        for path, error in failures:
            logger.error("Failed to publish {}: {}", path.name, error)
        names = ", ".join(sorted(path.name for path, _ in failures))
        raise RuntimeError(
            f"Failed to publish {len(failures)} of {len(files_to_upload)} file(s) to R2: {names}"
        ) from failures[0][1]


def _comments_store():
    bucket = getenv("R2_BUCKET_NAME")
    if not bucket or not all(getenv(k) for k in ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_ENDPOINT")):
        raise RuntimeError("Configure R2 credentials, endpoint and bucket before publishing comments")
    return get_r2_client(), bucket


def comments_baseline(path: Path) -> str:
    """Bind shrink checks and the final conditional write to the very same prior index."""
    import pyarrow.parquet as pq

    client, bucket = _comments_store()
    prior = client.get_object(Bucket=bucket, Key=COMMENTS_INDEX)
    etag = prior.get("ETag")
    if not etag:
        raise RuntimeError("Missing comments index ETag")
    path.write_bytes(prior["Body"].read())
    metadata = pq.read_schema(path).metadata or {}
    if not mirror_owns_daily() and COMMENTS_DAILY in json.loads(metadata.get(COMMENTS_ETAGS, b"{}")):
        raise RuntimeError("Cannot unbind daily counts from a combined comments release")
    return etag


def comments_partitions(index: Path) -> list[Path]:
    """Require every frozen agency, including those with no indexable rows. Ignore stale files."""
    import pyarrow.parquet as pq
    from spicy_regs.transforms.build_docket_daily_comment_volume import AGENCY_ROWS

    metadata = pq.read_schema(index).metadata or {}
    counts = json.loads(metadata.get(AGENCY_ROWS.encode(), b"{}"))
    if not counts:
        raise ValueError("No agency partitions in export")
    paths = []
    for agency, expected in counts.items():
        part = index.parent / "comments" / "agency" / f"agency_code={agency}" / "part-0.parquet"
        if not part.is_file() or pq.ParquetFile(part).metadata.num_rows != expected:
            raise ValueError(f"Missing partition or wrong row count for agency {agency}")
        paths.append(part)
    return paths


def upload_comments_mirror(output_dir: Path, *, prior_etag: str) -> None:
    """Check the selected files before and after the conditional index write.

    Post-write checks detect mismatches but cannot make mutable public aliases
    atomic. The new index may already be visible on failure, and another writer
    can still replace a file after its check. There is no automatic rollback.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    client, bucket = _comments_store()
    index = output_dir / COMMENTS_INDEX
    daily = mirror_owns_daily()
    paths = [output_dir / "comments.parquet", *comments_partitions(index)]
    if daily:
        paths.insert(0, output_dir / COMMENTS_DAILY)
    if not prior_etag or any(not path.is_file() for path in paths):
        raise ValueError("Incomplete comments mirror")
    table = pq.ParquetFile(index).read()
    release = uuid4().hex

    def verify(key: str, size: int, expected_etag: str | None = None) -> str:
        head = client.head_object(Bucket=bucket, Key=key)
        tags = head.get("Metadata", {})
        if (
            tags.get("comments-release") != release
            or (key == index.name and tags.get("comments-daily") != str(daily).lower())
            or not head.get("ETag")
            or (expected_etag is not None and head["ETag"] != expected_etag)
            or head["ContentLength"] != size
        ):
            raise RuntimeError(f"Cannot verify uploaded mirror object {key}")
        return head["ETag"]

    baseline = client.head_object(Bucket=bucket, Key=index.name)
    if baseline.get("ETag") != prior_etag:
        raise RuntimeError("The prior comments index changed before upload")
    if not daily and baseline.get("Metadata", {}).get("comments-daily") == "true":
        raise RuntimeError("Cannot unbind daily counts from a combined comments release")

    files = {path.relative_to(output_dir).as_posix(): path for path in paths}
    for key, path in files.items():
        _upload_file(client, bucket, path, key, comments_release=release)

    # Verify after *all* data writes. A competing replacement of the first
    # object while later uploads were in flight must not enter the index.
    sizes = {key: path.stat().st_size for key, path in files.items()}
    etags = {key: verify(key, size) for key, size in sizes.items()}
    metadata = dict(table.schema.metadata or {})
    metadata[COMMENTS_ETAGS] = json.dumps(etags, sort_keys=True).encode()
    buf = pa.BufferOutputStream()
    pq.write_table(table.replace_schema_metadata(metadata), buf, compression="zstd")
    body = buf.getvalue().to_pybytes()
    _assert_upload_safe(len(body), baseline["ContentLength"], index.name)
    try:
        result = client.put_object(
            Bucket=bucket,
            Key=index.name,
            IfMatch=prior_etag,
            Body=body,
            ContentType="application/octet-stream",
            CacheControl="public, no-cache, must-revalidate",
            Metadata={"comments-release": release, "comments-daily": str(daily).lower()},
        )
        index_etag = (result or {}).get("ETag")
        if not index_etag:
            raise RuntimeError("Missing ETag in comments index write response")
    except Exception as exc:
        # A lost response leaves no ETag to compare. Recover it only from the
        # exact index bytes we sent. Never retry the conditional write.
        try:
            current = client.get_object(Bucket=bucket, Key=index.name)
            index_etag = current.get("ETag")
            with closing(current["Body"]) as stream:
                matches = (
                    current.get("Metadata", {}).get("comments-release") == release
                    and current["ContentLength"] == len(body)
                    and stream.read() == body
                )
        except Exception:
            raise exc
        if not index_etag or not matches:
            raise

    # IfMatch protects only the index. Recheck the exact versions it names,
    # then confirm nobody replaced the index during the member checks.
    for key, etag in etags.items():
        verify(key, sizes[key], etag)
    verify(index.name, len(body), index_etag)
    if public_url := getenv("R2_PUBLIC_URL"):
        purge_urls([f"{public_url.rstrip('/')}/{index.name}"])


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def commit_comments_index(
    output_dir: Path,
    agency_files: list[Path],
    *,
    prior_etag: str,
    ingested_at: str | None = None,
) -> Path:
    """Stamp live member ETags onto ``comments_index.parquet`` and commit it conditionally.

    Called after ``immutable_publish`` has published the monolith, agency shards,
    and optional daily chart (skipping unchanged files while keeping every legacy
    alias's ``sha256`` metadata current). Verifies each live member's size and
    ``sha256`` before and after committing the index with ``IfMatch=prior_etag``.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    client, bucket = _comments_store()
    index = output_dir / COMMENTS_INDEX
    daily = mirror_owns_daily()
    paths = [output_dir / "comments.parquet", *agency_files]
    if daily:
        paths.insert(0, output_dir / COMMENTS_DAILY)
    if not prior_etag or not index.is_file() or any(not path.is_file() for path in paths):
        raise ValueError("Incomplete comments mirror")

    baseline = client.head_object(Bucket=bucket, Key=index.name)
    if baseline.get("ETag") != prior_etag:
        raise RuntimeError("The prior comments index changed before upload")
    if not daily and baseline.get("Metadata", {}).get("comments-daily") == "true":
        raise RuntimeError("Cannot unbind daily counts from a combined comments release")

    files = {path.relative_to(output_dir).as_posix(): path for path in paths}
    sizes = {key: path.stat().st_size for key, path in files.items()}
    digests = {key: _sha256_file(path) for key, path in files.items()}
    release = uuid4().hex

    def verify_member(key: str, expected_etag: str | None = None) -> str:
        head = client.head_object(Bucket=bucket, Key=key)
        tags = head.get("Metadata", {})
        if (
            tags.get("sha256") != digests[key]
            or not head.get("ETag")
            or (expected_etag is not None and head["ETag"] != expected_etag)
            or head["ContentLength"] != sizes[key]
        ):
            raise RuntimeError(f"Cannot verify uploaded mirror object {key}")
        return head["ETag"]

    def verify_index(size: int, expected_etag: str) -> None:
        head = client.head_object(Bucket=bucket, Key=index.name)
        tags = head.get("Metadata", {})
        if (
            tags.get("comments-release") != release
            or tags.get("comments-daily") != str(daily).lower()
            or head.get("ETag") != expected_etag
            or head["ContentLength"] != size
        ):
            raise RuntimeError(f"Cannot verify uploaded mirror object {index.name}")

    etags = {key: verify_member(key) for key in files}
    table = pq.ParquetFile(index).read()
    metadata = dict(table.schema.metadata or {})
    metadata[COMMENTS_ETAGS] = json.dumps(etags, sort_keys=True).encode()
    buf = pa.BufferOutputStream()
    pq.write_table(table.replace_schema_metadata(metadata), buf, compression="zstd")
    body = buf.getvalue().to_pybytes()
    _assert_upload_safe(len(body), baseline["ContentLength"], index.name)

    body_sha256 = hashlib.sha256(body).hexdigest()
    index_meta = {
        "comments-release": release,
        "comments-daily": str(daily).lower(),
        "sha256": body_sha256,
    }
    if ingested_at is not None:
        index_meta["ingested-at"] = ingested_at

    try:
        result = client.put_object(
            Bucket=bucket,
            Key=index.name,
            IfMatch=prior_etag,
            Body=body,
            ContentType="application/octet-stream",
            CacheControl="public, no-cache, must-revalidate",
            Metadata=index_meta,
        )
        index_etag = (result or {}).get("ETag")
        if not index_etag:
            raise RuntimeError("Missing ETag in comments index write response")
    except Exception as exc:
        try:
            current = client.get_object(Bucket=bucket, Key=index.name)
            index_etag = current.get("ETag")
            with closing(current["Body"]) as stream:
                matches = (
                    current.get("Metadata", {}).get("comments-release") == release
                    and current["ContentLength"] == len(body)
                    and stream.read() == body
                )
        except Exception:
            raise exc
        if not index_etag or not matches:
            raise

    for key, etag in etags.items():
        verify_member(key, etag)
    verify_index(len(body), index_etag)

    # Persist the stamped bytes locally so immutable_publish archives the exact committed index.
    tmp_index = index.with_suffix(".stamped.parquet")
    tmp_index.write_bytes(body)
    tmp_index.replace(index)
    if public_url := getenv("R2_PUBLIC_URL"):
        purge_urls([f"{public_url.rstrip('/')}/{index.name}"])
    return index


def list_r2_files() -> list:
    """List files in the R2 bucket."""
    bucket = getenv("R2_BUCKET_NAME", "spicy-regs")
    client = get_r2_client()

    response = client.list_objects_v2(Bucket=bucket)
    if "Contents" not in response:
        logger.info("Bucket is empty")
        return []

    for obj in response["Contents"]:
        logger.info("{} ({:.1f} MB)", obj["Key"], obj["Size"] / 1024 / 1024)
    return response["Contents"]


if __name__ == "__main__":
    from sys import argv

    if len(argv) > 1:
        upload_file(Path(argv[1]))
    else:
        logger.info("Files in R2 bucket:")
        list_r2_files()
