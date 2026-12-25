"""Content-addressed immutable Parquet publishing with SHA-256 manifests.

Publishes Parquet tables and per-agency comment shards to Cloudflare R2 under
immutable, content-addressed keys alongside control manifests:

* **Per-agency shards** (``comments/agency/manifest.json``, format
  ``spicy-regs-immutable-shards/1``): ``<prefix>/agency_code=<CODE>/part-<sha>.parquet``
  with superseded shards tracked under ``retired``.
* **Table generations** (``generations/<table>/manifest.json``, format
  ``spicy-regs-table-generation/1``): ``generations/<table>/<table>-<sha>.parquet``
  under ``current`` with superseded generations tracked under ``history``.

Every publish follows a strict 3-step commit order: (1) validate shrink guards
and upload immutable objects (1-year ``immutable`` cache, no purge), (2) update
optional legacy aliases, commit ``manifest.json``, and issue one batched
Cloudflare purge covering changed legacy aliases + manifest, (3) delete expired
retired keys (``delete_after <= now``) only after the manifest commits.
Prior manifests fail closed: only 404 / ``NoSuchKey`` starts fresh.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from os import getenv
from pathlib import Path
from typing import Any, TypedDict, cast
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from botocore.exceptions import BotoCoreError, ClientError
from loguru import logger

from spicy_regs.sources import r2

IMMUTABLE_CACHE_CONTROL = "public, max-age=31536000, immutable"
CONTROL_CACHE_CONTROL = "public, no-cache, must-revalidate"
DEFAULT_RETENTION_DAYS = 7
SHARD_MANIFEST_FORMAT = "spicy-regs-immutable-shards/1"
TABLE_MANIFEST_FORMAT = "spicy-regs-table-generation/1"

_SAFE_SEGMENT = r"[A-Za-z0-9_-]+"
_HASH_PREFIX = r"[0-9a-f]{12,64}"
_SAFE_NAME_RE = re.compile(rf"\A{_SAFE_SEGMENT}\Z")
_SHA256_RE = re.compile(r"\A[0-9a-f]{64}\Z")
_NOT_FOUND_CODES = ("404", "NoSuchKey", "NotFound")


class ShardManifest(TypedDict):
    format: str
    dataset: str
    remote_prefix: str
    published_at: str
    total_rows: int
    agency_count: int
    agencies: dict[str, dict[str, Any]]
    retired: list[dict[str, Any]]


class TableManifest(TypedDict):
    format: str
    table: str
    published_at: str
    current: dict[str, Any]
    history: list[dict[str, Any]]


@dataclass(frozen=True)
class PublishOptions:
    ingested_at: str | None = None
    write_legacy_alias: bool = True
    retention_days: int = DEFAULT_RETENTION_DAYS
    touch_manifest_on_noop: bool = False
    now: datetime | None = None


@dataclass(frozen=True)
class PriorManifest:
    active: dict[str, dict[str, Any]]
    retired: list[dict[str, Any]]
    published_at: str | None
    exists: bool


@dataclass(frozen=True)
class PendingUpload:
    local_path: Path
    immutable_key: str
    legacy_key: str
    sha256: str
    size_bytes: int
    prior_entry: dict[str, Any] | None
    alias_only: bool = False


@dataclass(frozen=True)
class _PublishSpec:
    name: str
    manifest_key: str
    manifest_format: str
    key_template: str
    legacy_template: str
    key_pattern: re.Pattern[str]
    is_sharded: bool


def _make_spec(name: str, *, is_sharded: bool) -> _PublishSpec:
    escaped = re.escape(name)
    if is_sharded:
        return _PublishSpec(
            name=name,
            manifest_key=f"{name}/manifest.json",
            manifest_format=SHARD_MANIFEST_FORMAT,
            key_template=f"{name}/agency_code={{item}}/part-{{hash}}.parquet",
            legacy_template=f"{name}/agency_code={{item}}/part-0.parquet",
            key_pattern=re.compile(rf"\A{escaped}/agency_code={_SAFE_SEGMENT}/part-{_HASH_PREFIX}\.parquet\Z"),
            is_sharded=True,
        )
    return _PublishSpec(
        name=name,
        manifest_key=f"generations/{name}/manifest.json",
        manifest_format=TABLE_MANIFEST_FORMAT,
        key_template=f"generations/{name}/{name}-{{hash}}.parquet",
        legacy_template=f"{name}.parquet",
        key_pattern=re.compile(rf"\Agenerations/{escaped}/{escaped}-{_HASH_PREFIX}\.parquet\Z"),
        is_sharded=False,
    )


def _validate_safe_name(value: Any, label: str) -> str:
    if not isinstance(value, str) or not _SAFE_NAME_RE.fullmatch(value):
        raise ValueError(f"Unsafe {label}: {value!r}")
    return value


def _ensure_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _format_timestamp(dt: datetime) -> str:
    return _ensure_utc(dt).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _parse_timestamp(raw: Any, field_name: str, *, context: str | None = None) -> datetime:
    label = f"{context} field {field_name!r}" if context else field_name
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"Invalid ISO-8601 timestamp for {label}: {raw!r}")
    try:
        parsed = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"Invalid ISO-8601 timestamp for {label}: {raw!r}") from exc
    return _ensure_utc(parsed)


def sha256_file(path: Path) -> str:
    """Compute lowercase hex SHA-256 by streaming in 1 MiB chunks."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _parquet_stats(path: Path, *, include_max_modify_date: bool = False) -> tuple[int, str | None]:
    """Read row count from Parquet metadata and optionally scan max ``modify_date``."""
    parquet_file = pq.ParquetFile(path)
    row_count = int(parquet_file.metadata.num_rows)
    if not include_max_modify_date or row_count == 0 or "modify_date" not in parquet_file.schema_arrow.names:
        return row_count, None
    if pa.types.is_null(parquet_file.schema_arrow.field("modify_date").type):
        return row_count, None
    max_value: Any = None
    for batch in parquet_file.iter_batches(batch_size=262_144, columns=["modify_date"]):
        column = batch.column(0)
        if column.null_count < len(column):
            batch_max = pc.max(column).as_py()  # ty: ignore[unresolved-attribute]
            if batch_max is not None and (max_value is None or batch_max > max_value):
                max_value = batch_max
    if max_value is None:
        return row_count, None
    if isinstance(max_value, datetime):
        return row_count, _format_timestamp(max_value)
    isoformat = getattr(max_value, "isoformat", None)
    return row_count, isoformat() if callable(isoformat) else str(max_value)


def _choose_immutable_key(make_key: Callable[[str], str], sha256: str, occupied: dict[str, str | None]) -> str:
    """Allocate a collision-free immutable key, widening SHA-256 prefix 12 -> 16 -> 64."""
    for prefix_len in (12, 16, 64):
        candidate = make_key(sha256[:prefix_len])
        if candidate not in occupied or occupied[candidate] == sha256:
            return candidate
    raise ValueError(f"Unable to allocate collision-free key for {sha256}")


def _load_prior_manifest(client: Any, bucket: str, spec: _PublishSpec) -> PriorManifest:
    """Load and validate the prior manifest from R2 (404 returns empty; corrupt or 5xx raises)."""
    manifest_key = spec.manifest_key
    context = f"prior manifest {manifest_key}"
    try:
        raw_bytes = client.get_object(Bucket=bucket, Key=manifest_key)["Body"].read()
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code", "") in _NOT_FOUND_CODES:
            return PriorManifest(active={}, retired=[], published_at=None, exists=False)
        raise
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Malformed JSON in {context}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"Invalid {context}: expected JSON object, got {type(parsed).__name__}")
    actual_format = parsed.get("format")
    if actual_format != spec.manifest_format:
        raise ValueError(f"Invalid {context}: expected format {spec.manifest_format!r}, got {actual_format!r}")
    prior_pub = parsed.get("published_at")
    if prior_pub is not None:
        _parse_timestamp(prior_pub, "published_at", context=context)
    scope_field = "remote_prefix" if spec.is_sharded else "table"
    active_field = "agencies" if spec.is_sharded else "current"
    retired_field = "retired" if spec.is_sharded else "history"
    actual_scope = parsed.get(scope_field, spec.name if spec.is_sharded else None)
    if actual_scope != spec.name:
        raise ValueError(f"Invalid {context}: {scope_field} expected {spec.name!r}, got {actual_scope!r}")
    raw_active = parsed.get(active_field)
    if not isinstance(raw_active, dict):
        raise ValueError(f"Invalid {context}: field {active_field!r} must be a dict, got {type(raw_active).__name__}")
    raw_retired = parsed.get(retired_field, [])
    if not isinstance(raw_retired, list):
        raise ValueError(f"Invalid {context}: field {retired_field!r} must be a list, got {type(raw_retired).__name__}")

    def _validate(item: Any, label: str, *, is_active: bool, agency_code: str | None = None) -> dict[str, Any]:
        if not isinstance(item, dict):
            raise ValueError(f"{context} entry {label} must be a dict, got {type(item).__name__}")
        entry_key = item.get("key")
        if not isinstance(entry_key, str) or not spec.key_pattern.fullmatch(entry_key):
            raise ValueError(f"{context} entry {label} key {entry_key!r} is outside expected prefix")
        code = agency_code
        if code is None and spec.is_sharded:
            code = item.get("agency_code")
        if code is not None:
            safe_code = _validate_safe_name(code, "agency_code")
            if not entry_key.startswith(f"{spec.name}/agency_code={safe_code}/"):
                raise ValueError(f"{context} entry {label} key {entry_key!r} mismatches agency_code={safe_code!r}")
        sha = item.get("sha256")
        if (is_active or sha is not None) and (not isinstance(sha, str) or not _SHA256_RE.fullmatch(sha)):
            raise ValueError(f"{context} entry {label} has invalid sha256: {sha!r}")
        fields = ("published_at",) if is_active else ("delete_after", "retired_at", "published_at")
        for field_name in fields:
            if field_name == "delete_after" or item.get(field_name) is not None:
                _parse_timestamp(item.get(field_name), f"{label}.{field_name}", context=context)
        return dict(item)

    active_map = raw_active if spec.is_sharded else {spec.name: raw_active}
    active = {
        item_id: _validate(entry, item_id, is_active=True, agency_code=item_id if spec.is_sharded else None)
        for item_id, entry in active_map.items()
    }
    retired = [_validate(entry, f"{retired_field}[{i}]", is_active=False) for i, entry in enumerate(raw_retired)]
    return PriorManifest(active=active, retired=retired, published_at=prior_pub, exists=True)


def _reconcile_retention(
    entries: Sequence[dict[str, Any]], active_keys: set[str], key_pattern: re.Pattern[str], now_utc: datetime
) -> tuple[list[dict[str, Any]], list[str]]:
    """Deduplicate retired entries, exclude active keys, and split into (kept, expired)."""
    deduped: dict[str, tuple[datetime, dict[str, Any]]] = {}
    for entry in entries:
        key = entry["key"]
        if not isinstance(key, str) or not key_pattern.fullmatch(key):
            raise ValueError(f"Refusing retention entry outside expected prefix: {key!r}")
        if key in active_keys:
            continue
        delete_after = _parse_timestamp(entry["delete_after"], "delete_after")
        if key not in deduped or delete_after > deduped[key][0]:
            deduped[key] = (delete_after, dict(entry))
    kept = sorted(
        (entry for delete_after, entry in deduped.values() if delete_after > now_utc),
        key=lambda entry: (entry["delete_after"], entry["key"]),
    )
    expired = sorted(key for key, (delete_after, _) in deduped.items() if delete_after <= now_utc)
    return kept, expired


@contextmanager
def _writer(client: Any, bucket: str, spec: _PublishSpec) -> Iterator[set[str]]:
    """Hold one writer from the first manifest read through cleanup, including on rollback.

    A conditional manifest write alone would still let an old cleaner delete a file
    after a newer run reactivated it. A stopped writer needs operator recovery.
    """
    key = spec.manifest_key + ".writer"
    try:
        prior = client.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") not in _NOT_FOUND_CODES:
            raise
        pending: set[str] = set()
        condition = {"IfNoneMatch": "*"}
    else:
        state = json.loads(prior["Body"].read())
        if not isinstance(state, dict) or state.get("owner") != "":
            raise RuntimeError(f"Another writer holds {key}. Retry after it finishes.")
        names = state.get("retry")
        if not isinstance(names, list) or not all(isinstance(k, str) and spec.key_pattern.fullmatch(k) for k in names):
            raise ValueError(f"Invalid cleanup list in {key}")
        pending = set(cast(list[str], names))
        condition = {"IfMatch": prior["ETag"]}

    def save(owner: str, **match: str) -> str:
        body = json.dumps({"owner": owner, "retry": sorted(pending)}).encode()
        return client.put_object(Bucket=bucket, Key=key, Body=body, **match)["ETag"]

    tag = save(uuid4().hex, **condition)
    try:
        yield pending
    finally:
        # A retried release must never unlock a subsequent writer.
        save("", IfMatch=tag)


def _alias_matches(client: Any, bucket: str, key: str, sha256: str, size: int) -> bool:
    """Legacy uploads can replace or remove a fixed-name file without changing its manifest."""
    try:
        head = client.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in _NOT_FOUND_CODES:
            return False
        raise
    return head["ContentLength"] == size and head.get("Metadata", {}).get("sha256") == sha256


def _delete_expired_keys(
    client: Any, bucket: str, expired_keys: set[str], key_pattern: re.Pattern[str], active_keys: set[str]
) -> int:
    """Delete expired immutable keys after re-checking prefix and active-key guards."""
    deleted = 0
    for key in sorted(expired_keys):
        if not key_pattern.fullmatch(key):
            raise ValueError(f"Refusing to delete key outside expected prefix: {key!r}")
        if key in active_keys:
            raise ValueError(f"Refusing to delete still-active key: {key!r}")
        try:
            client.delete_object(Bucket=bucket, Key=key)
            deleted += 1
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code", "") not in _NOT_FOUND_CODES:
                logger.warning("Cleanup failed for {}, retry on next publication: {}", key, exc)
                continue
        except BotoCoreError as exc:
            logger.warning("Cleanup failed for {}, retry on next publication: {}", key, exc)
            continue
        expired_keys.remove(key)
    return deleted


def _commit_swap(
    client: Any,
    bucket: str,
    spec: _PublishSpec,
    uploads: Sequence[PendingUpload],
    manifest: dict[str, Any],
    options: PublishOptions,
    ingested_at: str,
) -> None:
    """Check sizes, upload files, commit the manifest and refresh the public URLs."""
    # Step 1a: validate shrink guards once per changed artifact before any upload starts.
    for upload in uploads:
        guard_key = upload.legacy_key if options.write_legacy_alias else upload.immutable_key
        remote_size = r2._get_remote_size(client, bucket, upload.legacy_key) if options.write_legacy_alias else None
        if remote_size is None and upload.prior_entry is not None:
            prior_bytes = upload.prior_entry.get("bytes")
            if isinstance(prior_bytes, int) and not isinstance(prior_bytes, bool):
                remote_size = prior_bytes
            else:
                remote_size = r2._get_remote_size(client, bucket, upload.prior_entry["key"])
        r2._assert_upload_safe(upload.size_bytes, remote_size, guard_key)

    def _upload(upload: PendingUpload, remote_key: str, cache_control: str) -> None:
        r2._upload_file(
            client,
            bucket,
            upload.local_path,
            remote_key,
            ingested_at=ingested_at,
            cache_control=cache_control,
            purge=False,
            extra_metadata={"sha256": upload.sha256},
            check_shrink=False,
        )

    # Step 1b: upload content-addressed immutable objects (edge-cacheable, never purged).
    for upload in uploads:
        if not upload.alias_only:
            _upload(upload, upload.immutable_key, IMMUTABLE_CACHE_CONTROL)

    # Step 2: upload optional legacy aliases, commit manifest, then issue one batched purge.
    keys_to_purge: list[str] = []
    if options.write_legacy_alias:
        for upload in uploads:
            _upload(upload, upload.legacy_key, CONTROL_CACHE_CONTROL)
            keys_to_purge.append(upload.legacy_key)

    body = (json.dumps(manifest, indent=2) + "\n").encode("utf-8")
    client.put_object(
        Bucket=bucket,
        Key=spec.manifest_key,
        Body=body,
        ContentType="application/json",
        CacheControl=CONTROL_CACHE_CONTROL,
        Metadata={"ingested-at": ingested_at},
    )
    keys_to_purge.append(spec.manifest_key)
    public_url = getenv("R2_PUBLIC_URL", "").rstrip("/")
    if public_url:
        r2.purge_urls([f"{public_url}/{key}" for key in keys_to_purge])


def _publish(spec: _PublishSpec, staged_files: dict[str, Path], options: PublishOptions) -> dict[str, Any] | None:
    days = options.retention_days
    if isinstance(days, bool) or not isinstance(days, int) or days < 0:
        raise ValueError(f"retention_days must be a non-negative int, got {days!r}")
    parsed_ingested = _parse_timestamp(options.ingested_at, "ingested_at") if options.ingested_at is not None else None
    if not getenv("R2_ACCESS_KEY_ID"):
        logger.warning("Skipping immutable publish (R2 credentials not configured): {}", spec.name)
        return None

    bucket = getenv("R2_BUCKET_NAME", "spicy-regs")
    client = r2.get_r2_client()
    with _writer(client, bucket, spec) as pending:
        return _publish_locked(client, bucket, spec, staged_files, options, parsed_ingested, pending)


def _publish_locked(
    client: Any,
    bucket: str,
    spec: _PublishSpec,
    staged_files: dict[str, Path],
    options: PublishOptions,
    parsed_ingested: datetime | None,
    pending: set[str],
) -> dict[str, Any]:
    clock = options.now if options.now is not None else (parsed_ingested or datetime.now(timezone.utc))
    now_utc = _ensure_utc(clock)
    now_iso = _format_timestamp(now_utc)
    delete_after_iso = _format_timestamp(now_utc + timedelta(days=options.retention_days))
    metadata_ingested_at = options.ingested_at if options.ingested_at is not None else now_iso

    prior = _load_prior_manifest(client, bucket, spec)

    occupied: dict[str, str | None] = {}
    for item in [*prior.active.values(), *prior.retired]:
        key = item["key"]
        sha = item.get("sha256")
        occupied[key] = sha if key not in occupied or occupied[key] == sha else None

    def _retire(item_id: str, prior_entry: dict[str, Any]) -> dict[str, Any]:
        retired: dict[str, Any] = {
            "key": prior_entry["key"],
            "sha256": prior_entry["sha256"],
            "delete_after": delete_after_iso,
        }
        if spec.is_sharded:
            return {**retired, "agency_code": item_id, "retired_at": now_iso}
        for field_name in ("rows", "bytes"):
            if (value := prior_entry.get(field_name)) is not None:
                retired[field_name] = value
        if (entry_pub := prior_entry.get("published_at") or prior.published_at) is not None:
            retired["published_at"] = entry_pub
        return retired

    uploads: list[PendingUpload] = []
    active: dict[str, dict[str, Any]] = {}
    newly_retired: list[dict[str, Any]] = []
    for item_id, local_path in sorted(staged_files.items()):
        sha256 = sha256_file(local_path)
        size_bytes = local_path.stat().st_size
        prior_entry = prior.active.get(item_id)
        legacy_key = spec.legacy_template.format(item=item_id)
        if prior_entry is not None and prior_entry["sha256"] == sha256:
            immutable_key = prior_entry["key"]
            # An old cleanup race could leave the active manifest pointing to a missing file.
            remote_size = r2._get_remote_size(client, bucket, immutable_key)
            if remote_size is not None and remote_size != size_bytes:
                raise ValueError(f"Unexpected size at immutable key {immutable_key}")
            if remote_size is None or (
                options.write_legacy_alias and not _alias_matches(client, bucket, legacy_key, sha256, size_bytes)
            ):
                uploads.append(
                    PendingUpload(
                        local_path,
                        immutable_key,
                        legacy_key,
                        sha256,
                        size_bytes,
                        prior_entry,
                        alias_only=remote_size is not None,
                    )
                )
            needs_modify = spec.is_sharded and "max_modify_date" not in prior_entry
            rows, scanned_max = _parquet_stats(local_path, include_max_modify_date=needs_modify)
            max_modify_date = scanned_max if needs_modify else prior_entry.get("max_modify_date")
            entry_published_at = prior_entry.get("published_at") or prior.published_at or now_iso
        else:
            immutable_key = _choose_immutable_key(
                lambda prefix, item=item_id: spec.key_template.format(item=item, hash=prefix), sha256, occupied
            )
            occupied[immutable_key] = sha256 if occupied.get(immutable_key, sha256) == sha256 else None
            rows, max_modify_date = _parquet_stats(local_path, include_max_modify_date=spec.is_sharded)
            entry_published_at = now_iso
            uploads.append(PendingUpload(local_path, immutable_key, legacy_key, sha256, size_bytes, prior_entry))
            if prior_entry is not None and prior_entry["key"] != immutable_key:
                newly_retired.append(_retire(item_id, prior_entry))
        entry: dict[str, Any] = {"key": immutable_key, "sha256": sha256, "rows": rows, "bytes": size_bytes}
        if options.write_legacy_alias:
            entry["legacy_key"] = legacy_key
        if spec.is_sharded:
            entry["relative_path"] = immutable_key.removeprefix(f"{spec.name}/")
            entry["max_modify_date"] = max_modify_date
        else:
            entry["published_at"] = entry_published_at
        active[item_id] = entry

    removed_items = sorted(prior.active.keys() - staged_files.keys())
    newly_retired.extend(_retire(item_id, prior.active[item_id]) for item_id in removed_items)

    active_keys = {entry["key"] for entry in active.values()}
    kept, expired = _reconcile_retention([*prior.retired, *newly_retired], active_keys, spec.key_pattern, now_utc)
    dirty = (
        not prior.exists
        or bool(uploads)
        or bool(removed_items)
        or bool(expired)
        or active != prior.active
        or kept != prior.retired
        or options.touch_manifest_on_noop
    )
    published_at = now_iso if dirty else (prior.published_at or now_iso)
    if spec.is_sharded:
        manifest: dict[str, Any] = {
            "format": spec.manifest_format,
            "dataset": "comments_agency",
            "remote_prefix": spec.name,
            "published_at": published_at,
            "total_rows": sum(entry["rows"] for entry in active.values()),
            "agency_count": len(active),
            "agencies": active,
            "retired": kept,
        }
    else:
        manifest = {
            "format": spec.manifest_format,
            "table": spec.name,
            "published_at": published_at,
            "current": active[spec.name],
            "history": kept,
        }

    if dirty:
        _commit_swap(client, bucket, spec, uploads, manifest, options, metadata_ingested_at)

    # Only a committed manifest can retire files. Always retry failed deletes,
    # excluding any key restored by a rollback.
    pending.difference_update(active_keys)
    pending.difference_update(item["key"] for item in kept)
    pending.update(expired)
    deleted = _delete_expired_keys(client, bucket, pending, spec.key_pattern, active_keys)
    logger.info(
        "{} {} (uploaded={}, unchanged={}, deleted={})",
        "Published" if dirty else "Unchanged",
        spec.name,
        len(uploads),
        len(active) - len(uploads),
        deleted,
    )
    return manifest


def publish_agency_shards(
    output_dir: Path,
    agency_files: Sequence[Path],
    *,
    remote_prefix: str = "comments/agency",
    ingested_at: str | None = None,
    write_legacy_alias: bool = True,
    retention_days: int = DEFAULT_RETENTION_DAYS,
    now: datetime | None = None,
) -> ShardManifest | None:
    """Publish per-agency Parquet shards with immutable keys and manifest.

    ``output_dir`` is solely a containment boundary (every path in ``agency_files``
    must resolve inside it); remote keys derive from ``remote_prefix`` and each
    file's ``agency_code=<CODE>`` parent directory. Rejects empty ``agency_files``,
    path escapes, unsafe/duplicate codes, and invalid ``ingested_at``. Returns
    ``None`` when ``R2_ACCESS_KEY_ID`` is unset.
    """
    prefix = remote_prefix.strip("/")
    if not prefix or any(not _SAFE_NAME_RE.fullmatch(segment) for segment in prefix.split("/")):
        raise ValueError(f"Unsafe remote_prefix: {remote_prefix!r}")
    if not agency_files:
        raise ValueError("agency_files must not be empty")
    root = output_dir.resolve()
    staged_files: dict[str, Path] = {}
    for path in map(Path, agency_files):
        if not path.resolve().is_relative_to(root):
            raise ValueError(f"Staged shard escapes output_dir ({root}): {path}")
        parent_name = path.parent.name
        if not parent_name.startswith("agency_code="):
            raise ValueError(f"Staged shard parent directory must start with 'agency_code=': {path}")
        agency_code = _validate_safe_name(parent_name.removeprefix("agency_code="), "agency_code")
        if agency_code in staged_files:
            raise ValueError(f"Duplicate staged shard for agency_code={agency_code!r}")
        staged_files[agency_code] = path
    options = PublishOptions(
        ingested_at=ingested_at, write_legacy_alias=write_legacy_alias, retention_days=retention_days, now=now
    )
    return cast(ShardManifest | None, _publish(_make_spec(prefix, is_sharded=True), staged_files, options))


def publish_table_generation(
    local_path: Path,
    table_name: str,
    *,
    ingested_at: str | None = None,
    write_legacy_alias: bool = True,
    retention_days: int = DEFAULT_RETENTION_DAYS,
    touch_manifest_on_noop: bool = False,
    now: datetime | None = None,
) -> TableManifest | None:
    """Publish a single Parquet table as an immutable generation + manifest.

    Skips uploads when the local SHA-256 matches ``current.sha256``. Set
    ``touch_manifest_on_noop`` to bump top-level ``published_at`` without
    re-uploading unchanged bytes. Always validates ``ingested_at`` as ISO-8601;
    ``now`` overrides the manifest/retention clock. Returns ``None`` if unset.
    """
    safe_table = _validate_safe_name(table_name, "table_name")
    options = PublishOptions(
        ingested_at=ingested_at,
        write_legacy_alias=write_legacy_alias,
        retention_days=retention_days,
        touch_manifest_on_noop=touch_manifest_on_noop,
        now=now,
    )
    return cast(
        TableManifest | None, _publish(_make_spec(safe_table, is_sharded=False), {safe_table: local_path}, options)
    )
