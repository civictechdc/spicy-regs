"""Tests for content-addressed immutable Parquet publishing and SHA-256 manifests."""

from __future__ import annotations

import hashlib
import io
import json
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, ClassVar

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError

from spicy_regs.pipelines.rollups.base import RollupPipeline
from spicy_regs.sources import immutable_publish, r2

_BASE_TIME = datetime(2026, 12, 1, tzinfo=timezone.utc)
_PUBLIC_URL = "https://data.test"


def _write_parquet(path: Path, rows: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path, compression="zstd")
    return path


def _table_manifest_bytes(
    table: str,
    key: str,
    sha256: str,
    *,
    size_bytes: int | None = 100,
    history: list[dict[str, Any]] | None = None,
) -> bytes:
    current: dict[str, Any] = {"key": key, "sha256": sha256, "published_at": "2026-12-01T00:00:00Z"}
    if size_bytes is not None:
        current["bytes"] = size_bytes
    payload = {
        "format": immutable_publish.TABLE_MANIFEST_FORMAT,
        "table": table,
        "published_at": "2026-12-01T00:00:00Z",
        "current": current,
        "history": history or [],
    }
    return json.dumps(payload).encode("utf-8")


class _FakeR2Client:
    def __init__(self, initial: dict[str, bytes] | None = None) -> None:
        self.objects: dict[str, bytes] = dict(initial or {})
        self.metadata: dict[str, dict[str, Any]] = {}
        self.events: list[tuple[str, Any]] = []
        self.head_keys: list[str] = []
        self.purge_batches: list[list[str]] = []
        self.client_creations = 0
        self.fail_put_key: str | None = None
        self.get_error_code: str | None = None
        self.delete_error_code: str | None = None

    def head_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        self.head_keys.append(Key)
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadObject")
        return {"ContentLength": len(self.objects[Key]), "Metadata": self.metadata.get(Key, {}).get("Metadata", {})}

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        if self.get_error_code or Key not in self.objects:
            code = self.get_error_code or "NoSuchKey"
            raise ClientError({"Error": {"Code": code, "Message": code}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key]), "ETag": self._etag(Key)}

    def _etag(self, key: str) -> str:
        return '"' + hashlib.sha256(self.objects[key]).hexdigest() + '"'

    def upload_file(self, local_path: str, Bucket: str, Key: str, ExtraArgs: dict[str, Any] | None = None) -> None:
        self.events.append(("upload", Key))
        self.objects[Key] = Path(local_path).read_bytes()
        self.metadata[Key] = dict(ExtraArgs or {})

    def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs: Any) -> dict[str, str]:
        if Key.endswith(".writer"):
            assert ("IfMatch" in kwargs) != ("IfNoneMatch" in kwargs)
            if (Key in self.objects and kwargs.get("IfMatch") != self._etag(Key)) or (
                Key not in self.objects and kwargs.get("IfNoneMatch") != "*"
            ):
                raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
            self.objects[Key] = Body
            return {"ETag": self._etag(Key)}
        self.events.append(("put_manifest", Key))
        if self.fail_put_key == Key:
            raise RuntimeError(f"Injected put failure for {Key}")
        self.objects[Key] = Body
        self.metadata[Key] = kwargs
        return {"ETag": self._etag(Key)}

    def delete_object(self, Bucket: str, Key: str) -> None:
        self.events.append(("delete", Key))
        if self.delete_error_code:
            raise ClientError({"Error": {"Code": self.delete_error_code, "Message": "err"}}, "DeleteObject")
        self.objects.pop(Key, None)


def _wire_r2(monkeypatch: pytest.MonkeyPatch, initial: dict[str, bytes] | None = None) -> _FakeR2Client:
    fake = _FakeR2Client(initial)
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "test-key")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "test-secret")
    monkeypatch.setenv("R2_PUBLIC_URL", _PUBLIC_URL)

    def _get_client() -> _FakeR2Client:
        fake.client_creations += 1
        return fake

    def _purge(urls: list[str]) -> None:
        batch = list(urls)
        fake.purge_batches.append(batch)
        fake.events.append(("purge", batch))

    monkeypatch.setattr(r2, "get_r2_client", _get_client)
    monkeypatch.setattr(r2, "purge_urls", _purge)
    return fake


def test_agency_shards_initial_publish_reuses_client_and_batches_purges(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = _wire_r2(monkeypatch)
    epa_legacy = "comments/agency/agency_code=EPA/part-0.parquet"
    fda_legacy = "comments/agency/agency_code=FDA/part-0.parquet"
    manifest_key = "comments/agency/manifest.json"
    epa = _write_parquet(tmp_path / epa_legacy, [{"id": "1", "modify_date": "2026-12-06"}])
    fda = _write_parquet(tmp_path / fda_legacy, [{"id": "2", "modify_date": "2026-12-05"}])

    manifest = immutable_publish.publish_agency_shards(tmp_path, [epa, fda], now=_BASE_TIME)

    assert manifest is not None
    assert manifest["format"] == immutable_publish.SHARD_MANIFEST_FORMAT
    assert manifest["total_rows"] == 2
    assert manifest["agency_count"] == 2
    epa_key = manifest["agencies"]["EPA"]["key"]
    assert manifest["agencies"]["EPA"]["legacy_key"] == epa_legacy
    assert manifest["agencies"]["EPA"]["relative_path"] == epa_key.removeprefix("comments/agency/")
    assert fake.metadata[epa_key]["CacheControl"] == immutable_publish.IMMUTABLE_CACHE_CONTROL
    assert fake.metadata[epa_legacy]["CacheControl"] == immutable_publish.CONTROL_CACHE_CONTROL
    assert fake.metadata[manifest_key]["CacheControl"] == immutable_publish.CONTROL_CACHE_CONTROL
    assert fake.client_creations == 1
    assert fake.head_keys == [epa_legacy, fda_legacy]
    assert fake.purge_batches == [
        [f"{_PUBLIC_URL}/{epa_legacy}", f"{_PUBLIC_URL}/{fda_legacy}", f"{_PUBLIC_URL}/{manifest_key}"]
    ]


def test_agency_shards_noop_and_metadata_backfill(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _wire_r2(monkeypatch)
    epa = _write_parquet(
        tmp_path / "comments/agency/agency_code=EPA/part-0.parquet", [{"id": "1", "modify_date": "2026-12-06"}]
    )

    assert immutable_publish.publish_agency_shards(tmp_path, [epa], now=_BASE_TIME) is not None
    fake.events.clear()

    assert immutable_publish.publish_agency_shards(tmp_path, [epa], now=_BASE_TIME + timedelta(days=1)) is not None
    assert fake.events == []

    # Strip max_modify_date from stored manifest; unchanged shard should backfill it without re-uploading Parquet.
    stored = json.loads(fake.objects["comments/agency/manifest.json"])
    del stored["agencies"]["EPA"]["max_modify_date"]
    fake.objects["comments/agency/manifest.json"] = json.dumps(stored).encode("utf-8")

    backfilled = immutable_publish.publish_agency_shards(tmp_path, [epa], now=_BASE_TIME + timedelta(days=2))
    assert backfilled is not None
    assert backfilled["agencies"]["EPA"]["max_modify_date"] == "2026-12-06"
    assert [op for op, _ in fake.events] == ["put_manifest", "purge"]


def test_agency_shards_partial_update_retirement_and_deferred_gc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = _wire_r2(monkeypatch)
    epa_legacy = "comments/agency/agency_code=EPA/part-0.parquet"
    manifest_key = "comments/agency/manifest.json"
    epa = _write_parquet(tmp_path / epa_legacy, [{"id": "1", "modify_date": "2026-12-06"}])
    fda = _write_parquet(
        tmp_path / "comments/agency/agency_code=FDA/part-0.parquet", [{"id": "2", "modify_date": "2026-12-05"}]
    )

    first = immutable_publish.publish_agency_shards(tmp_path, [epa, fda], now=_BASE_TIME)
    assert first is not None
    epa_v1 = first["agencies"]["EPA"]["key"]
    fda_v1 = first["agencies"]["FDA"]["key"]

    fake.events.clear()
    _write_parquet(epa, [{"id": "1", "modify_date": "2026-12-06"}, {"id": "3", "modify_date": "2026-12-08"}])
    updated = immutable_publish.publish_agency_shards(tmp_path, [epa], now=_BASE_TIME + timedelta(days=2))
    assert updated is not None
    assert updated["agencies"]["EPA"]["max_modify_date"] == "2026-12-08"
    assert [arg for op, arg in fake.events if op == "upload"] == [updated["agencies"]["EPA"]["key"], epa_legacy]
    assert {entry["key"] for entry in updated["retired"]} == {epa_v1, fda_v1}

    fake.events.clear()
    immutable_publish.publish_agency_shards(tmp_path, [epa], now=_BASE_TIME + timedelta(days=9))
    assert fake.events[:2] == [("put_manifest", manifest_key), ("purge", [f"{_PUBLIC_URL}/{manifest_key}"])]
    assert sorted(arg for op, arg in fake.events if op == "delete") == sorted([epa_v1, fda_v1])


def test_agency_shards_rollback_preserves_reactivated_key(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _wire_r2(monkeypatch)
    epa = _write_parquet(tmp_path / "comments/agency/agency_code=EPA/part-0.parquet", [{"id": "v1"}])

    first = immutable_publish.publish_agency_shards(tmp_path, [epa], now=_BASE_TIME, retention_days=7)
    assert first is not None
    v1_key = first["agencies"]["EPA"]["key"]

    _write_parquet(epa, [{"id": "v2"}])
    immutable_publish.publish_agency_shards(tmp_path, [epa], now=_BASE_TIME + timedelta(days=1), retention_days=7)

    _write_parquet(epa, [{"id": "v1"}])
    rolled_back = immutable_publish.publish_agency_shards(
        tmp_path, [epa], now=_BASE_TIME + timedelta(days=9), retention_days=7
    )
    assert rolled_back is not None
    assert rolled_back["agencies"]["EPA"]["key"] == v1_key
    assert v1_key in fake.objects


def test_table_generation_collision_widening_and_commit_order(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    publish_time = datetime(2026, 12, 7, 12, tzinfo=timezone.utc)
    local_file = _write_parquet(tmp_path / "fcc.parquet", [{"id": "v1"}])
    sha = immutable_publish.sha256_file(local_file)
    other_12 = sha[:12] + ("0" if sha[12] != "0" else "1") + "a" * 51
    other_16 = sha[:16] + ("0" if sha[16] != "0" else "1") + "b" * 47
    key_12 = f"generations/fcc/fcc-{sha[:12]}.parquet"
    key_16 = f"generations/fcc/fcc-{sha[:16]}.parquet"
    manifest_key = "generations/fcc/manifest.json"
    history = [{"key": key_16, "sha256": other_16, "delete_after": "2026-12-05T00:00:00Z"}]
    initial = {
        manifest_key: _table_manifest_bytes("fcc", key_12, other_12, history=history),
        key_12: b"old",
        key_16: b"expired",
        "fcc.parquet": b"old",
    }
    fake = _wire_r2(monkeypatch, initial)

    manifest = immutable_publish.publish_table_generation(local_file, "fcc", now=publish_time)
    assert manifest is not None
    expected_key = f"generations/fcc/fcc-{sha}.parquet"
    assert manifest["current"]["key"] == expected_key
    assert fake.events == [
        ("upload", expected_key),
        ("upload", "fcc.parquet"),
        ("put_manifest", manifest_key),
        ("purge", [f"{_PUBLIC_URL}/fcc.parquet", f"{_PUBLIC_URL}/{manifest_key}"]),
        ("delete", key_16),
    ]


def test_table_generation_noop_and_heartbeat_touch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _wire_r2(monkeypatch)
    local_file = _write_parquet(tmp_path / "comments.parquet", [{"id": "v1"}])
    t0 = datetime(2026, 12, 7, 12, tzinfo=timezone.utc)

    immutable_publish.publish_table_generation(local_file, "comments", now=t0)
    fake.events.clear()

    immutable_publish.publish_table_generation(local_file, "comments", now=t0 + timedelta(hours=2))
    assert fake.events == []

    touched = immutable_publish.publish_table_generation(
        local_file, "comments", now=t0 + timedelta(days=1), touch_manifest_on_noop=True
    )
    assert touched is not None
    assert [op for op, _ in fake.events] == ["put_manifest", "purge"]
    assert touched["published_at"] == "2026-12-08T12:00:00Z"
    assert touched["current"]["published_at"] == "2026-12-07T12:00:00Z"


@pytest.mark.parametrize("during", ["commit", "cleanup"])
def test_concurrent_writer_cannot_overwrite_or_reactivate_during_cleanup(tmp_path, monkeypatch, during):
    store = _wire_r2(monkeypatch)
    files = [_write_parquet(tmp_path / x / "comments.parquet", [{"id": x}]) for x in "abc"]

    def publish(i, day):
        return immutable_publish.publish_table_generation(
            files[i], "comments", now=_BASE_TIME + timedelta(days=day), retention_days=1
        )

    first = publish(0, 0)["current"]["key"]
    publish(1, 1)
    operation = "put_object" if during == "commit" else "delete_object"
    original = getattr(store, operation)
    attempts = []

    def conflict(**kwargs):
        if not kwargs["Key"].endswith(".writer"):
            monkeypatch.setattr(store, operation, original)
            with pytest.raises(RuntimeError, match="writer"):
                publish(0, 5)
            attempts.append(kwargs["Key"])
        return original(**kwargs)

    monkeypatch.setattr(store, operation, conflict)
    latest = publish(2, 4)
    assert len(attempts) == 1
    assert store.objects[latest["current"]["key"]] == store.objects["comments.parquet"] == files[2].read_bytes()
    assert first not in store.objects
    assert publish(0, 5)["current"]["key"] == first
    assert store.objects[first] == files[0].read_bytes()


@pytest.mark.parametrize("rollback", [False, True])
def test_cleanup_failure_does_not_fail_commit_and_retries_safely(tmp_path, monkeypatch, rollback):
    store = _wire_r2(monkeypatch)
    files = [_write_parquet(tmp_path / x / "comments.parquet", [{"id": x}]) for x in "ab"]

    def publish(i):
        return immutable_publish.publish_table_generation(files[i], "comments", now=_BASE_TIME, retention_days=0)

    first = publish(0)["current"]["key"]
    store.delete_error_code = "InternalError"
    current = publish(1)["current"]["key"]
    assert store.objects[current] == files[1].read_bytes()
    assert first in store.objects
    store.delete_error_code = None
    publish(0 if rollback else 1)
    assert (first in store.objects) == rollback
    store.events.clear()
    publish(0 if rollback else 1)
    assert store.events == []


def test_unchanged_generation_repairs_overwritten_legacy_file(tmp_path, monkeypatch):
    store = _wire_r2(monkeypatch)
    path = _write_parquet(tmp_path / "comments.parquet", [{"id": "real"}])
    immutable_publish.publish_table_generation(path, "comments", now=_BASE_TIME)
    store.objects["comments.parquet"] = b"x" * path.stat().st_size
    store.metadata.pop("comments.parquet")
    store.events.clear()
    immutable_publish.publish_table_generation(path, "comments", now=_BASE_TIME)
    assert store.objects["comments.parquet"] == path.read_bytes()
    assert [key for action, key in store.events if action == "upload"] == ["comments.parquet"]


def test_failed_manifest_cannot_shorten_retention_on_retry(tmp_path, monkeypatch):
    store = _wire_r2(monkeypatch)
    files = [_write_parquet(tmp_path / x / "comments.parquet", [{"id": x}]) for x in "ab"]
    original = immutable_publish.publish_table_generation(files[0], "comments", now=_BASE_TIME)
    assert original is not None
    key = original["current"]["key"]
    store.fail_put_key = "generations/comments/manifest.json"
    with pytest.raises(RuntimeError, match="Injected put failure"):
        immutable_publish.publish_table_generation(files[1], "comments", now=_BASE_TIME, retention_days=0)
    store.fail_put_key = None
    latest = immutable_publish.publish_table_generation(files[1], "comments", now=_BASE_TIME, retention_days=7)
    assert latest is not None
    assert [entry["key"] for entry in latest["history"]] == [key]
    assert store.objects[key] == files[0].read_bytes()


def test_missing_active_file_is_restored_without_changing_its_key(tmp_path, monkeypatch):
    store = _wire_r2(monkeypatch)
    path = _write_parquet(tmp_path / "comments.parquet", [{"id": "real"}])
    result = immutable_publish.publish_table_generation(path, "comments", now=_BASE_TIME)
    assert result is not None
    key = result["current"]["key"]
    del store.objects[key]
    immutable_publish.publish_table_generation(path, "comments", now=_BASE_TIME)
    assert store.objects[key] == path.read_bytes()
    store.objects[key] = b"wrong size"
    with pytest.raises(ValueError, match="Unexpected size"):
        immutable_publish.publish_table_generation(path, "comments", now=_BASE_TIME)


def test_racing_initial_claim_and_stale_release_cannot_take_ownership(monkeypatch):
    store = _wire_r2(monkeypatch)
    spec = immutable_publish._make_spec("comments", is_sharded=False)
    key = spec.manifest_key + ".writer"
    original = store.put_object

    def race(**kwargs):
        store.objects[key] = b'{"owner":"other","retry":[]}'
        return original(**kwargs)

    monkeypatch.setattr(store, "put_object", race)
    with pytest.raises(ClientError, match="PreconditionFailed"), immutable_publish._writer(store, "bucket", spec):
        pytest.fail("A competing first writer already owns the file")
    assert json.loads(store.objects.pop(key))["owner"] == "other"

    monkeypatch.setattr(store, "put_object", original)
    with pytest.raises(ClientError, match="PreconditionFailed"), immutable_publish._writer(store, "bucket", spec):
        store.objects[key] = b'{"owner":"new","retry":[]}'
    assert json.loads(store.objects[key])["owner"] == "new"


def test_manifest_put_failure_aborts_expired_deletion(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    local_file = _write_parquet(tmp_path / "fcc.parquet", [{"id": "v2"}])
    expired_key = "generations/fcc/fcc-111111111111.parquet"
    manifest_key = "generations/fcc/manifest.json"
    history = [{"key": expired_key, "sha256": "1" * 64, "delete_after": "2026-12-01T00:00:00Z"}]
    initial = {
        manifest_key: _table_manifest_bytes(
            "fcc", "generations/fcc/fcc-000000000000.parquet", "0" * 64, history=history
        ),
        expired_key: b"expired",
    }
    fake = _wire_r2(monkeypatch, initial)
    fake.fail_put_key = manifest_key

    with pytest.raises(RuntimeError, match="Injected put failure"):
        immutable_publish.publish_table_generation(local_file, "fcc", now=_BASE_TIME + timedelta(days=5))

    assert expired_key in fake.objects
    assert not any(op == "delete" for op, _ in fake.events)


def test_shrink_guard_blocks_agency_publish_before_any_upload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    epa_legacy = "comments/agency/agency_code=EPA/part-0.parquet"
    tiny_epa = _write_parquet(tmp_path / epa_legacy, [{"id": "tiny"}])
    ok_fda = _write_parquet(tmp_path / "comments/agency/agency_code=FDA/part-0.parquet", [{"id": "ok"}])
    fake = _wire_r2(monkeypatch, {epa_legacy: b"x" * 10_000_000})

    with pytest.raises(RuntimeError, match="shrink"):
        immutable_publish.publish_agency_shards(tmp_path, [tiny_epa, ok_fda], now=_BASE_TIME)
    assert fake.events == []


def test_write_legacy_alias_false_shrink_guard_and_omits_legacy_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    local_file = _write_parquet(tmp_path / "stats.parquet", [{"id": "small"}])
    prior_key = "generations/stats/stats-001122334455.parquet"
    manifest_key = "generations/stats/manifest.json"

    # Prior manifest bytes=10MB triggers shrink guard without HEADing legacy key.
    fake_bytes = _wire_r2(
        monkeypatch,
        {
            manifest_key: _table_manifest_bytes("stats", prior_key, "0" * 64, size_bytes=10_000_000),
            "stats.parquet": b"x" * 100,
        },
    )
    with pytest.raises(RuntimeError, match="shrink"):
        immutable_publish.publish_table_generation(local_file, "stats", write_legacy_alias=False, now=_BASE_TIME)
    assert "stats.parquet" not in fake_bytes.head_keys
    assert fake_bytes.events == []

    # Prior manifest omitting bytes falls back to HEADing prior_key so shrink guard is never bypassed.
    fake_head = _wire_r2(
        monkeypatch,
        {
            manifest_key: _table_manifest_bytes("stats", prior_key, "0" * 64, size_bytes=None),
            prior_key: b"x" * 10_000_000,
        },
    )
    with pytest.raises(RuntimeError, match="shrink"):
        immutable_publish.publish_table_generation(local_file, "stats", write_legacy_alias=False, now=_BASE_TIME)
    assert fake_head.head_keys == [prior_key]
    assert fake_head.events == []

    # Safe size succeeds without HEADing legacy key and omits legacy_key from manifest.
    fake_ok = _wire_r2(
        monkeypatch,
        {
            manifest_key: _table_manifest_bytes("stats", prior_key, "0" * 64, size_bytes=local_file.stat().st_size),
            "stats.parquet": b"x" * 10_000_000,
        },
    )
    manifest = immutable_publish.publish_table_generation(local_file, "stats", write_legacy_alias=False, now=_BASE_TIME)
    assert manifest is not None
    assert "legacy_key" not in manifest["current"]
    assert "stats.parquet" not in fake_ok.head_keys
    assert [op for op, _ in fake_ok.events] == ["upload", "put_manifest", "purge"]


def test_missing_r2_credentials_returns_none(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("R2_ACCESS_KEY_ID", raising=False)
    monkeypatch.setattr(r2, "get_r2_client", lambda: pytest.fail("should not create R2 client without creds"))
    shard = _write_parquet(tmp_path / "comments/agency/agency_code=EPA/part-0.parquet", [{"id": "1"}])
    table = _write_parquet(tmp_path / "dockets.parquet", [{"id": "1"}])

    assert immutable_publish.publish_agency_shards(tmp_path, [shard], now=_BASE_TIME) is None
    assert immutable_publish.publish_table_generation(table, "dockets", now=_BASE_TIME) is None


def test_retention_days_validation_and_zero_day_immediate_expiry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = _wire_r2(monkeypatch)
    table = _write_parquet(tmp_path / "dockets.parquet", [{"id": "v1"}])

    for bad_days in (-1, True):
        with pytest.raises(ValueError, match="retention_days"):
            immutable_publish.publish_table_generation(table, "dockets", retention_days=bad_days, now=_BASE_TIME)

    first = immutable_publish.publish_table_generation(table, "dockets", retention_days=0, now=_BASE_TIME)
    assert first is not None
    v1_key = first["current"]["key"]

    _write_parquet(table, [{"id": "v2"}])
    second = immutable_publish.publish_table_generation(table, "dockets", retention_days=0, now=_BASE_TIME)
    assert second is not None
    assert second["history"] == []
    assert v1_key not in fake.objects


def test_ingested_at_is_always_validated(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _wire_r2(monkeypatch)
    table = _write_parquet(tmp_path / "dockets.parquet", [{"id": "1"}])

    with pytest.raises(ValueError, match="ingested_at"):
        immutable_publish.publish_table_generation(table, "dockets", ingested_at="")
    with pytest.raises(ValueError, match="ingested_at"):
        immutable_publish.publish_table_generation(table, "dockets", ingested_at="not-a-timestamp", now=_BASE_TIME)


def test_input_validation_for_shards_and_tables(tmp_path: Path) -> None:
    sample = _write_parquet(tmp_path / "sample.parquet", [{"id": 1}])
    for bad_name in ("../etc", "a/b", ""):
        with pytest.raises(ValueError, match="table_name"):
            immutable_publish.publish_table_generation(sample, bad_name)

    with pytest.raises(ValueError, match="agency_files must not be empty"):
        immutable_publish.publish_agency_shards(tmp_path, [])

    valid_shard = _write_parquet(tmp_path / "comments/agency/agency_code=EPA/part-0.parquet", [{"id": 1}])
    for bad_prefix in ("", "../escape", "comments//agency"):
        with pytest.raises(ValueError, match="remote_prefix"):
            immutable_publish.publish_agency_shards(tmp_path, [valid_shard], remote_prefix=bad_prefix)

    with pytest.raises(ValueError, match="escapes output_dir"):
        immutable_publish.publish_agency_shards(tmp_path / "scoped", [valid_shard])

    bad_parent = _write_parquet(tmp_path / "comments/agency/EPA/part-0.parquet", [{"id": 1}])
    with pytest.raises(ValueError, match="agency_code="):
        immutable_publish.publish_agency_shards(tmp_path, [bad_parent])

    bad_code = _write_parquet(tmp_path / "comments/agency/agency_code=BAD!CODE/part-0.parquet", [{"id": 1}])
    with pytest.raises(ValueError, match="agency_code"):
        immutable_publish.publish_agency_shards(tmp_path, [bad_code])

    dup_shard = _write_parquet(tmp_path / "other/agency_code=EPA/part-0.parquet", [{"id": 2}])
    with pytest.raises(ValueError, match="Duplicate"):
        immutable_publish.publish_agency_shards(tmp_path, [valid_shard, dup_shard])


def test_prior_manifest_fail_closed_validation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    sample = _write_parquet(tmp_path / "dockets.parquet", [{"id": 1}])
    valid_key = "generations/dockets/dockets-0123456789ab.parquet"
    valid_sha = "a" * 64
    base_doc = {
        "format": immutable_publish.TABLE_MANIFEST_FORMAT,
        "table": "dockets",
        "published_at": "2026-12-01T00:00:00Z",
        "current": {"key": valid_key, "sha256": valid_sha, "published_at": "2026-12-01T00:00:00Z"},
        "history": [],
    }
    cases = [
        (b"{bad", "Malformed JSON"),
        (b"[]", "expected JSON object"),
        (json.dumps({**base_doc, "format": "wrong/1"}).encode(), "expected format"),
        (json.dumps({**base_doc, "table": "other"}).encode(), "table expected"),
        (json.dumps({**base_doc, "published_at": "not-a-date"}).encode(), "published_at"),
        (json.dumps({**base_doc, "current": "bad"}).encode(), "must be a dict"),
        (json.dumps({**base_doc, "history": {}}).encode(), "must be a list"),
        (
            json.dumps({**base_doc, "current": {"key": "dockets.parquet", "sha256": valid_sha}}).encode(),
            "outside expected prefix",
        ),
        (json.dumps({**base_doc, "current": {"key": valid_key, "sha256": "short"}}).encode(), "invalid sha256"),
        (
            json.dumps(
                {**base_doc, "history": [{"key": valid_key, "sha256": valid_sha, "delete_after": "bad"}]}
            ).encode(),
            "delete_after",
        ),
    ]
    for raw, pattern in cases:
        fake = _wire_r2(monkeypatch, {"generations/dockets/manifest.json": raw})
        with pytest.raises(ValueError, match=pattern):
            immutable_publish.publish_table_generation(sample, "dockets", now=_BASE_TIME)
        assert fake.events == []

    shard = _write_parquet(tmp_path / "comments/agency/agency_code=EPA/part-0.parquet", [{"id": 1}])
    bad_shard = {
        "format": immutable_publish.SHARD_MANIFEST_FORMAT,
        "remote_prefix": "comments/agency",
        "agencies": {"EPA": {"key": "comments/agency/agency_code=FDA/part-0123456789ab.parquet", "sha256": valid_sha}},
        "retired": [],
    }
    fake_shard = _wire_r2(monkeypatch, {"comments/agency/manifest.json": json.dumps(bad_shard).encode()})
    with pytest.raises(ValueError, match="mismatches agency_code='EPA'"):
        immutable_publish.publish_agency_shards(tmp_path, [shard], now=_BASE_TIME)
    assert fake_shard.events == []

    fake_err = _wire_r2(monkeypatch)
    fake_err.get_error_code = "InternalError"
    with pytest.raises(ClientError):
        immutable_publish.publish_table_generation(sample, "dockets", now=_BASE_TIME)


def test_delete_expired_keys_guards_and_error_handling() -> None:
    pattern = re.compile(r"\Agenerations/dockets/dockets-[0-9a-f]{12,64}\.parquet\Z")
    active_key = "generations/dockets/dockets-0123456789ab.parquet"
    fake = _FakeR2Client({active_key: b"data"})

    with pytest.raises(ValueError, match="outside expected prefix"):
        immutable_publish._delete_expired_keys(fake, "bucket", {"dockets.parquet"}, pattern, set())
    with pytest.raises(ValueError, match="still-active"):
        immutable_publish._delete_expired_keys(fake, "bucket", {active_key}, pattern, {active_key})

    fake.delete_error_code = "NoSuchKey"
    pending = {active_key}
    assert immutable_publish._delete_expired_keys(fake, "bucket", pending, pattern, set()) == 0
    assert not pending

    fake.delete_error_code = "InternalError"
    pending = {active_key}
    assert immutable_publish._delete_expired_keys(fake, "bucket", pending, pattern, set()) == 0
    assert pending == {active_key}


def test_parquet_stats_handles_nulls_and_temporal_types(tmp_path: Path) -> None:
    null_tables = [
        ("empty.parquet", pa.table({"id": pa.array([], pa.string()), "modify_date": pa.array([], pa.string())})),
        ("all_null.parquet", pa.table({"id": ["1"], "modify_date": pa.array([None], pa.string())})),
        ("null_type.parquet", pa.table({"id": ["1"], "modify_date": pa.array([None], pa.null())})),
        ("no_col.parquet", pa.table({"id": ["1"]})),
    ]
    for filename, table in null_tables:
        pq.write_table(table, tmp_path / filename)
        assert immutable_publish._parquet_stats(tmp_path / filename, include_max_modify_date=True)[1] is None

    ts_col = pa.array(
        [datetime(2026, 11, 1, 5, 30, tzinfo=timezone.utc), datetime(2026, 12, 3, 8, 15, tzinfo=timezone.utc)],
        type=pa.timestamp("us", tz="UTC"),
    )
    pq.write_table(pa.table({"modify_date": ts_col}), tmp_path / "ts.parquet")
    assert immutable_publish._parquet_stats(tmp_path / "ts.parquet", include_max_modify_date=True) == (
        2,
        "2026-12-03T08:15:00Z",
    )

    date_col = pa.array([date(2026, 10, 1), date(2026, 12, 5)], type=pa.date32())
    pq.write_table(pa.table({"modify_date": date_col}), tmp_path / "dates.parquet")
    assert immutable_publish._parquet_stats(tmp_path / "dates.parquet", include_max_modify_date=True) == (
        2,
        "2026-12-05",
    )


def test_rollup_pipeline_routes_parquet_and_non_parquet(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    routed: list[tuple[str, str]] = []
    monkeypatch.setattr(
        immutable_publish,
        "publish_table_generation",
        lambda _p, table_name, **_kw: routed.append(("generation", table_name)),
    )
    monkeypatch.setattr(r2, "upload_file", lambda _p, remote_key=None, **_kw: routed.append(("raw", str(remote_key))))

    class _DummyRollup(RollupPipeline):
        name: ClassVar[str] = "dummy"
        output: ClassVar[str] = ""

        def build(self, output_dir: Path) -> Path:
            target = output_dir / self.output
            if self.output.endswith(".parquet"):
                return _write_parquet(target, [{"id": 1}])
            target.write_bytes(b"gz")
            return target

    for output_name in ("fcc_filings.parquet", "docket_search.json.gz"):
        _DummyRollup.output = output_name
        _DummyRollup(output_dir=tmp_path, skip_upload=False).run()
    assert routed == [("generation", "fcc_filings"), ("raw", "docket_search.json.gz")]
