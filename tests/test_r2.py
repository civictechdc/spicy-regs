"""Tests for the R2 storage connector (sources/r2.py)."""

from email.utils import formatdate
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import spicy_regs.sources.r2 as r2
from spicy_regs.transforms import partition_comments
from spicy_regs.transforms.build_docket_daily_comment_volume import build_mirror_counts


def test_download_delegates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list = []
    monkeypatch.setattr(r2, "download_from_r2", lambda key, path: calls.append((key, path)) or True)

    assert r2.download("manifest.parquet", tmp_path / "manifest.parquet") is True
    assert calls == [("manifest.parquet", tmp_path / "manifest.parquet")]


def test_upload_dataset_uploads_existing_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """upload_dataset publishes the existing {type}.parquet files (+ manifest)."""
    (tmp_path / "dockets.parquet").write_bytes(b"d")
    (tmp_path / "documents.parquet").write_bytes(b"x")
    (tmp_path / "manifest.parquet").write_bytes(b"m")
    # comments.parquet intentionally absent — it's published as partitions.

    uploaded: list[Path] = []
    monkeypatch.setattr(r2, "upload_file", lambda p, remote_key=None: uploaded.append(p))

    r2.upload_dataset(tmp_path, ["dockets", "documents", "comments"])

    assert set(uploaded) == {
        tmp_path / "dockets.parquet",
        tmp_path / "documents.parquet",
        tmp_path / "manifest.parquet",
    }


class _CommentsStore:
    """Tiny mutable aliases. Only the test can restore a retained copy."""

    def __init__(self):
        self.objects = {}
        self.writes = []
        self.interrupt = None
        self.lose_acknowledgment = False

    def head_object(self, *, Bucket, Key):
        from botocore.exceptions import ClientError

        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        data, metadata = self.objects[Key]
        return {"ETag": sha256(data).hexdigest(), "ContentLength": len(data), "Metadata": metadata}

    def get_object(self, *, Bucket, Key):
        return {**self.head_object(Bucket=Bucket, Key=Key), "Body": BytesIO(self.objects[Key][0])}

    def upload_file(self, path, bucket, key, ExtraArgs):
        if key == self.interrupt:
            raise OSError("interrupted")
        self.objects[key] = Path(path).read_bytes(), ExtraArgs["Metadata"]
        self.writes.append(key)

    def put_object(self, *, Bucket, Key, Body, IfMatch, Metadata, **kwargs):
        if self.head_object(Bucket=Bucket, Key=Key)["ETag"] != IfMatch:
            raise RuntimeError("index conflict")
        self.objects[Key] = Body, Metadata
        self.writes.append(Key)
        if self.lose_acknowledgment:
            raise OSError("ack lost")
        return {"ETag": sha256(Body).hexdigest()}


@pytest.fixture
def comments_store(tmp_path, monkeypatch):
    _upload_env(monkeypatch)
    monkeypatch.setenv("R2_ENDPOINT", "https://example.org")
    monkeypatch.setenv("COMMENTS_MIRROR_DAILY", "true")
    monkeypatch.setenv("R2_ALLOW_SHRINK", "1")
    store = _CommentsStore()
    monkeypatch.setattr(r2, "get_r2_client", lambda: store)
    monkeypatch.setattr(r2, "purge_urls", lambda *_: None)
    initial = tmp_path / "initial.parquet"
    pq.write_table(pa.table({"agency_code": ["A"], "row_count": [2]}), initial)
    store.objects[r2.COMMENTS_INDEX] = (initial.read_bytes(), {})
    return store


def _candidate(root, posting):
    root.mkdir()
    flat = root / "comments.parquet"
    pq.write_table(
        pa.table(
            {
                "agency_code": ["A", "A", "B"],
                "docket_id": ["X", "Y", None],
                "posted_date": [posting, "2025-01-01", None],
                "comment_id": ["a", "b", "c"],
            }
        ),
        flat,
    )
    with duckdb.connect() as con:
        index, _ = build_mirror_counts(con, flat)
    partition_comments(root)
    return r2.comments_partitions(index)


def _public_check(store, tmp_path, monkeypatch):
    from scripts import check_comments_freshness as check

    def handle(req):
        key = req.url.path.lstrip("/")
        if key not in store.objects:
            return httpx.Response(404)
        etag = store.head_object(Bucket="", Key=key)["ETag"]
        body = store.objects[key][0] if req.method == "GET" else b""
        return httpx.Response(200, headers={"etag": etag, "last-modified": formatdate(usegmt=True)}, content=body)

    client = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **_: client(transport=httpx.MockTransport(handle)))
    read = duckdb.DuckDBPyConnection.read_parquet

    def read_flat(con, url):
        assert url.endswith("/comments.parquet")
        flat = tmp_path / "served.parquet"
        flat.write_bytes(store.objects["comments.parquet"][0])
        return read(con, str(flat))

    monkeypatch.setattr(duckdb.DuckDBPyConnection, "read_parquet", read_flat)
    monkeypatch.setattr("sys.argv", ["check_comments_freshness.py", "--public"])
    return check.main


def test_interrupted_mirror_is_detected_and_prior_reader_recovers_from_retained_versions(
    tmp_path, monkeypatch, comments_store
):
    store = comments_store
    prior = tmp_path / "prior.parquet"
    old, new = tmp_path / "old", tmp_path / "new"
    parts = _candidate(old, "2025-01-31T22:00:00-05:00")
    _candidate(new, "2025-03-01T00:15:00+02:00")
    r2.upload_comments_mirror(old, prior_etag=r2.comments_baseline(prior))
    expected = {r2.COMMENTS_DAILY, "comments.parquet", *(p.relative_to(old).as_posix() for p in parts)}
    assert set(store.writes[:-1]) == expected
    assert store.writes[-1] == r2.COMMENTS_INDEX
    retained = dict(store.objects)
    pinned = pq.ParquetFile(BytesIO(retained[r2.COMMENTS_INDEX][0])).read()
    tags = json.loads(pinned.schema.metadata[r2.COMMENTS_ETAGS])
    assert tags == {key: store.head_object(Bucket="", Key=key)["ETag"] for key in expected}
    check = _public_check(store, tmp_path, monkeypatch)
    assert check() == 0

    store.interrupt = parts[0].relative_to(old).as_posix()
    with pytest.raises(OSError, match="interrupted"):
        r2.upload_comments_mirror(new, prior_etag=r2.comments_baseline(prior))
    assert store.objects[r2.COMMENTS_INDEX] == retained[r2.COMMENTS_INDEX]
    assert store.objects["comments.parquet"] != retained["comments.parquet"]
    with pytest.raises(RuntimeError, match="ETag"):
        check()

    # Simulate restoring exact retained versions. Plain mutable keys cannot do this alone.
    store.objects = retained.copy()
    assert all(store.head_object(Bucket="", Key=key)["ETag"] == tag for key, tag in tags.items())
    assert check() == 0
    store.interrupt = None
    store.lose_acknowledgment = True
    r2.upload_comments_mirror(new, prior_etag=r2.comments_baseline(prior))
    assert store.writes.count(r2.COMMENTS_INDEX) == 2
    assert check() == 0
    store.objects[r2.COMMENTS_DAILY] = retained[r2.COMMENTS_DAILY]
    with pytest.raises(RuntimeError, match="ETag"):
        check()


def test_mirror_membership_shrink_and_single_writer(tmp_path, monkeypatch, comments_store):
    store = comments_store
    root = tmp_path / "candidate"
    parts = _candidate(root, "2025-01-01")
    index = root / r2.COMMENTS_INDEX
    prior = tmp_path / "prior.parquet"
    etag = r2.comments_baseline(prior)
    for path in [index, *parts, root / "comments.parquet", root / r2.COMMENTS_DAILY]:
        key = path.relative_to(root).as_posix()
        with pytest.raises(ValueError, match="together"):
            r2.upload_file(path, key)
        if path == index:
            continue
        data = path.read_bytes()
        path.unlink()
        with pytest.raises(ValueError, match="Missing partition|Incomplete"):
            r2.upload_comments_mirror(root, prior_etag=etag)
        path.write_bytes(data)
    assert not store.writes
    store.objects[r2.COMMENTS_DAILY] = (b"x" * 100_000, {})
    with pytest.raises(RuntimeError, match="shrink"):
        r2.upload_comments_mirror(root, prior_etag=etag)
    assert not store.writes
    del store.objects[r2.COMMENTS_DAILY]

    monkeypatch.delenv("COMMENTS_MIRROR_DAILY")
    r2.upload_comments_mirror(root, prior_etag=etag)
    assert r2.COMMENTS_DAILY not in store.objects
    monkeypatch.setenv("COMMENTS_MIRROR_DAILY", "true")
    r2.upload_comments_mirror(root, prior_etag=r2.comments_baseline(prior))
    monkeypatch.delenv("COMMENTS_MIRROR_DAILY")
    with pytest.raises(ValueError, match="together"):
        r2.upload_file(root / r2.COMMENTS_DAILY)
    with pytest.raises(RuntimeError, match="unbind"):
        r2.comments_baseline(prior)


@pytest.mark.parametrize("replacement", ["first member", "index"])
def test_competing_writer_never_selects_a_mixed_mirror(tmp_path, comments_store, replacement):
    store = comments_store
    root = tmp_path / "candidate"
    last = _candidate(root, "2025-01-01")[-1].relative_to(root).as_posix()
    prior = r2.comments_baseline(tmp_path / "prior.parquet")
    upload = store.upload_file

    def interfere(path, bucket, key, ExtraArgs):
        upload(path, bucket, key, ExtraArgs)
        if key == last:
            target = r2.COMMENTS_DAILY if replacement == "first member" else r2.COMMENTS_INDEX
            size = len(store.objects[target][0])
            store.objects[target] = b"x" * size, {"comments-release": "other"}

    store.upload_file = interfere
    with pytest.raises(RuntimeError, match="Cannot verify|index conflict"):
        r2.upload_comments_mirror(root, prior_etag=prior)
    assert r2.COMMENTS_INDEX not in store.writes


@pytest.mark.parametrize("lost_ack", [False, True])
@pytest.mark.parametrize("target", ["comments.parquet", r2.COMMENTS_DAILY, "partition", r2.COMMENTS_INDEX])
def test_mirror_rejects_replacement_at_commit(tmp_path, monkeypatch, comments_store, target, lost_ack):
    store = comments_store
    root = tmp_path / "candidate"
    parts = _candidate(root, "2025-01-01")
    if target == "comments.parquet":
        monkeypatch.delenv("COMMENTS_MIRROR_DAILY")
    key = parts[-1].relative_to(root).as_posix() if target == "partition" else target
    prior = r2.comments_baseline(tmp_path / "prior.parquet")
    put = store.put_object

    def interfere(**kwargs):
        receipt = put(**kwargs)
        body, metadata = store.objects[key]
        if target == "partition":
            # Identical bytes uploaded by another release.
            store.objects[key] = body, {"comments-release": "other"}
        else:
            # Different ETag, despite the same size and release metadata.
            store.objects[key] = b"x" * len(body), metadata
        if lost_ack:
            raise OSError("ack lost")
        return receipt

    store.put_object = interfere
    recovery_failed = lost_ack and target == r2.COMMENTS_INDEX
    error = OSError if recovery_failed else RuntimeError
    message = "ack lost" if recovery_failed else f"Cannot verify uploaded mirror object {key}"
    with pytest.raises(error, match=message):
        r2.upload_comments_mirror(root, prior_etag=prior)
    assert store.writes.count(r2.COMMENTS_INDEX) == 1


@pytest.mark.parametrize("lost_ack", [False, True])
def test_mirror_confirms_index_after_rechecking_members(tmp_path, comments_store, lost_ack):
    store = comments_store
    store.lose_acknowledgment = lost_ack
    root = tmp_path / "candidate"
    last = _candidate(root, "2025-01-01")[-1].relative_to(root).as_posix()
    prior = r2.comments_baseline(tmp_path / "prior.parquet")
    head = store.head_object

    def interfere(*, Bucket, Key):
        result = head(Bucket=Bucket, Key=Key)
        if Key == last and r2.COMMENTS_INDEX in store.writes:
            body, metadata = store.objects[r2.COMMENTS_INDEX]
            store.objects[r2.COMMENTS_INDEX] = body, {**metadata, "comments-daily": "false"}
        return result

    store.head_object = interfere
    with pytest.raises(RuntimeError, match="Cannot verify.*comments_index"):
        r2.upload_comments_mirror(root, prior_etag=prior)
    assert store.writes.count(r2.COMMENTS_INDEX) == 1


def test_public_reader_checks_values_even_with_matching_versions(tmp_path, monkeypatch, comments_store):
    store = comments_store
    root = tmp_path / "candidate"
    parts = _candidate(root, "2025-01-31T22:00:00-05:00")
    prior = tmp_path / "prior.parquet"
    check = _public_check(store, tmp_path, monkeypatch)

    def publish():
        r2.upload_comments_mirror(root, prior_etag=r2.comments_baseline(prior))

    # Same total and row count, wrong day. ETags alone cannot detect a build error.
    day_file = root / r2.COMMENTS_DAILY
    original = day_file.read_bytes()
    with duckdb.connect() as con:
        con.execute("CREATE TABLE shifted AS SELECT * REPLACE (day + 1 AS day) FROM read_parquet(?)", [str(day_file)])
        con.execute("COPY shifted TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [str(day_file)])
    publish()
    assert check() == 1
    day_file.write_bytes(original)

    flat = root / "comments.parquet"
    data = pq.read_table(flat)
    pq.write_table(data.set_column(3, "comment_id", pa.array(["a", "a", "c"])), flat)
    publish()
    assert check() == 1
    monkeypatch.setattr("sys.argv", ["check_comments_freshness.py", "--public", "--agency", "B"])
    del store.objects[parts[0].relative_to(root).as_posix()]
    assert check() == 0  # B exists even though all its rows are excluded from both counts.
    monkeypatch.setattr("sys.argv", ["check_comments_freshness.py", "--public"])
    with pytest.raises(httpx.HTTPStatusError, match="404"):
        check()


def _upload_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Minimal R2 env so upload_file runs its body (isolate_env strips these)."""
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "k")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "s")
    monkeypatch.setenv("R2_BUCKET_NAME", "spicy-regs")
    monkeypatch.setenv("R2_PUBLIC_URL", "https://data.spicy-regs.dev")


def test_upload_file_purges_exact_object_url(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """After a successful upload, the edge cache is purged for that one URL."""
    _upload_env(monkeypatch)
    (tmp_path / "agency_stats.parquet").write_bytes(b"x" * 100)

    monkeypatch.setattr(r2, "get_r2_client", lambda: __import__("unittest.mock", fromlist=["MagicMock"]).MagicMock())
    monkeypatch.setattr(r2, "_get_remote_size", lambda *a, **k: None)
    purged: list[list[str]] = []
    monkeypatch.setattr(r2, "purge_urls", lambda urls: purged.append(urls))

    r2.upload_file(tmp_path / "agency_stats.parquet")

    assert purged == [["https://data.spicy-regs.dev/agency_stats.parquet"]]


def test_upload_file_survives_unreachable_edge(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """End-to-end: a dead Cloudflare edge must not fail a successful publish.

    Uses the real ``purge_urls`` (creds set) with ``httpx.post`` raising, so this
    exercises the actual composition rather than a mock — the property that
    matters is that the ETL never dies because the cache couldn't be purged.
    """
    _upload_env(monkeypatch)
    monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "tok")
    monkeypatch.setenv("CLOUDFLARE_ZONE_ID", "zone")
    (tmp_path / "agency_stats.parquet").write_bytes(b"x" * 100)

    monkeypatch.setattr(r2, "get_r2_client", lambda: __import__("unittest.mock", fromlist=["MagicMock"]).MagicMock())
    monkeypatch.setattr(r2, "_get_remote_size", lambda *a, **k: None)

    import httpx

    def _raise(*a, **k):
        raise httpx.ConnectError("edge down")

    monkeypatch.setattr(httpx, "post", _raise)

    # Must complete normally despite the purge failing underneath.
    r2.upload_file(tmp_path / "agency_stats.parquet")


def test_upload_dataset_raises_when_an_upload_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A failing publish must surface, not be swallowed by the executor.

    Regression: `executor.map`'s lazy iterator was discarded, so the shrink
    guard's refusal to overwrite dockets.parquet never propagated and the ETL
    reported success while the table sat frozen for 8 weeks.
    """
    (tmp_path / "dockets.parquet").write_bytes(b"d")
    (tmp_path / "documents.parquet").write_bytes(b"x")

    def fake_upload(path: Path, remote_key: str | None = None) -> None:
        if path.name == "dockets.parquet":
            raise RuntimeError("Refusing to upload dockets.parquet: would shrink remote")

    monkeypatch.setattr(r2, "upload_file", fake_upload)

    with pytest.raises(RuntimeError, match="dockets.parquet"):
        r2.upload_dataset(tmp_path, ["dockets", "documents"])


def test_upload_dataset_reports_every_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """One broken table must not hide another behind it."""
    (tmp_path / "dockets.parquet").write_bytes(b"d")
    (tmp_path / "documents.parquet").write_bytes(b"x")

    def fake_upload(path: Path, remote_key: str | None = None) -> None:
        raise RuntimeError(f"boom: {path.name}")

    monkeypatch.setattr(r2, "upload_file", fake_upload)

    with pytest.raises(RuntimeError) as excinfo:
        r2.upload_dataset(tmp_path, ["dockets", "documents"])

    message = str(excinfo.value)
    assert "dockets.parquet" in message
    assert "documents.parquet" in message
    assert "2 of 2" in message


def test_upload_dataset_is_a_noop_with_nothing_to_publish(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An empty publish set must not blow up on max_workers=0."""
    monkeypatch.setattr(r2, "upload_file", lambda p, remote_key=None: None)

    r2.upload_dataset(tmp_path, ["dockets"])


def test_upload_preserves_ingestion_metadata(tmp_path, monkeypatch):
    from unittest.mock import MagicMock

    _upload_env(monkeypatch)
    client = MagicMock()
    monkeypatch.setattr(r2, "get_r2_client", lambda: client)
    monkeypatch.setattr(r2, "_get_remote_size", lambda *a, **k: None)
    monkeypatch.setattr(r2, "purge_urls", lambda urls: None)
    path = tmp_path / "test.parquet"
    path.write_bytes(b"data")
    r2.upload_file(path, ingested_at="2026-10-28T12:00:00+00:00")
    assert client.upload_file.call_args.kwargs["ExtraArgs"]["Metadata"] == {"ingested-at": "2026-10-28T12:00:00+00:00"}
