from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from scripts import publish_comments_mirror as mirror


def _index(path: Path, counts: dict[str | None, int]) -> Path:
    # Two index rows per agency (as per-docket/month rows would be) so the check
    # has to sum them.
    agencies, rows = [], []
    for agency, n in counts.items():
        agencies += [agency, agency]
        rows += [n - n // 2, n // 2]
    pq.write_table(pa.table({"agency_code": agencies, "row_count": rows}), path)
    return path


def test_missing_agencies_lists_dropped_codes(tmp_path):
    published = _index(tmp_path / "old.parquet", {"EPA": 10, "VA": 10, "SSA": 10, None: 5})
    new = _index(tmp_path / "new.parquet", {"EPA": 10, "NEW": 1})
    assert mirror.missing_agencies(published, new, set()) == ["SSA", "VA"]
    assert mirror.missing_agencies(published, new, {"VA"}) == ["SSA"]


def test_shrunken_agencies_flags_a_gutted_agency(tmp_path):
    # VA: the #197 stub. EPA: a normal dedupe trickle. OMB: small agency halved.
    published = _index(tmp_path / "old.parquet", {"VA": 386_000, "EPA": 500_000, "OMB": 800})
    new = _index(tmp_path / "new.parquet", {"VA": 12, "EPA": 499_600, "OMB": 100})
    assert mirror.shrunken_agencies(published, new, set()) == [("VA", 386_000, 12)]
    assert mirror.shrunken_agencies(published, new, {"VA"}) == []


def test_shrunken_agencies_ignores_absent_agencies(tmp_path):
    published = _index(tmp_path / "old.parquet", {"VA": 386_000})
    new = _index(tmp_path / "new.parquet", {"EPA": 10})
    assert mirror.shrunken_agencies(published, new, set()) == []


def _serve(monkeypatch, source: Path | None):
    def fake_download(remote_key, local_path):
        assert remote_key == "comments_index.parquet"
        if source is None:
            return False
        local_path.write_bytes(source.read_bytes())
        return True

    monkeypatch.setattr(mirror.r2, "download_from_r2", fake_download)


def test_check_agencies_blocks_a_dropped_agency(tmp_path, monkeypatch):
    _serve(monkeypatch, _index(tmp_path / "old.parquet", {"EPA": 10, "VA": 10}))
    new = _index(tmp_path / "new.parquet", {"EPA": 10})
    assert mirror.check_agencies(new, set(), set()) is False
    assert mirror.check_agencies(new, {"VA"}, set()) is True


def test_check_agencies_blocks_a_gutted_agency(tmp_path, monkeypatch):
    _serve(monkeypatch, _index(tmp_path / "old.parquet", {"VA": 386_000}))
    new = _index(tmp_path / "new.parquet", {"VA": 12})
    assert mirror.check_agencies(new, set(), set()) is False
    assert mirror.check_agencies(new, set(), {"VA"}) is True


def test_check_agencies_allows_growth(tmp_path, monkeypatch):
    _serve(monkeypatch, _index(tmp_path / "old.parquet", {"EPA": 10}))
    assert mirror.check_agencies(_index(tmp_path / "new.parquet", {"EPA": 12, "VA": 5}), set(), set()) is True


def test_check_agencies_passes_without_a_published_index(tmp_path, monkeypatch):
    _serve(monkeypatch, None)
    assert mirror.check_agencies(_index(tmp_path / "new.parquet", {"EPA": 10}), set(), set()) is True


def test_main_publishes_index_and_shards_before_comments_heartbeat(tmp_path, monkeypatch):
    comments_path = tmp_path / "comments.parquet"
    pq.write_table(pa.table({"comment_id": ["C-1", "C-2"], "agency_code": ["EPA", "FDA"]}), comments_path)
    index_path = _index(tmp_path / "comments_index.parquet", {"EPA": 1, "FDA": 1})
    partition_dir = tmp_path / "comments" / "agency"
    agency_parts = [partition_dir / f"agency_code={code}" / "part-0.parquet" for code in ("EPA", "FDA")]
    for part_path, comment_id in zip(agency_parts, ("C-1", "C-2")):
        part_path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table({"comment_id": [comment_id]}), part_path)

    monkeypatch.setattr(mirror.iceberg, "is_configured", lambda: True)
    monkeypatch.setattr(
        mirror.iceberg, "export_public_comments", lambda *_: {"comments": comments_path, "index": index_path}
    )
    monkeypatch.setattr(mirror, "MIN_EXPECTED_ROWS", 1)
    monkeypatch.setattr(mirror, "check_agencies", lambda *a, **k: True)
    monkeypatch.setattr(mirror, "partition_comments", lambda *_: partition_dir)

    calls: list[tuple] = []

    def fake_publish_table(path, table_name, **kwargs):
        calls.append(("generation", path, table_name, kwargs))

    def fake_publish_shards(output_dir, files, **kwargs):
        calls.append(("shards", output_dir, list(files), kwargs))

    monkeypatch.setattr(mirror.immutable_publish, "publish_table_generation", fake_publish_table)
    monkeypatch.setattr(mirror.immutable_publish, "publish_agency_shards", fake_publish_shards)

    monkeypatch.setattr("sys.argv", ["publish_comments_mirror.py", "--output-dir", str(tmp_path)])
    assert mirror.main() == 0
    assert [call[:3] for call in calls] == [
        ("generation", index_path, "comments_index"),
        ("shards", tmp_path, agency_parts),
        ("generation", comments_path, "comments"),
    ]
    assert calls[2][3]["touch_manifest_on_noop"] is True
    assert calls[0][3]["ingested_at"] == calls[1][3]["ingested_at"]
    assert calls[1][3]["ingested_at"] == calls[2][3]["ingested_at"]

    calls.clear()
    monkeypatch.setattr("sys.argv", ["publish_comments_mirror.py", "--output-dir", str(tmp_path), "--skip-upload"])
    assert mirror.main() == 0
    assert calls == []
