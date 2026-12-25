from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts import publish_comments_mirror as mirror
from scripts import check_comments_freshness as check
from spicy_regs.transforms.build_docket_daily_comment_volume import AGENCY_ROWS, build_mirror_counts


def _index(path: Path, counts: dict[str | None, int]) -> Path:
    # Two index rows per agency (as per-docket/month rows would be) so the check
    # has to sum them.
    agencies, rows = [], []
    for agency, n in counts.items():
        agencies += [agency, agency]
        rows += [n - n // 2, n // 2]
    pq.write_table(pa.table({"agency_code": agencies, "row_count": rows}), path)
    return path


def test_agency_guard_includes_undated_comments(tmp_path):
    def export(name, count):
        root = tmp_path / name
        root.mkdir()
        flat = root / "comments.parquet"
        table = pa.table(
            {
                "agency_code": ["A"] + ["Z"] * count,
                "docket_id": ["X"] * (count + 1),
                "posted_date": ["2026-01-01"] + [None] * count,
            }
        )
        pq.write_table(table, flat)
        with duckdb.connect() as con:
            return build_mirror_counts(con, flat)[0]

    published = export("old", 2000)
    assert mirror.missing_agencies(published, export("missing", 0), set()) == ["Z"]
    assert mirror.shrunken_agencies(published, export("shrunk", 1), set()) == [("Z", 2000, 1)]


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


def test_check_agencies_blocks_a_dropped_agency(tmp_path):
    published = _index(tmp_path / "old.parquet", {"EPA": 10, "VA": 10})
    new = _index(tmp_path / "new.parquet", {"EPA": 10})
    assert mirror.check_agencies(published, new, set(), set()) is False
    assert mirror.check_agencies(published, new, {"VA"}, set()) is True


def test_check_agencies_blocks_a_gutted_agency(tmp_path):
    published = _index(tmp_path / "old.parquet", {"VA": 386_000})
    new = _index(tmp_path / "new.parquet", {"VA": 12})
    assert mirror.check_agencies(published, new, set(), set()) is False
    assert mirror.check_agencies(published, new, set(), {"VA"}) is True


def test_check_agencies_allows_growth(tmp_path):
    published = _index(tmp_path / "old.parquet", {"EPA": 10})
    assert (
        mirror.check_agencies(published, _index(tmp_path / "new.parquet", {"EPA": 12, "VA": 5}), set(), set()) is True
    )


def test_only_dry_runs_can_proceed_without_the_baseline(tmp_path, monkeypatch):
    flat = tmp_path / "comments.parquet"
    pq.write_table(
        pa.table({"comment_id": ["c1"], "agency_code": ["A"], "docket_id": ["X"], "posted_date": ["2026-01-01"]}),
        flat,
    )
    with duckdb.connect() as con:
        index, daily = build_mirror_counts(con, flat)
    monkeypatch.setattr(mirror.iceberg, "is_configured", lambda: True)
    monkeypatch.setattr(
        mirror.iceberg, "export_public_comments", lambda *_: {"comments": flat, "index": index, "daily": daily}
    )
    monkeypatch.setattr(mirror, "MIN_EXPECTED_ROWS", 1)
    monkeypatch.delenv("COMMENTS_MIRROR_DAILY", raising=False)
    args = ["publish_comments_mirror.py", "--output-dir", str(tmp_path)]
    monkeypatch.setattr("sys.argv", args)
    with pytest.raises(RuntimeError, match="credentials"):
        mirror.main()
    args.append("--skip-upload")
    assert mirror.main() == 0
    monkeypatch.setenv("COMMENTS_MIRROR_DAILY", "true")
    with pytest.raises(RuntimeError, match="row floor"):
        mirror.main()


def test_verify_current_partitions_ignores_stale_and_checks_unindexed_rows(tmp_path):
    flat = tmp_path / "comments.parquet"
    pq.write_table(
        pa.table(
            {
                "comment_id": ["c1", "c2", "c3"],
                "agency_code": ["A", "A", None],
                "docket_id": ["A1", None, "X"],
                "posted_date": ["2020-01-01", None, None],
            }
        ),
        flat,
    )
    with duckdb.connect() as con:
        index, _ = build_mirror_counts(con, flat)
    part_dir = mirror.partition_comments(tmp_path)
    stale = part_dir / "agency_code=B" / "part-0.parquet"
    stale.parent.mkdir()
    stale.write_bytes(b"stale")
    part = part_dir / "agency_code=A" / "part-0.parquet"
    assert mirror.r2.comments_partitions(index) == [part]
    pq.write_table(pa.table({"docket_id": ["A1"]}), part)
    with pytest.raises(ValueError, match="row count"):
        mirror.r2.comments_partitions(index)


def test_public_check_compares_each_group_with_the_same_null_and_quote_rules():
    with duckdb.connect() as con:
        con.execute("""
            CREATE TABLE comments AS SELECT * FROM (VALUES
                ('A', '"X"', '2026-01-01'), ('A', 'Y', '2026-01-01'),
                ('A', NULL, '2026-02-01'), (NULL,'Z','2026-02-01'), ('B','Z',NULL)
            ) t(agency_code, docket_id, posted_date);
            CREATE TABLE comments_index AS SELECT * FROM (VALUES
                ('A', 'X', 2026, 1, 1), ('A', 'Y', 2026, 1, 1)
            ) t(agency_code, docket_id, year, month, row_count);
        """)
        assert not check._check_groups(con, None, 10)
        con.execute("INSERT INTO comments_index SELECT * FROM comments_index")
        assert check._check_groups(con, None, 10)
        con.execute("CREATE OR REPLACE TABLE comments_index AS SELECT DISTINCT * FROM comments_index")
        con.execute("UPDATE comments SET docket_id='Y' WHERE docket_id!='Y'")
        # Equal totals and latest month. One docket is gone and the other changed.
        assert check._check_groups(con, "A", 10)
        assert not check._check_groups(con, "B", 10)
        con.execute("DELETE FROM comments_index")
        assert check._check_groups(con, None, 10)
        con.execute("DELETE FROM comments; INSERT INTO comments_index VALUES ('A','X',2026,1,1)")
        assert check._check_groups(con, None, 10)


@pytest.mark.parametrize(
    "changed",
    [
        None,
        "flat",
        "late flat",
        "agency",
        "index",
        "absent",
        "extra",
        "wrong total",
        "missing daily",
        "scoped",
    ],
)
def test_public_release_verifies_all_objects(tmp_path, monkeypatch, changed):
    import json

    import httpx

    part = "comments/agency/agency_code=A/part-0.parquet"
    etags = {"comments.parquet": "flat", part: "agency"}
    if changed == "extra":
        etags["comments/agency/agency_code=OLD/part-0.parquet"] = "retired"
    metadata = {} if changed == "absent" else {check.COMMENTS_ETAGS: json.dumps(etags).encode()}
    if changed == "wrong total":
        metadata[AGENCY_ROWS.encode()] = b'{"A": 2}'
    table = pa.table({"agency_code": ["A"], "docket_id": ["X"], "year": [2026], "month": [1], "row_count": [1]})
    index = tmp_path / "comments_index.parquet"
    pq.write_table(table.replace_schema_metadata(metadata), index)
    pq.write_table(
        pa.table({"agency_code": ["A"], "docket_id": ["X"], "posted_date": ["2026-01-01"], "comment_id": ["first"]}),
        tmp_path / "comments.parquet",
    )

    flat_heads = 0

    def handle(req):
        nonlocal flat_heads
        key = req.url.path.lstrip("/")
        tag = etags.get(key, "index")
        if req.method == "GET":
            return httpx.Response(200, headers={"etag": tag}, content=index.read_bytes())
        headers = {"etag": "wrong" if tag == changed else tag}
        if key == "comments.parquet":
            flat_heads += 1
            if flat_heads == 2 and changed == "late flat":
                headers["etag"] = "competing release"
        return httpx.Response(200, headers=headers)

    client = httpx.Client(transport=httpx.MockTransport(handle))
    monkeypatch.setattr(check.httpx, "Client", lambda **kwargs: client)
    # Serve the flat file locally to DuckDB. HTTP metadata still uses the mock.
    read = duckdb.DuckDBPyConnection.read_parquet
    monkeypatch.setattr(
        duckdb.DuckDBPyConnection, "read_parquet", lambda con, url: read(con, str(tmp_path / "comments.parquet"))
    )
    args = ["check_comments_freshness.py", "--public"]
    if changed == "scoped":
        args.extend(["--agency", "A"])
    monkeypatch.delenv("COMMENTS_MIRROR_DAILY", raising=False)
    monkeypatch.setattr("sys.argv", args)
    if changed == "missing daily":
        monkeypatch.setenv("COMMENTS_MIRROR_DAILY", "true")
    if changed in {"flat", "late flat", "agency", "index", "absent", "extra", "missing daily"}:
        with pytest.raises(RuntimeError, match="ETag"):
            check._check_public(None, "", 10)
    elif changed == "wrong total":
        with pytest.raises(RuntimeError, match="Agency row counts"):
            check.main()
    else:
        assert check.main() == 0
        assert flat_heads == 2


def test_main_publishes_shards_monolith_then_stamped_index(tmp_path, monkeypatch):
    comments_path = tmp_path / "comments.parquet"
    pq.write_table(
        pa.table(
            {
                "comment_id": ["C-1", "C-2"],
                "agency_code": ["EPA", "FDA"],
                "docket_id": ["EPA-1", "FDA-1"],
                "posted_date": ["2026-01-01", "2026-01-02"],
            }
        ),
        comments_path,
    )
    with duckdb.connect() as con:
        index_path, daily_path = build_mirror_counts(con, comments_path)
    partition_dir = mirror.partition_comments(tmp_path)
    agency_parts = [partition_dir / f"agency_code={code}" / "part-0.parquet" for code in ("EPA", "FDA")]

    monkeypatch.setattr(mirror.iceberg, "is_configured", lambda: True)
    monkeypatch.setattr(
        mirror.iceberg,
        "export_public_comments",
        lambda *_: {"comments": comments_path, "index": index_path, "daily": daily_path},
    )
    monkeypatch.setattr(mirror, "MIN_EXPECTED_ROWS", 1)
    monkeypatch.delenv("COMMENTS_MIRROR_DAILY", raising=False)

    def fake_baseline(path: Path) -> str:
        path.write_bytes(index_path.read_bytes())
        return "etag-0"

    monkeypatch.setattr(mirror.r2, "comments_baseline", fake_baseline)
    monkeypatch.setattr(mirror, "check_agencies", lambda *a, **k: True)
    monkeypatch.setattr(mirror, "partition_comments", lambda *_: partition_dir)

    calls: list[tuple] = []

    def fake_publish_shards(output_dir, files, **kwargs):
        calls.append(("shards", output_dir, list(files), kwargs))

    def fake_publish_table(path, table_name, **kwargs):
        calls.append(("generation", path, table_name, kwargs))

    def fake_commit_index(output_dir, files, **kwargs):
        calls.append(("commit_index", output_dir, list(files), kwargs))
        return index_path

    monkeypatch.setattr(mirror.immutable_publish, "publish_agency_shards", fake_publish_shards)
    monkeypatch.setattr(mirror.immutable_publish, "publish_table_generation", fake_publish_table)
    monkeypatch.setattr(mirror.r2, "commit_comments_index", fake_commit_index)

    monkeypatch.setattr("sys.argv", ["publish_comments_mirror.py", "--output-dir", str(tmp_path)])
    assert mirror.main() == 0
    assert [call[:3] for call in calls] == [
        ("shards", tmp_path, agency_parts),
        ("generation", comments_path, "comments"),
        ("commit_index", tmp_path, agency_parts),
        ("generation", index_path, "comments_index"),
    ]
    assert calls[1][3]["touch_manifest_on_noop"] is True
    assert calls[2][3]["prior_etag"] == "etag-0"
    assert calls[3][3]["write_legacy_alias"] is False
    ts = calls[0][3]["ingested_at"]
    assert all(call[3]["ingested_at"] == ts for call in calls)

    calls.clear()
    monkeypatch.setattr("sys.argv", ["publish_comments_mirror.py", "--output-dir", str(tmp_path), "--skip-upload"])
    assert mirror.main() == 0
    assert calls == []
