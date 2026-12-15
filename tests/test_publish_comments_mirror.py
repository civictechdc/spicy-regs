from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts import publish_comments_mirror as mirror
from scripts import check_comments_freshness as check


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


def test_only_dry_runs_can_proceed_without_the_baseline(tmp_path, monkeypatch):
    _serve(monkeypatch, None)
    new = _index(tmp_path / "new.parquet", {"EPA": 10})
    assert not mirror.check_agencies(new, set(), set())
    assert mirror.check_agencies(new, set(), set(), require_prior=False)


def test_verify_current_partitions_ignores_stale_and_checks_unindexed_rows(tmp_path):
    flat = tmp_path / "comments.parquet"
    pq.write_table(
        pa.table(
            {"agency_code": ["A", "A", None], "docket_id": ["A1", None, "X"], "posted_date": ["2020-01-01", None, None]}
        ),
        flat,
    )
    part_dir = mirror.partition_comments(tmp_path)
    stale = part_dir / "agency_code=B" / "part-0.parquet"
    stale.parent.mkdir()
    stale.write_bytes(b"stale")
    part = part_dir / "agency_code=A" / "part-0.parquet"
    assert mirror.agency_partitions(flat, part_dir) == [part]
    pq.write_table(pa.table({"docket_id": ["A1"]}), part)
    with pytest.raises(ValueError, match="row count"):
        mirror.agency_partitions(flat, part_dir)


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


@pytest.mark.parametrize("changed", [None, "flat", "agency", "index", "absent", "extra"])
def test_public_release_verifies_all_objects(tmp_path, monkeypatch, changed):
    import json
    import httpx

    part = "comments/agency/agency_code=A/part-0.parquet"
    etags = {"comments.parquet": "flat", part: "agency"}
    if changed == "extra":
        etags["comments/agency/agency_code=OLD/part-0.parquet"] = "retired"
    metadata = {} if changed == "absent" else {check.COMMENTS_ETAGS: json.dumps(etags).encode()}
    table = pa.table({"agency_code": ["A"], "docket_id": ["X"], "year": [2026], "month": [1], "row_count": [1]})
    index = tmp_path / "comments_index.parquet"
    pq.write_table(table.replace_schema_metadata(metadata), index)
    pq.write_table(
        pa.table({"agency_code": ["A"], "docket_id": ["X"], "posted_date": ["2026-01-01"], "comment_id": ["first"]}),
        tmp_path / "comments.parquet",
    )

    def handle(req):
        key = req.url.path.lstrip("/")
        tag = etags.get(key, "index")
        if req.method == "GET":
            return httpx.Response(200, headers={"etag": tag}, content=index.read_bytes())
        return httpx.Response(200, headers={"etag": "wrong" if tag == changed else tag})

    client = httpx.Client(transport=httpx.MockTransport(handle))
    monkeypatch.setattr(check.httpx, "Client", lambda **kwargs: client)
    # Serve the flat file locally to DuckDB. HTTP metadata still uses the mock.
    read = duckdb.DuckDBPyConnection.read_parquet
    monkeypatch.setattr(
        duckdb.DuckDBPyConnection, "read_parquet", lambda con, url: read(con, str(tmp_path / "comments.parquet"))
    )
    if changed:
        with pytest.raises(RuntimeError, match="ETag"):
            check._check_public(None, "", 10)
    else:
        assert check._check_public(None, "", 10) == 0
