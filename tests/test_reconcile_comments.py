import csv

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts import reconcile_comments as repair
from spicy_regs.schemas.regulations import COMMENT


def key(number, docket="CMS-2025-1393"):
    return f"raw-data/CMS/{docket}/text-{docket}/comments/{number}.json"


@pytest.fixture
def db(monkeypatch):
    monkeypatch.setattr(repair.iceberg, "_schema_ref", lambda: "main")
    con = duckdb.connect()
    con.execute("CREATE TABLE comments (" + ", ".join(f'"{c}" VARCHAR' for c in COMMENT.schema) + ")")
    con.execute(
        "INSERT INTO comments (comment_id, agency_code, comment) VALUES ('A','OTHER','newer'),(NULL,'CMS',NULL)"
    )
    yield con
    con.close()


def manifest(root, keys):
    path = root / "manifest.parquet"
    pq.write_table(pa.table({"key": keys}), path)
    return path


def stub_download(monkeypatch, calls):
    monkeypatch.setattr(repair.mirrulations, "s3_resource", lambda: None)

    def fetch(resource, bucket, path, extract):
        calls.append(path)
        number = path.split("/")[-1][:-5]
        if number == "bad":
            raise repair.mirrulations.PayloadParseError(path)
        if number == "retry":
            raise repair.mirrulations.TransientDownloadError(path)
        return extract(
            {
                "data": {
                    "id": "x" if number == "wrong" else number,
                    "attributes": {
                        "comment": "\ud800" if number == "encoding" else None,
                        "category": 42 if number == "invalid" else None,
                        "agencyId": "X" if number == "agency" else "CMS",
                        "docketId": "X" if number == "docket" else None,
                    },
                }
            }
        )

    monkeypatch.setattr(repair.mirrulations, "download_and_parse", fetch)


def test_audit_then_repair_is_insert_only_and_repeatable(db, tmp_path, monkeypatch):
    calls = []
    stub_download(monkeypatch, calls)
    path = manifest(
        tmp_path,
        [
            key("A"),
            key("B"),
            key("B"),
            key("C", "other"),
            key("D").replace("CMS", "ABC"),
            key("E").replace("comments", "documents"),
        ],
    )
    before = path.read_bytes()
    args = db, path, "CMS", "CMS-2025-1393"
    assert repair.reconcile(*args, tmp_path / "audit") == 0
    assert not calls
    assert db.execute("SELECT count(*) FROM comments").fetchone() == (2,)
    with (tmp_path / "audit/missing.csv").open() as report:
        assert [r["key"] for r in csv.DictReader(report)] == [key("B")]
    for run in ("apply", "repeat"):
        assert repair.reconcile(*args, tmp_path / run, apply=True) == 0
    assert path.read_bytes() == before
    assert calls == [key("B")]
    assert db.execute(
        "SELECT comment_id, comment, docket_id, posted_date FROM comments WHERE comment_id IS NOT NULL ORDER BY 1"
    ).fetchall() == [
        ("A", "newer", None, None),
        ("B", None, None, None),
    ]


def test_failures_persist_across_batches_without_losing_good_rows(db, tmp_path, monkeypatch):
    calls = []
    stub_download(monkeypatch, calls)
    keys = [key(k) for k in ["bad", "retry", "wrong", "agency", "docket", "invalid", "encoding", "duplicate"]]
    keys += [key("duplicate", "other")] + [key("item" + str(i)) for i in range(257)]
    path = manifest(tmp_path, keys)
    assert repair.reconcile(db, path, "CMS", None, tmp_path / "run", apply=True) == 1
    with (tmp_path / "run/rejected.csv").open() as log:
        errors = list(csv.DictReader(log))
    assert len(errors) == 9
    assert {r["reason"] for r in errors} == {
        "parse",
        "download",
        "identity",
        "docket",
        "schema",
        "encoding",
        "ambiguous_path",
    }
    assert key("duplicate") not in calls
    assert db.execute(
        "SELECT count(*) FROM comments WHERE agency_code='CMS' AND comment_id IS NOT NULL"
    ).fetchone() == (257,)


@pytest.mark.parametrize("table", ["comments_dedup_swap", "comments_dedup"])
def test_interrupted_catalog_swap_blocks_repair(db, tmp_path, table):
    db.execute(f"CREATE TABLE {table} (marker INT)")
    with pytest.raises(RuntimeError, match="dedupe swap"):
        repair.reconcile(db, manifest(tmp_path, [key("new")]), "CMS", None, tmp_path / "run", apply=True)


def test_commit_must_be_visible(db, tmp_path, monkeypatch):
    stub_download(monkeypatch, [])
    monkeypatch.setattr(repair.iceberg, "backfill_missing_from_parquet", lambda *args: (1, 3))
    with pytest.raises(RuntimeError, match="exactly one"):
        repair.reconcile(db, manifest(tmp_path, [key("new")]), "CMS", None, tmp_path / "run", apply=True)
