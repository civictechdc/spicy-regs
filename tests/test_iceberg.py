"""Tests for the R2 Data Catalog (Iceberg) connector.

The live ``merge_and_export`` needs a real R2 Data Catalog, so these tests
exercise the catalog-independent pieces — the SQL building / dedup / export
logic — against a *local* in-memory DuckDB attached under the same alias the
connector uses. ``_ensure_table``, ``_merge``, and ``_export_parquet`` all take
the connection as an argument precisely so this is possible without network.

A genuinely end-to-end run against R2 is covered by the manual
"ETL (new pipeline – vetting)" workflow with ``--use-iceberg``.
"""

from pathlib import Path
from types import SimpleNamespace

import duckdb
import polars as pl
import pyarrow.parquet as pq
import pytest

from spicy_regs.schemas import COMMENT, DOCKET
from spicy_regs.sources import iceberg


def _write_staging(staging_dir: Path, agency: str, rows: list[dict]) -> None:
    """Mimic transforms.write_staging: staging_dir/dockets/{agency}.parquet."""
    type_dir = staging_dir / DOCKET.name
    type_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema=DOCKET.schema).write_parquet(type_dir / f"{agency}.parquet")


def _write_comment_staging(staging_dir: Path, agency: str, rows: list[dict]) -> None:
    """Mimic transforms.write_staging: staging_dir/comments/{agency}.parquet."""
    type_dir = staging_dir / COMMENT.name
    type_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema=COMMENT.schema).write_parquet(type_dir / f"{agency}.parquet")


def _comment(
    comment_id: str, docket_id: str, agency: str | None, posted_date: str, modify_date: str | None = None
) -> dict:
    row = {col: None for col in COMMENT.schema}
    row.update(
        comment_id=comment_id,
        docket_id=docket_id,
        agency_code=agency,
        posted_date=posted_date,
        modify_date=modify_date or posted_date,
    )
    return row


@pytest.fixture
def local_catalog():
    """A local DuckDB standing in for the attached R2 catalog (alias reg_catalog)."""
    con = duckdb.connect()
    con.execute(f"ATTACH ':memory:' AS {iceberg._CATALOG_ALIAS};")
    try:
        yield con
    finally:
        con.close()


def _docket(docket_id: str, agency: str, title: str, modify_date: str | None) -> dict:
    row = {col: None for col in DOCKET.schema}
    row.update(docket_id=docket_id, agency_code=agency, title=title, modify_date=modify_date)
    return row


def test_is_configured(monkeypatch) -> None:
    for var in iceberg._REQUIRED_ENV:
        monkeypatch.delenv(var, raising=False)
    assert iceberg.is_configured() is False

    for var in iceberg._REQUIRED_ENV:
        monkeypatch.setenv(var, "x")
    assert iceberg.is_configured() is True


def test_namespace_empty_defaults(monkeypatch) -> None:
    # Unset -> default; explicitly empty (e.g. an unset GH secret) -> default too.
    monkeypatch.delenv("R2_CATALOG_NAMESPACE", raising=False)
    assert iceberg._namespace() == "default"
    monkeypatch.setenv("R2_CATALOG_NAMESPACE", "")
    assert iceberg._namespace() == "default"
    monkeypatch.setenv("R2_CATALOG_NAMESPACE", "custom")
    assert iceberg._namespace() == "custom"


def test_connect_raises_when_unconfigured(monkeypatch) -> None:
    for var in iceberg._REQUIRED_ENV:
        monkeypatch.delenv(var, raising=False)
    with pytest.raises(RuntimeError, match="R2_CATALOG_URI"):
        iceberg._connect()


def _stub_connect(monkeypatch, on_execute=None) -> tuple[SimpleNamespace, list[str], list[bool]]:
    for var in iceberg._REQUIRED_ENV:
        monkeypatch.setenv(var, "https://example.invalid")
    executed: list[str] = []
    closed: list[bool] = []

    def _exec(sql: str, *args):
        executed.append(sql)
        if on_execute is not None:
            on_execute(sql)

    stub = SimpleNamespace(execute=_exec, close=lambda: closed.append(True))
    monkeypatch.setattr(duckdb, "connect", lambda: stub)
    return stub, executed, closed


@pytest.mark.parametrize("exc", [duckdb.HTTPException("HTTP 503"), KeyboardInterrupt()])
def test_connect_closes_connection_on_attach_failure(monkeypatch, exc) -> None:
    """Failed ATTACH (including BaseException) closes the connection; avro loads before iceberg."""

    def _fail_attach(sql: str) -> None:
        if sql.startswith("ATTACH "):
            raise exc

    _, executed, closed = _stub_connect(monkeypatch, _fail_attach)

    with pytest.raises(type(exc)):
        iceberg._connect()

    assert closed == [True]
    assert "INSTALL avro; LOAD avro;" in executed
    assert "INSTALL iceberg; LOAD iceberg;" in executed
    assert executed.index("INSTALL avro; LOAD avro;") < executed.index("INSTALL iceberg; LOAD iceberg;")


@pytest.mark.parametrize("avro_fails", [False, True], ids=["happy_path", "avro_error_fallback"])
def test_connect_succeeds_and_tolerates_avro_error(monkeypatch, avro_fails: bool) -> None:
    """_connect returns an open connection on success, even if INSTALL avro fails with duckdb.Error."""

    def _maybe_fail_avro(sql: str) -> None:
        if avro_fails and sql == "INSTALL avro; LOAD avro;":
            raise duckdb.IOException("extension unavailable")

    stub, executed, closed = _stub_connect(monkeypatch, _maybe_fail_avro)

    con = iceberg._connect()

    assert con is stub
    assert closed == []
    assert "INSTALL avro; LOAD avro;" in executed
    assert "INSTALL iceberg; LOAD iceberg;" in executed
    assert executed.index("INSTALL avro; LOAD avro;") < executed.index("INSTALL iceberg; LOAD iceberg;")
    assert any(sql.startswith("ATTACH ") for sql in executed)


class _GuardProbeCon:
    """Fake DuckDB connection that records SQL and optionally fails guard SETs."""

    def __init__(self, on_guard: Exception | None = None) -> None:
        self.on_guard = on_guard
        self.executed: list[str] = []
        self.closed = False

    def execute(self, sql: str, *args):
        self.executed.append(sql)
        if self.on_guard is not None and sql.startswith("SET ignore_"):
            raise self.on_guard
        return self

    def close(self) -> None:
        self.closed = True


def _set_catalog_env(monkeypatch) -> None:
    monkeypatch.setenv("R2_CATALOG_URI", "https://catalog.cloudflarestorage.com/a/b")
    monkeypatch.setenv("R2_CATALOG_WAREHOUSE", "w")
    monkeypatch.setenv("R2_CATALOG_TOKEN", "t")


def test_connect_sets_partitioned_write_guards_before_attach(monkeypatch) -> None:
    _set_catalog_env(monkeypatch)
    probe = _GuardProbeCon()
    monkeypatch.setattr(duckdb, "connect", lambda: probe)

    con = iceberg._connect()
    assert con is probe
    assert probe.closed is False

    httpfs_i = probe.executed.index("INSTALL httpfs; LOAD httpfs;")
    attach_i = next(i for i, sql in enumerate(probe.executed) if sql.startswith("ATTACH "))
    for setting in iceberg._PARTITIONED_WRITE_GUARDS:
        assert httpfs_i < probe.executed.index(f"SET {setting} = true;") < attach_i


@pytest.mark.parametrize("exc_cls", [duckdb.CatalogException, duckdb.InvalidInputException])
@pytest.mark.parametrize("message", ["unrecognized configuration parameter", "unknown configuration parameter"])
def test_connect_tolerates_unsupported_write_guards(monkeypatch, exc_cls, message: str) -> None:
    _set_catalog_env(monkeypatch)
    probe = _GuardProbeCon(on_guard=exc_cls(message))
    monkeypatch.setattr(duckdb, "connect", lambda: probe)

    iceberg._connect()
    assert any(sql.startswith("ATTACH ") for sql in probe.executed)
    assert probe.closed is False


@pytest.mark.parametrize(
    "exc",
    [duckdb.CatalogException("boom"), duckdb.InvalidInputException("bad"), duckdb.IOException("disk full")],
)
def test_connect_propagates_unexpected_guard_errors_and_closes(monkeypatch, exc: Exception) -> None:
    _set_catalog_env(monkeypatch)
    probe = _GuardProbeCon(on_guard=exc)
    monkeypatch.setattr(duckdb, "connect", lambda: probe)

    with pytest.raises(type(exc)):
        iceberg._connect()
    assert probe.closed is True


def test_merge_inserts_then_dedups(tmp_path, local_catalog) -> None:
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)

    # First batch: two distinct dockets.
    staging = tmp_path / "staging"
    _write_staging(
        staging,
        "EPA",
        [
            _docket("EPA-1", "EPA", "First", "2025-01-01"),
            _docket("EPA-2", "EPA", "Second", "2025-01-02"),
        ],
    )
    iceberg._merge(con, iceberg._staging_files(staging, DOCKET), DOCKET)
    assert con.execute(f"SELECT count(*) FROM {iceberg._qualified(DOCKET)}").fetchone()[0] == 2

    # Second batch: one updated row (newer modify_date) + one brand-new row.
    # An older copy of EPA-1 in the same batch must lose to the newer one.
    staging2 = tmp_path / "staging2"
    _write_staging(
        staging2,
        "EPA",
        [
            _docket("EPA-1", "EPA", "First UPDATED", "2025-02-01"),
            _docket("EPA-1", "EPA", "stale dup", "2024-12-31"),
            _docket("EPA-3", "EPA", "Third", "2025-02-02"),
        ],
    )
    iceberg._merge(con, iceberg._staging_files(staging2, DOCKET), DOCKET)

    rows = dict(con.execute(f"SELECT docket_id, title FROM {iceberg._qualified(DOCKET)} ORDER BY docket_id").fetchall())
    assert rows == {"EPA-1": "First UPDATED", "EPA-2": "Second", "EPA-3": "Third"}


def test_merge_keeps_existing_when_incoming_is_older(tmp_path, local_catalog) -> None:
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)

    staging = tmp_path / "staging"
    _write_staging(staging, "EPA", [_docket("EPA-1", "EPA", "Newer", "2025-05-01")])
    iceberg._merge(con, iceberg._staging_files(staging, DOCKET), DOCKET)

    # An older row for the same key must NOT overwrite the newer one.
    staging2 = tmp_path / "staging2"
    _write_staging(staging2, "EPA", [_docket("EPA-1", "EPA", "Older", "2025-01-01")])
    iceberg._merge(con, iceberg._staging_files(staging2, DOCKET), DOCKET)

    title = con.execute(f"SELECT title FROM {iceberg._qualified(DOCKET)} WHERE docket_id = 'EPA-1'").fetchone()[0]
    assert title == "Newer"


class _SqlProxy:
    """Record SQL on a DuckDB connection and optionally intercept execute()."""

    def __init__(self, con, on_execute=None) -> None:
        self._con = con
        self._on_execute = on_execute
        self.executed: list[str] = []

    @property
    def sql(self) -> str:
        return " ".join(self.executed).upper()

    def execute(self, sql: str, *args):
        self.executed.append(sql)
        if self._on_execute is not None:
            return self._on_execute(self._con, sql, args)
        return self._con.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._con, name)


def _run_docket_merge(proxy: _SqlProxy, tmp_path: Path, batch_name: str, *rows: dict) -> str:
    proxy.executed.clear()
    _write_staging(tmp_path / batch_name, "EPA", list(rows))
    iceberg._merge(proxy, iceberg._staging_files(tmp_path / batch_name, DOCKET), DOCKET)
    return proxy.sql


def test_merge_uses_merge_into_and_skips_empty_commit(tmp_path, local_catalog) -> None:
    """``_merge`` upserts via ``MERGE INTO`` (not ``DELETE``) and skips empty commits."""
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)
    tbl = iceberg._qualified(DOCKET)
    proxy = _SqlProxy(con)

    init_sql = _run_docket_merge(proxy, tmp_path, "initial", _docket("EPA-1", "EPA", "First", "2025-02-01"))
    assert "MERGE INTO" in init_sql
    assert "DELETE FROM" not in init_sql

    for batch_name, modify_date in (("same_date", "2025-02-01"), ("stale_date", "2025-01-01")):
        noop_sql = _run_docket_merge(proxy, tmp_path, batch_name, _docket("EPA-1", "EPA", batch_name, modify_date))
        assert "MERGE INTO" not in noop_sql
        assert "BEGIN TRANSACTION" not in noop_sql

    rows = con.execute(f"SELECT docket_id, title, modify_date FROM {tbl}").fetchall()
    assert rows == [("EPA-1", "First", "2025-02-01")]


def test_merge_handles_null_modify_date(tmp_path, local_catalog) -> None:
    """NULL -> NULL and dated -> NULL are no-ops; NULL -> dated upgrades via ``MERGE INTO``."""
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)
    tbl = iceberg._qualified(DOCKET)
    proxy = _SqlProxy(con)

    init_sql = _run_docket_merge(proxy, tmp_path, "initial_null", _docket("EPA-N", "EPA", "Initial", None))
    assert "MERGE INTO" in init_sql

    null_to_null_sql = _run_docket_merge(proxy, tmp_path, "null_to_null", _docket("EPA-N", "EPA", "StillNull", None))
    assert "MERGE INTO" not in null_to_null_sql
    assert "BEGIN TRANSACTION" not in null_to_null_sql

    null_to_dated_sql = _run_docket_merge(
        proxy, tmp_path, "null_to_dated", _docket("EPA-N", "EPA", "Dated", "2025-03-01")
    )
    assert "MERGE INTO" in null_to_dated_sql

    dated_to_null_sql = _run_docket_merge(proxy, tmp_path, "dated_to_null", _docket("EPA-N", "EPA", "Regressed", None))
    assert "MERGE INTO" not in dated_to_null_sql
    assert "BEGIN TRANSACTION" not in dated_to_null_sql

    rows = con.execute(f"SELECT docket_id, title, modify_date FROM {tbl}").fetchall()
    assert rows == [("EPA-N", "Dated", "2025-03-01")]


def test_merge_handles_preexisting_target_duplicates(tmp_path, local_catalog) -> None:
    """Legacy duplicate rows aggregate via MAX(modify_date) and do not fan out winners."""
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)
    tbl = iceberg._qualified(DOCKET)
    con.execute(
        f"INSERT INTO {tbl} (docket_id, agency_code, title, modify_date) VALUES "
        "('EPA-1', 'EPA', 'Null', NULL), "
        "('EPA-1', 'EPA', 'Old', '2025-01-01'), "
        "('EPA-1', 'EPA', 'New', '2025-03-01');"
    )

    winner_counts: list[int] = []

    def _record_winners_before_drop(conn, sql: str, args):
        if sql.lstrip().startswith("DROP TABLE IF EXISTS _winners_dockets"):
            winner_counts.append(conn.execute("SELECT count(*) FROM _winners_dockets").fetchone()[0])
        return conn.execute(sql, *args)

    proxy = _SqlProxy(con, _record_winners_before_drop)

    null_sql = _run_docket_merge(proxy, tmp_path, "null_incoming", _docket("EPA-1", "EPA", "null_incoming", None))
    assert "MERGE INTO" not in null_sql

    stale_sql = _run_docket_merge(
        proxy, tmp_path, "older_than_max", _docket("EPA-1", "EPA", "older_than_max", "2025-02-01")
    )
    assert "MERGE INTO" not in stale_sql

    newer_sql = _run_docket_merge(
        proxy, tmp_path, "newer_than_max", _docket("EPA-1", "EPA", "newer_than_max", "2025-05-01")
    )
    assert "MERGE INTO" in newer_sql

    assert winner_counts == [0, 0, 1]
    # MERGE INTO ... WHEN MATCHED THEN UPDATE updates all three legacy duplicates in place;
    # physical duplicate collapse happens out-of-band in dedupe_table().
    rows = con.execute(f"SELECT title, modify_date FROM {tbl} WHERE docket_id = 'EPA-1'").fetchall()
    assert rows == [("newer_than_max", "2025-05-01")] * 3


def test_export_parquet_matches_published_shape(tmp_path, local_catalog) -> None:
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)
    staging = tmp_path / "staging"
    _write_staging(
        staging,
        "EPA",
        [
            _docket("EPA-2", "EPA", "b", "2025-01-02"),
            _docket("EPA-1", "EPA", "a", "2025-01-01"),
        ],
    )
    iceberg._merge(con, iceberg._staging_files(staging, DOCKET), DOCKET)

    out = tmp_path / "output"
    out_file = iceberg._export_parquet(con, DOCKET, out)
    assert out_file == out / "dockets.parquet"

    df = pl.read_parquet(out_file)
    # Same columns as the published schema, sorted by (agency_code, modify_date).
    assert df.columns == list(DOCKET.schema)
    assert df["docket_id"].to_list() == ["EPA-1", "EPA-2"]

    rg = pq.read_metadata(out_file).row_group(0)
    cols = {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}
    assert all(c.has_offset_index for c in cols.values())
    assert cols["docket_id"].has_column_index
    assert cols["agency_code"].has_column_index
    assert not cols["abstract"].is_stats_set


def test_merge_and_export_noop_without_staging(tmp_path) -> None:
    # No staging files for dockets -> returns None and never touches the catalog.
    assert iceberg.merge_and_export(tmp_path / "empty", tmp_path / "out", DOCKET) is None


# --- comments path (catalog table + derived index) -------------------------


def test_comment_target_document_survives_catalog_merge_and_export(tmp_path, local_catalog) -> None:
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)
    legacy = _comment("C-0", "D-1", "TEST", "2025-01-01")
    legacy.pop("comment_on_document_id", None)
    source = tmp_path / "legacy.parquet"
    pl.DataFrame([legacy]).write_parquet(source)
    iceberg.seed_comments_from_parquet(con, str(source), COMMENT)

    staging = tmp_path / "staging"
    rows = []
    for i in (1, 2):
        attrs = {"agencyId": "TEST", "docketId": "D-1", "commentOnDocumentId": f"D-1-00{i}"}
        rows.append(COMMENT.extract({"data": {"id": f"C-{i}", "attributes": attrs}}))
    _write_comment_staging(staging, "TEST", rows)
    iceberg._merge(con, iceberg._staging_files(staging, COMMENT), COMMENT)
    exported = iceberg._export_parquet_by_agency(con, COMMENT, tmp_path / "out")
    assert pl.read_parquet(exported).sort("comment_id")["comment_on_document_id"].to_list() == [
        None,
        "D-1-001",
        "D-1-002",
    ]


def test_build_comments_index_counts_per_partition(tmp_path, local_catalog) -> None:
    """The index derived from the catalog must hold one row per
    (agency, docket, year, month) with the right counts and schema."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)

    staging = tmp_path / "staging"
    _write_comment_staging(
        staging,
        "EPA",
        [
            # Two comments in the same partition (EPA, EPA-1, 2025-01).
            _comment("c1", "EPA-1", "EPA", "2025-01-15T00:00:00Z"),
            _comment("c2", "EPA-1", "EPA", "2025-01-20T00:00:00Z"),
            # A different month -> its own partition.
            _comment("c3", "EPA-1", "EPA", "2025-02-03T00:00:00Z"),
            # A different docket.
            _comment("c4", "EPA-2", "EPA", "2025-01-09T00:00:00Z"),
        ],
    )
    iceberg._merge(con, iceberg._staging_files(staging, COMMENT), COMMENT)

    out = tmp_path / "output"
    index_file = iceberg._build_comments_index(con, COMMENT, out)
    assert index_file == out / "comments_index.parquet"

    df = pl.read_parquet(index_file)
    assert set(df.columns) == {"agency_code", "docket_id", "year", "month", "row_count"}
    got = {(r["agency_code"], r["docket_id"], r["year"], r["month"]): r["row_count"] for r in df.iter_rows(named=True)}
    assert got == {
        ("EPA", "EPA-1", 2025, 1): 2,
        ("EPA", "EPA-1", 2025, 2): 1,
        ("EPA", "EPA-2", 2025, 1): 1,
    }

    rg = pq.read_metadata(index_file).row_group(0)
    assert all(rg.column(i).has_offset_index and rg.column(i).has_column_index for i in range(rg.num_columns))


def test_build_comments_index_rebuilds_after_merge(tmp_path, local_catalog) -> None:
    """A second merge (new rows + a dedup'd update) must be reflected in a
    full index rebuild — the index always mirrors the current table."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)
    out = tmp_path / "output"

    s1 = tmp_path / "s1"
    _write_comment_staging(s1, "EPA", [_comment("c1", "EPA-1", "EPA", "2025-01-15T00:00:00Z")])
    iceberg._merge(con, iceberg._staging_files(s1, COMMENT), COMMENT)
    iceberg._build_comments_index(con, COMMENT, out)

    s2 = tmp_path / "s2"
    _write_comment_staging(
        s2,
        "EPA",
        [
            # Re-posted c1 (same id) must not inflate the count.
            _comment("c1", "EPA-1", "EPA", "2025-01-15T00:00:00Z", modify_date="2025-03-01T00:00:00Z"),
            _comment("c5", "EPA-1", "EPA", "2025-01-25T00:00:00Z"),
        ],
    )
    iceberg._merge(con, iceberg._staging_files(s2, COMMENT), COMMENT)
    index_file = iceberg._build_comments_index(con, COMMENT, out)

    df = pl.read_parquet(index_file)
    assert df.height == 1
    row = next(df.iter_rows(named=True))
    assert (row["agency_code"], row["docket_id"], row["year"], row["month"]) == ("EPA", "EPA-1", 2025, 1)
    assert row["row_count"] == 2  # c1 (deduped) + c5


def test_merge_comments_noop_without_staging(tmp_path) -> None:
    # No staged comments -> returns None and never touches the catalog.
    assert iceberg.merge_comments(tmp_path / "empty", COMMENT) is None


# --- catalog seed loader ---------------------------------------------------


def _write_partition(comments_dir: Path, agency: str, docket: str, year: int, month: int, rows: list[dict]) -> None:
    """Write a published-layout partition file: agency_code=/docket_id=/year=/month=/part-0.parquet."""
    part = comments_dir / f"agency_code={agency}" / f"docket_id={docket}" / f"year={year}" / f"month={month}"
    part.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema=COMMENT.schema).write_parquet(part / "part-0.parquet")


def test_seed_comments_from_parquet_loads_partition_tree(tmp_path, local_catalog) -> None:
    """The seed loader copies the published partition tree into the catalog table."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)

    comments_dir = tmp_path / "comments"
    _write_partition(
        comments_dir,
        "EPA",
        "EPA-1",
        2025,
        1,
        [
            _comment("c1", "EPA-1", "EPA", "2025-01-15T00:00:00Z"),
            _comment("c2", "EPA-1", "EPA", "2025-01-20T00:00:00Z"),
        ],
    )
    _write_partition(
        comments_dir,
        "EPA",
        "EPA-1",
        2025,
        2,
        [_comment("c3", "EPA-1", "EPA", "2025-02-03T00:00:00Z")],
    )

    glob = str(comments_dir / "agency_code=EPA/docket_id=*/year=*/month=*/part-0.parquet")
    total = iceberg.seed_comments_from_parquet(con, glob, COMMENT)
    assert total == 3

    # agency_code / docket_id survive as real columns (read with hive off).
    rows = con.execute(
        f"SELECT comment_id, agency_code, docket_id FROM {iceberg._qualified(COMMENT)} ORDER BY comment_id"
    ).fetchall()
    assert rows == [
        ("c1", "EPA", "EPA-1"),
        ("c2", "EPA", "EPA-1"),
        ("c3", "EPA", "EPA-1"),
    ]


def test_seed_comments_replace_agency_is_idempotent(tmp_path, local_catalog) -> None:
    """Loading the same agency twice with replace_agency must not duplicate rows."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)

    comments_dir = tmp_path / "comments"
    _write_partition(
        comments_dir,
        "EPA",
        "EPA-1",
        2025,
        1,
        [
            _comment("c1", "EPA-1", "EPA", "2025-01-15T00:00:00Z"),
            _comment("c2", "EPA-1", "EPA", "2025-01-20T00:00:00Z"),
        ],
    )
    glob = str(comments_dir / "agency_code=EPA/docket_id=*/year=*/month=*/part-0.parquet")

    first = iceberg.seed_comments_from_parquet(con, glob, COMMENT, replace_agency="EPA")
    assert first == 2
    # Re-running the same agency replaces, not appends.
    second = iceberg.seed_comments_from_parquet(con, glob, COMMENT, replace_agency="EPA")
    assert second == 2

    # A different agency present in the table is untouched by replacing EPA.
    _write_partition(
        comments_dir,
        "DOL",
        "DOL-1",
        2025,
        3,
        [_comment("d1", "DOL-1", "DOL", "2025-03-01T00:00:00Z")],
    )
    dol_glob = str(comments_dir / "agency_code=DOL/docket_id=*/year=*/month=*/part-0.parquet")
    iceberg.seed_comments_from_parquet(con, dol_glob, COMMENT, replace_agency="DOL")
    iceberg.seed_comments_from_parquet(con, glob, COMMENT, replace_agency="EPA")  # again
    counts = dict(
        con.execute(f"SELECT agency_code, count(*) FROM {iceberg._qualified(COMMENT)} GROUP BY agency_code").fetchall()
    )
    assert counts == {"EPA": 2, "DOL": 1}


def test_seed_comments_tolerates_missing_columns(tmp_path, local_catalog) -> None:
    """An older partition missing a later-added column loads with NULLs, not an error."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)

    # A partition file written with a reduced (older) schema — no text_content etc.
    reduced = {"comment_id": pl.Utf8, "docket_id": pl.Utf8, "agency_code": pl.Utf8, "posted_date": pl.Utf8}
    part = tmp_path / "comments" / "agency_code=EPA" / "docket_id=EPA-9" / "year=2024" / "month=5"
    part.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        [{"comment_id": "old1", "docket_id": "EPA-9", "agency_code": "EPA", "posted_date": "2024-05-01T00:00:00Z"}],
        schema=reduced,
    ).write_parquet(part / "part-0.parquet")

    glob = str(tmp_path / "comments" / "agency_code=*/docket_id=*/year=*/month=*/part-0.parquet")
    total = iceberg.seed_comments_from_parquet(con, glob, COMMENT)
    assert total == 1

    text_content = con.execute(
        f"SELECT text_content FROM {iceberg._qualified(COMMENT)} WHERE comment_id = 'old1'"
    ).fetchone()[0]
    assert text_content is None


def test_export_public_comments_rebuilds_mirror(tmp_path, local_catalog, monkeypatch) -> None:
    """export_public_comments writes the public monolith + index straight from the
    catalog, and that monolith feeds partition_comments to produce the per-agency
    tree the UI reads."""
    from spicy_regs.transforms import partition_comments

    con = local_catalog
    iceberg._ensure_table(con, COMMENT)

    staging = tmp_path / "staging"
    _write_comment_staging(
        staging,
        "EPA",
        [
            _comment("c1", "EPA-1", "EPA", "2025-01-15T00:00:00Z"),
            _comment("c2", "EPA-2", "EPA", "2025-02-03T00:00:00Z"),
        ],
    )
    _write_comment_staging(
        staging,
        "OMB",
        [
            _comment("c3", "OMB-1", "OMB", "2026-06-29T00:00:00Z"),
        ],
    )
    iceberg._merge(con, iceberg._staging_files(staging, COMMENT), COMMENT)

    # export_public_comments opens its own catalog connection; point it at the
    # local in-memory one (it closes the connection when done — safe to double-close).
    monkeypatch.setattr(iceberg, "_connect", lambda: con)

    # Simulate a successful new ETL commit between export and indexing.
    export = iceberg._export_parquet_by_agency

    def advance_catalog(connection, record_type, output_dir):
        frozen = export(connection, record_type, output_dir)
        connection.execute(f"""
            INSERT INTO {iceberg._qualified(COMMENT)}
            SELECT * REPLACE ('later' AS comment_id)
            FROM {iceberg._qualified(COMMENT)} WHERE comment_id = 'c3'
        """)
        return frozen

    monkeypatch.setattr(iceberg, "_export_parquet_by_agency", advance_catalog)
    out = tmp_path / "output"
    result = iceberg.export_public_comments(out, COMMENT)
    assert pl.read_parquet(result["index"])["row_count"].sum() == 3
    assert pl.read_parquet(result["daily"])["comment_count"].sum() == 3

    assert result["comments"] == out / "comments.parquet"
    assert result["index"] == out / "comments_index.parquet"
    monolith = pl.read_parquet(result["comments"])
    assert monolith.height == 3
    assert set(monolith["agency_code"].to_list()) == {"EPA", "OMB"}

    # The monolith drives the coarse per-agency tree the UI reads for scoped queries.
    partition_dir = partition_comments(out)
    omb_part = partition_dir / "agency_code=OMB" / "part-0.parquet"
    assert omb_part.exists()
    assert pl.read_parquet(omb_part).height == 1


def test_audit_and_dedupe_table(tmp_path, local_catalog) -> None:
    """audit_duplicates flags agencies with duplicate keys; dedupe_table collapses
    the table to one row per comment_id, keeping the latest modify_date."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)

    base = tmp_path / "seed.parquet"
    pl.DataFrame(
        [
            _comment("c1", "EPA-1", "EPA", "2025-01-01T00:00:00Z", modify_date="2025-01-01T00:00:00Z"),
            _comment("c2", "EPA-1", "EPA", "2025-01-02T00:00:00Z", modify_date="2025-01-02T00:00:00Z"),
            _comment("c3", "OMB-1", "OMB", "2025-02-01T00:00:00Z", modify_date="2025-02-01T00:00:00Z"),
        ],
        schema=COMMENT.schema,
    ).write_parquet(base)

    # seed_comments_from_parquet is a plain INSERT (no dedup) — loading twice
    # duplicates every row, mimicking the historical seed-into-catalog bug.
    iceberg.seed_comments_from_parquet(con, str(base), COMMENT)
    iceberg.seed_comments_from_parquet(con, str(base), COMMENT)

    # A newer version of c1 so dedupe must keep the latest modify_date, not just any copy.
    newer = tmp_path / "newer.parquet"
    pl.DataFrame(
        [_comment("c1", "EPA-1", "EPA", "2025-03-09T00:00:00Z", modify_date="2025-03-09T00:00:00Z")],
        schema=COMMENT.schema,
    ).write_parquet(newer)
    iceberg.seed_comments_from_parquet(con, str(newer), COMMENT)

    # State: c1 x3 (two old + one newer), c2 x2, c3 x2 = 7 rows, 3 distinct ids.
    audit = {a: (rows, distinct) for a, rows, distinct in iceberg.audit_duplicates(con, COMMENT)}
    assert audit == {"EPA": (5, 2), "OMB": (2, 1)}

    before, after = iceberg.dedupe_table(con, COMMENT)
    assert before == 7
    assert after == 3

    # Clean afterward, and c1 kept its latest modify_date.
    assert iceberg.audit_duplicates(con, COMMENT) == []
    kept = con.execute(f"SELECT modify_date FROM {iceberg._qualified(COMMENT)} WHERE comment_id = 'c1'").fetchone()[0]
    assert kept == "2025-03-09T00:00:00Z"


def test_dedupe_table_sub_batches_large_agency(tmp_path, local_catalog, monkeypatch) -> None:
    """With DEDUP_ROWS_PER_BATCH forcing multiple hash buckets per agency, the
    rebuild must still collapse to one row per comment_id (keeping the latest
    modify_date) — bucketing by the key must not drop or duplicate any comment."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)

    # 20 distinct comments, each seeded twice (a duplicate copy) plus a newer
    # version of one, so the dedup has real work per bucket.
    rows = []
    for i in range(20):
        rows.append(_comment(f"c{i}", "EPA-1", "EPA", "2025-01-01T00:00:00Z", modify_date="2025-01-01T00:00:00Z"))
    base = tmp_path / "seed.parquet"
    pl.DataFrame(rows, schema=COMMENT.schema).write_parquet(base)
    iceberg.seed_comments_from_parquet(con, str(base), COMMENT)
    iceberg.seed_comments_from_parquet(con, str(base), COMMENT)  # duplicate every row

    newer = tmp_path / "newer.parquet"
    pl.DataFrame(
        [_comment("c0", "EPA-1", "EPA", "2025-06-01T00:00:00Z", modify_date="2025-06-01T00:00:00Z")],
        schema=COMMENT.schema,
    ).write_parquet(newer)
    iceberg.seed_comments_from_parquet(con, str(newer), COMMENT)

    # Force several buckets per agency (41 rows / 5 -> 9 buckets) so the split path runs.
    monkeypatch.setenv("DEDUP_ROWS_PER_BATCH", "5")
    before, after = iceberg.dedupe_table(con, COMMENT)
    assert before == 41  # 20*2 duplicates + 1 newer c0
    assert after == 20  # one row per distinct comment_id

    assert iceberg.audit_duplicates(con, COMMENT) == []
    kept = con.execute(f"SELECT modify_date FROM {iceberg._qualified(COMMENT)} WHERE comment_id = 'c0'").fetchone()[0]
    assert kept == "2025-06-01T00:00:00Z"  # newest version survived the bucketed dedup


def test_upsert_comment_text_fills_in_place(tmp_path, local_catalog) -> None:
    """upsert_comment_text sets text_content + text_extraction_status for the
    matched rows, preserves other columns, never duplicates rows, and COALESCE
    keeps the existing text when _new_text is NULL."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)

    base = tmp_path / "seed.parquet"
    rows = [
        _comment("c1", "EPA-1", "EPA", "2025-01-01T00:00:00Z"),
        _comment("c2", "EPA-1", "EPA", "2025-01-02T00:00:00Z"),
        # c3 already has text; a NULL _new_text must not clobber it (COALESCE).
        _comment("c3", "EPA-1", "EPA", "2025-01-03T00:00:00Z"),
        # A different agency's row must be untouched.
        _comment("d1", "DOL-1", "DOL", "2025-02-01T00:00:00Z"),
    ]
    rows[2]["text_content"] = "existing text"
    rows[2]["text_extraction_status"] = "ok"
    pl.DataFrame(rows, schema=COMMENT.schema).write_parquet(base)
    iceberg.seed_comments_from_parquet(con, str(base), COMMENT)

    updates = pl.DataFrame(
        {
            "comment_id": ["c1", "c2", "c3"],
            "_new_text": ["filled one", "filled two", None],
            "_new_status": ["ok", "ok", None],
        },
        schema={"comment_id": pl.Utf8, "_new_text": pl.Utf8, "_new_status": pl.Utf8},
    )
    iceberg.upsert_comment_text(con, COMMENT, "EPA", updates)

    tbl = iceberg._qualified(COMMENT)
    # No row duplication (4 rows in, 4 rows out).
    assert con.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0] == 4

    got = dict(con.execute(f"SELECT comment_id, text_content FROM {tbl} ORDER BY comment_id").fetchall())
    assert got == {
        "c1": "filled one",
        "c2": "filled two",
        "c3": "existing text",  # COALESCE kept the existing text (NULL _new_text)
        "d1": None,  # other agency untouched
    }

    statuses = dict(con.execute(f"SELECT comment_id, text_extraction_status FROM {tbl} ORDER BY comment_id").fetchall())
    assert statuses == {"c1": "ok", "c2": "ok", "c3": "ok", "d1": None}

    # Other columns preserved (posted_date on a filled row).
    posted = con.execute(f"SELECT posted_date FROM {tbl} WHERE comment_id = 'c1'").fetchone()[0]
    assert posted == "2025-01-01T00:00:00Z"


def test_upsert_comment_text_noop_on_empty(tmp_path, local_catalog) -> None:
    """An empty updates frame leaves the table untouched (and creates no temp tables)."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)
    base = tmp_path / "seed.parquet"
    pl.DataFrame([_comment("c1", "EPA-1", "EPA", "2025-01-01T00:00:00Z")], schema=COMMENT.schema).write_parquet(base)
    iceberg.seed_comments_from_parquet(con, str(base), COMMENT)

    empty = pl.DataFrame(schema={"comment_id": pl.Utf8, "_new_text": pl.Utf8, "_new_status": pl.Utf8})
    iceberg.upsert_comment_text(con, COMMENT, "EPA", empty)

    tbl = iceberg._qualified(COMMENT)
    assert con.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0] == 1


def test_upsert_comment_text_uses_merge_into_and_dedups_target(local_catalog) -> None:
    """``upsert_comment_text`` uses ``MERGE INTO``, projects narrowly, skips unmatched updates, and breaks ties."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)
    tbl = iceberg._qualified(COMMENT)
    proxy = _SqlProxy(con)

    # Seed empty/older duplicate copies first so naive scan order would clobber extracted text or status:
    # - c1: newer modify_date wins
    # - c2: equal modify_date -> non-NULL text_content wins
    # - c3: NULL modify_date -> non-NULL text_content wins
    # - c4: equal modify_date and both text_content NULL -> non-NULL text_extraction_status wins
    con.execute(
        f"INSERT INTO {tbl} (comment_id, agency_code, comment, modify_date, text_content, text_extraction_status) "
        "VALUES "
        "('c1', 'EPA', 'body-old', '2025-01-01', NULL, NULL), "
        "('c1', 'EPA', 'body-new', '2025-03-01', 'newer', 'ok'), "
        "('c2', 'EPA', 'body-2a', '2025-01-01', NULL, NULL), "
        "('c2', 'EPA', 'body-2b', '2025-01-01', 'equal', 'ok'), "
        "('c3', 'EPA', 'body-3a', NULL, NULL, NULL), "
        "('c3', 'EPA', 'body-3b', NULL, 'null-dt', 'ok'), "
        "('c4', 'EPA', 'body-4a', '2025-01-01', NULL, NULL), "
        "('c4', 'EPA', 'body-4b', '2025-01-01', NULL, 'encrypted');"
    )
    updates = pl.DataFrame(
        {
            "comment_id": ["c1", "c2", "c3", "c4"],
            "_new_text": [None, None, None, None],
            "_new_status": ["ok", "error", "error", None],
        },
        schema={"comment_id": pl.Utf8, "_new_text": pl.Utf8, "_new_status": pl.Utf8},
    )

    iceberg.upsert_comment_text(proxy, COMMENT, "EPA", updates)

    assert "MERGE INTO" in proxy.sql
    assert "DELETE FROM" not in proxy.sql
    replacement_sql = next(sql for sql in proxy.executed if "TEMP TABLE _uct_replacement" in sql)
    assert "attachments_json" not in replacement_sql
    assert '"comment"' not in replacement_sql

    rows = con.execute(f"SELECT comment_id, text_content, text_extraction_status FROM {tbl}").fetchall()
    # All 8 legacy duplicate copies are updated in place without multiplying rows.
    assert len(rows) == 8
    assert set(rows) == {
        ("c1", "newer", "ok"),
        ("c2", "equal", "error"),
        ("c3", "null-dt", "error"),
        ("c4", None, "encrypted"),
    }
    bodies = set(con.execute(f"SELECT comment FROM {tbl} WHERE comment_id = 'c1'").fetchall())
    assert bodies == {("body-old",), ("body-new",)}

    proxy.executed.clear()
    unmatched = pl.DataFrame(
        {"comment_id": ["missing"], "_new_text": ["x"], "_new_status": ["ok"]},
        schema={"comment_id": pl.Utf8, "_new_text": pl.Utf8, "_new_status": pl.Utf8},
    )
    iceberg.upsert_comment_text(proxy, COMMENT, "EPA", unmatched)
    assert "MERGE INTO" not in proxy.sql
    assert "BEGIN TRANSACTION" not in proxy.sql


def test_dedupe_table_resumes_interrupted_swap(tmp_path, local_catalog) -> None:
    """If a prior run built the deduped sibling but died before the swap finished
    (live table dropped), dedupe_table rebuilds the live table from the sibling
    instead of rebuilding the sibling from a table that no longer exists."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)

    base = tmp_path / "seed.parquet"
    pl.DataFrame(
        [
            _comment("c1", "EPA-1", "EPA", "2025-01-01T00:00:00Z", modify_date="2025-01-01T00:00:00Z"),
            _comment("c2", "EPA-1", "EPA", "2025-01-02T00:00:00Z", modify_date="2025-01-02T00:00:00Z"),
            _comment("c3", "OMB-1", "OMB", "2025-02-01T00:00:00Z", modify_date="2025-02-01T00:00:00Z"),
        ],
        schema=COMMENT.schema,
    ).write_parquet(base)
    iceberg.seed_comments_from_parquet(con, str(base), COMMENT)

    # Simulate the interrupted-swap state: a complete deduped sibling exists but
    # the live table has already been dropped (as happens after DROP + before the
    # per-agency INSERTs finish).
    tbl = iceberg._qualified(COMMENT)
    dedup_tbl = f'{iceberg._schema_ref()}."comments_dedup"'
    col_defs = ", ".join(f'"{c}" VARCHAR' for c in COMMENT.schema)
    col_list = ", ".join(f'"{c}"' for c in COMMENT.schema)
    con.execute(f"CREATE TABLE {dedup_tbl} ({col_defs});")
    con.execute(f"INSERT INTO {dedup_tbl} ({col_list}) SELECT {col_list} FROM {tbl};")
    con.execute(f"DROP TABLE {tbl};")

    before, after = iceberg.dedupe_table(con, COMMENT)
    assert (before, after) == (3, 3)

    # Live table restored, clean, and the sibling consumed.
    assert iceberg.audit_duplicates(con, COMMENT) == []
    assert con.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0] == 3
    with pytest.raises(duckdb.Error):
        con.execute(f"SELECT 1 FROM {dedup_tbl} LIMIT 1")


def _seed_three_agencies(tmp_path, con) -> None:
    base = tmp_path / "seed.parquet"
    pl.DataFrame(
        [
            _comment("c1", "EPA-1", "EPA", "2025-01-01T00:00:00Z"),
            _comment("c2", "EPA-1", "EPA", "2025-01-02T00:00:00Z"),
            _comment("c3", "OMB-1", "OMB", "2025-02-01T00:00:00Z"),
            _comment("c4", "VA-1", "VA", "2025-03-01T00:00:00Z"),
        ],
        schema=COMMENT.schema,
    ).write_parquet(base)
    iceberg._ensure_table(con, COMMENT)
    iceberg.seed_comments_from_parquet(con, str(base), COMMENT)


def _partly_refilled_swap(con, *, marker: bool) -> tuple[str, str, str]:
    """Leave the catalog as the 2026-09-06 run did: a complete sibling, and a live
    table dropped then refilled with only some agencies (EPA, not OMB or VA)."""
    tbl = iceberg._qualified(COMMENT)
    dedup_tbl = f'{iceberg._schema_ref()}."comments_dedup"'
    marker_tbl = f'{iceberg._schema_ref()}."comments_dedup_swap"'
    col_defs = ", ".join(f'"{c}" VARCHAR' for c in COMMENT.schema)
    col_list = ", ".join(f'"{c}"' for c in COMMENT.schema)
    con.execute(f"CREATE TABLE {dedup_tbl} ({col_defs});")
    con.execute(f"INSERT INTO {dedup_tbl} ({col_list}) SELECT {col_list} FROM {tbl};")
    if marker:
        con.execute(f"CREATE TABLE {marker_tbl} (expected_rows BIGINT);")
        con.execute(f"INSERT INTO {marker_tbl} VALUES (4);")
    con.execute(f"DROP TABLE {tbl};")
    con.execute(f"CREATE TABLE {tbl} ({col_defs});")
    con.execute(f"INSERT INTO {tbl} ({col_list}) SELECT {col_list} FROM {dedup_tbl} WHERE agency_code = 'EPA';")
    return tbl, dedup_tbl, marker_tbl


def test_dedupe_table_resumes_partly_refilled_swap_from_marker(tmp_path, local_catalog) -> None:
    """#197: a swap that died partway through the per-agency refill leaves a live
    table that exists but is short. The marker must send the re-run back to the
    sibling, not rebuild from the short live table and drop the sibling."""
    con = local_catalog
    _seed_three_agencies(tmp_path, con)
    tbl, dedup_tbl, marker_tbl = _partly_refilled_swap(con, marker=True)

    before, after = iceberg.dedupe_table(con, COMMENT)
    assert (before, after) == (4, 4)

    agencies = {r[0] for r in con.execute(f"SELECT DISTINCT agency_code FROM {tbl}").fetchall()}
    assert agencies == {"EPA", "OMB", "VA"}
    for ident in (dedup_tbl, marker_tbl):
        with pytest.raises(duckdb.Error):
            con.execute(f"SELECT 1 FROM {ident} LIMIT 1")


def test_dedupe_table_refuses_to_discard_sibling_holding_lost_agencies(tmp_path, local_catalog) -> None:
    """Without a marker (a swap interrupted before markers existed), a sibling
    holding agencies the live table lacks is the only full copy. Refuse instead of
    dropping it."""
    con = local_catalog
    _seed_three_agencies(tmp_path, con)
    _, dedup_tbl, _ = _partly_refilled_swap(con, marker=False)

    with pytest.raises(RuntimeError, match="Refusing to discard the sibling"):
        iceberg.dedupe_table(con, COMMENT)
    assert con.execute(f"SELECT count(*) FROM {dedup_tbl}").fetchone()[0] == 4


def test_dedupe_table_discards_stale_sibling_from_interrupted_build(tmp_path, local_catalog) -> None:
    """A sibling left by a build that died before the swap is a subset of the live
    table, so the re-run discards it and rebuilds from the live table."""
    con = local_catalog
    _seed_three_agencies(tmp_path, con)
    tbl = iceberg._qualified(COMMENT)
    dedup_tbl = f'{iceberg._schema_ref()}."comments_dedup"'
    col_defs = ", ".join(f'"{c}" VARCHAR' for c in COMMENT.schema)
    col_list = ", ".join(f'"{c}"' for c in COMMENT.schema)
    con.execute(f"CREATE TABLE {dedup_tbl} ({col_defs});")
    con.execute(f"INSERT INTO {dedup_tbl} ({col_list}) SELECT {col_list} FROM {tbl} WHERE agency_code = 'EPA';")

    before, after = iceberg.dedupe_table(con, COMMENT)
    assert (before, after) == (4, 4)
    assert con.execute(f"SELECT count(DISTINCT agency_code) FROM {tbl}").fetchone()[0] == 3


class _FlakyInsert:
    """Proxy a DuckDB connection, failing the first swap INSERT for one agency
    the way the catalog's 502 did."""

    def __init__(self, con, agency: str, commit_anyway: bool = False) -> None:
        self._con, self._agency, self._commit_anyway = con, agency, commit_anyway
        self.failed = False

    def execute(self, sql: str, *args):
        target = f"INSERT INTO {iceberg._qualified(COMMENT)} ("
        if not self.failed and sql.startswith(target) and f"agency_code = '{self._agency}'" in sql:
            self.failed = True
            if self._commit_anyway:
                self._con.execute(sql, *args)
            raise duckdb.HTTPException("HTTP Error: Bad Gateway (HTTP code 502)")
        return self._con.execute(sql, *args)


@pytest.mark.parametrize("commit_anyway", [False, True])
def test_dedupe_swap_retries_a_transient_insert_failure(tmp_path, local_catalog, monkeypatch, commit_anyway) -> None:
    """A transient error on one agency's swap INSERT is retried, and an INSERT
    that committed despite the error is not repeated."""
    monkeypatch.setattr(iceberg.time, "sleep", lambda _s: None)
    con = local_catalog
    _seed_three_agencies(tmp_path, con)
    flaky = _FlakyInsert(con, "OMB", commit_anyway=commit_anyway)

    before, after = iceberg.dedupe_table(flaky, COMMENT)
    assert flaky.failed
    assert (before, after) == (4, 4)
    tbl = iceberg._qualified(COMMENT)
    assert con.execute(f"SELECT count(*) FROM {tbl} WHERE agency_code = 'OMB'").fetchone()[0] == 1


def _write_snapshot(path: Path, rows: list[dict]) -> None:
    """A published monolithic {name}.parquet snapshot."""
    pl.DataFrame(rows, schema={c: pl.Utf8 for c in DOCKET.schema}).write_parquet(path)


def test_backfill_inserts_only_missing_keys(tmp_path, local_catalog) -> None:
    """The cutover repair: historical rows land, post-cutover rows are untouched."""
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)

    # The catalog holds only post-cutover rows - the production failure shape.
    _write_staging(tmp_path / "staging", "EPA", [_docket("EPA-NEW", "EPA", "post-cutover", "2026-08-01T00:00:00Z")])
    iceberg._merge(con, iceberg._staging_files(tmp_path / "staging", DOCKET), DOCKET)

    snapshot = tmp_path / "dockets.parquet"
    _write_snapshot(
        snapshot,
        [
            _docket("EPA-OLD", "EPA", "historical", "2015-01-01T00:00:00Z"),
            _docket("EPA-NEW", "EPA", "STALE SNAPSHOT COPY", "2026-07-02T00:00:00Z"),
        ],
    )

    inserted, total = iceberg.backfill_missing_from_parquet(con, str(snapshot), DOCKET)
    assert (inserted, total) == (1, 2)

    rows = dict(con.execute(f"SELECT docket_id, title FROM {iceberg._qualified(DOCKET)} ORDER BY docket_id").fetchall())
    assert rows["EPA-OLD"] == "historical"
    # The newer catalog row must win - backfilling must never roll it back.
    assert rows["EPA-NEW"] == "post-cutover"


def test_backfill_is_idempotent(tmp_path, local_catalog) -> None:
    """A re-run inserts nothing: the backfill does a plain INSERT with no dedup."""
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)

    snapshot = tmp_path / "dockets.parquet"
    _write_snapshot(snapshot, [_docket("EPA-1", "EPA", "one", "2025-01-01T00:00:00Z")])

    assert iceberg.backfill_missing_from_parquet(con, str(snapshot), DOCKET) == (1, 1)
    assert iceberg.backfill_missing_from_parquet(con, str(snapshot), DOCKET) == (0, 1)


def test_backfill_dedups_a_repeated_source_key(tmp_path, local_catalog) -> None:
    """A snapshot with repeats cannot fan out into duplicate catalog rows."""
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)

    snapshot = tmp_path / "dockets.parquet"
    _write_snapshot(
        snapshot,
        [
            _docket("EPA-1", "EPA", "older", "2025-01-01T00:00:00Z"),
            _docket("EPA-1", "EPA", "newer", "2025-06-01T00:00:00Z"),
        ],
    )

    inserted, total = iceberg.backfill_missing_from_parquet(con, str(snapshot), DOCKET)
    assert (inserted, total) == (1, 1)
    title = con.execute(f"SELECT title FROM {iceberg._qualified(DOCKET)}").fetchone()[0]
    assert title == "newer"


def test_backfill_survives_a_null_key_in_the_catalog(tmp_path, local_catalog) -> None:
    """NOT IN would return NULL for every row here and insert nothing; the anti-join must not."""
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)
    con.execute(f"INSERT INTO {iceberg._qualified(DOCKET)} (docket_id) VALUES (NULL);")

    snapshot = tmp_path / "dockets.parquet"
    _write_snapshot(snapshot, [_docket("EPA-1", "EPA", "one", "2025-01-01T00:00:00Z")])

    inserted, _total = iceberg.backfill_missing_from_parquet(con, str(snapshot), DOCKET)
    assert inserted == 1


def test_backfill_skips_null_keys_in_the_source(tmp_path, local_catalog) -> None:
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)

    snapshot = tmp_path / "dockets.parquet"
    _write_snapshot(
        snapshot,
        [
            _docket("EPA-1", "EPA", "one", "2025-01-01T00:00:00Z"),
            {col: None for col in DOCKET.schema},
        ],
    )

    inserted, total = iceberg.backfill_missing_from_parquet(con, str(snapshot), DOCKET)
    assert (inserted, total) == (1, 1)


def test_backfill_rejects_a_source_without_the_key_column(tmp_path, local_catalog) -> None:
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)

    snapshot = tmp_path / "wrong.parquet"
    pl.DataFrame({"agency_code": ["EPA"], "modify_date": ["2025-01-01T00:00:00Z"]}).write_parquet(snapshot)

    with pytest.raises(RuntimeError, match="docket_id"):
        iceberg.backfill_missing_from_parquet(con, str(snapshot), DOCKET)


# --- interrupted writes (#202) ---------------------------------------------


class _InsertFails:
    """Connection proxy whose catalog INSERT raises after the DELETE has run,
    standing in for a job killed between the two statements."""

    def __init__(self, con) -> None:
        self._con = con

    def execute(self, sql: str, *args):
        if sql.lstrip().startswith(f"INSERT INTO {iceberg._CATALOG_ALIAS}"):
            raise KeyboardInterrupt("killed mid-upsert")
        return self._con.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._con, name)


def _fail_after_merge(con, sql: str, args):
    """Execute catalog MERGE INTO inside the open transaction, then raise before COMMIT."""
    res = con.execute(sql, *args)
    if sql.lstrip().startswith(f"MERGE INTO {iceberg._CATALOG_ALIAS}"):
        raise KeyboardInterrupt("killed mid-merge")
    return res


def test_merge_interrupted_keeps_existing_rows(tmp_path, local_catalog) -> None:
    con = local_catalog
    iceberg._ensure_table(con, DOCKET)
    staging = tmp_path / "staging"
    _write_staging(staging, "EPA", [_docket("EPA-1", "EPA", "First", "2025-01-01")])
    iceberg._merge(con, iceberg._staging_files(staging, DOCKET), DOCKET)

    staging2 = tmp_path / "staging2"
    _write_staging(staging2, "EPA", [_docket("EPA-1", "EPA", "First UPDATED", "2025-02-01")])
    proxy = _SqlProxy(con, _fail_after_merge)
    with pytest.raises(KeyboardInterrupt):
        iceberg._merge(proxy, iceberg._staging_files(staging2, DOCKET), DOCKET)

    assert "ROLLBACK;" in proxy.executed
    assert "COMMIT;" not in proxy.executed
    rows = con.execute(f"SELECT docket_id, title FROM {iceberg._qualified(DOCKET)}").fetchall()
    assert rows == [("EPA-1", "First")]
    assert con.execute("SELECT table_name FROM duckdb_tables() WHERE temporary").fetchall() == []


def test_seed_replace_agency_interrupted_leaves_agency_intact(tmp_path, local_catalog) -> None:
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)
    base = tmp_path / "seed.parquet"
    rows = [
        _comment("c1", "EPA-1", "EPA", "2025-01-01T00:00:00Z"),
        _comment("c2", "EPA-1", "EPA", "2025-01-02T00:00:00Z"),
    ]
    pl.DataFrame(rows, schema=COMMENT.schema).write_parquet(base)
    iceberg.seed_comments_from_parquet(con, str(base), COMMENT, replace_agency="EPA")

    with pytest.raises(KeyboardInterrupt):
        iceberg.seed_comments_from_parquet(_InsertFails(con), str(base), COMMENT, replace_agency="EPA")

    assert con.execute(f"SELECT count(*) FROM {iceberg._qualified(COMMENT)}").fetchone()[0] == 2


def test_upsert_comment_text_interrupted_keeps_rows(tmp_path, local_catalog) -> None:
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)
    base = tmp_path / "seed.parquet"
    pl.DataFrame([_comment("c1", "EPA-1", "EPA", "2025-01-01T00:00:00Z")], schema=COMMENT.schema).write_parquet(base)
    iceberg.seed_comments_from_parquet(con, str(base), COMMENT)

    updates = pl.DataFrame(
        {"comment_id": ["c1"], "_new_text": ["filled"], "_new_status": ["ok"]},
        schema={"comment_id": pl.Utf8, "_new_text": pl.Utf8, "_new_status": pl.Utf8},
    )
    proxy = _SqlProxy(con, _fail_after_merge)
    with pytest.raises(KeyboardInterrupt):
        iceberg.upsert_comment_text(proxy, COMMENT, "EPA", updates)

    assert "ROLLBACK;" in proxy.executed
    assert "COMMIT;" not in proxy.executed
    tbl = iceberg._qualified(COMMENT)
    assert con.execute(f"SELECT comment_id, text_content FROM {tbl}").fetchall() == [("c1", None)]
    assert con.execute("SELECT table_name FROM duckdb_tables() WHERE temporary").fetchall() == []


@pytest.mark.parametrize("operation", ["merge", "upsert_comment_text"])
def test_cleanup_drop_failure_does_not_mask_http_error(tmp_path, local_catalog, operation: str) -> None:
    """Cleanup DROP errors in finally: must not mask a retryable HTTPException."""
    con = local_catalog

    def _fail_merge_and_cleanup(conn, sql: str, args):
        stripped = sql.lstrip()
        if stripped.startswith(f"MERGE INTO {iceberg._CATALOG_ALIAS}"):
            raise duckdb.HTTPException("HTTP Error: Bad Gateway (HTTP code 502)")
        if stripped == "ROLLBACK;" or stripped.startswith("DROP TABLE IF EXISTS"):
            raise duckdb.TransactionException("Current transaction is aborted")
        return conn.execute(sql, *args)

    proxy = _SqlProxy(con, _fail_merge_and_cleanup)
    if operation == "merge":
        iceberg._ensure_table(con, DOCKET)
        with pytest.raises(duckdb.HTTPException, match="502"):
            _run_docket_merge(proxy, tmp_path, "batch", _docket("EPA-1", "EPA", "First", "2025-01-01"))
    else:
        iceberg._ensure_table(con, COMMENT)
        con.execute(f"INSERT INTO {iceberg._qualified(COMMENT)} (comment_id, agency_code) VALUES ('c1', 'EPA');")
        updates = pl.DataFrame(
            {"comment_id": ["c1"], "_new_text": ["x"], "_new_status": ["ok"]},
            schema={"comment_id": pl.Utf8, "_new_text": pl.Utf8, "_new_status": pl.Utf8},
        )
        with pytest.raises(duckdb.HTTPException, match="502"):
            iceberg.upsert_comment_text(proxy, COMMENT, "EPA", updates)

    drop_attempts = [sql for sql in proxy.executed if sql.startswith("DROP TABLE IF EXISTS")]
    assert len(drop_attempts) == 2


# --- transient catalog errors (R2 5xx) are retried from a fresh connection ---


@pytest.mark.parametrize(
    ("message", "transient"),
    [
        ("HTTP Error: HTTP GET error on 'x/metadata/m0.avro' (HTTP 500)", True),
        ("HTTP Error: Bad Gateway (HTTP code 502)", True),
        ("HTTP Error: Too Many Requests (HTTP 429)", True),
        ("HTTP Error: Forbidden (HTTP 403)", False),
    ],
)
def test_is_transient_catalog_error(message, transient) -> None:
    assert iceberg._is_transient_catalog_error(duckdb.HTTPException(message)) is transient


def test_is_transient_catalog_error_ignores_non_http_errors() -> None:
    assert not iceberg._is_transient_catalog_error(duckdb.CatalogException("HTTP 500 in a table name"))


@pytest.mark.parametrize(
    "message",
    [
        # The two 2026-12-03 ETL failures, verbatim.
        "Invalid Input Error: Cannot read file header: Cannot read map key: Cannot allocate buffer for string value",
        "Invalid Input Error: Cannot read file header: Cannot read bytes value: Cannot allocate buffer for bytes value",
    ],
)
def test_is_transient_catalog_error_retries_a_garbled_metadata_read(message) -> None:
    assert iceberg._is_transient_catalog_error(duckdb.InvalidInputException(message))


def test_is_transient_catalog_error_ignores_other_invalid_input() -> None:
    assert not iceberg._is_transient_catalog_error(
        duckdb.InvalidInputException("Invalid Input Error: Could not convert string 'x' to INT32")
    )


class _FailFirstMerges:
    """Hand out local-catalog connections whose first ``n`` uses fail the way
    R2's 500 did mid-MERGE, after the staging read."""

    def __init__(
        self,
        con,
        n: int,
        message: str = "HTTP Error: GET error on 'm0.avro' (HTTP 500)",
        error: type[Exception] = duckdb.HTTPException,
    ) -> None:
        self._con, self._remaining, self._message, self._error = con, n, message, error
        self.connects = 0

    def connect(self):
        self.connects += 1
        outer = self

        class _Con:
            def execute(self, sql: str, *args):
                if outer._remaining and "LEFT JOIN" in sql:
                    outer._remaining -= 1
                    raise outer._error(outer._message)
                return outer._con.execute(sql, *args)

            def sql(self, query: str, *args):
                return outer._con.sql(query, *args)

            def close(self) -> None:  # the fixture owns the real connection
                pass

        return _Con()


def test_merge_and_export_retries_a_transient_catalog_error(tmp_path, local_catalog, monkeypatch) -> None:
    monkeypatch.setattr(iceberg.time, "sleep", lambda _s: None)
    flaky = _FailFirstMerges(local_catalog, n=2)
    monkeypatch.setattr(iceberg, "_connect", flaky.connect)
    staging = tmp_path / "staging"
    _write_staging(staging, "EPA", [_docket("EPA-1", "EPA", "First", "2025-01-01")])

    out = iceberg.merge_and_export(staging, tmp_path / "out", DOCKET)

    assert out is not None and out.exists()
    assert flaky.connects == 3
    assert local_catalog.execute(f"SELECT count(*) FROM {iceberg._qualified(DOCKET)}").fetchone()[0] == 1


def test_merge_and_export_retries_a_garbled_metadata_read(tmp_path, local_catalog, monkeypatch) -> None:
    monkeypatch.setattr(iceberg.time, "sleep", lambda _s: None)
    flaky = _FailFirstMerges(
        local_catalog,
        n=1,
        message="Invalid Input Error: Cannot read file header: Cannot read map key: Cannot allocate buffer for string value",
        error=duckdb.InvalidInputException,
    )
    monkeypatch.setattr(iceberg, "_connect", flaky.connect)
    staging = tmp_path / "staging"
    _write_staging(staging, "EPA", [_docket("EPA-1", "EPA", "First", "2025-01-01")])

    out = iceberg.merge_and_export(staging, tmp_path / "out", DOCKET)

    assert out is not None and out.exists()
    assert flaky.connects == 2
    assert local_catalog.execute(f"SELECT count(*) FROM {iceberg._qualified(DOCKET)}").fetchone()[0] == 1


def test_merge_and_export_gives_up_after_max_attempts(tmp_path, local_catalog, monkeypatch) -> None:
    monkeypatch.setattr(iceberg.time, "sleep", lambda _s: None)
    flaky = _FailFirstMerges(local_catalog, n=10**6)
    monkeypatch.setattr(iceberg, "_connect", flaky.connect)
    staging = tmp_path / "staging"
    _write_staging(staging, "EPA", [_docket("EPA-1", "EPA", "First", "2025-01-01")])

    with pytest.raises(duckdb.HTTPException, match="HTTP 500"):
        iceberg.merge_and_export(staging, tmp_path / "out", DOCKET)
    assert flaky.connects == iceberg._CATALOG_MAX_ATTEMPTS


def test_merge_and_export_does_not_retry_a_client_error(tmp_path, local_catalog, monkeypatch) -> None:
    monkeypatch.setattr(iceberg.time, "sleep", lambda _s: None)
    flaky = _FailFirstMerges(local_catalog, n=1, message="HTTP Error: Forbidden (HTTP 403)")
    monkeypatch.setattr(iceberg, "_connect", flaky.connect)
    staging = tmp_path / "staging"
    _write_staging(staging, "EPA", [_docket("EPA-1", "EPA", "First", "2025-01-01")])

    with pytest.raises(duckdb.HTTPException, match="403"):
        iceberg.merge_and_export(staging, tmp_path / "out", DOCKET)
    assert flaky.connects == 1


def test_merge_comments_retries_a_transient_catalog_error(tmp_path, local_catalog, monkeypatch) -> None:
    monkeypatch.setattr(iceberg.time, "sleep", lambda _s: None)
    flaky = _FailFirstMerges(local_catalog, n=1)
    monkeypatch.setattr(iceberg, "_connect", flaky.connect)
    staging = tmp_path / "staging"
    _write_comment_staging(staging, "EPA", [_comment("EPA-1-0001", "EPA-1", "EPA", "2025-01-01")])

    monkeypatch.setattr(iceberg, "_build_comments_index", lambda *args: pytest.fail("full index scan at ingest"))
    iceberg.merge_comments(staging, COMMENT)

    assert flaky.connects == 2
    assert local_catalog.execute(f"SELECT count(*) FROM {iceberg._qualified(COMMENT)}").fetchone()[0] == 1


def _setting(con, name: str):
    row = con.execute(f"SELECT current_setting('{name}')").fetchone()
    assert row is not None
    return row[0]


def test_tune_for_export_defaults_and_overrides(tmp_path, monkeypatch) -> None:
    """The mirror export caps DuckDB threads + memory so the full-table sort spills
    instead of OOM-ing the runner, and env vars override the defaults."""
    import duckdb

    for var in ("MIRROR_DUCKDB_MEMORY_LIMIT", "MIRROR_DUCKDB_THREADS", "MIRROR_DUCKDB_TEMP_DIR"):
        monkeypatch.delenv(var, raising=False)
    con = duckdb.connect()
    iceberg._tune_for_export(con)
    assert _setting(con, "threads") == iceberg._EXPORT_THREADS
    assert _setting(con, "preserve_insertion_order") is False
    default_limit = _setting(con, "memory_limit")

    spill = tmp_path / "spill"
    monkeypatch.setenv("MIRROR_DUCKDB_MEMORY_LIMIT", "1GB")
    monkeypatch.setenv("MIRROR_DUCKDB_THREADS", "1")
    monkeypatch.setenv("MIRROR_DUCKDB_TEMP_DIR", str(spill))
    con = duckdb.connect()
    iceberg._tune_for_export(con)
    assert _setting(con, "threads") == 1
    assert _setting(con, "memory_limit") != default_limit
    assert _setting(con, "temp_directory") == str(spill)
    assert spill.is_dir()


def test_export_parquet_by_agency_matches_global_sort(tmp_path, local_catalog) -> None:
    """The bucketed per-agency export writes the same rows, columns, and order as the
    single global ORDER BY it replaces, including NULL agencies (last) and agency
    codes that aren't path-safe."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)
    agencies = ["EPA", "OMB", "ACF", "A/B 'x'", None, "", "Å", "A", "AA"]
    rows = []
    for i in range(60):
        agency = agencies[i % len(agencies)]
        day = 1 + (i * 7) % 28  # scrambled modify_date within each agency
        rows.append(_comment(f"c{i}", f"D-{i}", agency, f"2025-03-{day:02d}T00:00:00Z"))
    staging = tmp_path / "staging"
    _write_comment_staging(staging, "ALL", rows)
    iceberg._merge(con, iceberg._staging_files(staging, COMMENT), COMMENT)

    out = tmp_path / "bucketed"
    result = iceberg._export_parquet_by_agency(con, COMMENT, out)
    assert result == out / "comments.parquet"
    assert not (out / ".comments_by_agency").exists()
    assert not (out / "comments.tmp.parquet").exists()
    assert not list(out.glob(".*.partial"))

    expected = pl.read_parquet(iceberg._export_parquet(con, COMMENT, tmp_path / "global"))
    got = pl.read_parquet(result)
    assert got.columns == expected.columns
    assert got.height == 60
    # Same (agency_code, modify_date, comment_id) deterministic order.
    assert got.rows() == expected.rows()
    assert got["agency_code"][-1] is None

    for path in (result, tmp_path / "global" / "comments.parquet"):
        rg = pq.read_metadata(path).row_group(0)
        cols = {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}
        assert all(c.has_offset_index for c in cols.values())
        assert all(cols[c].has_column_index for c in ("comment_id", "docket_id", "agency_code"))
        assert not any(cols[c].is_stats_set for c in ("comment", "text_content", "attachments_json"))


def test_export_parquet_by_agency_empty_table(tmp_path, local_catalog) -> None:
    """An empty catalog table still yields a schema-correct, zero-row monolith."""
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)
    result = iceberg._export_parquet_by_agency(con, COMMENT, tmp_path / "out")
    got = pl.read_parquet(result)
    assert got.height == 0
    assert got.columns == list(COMMENT.schema)


def test_export_parquet_by_agency_many_buckets_multi_file(tmp_path, local_catalog, monkeypatch) -> None:
    """More than nine agencies (bucket 10 must follow bucket 9, not 1) with a flush
    threshold small enough that each bucket is written as several files."""
    monkeypatch.setattr(iceberg, "_BUCKET_FLUSH_ROWS", 2)
    con = local_catalog
    iceberg._ensure_table(con, COMMENT)
    rows = [
        _comment(f"c{i}", f"D-{i}", f"AG{i % 12:02d}", f"2025-01-{1 + (i * 5) % 28:02d}T00:00:00Z") for i in range(120)
    ]
    staging = tmp_path / "staging"
    _write_comment_staging(staging, "ALL", rows)
    iceberg._merge(con, iceberg._staging_files(staging, COMMENT), COMMENT)

    got = pl.read_parquet(iceberg._export_parquet_by_agency(con, COMMENT, tmp_path / "out"))
    keys = got.select("agency_code", "modify_date").rows()
    assert len(keys) == 120
    assert keys == sorted(keys)


# --- whole-table rebuild (dockets compaction) --------------------------------


class _RecordingCon:
    """Proxy a DuckDB connection and keep every statement it runs."""

    def __init__(self, con) -> None:
        self._con, self.sql = con, []

    def execute(self, sql: str, *args):
        self.sql.append(sql)
        return self._con.execute(sql, *args)


def _seed_dockets(tmp_path, con, rows: list[dict], name: str = "seed") -> None:
    iceberg._ensure_table(con, DOCKET)
    path = tmp_path / f"{name}.parquet"
    pl.DataFrame(rows, schema=DOCKET.schema).write_parquet(path)
    iceberg.seed_comments_from_parquet(con, str(path), DOCKET)


def _inserts_into(rec: _RecordingCon, ident: str) -> int:
    return sum(1 for s in rec.sql if s.lstrip().startswith(f"INSERT INTO {ident} ("))


def test_dedupe_table_whole_table_rebuilds_in_one_commit_each(tmp_path, local_catalog) -> None:
    """whole_table dedups like the per-agency path but writes the sibling and the
    rebuilt live table with one INSERT each, whatever the number of agencies."""
    con = local_catalog
    rows = [
        _docket("EPA-1", "EPA", "Old", "2025-01-01T00:00:00Z"),
        _docket("EPA-2", "EPA", "Two", "2025-01-02T00:00:00Z"),
        _docket("OMB-1", "OMB", "One", "2025-02-01T00:00:00Z"),
        _docket("FWS-1", "FWS", "One", "2025-02-02T00:00:00Z"),
    ]
    _seed_dockets(tmp_path, con, rows)
    _seed_dockets(tmp_path, con, rows)  # every row twice
    _seed_dockets(tmp_path, con, [_docket("EPA-1", "EPA", "New", "2025-03-09T00:00:00Z")], name="newer")

    rec = _RecordingCon(con)
    before, after = iceberg.dedupe_table(rec, DOCKET, whole_table=True)

    assert (before, after) == (9, 4)
    tbl = iceberg._qualified(DOCKET)
    assert _inserts_into(rec, f'{iceberg._schema_ref()}."dockets_dedup"') == 1
    assert _inserts_into(rec, tbl) == 1
    assert iceberg.audit_duplicates(con, DOCKET) == []
    kept = con.execute(f"SELECT title, modify_date FROM {tbl} WHERE docket_id = 'EPA-1'").fetchone()
    assert kept == ("New", "2025-03-09T00:00:00Z")
    # Sibling and marker are gone, and the local copy was dropped.
    for leftover in ("dockets_dedup", "dockets_dedup_swap"):
        with pytest.raises(duckdb.Error):
            con.execute(f'SELECT 1 FROM {iceberg._schema_ref()}."{leftover}" LIMIT 1')
    with pytest.raises(duckdb.Error):
        con.execute("SELECT 1 FROM _compact_dockets LIMIT 1")


def test_dedupe_table_whole_table_compacts_a_clean_table(tmp_path, local_catalog) -> None:
    """With no duplicates the rebuild still runs (that is the compaction) and keeps every row."""
    con = local_catalog
    rows = [
        _docket("EPA-1", "EPA", "One", "2025-01-01T00:00:00Z"),
        _docket("OMB-1", "OMB", "One", "2025-02-01T00:00:00Z"),
        {**_docket("", "", "Keyless", "2025-02-03T00:00:00Z"), "docket_id": None, "agency_code": None},
    ]
    _seed_dockets(tmp_path, con, rows)

    before, after = iceberg.dedupe_table(con, DOCKET, whole_table=True)

    assert (before, after) == (3, 3)
    got = con.execute(
        f"SELECT docket_id, title FROM {iceberg._qualified(DOCKET)} ORDER BY docket_id NULLS FIRST"
    ).fetchall()
    assert got == [(None, "Keyless"), ("EPA-1", "One"), ("OMB-1", "One")]


def test_dedupe_table_whole_table_resumes_a_partly_refilled_swap(tmp_path, local_catalog) -> None:
    """A whole-table swap that died after the DROP is resumed from the sibling."""
    con = local_catalog
    rows = [
        _docket("EPA-1", "EPA", "One", "2025-01-01T00:00:00Z"),
        _docket("OMB-1", "OMB", "One", "2025-02-01T00:00:00Z"),
    ]
    _seed_dockets(tmp_path, con, rows)
    tbl = iceberg._qualified(DOCKET)
    dedup_tbl = f'{iceberg._schema_ref()}."dockets_dedup"'
    marker = f'{iceberg._schema_ref()}."dockets_dedup_swap"'
    col_defs = ", ".join(f'"{c}" VARCHAR' for c in DOCKET.schema)
    con.execute(f"CREATE TABLE {dedup_tbl} ({col_defs});")
    con.execute(f"INSERT INTO {dedup_tbl} SELECT * FROM {tbl};")
    con.execute(f"CREATE TABLE {marker} (expected_rows BIGINT);")
    con.execute(f"INSERT INTO {marker} VALUES (2);")
    con.execute(f"DELETE FROM {tbl} WHERE agency_code = 'OMB';")  # partly refilled

    before, after = iceberg.dedupe_table(con, DOCKET, whole_table=True)

    assert (before, after) == (2, 2)
    assert con.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0] == 2
    with pytest.raises(duckdb.Error):
        con.execute(f"SELECT 1 FROM {marker} LIMIT 1")


def test_merge_and_export_refuses_while_a_swap_is_pending(tmp_path, local_catalog, monkeypatch) -> None:
    """A merge during an unfinished swap would recreate the live table empty and
    export only the new rows over the public snapshot; it must stop instead."""
    con = local_catalog
    _seed_dockets(tmp_path, con, [_docket("EPA-1", "EPA", "One", "2025-01-01T00:00:00Z")])
    con.execute(f'CREATE TABLE {iceberg._schema_ref()}."dockets_dedup_swap" (expected_rows BIGINT);')
    con.execute(f"DROP TABLE {iceberg._qualified(DOCKET)};")
    monkeypatch.setattr(iceberg, "_connect", _FailFirstMerges(con, n=0).connect)
    staging = tmp_path / "staging"
    _write_staging(staging, "OMB", [_docket("OMB-1", "OMB", "New", "2025-03-01T00:00:00Z")])

    with pytest.raises(RuntimeError, match="interrupted rebuild of dockets"):
        iceberg.merge_and_export(staging, tmp_path / "out", DOCKET)
    assert not (tmp_path / "out" / "dockets.parquet").exists()
