"""Unit tests for the SereneDB adapter, read-only SQL guard, bot-protected embedder, and bootstrap SQL."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest

from spicy_regs import serenedb


class _FakeCursor:
    def __init__(self, responses: list[tuple[list[str], list[tuple[Any, ...]]]]) -> None:
        self._responses = list(responses)
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []
        self.description: list[tuple[str]] | None = None
        self._rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> None:
        self.executed.append((sql, params))
        if not self._responses:
            self.description = None
            self._rows = []
            return
        cols, rows = self._responses.pop(0)
        self.description = [(c,) for c in cols] if cols else None
        self._rows = list(rows)

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
        return list(self._rows[:size])


class _FakeConn:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor
        self.closed = False

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def close(self) -> None:
        self.closed = True


def _unit_vec(seed: float = 1.0) -> list[float]:
    vec = [0.0] * serenedb.EMBEDDING_DIMS
    vec[0] = seed
    return vec


# --- DSN & backend resolution ------------------------------------------------


def test_resolve_dsn_and_backend_defaults(monkeypatch):
    monkeypatch.delenv("SERENEDB_DSN", raising=False)
    monkeypatch.delenv("SPICY_REGS_SQL_BACKEND", raising=False)
    assert serenedb.resolve_dsn() is None
    assert serenedb.is_configured() is False
    assert serenedb.resolve_sql_backend() == "duckdb"


def test_resolve_sql_backend_prefers_serenedb_when_dsn_set_with_duckdb_override(monkeypatch):
    monkeypatch.setenv("SERENEDB_DSN", "postgresql://spicy_mcp_ro:pw@127.0.0.1:7890/postgres")
    monkeypatch.delenv("SPICY_REGS_SQL_BACKEND", raising=False)
    assert serenedb.resolve_sql_backend() == "serenedb"

    monkeypatch.setenv("SPICY_REGS_SQL_BACKEND", "duckdb")
    assert serenedb.resolve_sql_backend() == "duckdb"


@pytest.mark.parametrize(
    "bad_dsn", ["http://localhost:7890/db", "postgresql:///nohost", "postgresql://a@b/db\nSET x=1"]
)
def test_resolve_dsn_rejects_invalid(monkeypatch, bad_dsn):
    monkeypatch.setenv("SERENEDB_DSN", bad_dsn)
    with pytest.raises(RuntimeError):
        serenedb.resolve_dsn()


def test_resolve_sql_backend_rejects_serenedb_without_dsn(monkeypatch):
    monkeypatch.delenv("SERENEDB_DSN", raising=False)
    monkeypatch.setenv("SPICY_REGS_SQL_BACKEND", "serenedb")
    with pytest.raises(RuntimeError, match="SERENEDB_DSN"):
        serenedb.resolve_sql_backend()


# --- Zero-dependency SQL guard & placeholder adaptation ----------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "WITH cte AS (SELECT * FROM dockets) SELECT * FROM cte LIMIT 5",
        "FROM comments LIMIT 1",
        "DESCRIBE dockets",
        "SHOW ALL TABLES",
        "SUMMARIZE dockets",
        "VALUES (1), (2)",
        "EXPLAIN SELECT count(*) FROM dockets",
        "/* leading /* nested */ comment */ SELECT 'SET statement_timeout=0; DROP TABLE x'",
        "SELECT $$DROP TABLE comments; SET statement_timeout = '0'$$ AS literal_text",
        "SELECT 1 -- SET statement_timeout = 0",
    ],
)
def test_first_disallowed_statement_allows_read_queries(sql):
    assert serenedb.first_disallowed_statement(sql) is None


@pytest.mark.parametrize(
    "sql,expected",
    [
        ("SET statement_timeout = '0'", "SET"),
        ("RESET ALL", "RESET"),
        ("SELECT 1; SET statement_timeout = '0'", "SET"),
        ("SELECT 1; DROP TABLE comments", "DROP"),
        ("COPY (SELECT 1) TO '/tmp/x.csv'", "COPY"),
        ("CREATE TEMP TABLE t AS SELECT 1", "CREATE"),
        ("INSERT INTO dockets VALUES ('x')", "INSERT"),
        ("ATTACH 'x.db' AS z", "ATTACH"),
        ("PRAGMA sdb_reindex_by_id(1)", "PRAGMA"),
        ("EXPLAIN ANALYZE DELETE FROM dockets", "DELETE"),
        ("WITH gone AS (DELETE FROM dockets RETURNING *) SELECT * FROM gone", "DELETE"),
        ("BEGIN; SELECT 1; COMMIT", "BEGIN"),
    ],
)
def test_first_disallowed_statement_blocks_writes_and_set(sql, expected):
    assert serenedb.first_disallowed_statement(sql) == expected


def test_adapt_placeholders_converts_qmark_and_escapes_percent_outside_literals():
    sql = "SELECT * FROM documents WHERE docket_id = ? AND title ILIKE '%water?%' AND fr_doc_num = ?"
    adapted = serenedb.adapt_placeholders(sql)
    assert adapted == "SELECT * FROM documents WHERE docket_id = %s AND title ILIKE '%%water?%%' AND fr_doc_num = %s"


# --- QueryEmbedder: 4-layer bot protection -----------------------------------


def test_daily_neuron_budget_enforces_cap_and_rolls_over_utc():
    clock = [datetime(2026, 12, 26, 23, 59, tzinfo=timezone.utc)]
    budget = serenedb.DailyNeuronBudget(daily_limit=3, now_fn=lambda: clock[0])

    assert budget.consume(2) == 2
    assert budget.consume(1) == 3
    with pytest.raises(serenedb.EmbeddingBudgetExceeded):
        budget.consume(1)

    clock[0] = clock[0] + timedelta(minutes=2)
    assert budget.snapshot()["used"] == 0
    assert budget.consume(1) == 1


def test_query_embedder_caches_normalized_queries_and_caps_length():
    calls: list[str] = []

    def fake_encode(text: str) -> list[float]:
        calls.append(text)
        return _unit_vec(2.0)

    embedder = serenedb.QueryEmbedder(fake_encode, daily_neuron_budget=5, cache_size=4)
    vec1, hit1 = embedder.embed("  PFAS   drinking   water  ")
    vec2, hit2 = embedder.embed("pfas drinking water")

    assert hit1 is False
    assert hit2 is True
    assert len(calls) == 1
    assert vec1 == vec2
    assert pytest.approx(vec1[0], rel=1e-6) == 1.0  # L2-normalized

    # 1000-char spam string is truncated to MAX_EMBED_QUERY_CHARS before reaching encoder
    embedder.embed("x" * 1000)
    assert len(calls[-1]) == serenedb.MAX_EMBED_QUERY_CHARS


def test_validate_embed_endpoint_restricts_hosts():
    assert serenedb._validate_embed_endpoint("https://api.cloudflare.com/client/v4/accounts/abc/ai/run/m")
    assert serenedb._validate_embed_endpoint("https://mcp.spicy-regs.dev/_internal/embed")
    assert serenedb._validate_embed_endpoint("https://spicy-regs-mcp.example.workers.dev/_internal/embed")
    assert serenedb._validate_embed_endpoint("http://127.0.0.1:8788/_internal/embed")
    with pytest.raises(serenedb.EmbeddingUnavailableError):
        serenedb._validate_embed_endpoint("https://api.cloudflare.com.evil.example/ai")
    with pytest.raises(serenedb.EmbeddingUnavailableError):
        serenedb._validate_embed_endpoint("http://api.cloudflare.com/insecure")


# --- Query builders & fallback behavior --------------------------------------


def test_build_fts_query_uses_covering_index_and_bm25_tableoid():
    sql, params = serenedb.build_fts_query(
        serenedb.SEARCH_CORPORA["comments"],
        "clean water act",
        phrase=True,
        agency_code="epa",
        docket_id="EPA-HQ-OW-2022-0801",
        since_date="2024-01-01",
        until_date="2026-12-31",
        limit=10,
    )
    assert "FROM idx_comments" in sql
    assert "bm25(idx_comments.tableoid) AS bm25_score" in sql
    assert "ts_phrase(%s)" in sql
    assert '"agency_code" = %s' in sql
    assert params[-5:] == ["EPA", "EPA-HQ-OW-2022-0801", "2024-01-01", "2026-12-31T23:59:59Z", 10]


def test_build_semantic_query_preserves_two_step_cte_for_topk_pushdown():
    sql, params = serenedb.build_semantic_query(
        "rural broadband subsidies",
        _unit_vec(),
        corpus="comments",
        mode="hybrid",
        agency_code="fcc",
        limit=10,
    )
    assert "WITH lex_raw AS" in sql
    assert "ORDER BY bm25_score DESC LIMIT %s" in sql
    assert "ORDER BY cosine_distance ASC LIMIT %s" in sql
    assert "QUALIFY ROW_NUMBER() OVER (PARTITION BY corpus, parent_id ORDER BY rrf_score DESC) = 1" in sql
    assert "FCC" in params


def test_semantic_search_degrades_to_bm25_when_budget_exhausted():
    cur = _FakeCursor(
        [
            (
                ["comment_id", "docket_id", "agency_code", "organization", "title", "posted_date", "bm25_score"],
                [("EPA-1", "EPA-2025-0001", "EPA", "Town Utility", "PFAS", "2026-01-01", 4.2)],
            )
        ]
    )
    client = serenedb.SereneDBClient("postgresql://ro@127.0.0.1:7890/postgres", connect_fn=lambda _: _FakeConn(cur))
    embedder = serenedb.QueryEmbedder(lambda _: _unit_vec(), daily_neuron_budget=0)

    result = serenedb.semantic_search(client, embedder, "PFAS limits", corpus="comments", mode="hybrid", limit=5)

    assert result["semantic_fallback"] == "bm25_daily_budget_reached"
    assert result["effective_mode"] == "fts"
    assert result["result_count"] == 1
    assert result["results"][0]["comment_id"] == "EPA-1"


def test_semantic_search_degrades_to_bm25_when_workers_ai_errors():
    cur = _FakeCursor(
        [
            (
                ["docket_id", "agency_code", "title", "docket_type", "modify_date", "rin", "bm25_score"],
                [("EPA-2025-0001", "EPA", "PFAS Rule", "Rulemaking", "2026-01-01", "2040-AF15", 3.5)],
            )
        ]
    )
    client = serenedb.SereneDBClient("postgresql://ro@127.0.0.1:7890/postgres", connect_fn=lambda _: _FakeConn(cur))

    def broken(_: str) -> list[float]:
        raise httpx.ConnectError("offline")

    embedder = serenedb.QueryEmbedder(broken, daily_neuron_budget=100)
    result = serenedb.semantic_search(client, embedder, "PFAS limits", corpus="dockets", mode="hybrid", limit=5)

    assert result["semantic_fallback"] == "bm25_encoder_unavailable"
    assert result["result_count"] == 1


# --- Declarative bootstrap SQL renderer -------------------------------------


def test_render_bootstrap_sql_contains_all_phase0_verified_invariants():
    stmts = serenedb.render_bootstrap_sql(
        tables=("dockets", "documents", "comments"),
        r2_bucket="spicy-regs",
        r2_endpoint_host="acct.r2.cloudflarestorage.com",
        r2_access_key_id="kid",
        r2_secret_access_key="sec",
        tablespace_prefix="serenedb/v2026-12-26",
        basin_uri="https://catalog.cloudflarestorage.com/acct/spicy-regs",
        basin_warehouse="acct_spicy-regs",
        basin_token="tok",
        embeddings_glob="s3://spicy-regs/embeddings/chunks/**/*.parquet",
        ro_password="ro-pw",
        corpora=("dockets", "comments"),
        include_vector_index=True,
    )
    joined = "\n".join(stmts)
    assert "CREATE PERSISTENT SECRET IF NOT EXISTS r2_s3_secret" in joined
    assert "URL_STYLE 'path', USE_SSL true, REGION 'auto'" in joined
    assert "stem_words('en') WITH (frequency, position)" in joined
    assert "offset" not in joined  # omitting offset halves disk
    assert "CREATE TABLESPACE r2_idx LOCATION 's3://spicy-regs/serenedb/v2026-12-26'" in joined
    assert "FOREIGN DATA WRAPPER iceberg_fdw" in joined
    assert "authorization_type 'oauth2'" in joined
    assert 'r2_basin."default"."comments"' in joined
    assert "INCLUDE (" in joined
    assert "TABLESPACE r2_idx" in joined
    assert "CAST(embedding AS FLOAT[384]) AS embedding" in joined
    assert "embedding ivf (metric = 'cosine', quant = 'sq8')" in joined
    assert "REVOKE TEMP ON DATABASE postgres FROM PUBLIC" in joined
    assert 'GRANT SELECT ON public."comments" TO spicy_mcp_ro' in joined
    assert 'GRANT SELECT ON public."vec_chunks" TO spicy_mcp_ro' in joined


def test_render_bootstrap_sql_supports_separate_private_tablespace_bucket():
    stmts = serenedb.render_bootstrap_sql(
        tables=("dockets",),
        r2_bucket="spicy-regs",
        tablespace_bucket="spicy-regs-serenedb",
        r2_endpoint_host="acct.r2.cloudflarestorage.com",
        r2_access_key_id="kid",
        r2_secret_access_key="sec",
        tablespace_prefix="serenedb/v2026-12-27",
        corpora=("dockets",),
    )
    joined = "\n".join(stmts)
    assert "CREATE TABLESPACE r2_idx LOCATION 's3://spicy-regs-serenedb/serenedb/v2026-12-27'" in joined
    assert "read_parquet('s3://spicy-regs/dockets.parquet')" in joined


def test_fetch_serenedb_meta_sigv4_and_sha_check(tmp_path, monkeypatch):
    import hashlib
    import importlib.util
    import json
    import subprocess
    from pathlib import Path

    spec = importlib.util.spec_from_file_location(
        "fetch_serenedb_meta",
        Path(__file__).resolve().parent.parent / "deploy" / "cloudflare" / "fetch_serenedb_meta.py",
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    url, headers = mod.sign_s3_get(
        endpoint="https://acct.r2.cloudflarestorage.com",
        bucket="spicy-regs-serenedb",
        key="serenedb/latest.json",
        access_key_id="AKID",
        secret_access_key="SECRET",
        now=datetime(2026, 12, 27, 0, 0, 0, tzinfo=timezone.utc),
    )
    assert url == "https://acct.r2.cloudflarestorage.com/spicy-regs-serenedb/serenedb/latest.json"
    assert headers["Authorization"].startswith("AWS4-HMAC-SHA256 Credential=AKID/20261227/auto/s3/aws4_request")

    # Build a real tiny .tar.zst and verify bootstrap_data_dir checks SHA-256 and extracts cleanly
    src = tmp_path / "src_meta"
    (src / "global").mkdir(parents=True)
    (src / "global" / "marker.txt").write_text("ok")
    tar_path = tmp_path / "meta.tar.zst"
    subprocess.run(["tar", "--zstd", "-cf", str(tar_path), "-C", str(src), "."], check=True)
    tar_bytes = tar_path.read_bytes()
    manifest = {
        "format": "spicy-regs-serenedb-index/1",
        "version": "v1",
        "meta_key": "serenedb/v1/meta.tar.zst",
        "meta_sha256": hashlib.sha256(tar_bytes).hexdigest(),
        "meta_bytes": len(tar_bytes),
    }

    def fake_get(endpoint, bucket, key, ak, sk):
        if key == "serenedb/latest.json":
            return json.dumps(manifest).encode()
        return tar_bytes

    monkeypatch.setattr(mod, "_r2_get_bytes", fake_get)
    dest = tmp_path / "restored"
    restored = mod.bootstrap_data_dir(
        data_dir=dest,
        endpoint="https://acct.r2.cloudflarestorage.com",
        bucket="spicy-regs-serenedb",
        access_key="AKID",
        secret_key="SECRET",
    )
    assert restored["version"] == "v1"
    assert (dest / "global" / "marker.txt").read_text() == "ok"

    # Tampered bytes must fail closed on SHA-256 mismatch
    monkeypatch.setattr(
        mod,
        "_r2_get_bytes",
        lambda ep, b, k, ak, sk: json.dumps(manifest).encode() if k.endswith(".json") else b"tampered",
    )
    with pytest.raises(RuntimeError, match="SHA-256 mismatch"):
        mod.bootstrap_data_dir(
            data_dir=tmp_path / "bad",
            endpoint="https://acct.r2.cloudflarestorage.com",
            bucket="spicy-regs-serenedb",
            access_key="AKID",
            secret_key="SECRET",
        )


def test_build_serenedb_index_refuses_public_bucket(monkeypatch):
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location(
        "build_serenedb_index",
        Path(__file__).resolve().parent.parent / "scripts" / "build_serenedb_index.py",
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    monkeypatch.setenv("R2_BUCKET_NAME", "spicy-regs")
    monkeypatch.setenv("R2_SERENEDB_BUCKET", "spicy-regs")
    rc = mod.main(["--admin-dsn", "postgresql://postgres:pw@127.0.0.1:7890/postgres"])
    assert rc == 2
