"""Unit tests for the SereneDB adapter, read-only SQL guard, bot-protected embedder, and bootstrap SQL."""

from __future__ import annotations

import dataclasses
from datetime import datetime, timedelta, timezone
from typing import Any, cast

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
        self.rollbacks = 0

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def rollback(self) -> None:
        self.rollbacks += 1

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
        "SELECT E'escaped \\' quote; SET statement_timeout = 0' AS esc_text",
        "SELECT $é$safe non-ascii dollar quote; DROP TABLE x$é$ AS u_text",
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
        ("SELECT 1; SELECT 2", "MULTIPLE_STATEMENTS"),
        ("SELECT E'\\''; SET statement_timeout = 0; SELECT 1", "SET"),
        ("SELECT $é$ ' $é$; SET statement_timeout = 0", "SET"),
        ("SELECT set_config('statement_timeout', '0', false)", "SET_CONFIG"),
        ("SELECT pg_catalog.set_config('default_transaction_read_only', 'off', false)", "SET_CONFIG"),
        ("SELECT \"set_config\"('statement_timeout', '0', false)", "SET_CONFIG"),
        ("SELECT pg_terminate_backend(12345)", "PG_TERMINATE_BACKEND"),
        ("SELECT lo_import('/etc/passwd')", "LO_IMPORT"),
        ("SELECT 'unclosed string", "UNCLOSED_LITERAL"),
        ("SELECT /* unclosed comment", "UNCLOSED_LITERAL"),
        ("SELECT $tag$ unclosed dollar", "UNCLOSED_LITERAL"),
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
    sql = "SELECT * FROM documents WHERE docket_id = ? AND title ILIKE '%water?%' AND note = E'\\'?' AND tag = $é$?$é$ AND fr_doc_num = ?"
    adapted = serenedb.adapt_placeholders(sql)
    assert (
        adapted
        == "SELECT * FROM documents WHERE docket_id = %s AND title ILIKE '%%water?%%' AND note = E'\\'?' AND tag = $é$?$é$ AND fr_doc_num = %s"
    )


def test_wrap_bounded_query_bounds_row_queries_and_leaves_metadata_unwrapped():
    assert serenedb.wrap_bounded_query("SELECT * FROM comments;", 25) == (
        "SELECT * FROM (\nSELECT * FROM comments\n) AS _mcp_bounded LIMIT 25"
    )
    assert serenedb.wrap_bounded_query("FROM dockets -- comment", 10) == (
        "SELECT * FROM (\nFROM dockets -- comment\n) AS _mcp_bounded LIMIT 10"
    )
    assert serenedb.wrap_bounded_query("WITH c AS (SELECT 1) SELECT * FROM c;", 5).endswith(") AS _mcp_bounded LIMIT 5")
    assert serenedb.wrap_bounded_query("DESCRIBE dockets", 25) == "DESCRIBE dockets"
    assert serenedb.wrap_bounded_query("EXPLAIN SELECT 1", 25) == "EXPLAIN SELECT 1"
    assert serenedb.wrap_bounded_query("SHOW TABLES", 25) == "SHOW TABLES"


def test_client_enforces_tx_guard_and_skips_percent_escape_without_params():
    cur = _FakeCursor([([], []), ([], []), (["v"], [("%literal%",)])])
    conn = _FakeConn(cur)
    client = serenedb.SereneDBClient(
        "postgresql://ro@127.0.0.1:7890/postgres",
        statement_timeout_ms=5000,
        connect_fn=lambda _: conn,
        enforce_tx_guard=True,
    )
    res = client.execute("SELECT '%literal%' AS v")
    assert res.fetchall() == [("%literal%",)]
    assert [sql for sql, _ in cur.executed] == [
        "BEGIN TRANSACTION READ ONLY",
        "SET LOCAL statement_timeout = '5000ms'",
        "SELECT '%literal%' AS v",
    ]
    assert conn.rollbacks == 1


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
    # Failed encoder must NOT consume daily neuron budget
    assert embedder.budget.snapshot()["used"] == 0


def test_workers_ai_null_result_and_429_budget_error(monkeypatch):
    monkeypatch.setenv("SPICY_REGS_EMBED_URL", "https://mcp.spicy-regs.dev/v2/_internal/embed")
    monkeypatch.setenv("SPICY_REGS_EMBED_SECRET", "tok")
    req = httpx.Request("POST", "https://mcp.spicy-regs.dev/v2/_internal/embed")

    class _FakeHttp:
        def __init__(self, resp: httpx.Response) -> None:
            self._resp = resp

        def post(self, *args: Any, **kwargs: Any) -> httpx.Response:
            return self._resp

    monkeypatch.setattr(
        serenedb,
        "_get_embed_http_client",
        lambda: _FakeHttp(httpx.Response(200, json={"result": None, "success": False}, request=req)),
    )
    with pytest.raises(serenedb.EmbeddingUnavailableError):
        serenedb._call_workers_ai_embed("PFAS")

    monkeypatch.setattr(
        serenedb,
        "_get_embed_http_client",
        lambda: _FakeHttp(httpx.Response(429, json={"error": "daily_neuron_budget_exceeded"}, request=req)),
    )
    with pytest.raises(serenedb.EmbeddingBudgetExceeded):
        serenedb._call_workers_ai_embed("PFAS")


def test_search_corpus_filter_scoping_and_crb_docket_and_fcc_until():
    # Single corpus with unsupported filter raises ValueError instead of returning unfiltered rows
    with pytest.raises(ValueError, match="does not support filtering by agency_code"):
        serenedb.build_fts_query(serenedb.SEARCH_CORPORA["federal_register"], "PFAS", agency_code="EPA")
    with pytest.raises(ValueError, match="does not support filtering by since_date"):
        serenedb.build_fts_query(serenedb.SEARCH_CORPORA["fdic_comments"], "capital", since_date="2025-01-01")

    # CRB dockets with spaces & parens are accepted, and FCC until_date appends T23:59:59Z
    crb_sql, crb_params = serenedb.build_fts_query(
        serenedb.SEARCH_CORPORA["crb_filings"], "webcasting", docket_id="25-CRB-0013-PR (2028-2032)"
    )
    assert '"docket_number" = %s' in crb_sql
    assert "25-CRB-0013-PR (2028-2032)" in crb_params

    _, fcc_params = serenedb.build_fts_query(
        serenedb.SEARCH_CORPORA["fcc_filings"], "broadband", until_date="2026-06-01"
    )
    assert "2026-06-01T23:59:59Z" in fcc_params

    # Fan-out with agency_code="EPA" skips federal_register and non-EPA fixed-agency corpora
    cur = _FakeCursor([(["id", "bm25_score"], []) for _ in range(3)])
    client = serenedb.SereneDBClient("postgresql://ro@127.0.0.1:7890/postgres", connect_fn=lambda _: _FakeConn(cur))
    res = serenedb.search_corpus(client, "PFAS", corpus="all", agency_code="EPA", limit=10)
    queried_indexes = [sql.split("FROM ")[1].split(" ")[0] for sql, _ in cur.executed]
    assert set(queried_indexes) == {"idx_comments", "idx_dockets", "idx_documents"}
    assert "federal_register" in res["skipped_corpora"]

    # limit > 100 is rejected even on corpus="all"
    with pytest.raises(ValueError, match="limit must be between 1 and 100"):
        serenedb.search_corpus(client, "PFAS", corpus="all", limit=200)


# --- Federal by default, states on request ----------------------------------

VA_INDEXES = {"idx_state_comments", "idx_state_va_actions"}
DC_INDEX = "idx_state_dc_notices"
MD_INDEX = "idx_state_md_notices"
STATE_INDEXES = VA_INDEXES | {DC_INDEX, MD_INDEX}
FEDERAL_INDEXES = {spec.index_name for spec in serenedb.SEARCH_CORPORA.values() if not spec.jurisdiction}


@pytest.fixture
def dc_embedded(monkeypatch):
    """DC as it would be with chunks, to show that one state's chunks never reach another's search."""
    spec = dataclasses.replace(serenedb.SEARCH_CORPORA["state_dc_notices"], embedded=True)
    monkeypatch.setitem(serenedb.SEARCH_CORPORA, spec.name, spec)


def _run_search_corpus(**kwargs: Any) -> tuple[dict[str, Any], dict[str, tuple[str, tuple[Any, ...]]]]:
    """Run a fan-out search against empty indexes; return the result and each index's (sql, params)."""
    cur = _FakeCursor([])
    client = serenedb.SereneDBClient("postgresql://ro@127.0.0.1:7890/postgres", connect_fn=lambda _: _FakeConn(cur))
    result = serenedb.search_corpus(client, "work plan", **kwargs)
    return result, {sql.split("FROM ")[1].split(" ")[0]: (sql, params or ()) for sql, params in cur.executed}


def test_search_corpus_is_federal_by_default():
    result, queried = _run_search_corpus()
    assert set(queried) == FEDERAL_INDEXES
    assert not STATE_INDEXES & set(queried)
    assert result["jurisdiction"] == "federal"


@pytest.mark.parametrize(
    ("code", "federal_agency", "own_indexes"),
    [("VA", "Veterans Affairs", VA_INDEXES), ("DC", "Denali Commission", {DC_INDEX})],
)
def test_two_letter_code_means_the_agency_or_the_place_but_never_both(code, federal_agency, own_indexes):
    # As an agency_code it matches the federal agency and never reads a state index.
    _, queried = _run_search_corpus(agency_code=code)
    assert set(queried) == {"idx_comments", "idx_dockets", "idx_documents"}, federal_agency
    assert all('"agency_code" = %s' in sql and code in params for sql, params in queried.values())

    # Even when the caller asks for every jurisdiction.
    result, queried = _run_search_corpus(agency_code=code, jurisdiction="all")
    assert not STATE_INDEXES & set(queried)
    assert {"state_va_comments", "state_dc_notices"} <= set(result["skipped_corpora"])

    # As a jurisdiction it reads that place's own indexes and nothing else, not
    # the federal ones and not another state's.
    result, queried = _run_search_corpus(jurisdiction=code.lower())
    assert set(queried) == own_indexes
    assert result["jurisdiction"] == code


def test_search_corpus_jurisdiction_keywords_and_lists():
    result, queried = _run_search_corpus(jurisdiction="VA, dc, VA")
    assert set(queried) == VA_INDEXES | {DC_INDEX}
    assert result["jurisdiction"] == "VA,DC"

    result, queried = _run_search_corpus(jurisdiction="states")
    assert set(queried) == STATE_INDEXES
    assert result["jurisdiction"] == "states"

    result, queried = _run_search_corpus(jurisdiction="all")
    assert set(queried) == FEDERAL_INDEXES | STATE_INDEXES
    assert result["jurisdiction"] == "all"


def test_naming_a_state_corpus_searches_that_table_only():
    for corpus, index, code in [
        ("state_va_comments", "idx_state_comments", "VA"),
        ("state_va_actions", "idx_state_va_actions", "VA"),
        ("state_md_notices", MD_INDEX, "MD"),
    ]:
        result, queried = _run_search_corpus(corpus=corpus)
        assert set(queried) == {index}
        assert result["jurisdiction"] == code


def test_state_rule_filters():
    _, queried = _run_search_corpus(jurisdiction="MD", docket_id="26-241", since_date="2026-12-01")
    sql, params = queried[MD_INDEX]
    assert '"docket_number" = %s' in sql and '"register_date" >= %s' in sql
    assert {"26-241", "2026-12-01"} <= set(params)

    # Virginia's actions have no date of their own, so a date filter skips them and says so.
    result, queried = _run_search_corpus(jurisdiction="VA", since_date="2026-12-01")
    assert set(queried) == {"idx_state_comments"}
    assert result["skipped_corpora"] == ["state_va_actions"]


def test_state_corpora_use_columns_their_tables_have():
    """Federal corpora share these columns with the parquet files; a typo here would fail the nightly build."""
    from spicy_regs.data_dictionary import expected_schemas

    schemas = expected_schemas()
    for spec in serenedb.SEARCH_CORPORA.values():
        if not spec.jurisdiction:
            continue
        columns = {name for name, _ in schemas[spec.name]}
        assert {spec.id_col, *spec.text_cols, *spec.exact_cols, *spec.include_cols} <= columns, spec.name
        assert not set(spec.text_cols) & set(spec.exact_cols), spec.name


def test_a_state_without_records_is_an_error_not_an_empty_result():
    with pytest.raises(ValueError, match="No searchable records for PA yet; available: DC, MD, VA"):
        _run_search_corpus(jurisdiction="VA,PA")


def test_an_index_not_built_yet_points_to_sql():
    """Between a deploy and the next index build, a new corpus has no index."""

    class _MissingIndex:
        def execute_query(self, *_args: Any, **_kwargs: Any) -> None:
            raise RuntimeError(f'relation "{DC_INDEX}" does not exist')

    with pytest.raises(ValueError, match="'state_dc_notices' is not built yet; use query_sql"):
        serenedb.search_corpus(cast(Any, _MissingIndex()), "housing", jurisdiction="DC")
    result = serenedb.search_corpus(cast(Any, _MissingIndex()), "housing", jurisdiction="states")
    assert DC_INDEX.removeprefix("idx_") in result["skipped_corpora"]


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"jurisdiction": "Virginia"}, "USPS codes"),
        ({"jurisdiction": "VA,"}, "USPS codes"),
        ({"jurisdiction": "VA", "agency_code": "VA"}, "federal agencies only"),
        ({"corpus": "state_va_comments", "agency_code": "VA"}, "federal agencies only"),
        ({"corpus": "comments", "jurisdiction": "VA"}, "only federal records"),
        ({"corpus": "state_va_comments", "jurisdiction": "federal"}, "only VA records"),
        ({"corpus": "state_va_comments", "jurisdiction": "DC"}, "only VA records"),
    ],
)
def test_contradictory_jurisdiction_arguments_are_rejected(kwargs, message):
    with pytest.raises(ValueError, match=message):
        _run_search_corpus(**kwargs)
    with pytest.raises(ValueError, match=message):
        serenedb.build_semantic_query("work plan", _unit_vec(), **kwargs)


@pytest.mark.parametrize("mode", ["hybrid", "vector", "fts"])
@pytest.mark.parametrize(("code", "chunks"), [("VA", "state_comments"), ("DC", "state_dc_notices")])
def test_semantic_query_scopes_by_jurisdiction(mode, code, chunks, dc_embedded):
    halves = 2 if mode == "hybrid" else 1  # hybrid filters both the BM25 and the vector half

    def build(**kwargs: Any) -> tuple[str, list[Any]]:
        sql, params = serenedb.build_semantic_query("work plan", _unit_vec(), mode=mode, **kwargs)
        assert sql.count("%s") == len(params)
        return sql, params

    sql, params = build()
    assert sql.count("corpus <> %s") == 2 * halves  # both states left out
    assert params.count("state_comments") == params.count("state_dc_notices") == halves

    # The chunks index keeps a state row's jurisdiction in agency_code, so an
    # agency filter must exclude state rows whatever the jurisdiction.
    for jurisdiction in (None, "federal", "all"):
        sql, params = build(agency_code=code, jurisdiction=jurisdiction)
        assert sql.count("agency_code = %s") == halves
        assert sql.count("corpus <> %s") == 2 * halves
        assert params.count(code) == params.count("state_comments") == params.count("state_dc_notices") == halves

    sql, params = build(jurisdiction=code)
    assert sql.count("corpus IN (%s)") == halves
    assert params.count(chunks) == halves
    assert "corpus <> %s" not in sql
    assert code not in params  # the corpus already names the place

    _, params = build(jurisdiction="states")
    assert params.count("state_comments") == params.count("state_dc_notices") == halves

    sql, params = build(jurisdiction="all")
    assert "state_comments" not in params


def test_semantic_search_reports_state_rows_by_jurisdiction_not_agency():
    cols = ["chunk_id", "corpus", "parent_id", "agency_code", "title", "bm25_score"]
    cur = _FakeCursor(
        [
            (
                cols,
                [
                    ("d:1", "dockets", "VA-2016-VHA-0011", "VA", "Nurses", 9.0),
                    ("s:1", "state_comments", "65275", "VA", "Nurse practitioners", 8.0),
                ],
            )
        ]
    )
    client = serenedb.SereneDBClient("postgresql://ro@127.0.0.1:7890/postgres", connect_fn=lambda _: _FakeConn(cur))
    embedder = serenedb.QueryEmbedder(lambda _: _unit_vec(), daily_neuron_budget=100)

    result = serenedb.semantic_search(client, embedder, "nurses", mode="fts", jurisdiction="all")

    federal, state = result["results"]
    assert federal["agency_code"] == "VA"
    assert "jurisdiction" not in federal
    assert state["corpus"] == "state_va_comments"  # not the label the chunks are stored under
    assert state["jurisdiction"] == "VA"
    assert state["agency_code"] is None


def test_semantic_search_uses_words_where_a_state_has_no_embeddings():
    cur = _FakeCursor([])
    client = serenedb.SereneDBClient("postgresql://ro@127.0.0.1:7890/postgres", connect_fn=lambda _: _FakeConn(cur))

    def no_embedding(_query: str) -> list[float]:
        raise AssertionError("embedded a query that only a word search can answer")

    cases: list[dict[str, Any]] = [{"jurisdiction": "DC"}, {"corpus": "state_dc_notices"}]
    for kwargs in cases:
        cur.executed.clear()
        result = serenedb.semantic_search(client, serenedb.QueryEmbedder(no_embedding), "housing", **kwargs)
        assert result["semantic_fallback"] == "bm25_corpus_not_embedded"
        assert [DC_INDEX in sql for sql, _ in cur.executed] == [True]

    with pytest.raises(ValueError, match="use search_corpus"):
        serenedb.build_semantic_query("housing", _unit_vec(), jurisdiction="DC,MD")


def test_semantic_search_names_the_state_rules_it_left_out():
    cur = _FakeCursor([])
    client = serenedb.SereneDBClient("postgresql://ro@127.0.0.1:7890/postgres", connect_fn=lambda _: _FakeConn(cur))
    embedder = serenedb.QueryEmbedder(lambda _: _unit_vec(), daily_neuron_budget=100)

    def skipped(**kwargs: Any) -> list[str] | None:
        return serenedb.semantic_search(client, embedder, "nurses", mode="fts", **kwargs).get("skipped_corpora")

    assert skipped() is None
    assert skipped(jurisdiction="VA") == ["state_va_actions"]
    assert skipped(jurisdiction="all") == ["state_va_actions", "state_dc_notices", "state_md_notices"]
    assert skipped(jurisdiction="all", agency_code="EPA") is None


def test_semantic_search_fallback_keeps_the_jurisdiction():
    cur = _FakeCursor([])
    client = serenedb.SereneDBClient("postgresql://ro@127.0.0.1:7890/postgres", connect_fn=lambda _: _FakeConn(cur))
    embedder = serenedb.QueryEmbedder(lambda _: _unit_vec(), daily_neuron_budget=0)

    result = serenedb.semantic_search(client, embedder, "nurses", jurisdiction="VA")

    assert result["semantic_fallback"] == "bm25_daily_budget_reached"
    assert result["jurisdiction"] == "VA"
    assert {sql.split("FROM ")[1].split(" ")[0] for sql, _ in cur.executed} == VA_INDEXES


def test_semantic_search_degrades_cleanly_when_vector_index_missing(monkeypatch):
    cur = _FakeCursor(
        [
            (
                ["docket_id", "agency_code", "title", "docket_type", "modify_date", "rin", "bm25_score"],
                [("EPA-2025-0001", "EPA", "PFAS Rule", "Rulemaking", "2026-01-01", "2040-AF15", 3.5)],
            )
        ]
    )
    client = serenedb.SereneDBClient("postgresql://ro@127.0.0.1:7890/postgres", connect_fn=lambda _: _FakeConn(cur))
    monkeypatch.setattr(client, "has_vector_index", lambda **_: False)
    calls: list[str] = []
    embedder = serenedb.QueryEmbedder(lambda q: calls.append(q) or _unit_vec(), daily_neuron_budget=100)

    res = serenedb.semantic_search(client, embedder, "PFAS", corpus="dockets", mode="hybrid", limit=5)
    assert res["semantic_fallback"] == "bm25_vector_index_not_built"
    assert calls == []  # zero Workers AI neurons burned when index is absent
    assert res["result_count"] == 1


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
    assert "SET enable_external_file_cache = off" not in joined
    assert "SET compaction_interval = 0" in joined
    assert "SET threads = 2" in joined
    assert "SET sdb_ivf_sample_factor = 0.05" in joined
    assert "segment_docs_max = 250000" in joined
    assert "URL_STYLE 'path', USE_SSL true, REGION 'auto'" in joined
    assert "stem_words('en') WITH (frequency, position)" in joined
    assert "offset" not in joined  # omitting offset halves disk
    assert "CREATE TABLESPACE r2_idx LOCATION 's3://spicy-regs/serenedb/v2026-12-26'" in joined
    assert "FOREIGN DATA WRAPPER iceberg_fdw" in joined
    assert "authorization_type 'oauth2'" in joined
    assert 'r2_basin."default"."comments"' in joined
    assert "QUALIFY ROW_NUMBER" not in joined  # SereneDB 26.12.1 rejects CREATE INDEX over window-function views
    assert "INCLUDE (" in joined
    assert "TABLESPACE r2_idx" in joined
    assert "VACUUM (COMPACT_INDEX) idx_dockets" in joined
    assert "VACUUM (COMPACT_INDEX) idx_comments" not in joined
    assert "compaction_max_segments_bytes = 2147483648" in joined
    assert "ALTER INDEX idx_comments SET (compaction_interval = 0)" in joined
    assert "ALTER INDEX idx_vec_chunks SET (compaction_interval = 500)" in joined
    assert "ALTER INDEX idx_vec_chunks SET (compaction_interval = 0)" in joined
    assert stmts.index("ALTER INDEX idx_comments SET (compaction_interval = 0)") < stmts.index(
        "SET sdb_ivf_sample_factor = 0.05"
    )
    comments_index = next(i for i, s in enumerate(stmts) if s.startswith("CREATE INDEX idx_comments"))
    assert "SET threads = 2" in stmts[:comments_index]  # FTS build runs with bounded concurrency too
    # The builder caps its own memory before any index work starts.
    assert stmts.index("SET GLOBAL memory_limit = '9GB'") < comments_index
    # The 26M-vector build runs on one thread, set after the FTS builds.
    vec_index = next(i for i, s in enumerate(stmts) if s.startswith("CREATE INDEX idx_vec_chunks"))
    assert "SET threads = 1" in stmts[comments_index:vec_index]
    assert stmts.index("SET threads = 1") > stmts.index("SET threads = 2")
    assert "union_by_name=true, filename=true" in joined
    assert r"regexp_extract(filename, 'agency_code=([^/]+)\.parquet$', 1)" in joined
    assert "CAST(embedding AS FLOAT[384]) AS embedding" in joined
    assert "embedding ivf (metric = 'cosine', quant = 'sq8')" in joined
    assert "ALTER ROLE spicy_mcp_ro SET sdb_ivf_search_nprobe = 2" in joined
    assert "REVOKE TEMP ON DATABASE postgres FROM PUBLIC" in joined
    assert 'GRANT SELECT ON public."comments" TO spicy_mcp_ro' in joined
    assert 'GRANT SELECT ON public."vec_chunks" TO spicy_mcp_ro' in joined


def test_render_bootstrap_sql_supports_separate_private_tablespace_bucket_and_ephemeral_rw_secret():
    stmts = serenedb.render_bootstrap_sql(
        tables=("dockets",),
        r2_bucket="spicy-regs",
        tablespace_bucket="spicy-regs-serenedb",
        r2_endpoint_host="acct.r2.cloudflarestorage.com",
        r2_access_key_id="ro-kid",
        r2_secret_access_key="ro-sec",
        rw_access_key_id="rw-kid",
        rw_secret_access_key="rw-sec",
        tablespace_prefix="serenedb/v2026-12-27",
        ro_password="strong-ro-password",
        corpora=("dockets",),
    )
    joined = "\n".join(stmts)
    assert stmts[0].startswith("CREATE SECRET r2_build_s3 (")
    assert "DROP SECRET r2_build_s3" in joined
    assert "CREATE PERSISTENT SECRET r2_s3_secret (" in joined
    assert "KEY_ID 'ro-kid'" in joined
    assert "CREATE TABLESPACE r2_idx LOCATION 's3://spicy-regs-serenedb/serenedb/v2026-12-27'" in joined
    assert "read_parquet('s3://spicy-regs/dockets.parquet')" in joined
    assert "ALTER ROLE postgres NOLOGIN" in joined
    assert stmts[-1] == "CHECKPOINT"

    with pytest.raises(ValueError, match="ro_password must be non-empty"):
        serenedb.render_bootstrap_sql(
            tables=("dockets",),
            r2_bucket="spicy-regs",
            r2_endpoint_host="acct.r2.cloudflarestorage.com",
            r2_access_key_id="ro-kid",
            r2_secret_access_key="ro-sec",
            ro_password="",
            corpora=("dockets",),
        )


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
        endpoint="https://ACCT.R2.CloudflareStorage.com:443",
        bucket="spicy-regs-serenedb",
        key="serenedb/latest.json",
        access_key_id="AKID",
        secret_access_key="SECRET",
        now=datetime(2026, 12, 27, 0, 0, 0, tzinfo=timezone.utc),
    )
    assert url == "https://acct.r2.cloudflarestorage.com/spicy-regs-serenedb/serenedb/latest.json"
    assert headers["Host"] == "acct.r2.cloudflarestorage.com"
    assert headers["Authorization"].startswith("AWS4-HMAC-SHA256 Credential=AKID/20261227/auto/s3/aws4_request")

    with pytest.raises(ValueError, match="plaintext HTTP"):
        mod.sign_s3_get(
            endpoint="http://acct.r2.cloudflarestorage.com",
            bucket="b",
            key="k",
            access_key_id="AK",
            secret_access_key="SK",
        )
    with pytest.raises(ValueError, match="credentials"):
        mod.sign_s3_get(
            endpoint="https://user:pass@acct.r2.cloudflarestorage.com",
            bucket="b",
            key="k",
            access_key_id="AK",
            secret_access_key="SK",
        )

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

    def fake_get(endpoint, bucket, key, ak, sk, **kwargs):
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
    assert (dest / ".ready").exists()

    # Non-root container scenario: data_dir is writable, parent directory is read-only (e.g. /var/lib)
    ro_parent = tmp_path / "ro_parent"
    ro_data = ro_parent / "serenedb"
    ro_data.mkdir(parents=True)
    ro_parent.chmod(0o555)
    try:
        restored_ro = mod.bootstrap_data_dir(
            data_dir=ro_data,
            endpoint="https://acct.r2.cloudflarestorage.com",
            bucket="spicy-regs-serenedb",
            access_key="AKID",
            secret_key="SECRET",
        )
        assert restored_ro["version"] == "v1"
        assert (ro_data / "global" / "marker.txt").read_text() == "ok"
        assert (ro_data / ".ready").exists()
    finally:
        ro_parent.chmod(0o755)

    # Unsafe meta_key traversal must fail closed
    bad_manifest = dict(manifest, meta_key="serenedb/../evil.tar.zst")
    monkeypatch.setattr(mod, "_r2_get_bytes", lambda ep, b, k, ak, sk, **kw: json.dumps(bad_manifest).encode())
    with pytest.raises(RuntimeError, match="Unsafe manifest meta_key"):
        mod.bootstrap_data_dir(
            data_dir=tmp_path / "bad_key",
            endpoint="https://acct.r2.cloudflarestorage.com",
            bucket="spicy-regs-serenedb",
            access_key="AKID",
            secret_key="SECRET",
        )

    # Tampered bytes must fail closed on SHA-256 mismatch
    monkeypatch.setattr(
        mod,
        "_r2_get_bytes",
        lambda ep, b, k, ak, sk, **kw: json.dumps(manifest).encode() if k.endswith(".json") else b"tampered",
    )
    with pytest.raises(RuntimeError, match="SHA-256 mismatch"):
        mod.bootstrap_data_dir(
            data_dir=tmp_path / "bad",
            endpoint="https://acct.r2.cloudflarestorage.com",
            bucket="spicy-regs-serenedb",
            access_key="AKID",
            secret_key="SECRET",
        )


def test_build_serenedb_index_security_guards(tmp_path, monkeypatch):
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location(
        "build_serenedb_index",
        Path(__file__).resolve().parent.parent / "scripts" / "build_serenedb_index.py",
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "load_dotenv", lambda *a, **kw: False)

    monkeypatch.setenv("R2_BUCKET_NAME", "spicy-regs")
    monkeypatch.setenv("R2_SERENEDB_BUCKET", "spicy-regs")
    assert mod.main(["--admin-dsn", "postgresql://postgres:pw@127.0.0.1:7890/postgres"]) == 2

    # Rejects unsafe --version even under --archive-only
    monkeypatch.setenv("R2_SERENEDB_BUCKET", "spicy-regs-serenedb")
    assert mod.main(["--archive-only", "--version", "../escape", "--data-dir", str(tmp_path)]) == 2

    # Rejects missing R2_RO_* credentials on real build
    monkeypatch.delenv("R2_RO_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("R2_RO_SECRET_ACCESS_KEY", raising=False)
    monkeypatch.setenv("SERENEDB_RO_PASSWORD", "strong-pw")
    assert mod.main(["--admin-dsn", "postgresql://postgres:pw@127.0.0.1:7890/postgres", "--skip-upload"]) == 2

    # Pre-archive binary scan aborts if forbidden RW secret bytes appear on disk
    leaked_dir = tmp_path / "wal_leak"
    leaked_dir.mkdir()
    (leaked_dir / "000000").write_bytes(b"prefix RW_SUPER_SECRET_KEY suffix")
    with pytest.raises(RuntimeError, match="forbidden secret R2_SECRET_ACCESS_KEY"):
        mod.verify_no_leaked_secrets(leaked_dir, [("R2_SECRET_ACCESS_KEY", "RW_SUPER_SECRET_KEY")])

    # _archive_metadata excludes temp/* spill/cache files so meta.tar.zst stays tiny
    cat_dir = tmp_path / "cat_dir"
    (cat_dir / "global").mkdir(parents=True)
    (cat_dir / "temp").mkdir(parents=True)
    (cat_dir / "global" / "pg_control").write_bytes(b"ctrl")
    (cat_dir / "temp" / "huge_spill.bin").write_bytes(b"X" * (2 * 1024 * 1024))
    archive, _, size_bytes = mod._archive_metadata(cat_dir, tmp_path / "out.tar.zst")
    assert archive.exists()
    assert size_bytes < 10_000

    # _safe_statement_label never leaks any secret value
    stmts = serenedb.render_bootstrap_sql(
        tables=("dockets",),
        r2_bucket="spicy-regs",
        tablespace_bucket="spicy-regs-serenedb",
        r2_endpoint_host="acct.r2.cloudflarestorage.com",
        r2_access_key_id="RO_KEY_SECRET_123",
        r2_secret_access_key="RO_VAL_SECRET_456",
        rw_access_key_id="RW_KEY_SECRET_789",
        rw_secret_access_key="RW_VAL_SECRET_000",
        basin_uri="https://catalog.example/acct/b",
        basin_warehouse="acct_b",
        basin_token="BASIN_TOK_SECRET_XYZ",
        ro_password="MY_RO_PASSWORD_999",
        corpora=("dockets",),
    )
    for stmt in stmts:
        label = mod._safe_statement_label(stmt)
        for secret in (
            "RO_KEY_SECRET_123",
            "RO_VAL_SECRET_456",
            "RW_KEY_SECRET_789",
            "RW_VAL_SECRET_000",
            "BASIN_TOK_SECRET_XYZ",
            "MY_RO_PASSWORD_999",
        ):
            assert secret not in label


def test_serenedb_client_ivf_nprobe_parsing_and_tx_guard(monkeypatch):
    assert serenedb._parse_ivf_nprobe(None) == serenedb.DEFAULT_IVF_SEARCH_NPROBE
    assert serenedb._parse_ivf_nprobe("") == serenedb.DEFAULT_IVF_SEARCH_NPROBE
    assert serenedb._parse_ivf_nprobe("4") == 4
    assert serenedb._parse_ivf_nprobe("-1") == -1
    assert serenedb._parse_ivf_nprobe("0") == serenedb.DEFAULT_IVF_SEARCH_NPROBE
    assert serenedb._parse_ivf_nprobe("999") == serenedb.DEFAULT_IVF_SEARCH_NPROBE
    assert serenedb._parse_ivf_nprobe("bad") == serenedb.DEFAULT_IVF_SEARCH_NPROBE

    monkeypatch.setenv("SPICY_REGS_SERENEDB_IVF_NPROBE", "3")
    cur = _FakeCursor(
        [
            ([], []),  # BEGIN TRANSACTION READ ONLY
            ([], []),  # SET LOCAL statement_timeout
            ([], []),  # SET LOCAL sdb_ivf_search_nprobe
            (
                [
                    "chunk_id",
                    "corpus",
                    "parent_id",
                    "chunk_index",
                    "agency_code",
                    "docket_id",
                    "posted_date",
                    "title",
                    "snippet",
                    "submission_count",
                    "rrf_score",
                    "bm25_score",
                    "cosine_distance",
                ],
                [
                    (
                        "dockets:abc",
                        "dockets",
                        "EPA-1",
                        0,
                        "EPA",
                        "EPA-1",
                        "2026-01-01",
                        "PFAS Rule",
                        "PFAS snippet",
                        1,
                        0.03,
                        12.0,
                        0.15,
                    )
                ],
            ),
        ]
    )
    client = serenedb.SereneDBClient(
        "postgresql://ro@127.0.0.1:7890/postgres",
        connect_fn=lambda _: _FakeConn(cur),
        enforce_tx_guard=True,
    )
    assert client.ivf_search_nprobe == 3
    embedder = serenedb.QueryEmbedder(lambda _: _unit_vec(), daily_neuron_budget=100)
    res = serenedb.semantic_search(client, embedder, "forever chemicals", corpus="dockets", mode="hybrid", limit=5)
    assert res["result_count"] == 1
    executed_sql = [sql for sql, _ in cur.executed]
    assert "SET LOCAL sdb_ivf_search_nprobe = 3" in executed_sql

    # Pure FTS mode does NOT emit SET LOCAL sdb_ivf_search_nprobe
    cur_fts = _FakeCursor(
        [
            ([], []),  # BEGIN
            ([], []),  # SET LOCAL statement_timeout
            (
                [
                    "chunk_id",
                    "corpus",
                    "parent_id",
                    "chunk_index",
                    "agency_code",
                    "docket_id",
                    "posted_date",
                    "title",
                    "snippet",
                    "submission_count",
                    "bm25_score",
                ],
                [],
            ),
        ]
    )
    client_fts = serenedb.SereneDBClient(
        "postgresql://ro@127.0.0.1:7890/postgres",
        connect_fn=lambda _: _FakeConn(cur_fts),
        enforce_tx_guard=True,
    )
    serenedb.semantic_search(client_fts, embedder, "forever chemicals", corpus="dockets", mode="fts", limit=5)
    assert all("sdb_ivf_search_nprobe" not in sql for sql, _ in cur_fts.executed)


def test_state_index_and_chunks_keep_their_names_so_the_rename_needs_no_rebuild():
    from spicy_regs.vectordb.embed import CORPUS_SPECS

    spec = serenedb.SEARCH_CORPORA["state_va_comments"]
    assert spec.index_name == "idx_state_comments"
    assert spec.chunk_corpus == CORPUS_SPECS["state_va_comments"].corpus == "state_comments"


def _load_fetch_serenedb_meta():
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location(
        "fetch_serenedb_meta",
        Path(__file__).resolve().parent.parent / "deploy" / "cloudflare" / "fetch_serenedb_meta.py",
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_watch_returns_only_when_a_new_index_version_is_published(tmp_path, monkeypatch):
    import json

    mod = _load_fetch_serenedb_meta()
    (tmp_path / ".ready").write_text("v1\n")

    def manifest(version):
        return json.dumps({"format": "spicy-regs-serenedb-index/1", "version": version}).encode()

    # Same version, R2 trouble, a manifest this image can't read, no version, then a new one.
    replies = iter([manifest("v1"), RuntimeError("R2 is down"), b'{"format": "other"}', manifest(""), manifest("v2")])

    def fake_get(*args, **kwargs):
        reply = next(replies)
        if isinstance(reply, Exception):
            raise reply
        return reply

    waits = []
    monkeypatch.setattr(mod, "_r2_get_bytes", fake_get)
    monkeypatch.setattr(mod.time, "sleep", waits.append)

    assert mod.watch(tmp_path, ("https://r2.example", "b", "ak", "sk"), 100.0) == "v2"
    assert len(waits) == 5 and all(100 <= wait <= 150 for wait in waits)
    assert (tmp_path / mod.STALE_MARKER).exists()


def test_boot_fetches_again_only_after_the_watcher_marked_the_index_stale(tmp_path, monkeypatch):
    mod = _load_fetch_serenedb_meta()
    (tmp_path / ".ready").write_text("v1\n")
    monkeypatch.setenv("SERENEDB_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("R2_ENDPOINT", "https://r2.example")
    monkeypatch.setenv("R2_RO_ACCESS_KEY_ID", "ak")
    monkeypatch.setenv("R2_RO_SECRET_ACCESS_KEY", "sk")
    fetched = []

    def fake_bootstrap(**kwargs):
        fetched.append(kwargs["data_dir"])
        return {"version": "v2", "meta_bytes": 1}

    monkeypatch.setattr(mod, "bootstrap_data_dir", fake_bootstrap)

    assert mod.main([]) == 0 and not fetched
    (tmp_path / mod.STALE_MARKER).touch()
    assert mod.main([]) == 0 and fetched == [tmp_path]


def test_watch_without_credentials_fails_so_the_server_keeps_running(tmp_path, monkeypatch):
    mod = _load_fetch_serenedb_meta()
    monkeypatch.setenv("SERENEDB_DATA_DIR", str(tmp_path))
    for name in ("R2_ENDPOINT", "R2_RO_ACCESS_KEY_ID", "R2_ACCESS_KEY_ID"):
        monkeypatch.delenv(name, raising=False)
    assert mod.main(["--watch"]) == 2
