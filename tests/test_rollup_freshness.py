from datetime import date

from scripts.check_rollup_freshness import evaluate_comment_coverage, evaluate_date_rows, evaluate_row_changes


def test_date_freshness_checks_both_congress_watermarks():
    rows = [
        ("congress_bills", "update watermark", "2026-07-19", 100),
        ("congress_bills", "latest action", "2025-04-02", 100),
    ]
    failures = evaluate_date_rows(rows, date(2026, 7, 20))
    assert len(failures) == 1
    assert "latest action" in failures[0]


def test_row_count_state_flags_a_stalled_source():
    state = {"usaspending_recipients": {"count": 100_000, "last_changed": "2026-07-01"}}
    rows = [("usaspending_recipients", "row count", None, 100_000)]
    failures = evaluate_row_changes(rows, state, date(2026, 7, 20))
    assert failures


def test_row_count_change_resets_the_clock():
    state = {"usaspending_recipients": {"count": 99_000, "last_changed": "2026-07-01"}}
    rows = [("usaspending_recipients", "row count", None, 100_000)]
    assert evaluate_row_changes(rows, state, date(2026, 7, 20)) == []
    assert state["usaspending_recipients"] == {"count": 100_000, "last_changed": "2026-07-20"}


def test_base_tables_are_monitored():
    """dockets/documents must stay covered — nothing watched them for 8 weeks."""
    from scripts.check_rollup_freshness import DATE_CHECKS

    monitored = {(c.table, c.column) for c in DATE_CHECKS}
    assert ("dockets", "modify_date") in monitored
    assert ("documents", "modify_date") in monitored


def test_base_table_checks_avoid_future_dated_posted_date():
    """documents.posted_date carries future effective dates and can't detect a stall."""
    from scripts.check_rollup_freshness import DATE_CHECKS

    assert ("documents", "posted_date") not in {(c.table, c.column) for c in DATE_CHECKS}


def test_frozen_dockets_watermark_fails():
    """The exact production regression: dockets stuck at 2026-07-02."""
    rows = [("dockets", "modify_date", "2026-07-02T20:46:17Z", 276_326)]
    failures = evaluate_date_rows(rows, date(2026, 8, 26))
    assert len(failures) == 1
    assert "dockets" in failures[0]


def test_current_dockets_watermark_passes():
    rows = [("dockets", "modify_date", "2026-08-25T12:00:00Z", 278_000)]
    assert evaluate_date_rows(rows, date(2026, 8, 26)) == []


def test_quiet_agencies_are_watched_by_crawl_time_not_agency_dates():
    """PCAOB and FEC can go a year without acting, so agency dates would page falsely."""
    from scripts.check_rollup_freshness import DATE_CHECKS, SKIPPED

    columns = {t: {c.column for c in DATE_CHECKS if c.table == t} for t in ("pcaob_rulemakings", "fec_rulemakings")}
    assert columns == {"pcaob_rulemakings": {"fetched_at"}, "fec_rulemakings": {"fetched_at"}}
    assert not {c.table for c in DATE_CHECKS} & set(SKIPPED)


def test_stalled_agency_crawls_fail_after_four_days():
    tables = ("pcaob_rulemakings", "fec_rulemakings", "crb_proceedings", "frb_proposals")
    rows = [(t, "fetched_at", "2026-12-26T22:30:00Z", 100) for t in tables]
    assert evaluate_date_rows(rows, date(2026, 12, 30)) == []
    failures = evaluate_date_rows(rows, date(2026, 12, 31))
    assert [f.split()[0] for f in failures] == list(tables)


def test_crb_filing_stall_fails_even_when_the_index_refresh_is_current():
    rows = [
        ("crb_proceedings", "fetched_at", "2027-02-10T08:50:00Z", 506),
        ("crb_filings", "filing_date", "2026-12-23", 21_740),
    ]
    failures = evaluate_date_rows(rows, date(2027, 2, 10))
    assert len(failures) == 1
    assert "crb_filings" in failures[0]


def _baseline(counts):
    return {"comments_coverage": {"agencies": dict(counts), "as_of": "2026-09-05"}}


def test_comment_coverage_first_run_sets_baseline():
    state = {}
    assert evaluate_comment_coverage({"EPA": 100, "VA": 386_000}, state, date(2026, 9, 5)) == []
    assert state["comments_coverage"]["agencies"] == {"EPA": 100, "VA": 386_000}


def test_comment_coverage_flags_the_197_failure():
    """103 of 179 agencies left: the vanished agencies must fail, and keep failing."""
    state = _baseline({"EPA": 1_000_000, "VA": 386_000, "ERULE": 1})
    failures = evaluate_comment_coverage({"EPA": 1_000_000}, state, date(2026, 9, 7))
    assert any("VA vanished" in f for f in failures)
    assert any("ERULE vanished" in f for f in failures)
    assert any("total fell" in f for f in failures)
    # Baseline untouched, so the next night fails again instead of going green.
    assert state["comments_coverage"]["agencies"]["VA"] == 386_000
    assert evaluate_comment_coverage({"EPA": 1_000_000}, state, date(2026, 9, 8))


def test_comment_coverage_flags_a_stub_agency():
    state = _baseline({"EPA": 25_000_000, "VA": 386_000})
    failures = evaluate_comment_coverage({"EPA": 25_000_000, "VA": 12}, state, date(2026, 9, 9))
    # 386k of 25.4M is under the 2% total budget, so only the per-agency check fires.
    assert failures == ["comments: agency VA fell 386,000 -> 12 rows"]


def test_comment_coverage_tolerates_growth_and_dedupe_trickle():
    state = _baseline({"EPA": 1_000_000, "OMB": 800})
    counts = {"EPA": 999_600, "OMB": 300, "NEW": 5}
    assert evaluate_comment_coverage(counts, state, date(2026, 9, 9)) == []
    assert state["comments_coverage"]["agencies"] == counts


def test_comment_coverage_accept_rebaselines():
    state = _baseline({"EPA": 1_000, "GONE": 5_000})
    assert evaluate_comment_coverage({"EPA": 1_000}, state, date(2026, 9, 9), accept=True) == []
    assert state["comments_coverage"]["agencies"] == {"EPA": 1_000}


def test_mirror_age_flags_the_two_night_stall():
    """Nov 28-29, 2026: the public comments sat at the Nov 27 publish for two nights."""
    from datetime import datetime, timezone

    from scripts.check_rollup_freshness import evaluate_mirror_age

    now = datetime(2026, 11, 29, 23, 50, tzinfo=timezone.utc)
    failures = evaluate_mirror_age("Fri, 27 Nov 2026 21:50:00 GMT", now)
    assert len(failures) == 1
    assert "comments mirror" in failures[0]


def test_mirror_age_passes_after_a_normal_publish():
    from datetime import datetime, timezone

    from scripts.check_rollup_freshness import evaluate_mirror_age

    now = datetime(2026, 11, 30, 23, 50, tzinfo=timezone.utc)
    assert evaluate_mirror_age("Mon, 30 Nov 2026 21:55:00 GMT", now) == []
    # One missed night stays within budget, so a late or retried publish doesn't page.
    assert evaluate_mirror_age("Sun, 29 Nov 2026 21:55:00 GMT", now) == []


def test_mirror_age_flags_a_missing_header():
    from datetime import datetime, timezone

    from scripts.check_rollup_freshness import evaluate_mirror_age

    now = datetime(2026, 11, 30, 23, 50, tzinfo=timezone.utc)
    assert evaluate_mirror_age(None, now)
    assert evaluate_mirror_age("not a date", now)


def test_evaluate_mirror_age_accepts_iso_timestamps_and_names_manifest():
    from datetime import datetime, timezone

    from scripts import check_rollup_freshness as freshness

    now = datetime(2026, 11, 30, 23, 50, tzinfo=timezone.utc)
    assert freshness.evaluate_mirror_age("2026-11-30T21:55:00Z", now) == []
    assert freshness.evaluate_mirror_age("2026-11-29T21:55:00+00:00", now) == []
    assert freshness.evaluate_mirror_age("2026-11-27T21:50:00Z", now)

    missing_failures = freshness.evaluate_mirror_age(None, now)
    assert len(missing_failures) == 1
    assert freshness.MIRROR_MANIFEST in missing_failures[0]


def test_mirror_last_modified_reads_manifest_and_falls_back_on_404(monkeypatch):
    import httpx

    from scripts import check_rollup_freshness as freshness

    real_client = httpx.Client
    base_url = "https://data.test"

    def install_transport(handler):
        monkeypatch.setattr(
            freshness.httpx,
            "Client",
            lambda **kwargs: real_client(transport=httpx.MockTransport(handler), **kwargs),
        )

    install_transport(lambda _req: httpx.Response(200, json={"published_at": "  2026-11-30T21:55:00Z \n"}))
    assert freshness._mirror_last_modified(base_url) == "2026-11-30T21:55:00Z"

    install_transport(lambda _req: httpx.Response(200, text="{bad"))
    assert freshness._mirror_last_modified(base_url) is None

    requests_seen: list[tuple[str, str]] = []
    legacy_header = "Mon, 30 Nov 2026 21:55:00 GMT"

    def fallback_handler(request: httpx.Request) -> httpx.Response:
        requests_seen.append((request.method, request.url.path))
        if request.url.path.endswith(".json"):
            return httpx.Response(404)
        return httpx.Response(200, headers={"Last-Modified": legacy_header})

    install_transport(fallback_handler)
    assert freshness._mirror_last_modified(base_url) == legacy_header
    assert requests_seen == [("GET", "/generations/comments/manifest.json"), ("HEAD", "/comments.parquet")]


def test_mirror_last_modified_raises_without_fallback_on_server_errors(monkeypatch):
    import httpx
    import pytest

    from scripts import check_rollup_freshness as freshness

    real_client = httpx.Client
    base_url = "https://data.test"

    for status_code in (500, 403):
        requests_seen: list[tuple[str, str]] = []

        def error_handler(request: httpx.Request, code: int = status_code) -> httpx.Response:
            requests_seen.append((request.method, request.url.path))
            return httpx.Response(code)

        monkeypatch.setattr(
            freshness.httpx,
            "Client",
            lambda **kwargs: real_client(transport=httpx.MockTransport(error_handler), **kwargs),
        )
        with pytest.raises(httpx.HTTPStatusError):
            freshness._mirror_last_modified(base_url)
        assert requests_seen == [("GET", "/generations/comments/manifest.json")]


def test_sec_and_fdic_rulemakings_are_monitored():
    """SEC and FDIC rulemaking rollups are live on R2 and watched; comment tables stay skipped."""
    from scripts.check_rollup_freshness import DATE_CHECKS, SKIPPED

    monitored = {(c.table, c.column) for c in DATE_CHECKS}
    assert ("sec_rulemakings", "issue_date") in monitored
    assert ("fdic_rulemakings", "publication_date") in monitored
    assert ("fdic_rulemakings", "fetched_at") in monitored
    assert "sec_rulemakings" not in SKIPPED
    assert "fdic_rulemakings" not in SKIPPED
    assert "sec_comments" in SKIPPED
    assert "fdic_comments" in SKIPPED


def test_sec_and_fdic_rulemakings_freshness_evaluation():
    rows = [
        ("sec_rulemakings", "issue_date", "2026-12-18", 935),
        ("fdic_rulemakings", "publication_date", "2026-12-18", 1684),
        ("fdic_rulemakings", "fetched_at", "2026-12-26T06:48:54Z", 1684),
    ]
    assert evaluate_date_rows(rows, date(2026, 12, 26)) == []

    stale_rows = [
        ("sec_rulemakings", "issue_date", "2026-08-01", 935),
        ("fdic_rulemakings", "publication_date", "2026-10-01", 1684),
        ("fdic_rulemakings", "fetched_at", "2026-12-15T06:48:54Z", 1684),
    ]
    failures = evaluate_date_rows(stale_rows, date(2026, 12, 26))
    assert len(failures) == 3
    assert any("sec_rulemakings" in f for f in failures)
    assert any("fdic_rulemakings (publication_date)" in f for f in failures)
    assert any("fdic_rulemakings (fetched_at)" in f for f in failures)


def test_federal_register_rides_out_a_christmas_closure():
    # No editions 2026-12-24 (closure), 12-25 (holiday) or the weekend after.
    rows = [("federal_register", "publication_date", "2026-12-23", 810_778)]
    assert evaluate_date_rows(rows, date(2026, 12, 27)) == []
    failures = evaluate_date_rows(rows, date(2026, 12, 28))
    assert failures == ["federal_register (publication_date) is 5d old (budget 4d)"]
