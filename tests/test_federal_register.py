"""Hermetic tests for the Federal Register ingest (no network).

Covers the two pieces with real logic: the raw-doc → published-schema mapping
(``_shape``) and the date-window subdivision the reader uses to work around the
API's per-query truncation.
"""

from __future__ import annotations

import json
from datetime import date

import pyarrow.parquet as pq

from spicy_regs.sources.federal_register import FederalRegisterReader
from spicy_regs.transforms.build_federal_register import COLUMNS, _shape, build_federal_register

_RAW_DOC = {
    "document_number": "2024-00001",
    "title": "A Proposed Rule",
    "abstract": "Does a thing.",
    "type": "Proposed Rule",
    "publication_date": "2024-03-01",
    "effective_on": None,
    "docket_ids": ["EPA-HQ-OAR-2024-0001", "FRL-1234-01-OAR"],
    "regulation_id_numbers": ["2060-AV12"],
    "cfr_references": [{"title": 40, "part": 60, "chapter": None, "citation_url": None}],
    "agencies": [
        {
            "raw_name": "ENVIRONMENTAL PROTECTION AGENCY",
            "name": "Environmental Protection Agency",
            "slug": "environmental-protection-agency",
        },
        {"raw_name": "No slug agency", "name": "No slug agency"},
    ],
    "volume": 89,
    "start_page": 1234,
    "end_page": 1240,
    "executive_order_number": None,
    "html_url": "https://www.federalregister.gov/d/2024-00001",
}


def test_shape_produces_exact_schema():
    row = _shape(_RAW_DOC)
    # Every published column present, and nothing extra.
    assert set(row) == set(COLUMNS)


def test_shape_maps_and_serializes_fields():
    row = _shape(_RAW_DOC)
    assert row["document_number"] == "2024-00001"
    assert row["document_type"] == "Proposed Rule"  # API `type` -> document_type
    # Array fields serialize to JSON strings.
    assert json.loads(row["docket_ids_json"]) == ["EPA-HQ-OAR-2024-0001", "FRL-1234-01-OAR"]
    assert json.loads(row["regulation_id_numbers_json"]) == ["2060-AV12"]
    assert json.loads(row["cfr_references_json"])[0]["part"] == 60
    # agency_slugs is a comma-joined string of slugs, skipping agencies with none.
    assert row["agency_slugs"] == "environmental-protection-agency"
    # Integer scalars stringify (schema is all-VARCHAR).
    assert row["volume"] == "89"
    assert row["start_page"] == "1234"
    # Null passthrough, and modify_date is unknown from the REST API.
    assert row["effective_on"] is None
    assert row["executive_order_number"] is None
    assert row["modify_date"] is None


def test_shape_handles_missing_arrays():
    row = _shape({"document_number": "x"})
    assert row["docket_ids_json"] == "[]"
    assert row["regulation_id_numbers_json"] == "[]"
    assert row["cfr_references_json"] == "[]"
    assert row["agencies_json"] == "[]"
    assert row["agency_slugs"] is None


def _doc(n: int, day: str) -> dict:
    return {"document_number": f"D{n}", "publication_date": day}


def test_window_subdivides_on_truncation(monkeypatch):
    """A truncated window must split and recurse so no document is dropped.

    We simulate an API that returns only 1 of 2 documents for any multi-day
    window, but the full set for a single day. The reader should recover all
    documents by subdividing down to single days.
    """
    reader = FederalRegisterReader(since=date(2024, 1, 1), until=date(2024, 1, 2))

    def fake_page_window(gte: date, lte: date):
        if gte == lte:
            # Single day: return that day's full (small) result set.
            return [_doc(gte.day, gte.isoformat())], 1
        # Multi-day window: report 2 total but only hand back 1 (truncated).
        return [_doc(gte.day, gte.isoformat())], 2

    monkeypatch.setattr(reader, "_page_window", fake_page_window)
    # _fetch_window doesn't need the httpx client once _page_window is stubbed.
    got = [d["document_number"] for d in reader._fetch_window(date(2024, 1, 1), date(2024, 1, 2))]
    assert sorted(got) == ["D1", "D2"]


def test_split_with_missing_document_keeps_prior(tmp_path, monkeypatch):
    import shutil

    import pyarrow as pa
    import pytest

    from spicy_regs.transforms.build_federal_register import OUTPUT, _SCHEMA, r2

    target = tmp_path / OUTPUT
    pq.write_table(pa.Table.from_pylist([_shape(_RAW_DOC)], schema=_SCHEMA), target)
    prior = target.read_bytes()
    monkeypatch.setattr(r2, "download", lambda _, path: shutil.copyfile(target, path))

    # The two daily responses look complete on their own but disagree with the first count.
    first = _doc(1, "2024-01-01")
    replies = iter([{"count": 2, "results": [first]}, {"count": 1, "results": [first]}, {"count": 0, "results": []}])
    monkeypatch.setattr(FederalRegisterReader, "_get", lambda *args: next(replies))
    with pytest.raises(ValueError, match="2024-01-01 through 2024-01-02.*2.*1"):
        build_federal_register(tmp_path, since=date(2024, 1, 1), until=date(2024, 1, 2))
    assert target.read_bytes() == prior


def test_split_counts_only_the_current_window_and_respects_the_cap(monkeypatch):
    import pytest

    from spicy_regs.sources import federal_register

    monkeypatch.setattr(federal_register, "_RESULT_CAP", 3)
    start, end = date(2024, 1, 1), date(2024, 1, 2)
    first = [_doc(i, start.isoformat()) for i in (1, 2)]
    second = [_doc(i, end.isoformat()) for i in (3, 4)]
    reader = FederalRegisterReader()

    def split(reported, last_day):
        pages = iter([([], reported), (first, 2), (last_day, len(last_day))])
        monkeypatch.setattr(reader, "_page_window", lambda *_: next(pages))
        return list(reader._fetch_window(start, end))

    # The service can cap a large total. Smaller totals must match exactly.
    assert split(3, second) == first + second
    with pytest.raises(ValueError, match="reported 3.*received 2"):
        split(3, [])
    with pytest.raises(ValueError, match="reported 2.*received 4"):
        split(2, second)


def test_backfill_keeps_reused_numbers_and_daily_refresh_keeps_history(tmp_path, monkeypatch):
    import shutil

    import pyarrow as pa

    from spicy_regs.pipelines.rollups.federal_register import FederalRegisterRollup
    from spicy_regs.transforms.build_federal_register import _SCHEMA, r2

    original = tmp_path / "public.parquet"
    number = "2015-25354"
    row = dict(_RAW_DOC, document_number=number, publication_date="2015-10-13")
    pq.write_table(pa.Table.from_pylist([dict(_shape(row), modify_date="2015-10-14")], schema=_SCHEMA), original)
    monkeypatch.setattr(r2, "download", lambda _, path: shutil.copyfile(original, path))
    monkeypatch.setenv("FR_SINCE", "1994-01-01")
    monkeypatch.setenv("FR_UNTIL", "2015-10-06")

    def history(reader):
        assert (reader.since, reader.until) == (date(1994, 1, 1), date(2015, 10, 6))
        yield _doc(1, "1994-01-03")
        yield dict(row, publication_date="2015-10-06")

    monkeypatch.setattr(FederalRegisterReader, "iter_records", history)
    job = FederalRegisterRollup(output_dir=tmp_path)
    for _ in range(2):
        job.run()
        target = tmp_path / job.output
        # Remote readers use the sorted date bounds to skip unrelated issues.
        group = pq.read_metadata(target).row_group(0)
        dates = group.column(_SCHEMA.get_field_index("publication_date")).statistics
        assert (dates.min, dates.max) == ("1994-01-03", "2015-10-13")
        assert pq.read_table(target)["publication_date"].to_pylist() == ["2015-10-13", "2015-10-06", "1994-01-03"]
        shutil.copyfile(target, original)
    monkeypatch.delenv("FR_SINCE")
    monkeypatch.delenv("FR_UNTIL")

    def update(reader):
        assert reader.since == date(2015, 10, 6)
        yield dict(row, title="Revised")

    monkeypatch.setattr(FederalRegisterReader, "iter_records", update)
    job.run()
    assert pq.read_table(tmp_path / job.output)["modify_date"].to_pylist() == ["2015-10-14", None, None]
    assert pq.read_table(tmp_path / job.output)["title"].to_pylist() == ["Revised", row["title"], None]


def test_failed_or_incomplete_day_does_not_replace_prior(tmp_path, monkeypatch):
    import pytest

    from spicy_regs.transforms.build_federal_register import OUTPUT, r2

    monkeypatch.setattr(r2, "download", lambda *_: False)
    target = tmp_path / OUTPUT
    target.write_bytes(b"previous")
    day = date(1994, 1, 3)
    with pytest.raises(RuntimeError, match="requires the existing"):
        build_federal_register(tmp_path, since=day, until=day)
    d = _doc(1, day.isoformat())
    for payload in (
        None,
        {},
        {"count": 2, "results": [d]},
        {"count": 10_000, "results": [], "next_page_url": "unused"},
        {"count": 2, "results": [d, d]},
        {"count": 1, "results": [_doc(1, "1995-03-04")]},
    ):
        monkeypatch.setattr(FederalRegisterReader, "_get", lambda *args: payload)
        reader = FederalRegisterReader(since=day, until=day)
        with pytest.raises((ValueError, RuntimeError)):
            list(reader.iter_records())
    monkeypatch.setattr(FederalRegisterReader, "_get", lambda *args: None)
    with pytest.raises(RuntimeError, match="Failed to read"):
        build_federal_register(tmp_path)
    assert target.read_bytes() == b"previous"


def test_reader_bounds_initial_windows(monkeypatch):
    windows = []

    def page(self, gte, lte):
        windows.append((gte, lte))
        return [_doc(1, gte.isoformat())], 1

    monkeypatch.setattr(FederalRegisterReader, "_page_window", page)
    reader = FederalRegisterReader(since=date(1994, 1, 1), until=date(1994, 2, 2))
    assert len(list(reader.iter_records())) == 2
    assert windows == [(date(1994, 1, 1), date(1994, 1, 31)), (date(1994, 2, 1), date(1994, 2, 2))]


def test_reader_rejects_a_whole_empty_month(monkeypatch):
    import pytest

    reader = FederalRegisterReader(since=date(1994, 1, 1), until=date(1994, 2, 2))
    monkeypatch.setattr(reader, "_page_window", lambda *args: ([], 0))
    with pytest.raises(ValueError, match="Empty Federal Register month"):
        list(reader.iter_records())


def test_docket_id_survives_old_schema_and_refresh_by_issue(tmp_path, monkeypatch):
    import shutil

    import pyarrow as pa
    import pytest

    from spicy_regs.sources.federal_register import FIELDS
    from spicy_regs.transforms.build_federal_register import _SCHEMA, r2

    assert "regulations_dot_gov_info" in FIELDS
    field = "regulations_dot_gov_docket_id"
    old = tmp_path / "old.parquet"
    first = dict(_RAW_DOC, publication_date="2024-02-29")
    prior = pa.Table.from_pylist([_shape(first), _shape(_RAW_DOC)], schema=_SCHEMA).drop([field])
    pq.write_table(prior, old)
    monkeypatch.setattr(r2, "download", lambda _, path: shutil.copyfile(old, path))
    incoming = dict(first, regulations_dot_gov_info={"docket_id": "FDA-1999-D-0065"})
    monkeypatch.setattr(FederalRegisterReader, "iter_records", lambda _: iter([incoming]))

    day = date(2024, 2, 29)
    result = build_federal_register(tmp_path, since=day, until=day)
    table = pq.read_table(result)
    assert table.schema == _SCHEMA
    assert table[field].to_pylist() == [None, "FDA-1999-D-0065"]
    assert table.drop([field]).to_pylist() == prior.to_pylist()[::-1]
    for info, expected in [
        ({}, "FDA-1999-D-0065"),
        ({"regulations_dot_gov_info": None}, None),
        ({"regulations_dot_gov_info": {"document_id": "EPA-2020-1234-0001"}}, None),
    ]:
        shutil.copyfile(result, old)
        incoming = dict(first, **info)
        assert pq.read_table(build_federal_register(tmp_path))[field].to_pylist() == [None, expected]
    incoming = dict(first, regulations_dot_gov_info={"docket_id": ["a", "b"]})
    with pytest.raises(ValueError, match="docket_id"):
        build_federal_register(tmp_path)
    assert result.read_bytes() == old.read_bytes()


def test_merge_without_a_prior_table(monkeypatch, tmp_path):
    fetched = [{"document_number": "A", "publication_date": "2024-01-03", "title": "new A"}]
    monkeypatch.setattr("spicy_regs.sources.r2.download", lambda *_: False)
    monkeypatch.setattr(FederalRegisterReader, "iter_records", lambda self: iter(fetched))

    out = pq.read_table(build_federal_register(tmp_path))

    assert out.column("title").to_pylist() == ["new A"]
