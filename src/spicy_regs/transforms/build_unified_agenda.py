"""Transform: build ``unified_agenda.parquet`` from the reginfo.gov export.

Produces the pinned 17 all-VARCHAR columns keyed by (``rin``, ``agenda_edition``).
The Unified Agenda is a Tier-1 rulemaking-lifecycle source: keyed by RIN, it is
the upstream, forward-looking companion to ``federal_register`` (also RIN-keyed)
and the regulations.gov ``dockets``/``documents`` view — it lists actions
agencies *plan* to take, long before they publish.

Incremental by design. Each semiannual edition is a full re-statement of every
agency's active agenda, so re-fetching all historical editions every run would be
wasteful *and* would trip the R2 catastrophic-shrink guard on any short run.
Instead we:

1. Best-effort download the prior ``unified_agenda.parquet`` from R2.
2. Probe reginfo.gov for published editions newer than the prior table's max
   ``agenda_edition`` (see :func:`~spicy_regs.sources.unified_agenda.discover_editions`).
3. Fetch only those edition(s); none means the table is already current.
4. Union prior + new and dedup on (``rin``, ``agenda_edition``), preferring the
   freshly fetched row so a re-run of an edition refreshes it in place.

With no prior table (first run) step 2 finds just the latest published edition,
and step 4 keeps only it. If reginfo.gov is unreachable the build raises rather
than republishing the prior table as if it were current.

The reginfo.gov XML export the reader parses is documented in
:mod:`spicy_regs.sources.unified_agenda`; :func:`_shape` maps the reader's
normalized per-RIN dict onto the pinned 17 columns.
"""

from __future__ import annotations

import json
import re
from datetime import date
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.sources import r2
from spicy_regs.sources.unified_agenda import (
    UnifiedAgendaReader,
    UnifiedAgendaUnavailable,
    discover_editions,
    publication_id,
)

OUTPUT = "unified_agenda.parquet"
_ROW_GROUP_SIZE = 16_384

# The published schema: 17 columns, all VARCHAR; array-valued fields serialized
# as JSON strings. Primary / dedup key is (rin, agenda_edition).
COLUMNS = (
    "rin",
    "agency_code",
    "agency_name",
    "title",
    "abstract",
    "rin_status",
    "rule_stage",
    "priority_category",
    "agenda_edition",
    "major",
    "publication_id",
    "timetable_json",
    "cfr_references_json",
    "legal_authority_json",
    "first_action_date",
    "next_action_date",
    "url",
)
_SCHEMA = pa.schema([(c, pa.string()) for c in COLUMNS])


def _s(value: object) -> str | None:
    """Coerce a scalar to str, preserving NULL. (some fields arrive as ints/bools.)"""
    if value is None:
        return None
    return str(value)


# reginfo timetable dates are ``MM/DD/YYYY`` (day may be ``00`` for month-only);
# anything else (e.g. ``To Be Determined``) is not a real date and is skipped.
_MDY = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})$")


def _iso_dates(timetable: list) -> list[str]:
    """Return the timetable's parseable action dates as sorted ISO ``YYYY-MM-DD``."""
    dates: set[str] = set()
    for entry in timetable:
        raw = (entry or {}).get("date")
        if not isinstance(raw, str):
            continue
        m = _MDY.match(raw.strip())
        if not m:
            continue
        month, day, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
        # The exports contain placeholder years such as 0000 and 9999.
        # Keep the source strings in timetable_json, including month-only days.
        if not 1900 <= year <= 2100:
            continue
        try:
            dates.add(date(year, month, day or 1).isoformat())
        except ValueError:
            continue
    return sorted(dates)


def _action_dates(timetable: list) -> tuple[str | None, str | None]:
    dates = _iso_dates(timetable)
    return (dates[0] if dates else None, dates[1] if len(dates) > 1 else None)


def _correct_prior_dates(batch: pa.RecordBatch) -> pa.RecordBatch:
    """Earlier exports used invalid years in derived fields. Keep every source field."""
    columns = ("first_action_date", "next_action_date")
    first, second = (batch.column(name).to_pylist() for name in columns)
    changed = False
    for i, pair in enumerate(zip(first, second, strict=True)):
        try:
            if all(value is None or 1900 <= date.fromisoformat(value).year <= 2100 for value in pair):
                continue
        except ValueError:
            pass
        raw = batch.column("timetable_json")[i].as_py()
        first[i], second[i] = _action_dates(json.loads(raw or "[]"))
        changed = True
    if changed:
        for name, values in zip(columns, (first, second), strict=True):
            batch = batch.set_column(batch.schema.get_field_index(name), name, pa.array(values, type=pa.string()))
    return batch


def _shape(doc: dict) -> dict:
    """Map one normalized Unified Agenda RIN dict onto the published column shape.

    The reader (:mod:`spicy_regs.sources.unified_agenda`) already normalizes the
    XML tags onto these keys. ``first_action_date`` / ``next_action_date`` are
    derived from the timetable (earliest action, then the earliest later action);
    ``url`` is the deterministic per-RIN reginfo detail page.
    """
    timetable = doc.get("timetable") or []
    first_action, next_action = _action_dates(timetable)

    rin = _s(doc.get("rin"))
    edition = _s(doc.get("agenda_edition"))
    url = None
    if rin and edition:
        url = f"https://www.reginfo.gov/public/do/eAgendaViewRule?pubId={edition}&RIN={rin}"

    return {
        "rin": rin,
        "agency_code": _s(doc.get("agency_code")),
        "agency_name": _s(doc.get("agency_name")),
        "title": _s(doc.get("title")),
        "abstract": _s(doc.get("abstract")),
        "rin_status": _s(doc.get("rin_status")),
        "rule_stage": _s(doc.get("rule_stage")),
        "priority_category": _s(doc.get("priority_category")),
        "agenda_edition": edition,
        "major": _s(doc.get("major")),
        "publication_id": _s(doc.get("publication_id")),
        "timetable_json": json.dumps(timetable),
        "cfr_references_json": json.dumps(doc.get("cfr_references") or []),
        "legal_authority_json": json.dumps(doc.get("legal_authority") or []),
        "first_action_date": first_action,
        "next_action_date": next_action,
        "url": url,
    }


_EDITION_RE = r"^[0-9]{4}(04|10)$"


def _prior_max_edition(prior_file: Path) -> str | None:
    """Newest ``YYYYMM`` ``agenda_edition`` in the prior table, or None if empty/absent.

    Only well-formed semiannual editions count, so a stray legacy value (e.g.
    the one-off ``2012`` file) can't skew the comparison.
    """
    if not prior_file.exists():
        return None
    import duckdb

    row = duckdb.execute(
        f"SELECT max(agenda_edition) FROM read_parquet('{prior_file}') WHERE regexp_matches(agenda_edition, ?)",
        [_EDITION_RE],
    ).fetchone()
    if not row or row[0] is None:
        return None
    return str(row[0])


def build_unified_agenda(output_dir: Path, *, editions: tuple[str, ...] | None = None, xml: Path | None = None) -> Path:
    """Build ``unified_agenda.parquet`` (incremental merge with the prior table).

    ``editions`` overrides discovery and fetches exactly those editions.
    """
    import duckdb

    if xml is not None and (not editions or len(editions) != 1):
        raise ValueError("A local XML export requires exactly one edition")
    out_file = output_dir / OUTPUT
    prior_file = output_dir / "_ua_prior.parquet"
    new_file = output_dir / "_ua_new.parquet"

    try:
        # 1. Pull the prior table (best effort — absence just means no merge base).
        have_prior = prior_file.exists() or r2.download(OUTPUT, prior_file)
        if have_prior:
            logger.info("Unified Agenda: merging against prior table {}", prior_file)
        else:
            logger.info("Unified Agenda: no prior table found — starting fresh")

        # 2. Work out which editions to fetch: anything published that is newer than
        #    the newest stored edition (or just the latest one, on a first run).
        #    discover_editions raises if reginfo.gov is unreachable, so an outage
        #    fails the run loudly instead of republishing a silently stale table.
        if editions is None:
            stored_max = _prior_max_edition(prior_file) if have_prior else None
            logger.info("Unified Agenda: newest stored edition is {}", stored_max or "(none)")
            editions = discover_editions(after=stored_max)

        # 3. Fetch + shape those edition(s) into a "new rows" parquet.
        rows: list[dict] = []
        if editions:
            reader = UnifiedAgendaReader(editions=editions)
            records = reader.iter_records() if xml is None else reader.read_edition(editions[0], xml.read_bytes())
            rows = [_shape(doc) for doc in records]
            # Every edition here was requested explicitly or probed as published, so
            # an empty one is a failed download, not a missing edition. Abort rather
            # than publish without it: the next run would treat it as already stored
            # (if a newer edition did land) and never fetch it again.
            empty = [ed for ed in editions if not reader.edition_counts.get(ed)]
            if empty:
                raise UnifiedAgendaUnavailable(f"edition(s) {', '.join(empty)} yielded no records")
        else:
            logger.info("Unified Agenda: stored table is current; nothing to fetch")
        table = pa.Table.from_pylist(rows, schema=_SCHEMA) if rows else _SCHEMA.empty_table()
        pq.write_table(table, new_file, compression="zstd")
        logger.info("Unified Agenda: fetched {:,} entries this run", len(rows))

        # 4. Merge prior + new, dedup on (rin, agenda_edition) preferring the new row.
        spill_dir = output_dir / ".duckdb_tmp"
        spill_dir.mkdir(exist_ok=True)
        con = duckdb.connect()
        con.execute("SET memory_limit='4GB'")
        con.execute("SET preserve_insertion_order=false")
        con.execute("SET threads=2")
        con.execute(f"SET temp_directory='{spill_dir}'")

        cols = ", ".join(COLUMNS)
        if have_prior:
            union = (
                f"SELECT {cols}, 0 AS _src FROM read_parquet('{prior_file}') "
                f"UNION ALL BY NAME "
                f"SELECT {cols}, 1 AS _src FROM read_parquet('{new_file}')"
            )
        else:
            union = f"SELECT {cols}, 1 AS _src FROM read_parquet('{new_file}')"

        # Keep the newest edition together. Group the remaining history by
        # RIN. Arrow writes string bounds so readers can skip unrelated groups.
        query = f"""
            SELECT {cols} FROM (
                SELECT {cols}, ROW_NUMBER() OVER (
                    PARTITION BY rin, agenda_edition ORDER BY _src DESC
                ) AS _rn
                FROM ({union})
                WHERE rin IS NOT NULL
            )
            WHERE _rn = 1
            ORDER BY (agenda_edition = max(agenda_edition) OVER ()) DESC, rin, agenda_edition DESC
        """
        try:
            batches = con.execute(query).fetch_record_batch(_ROW_GROUP_SIZE)
            with pq.ParquetWriter(out_file, _SCHEMA, compression="zstd") as writer:
                for batch in batches:
                    writer.write_batch(_correct_prior_dates(batch))
        finally:
            con.close()
    finally:
        # Housekeeping, on success *and* on the raise paths above: a leftover
        # _ua_prior.parquet would be reused as a stale prior by a later local run.
        for scratch in (prior_file, new_file):
            scratch.unlink(missing_ok=True)

    total = pq.ParquetFile(out_file).metadata.num_rows
    logger.info("Unified Agenda: {:,} rows", total)
    return out_file


def _valid_edition(edition: str) -> bool:
    return bool(re.fullmatch(_EDITION_RE, edition or "")) and "199510" <= edition <= f"{date.today().year}10"


def _check_recovery_prior(path: Path, requested: str) -> None:
    """The merge must preserve every prior row and add a previously missing edition."""
    with pq.ParquetFile(path) as source:
        if not source.metadata.num_rows or source.schema_arrow != _SCHEMA:
            raise ValueError("Expected a nonempty published Unified Agenda table")
        seen = set()
        for batch in source.iter_batches(columns=["rin", "agenda_edition", "publication_id"]):
            for row in batch.to_pylist():
                rin, edition = row["rin"], row["agenda_edition"]
                if not rin or rin != rin.strip() or (rin, edition) in seen:
                    raise ValueError(f"Invalid or duplicate prior key {(rin, edition)}")
                if not _valid_edition(edition) or row["publication_id"] != edition:
                    raise ValueError(f"Invalid prior edition for {rin}: {edition!r}")
                if edition == requested:
                    raise ValueError(f"Edition {requested} already present in the prior table")
                seen.add((rin, edition))


def recover_edition(*, edition: str, prior: Path, output_dir: Path, xml: Path | None = None) -> Path:
    """Build a separate candidate with one missing edition. Never upload it."""
    expected = publication_id(edition)
    if not _valid_edition(expected):
        raise ValueError("Expected YYYY04 or YYYY10 from 199510 onward, or the legacy 2012 filename")

    result = output_dir / OUTPUT
    if result.exists():
        raise FileExistsError(f"Choose a fresh output directory to preserve {result}")
    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_dir) as scratch:
        work = Path(scratch)
        # The incremental builder consumes its scratch prior, even on failure.
        baseline = work / "_ua_prior.parquet"
        copyfile(prior, baseline)
        _check_recovery_prior(baseline, expected)
        candidate = build_unified_agenda(work, editions=(edition,), xml=xml)
        # Link only a complete candidate, without overwriting a concurrent result.
        result.hardlink_to(candidate)
    return result
