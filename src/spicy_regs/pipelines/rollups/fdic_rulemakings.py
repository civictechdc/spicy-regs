"""Rollup pipeline: FDIC Federal Register publications and public comments.

Mirrors :mod:`spicy_regs.pipelines.rollups.sec_rulemakings`: ingests an
external source (``inputs`` is empty) and publishes ``fdic_rulemakings.parquet``
and ``fdic_comments.parquet`` via immutable table generations before uploading
the persisted crawl state (``crawl_state/fdic_rulemakings.json``).

Optional environment overrides (helpful for bounded local runs):
* ``FDIC_MAX_MINUTES`` — crawl budget in minutes (default: :data:`DEFAULT_MAX_MINUTES`)
* ``FDIC_MIN_YEAR`` — earliest archive year to crawl (default: 2009)
* ``FDIC_MAX_ARCHIVE_YEARS`` — cap historical archive pages fetched per run
* ``FDIC_MAX_COMMENT_PAGES`` — cap comment pages fetched per run
* ``FDIC_MAX_DOCUMENT_FETCHES`` — cap comment PDF/HTML downloads per run
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import ClassVar

from loguru import logger

from spicy_regs.pipelines.rollups.base import RollupPipeline, make_rollup_app
from spicy_regs.sources import immutable_publish, r2
from spicy_regs.sources.fdic_rulemakings import MIN_ARCHIVE_YEAR
from spicy_regs.transforms.build_fdic_rulemakings import (
    DEFAULT_MAX_MINUTES,
    RULEMAKINGS_OUTPUT,
    STATE_KEY,
    FdicRulemakingsBuild,
    build_fdic_rulemakings,
)


def _float_env(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc


def _optional_int_env(name: str) -> int | None:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc


class FdicRulemakingsRollup(RollupPipeline):
    """FDIC Federal Register publications and public comments (2009–present)."""

    name: ClassVar[str] = "fdic-rulemakings"
    inputs: ClassVar[tuple[str, ...]] = ()
    output: ClassVar[str] = RULEMAKINGS_OUTPUT

    def run(self) -> None:
        output_dir = self.output_dir or (Path.cwd() / "output")
        output_dir.mkdir(parents=True, exist_ok=True)

        result = self.build_all(output_dir)

        if self.skip_upload:
            logger.info("skip_upload=True — FDIC tables left in {}", output_dir)
        else:
            ingested_at = datetime.now(timezone.utc).isoformat()
            for path in result.tables:
                immutable_publish.publish_table_generation(path, path.stem, ingested_at=ingested_at)
            # Upload crawl state only after every table has landed on R2.
            r2.upload_file(result.state_file, remote_key=STATE_KEY, ingested_at=ingested_at)

        if result.error:
            # Raised after publishing so progress made before the failure is kept.
            raise RuntimeError(f"FDIC crawl incomplete: {result.error}")
        logger.info("Done!")

    def build_all(self, output_dir: Path) -> FdicRulemakingsBuild:
        min_year = _optional_int_env("FDIC_MIN_YEAR")
        return build_fdic_rulemakings(
            output_dir,
            max_minutes=_float_env("FDIC_MAX_MINUTES", DEFAULT_MAX_MINUTES),
            min_year=MIN_ARCHIVE_YEAR if min_year is None else min_year,
            max_archive_years=_optional_int_env("FDIC_MAX_ARCHIVE_YEARS"),
            max_comment_pages=_optional_int_env("FDIC_MAX_COMMENT_PAGES"),
            max_document_fetches=_optional_int_env("FDIC_MAX_DOCUMENT_FETCHES"),
        )

    def build(self, output_dir: Path) -> Path:
        return self.build_all(output_dir).tables[0]


app = make_rollup_app(FdicRulemakingsRollup)

if __name__ == "__main__":
    app()
