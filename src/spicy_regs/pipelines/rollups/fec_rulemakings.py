"""Rollup pipeline: FEC rulemakings and rulemaking documents/comments.

Mirrors :mod:`spicy_regs.pipelines.rollups.fdic_rulemakings`: ingests an
external source (``inputs`` is empty) from OpenFEC's official
``/v1/rulemaking/search/`` endpoint and publishes ``fec_rulemakings.parquet``
and ``fec_rulemaking_documents.parquet`` via immutable table generations before
uploading the persisted crawl state (``crawl_state/fec_rulemakings.json``).

Optional environment overrides (helpful for bounded local runs):
* ``FEC_RULEMAKINGS_MAX_MINUTES`` — crawl budget in minutes (default: :data:`DEFAULT_MAX_MINUTES`)
* ``FEC_RULEMAKINGS_PAGE_SIZE`` — ``hits_returned`` per API page (default: 50)
* ``FEC_RULEMAKINGS_MAX_RULEMAKINGS`` — cap rulemakings fetched from the API
* ``FEC_RULEMAKINGS_MAX_DOCUMENT_FETCHES`` — cap PDF downloads per run
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import ClassVar

from loguru import logger

from spicy_regs.pipelines.rollups.base import RollupPipeline, make_rollup_app
from spicy_regs.sources import immutable_publish, r2
from spicy_regs.sources.fec_rulemakings import DEFAULT_HITS_RETURNED
from spicy_regs.transforms.build_fec_rulemakings import (
    DEFAULT_MAX_MINUTES,
    RULEMAKINGS_OUTPUT,
    STATE_KEY,
    FecRulemakingsBuild,
    build_fec_rulemakings,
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


class FecRulemakingsRollup(RollupPipeline):
    """FEC rulemakings and rulemaking documents/comments (OpenFEC API + PDFs)."""

    name: ClassVar[str] = "fec-rulemakings"
    inputs: ClassVar[tuple[str, ...]] = ()
    output: ClassVar[str] = RULEMAKINGS_OUTPUT

    def run(self) -> None:
        output_dir = self.output_dir or (Path.cwd() / "output")
        output_dir.mkdir(parents=True, exist_ok=True)

        result = self.build_all(output_dir)

        if self.skip_upload:
            logger.info("skip_upload=True — FEC rulemaking tables left in {}", output_dir)
        else:
            ingested_at = datetime.now(timezone.utc).isoformat()
            for path in result.tables:
                immutable_publish.publish_table_generation(path, path.stem, ingested_at=ingested_at)
            # Upload crawl state only after every table has landed on R2.
            r2.upload_file(result.state_file, remote_key=STATE_KEY, ingested_at=ingested_at)

        if result.error:
            # Raised after publishing so progress made before the failure is kept.
            raise RuntimeError(f"FEC rulemakings crawl incomplete: {result.error}")
        logger.info("Done!")

    def build_all(self, output_dir: Path) -> FecRulemakingsBuild:
        page_size = _optional_int_env("FEC_RULEMAKINGS_PAGE_SIZE")
        return build_fec_rulemakings(
            output_dir,
            max_minutes=_float_env("FEC_RULEMAKINGS_MAX_MINUTES", DEFAULT_MAX_MINUTES),
            page_size=DEFAULT_HITS_RETURNED if page_size is None else page_size,
            max_rulemakings=_optional_int_env("FEC_RULEMAKINGS_MAX_RULEMAKINGS"),
            max_document_fetches=_optional_int_env("FEC_RULEMAKINGS_MAX_DOCUMENT_FETCHES"),
        )

    def build(self, output_dir: Path) -> Path:
        return self.build_all(output_dir).tables[0]


app = make_rollup_app(FecRulemakingsRollup)
main = app

if __name__ == "__main__":
    app()
