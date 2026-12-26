"""Rollup pipeline: PCAOB rulemaking dockets and public comment letters.

Mirrors :mod:`spicy_regs.pipelines.rollups.fdic_rulemakings`: ingests an
external source (``inputs`` is empty) and publishes ``pcaob_rulemakings.parquet``
and ``pcaob_comments.parquet`` via immutable table generations before uploading
the persisted crawl state (``crawl_state/pcaob_rulemakings.json``).

Optional environment overrides (helpful for bounded local runs):
* ``PCAOB_MAX_MINUTES`` — crawl budget in minutes (default: :data:`DEFAULT_MAX_MINUTES`)
* ``PCAOB_REQUEST_DELAY_S`` — delay in seconds between HTTP requests (default: ``0.35``)
* ``PCAOB_USER_AGENT`` — HTTP ``User-Agent`` header
* ``PCAOB_MAX_DOCKETS`` — cap docket detail pages fetched per run
* ``PCAOB_MAX_COMMENT_PAGES`` — cap comment/statement pages fetched per run
* ``PCAOB_MAX_DOCUMENT_FETCHES`` — cap comment PDF downloads per run
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import ClassVar

from loguru import logger

from spicy_regs.pipelines.rollups.base import RollupPipeline, make_rollup_app
from spicy_regs.sources import immutable_publish, r2
from spicy_regs.transforms.build_pcaob_rulemakings import (
    DEFAULT_MAX_MINUTES,
    RULEMAKINGS_OUTPUT,
    STATE_KEY,
    PcaobRulemakingsBuild,
    build_pcaob_rulemakings,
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


class PcaobRulemakingsRollup(RollupPipeline):
    """PCAOB rulemaking dockets and public comment letters (2003–present)."""

    name: ClassVar[str] = "pcaob-rulemakings"
    inputs: ClassVar[tuple[str, ...]] = ()
    output: ClassVar[str] = RULEMAKINGS_OUTPUT

    def run(self) -> None:
        output_dir = self.output_dir or (Path.cwd() / "output")
        output_dir.mkdir(parents=True, exist_ok=True)

        result = self.build_all(output_dir)

        if self.skip_upload:
            logger.info("skip_upload=True — PCAOB tables left in {}", output_dir)
        else:
            ingested_at = datetime.now(timezone.utc).isoformat()
            for path in result.tables:
                immutable_publish.publish_table_generation(path, path.stem, ingested_at=ingested_at)
            # Upload crawl state only after every table has landed on R2.
            r2.upload_file(result.state_file, remote_key=STATE_KEY, ingested_at=ingested_at)

        if result.error:
            # Raised after publishing so progress made before the failure is kept.
            raise RuntimeError(f"PCAOB crawl incomplete: {result.error}")
        logger.info("Done!")

    def build_all(self, output_dir: Path) -> PcaobRulemakingsBuild:
        return build_pcaob_rulemakings(
            output_dir,
            max_minutes=_float_env("PCAOB_MAX_MINUTES", DEFAULT_MAX_MINUTES),
            max_dockets=_optional_int_env("PCAOB_MAX_DOCKETS"),
            max_comment_pages=_optional_int_env("PCAOB_MAX_COMMENT_PAGES"),
            max_document_fetches=_optional_int_env("PCAOB_MAX_DOCUMENT_FETCHES"),
        )

    def build(self, output_dir: Path) -> Path:
        return self.build_all(output_dir).tables[0]


app = make_rollup_app(PcaobRulemakingsRollup)

if __name__ == "__main__":
    app()
