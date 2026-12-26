"""Rollup pipeline: SEC rulemakings and public comments (sec_rulemakings, sec_comments).

Mirrors :mod:`spicy_regs.pipelines.rollups.va_townhall`: ingests an external
source (``inputs`` is empty) and publishes two Parquet tables plus a persisted
crawl state from a single time-bounded crawl. Tables are published via
:func:`spicy_regs.sources.immutable_publish.publish_table_generation` before
uploading the crawl state so a failed publish never advances cursors past
unpublished data.

Optional environment overrides (helpful for quick local runs):
* ``SEC_MAX_MINUTES`` — crawl budget in minutes (default: :data:`DEFAULT_MAX_MINUTES`)
* ``SEC_USER_AGENT`` — SEC Fair Access ``User-Agent`` string
* ``SEC_MAX_ACTIVITY_PAGES`` — cap ``rulemaking-activity`` pages fetched
* ``SEC_MAX_COMMENT_PAGES_PER_RULE`` — cap comment pages fetched per rule
* ``SEC_MAX_DOCUMENT_FETCHES`` — cap comment document downloads per run
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import ClassVar

from loguru import logger

from spicy_regs.pipelines.rollups.base import RollupPipeline, make_rollup_app
from spicy_regs.sources import immutable_publish, r2
from spicy_regs.transforms.build_sec_rulemakings import (
    DEFAULT_MAX_MINUTES,
    RULEMAKINGS_OUTPUT,
    STATE_KEY,
    SecRulemakingsBuild,
    build_sec_rulemakings,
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


class SecRulemakingsRollup(RollupPipeline):
    """SEC rulemakings and public comments (resumable Fair Access crawl)."""

    name: ClassVar[str] = "sec-rulemakings"
    inputs: ClassVar[tuple[str, ...]] = ()
    output: ClassVar[str] = RULEMAKINGS_OUTPUT

    def run(self) -> None:
        output_dir = self.output_dir or (Path.cwd() / "output")
        output_dir.mkdir(parents=True, exist_ok=True)

        result = self.build_all(output_dir)

        if self.skip_upload:
            logger.info("skip_upload=True — SEC tables left in {}", output_dir)
        else:
            ingested_at = datetime.now(timezone.utc).isoformat()
            for path in result.tables:
                immutable_publish.publish_table_generation(path, path.stem, ingested_at=ingested_at)
            # Upload crawl state only after every table has landed on R2.
            r2.upload_file(result.state_file, remote_key=STATE_KEY, ingested_at=ingested_at)

        if result.error:
            # Raised after publishing so progress made before the failure is kept.
            raise RuntimeError(f"SEC crawl incomplete: {result.error}")
        logger.info("Done!")

    def build_all(self, output_dir: Path) -> SecRulemakingsBuild:
        return build_sec_rulemakings(
            output_dir,
            max_minutes=_float_env("SEC_MAX_MINUTES", DEFAULT_MAX_MINUTES),
            max_activity_pages=_optional_int_env("SEC_MAX_ACTIVITY_PAGES"),
            max_comment_pages_per_rule=_optional_int_env("SEC_MAX_COMMENT_PAGES_PER_RULE"),
            max_document_fetches=_optional_int_env("SEC_MAX_DOCUMENT_FETCHES"),
        )

    def build(self, output_dir: Path) -> Path:
        return self.build_all(output_dir).tables[0]


app = make_rollup_app(SecRulemakingsRollup)

if __name__ == "__main__":
    app()
