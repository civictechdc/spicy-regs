"""Rollup pipeline: Copyright Royalty Board (eCRB) proceedings and filings.

Mirrors :mod:`spicy_regs.pipelines.rollups.fdic_rulemakings`: ingests an
external source (``inputs`` is empty) from ``https://app.crb.gov`` and
publishes ``crb_proceedings.parquet`` and ``crb_filings.parquet`` via
immutable table generations before uploading the persisted crawl state
(``crawl_state/crb_proceedings.json``).

Optional environment overrides (helpful for bounded local runs):
* ``CRB_MAX_MINUTES`` — crawl budget in minutes (default: :data:`DEFAULT_MAX_MINUTES`)
* ``CRB_REQUEST_DELAY_S`` — delay between requests in seconds (default: 0.5)
* ``CRB_USER_AGENT`` — HTTP User-Agent string
* ``CRB_MAX_CASE_PAGES`` — cap case detail pages fetched per run
* ``CRB_MAX_DOCUMENT_FETCHES`` — cap filing PDF/HTML downloads per run
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import ClassVar

from loguru import logger

from spicy_regs.pipelines.rollups.base import RollupPipeline, make_rollup_app
from spicy_regs.sources import immutable_publish, r2
from spicy_regs.sources.crb_proceedings import DEFAULT_REQUEST_DELAY_S, DEFAULT_USER_AGENT
from spicy_regs.transforms.build_crb_proceedings import (
    DEFAULT_MAX_MINUTES,
    PROCEEDINGS_OUTPUT,
    STATE_KEY,
    CrbProceedingsBuild,
    build_crb_proceedings,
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


class CrbProceedingsRollup(RollupPipeline):
    """Copyright Royalty Board (eCRB) proceedings and public filings."""

    name: ClassVar[str] = "crb-proceedings"
    inputs: ClassVar[tuple[str, ...]] = ()
    output: ClassVar[str] = PROCEEDINGS_OUTPUT

    def run(self) -> None:
        output_dir = self.output_dir or (Path.cwd() / "output")
        output_dir.mkdir(parents=True, exist_ok=True)

        result = self.build_all(output_dir)

        if self.skip_upload:
            logger.info("skip_upload=True — CRB tables left in {}", output_dir)
        else:
            ingested_at = datetime.now(timezone.utc).isoformat()
            for path in result.tables:
                immutable_publish.publish_table_generation(path, path.stem, ingested_at=ingested_at)
            # Upload crawl state only after every table has landed on R2.
            r2.upload_file(result.state_file, remote_key=STATE_KEY, ingested_at=ingested_at)

        if result.error:
            # Raised after publishing so progress made before the failure is kept.
            raise RuntimeError(f"CRB crawl incomplete: {result.error}")
        logger.info("Done!")

    def build_all(self, output_dir: Path) -> CrbProceedingsBuild:
        user_agent = os.environ.get("CRB_USER_AGENT", "").strip() or DEFAULT_USER_AGENT
        return build_crb_proceedings(
            output_dir,
            max_minutes=_float_env("CRB_MAX_MINUTES", DEFAULT_MAX_MINUTES),
            request_delay_s=_float_env("CRB_REQUEST_DELAY_S", DEFAULT_REQUEST_DELAY_S),
            user_agent=user_agent,
            max_case_pages=_optional_int_env("CRB_MAX_CASE_PAGES"),
            max_document_fetches=_optional_int_env("CRB_MAX_DOCUMENT_FETCHES"),
        )

    def build(self, output_dir: Path) -> Path:
        return self.build_all(output_dir).tables[0]


app = make_rollup_app(CrbProceedingsRollup)
main = app

if __name__ == "__main__":
    app()
