"""Rollup pipeline: Federal Reserve Board proposals and public comments.

Mirrors :mod:`spicy_regs.pipelines.rollups.pcaob_rulemakings`: ingests an
external source (``inputs`` is empty) from
``https://www.federalreserve.gov/apps/proposals`` and publishes
``frb_proposals.parquet`` and ``frb_comments.parquet`` as immutable table
generations before uploading the crawl state (``crawl_state/frb_proposals.json``).

Optional environment overrides (helpful for bounded local runs):

* ``FRB_MAX_MINUTES`` — crawl budget in minutes (default: :data:`DEFAULT_MAX_MINUTES`)
* ``FRB_MAX_PROPOSAL_PAGES`` — cap proposal IDs tried per run
* ``FRB_MAX_COMMENT_FETCHES`` — cap comment downloads per run
* ``FRB_REQUEST_DELAY_S`` / ``FRB_USER_AGENT`` — read by the HTTP client
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import ClassVar

from loguru import logger

from spicy_regs.pipelines.rollups.base import RollupPipeline, make_rollup_app
from spicy_regs.sources import immutable_publish, r2
from spicy_regs.transforms.build_frb_proposals import (
    DEFAULT_MAX_MINUTES,
    PROPOSALS_OUTPUT,
    STATE_KEY,
    FrbProposalsBuild,
    build_frb_proposals,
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


class FrbProposalsRollup(RollupPipeline):
    """Federal Reserve Board proposals and the public comments on them."""

    name: ClassVar[str] = "frb-proposals"
    inputs: ClassVar[tuple[str, ...]] = ()
    output: ClassVar[str] = PROPOSALS_OUTPUT

    def run(self) -> None:
        output_dir = self.output_dir or (Path.cwd() / "output")
        output_dir.mkdir(parents=True, exist_ok=True)

        result = self.build_all(output_dir)

        if self.skip_upload:
            logger.info("skip_upload=True — Federal Reserve tables left in {}", output_dir)
        else:
            ingested_at = datetime.now(timezone.utc).isoformat()
            for path in result.tables:
                immutable_publish.publish_table_generation(path, path.stem, ingested_at=ingested_at)
            # Upload crawl state only after every table has landed on R2.
            r2.upload_file(result.state_file, remote_key=STATE_KEY, ingested_at=ingested_at)

        if result.error:
            # Raised after publishing so progress made before the failure is kept.
            raise RuntimeError(f"Federal Reserve crawl incomplete: {result.error}")
        logger.info("Done!")

    def build_all(self, output_dir: Path) -> FrbProposalsBuild:
        return build_frb_proposals(
            output_dir,
            max_minutes=_float_env("FRB_MAX_MINUTES", DEFAULT_MAX_MINUTES),
            max_proposal_pages=_optional_int_env("FRB_MAX_PROPOSAL_PAGES"),
            max_comment_fetches=_optional_int_env("FRB_MAX_COMMENT_FETCHES"),
        )

    def build(self, output_dir: Path) -> Path:
        return self.build_all(output_dir).tables[0]


app = make_rollup_app(FrbProposalsRollup)
main = app

if __name__ == "__main__":
    app()
