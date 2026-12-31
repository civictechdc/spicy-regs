"""Shared base for the ``state_<xx>_notices`` rollups: publish what was read, then fail if it fell short.

Each state subclasses this with its own ``build_notices`` and gets its own
workflow, schedule and file.
"""

from __future__ import annotations

from abc import abstractmethod
from datetime import datetime, timezone
from pathlib import Path

from loguru import logger

from spicy_regs.pipelines.rollups.base import RollupPipeline
from spicy_regs.sources import immutable_publish
from spicy_regs.transforms.state_notices import NoticesBuild


class StateNoticesRollup(RollupPipeline):
    """One state's register notices."""

    @abstractmethod
    def build_notices(self, output_dir: Path) -> NoticesBuild:
        """Read the state's register and write :attr:`output` into ``output_dir``."""
        ...

    def build(self, output_dir: Path) -> Path:
        return self.build_notices(output_dir).table

    def run(self) -> None:
        output_dir = self.output_dir or (Path.cwd() / "output")
        output_dir.mkdir(parents=True, exist_ok=True)

        result = self.build_notices(output_dir)
        if self.skip_upload:
            logger.info("skip_upload=True — {} left in {}", self.output, output_dir)
        else:
            immutable_publish.publish_table_generation(
                result.table, result.table.stem, ingested_at=datetime.now(timezone.utc).isoformat()
            )
        if result.error:
            # Raised after publishing so the notices read before the failure are kept.
            raise RuntimeError(f"{self.output} is incomplete: {result.error}")
        logger.info("Done!")
