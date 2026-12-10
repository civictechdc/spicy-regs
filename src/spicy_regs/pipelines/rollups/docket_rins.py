"""Rollup pipeline: docket_rins.parquet (docket ↔ RIN links from Federal Register)."""

from pathlib import Path
from typing import ClassVar

from spicy_regs.pipelines.rollups.base import RollupPipeline, make_rollup_app
from spicy_regs.transforms import build_docket_rins


class DocketRinsRollup(RollupPipeline):
    """Docket↔RIN edges exploded from Federal Register, recovering the many RINs
    a docket accumulates that single-valued, 99.9%-empty ``dockets.rin`` loses.

    ``federal_register.parquet`` is produced by a separate ingestion path; this
    rollup reads it from R2 as a base input.
    """

    name: ClassVar[str] = "docket-rins"
    inputs: ClassVar[tuple[str, ...]] = ("federal_register.parquet",)
    output: ClassVar[str] = "docket_rins.parquet"

    def build(self, output_dir: Path) -> Path:
        return build_docket_rins(output_dir)


app = make_rollup_app(DocketRinsRollup)

if __name__ == "__main__":
    app()
