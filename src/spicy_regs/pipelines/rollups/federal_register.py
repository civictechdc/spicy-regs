"""Rollup pipeline: federal_register.parquet (federalregister.gov REST ingest).

Unlike the derived rollups, this one *ingests* an external source rather than
reading base tables from R2, so ``inputs`` is empty — the fetch + incremental
merge with the prior published table happens inside ``build_federal_register``.
The base class still handles the shrink-guarded R2 upload of the single output.
"""

from datetime import date
from os import getenv
from pathlib import Path
from typing import ClassVar

from spicy_regs.pipelines.rollups.base import RollupPipeline, make_rollup_app
from spicy_regs.transforms import build_federal_register


class FederalRegisterRollup(RollupPipeline):
    """Federal Register documents ingested from federalregister.gov (no API key)."""

    name: ClassVar[str] = "federal-register"
    inputs: ClassVar[tuple[str, ...]] = ()
    output: ClassVar[str] = "federal_register.parquet"

    def build(self, output_dir: Path) -> Path:
        since, until = getenv("FR_SINCE", "").strip(), getenv("FR_UNTIL", "").strip()
        if not since and not until:
            return build_federal_register(output_dir)
        if not since or not until:
            raise ValueError("Set both FR_SINCE and FR_UNTIL to repair a historical window")
        return build_federal_register(output_dir, since=date.fromisoformat(since), until=date.fromisoformat(until))


app = make_rollup_app(FederalRegisterRollup)

if __name__ == "__main__":
    app()
