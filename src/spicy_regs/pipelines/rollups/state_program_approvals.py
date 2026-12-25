"""Rollup pipeline for state-program rules and proposals in the Federal Register.

Reads ``federal_register.parquet`` from R2. For supported states, the builder
checks titles and a bounded batch of new or due bodies. The published table
keeps the evidence from the last successful body checks between runs.
"""

from pathlib import Path
from typing import ClassVar

from spicy_regs.pipelines.rollups.base import RollupPipeline, make_rollup_app
from spicy_regs.transforms import build_state_program_approvals


class StateProgramApprovalsRollup(RollupPipeline):
    """Federal Register state-program approvals, one row per document and state."""

    name: ClassVar[str] = "state-program-approvals"
    inputs: ClassVar[tuple[str, ...]] = ("federal_register.parquet",)
    output: ClassVar[str] = "state_program_approvals.parquet"

    def build(self, output_dir: Path) -> Path:
        return build_state_program_approvals(output_dir)


app = make_rollup_app(StateProgramApprovalsRollup)

if __name__ == "__main__":
    app()
