"""Rollup pipeline: DC Register rulemaking notices (``state_dc_notices``)."""

from pathlib import Path
from typing import ClassVar

from spicy_regs.pipelines.rollups.base import make_rollup_app
from spicy_regs.pipelines.rollups.state_notices import StateNoticesRollup
from spicy_regs.transforms.build_dc_register import OUTPUT, build_dc_register
from spicy_regs.transforms.state_notices import NoticesBuild


class DcRegisterRollup(StateNoticesRollup):
    """Proposed, final and emergency rulemaking notices from the DC Register."""

    name: ClassVar[str] = "dc-register"
    output: ClassVar[str] = OUTPUT

    def build_notices(self, output_dir: Path) -> NoticesBuild:
        return build_dc_register(output_dir)


app = make_rollup_app(DcRegisterRollup)

if __name__ == "__main__":
    app()
