"""Rollup pipeline: Maryland Register rulemaking notices (``state_md_notices``)."""

from pathlib import Path
from typing import ClassVar

from spicy_regs.pipelines.rollups.base import make_rollup_app
from spicy_regs.pipelines.rollups.state_notices import StateNoticesRollup
from spicy_regs.transforms.build_md_register import OUTPUT, build_md_register
from spicy_regs.transforms.state_notices import NoticesBuild


class MdRegisterRollup(StateNoticesRollup):
    """Proposed, final, emergency and withdrawn regulations from the Maryland Register."""

    name: ClassVar[str] = "md-register"
    output: ClassVar[str] = OUTPUT

    def build_notices(self, output_dir: Path) -> NoticesBuild:
        return build_md_register(output_dir)


app = make_rollup_app(MdRegisterRollup)

if __name__ == "__main__":
    app()
