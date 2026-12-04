from pathlib import Path

import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms import build_rulemaking_lifecycles
from tests.conftest import DOCUMENT_SCHEMA, write_parquet_from_dicts


@pytest.mark.parametrize("missing_docket", [None, "", "   ", "\t"], ids=["null", "empty", "spaces", "tab"])
def test_lifecycles_require_a_docket(tmp_path: Path, missing_docket: str | None) -> None:
    def document(docket_id: str | None, kind: str, title: str, posted_date: str) -> dict:
        return dict(docket_id=docket_id, agency_code="EPA", document_type=kind, title=title, posted_date=posted_date)

    write_parquet_from_dicts(
        tmp_path / "documents.parquet",
        [
            document(missing_docket, "Proposed Rule", "Water quality", "2024-01-01"),
            document(missing_docket, "Proposed Rule", "Air quality", "2024-02-01"),
            document(missing_docket, "Rule", "Pesticides", "2024-03-01"),
            document("EPA-1", "Proposed Rule", "Lead proposal", "2024-01-01"),
            document("EPA-1", "Rule", "Lead rule", "2024-01-11"),
            document("EPA-2", "Proposed Rule", "Ozone proposal", "2024-02-01"),
        ],
        DOCUMENT_SCHEMA,
    )

    rows = pq.read_table(build_rulemaking_lifecycles(tmp_path)).to_pylist()
    assert sorted((row["kind"], row["title"], row["docket_id"], row["days"]) for row in rows) == [
        ("pair", "Lead proposal", "EPA-1", 10),
        ("stuck", "Ozone proposal", "EPA-2", None),
    ]
