"""Keep the exact printed occurrences and distinguish a separately supplied ID."""

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms.build_federal_register import _SCHEMA
from spicy_regs.transforms.build_fr_docket_links import build_fr_docket_links


@pytest.mark.parametrize("legacy", [True, False])
def test_links_keep_printed_positions_and_separate_ids(tmp_path, legacy):
    field = "regulations_dot_gov_docket_id"
    schema = pa.schema([f for f in _SCHEMA if f.name != field])
    labels = ["", "Docket No. 99D-1540", None, "Docket No. 99D-1540", "a; b"]
    doc = dict(document_number="99-14149", publication_date="1999-06-04", docket_ids_json=json.dumps(labels))
    rows = [
        doc,
        dict(doc, publication_date="1999-06-05", docket_ids_json='["X", "X"]'),
        dict(doc, publication_date="1999-06-06", docket_ids_json=None),
        dict(doc, publication_date="1999-06-07", docket_ids_json="[]"),
        dict(doc, publication_date="1999-06-08", docket_ids_json="[]"),
    ]
    table = pa.Table.from_pylist(rows, schema=schema)
    if not legacy:
        table = table.append_column(field, pa.array(["FDA-1999-D-0065", "X", "Y", "EPA_FRDOC_0001", None]))
    pq.write_table(table, tmp_path / "federal_register.parquet")
    path = build_fr_docket_links(tmp_path)
    result = pq.read_table(path).to_pylist()
    # Remote readers can skip a row group only when its docket bounds are present.
    group = pq.read_metadata(path).row_group(0)
    ids = group.column(pq.read_schema(path).get_field_index("docket_id")).statistics
    assert (ids.min, ids.max) == ("Docket No. 99D-1540", "a; b")
    assert [(r["publication_date"], r["docket_id"], r["docket_source_ordinal"], r["link_source"]) for r in result] == [
        ("1999-06-04", labels[1], 1, "printed"),
        ("1999-06-04", labels[3], 3, "printed"),
        *([] if legacy else [("1999-06-04", "FDA-1999-D-0065", None, "regulations_dot_gov_info")]),
        ("1999-06-05", "X", 0, "printed" if legacy else "both"),
        ("1999-06-05", "X", 1, "printed" if legacy else "both"),
        *([] if legacy else [("1999-06-06", "Y", None, "regulations_dot_gov_info")]),
        ("1999-06-04", "a; b", 4, "printed"),
    ]
    for row in result:
        original = next(r for r in rows if r["publication_date"] == row["publication_date"])
        assert row["docket_ids_json"] == original["docket_ids_json"]
