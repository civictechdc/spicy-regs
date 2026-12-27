"""Unit tests for multi-chunk deduplicated embeddings in ``spicy_regs.vectordb.embed``."""

from __future__ import annotations

import polars as pl
import pyarrow.parquet as pq
import pytest

from spicy_regs.vectordb import embed


def test_chunk_text_respects_length_overlap_and_boundaries():
    text = ("This is a regulatory sentence about clean drinking water standards. " * 40).strip()
    chunks = embed.chunk_text(text, max_chars=250, overlap_chars=50)

    assert len(chunks) > 5
    assert all(len(c) <= 250 for c in chunks)
    # Overlap preserves context across adjacent chunks
    assert chunks[0][-25:] in chunks[1] or chunks[1].split()[0] in chunks[0]


def test_build_deduped_chunks_ignores_comment_title_and_sums_form_letters():
    rows = [
        {
            "comment_id": "EPA-1",
            "docket_id": "EPA-2026-0001",
            "agency_code": "EPA",
            "posted_date": "2026-06-01",
            "title": "Comment from Alice Smith",
            "comment": "<p>Please tighten &amp; enforce PFAS water limits.</p>",
            "text_content": None,
        },
        {
            "comment_id": "EPA-2",
            "docket_id": "EPA-2026-0001",
            "agency_code": "EPA",
            "posted_date": "2026-06-02",
            "title": "Comment from Bob Jones",  # different title, identical body!
            "comment": "Please tighten & enforce   PFAS water limits.",
            "text_content": "",
        },
        {
            "comment_id": "EPA-3",
            "docket_id": "EPA-2026-0001",
            "agency_code": "EPA",
            "posted_date": "2026-06-03",
            "title": "Comment from Empty",
            "comment": "   ",
            "text_content": None,
        },
    ]

    chunks = embed.build_deduped_chunks(rows, "comments")
    assert len(chunks) == 1
    assert chunks[0]["parent_id"] == "EPA-1"
    assert chunks[0]["submission_count"] == 2
    assert chunks[0]["chunk_text"] == "Please tighten & enforce PFAS water limits."
    assert chunks[0]["corpus"] == "comments"
    assert chunks[0]["agency_code"] == "EPA"


def test_build_deduped_chunks_splits_long_pdf_attachments_into_multiple_chunks():
    long_pdf = " ".join(f"Section {i}: detailed engineering cost estimate for rural utilities." for i in range(80))
    rows = [
        {
            "comment_id": "EPA-PDF-1",
            "docket_id": "EPA-2026-0001",
            "agency_code": "EPA",
            "posted_date": "2026-06-05",
            "title": "Utility Association",
            "comment": "See attached technical letter.",
            "text_content": long_pdf,
        }
    ]
    chunks = embed.build_deduped_chunks(rows, "comments", max_chars=800, overlap_chars=120)
    assert len(chunks) >= 5
    assert [c["chunk_index"] for c in chunks] == list(range(len(chunks)))
    assert all(len(c["snippet"]) <= embed.SNIPPET_MAX_CHARS for c in chunks)
    assert len({c["chunk_hash"] for c in chunks}) == len(chunks)


def test_embed_parquet_reuses_prior_chunks_incrementally(tmp_path):
    in1 = tmp_path / "dockets.parquet"
    out = tmp_path / "dockets_chunks_embeddings.parquet"
    pl.DataFrame(
        {
            "docket_id": ["D-1", "D-2"],
            "agency_code": ["EPA", "FDA"],
            "title": ["Clean Water Rule", "Food Labeling Rule"],
            "abstract": ["Limits on PFAS.", "Updated allergen labels."],
            "modify_date": ["2026-01-01", "2026-01-02"],
        }
    ).write_parquet(in1)

    encoded_calls: list[str] = []

    def fake_encode(texts: list[str]) -> list[list[float]]:
        encoded_calls.extend(texts)
        return [[1.0] + [0.0] * 3 for _ in texts]

    first = embed.embed_parquet(in1, out, "dockets", fake_encode, dims=4, batch_size=2)
    assert first == {"source_rows": 2, "total_chunks": 2, "reused_chunks": 0, "newly_embedded": 2}
    assert len(encoded_calls) == 2

    # Add 1 new docket and re-run with prior_path=out -> only the 1 new chunk gets encoded.
    pl.DataFrame(
        {
            "docket_id": ["D-1", "D-2", "D-3"],
            "agency_code": ["EPA", "FDA", "SEC"],
            "title": ["Clean Water Rule", "Food Labeling Rule", "Climate Disclosure"],
            "abstract": ["Limits on PFAS.", "Updated allergen labels.", "Registrant emissions."],
            "modify_date": ["2026-01-01", "2026-01-02", "2026-01-03"],
        }
    ).write_parquet(in1)

    second = embed.embed_parquet(in1, out, "dockets", fake_encode, dims=4, batch_size=2, prior_path=out)
    assert second == {"source_rows": 3, "total_chunks": 3, "reused_chunks": 2, "newly_embedded": 1}
    assert len(encoded_calls) == 3

    written = pq.read_table(out)
    assert written.num_rows == 3
    emb_type = written.schema.field("embedding").type
    assert emb_type.list_size == 4
    assert str(emb_type.value_type) == "float"


def test_verify_encoder_parity_checks_cosine_threshold():
    ok = embed.verify_encoder_parity(
        ["a", "b"],
        lambda xs: [[1.0, 0.0] for _ in xs],
        lambda xs: [[0.9999, 0.01] for _ in xs],
        min_cosine=0.999,
    )
    assert ok["passed"] is True

    bad = embed.verify_encoder_parity(
        ["a"],
        lambda xs: [[1.0, 0.0] for _ in xs],
        lambda xs: [[0.0, 1.0] for _ in xs],
        min_cosine=0.999,
    )
    assert bad["passed"] is False
    assert bad["min_cosine"] == pytest.approx(0.0)
