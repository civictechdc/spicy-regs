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


def test_build_deduped_chunks_preserves_cross_docket_attribution_and_reuses_vectors(tmp_path):
    in_path = tmp_path / "comments.parquet"
    out_path = tmp_path / "comments_chunks_embeddings.parquet"
    pl.DataFrame(
        {
            "comment_id": ["EPA-1", "EPA-2", "FDA-1"],
            "docket_id": ["EPA-2026-0001", "EPA-2026-0001", "FDA-2026-0009"],
            "agency_code": ["EPA", "EPA", "FDA"],
            "posted_date": ["2026-06-01", "2026-06-02", "2026-06-03"],
            "title": ["Comment A", "Comment B", "Comment C"],
            "comment": [
                "Identical boilerplate comment text.",
                "Identical boilerplate comment text.",
                "Identical boilerplate comment text.",
            ],
            "text_content": [None, None, None],
        }
    ).write_parquet(in_path)

    encoded: list[str] = []

    def fake_encode(texts: list[str]) -> list[list[float]]:
        encoded.extend(texts)
        return [[0.5, 0.5, 0.5, 0.5] for _ in texts]

    stats = embed.embed_parquet(in_path, out_path, "comments", fake_encode, dims=4, batch_size=8)
    # Two attributed chunks (one per docket/agency) but the encoder was called only ONCE!
    assert stats["total_chunks"] == 2
    assert stats["newly_embedded"] == 1
    assert len(encoded) == 1

    table = pq.read_table(out_path).to_pylist()
    by_agency = {row["agency_code"]: row for row in table}
    assert by_agency["EPA"]["docket_id"] == "EPA-2026-0001"
    assert by_agency["EPA"]["submission_count"] == 2
    assert by_agency["FDA"]["docket_id"] == "FDA-2026-0009"
    assert by_agency["FDA"]["submission_count"] == 1
    assert by_agency["EPA"]["chunk_id"] != by_agency["FDA"]["chunk_id"]


def test_fcc_docket_json_normalization_and_large_overlap_progress():
    chunks = embed.build_deduped_chunks(
        [
            {
                "id_submission": "12345",
                "proceeding_names_json": '["17-108", "23-100"]',
                "date_received": "2026-05-01T12:00:00Z",
                "text_data": "Support open internet broadband rules.",
            }
        ],
        "fcc_filings",
    )
    assert len(chunks) == 1
    assert chunks[0]["agency_code"] == "FCC"
    assert chunks[0]["docket_id"] == "17-108"

    # Large overlap (>= max_chars // 2) must still advance cleanly without O(N) blowup
    long_text = "word " * 400
    pieces = embed.chunk_text(long_text, max_chars=200, overlap_chars=180)
    assert len(pieces) < 40


def test_embed_parquet_raises_on_truncated_encoder_response(tmp_path):
    in_path = tmp_path / "dockets.parquet"
    out_path = tmp_path / "out.parquet"
    pl.DataFrame(
        {
            "docket_id": ["D-1", "D-2"],
            "agency_code": ["EPA", "FDA"],
            "title": ["Rule One", "Rule Two"],
            "abstract": ["Abstract one", "Abstract two"],
            "modify_date": ["2026-01-01", "2026-01-02"],
        }
    ).write_parquet(in_path)

    with pytest.raises(RuntimeError, match="returned 1 vectors for batch of 2"):
        embed.embed_parquet(in_path, out_path, "dockets", lambda _: [[1.0, 0.0, 0.0, 0.0]], dims=4, batch_size=2)


def test_embed_parquet_sorts_batches_by_descending_length_preserving_output_order(tmp_path):
    in_path = tmp_path / "dockets.parquet"
    out_path = tmp_path / "out.parquet"
    pl.DataFrame(
        {
            "docket_id": ["D-short1", "D-long1", "D-short2", "D-long2"],
            "agency_code": ["EPA", "EPA", "EPA", "EPA"],
            "title": ["S1", "L1", "S2", "L2"],
            "abstract": ["tiny", "A" * 400, "small", "B" * 350],
            "modify_date": ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"],
        }
    ).write_parquet(in_path)

    seen_batches: list[list[str]] = []

    def fake_encode(texts: list[str]) -> list[list[float]]:
        seen_batches.append(list(texts))
        return [[float(len(t)), 0.0, 0.0, 0.0] for t in texts]

    embed.embed_parquet(in_path, out_path, "dockets", fake_encode, dims=4, batch_size=2)
    assert len(seen_batches) == 2
    # Batch 0 receives both long texts; batch 1 receives both short texts.
    assert min(len(t) for t in seen_batches[0]) > max(len(t) for t in seen_batches[1])

    # Output Parquet still matches original chunk order and exact per-chunk vectors.
    rows = pq.read_table(out_path).to_pylist()
    assert [r["parent_id"] for r in rows] == ["D-short1", "D-long1", "D-short2", "D-long2"]
    for row in rows:
        assert row["embedding"][0] == pytest.approx(float(len(row["chunk_text"])))


def test_backfill_embeddings_discovery_resume_and_cleanup(tmp_path, monkeypatch):
    import importlib.util
    import sys
    from pathlib import Path

    spec = importlib.util.spec_from_file_location(
        "backfill_embeddings",
        Path(__file__).resolve().parent.parent / "scripts" / "backfill_embeddings.py",
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, mod)
    spec.loader.exec_module(mod)

    # Seed an in-memory fake R2 bucket with 1 flat corpus + 2 comment agency shards
    dockets_src = tmp_path / "seed_dockets.parquet"
    pl.DataFrame(
        {
            "docket_id": ["D-1"],
            "agency_code": ["EPA"],
            "title": ["Clean Water Rule"],
            "abstract": ["PFAS drinking water standards."],
            "modify_date": ["2026-06-01"],
        }
    ).write_parquet(dockets_src)
    epa_src = tmp_path / "seed_epa.parquet"
    # Omit agency_code column to mirror Hive-partitioned comments/agency/agency_code=*/part-0.parquet
    pl.DataFrame(
        {
            "comment_id": ["EPA-1", "EPA-2"],
            "docket_id": ["D-1", "D-1"],
            "posted_date": ["2026-06-02", "2026-06-03"],
            "title": ["From A", "From B"],
            "comment": ["Support strict limits.", "Support strict limits."],
            "text_content": [None, None],
        }
    ).write_parquet(epa_src)
    fda_src = tmp_path / "seed_fda.parquet"
    # Omit agency_code column to mirror Hive-partitioned comments/agency/agency_code=*/part-0.parquet
    pl.DataFrame(
        {
            "comment_id": ["FDA-1"],
            "docket_id": ["FDA-2026-01"],
            "posted_date": ["2026-06-04"],
            "title": ["From C"],
            "comment": ["Label allergens clearly."],
            "text_content": [None],
        }
    ).write_parquet(fda_src)

    store: dict[str, bytes] = {
        "dockets.parquet": dockets_src.read_bytes(),
        "comments/agency/agency_code=EPA/part-0.parquet": epa_src.read_bytes(),
        "comments/agency/agency_code=FDA/part-0.parquet": fda_src.read_bytes(),
        # Unsafe key should be ignored by _COMMENTS_SHARD_RE
        "comments/agency/agency_code=../evil/part-0.parquet": b"ignored",
    }

    class _FakePaginator:
        def paginate(self, *, Bucket, Prefix):
            contents = [{"Key": k, "Size": len(v)} for k, v in sorted(store.items()) if k.startswith(Prefix)]
            yield {"Contents": contents}

    class _FakeS3:
        def get_paginator(self, name):
            assert name == "list_objects_v2"
            return _FakePaginator()

        def head_object(self, *, Bucket, Key):
            return {"ContentLength": len(store[Key])}

        def download_file(self, bucket, key, filename):
            Path(filename).write_bytes(store[key])

        def upload_file(self, filename, bucket, key, ExtraArgs=None):
            store[key] = Path(filename).read_bytes()

    fake_s3 = _FakeS3()
    jobs = mod.discover_jobs(fake_s3, bucket="spicy-regs", corpora=["comments", "dockets"])
    # Flat corpora always come before comments shards, unsafe key excluded
    assert [j.label for j in jobs] == ["dockets", "comments/FDA", "comments/EPA"] or [j.label for j in jobs] == [
        "dockets",
        "comments/EPA",
        "comments/FDA",
    ]
    assert jobs[0].label == "dockets"
    assert len(jobs) == 3

    # Agency filter restricts comments cleanly and preserves Hive partition agency
    epa_only = mod.discover_jobs(fake_s3, bucket="spicy-regs", corpora=["comments"], agencies={"EPA"})
    assert [j.dest_key for j in epa_only] == ["embeddings/chunks/comments/agency_code=EPA.parquet"]
    assert epa_only[0].agency == "EPA"

    # End-to-end main() run + resumable skip on 2nd run
    monkeypatch.setattr(mod.r2, "get_r2_client", lambda: fake_s3)
    encode_calls: list[int] = []

    def fake_loader(model_name, device, dtype="auto"):
        def _enc(texts):
            encode_calls.append(len(texts))
            return [[1.0, 0.0, 0.0, 0.0] for _ in texts]

        return _enc, 4

    monkeypatch.setattr(mod, "load_local_encoder", fake_loader)
    work_dir = tmp_path / "scratch"
    rc1 = mod.main(
        ["--corpora", "dockets", "comments", "--agencies", "EPA", "--device", "cpu", "--work-dir", str(work_dir)]
    )
    assert rc1 == 0
    assert "embeddings/chunks/dockets/part-0.parquet" in store
    assert "embeddings/chunks/comments/agency_code=EPA.parquet" in store
    assert "embeddings/chunks/comments/agency_code=FDA.parquet" not in store
    assert len(encode_calls) == 2

    # Second identical run resumes cleanly and embeds zero new shards
    rc2 = mod.main(
        ["--corpora", "dockets", "comments", "--agencies", "EPA", "--device", "cpu", "--work-dir", str(work_dir)]
    )
    assert rc2 == 0
    assert len(encode_calls) == 2

    # Verify uploaded EPA shard has deduplicated 1 chunk with submission_count=2
    epa_out = tmp_path / "verify_epa.parquet"
    epa_out.write_bytes(store["embeddings/chunks/comments/agency_code=EPA.parquet"])
    rows = pq.read_table(epa_out).to_pylist()
    assert len(rows) == 1
    assert rows[0]["submission_count"] == 2
    assert rows[0]["agency_code"] == "EPA"
