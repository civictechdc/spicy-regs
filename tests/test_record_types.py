"""Tests for the RecordType registry in spicy_regs.schemas.regulations."""

from json import loads
from pathlib import Path

from spicy_regs.schemas import COMMENT, DOCKET, DOCUMENT, RECORD_TYPES, RecordType

SAMPLE_DATA = Path(__file__).resolve().parents[1] / "sample-data" / "mirrulations"


def test_registry_keys_and_names_match() -> None:
    assert list(RECORD_TYPES.keys()) == ["dockets", "documents", "comments"]
    for key, rt in RECORD_TYPES.items():
        assert isinstance(rt, RecordType)
        assert rt.name == key


def test_each_record_type_satisfies_invariants() -> None:
    # __post_init__ already enforces these at construction; assert explicitly
    # so the contract is documented and regressions are caught here.
    for rt in RECORD_TYPES.values():
        assert rt.dedup_key in rt.schema
        assert "modify_date" in rt.schema


def test_docket_extract() -> None:
    raw = {
        "data": {
            "id": '"EPA-2024-0001"',
            "attributes": {
                "agencyId": "EPA",
                "title": "Clean Air Standards",
                "docketType": "Rulemaking",
                "modifyDate": "2024-06-15",
                "dkAbstract": "Proposed rule",
                "rin": "2060-AG12",
            },
        }
    }
    assert DOCKET.extract(raw) == {
        "docket_id": "EPA-2024-0001",  # surrounding quotes stripped
        "agency_code": "EPA",
        "title": "Clean Air Standards",
        "docket_type": "Rulemaking",
        "modify_date": "2024-06-15",
        "abstract": "Proposed rule",
        "rin": "2060-AG12",
    }


def test_docket_extract_missing_rin_is_none() -> None:
    # rin is the docket-level Regulation Identifier Number; it is often absent
    # (e.g. nonrulemaking dockets) and should surface as None, not KeyError.
    raw = {"data": {"id": "X-1", "attributes": {}}}
    assert DOCKET.extract(raw)["rin"] is None


def test_document_extract_takes_first_file_url() -> None:
    raw = {
        "data": {
            "id": "EPA-2024-0001-0002",
            "attributes": {
                "docketId": '"EPA-2024-0001"',
                "agencyId": "EPA",
                "title": "Proposed Rule",
                "documentType": "Proposed Rule",
                "postedDate": "2024-06-01",
                "modifyDate": "2024-06-01",
                "commentStartDate": "2024-06-01",
                "commentEndDate": "2024-07-01",
                "fileFormats": [
                    {"fileUrl": "https://example.gov/a.pdf"},
                    {"fileUrl": "https://example.gov/b.pdf"},
                ],
                "withdrawn": True,
                "reasonWithdrawn": "Superseded by revised proposal",
                "additionalRins": ["2060-AG12", "2060-AG13"],
            },
        }
    }
    out = DOCUMENT.extract(raw)
    assert out["document_id"] == "EPA-2024-0001-0002"
    assert out["docket_id"] == "EPA-2024-0001"
    assert out["file_url"] == "https://example.gov/a.pdf"
    assert out["withdrawn"] is True
    assert out["reason_withdrawn"] == "Superseded by revised proposal"
    assert loads(out["additional_rins"]) == ["2060-AG12", "2060-AG13"]


def test_document_extract_packs_attachment_list_and_fr_doc_num() -> None:
    # The document's fileFormats are its downloadable renditions; the full list
    # (url + format + size) is packed into attachments_json, and the Federal
    # Register document number is surfaced as fr_doc_num.
    raw = {
        "data": {
            "id": "ACF-2025-0038-0001",
            "attributes": {
                "docketId": "ACF-2025-0038",
                "agencyId": "ACF",
                "frDocNum": "2025-13790",
                "fileFormats": [
                    {"fileUrl": "https://downloads.gov/content.pdf", "format": "pdf", "size": 239826},
                    {"fileUrl": "https://downloads.gov/content.htm", "format": "htm", "size": 5120},
                    {"format": "pdf"},  # no fileUrl -> skipped
                ],
            },
        }
    }
    out = DOCUMENT.extract(raw)
    assert out["fr_doc_num"] == "2025-13790"
    # file_url stays the first usable rendition for backward compatibility.
    assert out["file_url"] == "https://downloads.gov/content.pdf"
    assert loads(out["attachments_json"]) == [
        {"url": "https://downloads.gov/content.pdf", "format": "pdf", "size": 239826},
        {"url": "https://downloads.gov/content.htm", "format": "htm", "size": 5120},
    ]


def test_document_extract_handles_missing_file_formats() -> None:
    raw = {"data": {"id": "X-1", "attributes": {}}}
    out = DOCUMENT.extract(raw)
    assert out["file_url"] is None
    assert out["attachments_json"] is None
    assert out["fr_doc_num"] is None


def test_document_extract_matches_real_sample_payload() -> None:
    # Guard against drift from the real regulations.gov shape: run the extract
    # against the committed sample payload, not a hand-built dict.
    raw = loads((SAMPLE_DATA / "document-ACF-2025-0038-0001.json").read_text())
    out = DOCUMENT.extract(raw)
    assert out["document_id"] == "ACF-2025-0038-0001"
    assert out["docket_id"] == "ACF-2025-0038"
    assert out["fr_doc_num"] == "2025-13790"
    assert out["file_url"] == "https://downloads.regulations.gov/ACF-2025-0038-0001/content.pdf"
    assert loads(out["attachments_json"]) == [
        {
            "url": "https://downloads.regulations.gov/ACF-2025-0038-0001/content.pdf",
            "format": "pdf",
            "size": 239826,
        }
    ]


def test_document_extract_missing_withdrawal_fields_are_none() -> None:
    # withdrawn/reason_withdrawn come from the source attributes but are absent
    # on most documents; they should surface as None, not KeyError.
    raw = {"data": {"id": "X-1", "attributes": {}}}
    out = DOCUMENT.extract(raw)
    assert out["withdrawn"] is None
    assert out["reason_withdrawn"] is None


def test_document_extract_subtype() -> None:
    # subtype is what separates lifecycle stages inside one document_type
    # (NPRM vs. comment-period extension vs. interim final rule).
    raw = {
        "data": {
            "id": "FINCEN-2023-0013-0001",
            "attributes": {"documentType": "Proposed Rule", "subtype": "Notice of Proposed Rulemaking (NPRM)"},
        }
    }
    out = DOCUMENT.extract(raw)
    assert out["document_type"] == "Proposed Rule"
    assert out["subtype"] == "Notice of Proposed Rulemaking (NPRM)"


def test_document_extract_subtype_missing_or_null_is_none() -> None:
    # Most documents carry "subtype": null; an absent key must not KeyError.
    assert DOCUMENT.extract({"data": {"id": "X-1", "attributes": {}}})["subtype"] is None
    assert DOCUMENT.extract({"data": {"id": "X-2", "attributes": {"subtype": None}}})["subtype"] is None


def test_document_extract_subtype_from_real_sample_payload() -> None:
    # The committed sample carries the key (camel-free "subtype") with a null
    # value, which is the common case upstream.
    raw = loads((SAMPLE_DATA / "document-ACF-2025-0038-0001.json").read_text())
    assert "subtype" in raw["data"]["attributes"]
    assert DOCUMENT.extract(raw)["subtype"] is None


def test_document_extract_additional_rins_empty_or_missing_is_none() -> None:
    # additionalRins is a source array exploded into a link table downstream;
    # both an absent key and an empty list should collapse to None rather than
    # an empty-JSON string, so nothing is materialized for documents with no RINs.
    assert DOCUMENT.extract({"data": {"id": "X-1", "attributes": {}}})["additional_rins"] is None
    raw_empty = {"data": {"id": "X-2", "attributes": {"additionalRins": []}}}
    assert DOCUMENT.extract(raw_empty)["additional_rins"] is None


def test_comment_extract_packs_attachments_json() -> None:
    raw = {
        "data": {
            "id": "EPA-2024-0001-0050",
            "attributes": {
                "docketId": '"EPA-2024-0001"',
                "agencyId": "EPA",
                "firstName": "Ada",
                "lastName": "Lovelace",
                "organization": "Analytical Society",
                "category": "Individual",
                "title": "Support",
                "comment": "I support this",
                "documentType": "Public Comment",
                "postedDate": "2024-06-20",
                "modifyDate": "2024-06-20",
                "receiveDate": "2024-06-20",
            },
        },
        "included": [
            {
                "type": "attachments",
                "attributes": {
                    "title": "Exhibit A",
                    "fileFormats": [
                        {"fileUrl": "https://example.gov/x.pdf", "format": "pdf", "size": 123},
                        {"format": "pdf"},  # no fileUrl -> skipped
                    ],
                },
            },
            {"type": "other", "attributes": {}},  # non-attachment -> ignored
        ],
    }
    out = COMMENT.extract(raw)
    assert out["comment_id"] == "EPA-2024-0001-0050"
    assert out["docket_id"] == "EPA-2024-0001"
    assert out["first_name"] == "Ada"
    assert out["last_name"] == "Lovelace"
    assert out["organization"] == "Analytical Society"
    assert out["category"] == "Individual"
    attachments = loads(out["attachments_json"])
    assert attachments == [
        {
            "title": "Exhibit A",
            "formats": [{"url": "https://example.gov/x.pdf", "format": "pdf", "size": 123}],
        }
    ]


def test_comment_extract_target_document() -> None:
    for target in ("D-1-001", "D-1-002"):
        attrs = {"docketId": "D-1", "commentOnDocumentId": target}
        row = COMMENT.extract({"data": {"id": "C-1", "attributes": attrs}})
        assert row["comment_on_document_id"] == target


def test_comment_extract_missing_or_null_target_document() -> None:
    for attrs in ({"docketId": "D-1"}, {"docketId": "D-1", "commentOnDocumentId": None}):
        row = COMMENT.extract({"data": {"id": "C-1", "attributes": attrs}})
        assert row["comment_on_document_id"] is None


def test_comment_extract_no_attachments_is_none() -> None:
    raw = {"data": {"id": "C-1", "attributes": {"docketId": "D-1"}}}
    assert COMMENT.extract(raw)["attachments_json"] is None


def test_comment_extract_missing_submitter_fields_are_none() -> None:
    # Submitter fields are recovered from the source attributes but are often
    # absent (e.g. anonymous submissions); they should surface as None, not KeyError.
    raw = {"data": {"id": "C-1", "attributes": {"docketId": "D-1"}}}
    out = COMMENT.extract(raw)
    assert out["first_name"] is None
    assert out["last_name"] is None
    assert out["organization"] is None
    assert out["category"] is None
