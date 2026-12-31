#!/usr/bin/env python3
"""Generate and validate the Spicy Regs data dictionary.

The data dictionary has two layers:

* **Schema (source of truth, in code).** Column names and types come from
  :data:`spicy_regs.schemas.regulations.RECORD_TYPES` for the three core tables
  and from :data:`DERIVED_SCHEMAS` below for the four rollup tables. This keeps
  generation deterministic and offline.
* **Descriptions (curated prose).** Human descriptions live in
  ``data_dictionary/descriptions.yaml``, keyed by table and column.

``spicy-regs-dict check`` reconciles the two so they can't silently drift, and
``spicy-regs-dict generate`` renders one Markdown page per table for the MkDocs
site under ``docs/tables/``.

Usage::

    uv run spicy-regs-dict check                 # offline: descriptions vs in-code schema
    uv run spicy-regs-dict check --source r2     # also reconcile in-code schema vs live R2 parquet
    uv run spicy-regs-dict generate              # (re)write docs/tables/*.md
"""

from __future__ import annotations

import argparse
import sys
import tempfile
from pathlib import Path

import polars as pl
from dotenv import load_dotenv

from spicy_regs.schemas.regulations import RECORD_TYPES

# Repo layout anchors (this file lives at src/spicy_regs/data_dictionary.py).
REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DESCRIPTIONS = REPO_ROOT / "data_dictionary" / "descriptions.yaml"
DEFAULT_DOCS_TABLES_DIR = REPO_ROOT / "docs" / "tables"

DEFAULT_R2_BASE_URL = "https://data.spicy-regs.dev"

# Display order for the dictionary. The first three are the core record types;
# the rest are derived rollups. This is the full public R2 surface.
TABLES: tuple[str, ...] = (
    "dockets",
    "documents",
    "comments",
    "comments_index",
    "feed_summary",
    "agency_stats",
    "agency_monthly_volume",
    "docket_daily_comment_volume",
    "rulemaking_lifecycles",
    "fr_docket_links",
    "docket_rins",
    "discovery_signals",
    "cfr_sections",
    "congress_bills",
    "unified_agenda",
    "oira_reviews",
    "oira_meetings",
    "federal_register",
    "state_program_approvals",
    "state_va_actions",
    "state_va_stages",
    "state_va_comments",
    "state_dc_notices",
    "state_md_notices",
    "sam_entities",
    "lobbying_filings",
    "fec_committees",
    "org_committee_links",
    "gao_reports",
    "crs_reports",
    "court_dockets",
    "usaspending_recipients",
    "fcc_proceedings",
    "fcc_filings",
    "sec_rulemakings",
    "sec_comments",
    "fdic_rulemakings",
    "fdic_comments",
    "pcaob_rulemakings",
    "pcaob_comments",
    "fec_rulemakings",
    "fec_rulemaking_documents",
    "crb_proceedings",
    "crb_filings",
    "frb_proposals",
    "frb_comments",
)

# Tables the MCP server (list_sources / describe_table / query_sql) exposes.
# This must equal spicy_regs.mcp_server.TABLES; a test enforces it so the docs'
# "queryable via MCP" flag can't drift from what the server actually serves.
MCP_QUERYABLE: frozenset[str] = frozenset(
    {
        "dockets",
        "documents",
        "comments",
        "comments_index",
        "feed_summary",
        "agency_stats",
        "agency_monthly_volume",
        "docket_daily_comment_volume",
        "rulemaking_lifecycles",
        "fr_docket_links",
        "docket_rins",
        "discovery_signals",
        "cfr_sections",
        "congress_bills",
        "unified_agenda",
        "oira_reviews",
        "oira_meetings",
        "federal_register",
        "state_program_approvals",
        "state_va_actions",
        "state_va_stages",
        "state_va_comments",
        "state_dc_notices",
        "state_md_notices",
        "sam_entities",
        "lobbying_filings",
        "fec_committees",
        "org_committee_links",
        "gao_reports",
        "crs_reports",
        "court_dockets",
        "usaspending_recipients",
        "fcc_proceedings",
        "fcc_filings",
        "sec_rulemakings",
        "sec_comments",
        "fdic_rulemakings",
        "fdic_comments",
        "pcaob_rulemakings",
        "pcaob_comments",
        "fec_rulemakings",
        "fec_rulemaking_documents",
        "crb_proceedings",
        "crb_filings",
        "frb_proposals",
        "frb_comments",
    }
)

# Schemas for the derived rollups. These mirror the SQL/Polars schemas in
# src/spicy_regs/transforms/{build_feed_summary,build_agency_rollups,
# build_docket_daily_comment_volume}.py and
# sources/iceberg.py (_build_comments_index). Types are DuckDB type names, matching what a
# DESCRIBE of the published parquet returns (see `check --source r2`).
DERIVED_SCHEMAS: dict[str, list[tuple[str, str]]] = {
    "comments_index": [
        ("agency_code", "VARCHAR"),
        ("docket_id", "VARCHAR"),
        ("year", "BIGINT"),
        ("month", "BIGINT"),
        ("row_count", "BIGINT"),
    ],
    "feed_summary": [
        ("docket_id", "VARCHAR"),
        ("agency_code", "VARCHAR"),
        ("title", "VARCHAR"),
        ("docket_type", "VARCHAR"),
        ("modify_date", "VARCHAR"),
        ("abstract", "VARCHAR"),
        ("comment_count", "BIGINT"),
        ("comment_end_date", "VARCHAR"),
        ("date_created", "VARCHAR"),
    ],
    "agency_stats": [
        ("agency_code", "VARCHAR"),
        ("docket_count", "BIGINT"),
        ("document_count", "BIGINT"),
        ("comment_count", "BIGINT"),
    ],
    "agency_monthly_volume": [
        ("agency_code", "VARCHAR"),
        ("year", "BIGINT"),
        ("month", "BIGINT"),
        ("document_type", "VARCHAR"),
        ("document_count", "BIGINT"),
    ],
    # Built by build_docket_daily_comment_volume from comments.parquet; one row per
    # (docket_id, day), bucketed on posted_date.
    "docket_daily_comment_volume": [
        ("docket_id", "VARCHAR"),
        ("agency_code", "VARCHAR"),
        ("day", "DATE"),
        ("comment_count", "BIGINT"),
    ],
    # Ingested from GovInfo CFR (build_cfr_sections); section metadata + citations
    # only (not full text). All columns are stored as VARCHAR.
    "cfr_sections": [
        ("granule_id", "VARCHAR"),
        ("package_id", "VARCHAR"),
        ("cfr_ref", "VARCHAR"),
        ("title", "VARCHAR"),
        ("part", "VARCHAR"),
        ("section", "VARCHAR"),
        ("heading", "VARCHAR"),
        ("structure_level", "VARCHAR"),
        ("edition_year", "VARCHAR"),
        ("last_modified", "VARCHAR"),
        ("url", "VARCHAR"),
    ],
    # Ingested from the Congress.gov v3 API (build_congress_bills); list-level
    # fields only, all stored as VARCHAR.
    "congress_bills": [
        ("bill_id", "VARCHAR"),
        ("congress", "VARCHAR"),
        ("bill_type", "VARCHAR"),
        ("bill_number", "VARCHAR"),
        ("title", "VARCHAR"),
        ("origin_chamber", "VARCHAR"),
        ("latest_action_date", "VARCHAR"),
        ("latest_action_text", "VARCHAR"),
        ("update_date", "VARCHAR"),
        ("url", "VARCHAR"),
    ],
    # Built by build_rulemaking_lifecycles from documents.parquet. Two row shapes
    # discriminated by `kind`; bounded to proposed_date >= 2010-01-01.
    "rulemaking_lifecycles": [
        ("kind", "VARCHAR"),
        ("docket_id", "VARCHAR"),
        ("agency_code", "VARCHAR"),
        ("title", "VARCHAR"),
        ("proposed_date", "DATE"),
        ("final_date", "DATE"),
        ("days", "BIGINT"),
    ],
    # Keep each printed occurrence and mark separately supplied docket IDs.
    "fr_docket_links": [
        ("docket_id", "VARCHAR"),
        ("document_number", "VARCHAR"),
        ("title", "VARCHAR"),
        ("abstract", "VARCHAR"),
        ("document_type", "VARCHAR"),
        ("subtype", "VARCHAR"),
        ("publication_date", "VARCHAR"),
        ("effective_on", "VARCHAR"),
        ("comments_close_on", "VARCHAR"),
        ("signing_date", "VARCHAR"),
        ("agency_slugs", "VARCHAR"),
        ("docket_ids_json", "VARCHAR"),
        ("regulation_id_numbers_json", "VARCHAR"),
        ("html_url", "VARCHAR"),
        ("pdf_url", "VARCHAR"),
        ("executive_order_number", "VARCHAR"),
        ("docket_source_ordinal", "BIGINT"),
        ("link_source", "VARCHAR"),
    ],
    # Built by build_docket_rins: federal_register.docket_ids_json ×
    # regulation_id_numbers_json exploded to the many-to-many (docket_id, rin)
    # edge, with the FR publication that asserts it. Recovers the RINs a docket
    # accumulates that single-valued dockets.rin loses.
    "docket_rins": [
        ("docket_id", "VARCHAR"),
        ("rin", "VARCHAR"),
        ("document_number", "VARCHAR"),
        ("publication_date", "VARCHAR"),
    ],
    # Built by build_discovery_signals from documents.parquet; CURRENT_DATE-relative,
    # so rows change on every rebuild. One row per spiking agency.
    "discovery_signals": [
        ("agency_code", "VARCHAR"),
        ("recent_30d", "BIGINT"),
        ("baseline", "DOUBLE"),
        ("ratio", "DOUBLE"),
    ],
    # Ingested from reginfo.gov (build_unified_agenda); all columns are stored as
    # VARCHAR, array fields serialized as JSON strings. Keyed by (rin, agenda_edition).
    "unified_agenda": [
        ("rin", "VARCHAR"),
        ("agency_code", "VARCHAR"),
        ("agency_name", "VARCHAR"),
        ("title", "VARCHAR"),
        ("abstract", "VARCHAR"),
        ("rin_status", "VARCHAR"),
        ("rule_stage", "VARCHAR"),
        ("priority_category", "VARCHAR"),
        ("agenda_edition", "VARCHAR"),
        ("major", "VARCHAR"),
        ("publication_id", "VARCHAR"),
        ("timetable_json", "VARCHAR"),
        ("cfr_references_json", "VARCHAR"),
        ("legal_authority_json", "VARCHAR"),
        ("first_action_date", "VARCHAR"),
        ("next_action_date", "VARCHAR"),
        ("url", "VARCHAR"),
    ],
    # Ingested from reginfo.gov's EO 12866 XML exports (build_oira_reviews), full
    # refresh each run. VARCHAR except review_days; no primary key (see the docs).
    "oira_reviews": [
        ("rin", "VARCHAR"),
        ("agency_code", "VARCHAR"),
        ("agency_name", "VARCHAR"),
        ("title", "VARCHAR"),
        ("stage", "VARCHAR"),
        ("review_status", "VARCHAR"),
        ("received_date", "VARCHAR"),
        ("concluded_date", "VARCHAR"),
        ("review_days", "BIGINT"),
        ("review_outcome", "VARCHAR"),
        ("economically_significant", "VARCHAR"),
        ("major", "VARCHAR"),
        ("legal_deadline", "VARCHAR"),
        ("review_extended", "VARCHAR"),
        ("published_date", "VARCHAR"),
        ("flags_json", "VARCHAR"),
        ("source_file", "VARCHAR"),
    ],
    # Ingested from reginfo.gov's EO 12866 meeting-log XML (build_oira_meetings),
    # full refresh each run. One row per meeting-log entry; all VARCHAR.
    "oira_meetings": [
        ("meeting_id", "VARCHAR"),
        ("rin", "VARCHAR"),
        ("agency_code", "VARCHAR"),
        ("agency_name", "VARCHAR"),
        ("title", "VARCHAR"),
        ("rule_stage", "VARCHAR"),
        ("meeting_date", "VARCHAR"),
        ("meeting_status", "VARCHAR"),
        ("requestor_organization", "VARCHAR"),
        ("requestor_name", "VARCHAR"),
        ("summary", "VARCHAR"),
        ("source_file", "VARCHAR"),
        ("url", "VARCHAR"),
    ],
    # Built by build_state_program_approvals from federal_register and supported
    # document bodies. One row per document number, publication date and state.
    "state_program_approvals": [
        ("document_number", "VARCHAR"),
        ("publication_date", "VARCHAR"),
        ("document_type", "VARCHAR"),
        ("title", "VARCHAR"),
        ("jurisdiction", "VARCHAR"),
        ("program", "VARCHAR"),
        ("cfr_title", "BIGINT"),
        ("cfr_part", "BIGINT"),
        ("docket_ids_json", "VARCHAR"),
        ("state_citations_json", "VARCHAR"),
        ("state_effective_date", "VARCHAR"),
        ("html_url", "VARCHAR"),
        ("citation_parser_version", "BIGINT"),
        ("title_sha256", "VARCHAR"),
        ("title_citations_json", "VARCHAR"),
        ("body_status", "VARCHAR"),
        ("body_evidence_json", "VARCHAR"),
        ("body_due_at", "VARCHAR"),
    ],
    # Built by build_va_townhall from the Virginia Regulatory Town Hall crawl.
    # Mirrors ACTION_SCHEMA / STAGE_SCHEMA / COMMENT_SCHEMA there.
    "state_va_actions": [
        ("jurisdiction", "VARCHAR"),
        ("action_id", "BIGINT"),
        ("title", "VARCHAR"),
        ("summary", "VARCHAR"),
        ("agency", "VARCHAR"),
        ("agency_id", "BIGINT"),
        ("board", "VARCHAR"),
        ("board_id", "BIGINT"),
        ("chapter_citation", "VARCHAR"),
        ("chapter_title", "VARCHAR"),
        ("chapter_id", "BIGINT"),
        ("chapters_affected", "VARCHAR"),
        ("withdrawn_date", "VARCHAR"),
        ("stage_ids_json", "VARCHAR"),
        ("url", "VARCHAR"),
        ("fetched_at", "VARCHAR"),
    ],
    "state_va_stages": [
        ("jurisdiction", "VARCHAR"),
        ("stage_id", "BIGINT"),
        ("action_id", "BIGINT"),
        ("stage_type", "VARCHAR"),
        ("status", "VARCHAR"),
        ("agency", "VARCHAR"),
        ("board", "VARCHAR"),
        ("chapter_citation", "VARCHAR"),
        ("comment_start_date", "VARCHAR"),
        ("comment_end_date", "VARCHAR"),
        ("comment_count", "BIGINT"),
        ("register_volume", "BIGINT"),
        ("register_issue", "BIGINT"),
        ("register_date", "VARCHAR"),
        ("effective_date", "VARCHAR"),
        ("documents_json", "VARCHAR"),
        ("url", "VARCHAR"),
        ("fetched_at", "VARCHAR"),
    ],
    "state_va_comments": [
        ("jurisdiction", "VARCHAR"),
        ("comment_id", "BIGINT"),
        ("forum_type", "VARCHAR"),
        ("forum_id", "BIGINT"),
        ("stage_id", "BIGINT"),
        ("commenter", "VARCHAR"),
        ("organization", "VARCHAR"),
        ("commenter_raw", "VARCHAR"),
        ("title", "VARCHAR"),
        ("comment", "VARCHAR"),
        ("posted_date", "VARCHAR"),
        ("posted_at", "VARCHAR"),
        ("url", "VARCHAR"),
        ("fetched_at", "VARCHAR"),
    ],
    # Built by build_dc_register from the DC Register. Mirrors SCHEMA there.
    "state_dc_notices": [
        ("jurisdiction", "VARCHAR"),
        ("notice_id", "VARCHAR"),
        ("notice_type", "VARCHAR"),
        ("agency", "VARCHAR"),
        ("title", "VARCHAR"),
        ("comment_end_date", "VARCHAR"),
        ("comment_end_date_flag", "VARCHAR"),
        ("emergency_expires_date", "VARCHAR"),
        ("register_volume", "BIGINT"),
        ("register_issue", "BIGINT"),
        ("register_date", "VARCHAR"),
        ("url", "VARCHAR"),
        ("fetched_at", "VARCHAR"),
        ("notice_category", "VARCHAR"),
        ("section_number", "VARCHAR"),
        ("dcmr_titles_json", "VARCHAR"),
        ("dcmr_chapters_json", "VARCHAR"),
        ("comment_days", "BIGINT"),
        ("comment_deadline_text", "VARCHAR"),
        ("document_url", "VARCHAR"),
        ("document_read", "BOOLEAN"),
        ("register_issue_id", "BIGINT"),
    ],
    # Built by build_md_register from the Maryland Register. Mirrors SCHEMA there.
    "state_md_notices": [
        ("jurisdiction", "VARCHAR"),
        ("notice_id", "VARCHAR"),
        ("notice_type", "VARCHAR"),
        ("agency", "VARCHAR"),
        ("title", "VARCHAR"),
        ("comment_end_date", "VARCHAR"),
        ("comment_end_date_flag", "VARCHAR"),
        ("emergency_expires_date", "VARCHAR"),
        ("register_volume", "BIGINT"),
        ("register_issue", "BIGINT"),
        ("register_date", "VARCHAR"),
        ("url", "VARCHAR"),
        ("fetched_at", "VARCHAR"),
        ("docket_number", "VARCHAR"),
        ("docket_suffix", "VARCHAR"),
        ("subtitle", "VARCHAR"),
        ("comar_chapters_json", "VARCHAR"),
        ("action", "VARCHAR"),
        ("purpose", "VARCHAR"),
        ("comment_end_date_printed", "VARCHAR"),
        ("hearing", "VARCHAR"),
        ("effective_date", "VARCHAR"),
        ("emergency_start_date", "VARCHAR"),
        ("prior_issues_json", "VARCHAR"),
    ],
    # Ingested from federalregister.gov (build_federal_register); all columns are
    # stored as VARCHAR, array fields serialized as JSON strings.
    "federal_register": [
        ("document_number", "VARCHAR"),
        ("title", "VARCHAR"),
        ("abstract", "VARCHAR"),
        ("document_type", "VARCHAR"),
        ("publication_date", "VARCHAR"),
        ("effective_on", "VARCHAR"),
        ("comments_close_on", "VARCHAR"),
        ("signing_date", "VARCHAR"),
        ("agencies_json", "VARCHAR"),
        ("agency_slugs", "VARCHAR"),
        ("docket_ids_json", "VARCHAR"),
        ("regulation_id_numbers_json", "VARCHAR"),
        ("cfr_references_json", "VARCHAR"),
        ("html_url", "VARCHAR"),
        ("pdf_url", "VARCHAR"),
        ("body_html_url", "VARCHAR"),
        ("volume", "VARCHAR"),
        ("start_page", "VARCHAR"),
        ("end_page", "VARCHAR"),
        ("subtype", "VARCHAR"),
        ("executive_order_number", "VARCHAR"),
        ("modify_date", "VARCHAR"),
        ("regulations_dot_gov_docket_id", "VARCHAR"),
    ],
    # Ingested from the SAM.gov Entity API v4 (build_sam_entities); list-level
    # fields only, all stored as VARCHAR. Keyed by uei (Unique Entity ID).
    "sam_entities": [
        ("uei", "VARCHAR"),
        ("cage_code", "VARCHAR"),
        ("legal_business_name", "VARCHAR"),
        ("dba_name", "VARCHAR"),
        ("entity_structure_desc", "VARCHAR"),
        ("entity_type_desc", "VARCHAR"),
        ("profit_structure_desc", "VARCHAR"),
        ("state", "VARCHAR"),
        ("city", "VARCHAR"),
        ("zip_code", "VARCHAR"),
        ("congressional_district", "VARCHAR"),
        ("primary_naics", "VARCHAR"),
        ("registration_status", "VARCHAR"),
        ("registration_date", "VARCHAR"),
        ("registration_expiration_date", "VARCHAR"),
        ("exclusion_status_flag", "VARCHAR"),
        ("purpose_of_registration_desc", "VARCHAR"),
        ("entity_url", "VARCHAR"),
    ],
    # Ingested from the Senate LDA REST API (build_lobbying_filings); all columns
    # are stored as VARCHAR, nested/array fields serialized as JSON strings.
    # Keyed by filing_uuid.
    "lobbying_filings": [
        ("filing_uuid", "VARCHAR"),
        ("filing_type", "VARCHAR"),
        ("filing_year", "VARCHAR"),
        ("filing_period", "VARCHAR"),
        ("dt_posted", "VARCHAR"),
        ("registrant_name", "VARCHAR"),
        ("registrant_id", "VARCHAR"),
        ("client_name", "VARCHAR"),
        ("client_id", "VARCHAR"),
        ("income", "VARCHAR"),
        ("expenses", "VARCHAR"),
        ("lobbying_activities_json", "VARCHAR"),
        ("government_entities_json", "VARCHAR"),
        ("url", "VARCHAR"),
    ],
    # Ingested from the OpenFEC /committees endpoint (build_fec_committees); a
    # committee/PAC reference dimension, all columns stored as VARCHAR with array
    # fields serialized as JSON strings. Keyed by committee_id.
    "fec_committees": [
        ("committee_id", "VARCHAR"),
        ("name", "VARCHAR"),
        ("committee_type", "VARCHAR"),
        ("committee_type_full", "VARCHAR"),
        ("designation", "VARCHAR"),
        ("designation_full", "VARCHAR"),
        ("party", "VARCHAR"),
        ("party_full", "VARCHAR"),
        ("state", "VARCHAR"),
        ("treasurer_name", "VARCHAR"),
        ("organization_type_full", "VARCHAR"),
        ("filing_frequency", "VARCHAR"),
        ("first_file_date", "VARCHAR"),
        ("last_file_date", "VARCHAR"),
        ("cycles_json", "VARCHAR"),
        ("candidate_ids_json", "VARCHAR"),
    ],
    # Derived by build_org_committee_links: commenter organization names from
    # comments.organization name-matched to fec_committees. One row per
    # (organization, committee_id); counts are BIGINT, everything else VARCHAR.
    "org_committee_links": [
        ("organization", "VARCHAR"),
        ("organization_norm", "VARCHAR"),
        ("organization_core", "VARCHAR"),
        ("name_source", "VARCHAR"),
        ("committee_id", "VARCHAR"),
        ("committee_name", "VARCHAR"),
        ("committee_type_full", "VARCHAR"),
        ("designation_full", "VARCHAR"),
        ("party_full", "VARCHAR"),
        ("organization_type_full", "VARCHAR"),
        ("committee_state", "VARCHAR"),
        ("match_method", "VARCHAR"),
        ("confidence", "VARCHAR"),
        ("committee_match_count", "BIGINT"),
        ("comment_count", "BIGINT"),
        ("docket_count", "BIGINT"),
        ("agency_codes_json", "VARCHAR"),
        ("first_comment_date", "VARCHAR"),
        ("last_comment_date", "VARCHAR"),
    ],
    # Ingested from the GAO reports RSS feed (build_gao_reports); an append-only
    # accumulator of recently published products. All columns are stored as
    # VARCHAR. Keyed by report_id.
    "gao_reports": [
        ("report_id", "VARCHAR"),
        ("title", "VARCHAR"),
        ("report_type", "VARCHAR"),
        ("published_date", "VARCHAR"),
        ("abstract", "VARCHAR"),
        ("agencies_json", "VARCHAR"),
        ("topics_json", "VARCHAR"),
        ("url", "VARCHAR"),
    ],
    # Ingested from the Congress.gov v3 API (build_crs_reports); list-level
    # fields only, all stored as VARCHAR. Keyed by report_id.
    "crs_reports": [
        ("report_id", "VARCHAR"),
        ("title", "VARCHAR"),
        ("report_type", "VARCHAR"),
        ("status", "VARCHAR"),
        ("published_date", "VARCHAR"),
        ("update_date", "VARCHAR"),
        ("version", "VARCHAR"),
        ("url", "VARCHAR"),
    ],
    # Ingested from the CourtListener v4 search API (build_courtlistener); APA /
    # agency-review litigation dockets (nature-of-suit 899). All columns stored as
    # VARCHAR, array fields serialized as JSON strings. Keyed by cl_docket_id.
    "court_dockets": [
        ("cl_docket_id", "VARCHAR"),
        ("case_name", "VARCHAR"),
        ("case_name_full", "VARCHAR"),
        ("court_id", "VARCHAR"),
        ("court", "VARCHAR"),
        ("court_citation_string", "VARCHAR"),
        ("docket_number", "VARCHAR"),
        ("date_filed", "VARCHAR"),
        ("date_terminated", "VARCHAR"),
        ("date_argued", "VARCHAR"),
        ("nature_of_suit", "VARCHAR"),
        ("cause", "VARCHAR"),
        ("jurisdiction_type", "VARCHAR"),
        ("jury_demand", "VARCHAR"),
        ("assigned_to", "VARCHAR"),
        ("referred_to", "VARCHAR"),
        ("parties_json", "VARCHAR"),
        ("attorneys_json", "VARCHAR"),
        ("firms_json", "VARCHAR"),
        ("pacer_case_id", "VARCHAR"),
        ("date_created", "VARCHAR"),
        ("absolute_url", "VARCHAR"),
    ],
    # Ingested from the USASpending.gov /api/v2/recipient/ endpoint
    # (build_usaspending_recipients); a federal-award recipient reference
    # dimension bounded to the top-N recipients by all-time award amount, all
    # columns stored as VARCHAR. Keyed by recipient_id.
    "usaspending_recipients": [
        ("recipient_id", "VARCHAR"),
        ("uei", "VARCHAR"),
        ("duns", "VARCHAR"),
        ("name", "VARCHAR"),
        ("recipient_level", "VARCHAR"),
        ("total_award_amount", "VARCHAR"),
    ],
    # Ingested from the FCC ECFS public API (build_fcc_proceedings); the FCC's
    # docket equivalent — the FCC does not participate in regulations.gov. All
    # columns stored as VARCHAR. Keyed by name (the docket number).
    "fcc_proceedings": [
        ("name", "VARCHAR"),
        ("id_proceeding", "VARCHAR"),
        ("description", "VARCHAR"),
        ("bureau_code", "VARCHAR"),
        ("bureau_name", "VARCHAR"),
        ("rulemaking_or_docket", "VARCHAR"),
        ("filing_status", "VARCHAR"),
        ("date_created", "VARCHAR"),
        ("date_closed", "VARCHAR"),
        ("comment_start_date", "VARCHAR"),
        ("comment_end_date", "VARCHAR"),
        ("reply_comment_start_date", "VARCHAR"),
        ("reply_comment_end_date", "VARCHAR"),
        ("filed_by", "VARCHAR"),
    ],
    # Ingested from the FCC ECFS public API (build_fcc_filings); the FCC's
    # comment equivalent. All columns stored as VARCHAR, array fields
    # serialized as JSON strings. Keyed by id_submission.
    "fcc_filings": [
        ("id_submission", "VARCHAR"),
        ("proceeding_names_json", "VARCHAR"),
        ("submission_type", "VARCHAR"),
        ("express_comment", "VARCHAR"),
        ("date_received", "VARCHAR"),
        ("date_submission", "VARCHAR"),
        ("date_disseminated", "VARCHAR"),
        ("filing_status", "VARCHAR"),
        ("viewing_status", "VARCHAR"),
        ("exparte_or_late_filed", "VARCHAR"),
        ("filers_json", "VARCHAR"),
        ("authors_json", "VARCHAR"),
        ("lawfirms_json", "VARCHAR"),
        ("bureaus_json", "VARCHAR"),
        ("text_data", "VARCHAR"),
        ("total_page_count", "VARCHAR"),
        ("documents_json", "VARCHAR"),
        ("filing_url", "VARCHAR"),
    ],
    # Ingested from www.sec.gov/rules-regulations/rulemaking-activity
    # (build_sec_rulemakings); the SEC does not participate in regulations.gov.
    # Mirrors RULEMAKING_SCHEMA / COMMENT_SCHEMA there.
    "sec_rulemakings": [
        ("rulemaking_id", "VARCHAR"),
        ("file_number", "VARCHAR"),
        ("title", "VARCHAR"),
        ("overview", "VARCHAR"),
        ("status", "VARCHAR"),
        ("division_office", "VARCHAR"),
        ("issue_date", "VARCHAR"),
        ("fr_publish_date", "VARCHAR"),
        ("effective_date", "VARCHAR"),
        ("last_updated", "VARCHAR"),
        ("rin", "VARCHAR"),
        ("rins_json", "VARCHAR"),
        ("release_numbers_json", "VARCHAR"),
        ("fr_document_numbers_json", "VARCHAR"),
        ("actions_json", "VARCHAR"),
        ("rule_url", "VARCHAR"),
        ("comments_url", "VARCHAR"),
        ("comment_count", "BIGINT"),
        ("form_letter_type_count", "BIGINT"),
        ("form_letter_total", "BIGINT"),
        ("fetched_at", "VARCHAR"),
    ],
    "sec_comments": [
        ("comment_id", "VARCHAR"),
        ("rulemaking_id", "VARCHAR"),
        ("file_number", "VARCHAR"),
        ("date_received", "VARCHAR"),
        ("letter_type", "VARCHAR"),
        ("release_number", "VARCHAR"),
        ("commenter_name", "VARCHAR"),
        ("form_letter_type", "VARCHAR"),
        ("submission_count", "BIGINT"),
        ("document_url", "VARCHAR"),
        ("document_format", "VARCHAR"),
        ("text_content", "VARCHAR"),
        ("text_extraction_status", "VARCHAR"),
        ("fetched_at", "VARCHAR"),
    ],
    # Ingested from www.fdic.gov/federal-register-publications (2009–present)
    # (build_fdic_rulemakings); the FDIC does not participate in regulations.gov.
    # Mirrors RULEMAKING_SCHEMA / COMMENT_SCHEMA there.
    "fdic_rulemakings": [
        ("publication_id", "VARCHAR"),
        ("fdic_node_id", "VARCHAR"),
        ("source_year", "BIGINT"),
        ("publication_date", "VARCHAR"),
        ("title", "VARCHAR"),
        ("summary", "VARCHAR"),
        ("document_type", "VARCHAR"),
        ("cfr_parts_json", "VARCHAR"),
        ("rin", "VARCHAR"),
        ("rins_json", "VARCHAR"),
        ("omb_numbers_json", "VARCHAR"),
        ("fr_citation", "VARCHAR"),
        ("fr_document_number", "VARCHAR"),
        ("fr_pdf_url", "VARCHAR"),
        ("comment_end_date", "VARCHAR"),
        ("extended_comment_end_date", "VARCHAR"),
        ("effective_date", "VARCHAR"),
        ("comment_page_id", "VARCHAR"),
        ("comments_url", "VARCHAR"),
        ("comments_last_updated", "VARCHAR"),
        ("comment_count", "BIGINT"),
        ("meeting_memo_count", "BIGINT"),
        ("form_letter_type_count", "BIGINT"),
        ("form_letter_total", "BIGINT"),
        ("fetched_at", "VARCHAR"),
    ],
    "fdic_comments": [
        ("comment_id", "VARCHAR"),
        ("comment_page_id", "VARCHAR"),
        ("publication_id", "VARCHAR"),
        ("rin", "VARCHAR"),
        ("comments_url", "VARCHAR"),
        ("comment_number", "BIGINT"),
        ("comment_type", "VARCHAR"),
        ("commenter_name", "VARCHAR"),
        ("submission_count", "BIGINT"),
        ("document_url", "VARCHAR"),
        ("document_format", "VARCHAR"),
        ("text_content", "VARCHAR"),
        ("text_extraction_status", "VARCHAR"),
        ("fetched_at", "VARCHAR"),
    ],
    # Ingested from pcaobus.org/about/rules-rulemaking/rulemaking-dockets
    # (2003–present) (build_pcaob_rulemakings); PCAOB does not participate in
    # regulations.gov. Mirrors RULEMAKING_SCHEMA / COMMENT_SCHEMA there.
    "pcaob_rulemakings": [
        ("docket_id", "VARCHAR"),
        ("docket_number", "VARCHAR"),
        ("title", "VARCHAR"),
        ("status", "VARCHAR"),
        ("release_numbers_json", "VARCHAR"),
        ("sec_file_numbers_json", "VARCHAR"),
        ("sec_release_numbers_json", "VARCHAR"),
        ("sec_approval_date", "VARCHAR"),
        ("first_release_date", "VARCHAR"),
        ("latest_release_date", "VARCHAR"),
        ("releases_json", "VARCHAR"),
        ("docket_url", "VARCHAR"),
        ("comments_url", "VARCHAR"),
        ("comments_urls_json", "VARCHAR"),
        ("comment_count", "BIGINT"),
        ("fetched_at", "VARCHAR"),
    ],
    "pcaob_comments": [
        ("comment_id", "VARCHAR"),
        ("docket_id", "VARCHAR"),
        ("docket_number", "VARCHAR"),
        ("comment_number", "BIGINT"),
        ("comment_round", "VARCHAR"),
        ("author", "VARCHAR"),
        ("organization", "VARCHAR"),
        ("comment_date", "VARCHAR"),
        ("comments_url", "VARCHAR"),
        ("document_url", "VARCHAR"),
        ("document_format", "VARCHAR"),
        ("text_content", "VARCHAR"),
        ("text_extraction_status", "VARCHAR"),
        ("fetched_at", "VARCHAR"),
    ],
    # Ingested from OpenFEC /v1/rulemaking/search/ (build_fec_rulemakings);
    # the FEC does not participate in regulations.gov. Mirrors
    # RULEMAKING_SCHEMA / DOCUMENT_SCHEMA there.
    "fec_rulemakings": [
        ("rm_id", "BIGINT"),
        ("rm_no", "VARCHAR"),
        ("rm_number", "VARCHAR"),
        ("rm_year", "BIGINT"),
        ("rm_name", "VARCHAR"),
        ("description", "VARCHAR"),
        ("is_open_for_comment", "BOOLEAN"),
        ("comment_close_date", "VARCHAR"),
        ("calculated_comment_close_date", "VARCHAR"),
        ("admin_close_date", "VARCHAR"),
        ("fr_publication_dates_json", "VARCHAR"),
        ("hearing_dates_json", "VARCHAR"),
        ("vote_dates_json", "VARCHAR"),
        ("petitioner_names_json", "VARCHAR"),
        ("commenter_names_json", "VARCHAR"),
        ("counsel_names_json", "VARCHAR"),
        ("cfr_parts_json", "VARCHAR"),
        ("fr_citations_json", "VARCHAR"),
        ("rin", "VARCHAR"),
        ("last_updated", "VARCHAR"),
        ("rulemaking_url", "VARCHAR"),
        ("document_count", "BIGINT"),
        ("comment_count", "BIGINT"),
        ("fetched_at", "VARCHAR"),
    ],
    "fec_rulemaking_documents": [
        ("doc_id", "BIGINT"),
        ("rm_id", "BIGINT"),
        ("rm_no", "VARCHAR"),
        ("rm_year", "BIGINT"),
        ("doc_date", "VARCHAR"),
        ("doc_category_label", "VARCHAR"),
        ("doc_type_label", "VARCHAR"),
        ("level_1_label", "VARCHAR"),
        ("level_2_label", "VARCHAR"),
        ("is_public_comment", "BOOLEAN"),
        ("is_key_document", "BOOLEAN"),
        ("is_comment_eligible", "BOOLEAN"),
        ("filename", "VARCHAR"),
        ("doc_description", "VARCHAR"),
        ("entities_json", "VARCHAR"),
        ("document_url", "VARCHAR"),
        ("document_format", "VARCHAR"),
        ("text_content", "VARCHAR"),
        ("text_extraction_status", "VARCHAR"),
        ("fetched_at", "VARCHAR"),
    ],
    # Ingested from https://app.crb.gov (eCRB, active and archived dockets)
    # (build_crb_proceedings); the Copyright Royalty Board does not participate
    # in regulations.gov. Mirrors PROCEEDING_SCHEMA / FILING_SCHEMA there.
    "crb_proceedings": [
        ("docket_number", "VARCHAR"),
        ("docket_id", "VARCHAR"),
        ("caption", "VARCHAR"),
        ("short_name", "VARCHAR"),
        ("proceeding_type", "VARCHAR"),
        ("status", "VARCHAR"),
        ("phase", "VARCHAR"),
        ("consolidated_into", "VARCHAR"),
        ("consolidated_dockets_json", "VARCHAR"),
        ("case_url", "VARCHAR"),
        ("first_filing_date", "VARCHAR"),
        ("latest_filing_date", "VARCHAR"),
        ("filing_count", "BIGINT"),
        ("comment_count", "BIGINT"),
        ("fetched_at", "VARCHAR"),
    ],
    "crb_filings": [
        ("doc_id", "VARCHAR"),
        ("docket_number", "VARCHAR"),
        ("title", "VARCHAR"),
        ("filing_type", "VARCHAR"),
        ("party", "VARCHAR"),
        ("filing_date", "VARCHAR"),
        ("filing_timestamp", "VARCHAR"),
        ("document_url", "VARCHAR"),
        ("document_format", "VARCHAR"),
        ("text_content", "VARCHAR"),
        ("text_extraction_status", "VARCHAR"),
        ("fetched_at", "VARCHAR"),
    ],
    # Ingested from https://www.federalreserve.gov/apps/proposals
    # (build_frb_proposals). Mirrors PROPOSAL_SCHEMA / COMMENT_SCHEMA there.
    "frb_proposals": [
        ("proposal_id", "VARCHAR"),
        ("docket_number", "VARCHAR"),
        ("title", "VARCHAR"),
        ("proposal_type", "VARCHAR"),
        ("abstract", "VARCHAR"),
        ("closing_date", "VARCHAR"),
        ("comments_due_text", "VARCHAR"),
        ("fr_document_numbers_json", "VARCHAR"),
        ("links_json", "VARCHAR"),
        ("proposal_url", "VARCHAR"),
        ("comments_url", "VARCHAR"),
        ("listed_comment_count", "BIGINT"),
        ("comment_count", "BIGINT"),
        ("first_comment_date", "VARCHAR"),
        ("latest_comment_date", "VARCHAR"),
        ("fetched_at", "VARCHAR"),
    ],
    "frb_comments": [
        ("comment_id", "VARCHAR"),
        ("proposal_id", "VARCHAR"),
        ("comment_number", "BIGINT"),
        ("commenter", "VARCHAR"),
        ("organization", "VARCHAR"),
        ("organization_type", "VARCHAR"),
        ("comment_date", "VARCHAR"),
        ("posted_date", "VARCHAR"),
        ("document_url", "VARCHAR"),
        ("source_filename", "VARCHAR"),
        ("document_format", "VARCHAR"),
        ("text_content", "VARCHAR"),
        ("text_extraction_status", "VARCHAR"),
        ("fetched_at", "VARCHAR"),
    ],
}

# Polars dtype -> DuckDB type label, so core-table types line up with what a
# DESCRIBE of the published parquet shows.
_POLARS_TYPE_LABELS: list[tuple[object, str]] = [
    (pl.Utf8, "VARCHAR"),
    (pl.Int64, "BIGINT"),
    (pl.Int32, "INTEGER"),
    (pl.Float64, "DOUBLE"),
    (pl.Boolean, "BOOLEAN"),
]


def _polars_type_label(dtype: object) -> str:
    for candidate, label in _POLARS_TYPE_LABELS:
        if dtype == candidate:
            return label
    return str(dtype)


def expected_schemas() -> dict[str, list[tuple[str, str]]]:
    """Return ``{table: [(column, type_label), ...]}`` for all tables (offline)."""
    schemas: dict[str, list[tuple[str, str]]] = {}
    for name in TABLES:
        if name in RECORD_TYPES:
            rt = RECORD_TYPES[name]
            schemas[name] = [(col, _polars_type_label(dt)) for col, dt in rt.schema.items()]
        elif name in DERIVED_SCHEMAS:
            schemas[name] = list(DERIVED_SCHEMAS[name])
        else:  # pragma: no cover - guards against TABLES/registry drift
            raise KeyError(f"No schema known for table {name!r}")
    return schemas


# --------------------------------------------------------------------------- #
# Live schema discovery (DuckDB DESCRIBE over R2 or a local parquet directory).
# --------------------------------------------------------------------------- #
def discover_schemas(source: str, base: str | None = None) -> dict[str, list[tuple[str, str]]]:
    """Discover schemas from published parquet via DuckDB ``DESCRIBE``.

    ``source`` is ``"r2"`` (remote https bucket; needs the httpfs extension) or
    ``"local"`` (a directory of ``<table>.parquet`` files). Mirrors the
    connection recipe in :mod:`spicy_regs.mcp_server`.
    """
    import duckdb

    con = duckdb.connect()
    con.execute(f"SET home_directory='{tempfile.gettempdir()}'")
    if source == "r2":
        base_url = (base or DEFAULT_R2_BASE_URL).rstrip("/")
        con.execute("INSTALL httpfs")
        con.execute("LOAD httpfs")

        def url_for(name: str) -> str:
            return f"{base_url}/{name}.parquet"

    elif source == "local":
        base_dir = Path(base or "./spicy-regs-data")

        def url_for(name: str) -> str:
            return str(base_dir / f"{name}.parquet")

    else:
        raise ValueError(f"Unknown source {source!r}; expected 'r2' or 'local'")

    schemas: dict[str, list[tuple[str, str]]] = {}
    for name in TABLES:
        target = url_for(name).replace("'", "''")
        rows = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{target}')").fetchall()
        schemas[name] = [(row[0], row[1]) for row in rows]
    con.close()
    return schemas


# --------------------------------------------------------------------------- #
# Descriptions file.
# --------------------------------------------------------------------------- #
def load_descriptions(path: Path = DEFAULT_DESCRIPTIONS) -> dict:
    import yaml

    with path.open(encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    return data.get("tables", {})


# --------------------------------------------------------------------------- #
# Reconciliation.
# --------------------------------------------------------------------------- #
def _reconcile_columns(
    table: str,
    left_label: str,
    left_cols: list[str],
    right_label: str,
    right_cols: list[str],
) -> list[str]:
    """Return human-readable drift errors comparing two column-name lists."""
    errors: list[str] = []
    left, right = set(left_cols), set(right_cols)
    for col in sorted(left - right):
        errors.append(f"[{table}] column {col!r} in {left_label} but missing from {right_label}")
    for col in sorted(right - left):
        errors.append(f"[{table}] column {col!r} in {right_label} but missing from {left_label}")
    return errors


def check_descriptions(
    schemas: dict[str, list[tuple[str, str]]],
    descriptions: dict,
) -> list[str]:
    """Reconcile a schema map against the curated descriptions. Returns errors."""
    errors: list[str] = []
    schema_tables = set(schemas)
    desc_tables = set(descriptions)
    for table in sorted(schema_tables - desc_tables):
        errors.append(f"[{table}] table has a schema but no entry in descriptions.yaml")
    for table in sorted(desc_tables - schema_tables):
        errors.append(f"[{table}] described in descriptions.yaml but is not a known table")

    for table in sorted(schema_tables & desc_tables):
        schema_cols = [c for c, _ in schemas[table]]
        entry = descriptions[table] or {}
        if not (entry.get("summary") or "").strip():
            errors.append(f"[{table}] missing a 'summary' in descriptions.yaml")
        desc_cols = list((entry.get("columns") or {}).keys())
        errors.extend(_reconcile_columns(table, "schema", schema_cols, "descriptions.yaml", desc_cols))
        for col in schema_cols:
            text = (entry.get("columns") or {}).get(col)
            if col in desc_cols and not (text or "").strip():
                errors.append(f"[{table}.{col}] has an empty description")
    return errors


def check_schema_drift(
    expected: dict[str, list[tuple[str, str]]],
    live: dict[str, list[tuple[str, str]]],
) -> list[str]:
    """Reconcile the in-code expected schema against a live (parquet) schema."""
    errors: list[str] = []
    for table in TABLES:
        exp_cols = [c for c, _ in expected.get(table, [])]
        live_cols = [c for c, _ in live.get(table, [])]
        errors.extend(_reconcile_columns(table, "in-code schema", exp_cols, "live parquet", live_cols))
    return errors


# --------------------------------------------------------------------------- #
# Markdown generation.
# --------------------------------------------------------------------------- #
_GENERATED_BANNER = (
    "<!-- Generated by `spicy-regs-dict generate`. Do not edit by hand. "
    "Edit data_dictionary/descriptions.yaml or the schema, then regenerate. -->"
)


def _render_table_page(
    table: str,
    columns: list[tuple[str, str]],
    entry: dict,
) -> str:
    summary = (entry.get("summary") or "").strip()
    col_desc = entry.get("columns") or {}
    pk = None
    rt = RECORD_TYPES.get(table)
    if rt is not None:
        pk = rt.dedup_key

    lines = [_GENERATED_BANNER, "", f"# `{table}`", ""]
    if summary:
        lines += [summary, ""]
    queryable = "Yes" if table in MCP_QUERYABLE else "No (published to R2 only)"
    lines += [
        f"- **Parquet file:** `{table}.parquet`",
        f"- **Queryable via MCP `query_sql`:** {queryable}",
    ]
    if pk:
        lines.append(f"- **Primary / dedup key:** `{pk}`")
    lines += ["", "| Column | Type | Description |", "| --- | --- | --- |"]
    for col, col_type in columns:
        desc = (col_desc.get(col) or "").replace("|", "\\|").strip()
        marker = " 🔑" if col == pk else ""
        lines.append(f"| `{col}`{marker} | `{col_type}` | {desc} |")
    lines.append("")
    return "\n".join(lines)


def generate(
    descriptions: dict,
    schemas: dict[str, list[tuple[str, str]]],
    out_dir: Path = DEFAULT_DOCS_TABLES_DIR,
) -> list[Path]:
    """Render one Markdown page per table. Returns the written paths."""
    out_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for table in TABLES:
        entry = descriptions.get(table, {}) or {}
        page = _render_table_page(table, schemas[table], entry)
        path = out_dir / f"{table}.md"
        path.write_text(page, encoding="utf-8")
        written.append(path)
    return written


# --------------------------------------------------------------------------- #
# CLI.
# --------------------------------------------------------------------------- #
def _schemas_for_source(source: str, base: str | None) -> dict[str, list[tuple[str, str]]]:
    if source == "schema":
        return expected_schemas()
    return discover_schemas(source, base)


def cmd_check(args: argparse.Namespace) -> int:
    descriptions = load_descriptions(Path(args.descriptions))
    errors: list[str] = []

    if args.source == "schema":
        errors += check_descriptions(expected_schemas(), descriptions)
    else:
        live = discover_schemas(args.source, args.base)
        # Descriptions must cover the live schema, and the in-code registry the
        # docs are generated from must match the live schema too.
        errors += check_descriptions(live, descriptions)
        errors += check_schema_drift(expected_schemas(), live)

    if errors:
        print(f"✗ Data dictionary check failed ({len(errors)} issue(s)):", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        print(
            "\nUpdate data_dictionary/descriptions.yaml (and DERIVED_SCHEMAS / RECORD_TYPES "
            "if the schema changed) so they line up.",
            file=sys.stderr,
        )
        return 1
    print(f"✓ Data dictionary check passed ({len(descriptions)} tables, source={args.source}).")
    return 0


def cmd_generate(args: argparse.Namespace) -> int:
    descriptions = load_descriptions(Path(args.descriptions))
    schemas = _schemas_for_source(args.source, args.base)
    # Fail rather than emit a dictionary that disagrees with itself.
    errors = check_descriptions(schemas, descriptions)
    if errors:
        print("✗ Refusing to generate: descriptions are out of sync with the schema.", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1
    out_dir = Path(args.out_dir) if args.out_dir else DEFAULT_DOCS_TABLES_DIR
    written = generate(descriptions, schemas, out_dir)
    print(f"✓ Wrote {len(written)} table page(s) to {out_dir} (source={args.source}).")
    for path in written:
        print(f"  - {path.relative_to(REPO_ROOT) if path.is_relative_to(REPO_ROOT) else path}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="spicy-regs-dict",
        description="Generate and validate the Spicy Regs data dictionary.",
    )
    parser.add_argument(
        "--descriptions",
        default=str(DEFAULT_DESCRIPTIONS),
        help=f"Path to descriptions.yaml (default: {DEFAULT_DESCRIPTIONS})",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_check = sub.add_parser("check", help="Reconcile descriptions and schema; exit non-zero on drift")
    p_check.add_argument(
        "--source",
        choices=["schema", "r2", "local"],
        default="schema",
        help="schema = in-code (offline, default); r2/local = live parquet via DuckDB DESCRIBE",
    )
    p_check.add_argument(
        "--base",
        default=None,
        help="R2 base URL (source=r2) or local parquet dir (source=local)",
    )
    p_check.set_defaults(func=cmd_check)

    p_gen = sub.add_parser("generate", help="Render docs/tables/*.md from the schema + descriptions")
    p_gen.add_argument(
        "--source",
        choices=["schema", "r2", "local"],
        default="schema",
        help="Where to read column names/types from (default: in-code schema, offline)",
    )
    p_gen.add_argument("--base", default=None, help="R2 base URL or local parquet dir")
    p_gen.add_argument("--out-dir", default=None, help=f"Output dir (default: {DEFAULT_DOCS_TABLES_DIR})")
    p_gen.set_defaults(func=cmd_generate)
    return parser


def main(argv: list[str] | None = None) -> None:
    load_dotenv()
    parser = build_parser()
    args = parser.parse_args(argv)
    sys.exit(args.func(args))


if __name__ == "__main__":
    main()
