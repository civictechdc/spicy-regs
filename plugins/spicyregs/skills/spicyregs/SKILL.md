---
name: spicyregs
description: Query regulatory data with Spicy Regs using DuckDB against the public Cloudflare R2 parquet bucket. Use when the user asks about dockets, comments, documents, agency activity, filing timelines, or cross-docket analysis and the answer should come from the remote Spicy Regs dataset.
---

# Spicy Regs

Use this skill to answer natural-language questions about regulatory data in this repo.

Prefer direct DuckDB queries against the public Cloudflare R2 bucket:

- Start with the public R2 parquet files used by the notebooks.
- Treat R2 as the required source unless the user explicitly asks for local parquet or sample JSON.
- Do not silently fall back to local parquet or sample JSON when R2 is unavailable.
- Do not browse the web for the answer when the question should be answered from the dataset.

## Provider Portability

Keep this workflow provider-neutral.

- Rely only on local files, shell commands, `uv`, Python, and DuckDB.
- Do not assume OpenAI-only connectors, tool names, or response formats.
- The `agents/openai.yaml` file is only UI metadata for Codex-compatible surfaces. Non-OpenAI runtimes can ignore it and reuse the workflow in this skill plus `references/provider-agnostic-prompt.md`.

## Sources

- Structured querying helper:
  - `uv run --script plugins/spicyregs/skills/spicyregs/scripts/query_spicy_regs.py --source r2 --list-sources`
  - `uv run --script plugins/spicyregs/skills/spicyregs/scripts/query_spicy_regs.py --source r2 --describe dockets`
  - `uv run --script plugins/spicyregs/skills/spicyregs/scripts/query_spicy_regs.py --source r2 --sql "<SQL>"`
  - `uv run --script plugins/spicyregs/skills/spicyregs/scripts/find_duplicate_regulations.py --source r2 --limit 20`
- Remote MCP equivalent (when running without a local Python toolchain, e.g. claude.ai):
  - `list_sources`, `describe_table`, `query_sql` tools exposed by the Spicy Regs MCP server in `mcp-server/`.
  - `get_rule_text` when the user asks what a rule actually says or changes: call it with no section for the outline, then fetch the sections that matter and cite their numbers.
  - `prepare_comment` when the user wants to comment on a rule: it returns the open document's regulations.gov comment link and checks a draft's length. It never submits; the user posts the comment themselves, in their own words.
  - Prefer the MCP tools when the skill is loaded in a chat surface that has the connector attached; prefer the `uv` scripts when running locally where they're faster and cover the duplicate-finder workflow.
- Optional alternate sources, only when explicitly requested:
  - `uv run --script plugins/spicyregs/skills/spicyregs/scripts/query_spicy_regs.py --source local --list-sources`
- Reference notes:
  - `references/data-layout.md`
  - `references/provider-agnostic-prompt.md`
  - `notebooks/README.md`

## Workflow

1. Resolve the data scope.
   - Default to the Cloudflare R2 bucket used in the notebooks.
   - If the user explicitly asks for local files, switch to `--source local` and inspect `./spicy-regs-data/` or the path they provide.
   - Use sample JSON only when the user explicitly asks for sample data or a task is specifically about the examples in `sample-data/mirrulations/`.
2. Start broad, then narrow.
   - Use `--list-sources` or `--describe` to confirm the remote tables and schema.
   - Use SQL for keyword discovery when the user gives phrases, issue names, or themes.
   - Use SQL for counts, joins, timelines, top-N lists, and filtering by agency, docket, or date.
3. Cite concrete records.
   - Include docket IDs, document IDs, comment IDs, agency codes, titles, and dates when available.
   - If the answer comes from only part of the dataset, say that explicitly.
4. Be honest about limits.
   - If the remote bucket is unavailable, stop and say so clearly instead of falling back.
   - Only use local parquet or sample JSON after the user explicitly requests that fallback.
   - If a question needs semantics beyond keyword matching, use SQL or direct record inspection instead of pretending a `LIKE` match proves the claim.

## Table Guide

Use the helper script's `--describe` output for the exact schema. In this repo, the core datasets typically map to:

- `dockets`: `docket_id`, `agency_code`, `title`, `docket_type`, `modify_date`, `abstract`
- `documents`: `document_id`, `docket_id`, `agency_code`, `title`, `document_type`, `posted_date`, `modify_date`, `comment_start_date`, `comment_end_date`, `file_url`
- `comments`: `comment_id`, `docket_id`, `agency_code`, `title`, `comment`, `document_type`, `posted_date`, `modify_date`, `receive_date`, `attachments_json`
- Optional summaries / rollups:
  - `comments_index`
  - `feed_summary`
  - `agency_stats`
  - `agency_monthly_volume`
  - `docket_daily_comment_volume`

Complementary federal sources (all queryable by name; see the Data Dictionary for columns):

- Rulemaking lifecycle: `federal_register` (published rules; RIN + CFR refs), `unified_agenda` (planned actions, keyed by `rin`), `oira_reviews` (OIRA EO 12866 review dates and outcomes, by `rin`), `oira_meetings` (OIRA meetings with outside parties, 2024 only, by `rin`), `congress_bills`, `cfr_sections`
- `state_program_approvals` includes both proposals and final rules. Join to `federal_register` on `document_number` and `publication_date`, then filter by `jurisdiction`. Check `document_type` before describing an action as final. Virginia and Maryland support citations and state effective dates. Utah supports R307 section citations only. Use `title_citations_json` for title matches and `body_status` to see whether the full text was checked this run.
- State rulemaking, separate tables per state. Virginia: `state_va_actions` (a state rulemaking, like a docket), `state_va_stages` (NOIRA/Proposed/Final stages with comment periods, by `action_id`; `chapter_citation` like `9VAC25-194`), `state_va_comments` (full-text public comments, by `stage_id` or `forum_type` + `forum_id`). DC: `state_dc_notices`, and Maryland: `state_md_notices` (one row per rulemaking notice in the state's Register, by `notice_id`, with `notice_type` and `comment_end_date`; Maryland's `docket_number` follows a rule from proposal to adoption). Comments on them go to the agency, not regulations.gov. Combine states with `UNION ALL BY NAME`. The MCP searches (`search_corpus`, `semantic_search`) return federal records only unless you set `jurisdiction` to a USPS code such as `VA`, or to `all`. `search_corpus` matches the titles, agencies and summaries of state rules, not their full text; `semantic_search` leaves state rules out. `agency_code='VA'` means Veterans Affairs, never Virginia.
- Organizations & influence: `sam_entities` (entity registry, keyed by `uei`), `lobbying_filings`, `fec_committees`, `org_committee_links` (commenter org names name-matched to FEC committees; filter on `confidence`)
- Outcomes & context: `usaspending_recipients` (keyed by `uei`), `court_dockets`, `gao_reports`, `crs_reports`

Join keys across sources: `rin` (unified_agenda ↔ oira_reviews ↔ oira_meetings ↔ federal_register), CFR citations (↔ cfr_sections), `uei` (sam_entities ↔ usaspending_recipients ↔ commenter orgs), and `agency_code`.

## Query Patterns

- Counts by agency: group on `agency_code`
- Questions about a docket's timeline: join `dockets` and `documents` on `docket_id`
- Questions about public feedback: query `comments` by `docket_id`, date, or keywords in `title` and `comment`
- Questions about open comment windows: inspect `documents.comment_start_date` and `documents.comment_end_date`
- Follow notebook-style access patterns from `notebooks/query_data.ipynb` and `notebooks/cross_docket_analysis.ipynb` when the question spans agencies or dockets.
- Questions about duplicate or coordinated rulemaking across agencies: use `find_duplicate_regulations.py` first, then verify promising clusters with targeted SQL against `dockets` or `documents`.

Keep result sets small while exploring. Add `LIMIT` unless the user explicitly wants a full export.

## Output Expectations

- Lead with the answer, then the evidence.
- Mention the exact data source you used:
  - Cloudflare R2 parquet
  - helper SQL query
  - local parquet
  - sample JSON
- If the question could not be answered because R2 was unavailable, say that directly instead of substituting another source.
- When useful, suggest the next query that would tighten uncertainty.
