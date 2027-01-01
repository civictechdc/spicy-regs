# Spicy Regs Data Dictionary

This is the schema reference for the **Spicy Regs** dataset — an open mirror of
[regulations.gov](https://www.regulations.gov) federal regulatory data,
published as Apache Parquet on a public Cloudflare R2 bucket.

It documents every published table, column by column. The schema is generated
directly from the code that defines and produces the data, and a CI check fails
whenever the schema and these descriptions drift apart — so this reference stays
in step with what's actually published.

## Where the data comes from

```
regulations.gov  →  Mirrulations S3 mirror  →  Spicy Regs ETL  →  Parquet on R2
                                                                   (data.spicy-regs.dev)
```

The ETL flattens the raw regulations.gov JSON into a handful of flat tables and
publishes them, plus small pre-computed rollups, to `https://data.spicy-regs.dev`.
Alongside them it ingests a set of **complementary federal data sources** — the
Federal Register, the Unified Agenda, Congress.gov, the CFR, SAM.gov, lobbying
disclosures, the FEC, USASpending, federal-court litigation, GAO/CRS reports,
and **independent federal agencies that do not participate in regulations.gov**
(FCC, SEC, FDIC, PCAOB, FEC rulemakings, the Copyright Royalty Board, and the
Federal Reserve) — so
the rulemaking lifecycle, the organizations that engage in it, and its
downstream context can all be queried from one place.

## The tables

Every table below is published as `https://data.spicy-regs.dev/<name>.parquet` and
is queryable through the MCP server (`list_sources` / `describe_table` /
`query_sql`).

### Core regulations.gov tables

| Table | Grain | Key |
| --- | --- | --- |
| [`dockets`](tables/dockets.md) | one row per docket | `docket_id` |
| [`documents`](tables/documents.md) | one row per document | `document_id` |
| [`comments`](tables/comments.md) | one row per public comment | `comment_id` |
| [`comments_index`](tables/comments_index.md) | one row per comment partition | — |

### Rollups (pre-aggregated views of the core tables)

| Table | Grain |
| --- | --- |
| [`feed_summary`](tables/feed_summary.md) | one row per docket |
| [`agency_stats`](tables/agency_stats.md) | one row per agency |
| [`agency_monthly_volume`](tables/agency_monthly_volume.md) | one row per agency / month / document type |
| [`docket_daily_comment_volume`](tables/docket_daily_comment_volume.md) | one row per docket / day with comments |
| [`rulemaking_lifecycles`](tables/rulemaking_lifecycles.md) | one row per proposed→final docket arc (`pair` or `stuck`, 2010+) |
| [`fr_docket_links`](tables/fr_docket_links.md) | one row per `(docket_id, Federal Register document)` label match |
| [`docket_rins`](tables/docket_rins.md) | one row per `(docket_id, rin)` edge asserted by a Federal Register document |
| [`discovery_signals`](tables/discovery_signals.md) | one row per agency with a trailing-30d document spike (≥2× baseline) |

### Rulemaking lifecycle (external sources)

| Table | Grain | Key |
| --- | --- | --- |
| [`federal_register`](tables/federal_register.md) | one row per Federal Register document | `document_number`, `publication_date` |
| [`state_program_approvals`](tables/state_program_approvals.md) | one row per state named in the title of a federal rule or proposal on state programs | `document_number`, `publication_date`, `jurisdiction` |
| [`unified_agenda`](tables/unified_agenda.md) | one row per RIN per agenda edition | `rin` |
| [`oira_reviews`](tables/oira_reviews.md) | one row per OIRA EO 12866 review (concluded or pending) | `rin` (not unique) |
| [`oira_meetings`](tables/oira_meetings.md) | one row per OIRA EO 12866 meeting-log entry (2024 only) | `rin` (not unique) |
| [`congress_bills`](tables/congress_bills.md) | one row per bill | `bill_id` |
| [`cfr_sections`](tables/cfr_sections.md) | one row per CFR granule | `granule_id` |

### Independent federal agencies (not on regulations.gov)

Agencies that run their own rulemaking and public-comment portals rather than
publishing on regulations.gov:

| Table | Grain | Key |
| --- | --- | --- |
| [`fcc_proceedings`](tables/fcc_proceedings.md) | one row per FCC proceeding (docket) | `name` |
| [`fcc_filings`](tables/fcc_filings.md) | one row per FCC ECFS filing (comment) | `id_submission` |
| [`sec_rulemakings`](tables/sec_rulemakings.md) | one row per SEC rulemaking activity (`sec.gov`) | `rulemaking_id` |
| [`sec_comments`](tables/sec_comments.md) | one row per SEC public comment, meeting memo, or form-letter group | `comment_id` |
| [`fdic_rulemakings`](tables/fdic_rulemakings.md) | one row per FDIC Federal Register publication (`fdic.gov`, 2009+) | `publication_id` |
| [`fdic_comments`](tables/fdic_comments.md) | one row per FDIC public comment, staff disclosure, or form-letter group | `comment_id` |
| [`pcaob_rulemakings`](tables/pcaob_rulemakings.md) | one row per PCAOB rulemaking docket (`pcaobus.org`, 2003+) | `docket_id` |
| [`pcaob_comments`](tables/pcaob_comments.md) | one row per PCAOB comment letter or public meeting statement | `comment_id` |
| [`fec_rulemakings`](tables/fec_rulemakings.md) | one row per FEC rulemaking proceeding (OpenFEC, 1989+) | `rm_id` |
| [`fec_rulemaking_documents`](tables/fec_rulemaking_documents.md) | one row per FEC rulemaking document, comment, or ex-parte memo | `doc_id` |
| [`crb_proceedings`](tables/crb_proceedings.md) | one row per Copyright Royalty Board proceeding (`app.crb.gov`, 1978+) | `docket_number` |
| [`crb_filings`](tables/crb_filings.md) | one row per CRB filing, comment, order, or determination | `doc_id` |
| [`frb_proposals`](tables/frb_proposals.md) | one row per Federal Reserve proposal (`federalreserve.gov`, mostly 2019+) | `proposal_id` |
| [`frb_comments`](tables/frb_comments.md) | one row per public comment on a Federal Reserve proposal | `comment_id` |

### State rulemaking

Each state has its own files, named `state_<code>_...`, so one state never mixes
with another or with the federal tables. Virginia comes from the Virginia Regulatory
Town Hall, and DC and Maryland from their Registers. DC's and Maryland's tables share
their first 13 columns. To query several states at once, combine them:
`SELECT ... FROM state_va_stages UNION ALL BY NAME SELECT ... FROM ...`. The
`jurisdiction` column says which state each row came from.

The MCP searches (`search_corpus`, `semantic_search`) return federal records
only, unless you set `jurisdiction` to a USPS code such as `VA`, or to `all`.
`search_corpus` finds state rules by the words in their title, agency and summary,
not their full text. `semantic_search` covers Virginia's comments but no state rules.

| Table | Grain | Key |
| --- | --- | --- |
| [`state_va_actions`](tables/state_va_actions.md) | one row per Virginia regulatory action (the state counterpart of a docket) | `action_id` |
| [`state_va_stages`](tables/state_va_stages.md) | one row per action stage (NOIRA, Proposed, Final, ...) | `stage_id` |
| [`state_va_comments`](tables/state_va_comments.md) | one row per public comment in Virginia, with full text | `comment_id` |
| [`state_dc_notices`](tables/state_dc_notices.md) | one row per rulemaking notice in the DC Register, October 2026 on | `notice_id` |
| [`state_md_notices`](tables/state_md_notices.md) | one row per rulemaking notice in the Maryland Register, June 2026 on | `notice_id` |

### Organizations & influence

| Table | Grain | Key |
| --- | --- | --- |
| [`sam_entities`](tables/sam_entities.md) | one row per SAM-registered entity | `uei` |
| [`lobbying_filings`](tables/lobbying_filings.md) | one row per LDA filing | `filing_uuid` |
| [`fec_committees`](tables/fec_committees.md) | one row per FEC committee / PAC | `committee_id` |
| [`org_committee_links`](tables/org_committee_links.md) | one row per (commenter org name, FEC committee) match | `organization` + `committee_id` |

### Outcomes & context

| Table | Grain | Key |
| --- | --- | --- |
| [`usaspending_recipients`](tables/usaspending_recipients.md) | one row per federal-award recipient | `recipient_id` |
| [`court_dockets`](tables/court_dockets.md) | one row per federal-court docket | `cl_docket_id` |
| [`gao_reports`](tables/gao_reports.md) | one row per GAO report | `report_id` |
| [`crs_reports`](tables/crs_reports.md) | one row per CRS report | `report_id` |

## How the tables relate

The three core tables form a simple hierarchy keyed by id:

```
dockets (docket_id)
  └── documents (document_id, docket_id →)
  └── comments  (comment_id,  docket_id →)
```

- `documents.docket_id` and `comments.docket_id` reference `dockets.docket_id`.
- `agency_code` appears on every table and is the join key for the agency rollups.
- The rollups (`comments_index`, `feed_summary`, `agency_stats`,
  `agency_monthly_volume`, `docket_daily_comment_volume`) are pre-aggregated views built from the three core
  tables so consumers don't have to scan the tens-of-millions-of-rows comments
  dataset.

The complementary sources are **reference tables** rather than strict children
of `dockets`; they join to the corpus (and to each other) on a few shared keys:

- **RIN** (Regulation Identifier Number) links `unified_agenda` (the planned
  action) to `oira_reviews` / `oira_meetings` (OIRA's EO 12866 review of the
  draft, and outside meetings about it), to
  `federal_register.regulation_id_numbers_json` (the published rule), to
  regulations.gov dockets via [`docket_rins`](tables/docket_rins.md), and to
  independent-agency rulemakings (`sec_rulemakings.rin`, `fdic_rulemakings.rin`,
  `fec_rulemakings.rin`).
- **Federal Register document numbers & citations** link
  `fdic_rulemakings.fr_document_number`,
  `sec_rulemakings.fr_document_numbers_json`,
  `frb_proposals.fr_document_numbers_json`, and `fr_docket_links` directly to
  `federal_register.document_number`.
- **SEC file & Exchange Act release numbers** in
  `pcaob_rulemakings.sec_file_numbers_json` (`PCAOB-YYYY-NN`) and
  `sec_release_numbers_json` (`34-XXXXX`) link PCAOB audit-standard dockets to
  SEC approval proceedings in `sec_rulemakings`.
- **CFR citations** link `cfr_sections` to `federal_register.cfr_references_json`,
  `unified_agenda.cfr_references_json`, `fdic_rulemakings.cfr_parts_json`, and
  `fec_rulemakings.cfr_parts_json` (the codified text a rule amends).
- **Docket IDs** in `federal_register.docket_ids_json` (and exploded in
  [`fr_docket_links`](tables/fr_docket_links.md)) tie FR documents back to
  regulations.gov dockets.
- **UEI** (Unique Entity ID) links `sam_entities` and `usaspending_recipients`,
  and is the anchor for resolving commenter/organization names to a canonical
  entity.
- **Organization name** bridges the softer influence sources — `lobbying_filings`
  (registrant/client), `fec_committees`, and comment filers — where no shared id
  exists. For `fec_committees` that bridge is now materialized:
  [`org_committee_links`](tables/org_committee_links.md) resolves
  `comments.organization` to `committee_id` once, with `match_method` /
  `confidence` on every row, so consumers stop re-inventing the normalization.
- **`agency_code` / agency name** appears across nearly every table.

> Coverage notes: `sam_entities` covers the active public registry (~885K rows;
> chunked ingestion walks SAM's bulk extract by `registrationDate` year window
> across runs), `lobbying_filings` covers 2024-onward, `usaspending_recipients`
> is the top ~100K recipients by award amount, `org_committee_links` is bounded
> by the ~0.08% of comments that carry an `organization` value at all, and
> `gao_reports` tracks GAO's
> recent-items RSS window (it grows as the daily job runs). Each table page
> notes its own scope.

## How to query it

=== "AI assistant (MCP)"

    The hosted MCP server exposes `list_sources`, `describe_table`, and
    `query_sql` over all of the tables above. Add
    `https://mcp.spicy-regs.dev/mcp` as a connector, or run it locally:

    ```bash
    claude mcp add spicy-regs -- uvx --from "spicy-regs @ git+https://github.com/civictechdc/spicy-regs" spicy-regs-mcp
    ```

=== "CLI"

    ```bash
    uvx --from "spicy-regs @ git+https://github.com/civictechdc/spicy-regs" spicy-regs download
    uv run spicy-regs stats
    ```

=== "DuckDB (SQL)"

    ```sql
    INSTALL httpfs; LOAD httpfs;
    SELECT agency_code, COUNT(*) AS dockets
    FROM read_parquet('https://data.spicy-regs.dev/dockets.parquet')
    GROUP BY agency_code
    ORDER BY dockets DESC
    LIMIT 20;
    ```

=== "Python"

    ```python
    import duckdb
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs")
    con.execute(
        "SELECT agency_code, docket_count "
        "FROM read_parquet('https://data.spicy-regs.dev/agency_stats.parquet') "
        "ORDER BY docket_count DESC LIMIT 20"
    ).df()   # -> pandas DataFrame
    ```

    See **[Querying with Python](querying-python.md)** for a full walkthrough,
    including cross-source joins (RIN, UEI) and working with the large
    `comments` table.

!!! note "Keeping this current"
    Column names and types are the source of truth in code
    (`RECORD_TYPES` for the core tables, `DERIVED_SCHEMAS` for the rollups). The
    prose lives in `data_dictionary/descriptions.yaml`. Run
    `uv run spicy-regs-dict generate` to rebuild the table pages, and
    `uv run spicy-regs-dict check` to verify the two are in sync — the same
    check runs in CI on every pull request.
