# Data dictionary

The data dictionary of the platform is the dbt documentation site:

**<https://jaymercado.github.io/gbmi-platform/>**

The address is the one which the GitHub API returns for the Pages site of the repository (`gh api repos/jaymercado/gbmi-platform/pages --jq .html_url`).

| | |
|---|---|
| Built from | The dbt project in `dbt/`, with `make docs` on the demo stack (`dbt docs generate --static`: one file) |
| Published by | The job `pages` of the workflow `e2e`, on each push to the branch `main` (week 3 plan, WP-14) |
| What the site shows | Each model, source and seed with its description; each column with its type and its description; the tests of a model; the SQL of a model as written and as compiled; the lineage graph |
| The data behind the site | The recorded files of the demo. The column types of the catalog come from the ClickHouse of the demo stack in CI, not from the AWS host |
| Checked by | `tools/docs_check.py`: descriptions, grains and the lineage of the models of week 4 (section "How the dictionary is checked") |
| Secrets | The site is public. `make docs` searches the site file for every secret of the stack and fails on a hit (`tools/site_check.py`) |

## What the site holds

47 models, 11 seeds and 10 sources on 2026-12-02. Each of the 739 columns which the models declare has a description.

| Layer | Models |
|---|---|
| Sources (the Iceberg tables of the lake, pinned in ClickHouse) | `lake.er_org_match`, `lake.gdelt_event`, `lake.gdelt_gkg_doc`, `lake.gdelt_gkg_org`, `lake.ref_company_alias`, `lake.sec_company_former_name`, `lake.sec_company_snapshot`, `lake.sec_filing_detail`, `lake.sec_filing_index`, `lake.sec_xbrl_fact` |
| Seeds | `cameo_event_code`, `er_ambiguous_alias`, `er_curated_alias`, `er_gold_label`, `er_negative_list`, `er_override`, `fips_country`, `metric_concept_map`, `sic_code`, `sic_division`, `watchlist` |
| Staging | `stg_er__org_match`, `stg_gdelt__event`, `stg_gdelt__gkg_doc`, `stg_gdelt__gkg_org`, `stg_ops__dq_result`, `stg_ops__er_eval_run`, `stg_ops__er_match_version`, `stg_ops__er_publication`, `stg_ops__mart_watermark`, `stg_ops__pipeline_run`, `stg_ops__source_slot`, `stg_ref__company_alias`, `stg_sec__company_former_name`, `stg_sec__company_snapshot`, `stg_sec__filing_detail`, `stg_sec__filing_index`, `stg_sec__xbrl_fact` |
| Intermediate | `int_company__former_name_versions`, `int_company__snapshot_versions`, `int_company__watchlist`, `int_financials__metric_facts`, `int_financials__quarters`, `int_news__company_mentions`, `int_news__documents`, `int_news__org_mentions` |
| Marts | `bridge_org_company`, `dim_cameo_event`, `dim_company`, `dim_country`, `dim_date`, `dim_industry`, `dim_news_source`, `fct_company_news_daily`, `fct_company_news_story_daily`, `fct_filing`, `fct_filing_item`, `fct_financial_fact`, `fct_financial_metric`, `fct_gdelt_event_daily`, `fct_industry_news_daily`, `fct_news_document`, `fct_news_org_mention` |
| Operations | `ops_dq_results`, `ops_er_metrics`, `ops_mart_freshness`, `ops_pipeline_runs`, `ops_slot_status_daily` |

The contract of each silver table behind the sources is a file in `docs/contracts/`.

## The marts and their grain

A mart is a model of the folders `marts` and `ops` of the dbt project: a dashboard reads the tables of both. The grain says what one row of a mart stands for, with the key columns in brackets. The rows of the table come from the settings of each model (`python3 tools/docs_check.py table dbt/target/manifest.json` prints the rows).

| Model | Grain | Build | Partition |
|---|---|---|---|
| `dim_cameo_event` | one row per CAMEO event code (event_code) | full rebuild | none |
| `dim_company` | one row per company and validity interval (cik, valid_from) | full rebuild | none |
| `dim_country` | one row per FIPS 10-4 country code (country_code) | full rebuild | none |
| `dim_date` | one row per calendar day (date) | full rebuild | none |
| `dim_industry` | one row per SIC code (sic) | full rebuild | none |
| `fct_filing` | one row per filing and filer (accession_number, cik) | full rebuild | none |
| `fct_filing_item` | one row per filing, filer and item (accession_number, cik, item_code) | full rebuild | none |
| `fct_financial_fact` | one row per company, concept, unit, period and filing (cik, taxonomy, concept, unit, period_start, period_end, accession_number) | full rebuild | none |
| `fct_financial_metric` | one row per company, metric, kind of period, period and unit (cik, metric, period_kind, period_start, period_end, unit) | full rebuild | none |
| `bridge_org_company` | one row per accepted organisation string of the published match version (org_string_id) | full rebuild | none |
| `dim_news_source` | one row per source name (source) | full rebuild | none |
| `fct_company_news_daily` | one row per company and UTC day (cik, date) | partition replace by month | `toYYYYMM(date)` |
| `fct_company_news_story_daily` | one row per company, UTC day and story (cik, date, story_id) | partition replace by month | `toYYYYMM(date)` |
| `fct_gdelt_event_daily` | one row per UTC day, action country, CAMEO root code and first-actor type | partition replace by month | `toYYYYMM(date)` |
| `fct_industry_news_daily` | one row per SIC code and UTC day (sic, date) | partition replace by month | `toYYYYMM(date)` |
| `fct_news_document` | one row per article (gkg_record_id) | partition replace by day | `slot_date` |
| `fct_news_org_mention` | one row per organisation string and article (org_string_id, gkg_record_id) | partition replace by day | `slot_date` |
| `ops_dq_results` | one row per gate, check and UTC day (gate, check_name, result_date) | full rebuild | none |
| `ops_er_metrics` | one row per publication (publication_id) | full rebuild | none |
| `ops_mart_freshness` | one row per model (model) | full rebuild | none |
| `ops_pipeline_runs` | one row per entry point and UTC day (entry_point, run_date) | full rebuild | none |
| `ops_slot_status_daily` | one row per source, slot date and feed (or all feeds) | full rebuild | none |

- **Full rebuild**: each run builds the whole table again.
- **Partition replace**: a run builds the named days or months into a staging table and swaps each partition in (ADR-006). The two news facts have one partition for each UTC day; the aggregates and the events mart have one partition for each month.
- The five marts of phase P2 are `dim_company`, `fct_filing`, `fct_filing_item`, `fct_financial_fact` and `fct_financial_metric`. Week 4 added the news marts, four dimensions and four operational marts.

## How to read the lineage graph

- A staging model reads one table of the lake, which the site shows as a source.
- The staging models with the prefix `stg_ops__` read the operational database in PostgreSQL through a macro. dbt knows no source for a table of PostgreSQL, so the graph shows the models without a parent.
- `dim_date` reads no table: the model computes the calendar.
- `bridge_org_company` joins the news to the companies. A news aggregate reads the bridge and therefore changes when a new match version of entity resolution is published.

## How the dictionary is checked

`tools/docs_check.py` fails when one of the statements below does not hold:

1. Every model has a description, and every column which a model declares has a description.
2. Every mart names its grain.
3. Every model of week 4 exists and has the parents which the list of the script names.
4. The table "The marts and their grain" above has a row for every mart, with the grain and the build of the model.

The check runs in two places. The workflow `dbt` runs the check for every pull request, against the manifest which `dbt parse` writes. `make docs` runs the check against the file of the site, which also holds the columns of each table in ClickHouse: there every column of the table of a mart needs a description, also a column which the model does not declare.

## Build the site on the laptop

```bash
make demo    # builds the models on the demo stack
make docs    # writes site/index.html, checks the dictionary and searches the file for secrets
open site/index.html
```
