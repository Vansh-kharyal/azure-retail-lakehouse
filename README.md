# Retail Lakehouse Migration on Azure Databricks

[![CI](https://github.com/Vansh-kharyal/azure-retail-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Vansh-kharyal/azure-retail-lakehouse/actions/workflows/ci.yml)

Two years of sales from a retailer's old system (1,067,371 rows of CSV exports) moved into an Azure lakehouse that loads new files on its own, checks its own numbers, forecasts revenue and writes its own documentation to Confluence after every run.

**Stack:** Azure Data Factory · ADLS Gen2 · Azure Databricks (PySpark, Delta Lake, Auto Loader, Unity Catalog, serverless jobs, AI/BI dashboards) · Databricks Asset Bundles · Bicep · GitHub Actions · Confluence REST API · Jira

## Results at a glance

| | |
|---|---|
| Rows migrated and reconciled | 1,067,371 of 1,067,371 (every row ends in exactly one place) |
| Duplicates removed | 34,335 (22,523 from overlapping extracts, 11,812 repeated inside files) |
| Bad rows kept aside with a reason | 5,964 (0.56%) |
| Revenue, reconciled to the cent | C$30.2M net product revenue (translated from GBP at Bank of Canada monthly rates) |
| Quality checks per run | 25 (22 blocking, 3 warnings) |
| Revenue error found and fixed | C$1.2M of refunded fees had been counted as lost sales ([decision 14](docs/decisions.md#14-finding-fee-reversals-were-counted-as-lost-product-sales-fixed)) |
| Forecast accuracy | 2011 revenue predicted within 1.9% (backtest) |
| Time per run | About 2 to 4 minutes on serverless compute, started automatically when files land |
| Tests | 23 unit and integration tests on every push |

## The problem

Finance, marketing and merchandising each pulled their own spreadsheets from the old system, and their numbers did not match. The exports also had real problems: tens of thousands of exact duplicate rows, two yearly extracts that overlap for nine days in December 2010, rows with no price, refunded fees mixed in with product cancellations, and 22% of lines with no customer ID. Loaded as-is, December 2010 revenue is counted twice.

## What I built

```mermaid
flowchart LR
    A[Legacy system<br/>monthly CSV exports] -->|Data Factory copy<br/>daily, new files only| B[(ADLS Gen2<br/>landing)]
    B -->|file-arrival trigger<br/>Auto Loader| C[Bronze<br/>raw, as received]
    C --> D[Silver<br/>typed, deduped<br/>incremental MERGE]
    C --> Q[Quarantine<br/>bad rows + reason]
    D --> E[Gold<br/>star schema, marts,<br/>CAD, forecast]
    E --> G{Quality gate<br/>25 checks}
    G -->|pass| H[Confluence<br/>data dictionary + quality report]
    G -->|fail| X[Run stops,<br/>nothing published]
    E --> P[Databricks dashboard]
```

1. **Migration.** Data Factory copies new legacy files into the lake every day. Auto Loader loads each file exactly once and stamps every row with its source file and load time. A Databricks job starts by itself when files land.
2. **Cleaning with an audit trail.** Every raw row ends up in exactly one place: clean sales lines, quarantine (with the rule it broke), or removed duplicates (labelled as extract overlap or same-file repeat). A check proves the three add back to the raw total. Later deliveries are merged in, not reloaded, and give the same result as a full reload.
3. **Business-ready model.** A star schema (`fact_sales` with date, customer and product dimensions) and marts for finance (monthly revenue), marketing (RFM segments, cohort retention), merchandising (product performance) and planning (12-month forecast). Every amount is kept in pounds and Canadian dollars.
4. **Quality gate.** 25 checks, from "every legacy row reached Bronze" to "Gold revenue matches Silver to the cent" and "every line has an exchange rate". A blocking failure stops the run before anything is published. Warnings flag things a person should look at, such as a single order line over £25,000.
5. **Self-documenting.** After each passing run the pipeline rebuilds a Confluence page with every table, column, type, row count and check result, and writes the same descriptions into Unity Catalog. Confluence keeps one page version per run. A copy is in [docs/data_dictionary.md](docs/data_dictionary.md).
6. **Infrastructure and delivery as code.** Bicep deploys the Azure resources, alerts and a budget. A Databricks Asset Bundle deploys the job and dashboard. GitHub Actions runs lint and tests on every push.

## What the data says

The full write-up with the SQL behind every number is in [docs/insights.md](docs/insights.md). Highlights:

- **27% of customers bring in 71% of customer spend.** Losing a few of them would show in the monthly numbers.
- **The second order decides everything.** Only 21% of new customers buy again the next month; those who do spend 4.1x more in their first year. Five more returners in every 100 would be worth about C$0.7M a year (an estimate to test, not a promise).
- **Cancellations are flat, not rising.** The raw numbers suggested 2.5% in 2010 rising to 4.8% in 2011. Two keying mistakes reversed within minutes explain the jump; without them the rate is 2.5% and 2.3%.
- **Autumn is 37% of the year.** November brings in 2.6x February.

## Things that went wrong, and what I did

- **The quality gate caught a double count.** On the first end-to-end Azure test, the incremental load processed a delivery twice (1,581,811 rows instead of 1,067,371). The gate failed the run and nothing was published. Cause: a timestamp watermark shifted by the session time zone on serverless compute. Fix: track which files are already loaded instead of comparing clocks, plus a two-delivery integration test ([decision 12](docs/decisions.md#12-incident-incremental-load-double-counted-a-delivery-fixed)).
- **My own revenue logic was wrong by C$1.2M.** Refunded Amazon fees and bank charges were labelled as product cancellations, which made the cancellation rate look more than twice as high as it was ([decision 14](docs/decisions.md#14-finding-fee-reversals-were-counted-as-lost-product-sales-fixed)).
- **SARIMA lost to a simpler model.** With two years of monthly data, "same month last year" forecast better than SARIMA in a backtest, so the pipeline uses the simple one and says why ([decision 15](docs/decisions.md#15-forecast-with-same-month-last-year-not-sarima)).

## What this shows, by role

| If you are hiring for | Look at |
|---|---|
| Data engineer | [pipeline.py](src/retail_lakehouse/pipeline.py), [transforms.py](src/retail_lakehouse/transforms.py), [databricks.yml](databricks.yml), [main.bicep](infra/main.bicep), [CI](.github/workflows/ci.yml), the incident in [decisions.md](docs/decisions.md) |
| Data / BI analyst | [insights.md](docs/insights.md), [insights.sql](sql/insights.sql), the [dashboard definition](dashboards/retail_lakehouse.lvdash.json), the star schema |
| Finance / FP&A | Revenue definitions and the fee fix in [decisions.md](docs/decisions.md), CAD translation (decision 13), the forecast and its backtest (decision 15) |
| Business / project analyst | [requirements.md](docs/requirements.md), [project_plan.md](docs/project_plan.md), the Jira board and Confluence space, [decisions.md](docs/decisions.md) |
| Data quality / governance | [quality.py](src/retail_lakehouse/quality.py), quarantine and reconciliation design, Unity Catalog descriptions |

## Repository

```
infra/main.bicep             Azure resources as code (storage, Databricks, Data Factory, alerts, budget)
databricks.yml               Databricks Asset Bundle: the job, its trigger and the dashboard
databricks/notebooks/        Thin notebooks, one per job task
dashboards/                  Databricks AI/BI dashboard (sales and data health)
src/retail_lakehouse/        All logic: transforms, quality checks, docs generator, Confluence client
src/.../reference/           Bank of Canada monthly GBP to CAD rates
sql/                         Analysis and insight queries on the Gold tables
tests/                       Unit and integration tests with local Spark and Delta, run on every push
scripts/                     Build the legacy exports, backtest forecasts, refresh the data dictionary
docs/                        Requirements, plan, decisions, insights, runbook, data dictionary
```

## Run it

- **On Azure:** follow [docs/runbook.md](docs/runbook.md) (about 30 minutes the first time).
- **Tests:** `pip install -r requirements.txt` then `pytest` (needs Java 17).
- **Locally:** `python scripts/run_local.py` runs the full pipeline on local Spark (Linux or macOS; Windows needs Hadoop's winutils).

## Data

[Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii), UCI Machine Learning Repository, Chen (2019), CC BY 4.0. Real transactions from a UK online retailer, December 2009 to December 2011. The data is not modified; `scripts/make_legacy_export.py` only splits it into monthly files to mimic a legacy export. Exchange rates: Bank of Canada monthly average noon rates via Statistics Canada table 10-10-0009-01.

## Author

Vansh Kharyal · [LinkedIn](https://www.linkedin.com/in/vansh-kharyal-447227203) · [Portfolio](https://vansh-kharyal.github.io)
