# Retail Lakehouse Migration on Azure Databricks

[![CI](https://github.com/Vansh-kharyal/azure-retail-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Vansh-kharyal/azure-retail-lakehouse/actions/workflows/ci.yml)

Two years of sales from a retailer's old system (1,067,371 rows of CSV exports) moved into an Azure lakehouse that loads new files on its own, checks its own numbers, and writes its own documentation to Confluence after every run.

**Stack:** Azure Data Factory · Azure Data Lake Storage Gen2 · Azure Databricks (PySpark, Delta Lake, Auto Loader, Unity Catalog) · Confluence REST API · Jira · Bicep · GitHub Actions

## The problem

Finance, marketing and merchandising each pulled their own spreadsheets from the old system, and their numbers did not match. The exports also had real problems: about 12,000 exact duplicate rows, 243,000 rows with no customer ID, 19,500 cancellation lines, and two yearly extracts that overlap for nine days in December 2010. Load those as-is and December revenue is counted twice.

## What I built

```mermaid
flowchart LR
    A[Legacy system<br/>monthly CSV exports] -->|Data Factory copy| B[(ADLS Gen2<br/>landing)]
    B -->|Auto Loader<br/>file-arrival trigger| C[Bronze<br/>raw, as received]
    C --> D[Silver<br/>typed, deduped]
    C --> Q[Quarantine<br/>bad rows + reason]
    D --> E[Gold<br/>star schema + marts]
    E --> G{Quality gate<br/>20 checks}
    G -->|pass| H[Confluence<br/>data dictionary + DQ report]
    G -->|fail| X[Run stops,<br/>nothing published]
    E --> P[Power BI]
```

1. **Migration.** Data Factory copies the legacy files into the lake. Auto Loader loads each file exactly once and stamps every row with its source file and load time.
2. **Cleaning with an audit trail.** Every raw row ends up in exactly one place: clean sales lines, quarantine (with the rule it broke), or removed duplicates (labelled as extract overlap or same-file repeat). A check proves the three add back to the raw total.
3. **Business-ready model.** A star schema (`fact_sales` with date, customer and product dimensions) plus four marts:
   - **Finance:** monthly gross sales, cancellations, net revenue and postage/fees kept separate.
   - **Customer:** RFM scores and segments (Champions, At risk, Lost...) and monthly cohort retention.
   - **Merchandising:** units, sales, cancellation rate and rank by product.
4. **Quality gate.** 20 checks, from "every legacy row reached Bronze" to "Gold revenue matches Silver to the cent" and foreign-key integrity. A blocking failure stops the run before anything is published.
5. **Self-documenting.** After each passing run the pipeline rebuilds a Confluence page with every table, column, type, row count and check result. Confluence keeps one page version per run, so the history is an audit log. The same content is saved here as [docs/data_dictionary.md](docs/data_dictionary.md).
6. **Runs itself, cheaply.** A file-arrival trigger starts the Databricks job when new files land. The job uses one 4-core machine that exists only during the run. A budget alert caps spend.

## Results

Results from the latest Azure Databricks run are in [docs/data_dictionary.md](docs/data_dictionary.md), written by the pipeline itself.

## What this shows, by role

| If you are hiring for | Look at |
|---|---|
| Data engineer | [pipeline.py](src/retail_lakehouse/pipeline.py), [transforms.py](src/retail_lakehouse/transforms.py), [databricks.yml](databricks.yml), [main.bicep](infra/main.bicep), [CI](.github/workflows/ci.yml) |
| Data / BI analyst | Gold marts in [transforms.py](src/retail_lakehouse/transforms.py#L207), [SQL examples](sql/analysis.sql), the star schema |
| Business / project analyst | [requirements.md](docs/requirements.md), [project_plan.md](docs/project_plan.md), [decisions.md](docs/decisions.md), the Confluence page |
| Data quality / governance | [quality.py](src/retail_lakehouse/quality.py), quarantine and reconciliation design |
| Finance / FP&A | Revenue definitions in [decisions.md](docs/decisions.md#6-revenue-definitions), the monthly revenue mart and its tie-out checks |

## Repository

```
infra/main.bicep             Azure resources as code (storage, Databricks, Data Factory, budget)
databricks.yml               Databricks Asset Bundle: the job, its cluster and trigger
databricks/notebooks/        Thin notebooks, one per job task
src/retail_lakehouse/        All logic: transforms, quality checks, docs generator, Confluence client
sql/                         Analysis queries on the Gold tables
tests/                       Unit tests with local Spark, run by GitHub Actions on every push
scripts/                     Build the legacy exports; run the pipeline locally
docs/                        Requirements, plan, decisions, runbook, generated data dictionary
```

## Run it

- **On Azure:** follow [docs/runbook.md](docs/runbook.md) (about 30 minutes the first time).
- **Tests:** `pip install -r requirements.txt` then `pytest` (needs Java 17).
- **Locally:** `python scripts/run_local.py` runs the full pipeline on local Spark (Linux or macOS; Windows needs Hadoop's winutils).

## Data

[Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii), UCI Machine Learning Repository, Chen (2019), CC BY 4.0. Real transactions from a UK online retailer, December 2009 to December 2011. The data is not modified; `scripts/make_legacy_export.py` only splits it into monthly files to mimic a legacy export.

## Author

Vansh Kharyal · [LinkedIn](https://www.linkedin.com/in/vansh-kharyal-447227203) · [Portfolio](https://vansh-kharyal.github.io)
