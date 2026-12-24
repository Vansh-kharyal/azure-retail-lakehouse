# Business requirements

The scenario: a UK online retailer keeps two years of sales in an old system that can only produce CSV exports. Finance, marketing and merchandising each pull their own copies into spreadsheets, and their numbers do not match. The retailer wants one trusted copy of the data in Azure that refreshes itself, plus documentation people can read without asking an engineer.

## Stakeholders

| Who | What they need |
|---|---|
| Finance | Monthly revenue they can tie back to the source, with cancellations and postage shown separately |
| Marketing / customer team | Which customers are loyal, which are slipping, and whether new customers come back |
| Merchandising | Which products sell, and which get cancelled most |
| Data and IT team | A pipeline that runs on its own, fails loudly when data is wrong, and documents itself |

## Requirements

| ID | Requirement | How it is met | Acceptance test |
|---|---|---|---|
| R1 | Every row in the legacy exports reaches the lakehouse | Data Factory copies all files; Auto Loader loads each file once | `migration:source_to_bronze` row count equals the source files |
| R2 | No row is lost or counted twice during cleaning | Each Bronze row goes to exactly one of clean lines, quarantine or duplicates | `migration:bronze_accounted_for` passes |
| R3 | Bad rows are kept with a reason, not silently dropped | `silver.quarantine` with `quarantine_reason` | Quarantine reasons listed on the Confluence page |
| R4 | The overlap between the two legacy extracts is removed | Exact-repeat detection across files, labelled `overlap_between_extracts` | Duplicate counts by type on the Confluence page |
| R5 | Revenue in reports equals revenue in the clean data | Gold built only from Silver | `reconcile:total_amount` and `reconcile:monthly_revenue` within 1 cent |
| R6 | Reports use a standard model BI tools understand | Star schema: `fact_sales` with date, customer, product dimensions | Foreign-key checks pass |
| R7 | Bad data never reaches reports or docs | Quality gate stops the run before publishing | Test `test_lost_rows_are_caught` |
| R8 | Documentation stays current without manual work | Confluence page rebuilt from table schemas after each run | Page version history shows one version per run |
| R9 | New files load without anyone pressing a button | Databricks job triggers on file arrival in the landing zone | Job run history |
| R10 | Cost stays inside a student budget | Single-node job cluster that exists only during a run; $20 monthly budget alert | Azure cost analysis |

## Out of scope

Real-time point-of-sale streaming, customer personal data beyond ID and country, and forecasting (a planned next step, see [decisions.md](decisions.md)).
