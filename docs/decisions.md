# Design decisions

Short records of the choices that matter, what else was considered, and why.

## 1. Medallion layers (Bronze, Silver, Gold)

Bronze keeps the legacy data exactly as it arrived, all as text. If a cleaning rule turns out to be wrong, Silver and Gold can be rebuilt from Bronze without going back to the old system. Silver is where rules apply. Gold is shaped for people and BI tools.

## 2. Bronze and Silver load incrementally; Gold rebuilds

Auto Loader remembers which files it has read, so a legacy file is never loaded into Bronze twice. Silver processes only rows from source files it has not seen yet and `MERGE`s them in on `line_key` (a hash of every business column), so a line that arrived in an earlier delivery is recognised as a duplicate even when the copy arrives weeks later. Gold is rebuilt from Silver on every run: it takes seconds and keeps every mart exactly in step with Silver. Setting the job parameter `full_refresh=true` rebuilds Silver from all of Bronze, which is how the pipeline is replayed after a logic fix.

## 3. Batch with a file trigger, not Lambda or Kappa streaming

The legacy system produces files, not events. A Lambda architecture (separate batch and speed layers) or a Kappa architecture (everything as a stream) would add running cost and complexity for no business gain here. Auto Loader with `availableNow` plus a file-arrival trigger gives near-real-time loading (minutes after a file lands) while the cluster only runs when there is work. If the retailer later sends point-of-sale events through Event Hubs, the same Auto Loader code can run as a continuous stream, which is the Kappa pattern.

## 4. Quarantine instead of drop

Dropping bad rows hides problems at the source. Quarantined rows keep a reason so the team that owns the old system can fix them, and the share of quarantined rows is itself a quality check.

## 5. What counts as a duplicate

Only rows identical in every business column are treated as duplicates. Two identical lines on the same invoice could in theory be a genuine repeat purchase, but in this data they cluster in the December 2010 overlap between the two extracts and in a small number of files, which points to export errors. The decision and the counts are on the Confluence page so a business owner can overrule it.

## 6. Revenue definitions

Product revenue counts `sale` and `cancellation` lines. Postage, fees and manual entries (`non_product`) and bad-debt adjustments (`adjustment`) are reported separately, because finance treats them differently and mixing them distorts average order value.

## 7. Unity Catalog with a managed identity

Databricks reads the lake through an Access Connector (an Azure managed identity), so no storage keys exist in code, notebooks or secret scopes. Confluence credentials are the only secret, kept in a Databricks secret scope.

## 8. Documentation generated from the tables

Column names, types and row counts on the Confluence page are read from the tables after each run, so they cannot drift. People write only the descriptions, which live next to the code in `catalog_docs.py`, so a pull request that adds a column can add its description in the same change.

## 9. Serverless jobs compute

The job first used a single-node classic cluster (one 4-core VM). On an Azure for Students subscription that failed: the subscription has a 4 to 6 core quota, only a few allowed regions, and the in-quota VM sizes were out of stock in the only allowed regions that offer Databricks (`CLOUD_PROVIDER_RESOURCE_STOCKOUT`). Serverless jobs compute runs on capacity Databricks manages, starts in seconds instead of about five minutes, and bills only while a task runs, so it suits a small daily pipeline better anyway. To use a classic cluster instead, add a `job_clusters` block to `databricks.yml` (for example `Standard_D4s_v3`, `num_workers: 0`) and point each task at it with `job_cluster_key`.

## 10. Unity Catalog external locations, not storage mounts

Many Databricks tutorials mount the lake with `dbutils.fs.mount` and an app registration secret kept in Key Vault. Databricks now discourages mounts: every user of the workspace sees the mount, access is not governed per table, and the secret has to be rotated. Here Unity Catalog reaches the lake through an Access Connector (a managed identity) and external locations, so permissions are granted per catalog, schema and table, and there is no secret to leak.

## 11. Event-driven trigger, not an ADF master pipeline

A common pattern is a Data Factory "master" pipeline that copies files and then calls each Databricks notebook in turn on a schedule. This project lets Data Factory do only the copy, and the Databricks job starts itself when files land (file-arrival trigger). Each tool does one job, the transformation logic and its schedule live in the same repo, and nothing runs when no new data arrives. The trade-off is that the run history is split across two tools; with a larger team I would add a Databricks Job activity at the end of the ADF pipeline so one place shows the whole chain.

## 12. Incident: incremental load double-counted a delivery (fixed)

**What happened.** In the first end-to-end test on Azure, the second delivery started the job through the file trigger, and the quality gate failed it: `migration:bronze_accounted_for` found 1,581,811 rows in Silver against 1,067,371 in Bronze. Nothing was published.

**Cause.** Silver picked new rows by comparing `_ingested_at` with the latest timestamp already in Silver. That timestamp was collected into Python and passed back to Spark. On serverless compute (Spark Connect) the value shifted by the session time zone on the way, the cut-off landed before the first delivery, and its 514,440 unique rows were processed again as duplicates. A second, latent issue: Spark evaluates lazily, so the quarantine and duplicate appends would have re-read Silver after the `MERGE` had already added the batch.

**Fix.** The watermark is now the set of source files already in Silver (no clocks or time zones involved), and each run pins the Silver tables to their starting Delta version before writing. Silver was rebuilt with `full_refresh` and the two-delivery test was repeated on Azure. A new integration test (`tests/test_pipeline_incremental.py`) runs the same two deliveries plus a rerun on real Delta tables in CI.

**Lesson.** The reconciliation check that every Bronze row ends up in exactly one Silver table is what caught this. Row-level accounting checks are worth having even when the logic looks obviously right.

## 13. Report in Canadian dollars at monthly average rates

The source system records prices in pounds sterling, and the reports are for a Canadian audience. Every Gold amount now has a CAD version next to the original GBP one. Each line is translated at the Bank of Canada's average GBP to CAD noon rate for its month (Statistics Canada table 10-10-0009-01), which is how IAS 21 lets a company translate income and expenses when rates do not swing much within a period. The rates are a small reference file in the repo (`src/retail_lakehouse/reference/fx_gbp_cad_monthly.csv`) and are written to `gold.ref_fx_gbp_cad` so anyone can see which rate was used.

Alternatives considered: one rate for the whole period (simpler, but £1 moved between C$1.53 and C$1.71 over these two years, so totals would be off by several percent), and today's rate (makes the numbers look bigger, but does not reflect what the money was worth at the time). Two new checks guard this: every line must have a rate (`fx:every_line_has_cad`), and the monthly CAD mart must add up to the fact table (`reconcile:monthly_revenue_cad`).

## 14. Finding: fee reversals were counted as lost product sales (fixed)

**What I saw.** While looking for what drives cancellations, the largest "cancellations" were not products at all: manual entries (`M`), Amazon fees and bank charges on credit notes (invoices starting with C).

**Cause.** A line was labelled a cancellation whenever its invoice started with C, before checking whether its stock code was a product. So 1,190 reversed fees worth C$1.18M were subtracted from product revenue.

**Effect of the fix (full rebuild on Azure).** Product cancellations fell from C$2.32M to C$1.14M, so the cancellation rate had been overstated by more than 2x (2010: 6.5% to 2.5%; 2011: 8.6% to 4.8%). Net product revenue rose by C$1.18M (4%) to C$30.2M. The fee reversals now sit in `other_charges`, next to the fees they correct. A unit test pins the rule.

**Known limit.** Manual credit notes (`M`) are ambiguous: most correct fees, but one (C556445) reverses a C$62K product sale entered 3 minutes earlier (order 556444). Matching credits back to the sale they reverse would fix it; for one line it is documented, not engineered. The `outlier:sale_line_over_25k` check finds that sale, matches it to the credit that reversed it and reports it as corrected; the C$62K stays in product revenue, as documented here.

## 15. Forecast with "same month last year", not SARIMA

Finance wants a 12-month revenue outlook. I backtested three methods on the same months, each forecasting one month ahead with only the data before it (`scripts/forecast_backtest.py`):

| Method | Average error, Jun to Nov 2011 |
|---|---|
| Same month last year (seasonal naive) | 6.6% |
| SARIMA (1,0,0)(0,1,0)12 on log revenue | 7.0% |
| Same month last year x average yearly growth | 8.6% |

With only two years of monthly history there is one year to learn from, so the extra parameters of SARIMA add noise rather than skill, and the growth adjustment over-corrects. The simplest method wins, is easy to explain, and forecast the Jan to Nov 2011 total within 1.9%. Across every month with a year of history (Dec 2010 to Nov 2011) its average error is 10.9%, which sets the forecast range (`low_cad`, `high_cad`). A warning check (`forecast:backtest_error`) fires if that error goes above 20%. With a third year of data I would revisit SARIMA or a model with yearly seasonality and growth.

## Next steps

- Power BI report on the Gold star schema.
- Measure cost per run from the Databricks billing tables.
