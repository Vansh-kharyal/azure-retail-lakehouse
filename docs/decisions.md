# Design decisions

Short records of the choices that matter, what else was considered, and why.

## 1. Medallion layers (Bronze, Silver, Gold)

Bronze keeps the legacy data exactly as it arrived, all as text. If a cleaning rule turns out to be wrong, Silver and Gold can be rebuilt from Bronze without going back to the old system. Silver is where rules apply. Gold is shaped for people and BI tools.

## 2. Bronze loads incrementally; Silver and Gold rebuild in full

Auto Loader remembers which files it has read, so a file is never loaded twice. Silver and Gold are rebuilt from Bronze on every run. At about one million rows a full rebuild takes minutes on one small machine, and it means every run gives the same answer for the same input. Switching Silver to `MERGE` (only changed rows) is the next step if the data grows past tens of millions of rows.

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

## 9. Single-node job cluster

The pipeline runs on one 4-core machine created for the run and removed after it. That fits an Azure for Students core quota and costs cents per run. For larger data, the same job definition takes `num_workers > 0`.

## Next steps

- Incremental `MERGE` into Silver once volume justifies it.
- A monthly revenue forecast mart (the author has built SARIMA forecasts before; see the portfolio).
- Power BI semantic model on the Gold star schema, published to a workspace.
