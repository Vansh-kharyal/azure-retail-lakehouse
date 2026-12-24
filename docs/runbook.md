# Runbook: deploy and run on Azure

About 30 minutes the first time. Needs an Azure subscription (Azure for Students works; it limits you to a few regions, check `az policy assignment list`, this project uses northcentralus), an Atlassian Cloud site, the Azure CLI and the Databricks CLI.

## 1. Create the Azure resources

```powershell
az login
az group create -n rg-retail-lakehouse -l northcentralus
az deployment group create -g rg-retail-lakehouse -f infra/main.bicep `
  -p prefix=retail alertEmail=<your email>
```

Write down the outputs: `storageAccount`, `databricksUrl`, `accessConnectorId`, `dataFactory`.

## 2. Upload the legacy exports

```powershell
python scripts/make_legacy_export.py --xlsx <path>/online_retail_II.xlsx --out data/legacy_exports
az storage fs directory upload --account-name <storageAccount> -f legacy `
  -s data/legacy_exports --recursive --auth-mode login -d .
```

## 3. Connect Databricks to the lake (once)

1. Open `databricksUrl`. In Catalog Explorer: External data > Credentials > Create credential > Azure Managed Identity. Name it `retail_lake_cred` and paste `accessConnectorId`.
2. Run `databricks/notebooks/00_setup.py` with `storage_account` and `access_connector_id`.

## 4. Store the Confluence credentials

Create an API token at id.atlassian.com > Security > API tokens, then:

```powershell
databricks secrets create-scope confluence
databricks secrets put-secret confluence url   --string-value https://<site>.atlassian.net/wiki
databricks secrets put-secret confluence email --string-value <atlassian email>
databricks secrets put-secret confluence token --string-value <api token>
databricks secrets put-secret confluence space --string-value <space key>
```

## 5. Deploy and run

```powershell
databricks bundle deploy -t dev --var storage_account=<storageAccount>
az datafactory pipeline create-run -g rg-retail-lakehouse --factory-name <dataFactory> -n pl_ingest_legacy_sales
databricks bundle run retail_pipeline -t dev --var storage_account=<storageAccount>
```

When the first run passes, turn on the file trigger so new files load on their own:

```powershell
databricks bundle deploy -t dev --var storage_account=<storageAccount> --var trigger_status=UNPAUSED
```

## If a run fails

| Task that failed | Likely cause | What to do |
|---|---|---|
| bronze | Landing path empty or no access | Check the Data Factory run copied files; check the external location |
| quality_and_docs with `DataQualityError` | A blocking check failed | Read the message: it names the check, what was found and what was expected. Query `retail.ops.dq_results` for history. Nothing was published. |
| quality_and_docs with `ConfluenceError` | Token expired or space key wrong | Replace the secret and re-run only this task |

## Shut down

```powershell
az group delete -n rg-retail-lakehouse --yes
```
