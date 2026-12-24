# Project plan (as tracked in Jira)

The work is tracked in Jira as four epics. Each story has acceptance criteria tied to a requirement in [requirements.md](requirements.md).

| Epic | Story | Acceptance criteria | Req |
|---|---|---|---|
| 1. Discovery | Profile the legacy exports | Row counts, nulls, duplicates and date ranges recorded | R1 to R4 |
| | Agree revenue definitions with finance | Sale, cancellation, non-product and adjustment defined in writing | R5 |
| | Write requirements and acceptance tests | Requirements table signed off | all |
| 2. Platform | Deploy Azure resources as code | `main.bicep` deploys storage, Databricks, Data Factory and budget in one command | R10 |
| | Connect Unity Catalog to the lake with a managed identity | No storage keys anywhere | R6 |
| | Data Factory copy from legacy to landing | All files copied with folder structure kept | R1 |
| 3. Pipeline | Bronze with Auto Loader | Each file loaded once; source file and load time on every row | R1 |
| | Silver rules, dedupe and quarantine | Every Bronze row in exactly one place | R2 to R4 |
| | Gold star schema and marts | Foreign keys valid; revenue ties out | R5, R6 |
| | Quality gate | Blocking failure stops the run before publishing | R7 |
| 4. Docs and handover | Confluence publisher | Page rebuilt after each run with new version | R8 |
| | File-arrival trigger | New file starts the job without manual action | R9 |
| | CI on GitHub | Lint and tests run on every push | R7 |
| | Runbook | Someone new can deploy and run from the README | all |
