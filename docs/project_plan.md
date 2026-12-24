# Project plan (tracked in Jira)

The work is tracked on a Jira Scrum board (space RL) as six epics with stories and bugs. Sprint 1 delivered the platform, pipeline and quality gate; Sprint 2 covers documentation, insights and reporting. Each story's acceptance criteria tie to a requirement in [requirements.md](requirements.md). Bugs are real incidents found during the work, written up in [decisions.md](decisions.md).

## Discovery and requirements

Understand the legacy exports and agree what finance, marketing and merchandising need.

| Type | Story | Acceptance criteria | Req | Status |
|---|---|---|---|---|
| Story | Profile the legacy exports | Row counts, nulls, duplicates and date ranges recorded for all 26 files | R1-R4 | Done |
| Story | Agree revenue definitions | Sale, cancellation, non-product and adjustment defined in writing | R5 | Done |
| Story | Write requirements with acceptance tests | Requirements table in docs/requirements.md, each with a test | All | Done |

## Azure platform as code

Storage, Databricks, Data Factory, monitoring and budget deployed from Bicep.

| Type | Story | Acceptance criteria | Req | Status |
|---|---|---|---|---|
| Story | Deploy Azure resources with Bicep | main.bicep deploys storage, Databricks, Data Factory, alerts and budget in one command | R10 | Done |
| Story | Connect Unity Catalog to the lake with a managed identity | No storage keys or mounts anywhere; external locations granted per schema | R6 | Done |
| Story | Data Factory copy from legacy to landing | All files copied with folders kept; daily trigger only copies new files | R1 | Done |
| Story | Failure alert and monthly budget | Email on a failed copy; alert at the monthly budget | R10 | Done |

## Medallion pipeline

Bronze, Silver and Gold on Delta Lake, loading new files as they arrive.

| Type | Story | Acceptance criteria | Req | Status |
|---|---|---|---|---|
| Story | Bronze with Auto Loader | Each file loaded once; source file and load time on every row; unexpected columns kept | R1 | Done |
| Story | Silver rules, dedupe and quarantine | Every Bronze row ends in exactly one of clean lines, quarantine or duplicates | R2-R4 | Done |
| Story | Incremental Silver with MERGE | Second delivery adds only new rows; result equals a full reload | R2 | Done |
| Story | Gold star schema and marts | Foreign keys valid; revenue ties out to Silver | R5, R6 | Done |
| Story | Report in Canadian dollars | Every amount has a CAD version at the Bank of Canada monthly rate; every line has a rate | R5 | Done |
| Story | File-arrival trigger | New files start the job without anyone pressing a button | R9 | Done |
| Bug | Incremental load double-counted a delivery | Gate failed the run; watermark changed to processed files; two-delivery test added (decision 12) | R2 | Done |
| Bug | Fee reversals counted as product cancellations | 1,190 reversed fees moved to other charges; cancellation rate corrected; unit test added (decision 14) | R5 | Done |

## Data quality and governance

Checks that stop bad data before it reaches reports, and a catalogue people can read.

| Type | Story | Acceptance criteria | Req | Status |
|---|---|---|---|---|
| Story | Quality gate | 25 checks (22 blocking); a blocking failure stops the run before publishing | R7 | Done |
| Story | Table and column descriptions in Unity Catalog | Every Silver and Gold table and column has a plain-English comment | R8 | Done |
| Story | CI on GitHub | Lint and tests run on every push | R7 | Done |

## Documentation and handover

Docs that stay current and let someone new run the project.

| Type | Story | Acceptance criteria | Req | Status |
|---|---|---|---|---|
| Story | Runbook and design decisions | Someone new can deploy and run from the README and runbook | All | Done |
| Story | Publish data dictionary to Confluence | Page rebuilt after each run with a new version | R8 | Done |
| Story | README with screenshots and results | Architecture, results and screenshots; repo made public | All | To Do |
| Story | Deploy from GitHub with a service principal | CD deploys and runs the job without a personal login | R9 | To Do |

## Insights and reporting

Answers the business can act on, built on the Gold tables.

| Type | Story | Acceptance criteria | Req | Status |
|---|---|---|---|---|
| Story | Business insights write-up | Customer and product concentration, seasonality and cancellations, each with a CAD value | Stakeholders | Done |
| Story | Cost and speed per run | Azure cost and minutes per monthly delivery measured | R10 | To Do |
| Story | Monthly revenue forecast | Forecast mart with error % on held-out months | Stakeholders | Done |
| Story | Power BI report on the star schema | Revenue, customer segments, retention and products pages | R6 | To Do |
