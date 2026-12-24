// Everything the project needs in Azure, in one resource group:
//   ADLS Gen2 storage (legacy, landing and lake containers)
//   Azure Databricks workspace + Access Connector (managed identity for Unity Catalog)
//   Azure Data Factory with the copy pipeline legacy -> landing
//   A monthly budget alert so a student subscription cannot overspend
//   Monitoring: email alert when a Data Factory pipeline run fails
//
// Deploy:  az deployment group create -g <rg> -f infra/main.bicep -p prefix=<short-name> alertEmail=<you@example.com>

@description('Short lowercase name used in every resource name, 3 to 11 letters/numbers.')
@minLength(3)
@maxLength(11)
param prefix string

param location string = resourceGroup().location

@description('Where budget alerts are sent.')
param alertEmail string

@description('Monthly budget in the subscription currency.')
param monthlyBudget int = 20

@description('First day of the current month, yyyy-MM-01. Budgets must start on the 1st.')
param budgetStart string = '${utcNow('yyyy-MM')}-01'

var storageName = toLower('${prefix}lake${uniqueString(resourceGroup().id)}')
var blobContributor = 'ba92f5b4-2d11-453d-a403-e96b0029c9fe' // Storage Blob Data Contributor
var tags = { project: 'retail-lakehouse' }

// ---------------------------------------------------------------- Storage

resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: take(storageName, 24)
  location: location
  tags: tags
  sku: { name: 'Standard_LRS' }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true            // hierarchical namespace = ADLS Gen2
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    supportsHttpsTrafficOnly: true
  }
}

resource blob 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
}

resource containers 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = [for c in ['legacy', 'landing', 'lake']: {
  parent: blob
  name: c
}]

// ---------------------------------------------------------------- Databricks

resource connector 'Microsoft.Databricks/accessConnectors@2024-05-01' = {
  name: '${prefix}-dbx-connector'
  location: location
  tags: tags
  identity: { type: 'SystemAssigned' }
  properties: {}
}

resource connectorRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, connector.id, blobContributor)
  properties: {
    principalId: connector.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', blobContributor)
  }
}

resource workspace 'Microsoft.Databricks/workspaces@2024-05-01' = {
  name: '${prefix}-dbx'
  location: location
  tags: tags
  sku: { name: 'premium' }        // Unity Catalog needs premium; new workspaces get a 14-day trial
  properties: {
    managedResourceGroupId: subscriptionResourceId('Microsoft.Resources/resourceGroups', '${resourceGroup().name}-dbx-managed')
  }
}

// ---------------------------------------------------------------- Data Factory

resource adf 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: '${prefix}-adf-${uniqueString(resourceGroup().id)}'
  location: location
  tags: tags
  identity: { type: 'SystemAssigned' }
}

resource adfRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, adf.id, blobContributor)
  properties: {
    principalId: adf.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', blobContributor)
  }
}

resource lakeLink 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: adf
  name: 'ls_adls'
  properties: {
    type: 'AzureBlobFS'
    typeProperties: { url: storage.properties.primaryEndpoints.dfs }   // authenticates with the factory's managed identity
  }
}

resource dsLegacy 'Microsoft.DataFactory/factories/datasets@2018-06-01' = {
  parent: adf
  name: 'ds_legacy_files'
  properties: {
    type: 'Binary'
    linkedServiceName: { referenceName: lakeLink.name, type: 'LinkedServiceReference' }
    typeProperties: { location: { type: 'AzureBlobFSLocation', fileSystem: 'legacy' } }
  }
}

resource dsLanding 'Microsoft.DataFactory/factories/datasets@2018-06-01' = {
  parent: adf
  name: 'ds_landing_sales'
  properties: {
    type: 'Binary'
    linkedServiceName: { referenceName: lakeLink.name, type: 'LinkedServiceReference' }
    typeProperties: { location: { type: 'AzureBlobFSLocation', fileSystem: 'landing', folderPath: 'sales' } }
  }
}

// Copies legacy export files that changed since the last run into landing/sales,
// keeping the folder structure. Databricks picks them up from there.
resource pipeline 'Microsoft.DataFactory/factories/pipelines@2018-06-01' = {
  parent: adf
  name: 'pl_ingest_legacy_sales'
  properties: {
    description: 'Migrate legacy sales export files into the lakehouse landing zone.'
    parameters: {
      modifiedAfter: { type: 'string', defaultValue: '1900-01-01T00:00:00Z' }
    }
    activities: [
      {
        name: 'CopyLegacyToLanding'
        type: 'Copy'
        policy: { retry: 2, retryIntervalInSeconds: 60, timeout: '0.01:00:00' }
        inputs: [ { referenceName: dsLegacy.name, type: 'DatasetReference' } ]
        outputs: [ { referenceName: dsLanding.name, type: 'DatasetReference' } ]
        typeProperties: {
          source: {
            type: 'BinarySource'
            storeSettings: {
              type: 'AzureBlobFSReadSettings'
              recursive: true
              wildcardFileName: '*.csv'
              modifiedDatetimeStart: { value: '@pipeline().parameters.modifiedAfter', type: 'Expression' }
            }
          }
          sink: {
            type: 'BinarySink'
            storeSettings: { type: 'AzureBlobFSWriteSettings', copyBehavior: 'PreserveHierarchy' }
          }
        }
      }
    ]
  }
}

// Daily tumbling-window trigger: each run copies only files changed during its
// window (modifiedAfter = window start), so a missed day is caught up in order.
// Created stopped; start it with:
//   az datafactory trigger start -g <rg> --factory-name <adf> -n tr_daily_legacy_sales
resource dailyTrigger 'Microsoft.DataFactory/factories/triggers@2018-06-01' = {
  parent: adf
  name: 'tr_daily_legacy_sales'
  properties: {
    type: 'TumblingWindowTrigger'
    typeProperties: {
      frequency: 'Hour'
      interval: 24
      startTime: '${budgetStart}T06:00:00Z'
      maxConcurrency: 1
      retryPolicy: { count: 2, intervalInSeconds: 300 }
    }
    pipeline: {
      pipelineReference: { referenceName: pipeline.name, type: 'PipelineReference' }
      parameters: { modifiedAfter: '@trigger().outputs.windowStartTime' }
    }
  }
}

// ---------------------------------------------------------------- Monitoring

resource alerts 'Microsoft.Insights/actionGroups@2023-01-01' = {
  name: '${prefix}-alerts'
  location: 'global'
  tags: tags
  properties: {
    groupShortName: take('${prefix}alert', 12)
    enabled: true
    emailReceivers: [ { name: 'owner', emailAddress: alertEmail, useCommonAlertSchema: true } ]
  }
}

resource adfFailed 'Microsoft.Insights/metricAlerts@2018-03-01' = {
  name: '${prefix}-adf-pipeline-failed'
  location: 'global'
  tags: tags
  properties: {
    description: 'A Data Factory pipeline run failed.'
    severity: 2
    enabled: true
    scopes: [ adf.id ]
    evaluationFrequency: 'PT5M'
    windowSize: 'PT5M'
    criteria: {
      'odata.type': 'Microsoft.Azure.Monitor.SingleResourceMultipleMetricCriteria'
      allOf: [
        {
          name: 'failed_runs'
          criterionType: 'StaticThresholdCriterion'
          metricName: 'PipelineFailedRuns'
          metricNamespace: 'Microsoft.DataFactory/factories'
          operator: 'GreaterThan'
          threshold: 0
          timeAggregation: 'Total'
        }
      ]
    }
    actions: [ { actionGroupId: alerts.id } ]
  }
}

// ---------------------------------------------------------------- Budget

resource budget 'Microsoft.Consumption/budgets@2023-11-01' = {
  name: '${prefix}-monthly-budget'
  properties: {
    category: 'Cost'
    amount: monthlyBudget
    timeGrain: 'Monthly'
    timePeriod: { startDate: budgetStart }
    notifications: {
      half: { enabled: true, operator: 'GreaterThan', threshold: 50, contactEmails: [ alertEmail ] }
      most: { enabled: true, operator: 'GreaterThan', threshold: 80, contactEmails: [ alertEmail ] }
      forecast: { enabled: true, operator: 'GreaterThan', threshold: 100, thresholdType: 'Forecasted', contactEmails: [ alertEmail ] }
    }
  }
}

output storageAccount string = storage.name
output databricksUrl string = 'https://${workspace.properties.workspaceUrl}'
output accessConnectorId string = connector.id
output dataFactory string = adf.name
