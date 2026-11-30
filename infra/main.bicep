// Azure resources that sit around the Fabric tenant for ALSA (fictitious).
// Deployed per environment:  az deployment group create -g rg-alsa-data-<env> -f infra/main.bicep -p env=<env>
// Fabric workspaces, lakehouses and items are deployed separately by fabric-cicd (see azure-pipelines/cd.yml).

@allowed(['dev', 'test', 'prod'])
param env string
param location string = 'uksouth'                 // UK data residency
@description('Entra object ids of Fabric capacity administrators (security group).')
param capacityAdmins array
@description('Object id of the Fabric workspace identity that reads secrets.')
param workspaceIdentityObjectId string

var sku = { dev: 'F8', test: 'F16', prod: 'F64' }[env]
var tags = { system: 'alsa-data-platform', environment: env, classification: 'OFFICIAL-SENSITIVE', owner: 'data-platform-team' }

resource capacity 'Microsoft.Fabric/capacities@2023-11-01' = {
  name: 'fcalsa${env}'
  location: location
  tags: tags
  sku: { name: sku, tier: 'Fabric' }
  properties: { administration: { members: capacityAdmins } }
}

resource law 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: 'law-alsa-data-${env}'
  location: location
  tags: tags
  properties: { retentionInDays: env == 'prod' ? 365 : 30, sku: { name: 'PerGB2018' } }
}

resource kv 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: 'kv-alsa-data-${env}'
  location: location
  tags: tags
  properties: {
    tenantId: subscription().tenantId
    sku: { family: 'A', name: 'standard' }
    enableRbacAuthorization: true
    enablePurgeProtection: true
    softDeleteRetentionInDays: 90
    publicNetworkAccess: env == 'prod' ? 'Disabled' : 'Enabled'   // prod via private endpoint + Fabric managed PE
    networkAcls: { defaultAction: env == 'prod' ? 'Deny' : 'Allow', bypass: 'AzureServices' }
  }
}

// Key Vault Secrets User for the Fabric workspace identity (read-only, secrets only)
resource kvSecretsUser 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: kv
  name: guid(kv.id, workspaceIdentityObjectId, 'kv-secrets-user')
  properties: {
    principalId: workspaceIdentityObjectId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', '4633458b-17de-408a-b874-0445c86b69e6')
  }
}

resource ehns 'Microsoft.EventHub/namespaces@2024-01-01' = {
  name: 'evhns-alsa-${env}'
  location: location
  tags: tags
  sku: { name: 'Standard', tier: 'Standard', capacity: env == 'prod' ? 2 : 1 }
  properties: { disableLocalAuth: false, minimumTlsVersion: '1.2', isAutoInflateEnabled: env == 'prod', maximumThroughputUnits: env == 'prod' ? 6 : 0 }
}

resource hubAssets 'Microsoft.EventHub/namespaces/eventhubs@2024-01-01' = {
  parent: ehns
  name: 'eh-asset-movements'
  properties: { partitionCount: 8, messageRetentionInDays: 7 }
}

resource hubDataverse 'Microsoft.EventHub/namespaces/eventhubs@2024-01-01' = {
  parent: ehns
  name: 'eh-dataverse-business-events'     // Dataverse service endpoint (plugin registration) target
  properties: { partitionCount: 4, messageRetentionInDays: 7 }
}

resource cgFabric 'Microsoft.EventHub/namespaces/eventhubs/consumergroups@2024-01-01' = {
  parent: hubAssets
  name: 'fabric-eventstream'
}

resource listenRule 'Microsoft.EventHub/namespaces/eventhubs/authorizationRules@2024-01-01' = {
  parent: hubAssets
  name: 'fabric-listen'
  properties: { rights: ['Listen'] }
}

resource ehDiag 'Microsoft.Insights/diagnosticSettings@2021-05-01-preview' = {
  scope: ehns
  name: 'to-law'
  properties: {
    workspaceId: law.id
    logs: [ { categoryGroup: 'allLogs', enabled: true } ]
    metrics: [ { category: 'AllMetrics', enabled: true } ]
  }
}

resource kvDiag 'Microsoft.Insights/diagnosticSettings@2021-05-01-preview' = {
  scope: kv
  name: 'to-law'
  properties: {
    workspaceId: law.id
    logs: [ { categoryGroup: 'audit', enabled: true } ]
  }
}

output capacityName string = capacity.name
output keyVaultUri string = kv.properties.vaultUri
output eventHubNamespace string = ehns.name
