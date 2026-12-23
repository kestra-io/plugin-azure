# How to use the Azure plugin

Tasks support service principal, certificate, federated token, `DefaultAzureCredential`, shared key, and SAS token authentication depending on the service.

## Authentication

All tasks must be authenticated for the Azure Platform. Multiple authentication methods are supported:

### 1. Service Principal with Client Secret
You can set the following task properties:
- `tenantId`: Directory (tenant) ID of the Azure Active Directory instance.
- `clientId`: Application (client) ID of your service principal.
- `clientSecret`: Secret associated with your service principal.

This is a common method for server-to-server authentication and recommended for automation scenarios. This is best used with [secrets](https://kestra.io/docs/concepts/secret) to avoid exposing credentials in plain text.

### 2. Service Principal with Certificate
Alternatively, you can use a PEM certificate for authentication by specifying:
- `tenantId`
- `clientId`
- `pemCertificate`: PEM-formatted certificate content.

This method is preferred over client secrets when enhanced security and certificate lifecycle management are required.

### 3. Workload Identity Federation
Instead of a long-lived secret, you can exchange a short-lived OIDC token from an external identity provider (GitHub Actions, GitLab, Kubernetes or any other IdP) for an Entra access token:
- `tenantId`
- `clientId`
- `federatedToken`: OIDC token issued by the external identity provider.

Configure a [federated identity credential](https://learn.microsoft.com/en-us/entra/workload-id/workload-identity-federation) on the app registration or user-assigned managed identity, with the audience `api://AzureADTokenExchange`. It is used only when neither `clientSecret` nor `pemCertificate` is set. Not supported by the `storage.blob`, `storage.adls`, `storage.table` and `eventhubs` packages.

In tasks, use `{{ oidcToken(audience='api://AzureADTokenExchange') }}` (Kestra Enterprise 2.1+). The token is rendered again on each refresh, so long-running tasks keep working. `oidcToken()` is not available in triggers, which need a token rotated outside Kestra, for example a secret. In `horizondb` the resulting Entra token is used as the database password, so `username` must be the Entra principal name. There, unless `useEntraId` is true, `federatedToken` wins over `clientSecret`.

### 4. Default Azure Credentials
If no client secret, certificate or federated token is defined, the [DefaultAzureCredential](https://learn.microsoft.com/en-us/java/api/overview/azure/identity-readme?view=azure-java-stable#defaultazurecredential) chain will be used. This includes:
- Environment variables (`AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, etc.).
- Managed identity for Azure resources (if the task is running on an Azure VM, App Service, etc.).
- Azure CLI logged-in user.
- Visual Studio Code or Azure Developer CLI credentials.

> ⚠️ In all cases, specifying `tenantId` is **required**.

### 5. SAS Token or Shared Key Authentication
Some Azure services support alternate authentication modes:
- **Shared Key**: use `sharedKeyAccountName` and `sharedKeyAccountAccessKey` for services like Azure Storage.
- **SAS Token**: use `sasToken` for temporary delegated access to resources.

These can also be stored as [secrets](https://kestra.io/docs/concepts/secret).

## Common properties

Most tasks require an `endpoint` property pointing to the Azure service endpoint (e.g., a Blob storage URL). Some tasks accept a `scopes` property to override the default OAuth scope (`https://management.azure.com/.default`).

### Proxy

Every task and trigger, except `cli.AzCLI` (set `HTTPS_PROXY` through `env`) and `horizondb` (PostgreSQL over TCP), accepts an optional `proxy` (`type`, `address`, `port`, `username`, `password`). It applies to every client and token call the task makes. When `proxy` is unset or its `type` is `DIRECT`, the connection is direct.

- `type` must be `HTTP` or `SOCKS`. Cosmos DB, Service Bus and Event Hubs only support `HTTP`.
- Cosmos DB switches to gateway mode when a proxy is set, because direct (TCP) mode bypasses the proxy.
- Service Bus and Event Hubs then use AMQP over WebSockets, so the proxy must allow `CONNECT` to the namespace on port 443.
- A refused proxy password fails the task at once with a message naming `proxy.username` and `proxy.password`.

## Tasks

Tasks span the most commonly used Azure services. The `storage.blob` and `storage.adls` packages cover uploads, downloads, copies, deletions, and file-arrival triggers for Blob Storage and ADLS Gen2. For messaging, `eventhubs` and `servicebus` each offer produce, consume, a polling `Trigger`, and a `RealtimeTrigger` — use `Trigger` for batch processing on a schedule and `RealtimeTrigger` for per-message executions.

For data and compute, `datafactory` triggers pipeline runs, `synapse.SparkBatchJobCreate` submits Spark jobs, and `batch` manages HPC pools and jobs. `storage.cosmosdb` and `storage.table` cover NoSQL reads and writes, and `function.HttpFunction` invokes Azure Functions. For observability, the `monitoring` package queries Azure Monitor metrics (`Query`), pushes custom metrics (`Push`), and can trigger flows when a metric query returns data (`Trigger`), while `streamanalytics.GetJob` retrieves the details of an Azure Stream Analytics job. Use `cli.AzCLI` for operations not covered by a dedicated task.

## Azure HorizonDB

`horizondb` connects to Azure HorizonDB, Microsoft's managed PostgreSQL-compatible service, over the standard PostgreSQL JDBC driver. Each task and trigger takes `host`, `port`, `database`, and either a `username`/`password` pair or `useEntraId: true`, which authenticates via the Azure Identity Extensions JDBC plugin rather than the Service Principal flow described above for the rest of this plugin. With `useEntraId: true` and no further properties set, it falls back to whatever `DefaultAzureCredential` resolves on the worker (managed identity, environment variables, Azure CLI login, etc.); set `tenantId`/`clientId`/`clientSecret` alongside it to authenticate as a specific service principal instead — the same three properties used for that purpose on `monitoring.Trigger` and the `servicebus` tasks. Connections default to `sslmode=require`; set `ssl: false` only for local, non-TLS development.

The `horizondb.durable` tasks and trigger wrap `pg_durable`, Microsoft's open-source durable-execution PostgreSQL extension that HorizonDB ships with. `pg_durable`'s `df.*` SQL function surface (`df.start`, `df.cancel`, `df.signal`, `df.status`, `df.result`, `df.list_instances`, and more) is publicly documented and independently verifiable at:
- Extension source and user guide: https://github.com/microsoft/pg_durable (see `USER_GUIDE.md`, in particular the "Quick Reference Card" and "Monitoring" sections for exact function signatures)
- HorizonDB-specific docs: https://learn.microsoft.com/en-us/azure/horizondb/development/durable-functions

- `horizondb.Query` / `horizondb.Queries` run one or more SQL statements, with `fetchType` controlling whether results are returned inline (`FETCH`, `FETCH_ONE`), streamed to internal storage (`STORE`), or discarded (`NONE`).
- `horizondb.durable.Start`, `Cancel`, `Signal`, `GetStatus`, and `ListInstances` manage `pg_durable` durable function instances directly from SQL (`df.start(func, label, database)`, `df.cancel(id, reason)`, `df.signal(id, name, data)`, `df.status`/`df.result`, and `df.list_instances(status, limit)`).
- `horizondb.durable.Trigger` polls `df.list_instances(status)` and starts an execution the first time an instance newly reaches a target status, without refiring for instances that remain in that status.
## Logic Apps

The `logicapps` package provides tasks and triggers for Azure Logic Apps workflows:
- `logicapps.Run` - trigger a workflow's trigger (e.g. `manual`) and return the run id / status.
- `logicapps.List` - list workflows in a resource group.
- `logicapps.ListRuns` - list recent workflow runs with optional status filtering.
- `logicapps.Get` - retrieve workflow metadata.
- `logicapps.GetRun` - retrieve a specific workflow run's details (status, outputs, errors).
- `logicapps.Trigger` - stateful polling trigger that starts Kestra executions for newly observed workflow runs matching configured statuses.

These support service principal and certificate authentication consistent with other Azure tasks. Use the `statusFilter` or `statuses` properties to scope runs, and the `Trigger` provides deduplication and state TTL controls.


## Azure AI Foundry

The `aifoundry` package provides tasks and a trigger for interacting with Azure AI Foundry:

- `aifoundry.ChatCompletion` - Call a deployed model for chat completions.
- `aifoundry.Embeddings` - Generate vector embeddings from text input.
- `aifoundry.RunAgent` - Create and run an Azure AI Foundry agent, returning the conversation result.
- `aifoundry.CreateEvaluation` - Submit a new evaluation job using a dataset and a set of evaluators.
- `aifoundry.GetDeployment` - Retrieve deployment status and configuration.
- `aifoundry.Trigger` - Poll Azure AI Foundry for newly completed evaluations and fire an execution. Use the `statuses` and `maxEvaluations` properties to scope evaluations; the trigger provides deduplication and state TTL controls.

### Authentication for Azure AI Foundry

- Tasks like `ChatCompletion` and `Embeddings` support API-key authentication (via the `apiKey` property) or Entra ID (`DefaultAzureCredential`).
- Tasks that use the Azure AI Projects SDK (like `RunAgent`, `CreateEvaluation`, `GetDeployment`, and `Trigger`) **require** Entra ID (`DefaultAzureCredential`) as API keys are not supported by the underlying client. Do not provide the `apiKey` property when using these tasks.

## Azure Machine Learning

The `ml` package provides tasks and a trigger for Azure Machine Learning, using service principal or certificate authentication (`tenantId`/`clientId`/`clientSecret`/`pemCertificate`) as described above, plus `subscriptionId`, `resourceGroupName` and `workspaceName` to locate the workspace.

- `ml.SubmitCommandJob` - submit a single command job (e.g. a training script) to a compute cluster or instance; waits for completion by default and exposes MLflow-backed `metrics` as outputs. Killing the Kestra execution cancels the underlying Azure ML job.
- `ml.SubmitPipelineJob` - submit a multi-step pipeline job from a raw `jobs` graph, following the same wait/cancel/kill semantics as `SubmitCommandJob`.
- `ml.GetJob` - read a job's status, MLflow-backed metrics, and named outputs.
- `ml.CancelJob` - request cancellation of a job and, by default, wait until it is actually in a terminal state (cancellation is asynchronous in Azure ML).
- `ml.RegisterModel` - register a model version from a job output, a file in Kestra's internal storage, or an existing datastore URI.
- `ml.GetModel` / `ml.ListModelVersions` - retrieve a specific (or `latest`) model version, or list every version of a model.
- `ml.DownloadModel` - download a model's artifact(s) to Kestra's internal storage, packaging multi-file models into a single ZIP archive.
- `ml.CreateDataAsset` / `ml.ListDataVersions` - register a `URI_FILE`, `URI_FOLDER` or `MLTABLE` data asset version, or list every version of one.
- `ml.ScaleCluster` - update the min/max node autoscale settings of a compute cluster.
- `ml.StartComputeInstance` / `ml.StopComputeInstance` - start or stop a compute instance, waiting by default until it reaches the target state; a no-op when already there.
- `ml.NewModelVersionTrigger` - polling trigger that fires when a model's latest version changes, with the same deduplication/state conventions as the other Azure polling triggers in this plugin.

Model and data asset versions are immutable in Azure ML: leave `version` unset on `RegisterModel`/`CreateDataAsset` to auto-increment from the asset's current latest version, or set it explicitly and expect a clear error on a 409 conflict rather than a silent overwrite.


Job metrics are logged through MLflow rather than exposed by the Azure Resource Manager control-plane API used for everything else in this package. `GetJob` and `SubmitCommandJob` read the workspace's MLflow tracking URI and call its REST API directly with the same Azure AD credentials; if that call fails (e.g. the service principal lacks the required scope), `metrics` comes back empty and a warning is logged instead of failing the task.

## Azure DevOps Pipelines

The `devops.pipelines` package provides tasks and a trigger for managing and orchestrating Azure DevOps Pipelines:

- `devops.pipelines.Run` - Trigger a pipeline run, optionally wait for completion with polling, and cancel on execution kill or timeout.
- `devops.pipelines.Cancel` - Cancel an active pipeline run.
- `devops.pipelines.GetRun` - Fetch the details and status of a specific pipeline run.
- `devops.pipelines.ListRuns` - List pipeline runs with optional top and status filtering.
- `devops.pipelines.Create` - Create a new pipeline definition.
- `devops.pipelines.Get` - Retrieve pipeline definition metadata.
- `devops.pipelines.List` - List pipeline definitions within a project.
- `devops.pipelines.Trigger` - Polling trigger that fires when new pipeline runs are detected.

### Authentication for Azure DevOps Pipelines
Azure DevOps tasks support two authentication modes:
- **Personal Access Token (PAT)**: Provide `personalAccessToken` with `Build: Read & execute` scope (supported for both Azure DevOps Services and Azure DevOps Server).
- **Entra ID / Microsoft Identity**: For Azure DevOps Services (`dev.azure.com`), provide Service Principal credentials (`tenantId`, `clientId`, and `clientSecret` or `pemCertificate`), or leverage Managed Identity / `DefaultAzureCredential`. Note: Entra ID bearer tokens are not accepted by on-premises Azure DevOps Server.

## Microsoft Sentinel

The `sentinel` package integrates Microsoft Sentinel incident response with Kestra. Incident and comment operations use the Azure Resource Manager SecurityInsights REST API version `2024-09-01`; KQL uses the Azure Monitor Logs SDK.

### Authentication and workspace identifiers

Use the Azure identity properties described above. Incident tasks and `Trigger` require `subscriptionId`, `resourceGroup`, and `workspaceName` (the ARM resource name of the Sentinel-enabled Log Analytics workspace). `Query` instead requires `workspaceId`, the Log Analytics workspace/customer GUID; an ARM resource ID or workspace name is not interchangeable with this GUID.

Grant the identity [Microsoft Sentinel Reader](https://learn.microsoft.com/en-us/azure/sentinel/roles) access for incident reads and polling, and Microsoft Sentinel Responder access for incident updates and comment creation, scoped to the dedicated resource group, or to both the workspace and its SecurityInsights solution resource. Log queries require workspace query access, for example [Log Analytics Reader](https://learn.microsoft.com/en-us/azure/azure-monitor/logs/manage-access). ARM operations request `<armEndpoint>/.default` (`https://management.azure.com/.default` by default); the Logs SDK uses the Log Analytics audience.

The tasks target Azure's public cloud by default. For sovereign clouds, set `armEndpoint` on the incident tasks and `Trigger` (default `https://management.azure.com`, for example `https://management.usgovcloudapi.net`) and `logAnalyticsEndpoint` on `Query` (default `https://api.loganalytics.io`, for example `https://api.loganalytics.us`). Microsoft Entra sign-in uses the public authority by default; set the `AZURE_AUTHORITY_HOST` environment variable on the worker (for example `https://login.microsoftonline.us` or `https://login.chinacloudapi.cn`) to sign in against a sovereign cloud. This setting applies to every Azure task on that worker.

### Tasks and results

- `ListIncidents` combines an optional raw OData `filter` with severity and status filters using parenthesized AND groups, orders by modification time descending, and follows every page. `top` is a page size (default 100, range 1–1000), not a total result limit. `severities` (`High`, `Medium`, `Low`, `Informational`) and `statuses` (`New`, `Active`, `Closed`) are enums, so invalid values are rejected when the flow is validated.
- `GetIncident` returns `incident`; set `includeAlerts: true` to also fetch `alerts` using the incident's POST alerts endpoint.
- `UpdateIncident` reads the current incident before updating it with its existing ETag. Omitted fields are retained. Use `incidentDescription` to change the incident description; `description` remains Kestra task documentation. Supplying `ownerEmail` or `ownerObjectId` replaces the owner with only the supplied fields. Use `ownerObjectId` for the most reliable assignment. Supplied labels replace user labels while retaining system labels; an empty list removes user labels. `status` (`New`, `Active`, `Closed`), `severity` (`High`, `Medium`, `Low`, `Informational`), `classification` (`Undetermined`, `TruePositive`, `BenignPositive`, `FalsePositive`) and `classificationReason` (`SuspiciousActivity`, `SuspiciousButExpected`, `IncorrectAlertLogic`, `InaccurateData`) are enums that use the Azure API values verbatim. Classification values are never inferred. Concurrency conflicts fail the task so a workflow can explicitly decide whether to retry against the new state.
- `ListComments` returns all pages in `comments`, plus `count`.
- `AddComment` generates a UUID and creates a comment, returning `commentId` and `createdTimeUtc`. Retrying this task can create another comment.
- `Query` executes KQL against `workspaceId`. Its lookback `timespan` defaults to `P1D`, and `serverTimeout` defaults to `PT3M`; `timespan` must be positive and `serverTimeout` must be between `PT1S` and `PT10M`. The inherited `timeout` independently controls Kestra task execution. Outputs include column names/types and normalized row values from the primary result table. Partial-query errors fail the task instead of returning incomplete success.

`ListIncidents` and `Query` both default to `fetchType: STORE` and always return `count`:

| Fetch type | ListIncidents output | Query output |
| --- | --- | --- |
| `STORE` | `uri` to ION incident records | `uri` to ION row records |
| `FETCH` | `incidents` | `rows` |
| `FETCH_ONE` | `incident` | `row` |

`FETCH_ONE` returns a count of zero or one. Other fetch modes are rejected. STORE writes incident pages incrementally; inline FETCH results accumulate in memory. The Logs SDK can materialize a query response even with STORE. Use KQL limits and narrow filters for large workspaces.

### Incident polling

`sentinel.Trigger` polls every minute by default and emits one execution containing `incidents` and `count` for each nonempty batch. The first poll emits matching incidents modified within `initialLookback` (default `P1D`). Each execution contains at most `maxIncidents` fresh incidents (default 100), fetched in ascending modification order. `top` and `maxIncidents` must be between 1 and 1000. Additional incidents remain eligible for subsequent polls; `top` controls page size, not the batch limit. `count` is a number, like the task outputs. Existing watermarks take precedence over `initialLookback`.

State is persisted in namespace KV under `sentinel_watermark_<flowId.length()>_<flowId>_<triggerId>`. It contains the maximum emitted modification timestamp and incident/version identities at that timestamp. Later polls use `lastModifiedTimeUtc >= watermark`, suppress unchanged boundary records using the incident identity, modification time, and ETag, and keep distinct equal-timestamp incidents eligible across pages and restarts. All pages fetched for a batch must succeed before state advances. Unchanged boundary records do not count toward `maxIncidents`, so scanning a timestamp shared by many incidents may require additional pages. Empty polls retain the last watermark; failed requests do not advance it, and wall-clock time is never used as a replacement watermark.

The execution is constructed before successful poll state is saved. Polling observes the incident state returned by Azure: it cannot guarantee exactly-once execution delivery or capture every intermediate edit between polls. Keep downstream actions idempotent. Changing filters or workspace coordinates on an existing trigger retains its state; use a new trigger ID or deliberately remove its KV key to start again with the configured `initialLookback`.

## Azure Resources

`resource.Fetch` inventories Azure resources with Azure Resource Graph (KQL on the `resources` and `resourcecontainers` tables) and writes one Ion record per resource or resource group to internal storage, in the format shared with the AWS and GCP resource `Fetch` tasks.

- Authentication: any of the methods above. The identity needs the `Reader` role on every subscription to fetch.
- `subscriptionIds`: one scope per subscription, each with its own `COMPLETE`, `PARTIAL` or `FAILED` status and error in the `scopes` output. When empty, the subscriptions the identity can read are listed first and each becomes its own scope.
- Filters: `includeTypes` and `excludeTypes` (case-insensitive `*` and `?` globs on types such as `microsoft.storage/storageaccounts`), `labels`, `excludeLabels` (tags), `includeDefaults` and `maxResults`. Exact `includeTypes` are pushed to the query only when every entry is exact. Filtered resources are kept as ID-only rows with `excluded: true`.
- Defaults (excluded unless `includeDefaults: true`): the `NetworkWatcherRG` resource group and `NetworkWatcher_*` network watchers, `DefaultResourceGroup-*` resource groups, and resource groups with `managedBy` set (for example AKS `MC_*` and Databricks managed groups). Only the group rows are defaults, the resources inside these groups are written as usual.
- `complete: false` means a subscription failed or `maxResults` cut the fetch: a missing resource may still exist. Resource Graph throttles per user: the SDK retries up to 3 times with exponential backoff, using `Retry-After` when Azure sends it, so split large tenants with `subscriptionIds`.
- Only the top-level `id` and `type` are lowercased. Resource IDs inside `properties` keep Azure's casing. Databases of PostgreSQL and MySQL flexible servers are not in Resource Graph and are not returned.
