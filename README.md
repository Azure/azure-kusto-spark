<p align="center">
  <img src="kusto_spark.png" alt="Azure Data Explorer + Apache Spark Connector" width="270"/>
</p>

# Azure Data Explorer Connector for Apache Spark
  
master: [![Build](https://github.com/Azure/azure-kusto-spark/actions/workflows/build.yml/badge.svg?branch=master)](https://github.com/Azure/azure-kusto-spark/actions/workflows/build.yml)

This library contains the source code for Azure Data Explorer Data Source and Data Sink Connector for Apache Spark.

Azure Data Explorer (A.K.A. [Kusto](https://azure.microsoft.com/services/data-explorer/)) is a lightning-fast indexing and querying service. 

[Spark](https://spark.apache.org/) is a unified analytics engine for large-scale data processing.

Making Azure Data Explorer and Spark work together enables building fast and scalable applications, targeting a variety of Machine Learning, Extract-Transform-Load, Log Analytics and other data-driven scenarios.

This connector works with the following spark environments:
[Azure Databricks](https://azure.microsoft.com/products/databricks),
[Azure Synapse Data Explorer](https://docs.microsoft.com/azure/synapse-analytics/data-explorer/data-explorer-overview) and
[Real time analytics in Fabric](https://learn.microsoft.com/fabric/real-time-analytics/overview)

## Changelog

**Breaking changes in versions 5.2.x** - From these versions, the published packages are shaded and packaged as a self contained jar. This is to avoid issues with common OSS libraries, spark runtimes and/or application dependencies.

For major changes from previous releases, please refer to [Releases](https://github.com/Azure/azure-kusto-spark/releases).
For known or new issues, please refer to the [issues](https://github.com/Azure/azure-kusto-spark/issues) section.
> Note: Use the 4.x series only if you are using JDK 11. Versions 3.x and 5.x will work with JDK8 and all versions up
From versions 5.2.0 and up, the connector is packaged as an uber jar to avoid conflicts with other jars that are added as part of the spark job definitions.

## Usage

### Opt-in ingest-v2 writes

Set `useIngestV2=true` to use the ingest-v2 SDK with transactional, queued, or
managed-streaming writes. The existing table creation, schema adjustment, staging
mapping, and asynchronous-write options still apply. Only transactional writes
collect and await operation status; every submitted blob must succeed before
extents are moved. Empty writes do not move extents. `pollingOnDriver` controls
both polling and moving; its default runs these steps in Spark executor jobs.
CSV and Parquet requests contain at most 20 blobs, or the service-advertised
maximum when lower. Reading that limit is bounded by the write timeout and a
30-second configuration timeout.

CSV writes preserve inline connector-generated mappings, mapping references,
tags, creation time, and batching options. Full CSV blobs skip service batching
unless `disableFlushImmediately` is set; the final remainder uses the user's
flush setting. Native/unsupported inline mappings, conflicting mappings,
unsupported authentication (including user-prompt authentication),
`ensureNoDuplicatedBlobs`, and custom streaming ingestion URLs select the
existing ingestion path before staging or submission. This preserves legacy
mapping, authentication, separate engine/DM endpoint, and retry-tag behavior.
Parquet does not silently downgrade to CSV: CSV mappings and incompatible
options are rejected before ingestion.
Parquet is written with Spark's file writer, so its staging container's SAS
token must allow read, write, list and delete (`sp` containing `r`, `w`, `l`,
`d`). Service-provided staging containers with write-only tokens (as observed on a
Fabric Eventhouse) are rejected before any table is created; use CSV, or
set `kustoIngestionStorageContainer` (a JSON array of `IngestionStorageParameters`,
see [KustoSink.md](docs/KustoSink.md)) with a `sas` that grants these permissions.
Parquet writes use a fresh, non-overwriting staging directory per attempt and
per-write storage credentials. Failed workers do not drop user-provided staging
tables; early planning or client-initialization failures also clean up only
connector-owned staging. Asynchronous writes inherit the caller's Spark job
group, scheduler pool, custom local properties, and context classloader.
Asynchronous failures are logged, not returned to the already-returned caller.
Synchronous finalization has one caller-visible timeout across polling and
moving. A timeout does not cancel an in-flight commit: the outcome can be
uncertain, and background finalization retains staging cleanup ownership.
Even a timeout during polling may be followed by a background move and commit.
Do not retry without checking the destination. Cleanup failures are suppressed
on the original finalization failure rather than replacing it.
Polling cancellation is terminal and never retries the write through the
existing path. A failure or cancellation after move dispatch preserves staging
and reports an uncertain commit; do not blindly retry it. Job-group attribution
does not imply that plain `cancelJobGroup` cancels jobs submitted later.

### Linking 

Starting version 2.3.0, we introduce new artifact Ids: `kusto-spark_3.x_2.12` targeting Spark 3.x and Scala 2.12 
and `kusto-spark_2.4_2.11` targeting Spark 2.4.x and scala 2.11. The latter is built from branch "2.4".
For Scala/Java applications using Maven project definitions, 
link your application with the artifact below to use the Azure Data Explorer Connector for Spark. 
> Note: Versions prior to 2.5.1 can no longer ingest to an existing table.

**In Maven**:

The Spark 3.x library is published at the following location [kusto-spark_3.0_2.12](https://mvnrepository.com/artifact/com.microsoft.azure.kusto/kusto-spark_3.0).

Or clone this repository and build it locally to add it to your local maven repository,.
The jar can also be found under the [released package](https://github.com/Azure/azure-kusto-spark/releases)


#### Building Samples Module
Samples are packaged as a separate module with the following artifact

```xml
<artifactId>connector-samples</artifactId>
```    

To build the whole project comprised of the connector module and the samples module, 
use the following artifact:

```xml
<artifactId>azure-kusto-spark</artifactId>
```

## Build Prerequisites

To use the connector, you need:

- Java 1.8+ SDK installed
- [Maven 3.x](https://maven.apache.org/download.cgi) installed
- Spark - with the version aligned with the artifact ID (either 2.4 or 3.0)

> Note: when working with Spark version 2.3 or lower, build the jar locally from branch "2.4" and 
simply change the spark version in the pom file. 

## Local Run - Build Setup

The newer options in the connector have tests pertaining to Blob storage, providing support for user impersonation based data export and also providing a custom blob storage for ingestion.

These are set up on the CI already. To configure these on local machines, set up is required on the machine. The following are commands to be executed on AzCli, the setup can be done through the Azure portal as well.

```
az login
az ad signed-in-user show --query "id" --output json
```
This will usually output a GUID 

```
"10ac405f-8d3f-4f95-a012-201801b257d2"
```
This ID can then be used to grant access to storage as follows

```shell
az role assignment create --assignee 10ac405f-8d3f-4f95-a012-201801b257d2 --role "Storage Blob Delegator" --scope /subscriptions/<sub-id>/resourceGroups/<rg-name>/providers/Microsoft.Storage/storageAccounts/<storageacc>
 
az role assignment create --assignee 10ac405f-8d3f-4f95-a012-201801b257d2 --role "Storage Blob Data Contributor" --scope /subscriptions/<sub-id>/resourceGroups/<rg-name>/providers/Microsoft.Storage/storageAccounts/<storageacc>/containers/<container-name>
```

These commands will set up test storage accounts required for tests.

Once this is set up, you can use the following commands to build and run the tests

## Build Commands
   
```shell
mvn clean package -DkustoCluster='https://cluster.westus2.kusto.windows.net' -DkustoDatabase='spark' -DkustoAadAuthorityID='72f988bf-86f1-41af-91ab-2d7cd011db47'  -DkustoIngestionUri='https://ingest-cluster.westus2.kusto.windows.net' -DingestStorageUrl='https://storageacc.blob.core.windows.net' -DingestStorageContainer='ingestcontainer' -DstorageAccountUrl='https://storageacc.blob.core.windows.net/synapseppe\;impersonate'


# You can pass all the properties as env variables too
export kustoCluster="https://cluster.westus2.kusto.windows.net"

```

## Pre-Compiled Libraries
To facilitate ramp-up from local jar on platforms such as Azure Databricks, pre-compiled libraries
are published under [GitHub Releases](https://github.com/Azure/azure-kusto-spark/releases).
These libraries include:
* Azure Data Explorer connector library
* Version 5.2.0 and up of the library publish uber jars to maven. This is because of conflicts between custom jars that are added as part of the job and the exclude/include process that has to be followed to avoid conflicts.

## Dependencies
Spark Azure Data Explorer connector depends on [Azure Data Explorer Data Client Library](https://mvnrepository.com/artifact/com.microsoft.azure.kusto/kusto-data) 
and [Azure Data Explorer Ingest Client Library](https://mvnrepository.com/artifact/com.microsoft.azure.kusto/kusto-ingest), 
available in maven repository.
When [Key Vault based authentication](./docs/Authentication.md) is used, there is an additional dependency 
on [Microsoft Azure SDK For Key Vault](https://mvnrepository.com/artifact/com.microsoft.azure/azure-keyvault). 

> **Note:** When working with JARs, Azure Data Explorer connector requires Azure Data Explorer Java client libraries (and azure key-vault library if used) to be installed.
To find the right version to install, [look in the relevant release's pom](https://github.com/Azure/azure-kusto-spark/releases))

## Documentation

Detailed documentation can be found [here](docs).

## Samples

Usage examples can be found [here](samples/src/main/scala)

# Available Azure Data Explorer client libraries:

Currently available client libraries for Azure Data Explorer:
- [Node](https://github.com/azure/azure-kusto-node)
- [Python](https://github.com/azure/azure-kusto-python)
- [.NET](https://docs.microsoft.com/azure/kusto/api/netfx/about-the-sdk)
- [Java](https://github.com/azure/azure-kusto-java)
- [Go](https://github.com/azure/azure-kusto-go)
   
For the comfort of the user, here is a [Pyspark sample](./samples/src/main/python/pyKusto.py) for the connector.

# Need Support?

- **Have a feature request for SDKs?** Please post it on [User Voice](https://feedback.azure.com/forums/915733-azure-data-explorer) to help us prioritize
- **Have a technical question?** Ask on [Stack Overflow with tag "azure-data-explorer"](https://stackoverflow.com/questions/tagged/azure-data-explorer)
- **Need Support?** Every customer with an active Azure subscription has access to [support](https://docs.microsoft.com/azure/azure-supportability/how-to-create-azure-support-request) with guaranteed response time. Consider submitting a ticket for assistance from the Microsoft support team.
- **Found a bug?** Please help us fix it by thoroughly documenting it and [filing an issue](https://github.com/Azure/azure-kusto-spark/issues/new).

# Contributing

This project welcomes contributions and suggestions. Most contributions require you to agree to a
Contributor License Agreement (CLA) declaring that you have the right to, and actually do, grant us
the rights to use your contribution. For details, visit https://cla.microsoft.com.

When you submit a pull request, a CLA-bot will automatically determine whether you need to provide
a CLA and decorate the PR appropriately (e.g., label, comment). Simply follow the instructions
provided by the bot. You will only need to do this once across all repos using our CLA.

This project has adopted the [Microsoft Open Source Code of Conduct](https://opensource.microsoft.com/codeofconduct/).
For more information see the [Code of Conduct FAQ](https://opensource.microsoft.com/codeofconduct/faq/) or
contact [opencode@microsoft.com](mailto:opencode@microsoft.com) with any additional questions or comments.
