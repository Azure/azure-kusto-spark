// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.ingest.v2.client.{MultiIngestClient, QueuedIngestClient}
import com.microsoft.azure.kusto.ingest.v2.models.{Format, IngestRequestProperties}
import com.microsoft.azure.kusto.ingest.v2.source.{BlobSource, CompressionType}
import com.microsoft.kusto.spark.authentication.KustoAuthentication
import com.microsoft.kusto.spark.datasink.{
  IngestionFormat,
  IngestionStorageParameters,
  WriteMode,
  WriteOptions
}
import com.microsoft.kusto.spark.utils.{KustoClientCache, KustoDataSourceUtils => KDSU}
import org.apache.spark.sql.DataFrame

import java.net.URI
import java.time.Duration
import java.util.UUID
import scala.jdk.CollectionConverters._

/**
 * Self-contained Parquet writer for the kusto-ingest-v2 SDK. Uses Spark's native vectorized
 * Parquet writer to write DataFrames directly to Azure Blob Storage, then submits the Parquet
 * files for ingestion via the ingest-v2 SDK.
 *
 * This eliminates all custom CSV serialization and leverages Spark's built-in columnar encoding,
 * compression, and type handling.
 *
 * Flow: DataFrame → Spark Parquet Writer → Azure Blob → BlobSource → ingest-v2 SDK
 */
object IngestV2ParquetWriter {
  private val myName = this.getClass.getSimpleName

  private[v2] def outputDirectory(requestId: String, batchId: String): String =
    s"spark-ingest-v2/$requestId-$batchId-${UUID.randomUUID()}"

  private[v2] def blobUrl(basePath: String, fileName: String, sas: String): String = {
    val token = sas.stripPrefix("?")
    s"$basePath/$fileName${if (token.isEmpty) "" else s"?$token"}"
  }

  /**
   * Write a DataFrame as Parquet to blob storage, then ingest via kusto-ingest-v2.
   *
   * @param data
   *   The DataFrame to write
   * @param database
   *   Target Kusto database
   * @param table
   *   Target Kusto table
   * @param queuedClient
   *   kusto-ingest-v2 QueuedIngestClient
   * @param clusterUrl
   *   Kusto cluster URL
   * @param authentication
   *   Authentication configuration
   * @param ingestionUrl
   *   Optional DM ingestion URL
   * @param clusterAlias
   *   Optional cluster alias
   * @param maybeIngestionBlobStorage
   *   Optional blob storage container
   * @param writeOptions
   *   Write configuration
   * @param batchIdForTracing
   *   Batch identifier for tracing
   * @return
   *   Serializable operation records, retained only for transactional status tracking
   */
  def ingestDataFrame(
      data: DataFrame,
      database: String,
      table: String,
      queuedClient: QueuedIngestClient,
      clusterUrl: String,
      authentication: KustoAuthentication,
      ingestionUrl: Option[String],
      clusterAlias: String,
      maybeIngestionBlobStorage: Option[Array[IngestionStorageParameters]],
      writeOptions: WriteOptions,
      batchIdForTracing: String): List[IngestV2SubmittedOperation] = {

    val props = IngestV2RequestProperties.build(
      writeOptions.maybeSparkIngestionProperties,
      IngestionFormat.Parquet,
      writeOptions.writeMode == WriteMode.Transactional)
    val sparkSession = data.sparkSession
    val requestId = writeOptions.requestId

    // Get cached client and container on driver (this method runs on driver, not executor)
    val kustoClient =
      KustoClientCache.getClient(clusterUrl, authentication, ingestionUrl, clusterAlias)
    val containerAndSas = kustoClient.getTempBlobForIngestion(maybeIngestionBlobStorage)
    val containerUri = new URI(containerAndSas.containerUrl)
    val storageAccount = containerUri.getHost.split("\\.")(0)
    val containerName = containerUri.getPath.stripPrefix("/")
    val endpointSuffix = containerUri.getHost.substring(containerUri.getHost.indexOf(".") + 1)

    // Generate unique output directory for this write operation
    val outputDir = outputDirectory(requestId, batchIdForTracing)
    val blobBasePath = s"${containerAndSas.containerUrl}/$outputDir"

    // Configure Hadoop FS with SAS token for this container
    val hadoopOptions =
      hadoopFsOptions(storageAccount, containerName, containerAndSas.sas, endpointSuffix)

    // Build the wasbs:// path for Spark to write to
    val wasbs = s"wasbs://$containerName@$storageAccount.$endpointSuffix/$outputDir"

    KDSU.logInfo(myName, s"Writing DataFrame as Parquet to blob storage (requestId: $requestId)")

    // Use Spark's native Parquet writer — fully vectorized, columnar, compressed
    data.write
      .mode("errorifexists")
      .options(hadoopOptions)
      .option("compression", "snappy")
      .parquet(wasbs)

    // List the generated Parquet files
    val hadoopConf =
      new org.apache.hadoop.conf.Configuration(sparkSession.sparkContext.hadoopConfiguration)
    hadoopOptions.foreach { case (key, value) => hadoopConf.set(key, value) }
    val fs = org.apache.hadoop.fs.FileSystem.newInstance(new URI(wasbs), hadoopConf)
    val outputPath = new org.apache.hadoop.fs.Path(wasbs)
    val files =
      try fs.listStatus(outputPath)
      finally fs.close()
    val parquetFiles = files
      .filter(f =>
        f.getPath.getName.endsWith(".parquet") || f.getPath.getName.endsWith(".snappy.parquet"))
      .map(f => blobUrl(blobBasePath, f.getPath.getName, containerAndSas.sas))

    KDSU.logInfo(myName, s"Wrote ${parquetFiles.length} Parquet files (requestId: $requestId)")

    if (parquetFiles.isEmpty) {
      KDSU.logWarn(myName, "No Parquet files generated — DataFrame may be empty")
      return List.empty
    }

    ingestFiles(parquetFiles.toSeq, database, table, queuedClient, writeOptions, props)
  }

  private[v2] def ingestFiles(
      parquetFiles: Seq[String],
      database: String,
      table: String,
      queuedClient: MultiIngestClient,
      writeOptions: WriteOptions,
      props: IngestRequestProperties): List[IngestV2SubmittedOperation] = {
    val transactional = writeOptions.writeMode == WriteMode.Transactional
    val operations = scala.collection.mutable.ListBuffer[IngestV2SubmittedOperation]()
    var submittedBatches = 0
    val blobSources = parquetFiles.map { blobUrl =>
      new BlobSource(blobUrl, Format.parquet, UUID.randomUUID(), CompressionType.NONE)
    }

    IngestV2Batching
      .batches(blobSources, queuedClient, Duration.ofMillis(writeOptions.timeout.toMillis))
      .foreach { batch =>
        KDSU.logInfo(
          myName,
          s"Submitting batch of ${batch.size} Parquet files for ingestion to $database.$table")

        val response = queuedClient
          .ingestAsyncJava(database, table, batch.toList.asJava, props)
          .join()

        val ingestResponse = response.getIngestResponse
        submittedBatches += 1
        val operation = IngestV2SubmittedOperation(
          ingestResponse.getIngestionOperationId,
          database,
          table,
          response.getIngestionType.name(),
          batch.size)
        if (transactional) operations += operation
      }

    KDSU.logInfo(
      myName,
      s"Submitted $submittedBatches ingestion operations for ${parquetFiles.length} Parquet files (requestId: ${writeOptions.requestId})")

    operations.toList
  }

  /**
   * Configure Hadoop filesystem with SAS token for blob access. Uses WASBS protocol with
   * SAS-based authentication.
   */
  private[v2] def hadoopFsOptions(
      storageAccount: String,
      containerName: String,
      sasToken: String,
      endpointSuffix: String): Map[String, String] =
    Map(
      "fs.wasbs.impl" -> "org.apache.hadoop.fs.azure.NativeAzureFileSystem$Secure",
      "fs.wasbs.impl.disable.cache" -> "true",
      s"fs.azure.sas.$containerName.$storageAccount.$endpointSuffix" -> sasToken.stripPrefix("?"))
}
