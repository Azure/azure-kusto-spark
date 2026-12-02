// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.data.ClientRequestProperties
import com.microsoft.kusto.spark.authentication._
import com.microsoft.kusto.spark.common.KustoCoordinates
import com.microsoft.kusto.spark.datasink.{IngestionFormat, WriteMode, WriteOptions}
import com.microsoft.kusto.spark.utils.{
  ContainerAndSas,
  KustoClientCache,
  KustoConstants => KCONST,
  KustoDataSourceUtils => KDSU
}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.util.CollectionAccumulator

import java.time.Instant
import scala.jdk.CollectionConverters._

/**
 * Top-level orchestrator for the kusto-ingest-v2 SDK write path. This is the single entry point
 * called from KustoWriter when useIngestV2 = true.
 *
 * Responsibilities:
 *   - Creates its own IngestV2ClientProvider (self-contained lifecycle)
 *   - Decides queued vs streaming based on WriteMode
 *   - Handles transactional finalization (poll → move extents → cleanup)
 *   - Reuses the shared table/schema preparation performed by KustoWriter
 *
 * Note: Still uses ExtendedKustoClient for management commands (table creation, schema
 * validation, move extents) since those are not ingestion operations.
 */
object IngestV2WriterOrchestrator {
  private val myName = this.getClass.getSimpleName
  private val ConnectorVersion = KCONST.ClientName

  def compatibilityReason(
      coordinates: KustoCoordinates,
      authentication: KustoAuthentication,
      options: WriteOptions): Option[String] = {
    val supportedAuth = authentication match {
      case _: AadApplicationAuthentication | _: AadApplicationCertificateAuthentication |
          _: ManagedIdentityAuthentication | _: KustoAccessTokenAuthentication |
          _: KustoTokenProviderAuthentication | _: KeyVaultAppAuthentication =>
        true
      case _ => false
    }
    if (!supportedAuth) Some("the authentication type requires the existing ingestion path")
    else if (options.kustoCustomDebugWriteOptions.ensureNoDuplicatedBlobs)
      Some("ensureNoDuplicatedBlobs requires the existing ingestion path")
    else if (options.writeMode == WriteMode.KustoStreaming && coordinates.ingestionUrl.isDefined)
      Some("a custom streaming ingestion endpoint requires separate engine and DM clients")
    else IngestV2RequestProperties.compatibilityReason(options.maybeSparkIngestionProperties)
  }

  /** Reject unsupported properties before creating staging tables or starting Spark tasks. */
  def validate(writeOptions: WriteOptions): Unit = {
    val format =
      if (writeOptions.writeMode == WriteMode.KustoStreaming) IngestionFormat.CSV
      else writeOptions.ingestionFormat
    IngestV2RequestProperties.build(
      writeOptions.maybeSparkIngestionProperties,
      format,
      writeOptions.writeMode == WriteMode.Transactional)
    ()
  }

  /**
   * Main entry point: write a DataFrame to Kusto using the kusto-ingest-v2 SDK. Called from
   * KustoWriter.write() when useIngestV2 = true.
   */
  def write(
      data: DataFrame,
      tableCoordinates: KustoCoordinates,
      authentication: KustoAuthentication,
      writeOptions: WriteOptions,
      tmpTableName: String,
      crp: ClientRequestProperties,
      sinkStartTime: Instant,
      parquetStaging: Option[ContainerAndSas] = None): Unit = {

    val transactional = writeOptions.writeMode == WriteMode.Transactional
    val database = tableCoordinates.database
    val table = tableCoordinates.table.get
    lazy val kustoClient = KustoClientCache.getClient(
      tableCoordinates.clusterUrl,
      authentication,
      tableCoordinates.ingestionUrl,
      tableCoordinates.clusterAlias)
    var providerToClose = Option.empty[IngestV2ClientProvider]
    var finalizationOwnsCleanup = false

    try {
      validate(writeOptions)
      val dmUrl = tableCoordinates.ingestionUrl.getOrElse(
        s"https://ingest-${tableCoordinates.clusterUrl.stripPrefix("https://")}")

      KDSU.logInfo(
        myName,
        s"Starting ingest-v2 write to $database.$table (mode: ${writeOptions.writeMode}, format: ${writeOptions.ingestionFormat})")
      KDSU.logDebug(myName, s"DM URL: $dmUrl, requestId: ${writeOptions.requestId}")

      // Serialize configuration for executors (avoid serializing non-serializable SDK clients)
      val dmUrlForExecutors = dmUrl
      val authForExecutors = authentication
      val connectorVersionForExecutors = ConnectorVersion

      // Serialize config for executors (container access pattern - no lambda needed)
      val clusterUrlForContainer = tableCoordinates.clusterUrl
      val authForContainer = authentication
      val ingestUrlForContainer = tableCoordinates.ingestionUrl
      val clusterAliasForContainer = tableCoordinates.clusterAlias
      val maybeStorageForContainer = writeOptions.maybeIngestionBlobStorage

      val rdd = data.queryExecution.toRdd
      val schema = data.schema

      // Determine the target table for ingestion
      val ingestionTable =
        if (writeOptions.writeMode == WriteMode.Transactional) tmpTableName else table

      val batchIdForTracing = writeOptions.requestId

      // Get cached client provider on driver for transactional finalization
      val clientProvider = IngestV2ClientCache.getClient(dmUrl, authentication, ConnectorVersion)
      providerToClose = Some(clientProvider)
      def finalizeOperations(operations: List[IngestV2SubmittedOperation]): Unit = {
        IngestV2FinalizeHelper.finalizeTransactionalIngestion(
          operations,
          clientProvider.queuedClient,
          kustoClient,
          tableCoordinates,
          tmpTableName,
          writeOptions,
          crp,
          sinkStartTime,
          data.sparkSession.sparkContext,
          authentication,
          () => { finalizationOwnsCleanup = true })
      }

      if (writeOptions.ingestionFormat == IngestionFormat.Parquet &&
        writeOptions.writeMode != WriteMode.KustoStreaming) {
        // Parquet mode: use Spark's native Parquet writer → blob → ingest-v2
        KDSU.logInfo(myName, s"Using Parquet ingestion format for $database.$ingestionTable")
        val operations = IngestV2ParquetWriter.ingestDataFrame(
          data,
          database,
          ingestionTable,
          clientProvider.queuedClient,
          parquetStaging.getOrElse(
            IngestV2ParquetWriter
              .stagingFor(kustoClient, writeOptions.maybeIngestionBlobStorage)),
          writeOptions,
          batchIdForTracing)

        if (writeOptions.writeMode == WriteMode.Transactional) {
          finalizeOperations(operations)
        }
      } else if (writeOptions.writeMode == WriteMode.KustoStreaming) {
        // Streaming mode via kusto-ingest-v2 ManagedStreamingIngestClient
        KDSU.logInfo(myName, s"Using streaming ingestion for $database.$ingestionTable")
        rdd.foreachPartition { rows: Iterator[InternalRow] =>
          if (rows.nonEmpty) {
            // Get cached client on executor (avoids serialization)
            val executorClientProvider =
              IngestV2ClientCache.getClient(
                dmUrlForExecutors,
                authForExecutors,
                connectorVersionForExecutors)

            IngestV2StreamingWriter.ingestPartition(
              rows,
              schema,
              database,
              ingestionTable,
              executorClientProvider.managedStreamingClient,
              writeOptions,
              batchIdForTracing)
          }
        }

      } else {
        // Queued mode via kusto-ingest-v2 QueuedIngestClient (default)
        KDSU.logInfo(myName, s"Using queued CSV ingestion for $database.$ingestionTable")
        val allOperations = if (transactional) {
          val accumulator = new CollectionAccumulator[List[IngestV2SubmittedOperation]]
          rdd.sparkContext.register(accumulator, "ingestV2QueuedOps")
          Some(accumulator)
        } else None

        rdd.foreachPartition { rows: Iterator[InternalRow] =>
          if (rows.nonEmpty) {
            // Get cached client on executor (avoids serialization)
            val executorClientProvider =
              IngestV2ClientCache.getClient(
                dmUrlForExecutors,
                authForExecutors,
                connectorVersionForExecutors)

            val ops = IngestV2QueuedWriter.ingestPartition(
              rows,
              schema,
              database,
              ingestionTable,
              executorClientProvider.queuedClient,
              clusterUrlForContainer,
              authForContainer,
              ingestUrlForContainer,
              clusterAliasForContainer,
              maybeStorageForContainer,
              writeOptions,
              batchIdForTracing)
            allOperations.foreach(_.add(ops))
          }
        }

        if (writeOptions.writeMode == WriteMode.Transactional) {
          val operations = allOperations.get.value.asScala.flatten.toList
          finalizeOperations(operations)
        }
      }

      KDSU.logInfo(myName, s"Ingest-v2 write completed successfully for $database.$table")
    } catch {
      case e: Exception =>
        KDSU.logError(myName, s"Ingest-v2 write failed for $database.$table: ${e.getMessage}")
        if (transactional && !finalizationOwnsCleanup && writeOptions.userTempTableName.isEmpty) {
          try {
            kustoClient.cleanupIngestionByProducts(database, tmpTableName, crp)
          } catch {
            case cleanup: Exception =>
              KDSU.logWarn(myName, s"Failed to cleanup after failure: ${cleanup.getMessage}")
          }
        }
        throw e
    } finally {
      providerToClose.foreach(_.close())
    }
  }
}
