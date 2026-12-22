// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink

import com.microsoft.kusto.spark.common.KustoOptions
import com.microsoft.kusto.spark.datasink.SchemaAdjustmentMode.{
  NoAdjustment,
  SchemaAdjustmentMode
}
import com.microsoft.kusto.spark.datasink.SinkTableCreationMode.SinkTableCreationMode
import com.microsoft.kusto.spark.datasink.WriteMode.{Transactional, WriteMode}
import com.microsoft.kusto.spark.datasink.IngestionFormat.IngestionFormat
import com.microsoft.kusto.spark.utils.{KustoConstants, KustoCustomDebugWriteOptions}

import java.util.UUID
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.FiniteDuration

/**
 * A serializable function that returns a Bearer token for storage access. Used for OneLake
 * uploads where SAS tokens are not available.
 */
trait StorageTokenProvider extends Serializable {
  def getToken: String
}

object KustoSinkOptions extends KustoOptions {

  /** Required options */
  val KUSTO_TABLE: String = newOption("kustoTable")

  /** Optional options */
  // IMPORTANT: If set to true -> polling will not block on worker node and will be executed on a driver pool thread
  // 'true' is recommended for production.
  val KUSTO_POLLING_ON_DRIVER: String = newOption("pollingOnDriver")

  // If set to 'FailIfNotExist', the operation will fail if the table is not found
  // in the requested cluster and database.
  // If set to 'CreateIfNotExist' and the table is not found in the requested cluster and database,
  // it will be created, with a schema matching the DataFrame that is being written.
  // Default: 'FailIfNotExist'
  val KUSTO_TABLE_CREATE_OPTIONS: String = newOption("tableCreateOptions")
  // When writing to Kusto, allows the driver to complete operation asynchronously.  See KustoSink.md for
  // details and limitations. Default: 'false'
  val KUSTO_WRITE_ENABLE_ASYNC: String = newOption("writeEnableAsync")
  // When writing to Kusto, limits the number of rows read back as BaseRelation. Default: '1'.
  // To read back all rows, set as 'none' (NONE_RESULT_LIMIT)
  val KUSTO_WRITE_RESULT_LIMIT: String = newOption("writeResultLimit")

  // A json representation of the SparkIngestionProperties object used for writing to Kusto
  val KUSTO_SPARK_INGESTION_PROPERTIES_JSON: String = newOption("sparkIngestionPropertiesJson")

  val NONE_RESULT_LIMIT = "none"

  // A limit indicating the size in MB of the aggregated data before ingested to Kusto. Note that this is done for each
  // partition. Kusto's ingestion also aggregates data, default suggested by Kusto is 1GB but here we suggest to cut
  // it at 100MB to adjust it to spark pulling of data.
  val KUSTO_CLIENT_BATCHING_LIMIT: String = newOption("clientBatchingLimit")

  // If set 'GenerateDynamicCsvMapping', dynamically generates csv mapping based on DataFrame and target Kusto table column names when writing to Kusto.
  // If some Kusto table fields are missing in the DataFrame, they will be ingested as empty. If some DataFrame fields are missing in target table, fails.
  // If SparkIngestionProperties.csvMappingNameReference exists, fails.
  // If set 'FailIfNotMatch' adjust schemas equality (column name and order) for DataFrame and target Kusto table, fails if schemas don't match.
  // If set 'NoAdjustment' do nothing.
  // Default: 'NoAdjustment'
  val KUSTO_ADJUST_SCHEMA: String = newOption("adjustSchema")

  // An integer number corresponding to the period in seconds after which the staging resources used for the writing
  // are cleaned if they weren't cleaned at the end of the run
  val KUSTO_STAGING_RESOURCE_AUTO_CLEANUP_TIMEOUT: String = newOption(
    "stagingResourcesAutoCleanupTimeout")

  // If set to 'Transactional' - nothing reaches the destination table unless all data was ingested,
  // but includes additional steps - it creates a temporary table and after processing the data it polls on ingestion result
  // after which it will move the data to the destination table (the last part is a metadata operation only;
  // it runs in batches, so a failure during the move can leave part of the data in the destination)
  // If set to 'Queued', the write operation finishes after data is processed by the workers, the data may not be completely
  // available up until the service finishes loading it and failures on the service side will not propagate to Spark.
  // If set to 'KustoStreaming', Kusto streaming ingestion will be used. Streaming ingestion should be used if latency of less than a few seconds is required
  // or To optimize operational processing of many tables where the stream of data into each table is relatively small (a few records per second).
  // If a batch exceeds 4 MB, it will be broken into multiple appropriately sized chunks.
  val KUSTO_WRITE_MODE: String = newOption("writeMode")

  // Provide a temporary table name that will be used for this write operation to achieve transactional write and move
  // data to destination table on success. Table is expected to exist and unique per run (as we delete the table
  // at the end of the process and therefore should be per write operation). In case of success, the table will be
  // deleted; in case of failure, it's up to the user to delete. It is most recommended to alter the table auto-delete
  // policy so as to not get stuck with 'ghost' tables -
  // https://docs.microsoft.com/azure/data-explorer/kusto/management/auto-delete-policy
  // Use this option if you want to persist partial write results (as the failure could be of a single partition)
  val KUSTO_TEMP_TABLE_NAME: String = newOption("tempTableName")

  // The chunk size that we want to use while iterating over "streaming batch". The default is 4MB.
  // Every streaming ingest will be sent in chunks of this size.
  val KUSTO_STREAMING_INGEST_SIZE_IN_MB: String = newOption("streamingIngestSizeInMB")

  // The ingestion storage to use. This expects a serialized json of type Array[IngestionStorageParameters]
  val KUSTO_INGESTION_STORAGE: String = newOption("kustoIngestionStorageContainer")

  // Classpath of a class implementing StorageTokenProvider, used to authenticate CSV uploads to
  // OneLake lake folders. The class must have a constructor accepting the options map
  // (CaseInsensitiveMap[String]). Only used when ingest-v2 is enabled.
  val KUSTO_STORAGE_TOKEN_PROVIDER_CLASSPATH: String = newOption("storageTokenProviderClasspath")

  // The ingestion format to use for V2 ingestion. Only used when ingest-v2 is enabled.
  // Supported values: "csv" (default), "parquet".
  // "parquet" uses Spark's native Parquet writer for vectorized, columnar ingestion.
  val KUSTO_INGESTION_FORMAT: String = newOption("ingestionFormat")
}

object SinkTableCreationMode extends Enumeration {
  type SinkTableCreationMode = Value
  val CreateIfNotExist, FailIfNotExist = Value
}

object SchemaAdjustmentMode extends Enumeration {
  type SchemaAdjustmentMode = Value
  val NoAdjustment, FailIfNotMatch, GenerateDynamicCsvMapping = Value
}

object WriteMode extends Enumeration {
  type WriteMode = Value
  val Transactional, Queued, KustoStreaming = Value
}

object IngestionFormat extends Enumeration {
  type IngestionFormat = Value
  val CSV, Parquet = Value
}

final case class WriteOptions(
    pollingOnDriver: Boolean = false,
    tableCreateOptions: SinkTableCreationMode = SinkTableCreationMode.FailIfNotExist,
    isAsync: Boolean = false,
    writeResultLimit: String = KustoSinkOptions.NONE_RESULT_LIMIT,
    timeZone: String = "UTC",
    timeout: FiniteDuration = new FiniteDuration(
      KustoConstants.DefaultWaitingIntervalLongRunning.toInt,
      TimeUnit.SECONDS),
    maybeSparkIngestionProperties: Option[SparkIngestionProperties] = None,
    batchLimit: Int = KustoConstants.DefaultBatchingLimit,
    requestId: String = UUID.randomUUID().toString,
    autoCleanupTime: FiniteDuration =
      new FiniteDuration(KustoConstants.DefaultCleaningInterval.toInt, TimeUnit.SECONDS),
    adjustSchema: SchemaAdjustmentMode = NoAdjustment,
    writeMode: WriteMode = Transactional,
    userTempTableName: Option[String] = None,
    streamIngestUncompressedMaxSize: Int = KustoConstants.DefaultMaxStreamingBytesUncompressed,
    maybeIngestionBlobStorage: Option[Array[IngestionStorageParameters]] = None,
    kustoCustomDebugWriteOptions: KustoCustomDebugWriteOptions,
    enableIngestV2: Boolean = false,
    ingestionFormat: IngestionFormat = IngestionFormat.CSV,
    storageTokenProvider: Option[StorageTokenProvider] = None) {

  // Releases before ingest-v2 had only the first 16 fields. The members below keep their JVM
  // signatures so that code compiled against those releases still links.

  def this(
      pollingOnDriver: Boolean,
      tableCreateOptions: SinkTableCreationMode,
      isAsync: Boolean,
      writeResultLimit: String,
      timeZone: String,
      timeout: FiniteDuration,
      maybeSparkIngestionProperties: Option[SparkIngestionProperties],
      batchLimit: Int,
      requestId: String,
      autoCleanupTime: FiniteDuration,
      adjustSchema: SchemaAdjustmentMode,
      writeMode: WriteMode,
      userTempTableName: Option[String],
      streamIngestUncompressedMaxSize: Int,
      maybeIngestionBlobStorage: Option[Array[IngestionStorageParameters]],
      kustoCustomDebugWriteOptions: KustoCustomDebugWriteOptions) =
    this(
      pollingOnDriver,
      tableCreateOptions,
      isAsync,
      writeResultLimit,
      timeZone,
      timeout,
      maybeSparkIngestionProperties,
      batchLimit,
      requestId,
      autoCleanupTime,
      adjustSchema,
      writeMode,
      userTempTableName,
      streamIngestUncompressedMaxSize,
      maybeIngestionBlobStorage,
      kustoCustomDebugWriteOptions,
      false,
      IngestionFormat.CSV,
      None)

  def copy(
      pollingOnDriver: Boolean = this.pollingOnDriver,
      tableCreateOptions: SinkTableCreationMode = this.tableCreateOptions,
      isAsync: Boolean = this.isAsync,
      writeResultLimit: String = this.writeResultLimit,
      timeZone: String = this.timeZone,
      timeout: FiniteDuration = this.timeout,
      maybeSparkIngestionProperties: Option[SparkIngestionProperties] =
        this.maybeSparkIngestionProperties,
      batchLimit: Int = this.batchLimit,
      requestId: String = this.requestId,
      autoCleanupTime: FiniteDuration = this.autoCleanupTime,
      adjustSchema: SchemaAdjustmentMode = this.adjustSchema,
      writeMode: WriteMode = this.writeMode,
      userTempTableName: Option[String] = this.userTempTableName,
      streamIngestUncompressedMaxSize: Int = this.streamIngestUncompressedMaxSize,
      maybeIngestionBlobStorage: Option[Array[IngestionStorageParameters]] =
        this.maybeIngestionBlobStorage,
      kustoCustomDebugWriteOptions: KustoCustomDebugWriteOptions =
        this.kustoCustomDebugWriteOptions,
      enableIngestV2: Boolean = this.enableIngestV2,
      ingestionFormat: IngestionFormat = this.ingestionFormat,
      storageTokenProvider: Option[StorageTokenProvider] = this.storageTokenProvider)
      : WriteOptions =
    new WriteOptions(
      pollingOnDriver,
      tableCreateOptions,
      isAsync,
      writeResultLimit,
      timeZone,
      timeout,
      maybeSparkIngestionProperties,
      batchLimit,
      requestId,
      autoCleanupTime,
      adjustSchema,
      writeMode,
      userTempTableName,
      streamIngestUncompressedMaxSize,
      maybeIngestionBlobStorage,
      kustoCustomDebugWriteOptions,
      enableIngestV2,
      ingestionFormat,
      storageTokenProvider)

  def copy(
      pollingOnDriver: Boolean,
      tableCreateOptions: SinkTableCreationMode,
      isAsync: Boolean,
      writeResultLimit: String,
      timeZone: String,
      timeout: FiniteDuration,
      maybeSparkIngestionProperties: Option[SparkIngestionProperties],
      batchLimit: Int,
      requestId: String,
      autoCleanupTime: FiniteDuration,
      adjustSchema: SchemaAdjustmentMode,
      writeMode: WriteMode,
      userTempTableName: Option[String],
      streamIngestUncompressedMaxSize: Int,
      maybeIngestionBlobStorage: Option[Array[IngestionStorageParameters]],
      kustoCustomDebugWriteOptions: KustoCustomDebugWriteOptions): WriteOptions =
    new WriteOptions(
      pollingOnDriver,
      tableCreateOptions,
      isAsync,
      writeResultLimit,
      timeZone,
      timeout,
      maybeSparkIngestionProperties,
      batchLimit,
      requestId,
      autoCleanupTime,
      adjustSchema,
      writeMode,
      userTempTableName,
      streamIngestUncompressedMaxSize,
      maybeIngestionBlobStorage,
      kustoCustomDebugWriteOptions,
      enableIngestV2,
      ingestionFormat,
      storageTokenProvider)
}

object WriteOptions
    extends scala.runtime.AbstractFunction16[
      Boolean,
      SinkTableCreationMode,
      Boolean,
      String,
      String,
      FiniteDuration,
      Option[SparkIngestionProperties],
      Int,
      String,
      FiniteDuration,
      SchemaAdjustmentMode,
      WriteMode,
      Option[String],
      Int,
      Option[Array[IngestionStorageParameters]],
      KustoCustomDebugWriteOptions,
      WriteOptions]
    with Serializable {

  override def toString: String = "WriteOptions"

  def apply(
      pollingOnDriver: Boolean,
      tableCreateOptions: SinkTableCreationMode,
      isAsync: Boolean,
      writeResultLimit: String,
      timeZone: String,
      timeout: FiniteDuration,
      maybeSparkIngestionProperties: Option[SparkIngestionProperties],
      batchLimit: Int,
      requestId: String,
      autoCleanupTime: FiniteDuration,
      adjustSchema: SchemaAdjustmentMode,
      writeMode: WriteMode,
      userTempTableName: Option[String],
      streamIngestUncompressedMaxSize: Int,
      maybeIngestionBlobStorage: Option[Array[IngestionStorageParameters]],
      kustoCustomDebugWriteOptions: KustoCustomDebugWriteOptions): WriteOptions =
    new WriteOptions(
      pollingOnDriver,
      tableCreateOptions,
      isAsync,
      writeResultLimit,
      timeZone,
      timeout,
      maybeSparkIngestionProperties,
      batchLimit,
      requestId,
      autoCleanupTime,
      adjustSchema,
      writeMode,
      userTempTableName,
      streamIngestUncompressedMaxSize,
      maybeIngestionBlobStorage,
      kustoCustomDebugWriteOptions)

  def unapply(options: WriteOptions): Option[(
      Boolean,
      SinkTableCreationMode,
      Boolean,
      String,
      String,
      FiniteDuration,
      Option[SparkIngestionProperties],
      Int,
      String,
      FiniteDuration,
      SchemaAdjustmentMode,
      WriteMode,
      Option[String],
      Int,
      Option[Array[IngestionStorageParameters]],
      KustoCustomDebugWriteOptions)] =
    if (options == null) None
    else
      Some(
        (
          options.pollingOnDriver,
          options.tableCreateOptions,
          options.isAsync,
          options.writeResultLimit,
          options.timeZone,
          options.timeout,
          options.maybeSparkIngestionProperties,
          options.batchLimit,
          options.requestId,
          options.autoCleanupTime,
          options.adjustSchema,
          options.writeMode,
          options.userTempTableName,
          options.streamIngestUncompressedMaxSize,
          options.maybeIngestionBlobStorage,
          options.kustoCustomDebugWriteOptions))
}
