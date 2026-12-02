// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.ingest.v2.client.ManagedStreamingIngestClient
import com.microsoft.azure.kusto.ingest.v2.models.{Format, IngestRequestProperties}
import com.microsoft.azure.kusto.ingest.v2.source.StreamSource
import com.microsoft.kusto.spark.datasink.{
  CountingWriter,
  IngestionFormat,
  RowCSVWriterUtils,
  WriteOptions
}
import com.microsoft.kusto.spark.utils.{
  ByteArrayOutputStreamWithOffset,
  KustoDataSourceUtils => KDSU
}
import org.apache.spark.TaskContext
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.types.StructType

import java.io.{BufferedWriter, ByteArrayInputStream, OutputStreamWriter}
import java.util.TimeZone

/**
 * Self-contained streaming writer using the kusto-ingest-v2 SDK. Uses
 * ManagedStreamingIngestClient which automatically handles:
 *   - Streaming ingestion for data ≤ 10MB (direct HTTP body to engine)
 *   - Automatic fallback to queued ingestion for larger data
 *   - Per-table backoff state machine
 *
 * This class has NO dependency on ExtendedKustoClient or KustoClientCache.
 */
object IngestV2StreamingWriter {
  private val myName = this.getClass.getSimpleName

  /**
   * Ingest rows from a single partition using the kusto-ingest-v2 SDK managed streaming path.
   * Rows are serialized to CSV in memory chunks and sent via the ManagedStreamingIngestClient.
   */
  def ingestPartition(
      rows: Iterator[InternalRow],
      schema: StructType,
      database: String,
      table: String,
      managedStreamingClient: ManagedStreamingIngestClient,
      writeOptions: WriteOptions,
      batchIdForTracing: String): Unit = {

    buildIngestRequestProperties(writeOptions)
    val partitionId = TaskContext.getPartitionId().toString
    val timeZone = TimeZone.getTimeZone(writeOptions.timeZone).toZoneId
    val maxStreamingSize = writeOptions.streamIngestUncompressedMaxSize
    var submittedChunks = 0

    KDSU.logInfo(myName, s"Starting partition $partitionId for $database.$table (streaming)")

    var byteArrayOutputStream = new ByteArrayOutputStreamWithOffset()
    var streamWriter = new OutputStreamWriter(byteArrayOutputStream)
    var writer = new BufferedWriter(streamWriter)
    var csvWriter = CountingWriter(writer)

    for (row <- rows) {
      RowCSVWriterUtils.writeRowAsCSV(row, schema, timeZone, csvWriter)

      if (csvWriter.getCounter >= maxStreamingSize) {
        writer.flush()
        streamWriter.flush()

        val data = byteArrayOutputStream.toByteArray
        val size = byteArrayOutputStream.size()

        KDSU.logDebug(myName, s"Partition $partitionId: streaming $size bytes")

        streamData(managedStreamingClient, database, table, data, size, writeOptions)
        submittedChunks += 1

        // Reset for next chunk
        byteArrayOutputStream = new ByteArrayOutputStreamWithOffset()
        streamWriter = new OutputStreamWriter(byteArrayOutputStream)
        writer = new BufferedWriter(streamWriter)
        csvWriter = CountingWriter(writer)
      }
    }

    // Flush remaining data
    writer.flush()
    streamWriter.flush()
    if (byteArrayOutputStream.size() > 0) {
      val data = byteArrayOutputStream.toByteArray
      val size = byteArrayOutputStream.size()

      KDSU.logDebug(myName, s"Partition $partitionId: streaming final $size bytes")

      streamData(managedStreamingClient, database, table, data, size, writeOptions)
      submittedChunks += 1
    }

    KDSU.logInfo(
      myName,
      s"Partition $partitionId: completed streaming with $submittedChunks chunks")
  }

  private def streamData(
      client: ManagedStreamingIngestClient,
      database: String,
      table: String,
      data: Array[Byte],
      size: Int,
      writeOptions: WriteOptions): Unit = {

    val inputStream = new ByteArrayInputStream(data, 0, size)
    val source = new StreamSource(inputStream, Format.csv)

    val props = buildIngestRequestProperties(writeOptions)

    client
      .ingestAsyncJava(database, table, source, props)
      .join()
  }

  private def buildIngestRequestProperties(
      writeOptions: WriteOptions): IngestRequestProperties = {
    IngestV2RequestProperties.build(
      writeOptions.maybeSparkIngestionProperties,
      IngestionFormat.CSV,
      enableTracking = false)
  }
}
