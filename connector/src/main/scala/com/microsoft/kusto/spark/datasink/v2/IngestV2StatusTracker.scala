// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.ingest.v2.client.{IngestionOperation, QueuedIngestClient}
import com.microsoft.azure.kusto.ingest.v2.models.{Status, StatusResponse}
import com.microsoft.kusto.spark.utils.{KustoDataSourceUtils => KDSU}

import java.time.Duration
import java.util.concurrent.{CompletableFuture, TimeUnit}

/**
 * Self-contained status tracker for kusto-ingest-v2 SDK ingestion operations. Uses the SDK's
 * built-in REST-based status tracking (no Azure Storage Queue polling).
 *
 * This replaces v1's queue-based polling approach.
 */
object IngestV2StatusTracker {
  private val myName = this.getClass.getSimpleName
  private val DefaultPollingInterval: Duration = Duration.ofSeconds(10)

  /**
   * Polls all operations until completion or timeout. Uses the kusto-ingest-v2 SDK's built-in
   * `pollForCompletion` method which uses REST API.
   *
   * @return
   *   true if all operations completed successfully, false if any failed
   */
  def waitForCompletion(
      operations: List[IngestV2SubmittedOperation],
      queuedClient: QueuedIngestClient,
      timeout: Duration): Boolean =
    waitForCompletion(
      operations,
      timeout,
      (op, remaining) => queuedClient.pollForCompletion(op, DefaultPollingInterval, remaining),
      () => System.nanoTime())

  private[v2] def waitForCompletion(
      operations: List[IngestV2SubmittedOperation],
      timeout: Duration,
      poll: (IngestionOperation, Duration) => CompletableFuture[StatusResponse],
      nanoTime: () => Long): Boolean = {
    val deadline = nanoTime() + timeout.toNanos
    operations.forall { record =>
      val op = record.toSdkOperation
      var future: CompletableFuture[StatusResponse] = null
      try {
        val remaining = deadline - nanoTime()
        if (remaining <= 0) false
        else {
          future = poll(op, Duration.ofNanos(remaining))
          val waitNanos = deadline - nanoTime()
          if (waitNanos <= 0) false
          else {
            val response = future.get(waitNanos, TimeUnit.NANOSECONDS)
            isSuccess(Option(response).map(_.getStatus).orNull, record.blobCount)
          }
        }
      } catch {
        case e: Exception =>
          KDSU.logError(myName, s"Failed to poll operation ${op.getOperationId}: ${e.getMessage}")
          false
      } finally {
        if (future != null && !future.isDone) future.cancel(true)
      }
    }
  }

  private[v2] def isSuccess(status: Status, blobCount: Int): Boolean = {
    def count(value: java.lang.Long): Long = Option(value).fold(0L)(_.longValue())
    status != null && blobCount > 0 &&
    count(status.getSucceeded) == blobCount &&
    count(status.getFailed) == 0 &&
    count(status.getCanceled) == 0 &&
    count(status.getInProgress) == 0
  }

  /**
   * Gets the current status summary for an operation without blocking.
   */
  def getOperationStatus(
      operation: IngestionOperation,
      queuedClient: QueuedIngestClient): Status = {
    queuedClient.getOperationSummaryAsyncJava(operation).join()
  }
}
