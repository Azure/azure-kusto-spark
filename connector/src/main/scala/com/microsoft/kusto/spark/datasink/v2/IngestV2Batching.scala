// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.ingest.v2.client.MultiIngestClient

import java.time.Duration
import java.util.concurrent.{TimeUnit, TimeoutException}

private[v2] object IngestV2Batching {
  val MaxBlobsPerBatch: Int = 20
  private val ConfigurationTimeout = Duration.ofSeconds(30)

  /** Service limits can be smaller than the connector's conservative batch cap. */
  def batches[A](
      sources: Seq[A],
      client: MultiIngestClient,
      timeout: Duration): Iterator[Seq[A]] = {
    val deadline = System.nanoTime() + math.min(timeout.toNanos, ConfigurationTimeout.toNanos)
    val future = client.getMaxSourcesPerMultiIngestJava()
    val limit =
      try {
        val remaining = deadline - System.nanoTime()
        if (remaining <= 0)
          throw new TimeoutException("Timed out reading the ingest-v2 batch limit")
        val configured = future.get(remaining, TimeUnit.NANOSECONDS)
        require(configured != null && configured.intValue() > 0, "Invalid ingest-v2 batch limit")
        math.min(MaxBlobsPerBatch, configured.intValue())
      } finally {
        if (!future.isDone) future.cancel(true)
      }
    sources.grouped(limit)
  }
}
