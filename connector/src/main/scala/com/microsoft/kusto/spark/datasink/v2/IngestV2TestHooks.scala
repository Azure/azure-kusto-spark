// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.kusto.spark.datasink.IngestionFormat

/**
 * Test-only switches, so end-to-end tests can run the ingest-v2 path against clusters whose
 * configuration does not ask for it, and see ingest-v2 failures instead of a silent fallback.
 * They are not options and are never set by the connector itself.
 */
private[kusto] object IngestV2TestHooks {
  @volatile var configOverride: Option[IngestionConfig => IngestionConfig] = None
  @volatile var failInsteadOfFallback: Boolean = false

  /** Fails a task right after the service accepted its blobs (local-mode tests only). */
  @volatile var failAfterSubmit: Boolean = false

  /**
   * The format of the last ingest-v2 write on this driver, and whether it went to lake folders.
   */
  @volatile var lastWrite: Option[(IngestionFormat.IngestionFormat, Boolean)] = None

  /** The last staging table kept (with an auto-delete policy) after a failed write. */
  @volatile var lastKeptStagingTable: Option[String] = None

  def reset(): Unit = {
    configOverride = None
    failInsteadOfFallback = false
    failAfterSubmit = false
    lastWrite = None
    lastKeptStagingTable = None
  }
}
