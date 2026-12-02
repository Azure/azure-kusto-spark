// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.ingest.v2.client.IngestionOperation
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestKind

/** Only connector-owned, serializable values may cross the Spark task-result boundary. */
private[v2] final case class IngestV2SubmittedOperation(
    operationId: String,
    database: String,
    table: String,
    ingestKind: String,
    blobCount: Int)
    extends Serializable {
  def toSdkOperation: IngestionOperation =
    new IngestionOperation(operationId, database, table, IngestKind.valueOf(ingestKind))
}
