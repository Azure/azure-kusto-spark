// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink

import com.microsoft.kusto.spark.utils.{KeyVaultUtils, KustoDataSourceUtils}
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.execution.streaming.Sink
import org.apache.spark.sql.sources.{DataSourceRegister, StreamSinkProvider}
import org.apache.spark.sql.streaming.OutputMode

import java.security.InvalidParameterException

class KustoSinkProvider extends StreamSinkProvider with DataSourceRegister {

  override def shortName(): String = "KustoSink"

  override def createSink(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      partitionColumns: Seq[String],
      outputMode: OutputMode): Sink = {
    val sinkParameters = KustoDataSourceUtils.parseSinkParameters(parameters)
    KustoSinkProvider.validateStreamingWriteOptions(sinkParameters.writeOptions)

    new KustoSink(
      sinkParameters.sourceParametersResults.kustoCoordinates,
      if (sinkParameters.sourceParametersResults.keyVaultAuth.isDefined) {
        val paramsFromKeyVault = KeyVaultUtils.getAadAppParametersFromKeyVault(
          sinkParameters.sourceParametersResults.keyVaultAuth.get)
        KustoDataSourceUtils.mergeKeyVaultAndOptionsAuthentication(
          paramsFromKeyVault,
          Some(sinkParameters.sourceParametersResults.authenticationParameters))
      } else sinkParameters.sourceParametersResults.authenticationParameters,
      sinkParameters.writeOptions,
      sinkParameters.sourceParametersResults.clientRequestProperties)
  }
}

object KustoSinkProvider {

  /**
   * Every micro-batch reuses the same options, so an `ingestIfNotExists` tag written by the first
   * batch would make every later batch skip silently while Spark marks it as done.
   */
  private[kusto] def validateStreamingWriteOptions(writeOptions: WriteOptions): Unit = {
    val tags =
      writeOptions.maybeSparkIngestionProperties.flatMap(props => Option(props.ingestIfNotExists))
    if (tags.exists(!_.isEmpty)) {
      throw new InvalidParameterException("ingestIfNotExists is not supported by the streaming sink: every micro-batch uses the " +
        "same tags, so all batches after the first would be skipped. Remove ingestIfNotExists " +
        "from the ingestion properties, or use foreachBatch with tags that are unique per batch.")
    }
  }
}
