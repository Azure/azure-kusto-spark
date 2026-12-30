// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark

import com.microsoft.kusto.spark.KustoTestUtils.getSystemTestOptions
import com.microsoft.kusto.spark.common.KustoDebugOptions
import com.microsoft.kusto.spark.datasink.{KustoSinkOptions, KustoWriter}
import com.microsoft.kusto.spark.datasink.v2.{
  IngestV2ConfigurationProvider,
  IngestV2WriterOrchestrator
}
import com.microsoft.kusto.spark.utils.{KustoDataSourceUtils => KDSU}
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.scalatest.flatspec.AnyFlatSpec

/**
 * Exercises service-driven routing without changing tables. Actual ingestion and no-fallback
 * assertions live in KustoSinkIngestV2E2E.
 */
class KustoSinkAutoDetectionE2E extends AnyFlatSpec {
  private lazy val connection = getSystemTestOptions
  // Spark passes options as a CaseInsensitiveMap, and token providers are looked up by that type.
  private def parameters(enabled: Boolean) = KDSU.parseSinkParameters(
    CaseInsensitiveMap(
      Map(
        KustoSinkOptions.KUSTO_CLUSTER -> connection.cluster,
        KustoSinkOptions.KUSTO_DATABASE -> connection.database,
        KustoSinkOptions.KUSTO_TABLE -> "IngestV2Routing",
        KustoSinkOptions.KUSTO_ACCESS_TOKEN -> connection.accessToken,
        // Needed for the plan to accept OneLake uploads; never called, nothing is written here.
        KustoSinkOptions.KUSTO_STORAGE_TOKEN_PROVIDER_CLASSPATH ->
          "com.microsoft.kusto.spark.datasink.v2.IngestV2DeferredStorageTestProvider",
        KustoDebugOptions.KUSTO_ENABLE_INGEST_V2 -> enabled.toString)))

  "Ingest-v2 routing" should "require explicit opt-in even on a v2-enabled service" taggedAs KustoE2E in {
    val sink = parameters(enabled = false)
    val source = sink.sourceParametersResults
    assert(
      KustoWriter
        .planIngestV2(source.kustoCoordinates, source.authenticationParameters, sink.writeOptions)
        .isEmpty)
  }

  it should "select a route matching the service configuration after opt-in" taggedAs KustoE2E in {
    val sink = parameters(enabled = true)
    val source = sink.sourceParametersResults
    val config = IngestV2ConfigurationProvider
      .getConfiguration(
        IngestV2WriterOrchestrator.dmUrl(source.kustoCoordinates),
        source.authenticationParameters)
      .get
    val selected = KustoWriter.planIngestV2(
      source.kustoCoordinates,
      source.authenticationParameters,
      sink.writeOptions)
    assert(
      selected.isDefined == config.isV2Preferred,
      s"Selected route does not match the service's ingestion preference: $config")
    selected.foreach { plan =>
      assert(plan.targets.isLake == config.selectUploadTargets().isLake)
    }
  }
}
