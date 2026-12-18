// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.data.ClientRequestProperties
import com.microsoft.kusto.spark.authentication.KustoUserPromptAuthentication
import com.microsoft.kusto.spark.common.KustoCoordinates
import com.microsoft.kusto.spark.datasink._
import com.microsoft.kusto.spark.utils.KustoCustomDebugWriteOptions
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Differential tests: ingest-v2 must behave like the existing (legacy) ingestion path. */
class IngestV2ParityTests extends AnyFlatSpec with Matchers {
  private val spark = SparkSession
    .builder()
    .config(
      new SparkConf()
        .setMaster("local[*]")
        .setAppName("IngestV2ParityTests")
        .set("spark.testing", "true")
        .set("spark.ui.enabled", "false"))
    .getOrCreate()
  private def options: WriteOptions =
    WriteOptions(kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())

  "Executor request context" should "preserve parameters, options and tracing headers across Spark serialization" in {
    // The executor-side move captures the caller's request properties, like the existing path.
    val original = new ClientRequestProperties()
    original.setClientRequestId("caller-request")
    original.setApplication("caller-application")
    original.setUser("caller-user")
    original.setOption("deferpartialqueryfailures", java.lang.Boolean.TRUE)
    original.setParameter("test_parameter", "parameter-value")
    val restored = spark.sparkContext
      .parallelize(Seq(1), 1)
      .map { _ =>
        (
          original.getClientRequestId,
          original.getApplication,
          original.getUser,
          original.getOption("deferpartialqueryfailures"),
          original.getParameter("test_parameter"))
      }
      .collect()
      .head
    restored shouldBe ((
      "caller-request",
      "caller-application",
      "caller-user",
      java.lang.Boolean.TRUE,
      "parameter-value"))
  }

  "CSV full blobs" should "match legacy forced flush while preserving final-remainder user settings" in {
    for (full <- Seq(false, true); disable <- Seq(false, true); userFlush <- Seq(false, true)) {
      val props = new SparkIngestionProperties(flushImmediately = userFlush)
      val legacy = props.toIngestionProperties("db", "table")
      if (full && !disable) legacy.setFlushImmediately(true)
      val v2 = IngestV2QueuedWriter.requestProperties(
        options.copy(
          maybeSparkIngestionProperties = Some(props),
          kustoCustomDebugWriteOptions =
            KustoCustomDebugWriteOptions(disableFlushImmediately = disable)),
        fullBlob = full)
      withClue(s"full=$full, disableFlushImmediately=$disable, flushImmediately=$userFlush: ") {
        Option(v2.getSkipBatching).contains(
          java.lang.Boolean.TRUE) shouldBe legacy.getFlushImmediately
      }
    }
  }

  "Compatibility routing" should "retain native mappings and legacy-only authentication without SDK requests" in {
    val native = """[{"Column":"a","Properties":{"Ordinal":"0"}}]"""
    val props = new SparkIngestionProperties(csvMapping = native)
    props
      .toIngestionProperties("db", "table")
      .getAdditionalProperties
      .get("ingestionMapping") shouldBe native
    IngestV2RequestProperties.unsupportedReason(Some(props), IngestionFormat.CSV) shouldBe defined

    // An unreachable DM: the user-prompt authentication must be rejected before any request.
    val coordinates = KustoCoordinates(
      "https://engine.kusto.windows.net",
      "engine",
      "db",
      Some("table"),
      ingestionUrl = Some("https://ingest-unreachable.invalid"))
    try {
      KustoWriter.planIngestV2(
        coordinates,
        KustoUserPromptAuthentication("tenant"),
        options.copy(enableIngestV2 = true)) shouldBe None
    } finally IngestV2ConfigurationProvider.clearCache()
  }
}
