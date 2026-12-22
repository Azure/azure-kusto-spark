// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.utils

import com.microsoft.kusto.spark.datasink.{
  KustoSinkProvider,
  KustoWriter,
  SparkIngestionProperties,
  WriteOptions
}
import org.apache.commons.lang3.builder.EqualsBuilder
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.prop.TableDrivenPropertyChecks.forAll
import org.scalatest.prop.Tables.Table

import java.time.{Clock, Instant}
import java.util.Collections

class SparkIngestionPropertiesTest extends AnyFlatSpec {

  "props" should "be same after clone" in {
    val ingestByTags = new java.util.ArrayList[String]
    val tag = "dummyTag"
    ingestByTags.add(tag)

    val sp = new SparkIngestionProperties(
      flushImmediately = true,
      csvMappingNameReference = "mapy",
      ingestByTags = ingestByTags,
      creationTime = Instant.now(Clock.systemUTC()),
      ingestIfNotExists = ingestByTags,
      additionalTags = ingestByTags,
      csvMapping = "[{\"Column\": \"a\", \"Properties\": {\"Ordinal\": \"0\"}}]")
    val stringProps = sp.toString
    val spFromString = SparkIngestionProperties.fromString(stringProps)

    assert(EqualsBuilder.reflectionEquals(spFromString, sp))
    val ingestByTags2 = new java.util.ArrayList[String]
    val tag2 = "dummyTag2"
    ingestByTags.add(tag2)
    sp.ingestByTags = ingestByTags2
    assert(!EqualsBuilder.reflectionEquals(spFromString, sp))

    val ingestionProperties = spFromString
      .toIngestionProperties("database", "tableName")
    val cloned = SparkIngestionProperties.cloneIngestionProperties(ingestionProperties)
    assert(EqualsBuilder.reflectionEquals(ingestionProperties, cloned))
  }

  "staging table properties" should "not change the user's ingestIfNotExists tags" in {
    val userProps = new SparkIngestionProperties(
      ingestIfNotExists = java.util.Arrays.asList("tag1"),
      ingestByTags = java.util.Arrays.asList("tag1"))
    val staging = KustoWriter.getSparkIngestionProperties(
      WriteOptions(
        maybeSparkIngestionProperties = Some(userProps),
        kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions()))

    assert(staging.ingestIfNotExists.isEmpty)
    assert(staging.ingestByTags == java.util.Arrays.asList("tag1"))
    staging.csvMapping = "changed"
    assert(userProps.ingestIfNotExists == java.util.Arrays.asList("tag1"))
    assert(userProps.csvMapping == null)
  }

  "streaming sink" should "reject ingestIfNotExists, which would skip every later micro-batch" in {
    def options(props: Option[SparkIngestionProperties]) =
      WriteOptions(
        maybeSparkIngestionProperties = props,
        kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())

    val error = intercept[java.security.InvalidParameterException] {
      KustoSinkProvider.validateStreamingWriteOptions(
        options(
          Some(new SparkIngestionProperties(
            ingestIfNotExists = java.util.Arrays.asList("tag1"),
            ingestByTags = java.util.Arrays.asList("tag1")))))
    }
    assert(error.getMessage.contains("ingestIfNotExists"))

    KustoSinkProvider.validateStreamingWriteOptions(options(None))
    KustoSinkProvider.validateStreamingWriteOptions(
      options(Some(new SparkIngestionProperties(ingestByTags = java.util.Arrays.asList("tag1")))))
    KustoSinkProvider.validateStreamingWriteOptions(
      options(Some(new SparkIngestionProperties(ingestIfNotExists = new java.util.ArrayList()))))
  }

  // This will be called only for WriteOption "Stream"
  "validateStreamingProperties" should "validate unsupported properties" in {
    val testCombinations =
      Table(
        ("ingestByTags", "dropByTags", "additionalTags", "creationTime", "isInvalid"),
        (
          Collections.emptyList[String](),
          Collections.emptyList[String](),
          Collections.emptyList[String](),
          Instant.now(Clock.systemUTC()),
          true),
        (
          Collections.singletonList("ingestTag"),
          Collections.emptyList[String](),
          Collections.emptyList[String](),
          null,
          true),
        (
          Collections.emptyList[String](),
          Collections.singletonList("dropTag"),
          Collections.emptyList[String](),
          null,
          true),
        (
          Collections.singletonList("ingestTag"),
          Collections.singletonList("dropTag"),
          Collections.singletonList("additionalTag"),
          Instant.now(Clock.systemUTC()),
          true),
        (
          Collections.emptyList[String](),
          Collections.emptyList[String](),
          Collections.emptyList[String](),
          null,
          false))
    forAll(testCombinations) {
      (ingestByTags, dropByTags, additionalTags, creationTime, isInvalid) =>
        val sp = new SparkIngestionProperties(false)
        // Set these properties
        sp.ingestByTags = ingestByTags
        sp.dropByTags = dropByTags
        sp.creationTime = creationTime
        sp.additionalTags = additionalTags
        if (isInvalid) {
          assertThrows[IllegalArgumentException](sp.validateStreamingProperties())
        }
    }
  }
}
