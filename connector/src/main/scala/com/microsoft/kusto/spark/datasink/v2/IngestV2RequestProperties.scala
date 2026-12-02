// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.fasterxml.jackson.databind.ObjectMapper
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestRequestPropertiesBuilder
import com.microsoft.azure.kusto.ingest.v2.common.models.mapping.{ColumnMapping, IngestionMapping}
import com.microsoft.azure.kusto.ingest.v2.common.models.mapping.IngestionMapping.IngestionMappingType
import com.microsoft.azure.kusto.ingest.v2.models.IngestRequestProperties
import com.microsoft.kusto.spark.datasink.IngestionFormat.IngestionFormat
import com.microsoft.kusto.spark.datasink.{IngestionFormat, SparkIngestionProperties}

import java.time.{OffsetDateTime, ZoneOffset}
import scala.jdk.CollectionConverters._
import scala.util.Try

/**
 * Translates supported properties without silently discarding data-binding or extent metadata.
 */
private[v2] object IngestV2RequestProperties {
  private val mapper = new ObjectMapper()
  private val MappingFields = Set("columnName", "columnType", "properties")

  private def nonEmpty(list: java.util.List[String]): Option[java.util.List[String]] =
    Option(list).filter(!_.isEmpty)

  private def nonBlank(value: String): Option[String] = Option(value).filter(_.trim.nonEmpty)

  def compatibilityReason(properties: Option[SparkIngestionProperties]): Option[String] =
    properties.flatMap { p =>
      if (nonBlank(p.csvMapping).isDefined && nonBlank(p.csvMappingNameReference).isDefined)
        Some("both inline and named CSV mappings are set")
      else if (nonBlank(p.csvMapping).isDefined && parseCsvMapping(p.csvMapping).isEmpty)
        Some("the inline CSV mapping requires the existing ingestion path")
      else None
    }

  private[v2] def parseCsvMapping(json: String): Option[java.util.List[ColumnMapping]] =
    Try(mapper.readTree(json)).toOption
      .filter(n => n != null && n.isArray && n.size() > 0)
      .flatMap { array =>
        val parsed = array.elements().asScala.toList.map { node =>
          val fieldsOk = node.isObject && node.fieldNames().asScala.forall(MappingFields.contains)
          val name = Option(node.get("columnName")).filter(_.isTextual).map(_.asText())
          val columnType = Option(node.get("columnType")).filter(_.isTextual).map(_.asText())
          val properties = Option(node.get("properties")).filterNot(_.isNull)
          val propertiesOk =
            properties.forall(p => p.isObject && p.fields().asScala.forall(_.getValue.isTextual))
          if (fieldsOk && propertiesOk && name.exists(_.trim.nonEmpty) && columnType.isDefined) {
            val props = new java.util.LinkedHashMap[String, String]()
            properties.foreach(
              _.fields().asScala.foreach(e => props.put(e.getKey, e.getValue.asText())))
            Some(new ColumnMapping(name.get, columnType.get, props))
          } else None
        }
        if (parsed.forall(_.isDefined)) Some(parsed.flatten.asJava) else None
      }

  def build(
      properties: Option[SparkIngestionProperties],
      format: IngestionFormat,
      enableTracking: Boolean,
      forceSkipBatching: Boolean = false): IngestRequestProperties = {
    properties.foreach { p =>
      val inline = nonBlank(p.csvMapping).isDefined
      val reference = nonBlank(p.csvMappingNameReference).isDefined
      require(
        format != IngestionFormat.Parquet || (!inline && !reference),
        "A CSV mapping cannot be used with the parquet ingestion format")
      require(
        !(inline && reference),
        "Both an inline CSV mapping and a mapping reference are set")
      require(
        !inline || parseCsvMapping(p.csvMapping).isDefined,
        "The inline CSV mapping is not in the form produced by the connector")
    }

    val builder = IngestRequestPropertiesBuilder.create().withEnableTracking(enableTracking)
    properties.foreach { p =>
      if (p.flushImmediately) builder.withSkipBatching(true)
      nonEmpty(p.dropByTags).foreach(builder.withDropByTags)
      nonEmpty(p.ingestByTags).foreach(builder.withIngestByTags)
      nonEmpty(p.additionalTags).foreach(builder.withAdditionalTags)
      nonEmpty(p.ingestIfNotExists).foreach(builder.withIngestIfNotExists)
      Option(p.creationTime).foreach(t =>
        builder.withCreationTime(OffsetDateTime.ofInstant(t, ZoneOffset.UTC)))
      nonBlank(p.csvMappingNameReference).foreach(ref =>
        builder.withIngestionMapping(new IngestionMapping(ref, IngestionMappingType.CSV)))
      nonBlank(p.csvMapping)
        .flatMap(parseCsvMapping)
        .foreach(columns =>
          builder.withIngestionMapping(new IngestionMapping(columns, IngestionMappingType.CSV)))
    }
    if (forceSkipBatching) builder.withSkipBatching(true)
    builder.build()
  }
}
