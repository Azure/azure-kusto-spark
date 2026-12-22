// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.ingest.v2.builders.QueuedIngestClientBuilder
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient
import com.microsoft.kusto.spark.authentication.KustoAuthentication
import com.microsoft.azure.kusto.ingest.v2.common.models.ClientDetails
import com.microsoft.kusto.spark.utils.{KustoDataSourceUtils => KDSU}
import org.apache.spark.SPARK_VERSION

import scala.collection.JavaConverters._

/**
 * Lazily builds the ingest-v2 SDK queued client for one DM endpoint and authentication.
 */
class IngestV2ClientProvider(
    dmUrl: String,
    authentication: KustoAuthentication,
    connectorVersion: String) {

  private val myName = this.getClass.getSimpleName
  @volatile private var queuedClientCreated = false

  lazy val queuedClient: QueuedIngestClient = {
    IngestV2SdkLifecycle.validate()
    KDSU.logInfo(myName, s"Creating QueuedIngestClient for DM: $dmUrl")
    val client = QueuedIngestClientBuilder
      .create(dmUrl)
      .withAuthentication(IngestV2Authentication.createTokenCredential(authentication, dmUrl))
      .withConnectorClientDetails(
        IngestV2ClientProvider.ConnectorName,
        KDSU.Version,
        false,
        null,
        null,
        null,
        IngestV2ClientProvider.TraceFields)
      .withConfiguration(new IngestV2ConfigurationCache(dmUrl, authentication))
      .build()
    IngestV2SdkLifecycle.initialize(client)
    queuedClientCreated = true
    client
  }

  def close(): Unit = {
    if (queuedClientCreated) {
      try IngestV2SdkLifecycle.close(queuedClient)
      catch {
        case e: Exception =>
          KDSU.logDebug(
            myName,
            s"Ignoring failure while closing the ingest client: ${IngestV2Redaction.describe(e)}")
      }
    }
  }
}

object IngestV2ClientProvider {

  /**
   * Traced as "Kusto.Spark.Connector:{version}", like the existing path, plus "ingest:v2" so the
   * service can tell ingest-v2 requests apart. The user name is not sent.
   */
  private[v2] val ConnectorName = "Spark.Connector"
  private[v2] val TraceFields: java.util.Map[String, String] =
    Map("spark.version" -> SPARK_VERSION, "ingest" -> "v2").asJava

  private[v2] def clientDetails: ClientDetails =
    ClientDetails.Companion.fromConnectorDetails(
      ConnectorName,
      KDSU.Version,
      false,
      null,
      null,
      null,
      TraceFields)
}
