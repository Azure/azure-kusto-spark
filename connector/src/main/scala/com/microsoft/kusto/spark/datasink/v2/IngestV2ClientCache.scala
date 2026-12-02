// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.kusto.spark.authentication.KustoAuthentication
import com.microsoft.kusto.spark.utils.{KustoDataSourceUtils => KDSU}

import scala.concurrent.duration.FiniteDuration

/**
 * Per-JVM cache of IngestV2ClientProvider instances, keyed by DM URL and every field of the
 * authentication (see [[IngestV2CredentialKey]]). A lease protects a provider for the full SDK
 * call.
 */
object IngestV2ClientCache {
  private val myName = this.getClass.getSimpleName

  private final case class CacheKey(
      dmUrl: String,
      credential: IngestV2CredentialKey,
      connectorVersion: String)

  private val cache = new IngestV2BoundedCache[CacheKey, IngestV2ClientProvider](
    128,
    key => {
      KDSU.logInfo(myName, s"Creating IngestV2ClientProvider for DM: ${key.dmUrl}")
      new IngestV2ClientProvider(key.dmUrl, key.credential.authentication, key.connectorVersion)
    },
    _.close())

  def withClient[T](
      dmUrl: String,
      authentication: KustoAuthentication,
      connectorVersion: String,
      timeout: FiniteDuration)(
      f: com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient => T): T =
    cache.use(
      CacheKey(dmUrl, new IngestV2CredentialKey(authentication), connectorVersion),
      timeout)(p => f(p.queuedClient))

  /** Closes and removes all cached clients (tests). */
  def clearCache(): Unit = {
    cache.clear()
  }

  def size(): Int = cache.size
}
