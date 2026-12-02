// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.ingest.v2.KustoBaseApiClient
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient
import com.microsoft.azure.kusto.ingest.v2.infrastructure.ApiClient

/** The pinned 0.0.1-beta SDK omits HTTP disposal from both clients' public lifecycle. */
private[v2] object IngestV2SdkLifecycle {
  private def field(owner: Class[_], name: String): java.lang.reflect.Field = {
    val result = owner.getDeclaredField(name)
    result.setAccessible(true)
    result
  }

  private val queuedApi = field(classOf[QueuedIngestClient], "apiClient")
  private val apiDelegate = field(classOf[KustoBaseApiClient], "api$delegate")
  private val clientDelegate = field(classOf[ApiClient], "client$delegate")

  // Resolve the pinned fields before any submission, not for the first time during eviction.
  def validate(): Unit = ()

  def initialize(client: QueuedIngestClient): io.ktor.client.HttpClient =
    initialize(queuedApi.get(client).asInstanceOf[KustoBaseApiClient])

  def initialize(client: KustoBaseApiClient): io.ktor.client.HttpClient =
    clientDelegate
      .get(client.getApi)
      .asInstanceOf[kotlin.Lazy[_]]
      .getValue
      .asInstanceOf[io.ktor.client.HttpClient]

  def close(client: QueuedIngestClient): Unit =
    try client.close()
    finally close(queuedApi.get(client).asInstanceOf[KustoBaseApiClient])

  def close(client: KustoBaseApiClient): Unit = {
    val api = apiDelegate.get(client).asInstanceOf[kotlin.Lazy[_]]
    if (api.isInitialized) {
      val http = clientDelegate.get(api.getValue).asInstanceOf[kotlin.Lazy[_]]
      if (http.isInitialized) http.getValue.asInstanceOf[io.ktor.client.HttpClient].close()
    }
  }
}
