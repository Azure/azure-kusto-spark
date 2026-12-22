// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.ingest.v2.KustoBaseApiClient
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient
import com.microsoft.azure.kusto.ingest.v2.infrastructure.ApiClient

import scala.util.control.NonFatal

/**
 * The pinned SDK (0.0.2-beta) omits HTTP disposal from both clients' public lifecycle, so the
 * HTTP clients are reached through internal fields. If an SDK update renames them, `validate`
 * fails with an ordinary exception, before any client is created, so the write uses the existing
 * path instead of failing.
 */
private[v2] object IngestV2SdkLifecycle {
  private final case class Fields(
      queuedApi: java.lang.reflect.Field,
      apiDelegate: java.lang.reflect.Field,
      clientDelegate: java.lang.reflect.Field)

  private def field(owner: Class[_], name: String): java.lang.reflect.Field = {
    val result = owner.getDeclaredField(name)
    result.setAccessible(true)
    result
  }

  private lazy val lookup: Either[Throwable, Fields] =
    try {
      Right(
        Fields(
          field(classOf[QueuedIngestClient], "apiClient"),
          field(classOf[KustoBaseApiClient], "api$delegate"),
          field(classOf[ApiClient], "client$delegate")))
    } catch {
      // A missing or changed SDK class surfaces as a LinkageError, which NonFatal does not cover.
      case e @ (NonFatal(_) | _: LinkageError) => Left(e)
    }

  private def fields: Fields = lookup.fold(
    e =>
      throw new IllegalStateException(
        "The ingest-v2 SDK on the class path does not match the version this connector was " +
          "built with",
        e),
    identity)

  def validate(): Unit = fields

  def initialize(client: QueuedIngestClient): io.ktor.client.HttpClient =
    initialize(fields.queuedApi.get(client).asInstanceOf[KustoBaseApiClient])

  def initialize(client: KustoBaseApiClient): io.ktor.client.HttpClient =
    fields.clientDelegate
      .get(client.getApi)
      .asInstanceOf[kotlin.Lazy[_]]
      .getValue
      .asInstanceOf[io.ktor.client.HttpClient]

  def close(client: QueuedIngestClient): Unit =
    try client.close()
    finally close(fields.queuedApi.get(client).asInstanceOf[KustoBaseApiClient])

  def close(client: KustoBaseApiClient): Unit = {
    val api = fields.apiDelegate.get(client).asInstanceOf[kotlin.Lazy[_]]
    if (api.isInitialized) {
      val http = fields.clientDelegate.get(api.getValue).asInstanceOf[kotlin.Lazy[_]]
      if (http.isInitialized) http.getValue.asInstanceOf[io.ktor.client.HttpClient].close()
    }
  }
}
