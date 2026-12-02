// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.data.ClientRequestProperties

/** The SDK's JSON omits tracing headers, and the SDK object itself is not serializable. */
private[v2] final case class IngestV2RequestContext(
    json: String,
    clientRequestId: String,
    application: String,
    user: String)
    extends Serializable {
  def restore(): ClientRequestProperties = {
    val properties = ClientRequestProperties.fromString(json)
    properties.setClientRequestId(clientRequestId)
    properties.setApplication(application)
    properties.setUser(user)
    properties
  }
}

private[v2] object IngestV2RequestContext {
  def capture(properties: ClientRequestProperties): Option[IngestV2RequestContext] =
    Option(properties).map(p =>
      IngestV2RequestContext(p.toString, p.getClientRequestId, p.getApplication, p.getUser))
}
