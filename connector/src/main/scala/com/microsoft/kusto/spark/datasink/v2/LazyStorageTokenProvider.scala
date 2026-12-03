// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.kusto.spark.datasink.StorageTokenProvider

private[kusto] final class LazyStorageTokenProvider(
    classpath: String,
    parameters: Map[String, String])
    extends StorageTokenProvider {

  private lazy val delegate: StorageTokenProvider =
    Thread
      .currentThread()
      .getContextClassLoader
      .loadClass(classpath)
      .getConstructor(parameters.getClass)
      .newInstance(parameters)
      .asInstanceOf[StorageTokenProvider]

  def initialize(): Unit = { val _ = delegate }

  override def getToken: String = delegate.getToken
}
