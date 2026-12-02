// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import java.util.concurrent.Executor
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.{ExecutionContext, Future}

/** A fresh thread inherits the caller's Spark local properties, unlike a shared thread pool. */
private[kusto] object IngestV2Async {
  private val counter = new AtomicLong()
  def submit[A](stage: String)(work: => A): Future[A] = {
    val executor = new Executor {
      override def execute(command: Runnable): Unit = {
        val thread = new Thread(command, s"kusto-spark-v2-$stage-${counter.incrementAndGet()}")
        thread.setDaemon(true)
        thread.start()
      }
    }
    Future(work)(ExecutionContext.fromExecutor(executor))
  }
}
