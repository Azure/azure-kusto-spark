// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import java.util.concurrent.Executor
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.{ExecutionContext, Future}

private[kusto] object IngestV2Async {
  private val sequence = new AtomicLong()

  def submit[T](stage: String)(work: => T): Future[T] = {
    val context = ExecutionContext.fromExecutor(new Executor {
      override def execute(command: Runnable): Unit = {
        // A fresh child inherits Spark's cloned local properties and the caller's classloader.
        val thread = new Thread(command, s"kusto-spark-v2-$stage-${sequence.incrementAndGet()}")
        thread.setDaemon(true)
        thread.start()
      }
    })
    Future(work)(context)
  }
}
