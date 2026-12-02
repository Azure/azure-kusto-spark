// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import scala.collection.mutable
import scala.concurrent.duration._

private[kusto] final class IngestV2CacheTimeoutException
    extends java.util.concurrent.TimeoutException(
      "Timed out waiting for an idle ingest-v2 client")

/** Entries remain leased until their callers finish; eviction never closes an active client. */
private[v2] final class IngestV2BoundedCache[K, V](
    capacity: Int,
    create: K => V,
    close: V => Unit) {
  require(capacity > 0)

  private final class Entry(val value: V, var users: Int, var lastUsed: Long)
  private val entries = mutable.Map.empty[K, Entry]

  def use[T](key: K, timeout: FiniteDuration = 30.seconds)(f: V => T): T = {
    val entry = synchronized {
      val deadline = timeout.fromNow
      while (!entries.contains(key) && entries.size >= capacity &&
        !entries.values.exists(_.users == 0)) {
        val remaining = deadline.timeLeft
        if (remaining <= Duration.Zero) throw new IngestV2CacheTimeoutException
        wait(math.max(1L, remaining.toMillis))
      }
      val selected = entries.getOrElseUpdate(
        key, {
          if (entries.size >= capacity) {
            val (oldKey, old) = entries.iterator.filter(_._2.users == 0).minBy(_._2.lastUsed)
            close(old.value)
            entries.remove(oldKey)
          }
          new Entry(create(key), 0, System.nanoTime())
        })
      selected.users += 1
      selected
    }
    try f(entry.value)
    finally
      synchronized {
        entry.users -= 1
        entry.lastUsed = System.nanoTime()
        notifyAll()
      }
  }

  def clear(): Unit = synchronized {
    require(entries.values.forall(_.users == 0), "Cannot clear an active ingest-v2 cache")
    entries.values.foreach(e => close(e.value))
    entries.clear()
  }

  def size: Int = synchronized { entries.size }
}
