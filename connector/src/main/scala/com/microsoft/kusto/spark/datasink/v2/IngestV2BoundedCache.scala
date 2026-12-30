// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import scala.collection.mutable
import scala.concurrent.duration._
import scala.util.control.NonFatal

private[kusto] final class IngestV2CacheTimeoutException
    extends java.util.concurrent.TimeoutException(
      "Timed out waiting for an idle ingest-v2 client")

/**
 * Entries remain leased until their callers finish; eviction never closes an active client.
 * Entries unused for `idleTimeout` are closed on a later `use`, so keys that are never reused
 * (for example a new access token per write) do not keep clients open. Clients are closed outside
 * the lock.
 */
private[v2] final class IngestV2BoundedCache[K, V](
    capacity: Int,
    create: K => V,
    close: V => Unit,
    idleTimeout: FiniteDuration = 10.minutes,
    now: () => Long = () => System.nanoTime()) {
  require(capacity > 0)

  private final class Entry(val value: V, var users: Int, var lastUsed: Long)
  private val entries = mutable.Map.empty[K, Entry]

  def use[T](key: K, timeout: FiniteDuration = 30.seconds)(f: V => T): T = {
    val toClose = mutable.ArrayBuffer.empty[V]
    val entry =
      try
        synchronized {
          val idleSince = now() - idleTimeout.toNanos
          entries.toList.foreach { case (k, e) =>
            if (k != key && e.users == 0 && e.lastUsed - idleSince < 0) {
              entries.remove(k)
              toClose += e.value
            }
          }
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
                entries.remove(oldKey)
                toClose += old.value
              }
              new Entry(create(key), 0, now())
            })
          selected.users += 1
          selected
        }
      finally closeAll(toClose)
    try f(entry.value)
    finally
      synchronized {
        entry.users -= 1
        entry.lastUsed = now()
        notifyAll()
      }
  }

  private def closeAll(values: Iterable[V]): Unit =
    values.foreach(v =>
      try close(v)
      catch { case NonFatal(_) => () })

  def clear(): Unit = synchronized {
    require(entries.values.forall(_.users == 0), "Cannot clear an active ingest-v2 cache")
    entries.values.foreach(e => close(e.value))
    entries.clear()
  }

  def size: Int = synchronized { entries.size }
}
