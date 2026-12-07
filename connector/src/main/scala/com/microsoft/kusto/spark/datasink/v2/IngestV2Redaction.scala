// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import scala.util.matching.Regex

/**
 * Removes SAS tokens from text before it is logged or put in an exception. Storage container URLs
 * from the ingestion configuration carry a SAS in their query string, and SDK or storage errors
 * may quote those URLs.
 */
private[kusto] object IngestV2Redaction {
  val Redacted = "<redacted>"
  private val MaxDepth = 16

  // The query string of an http(s) URL, also inside JSON text where "/" may be written "\/" and
  // any character as a backslash-u escape. It ends at whitespace, quotes or another backslash escape.
  private val UrlQuery =
    """(?i)(https?:\\?/\\?/(?:\\/|[^\s?#"'<>\\])++)\?(?:\\u[0-9a-f]{4}|\\/|[^\s#"'<>\\])*+""".r
  // A signature outside a recognisable URL, also URL-encoded ("sig%3D"), JSON-escaped
  // ("sig\u003d") or after "\u0026". The value may itself hold JSON escapes; it ends at "&",
  // an escaped "&" or a character that cannot be part of it.
  private val Signature =
    """(?i)((?<![a-z])sig(?:=|%3D|\\u003d))(?:\\u(?!0026)[0-9a-f]{4}|\\/|[^&\s"'<>\\])++""".r

  def redact(text: String): String =
    if (text == null) null
    else {
      val withoutQueries =
        UrlQuery.replaceAllIn(text, m => Regex.quoteReplacement(s"${m.group(1)}?$Redacted"))
      Signature.replaceAllIn(withoutQueries, m => Regex.quoteReplacement(m.group(1) + Redacted))
    }

  /** `e.toString` without SAS tokens, for log messages. */
  def describe(e: Throwable): String = redact(String.valueOf(e))

  /**
   * Returns `e` itself when no message in its cause chain (or suppressed exceptions) carries a
   * SAS. Otherwise the affected exceptions, and those above them, are replaced by
   * [[IngestV2RedactedException]] with the redacted message, the original class name and stack
   * trace. Exceptions below them keep their type, so checks on the cause chain still work.
   */
  def sanitize(e: Throwable): Throwable = rebuild(e, 0)

  /**
   * Runs `body` and rethrows its non-fatal errors sanitized (for code running in Spark tasks).
   */
  def sanitizingErrors[T](body: => T): T =
    try body
    catch { case scala.util.control.NonFatal(e) => throw sanitize(e) }

  private def isClean(t: Throwable): Boolean = {
    val message = t.getMessage
    redact(message) == message && {
      val text = String.valueOf(t)
      redact(text) == text
    }
  }

  private def rebuild(t: Throwable, depth: Int): Throwable = {
    if (t == null) {
      null
    } else if (depth >= MaxDepth) {
      // Deeper causes are not inspected, so they are dropped.
      val hasMore = t.getCause != null || t.getSuppressed.nonEmpty
      if (isClean(t) && !hasMore) t else redacted(t, null, Seq.empty)
    } else {
      val cause = Option(t.getCause).filter(_ ne t).orNull
      val newCause = rebuild(cause, depth + 1)
      val suppressed = t.getSuppressed.toSeq
      val newSuppressed = suppressed.map(rebuild(_, depth + 1))
      val unchanged = (newCause eq cause) &&
        newSuppressed.zip(suppressed).forall { case (a, b) => a eq b }
      if (unchanged && isClean(t)) t else redacted(t, newCause, newSuppressed)
    }
  }

  private def redacted(t: Throwable, cause: Throwable, suppressed: Seq[Throwable]): Throwable = {
    val copy = new IngestV2RedactedException(t.getClass.getName, redact(t.getMessage), cause)
    copy.setStackTrace(t.getStackTrace)
    suppressed.foreach(copy.addSuppressed)
    copy
  }
}

/** An exception whose message had a SAS token removed; `originalClass` is the replaced type. */
private[kusto] final class IngestV2RedactedException(
    val originalClass: String,
    message: String,
    cause: Throwable)
    extends RuntimeException(message, cause) {
  override def toString: String =
    Option(getMessage).fold(originalClass)(m => s"$originalClass: $m")
}
