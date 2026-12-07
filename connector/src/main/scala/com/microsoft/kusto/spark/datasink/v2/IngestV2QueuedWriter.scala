// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.azure.storage.blob.{BlobContainerClient, BlobContainerClientBuilder}
import com.azure.storage.blob.models.ParallelTransferOptions
import com.azure.storage.common.Utility
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.models.{Format, IngestRequestProperties}
import com.microsoft.azure.kusto.ingest.v2.source.{BlobSource, CompressionType}
import com.microsoft.azure.storage.OperationContext
import com.microsoft.azure.storage.blob.{BlobRequestOptions, CloudBlockBlob}
import com.microsoft.kusto.spark.datasink.{
  CountingWriter,
  IngestionFormat,
  RowCSVWriterUtils,
  StorageTokenProvider,
  WriteMode,
  WriteOptions
}
import com.microsoft.kusto.spark.utils.{
  KustoConstants => KCONST,
  KustoDataSourceUtils => KDSU,
  KustoQueryUtils
}
import org.apache.spark.TaskContext
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.types.StructType

import java.io.{BufferedWriter, OutputStream, OutputStreamWriter}
import java.net.{URI, URLDecoder}
import java.nio.charset.StandardCharsets
import java.time.format.DateTimeFormatter
import java.time.{Duration, Instant, LocalDate, OffsetDateTime, ZoneId, ZoneOffset}
import java.util.concurrent.{CompletableFuture, ExecutionException, TimeUnit, TimeoutException}
import java.util.zip.GZIPOutputStream
import java.util.{TimeZone, UUID}
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters._
import scala.util.Try

/**
 * Writes one Spark partition as gzipped CSV blobs to the storage chosen from the ingestion
 * configuration and submits them, in batches, through the ingest-v2 queued client.
 */
object IngestV2QueuedWriter {
  private val myName = this.getClass.getSimpleName
  private[v2] val SubmitTimeoutMinutes = 10L
  private val formatter: DateTimeFormatter =
    DateTimeFormatter.ofPattern("HH-mm-ss-SSSSSS").withZone(ZoneId.systemDefault)

  /** Like the existing path, blobs sealed because they are full skip batching unless disabled. */
  private[v2] def requestProperties(
      writeOptions: WriteOptions,
      fullBlob: Boolean): IngestRequestProperties =
    IngestV2RequestProperties.build(
      writeOptions.maybeSparkIngestionProperties,
      IngestionFormat.CSV,
      forceSkipBatching =
        fullBlob && !writeOptions.kustoCustomDebugWriteOptions.disableFlushImmediately,
      enableTracking = writeOptions.writeMode == WriteMode.Transactional)

  def ingestPartition(
      rows: Iterator[InternalRow],
      schema: StructType,
      database: String,
      table: String,
      queuedClient: QueuedIngestClient,
      targets: UploadTargets,
      maxBlobsPerBatch: Int,
      maxBlobSizeBytes: Long,
      writeOptions: WriteOptions,
      batchIdForTracing: String,
      configSource: IngestionConfigSource): List[IngestV2SubmittedOperation] = {

    val partitionId = TaskContext.getPartitionId()
    val timeZone = TimeZone.getTimeZone(writeOptions.timeZone).toZoneId
    val blobNamePrefix =
      KustoQueryUtils.simplifyName(s"${database}_${table}_${writeOptions.requestId}")
    val props = requestProperties(writeOptions, fullBlob = false)
    val fullBlobProps = requestProperties(writeOptions, fullBlob = true)
    val target =
      BlobTarget(
        targets.pathFor(partitionId),
        partitionId,
        targets.isLake,
        writeOptions,
        configSource)

    val pendingFull = ListBuffer[String]()
    val operations = ListBuffer[IngestV2SubmittedOperation]()
    var blobNumber = 0
    var current: Option[V2BlobWriteResource] = None

    def batchLimit(): Int = currentBatchLimit(maxBlobsPerBatch, configSource)

    def submitFull(): Unit = {
      if (pendingFull.nonEmpty) {
        operations ++= inBatches(pendingFull.toList, batchLimit _) { batch =>
          submit(queuedClient, database, table, batch, fullBlobProps)
        }
        pendingFull.clear()
      }
    }

    def seal(): Option[String] = current.map { blob =>
      blob.close()
      current = None
      blobNumber += 1
      blob.blobUrl
    }

    try {
      for (row <- rows) {
        val blob = current.getOrElse {
          val name =
            s"${blobNamePrefix}_${UUID.randomUUID()}_${partitionId}_${blobNumber}_" +
              s"${formatter.format(Instant.now())}_spark.csv.gz"
          val created = target.newBlob(name)
          current = Some(created)
          created
        }
        RowCSVWriterUtils.writeRowAsCSV(row, schema, timeZone, blob.csvWriter)
        if (blob.csvWriter.getCounter >= maxBlobSizeBytes) {
          seal().foreach(pendingFull += _)
          if (pendingFull.size >= batchLimit()) submitFull()
        }
      }
      submitFull()
      seal().foreach(last =>
        operations += submit(queuedClient, database, table, List(last), props))
    } catch {
      case e: Throwable =>
        current.foreach(_.abort())
        throw e
    }

    KDSU.logInfo(
      myName,
      s"Partition $partitionId ($batchIdForTracing): wrote $blobNumber blob(s) to " +
        s"${if (targets.isLake) "lake folder" else "storage container"}, submitted " +
        s"${operations.size} ingestion operation(s), requestId: ${writeOptions.requestId}")
    operations.toList
  }

  /**
   * Submits blobs that are already uploaded. The SDK does not retry, so the connector resends the
   * submission (with the same blobs and source ids), within at most 5 attempts in total:
   *   - when the service certainly did not take it: throttling (429), service unavailable (503)
   *     or a connection that could not be opened;
   *   - once, when the outcome is unknown: the request timed out, or the connection failed before
   *     the answer was read in full (even after a success status, if the rest was cut off). The
   *     service may already have queued the blobs, so this can duplicate data. The existing path
   *     also resends a queue message whose post failed. Without the resend the task fails, and
   *     Spark may rerun it (if its retry settings allow), which writes the rows again too.
   *     Certificate failures are not resent. An answer read in full (other than 429/503 without
   *     an operation id) is not resent, and nothing is resent once the task is cancelled.
   *
   * The operation id is required only when the operation is going to be awaited (tracking on).
   */
  private[v2] def submit(
      queuedClient: QueuedIngestClient,
      database: String,
      table: String,
      blobUrls: List[String],
      props: IngestRequestProperties,
      format: Format = Format.csv,
      compression: CompressionType = CompressionType.GZIP): IngestV2SubmittedOperation = {
    val sources: java.util.List[BlobSource] = blobUrls.map { url =>
      new BlobSource(url, format, UUID.randomUUID(), compression)
    }.asJava
    val deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(SubmitTimeoutMinutes)
    val response = withSubmitRetries(deadline, s"$database.$table") { left =>
      awaitSubmit(queuedClient.ingestAsyncJava(database, table, sources, props), left)
    }
    val operationId = Option(response.getIngestResponse)
      .flatMap(r => Option(r.getIngestionOperationId))
      .map(_.trim)
      .filter(_.nonEmpty)
    if (operationId.isEmpty && Option(props.getEnableTracking).exists(_.booleanValue())) {
      throw new IllegalStateException(
        "The ingestion service accepted the blobs but returned no operation id")
    }
    IngestV2SubmittedOperation(
      operationId.getOrElse(""),
      database,
      table,
      response.getIngestionType.name(),
      blobUrls.size)
  }

  private[v2] val MaxSubmitAttempts = 5
  private[v2] val MaxUnansweredResends = 1
  private[v2] val SubmitRetryBaseMillis = 2000L
  private[v2] val SubmitRetryMaxMillis = 30000L
  private val StatusInMessage = """Status: (\d{3})""".r.unanchored
  private val OperationIdInMessage = """OperationId (\S+)\s*$""".r.unanchored

  private[v2] def withSubmitRetries[T](
      deadlineNanos: Long,
      target: String,
      sleep: Long => Unit = Thread.sleep)(call: Long => T): T = {
    var attempt = 1
    var unansweredResends = 0
    while (true) {
      val left = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime())
      try return call(math.max(1L, left))
      catch {
        case e: Exception
            if attempt < MaxSubmitAttempts && !isCancelled(e) && (isSafeToResubmit(e) ||
              (unansweredResends < MaxUnansweredResends && isUnanswered(e))) =>
          val unanswered = !isSafeToResubmit(e)
          val cap = math.min(SubmitRetryMaxMillis, SubmitRetryBaseMillis << (attempt - 1))
          val wait = java.util.concurrent.ThreadLocalRandom.current().nextLong(cap / 2, cap + 1)
          val remaining = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime())
          if (wait >= remaining) throw e
          if (unanswered) unansweredResends += 1
          KDSU.logWarn(
            myName,
            s"Submitting blobs to '$target' failed (attempt $attempt of $MaxSubmitAttempts), " +
              (if (unanswered)
                 "the outcome is unknown, so the service may have taken them; resending once"
               else "retrying") + s" in ${wait}ms: ${IngestV2Redaction.describe(e)}")
          sleep(wait)
          if (isCancelled(e) || System.nanoTime() >= deadlineNanos) throw e
          attempt += 1
      }
    }
    throw new IllegalStateException("unreachable")
  }

  private def causes(e: Throwable): List[Throwable] =
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).take(10).toList

  /** True when the task is being cancelled, so nothing should be resent. */
  private[v2] def isCancelled(e: Throwable): Boolean =
    Thread.currentThread().isInterrupted ||
      Option(TaskContext.get()).exists(_.isInterrupted()) ||
      causes(e).exists {
        case _: InterruptedException | _: java.nio.channels.ClosedByInterruptException |
            _: java.util.concurrent.CancellationException =>
          true
        case _ => false
      }

  /**
   * True only when the service cannot have accepted the request: it was throttled or unavailable
   * and returned no operation id, or the connection could not be made.
   */
  private[v2] def isSafeToResubmit(e: Throwable): Boolean = e match {
    case ie: IngestException =>
      httpStatus(ie).exists(s => s == 429 || s == 503) && !hasOperationId(ie)
    case _ =>
      causes(e).exists {
        case _: java.net.ConnectException | _: java.net.UnknownHostException => true
        case _ => false
      }
  }

  /**
   * True when the outcome of the request is unknown: the SDK request timed out or the connection
   * failed before the answer was read in full (any I/O error; the SDK reports the answers it
   * reads as [[IngestException]]). The service may still have taken the request. The connector's
   * own deadline (a `TimeoutException`), task cancellation and certificate failures (which will
   * not go away) are not included.
   */
  private[v2] def isUnanswered(e: Throwable): Boolean = e match {
    case _: IngestException => false
    case _ =>
      val chain = causes(e)
      !isCancelled(e) && chain.exists(_.isInstanceOf[java.io.IOException]) &&
      !chain.exists {
        case _: java.security.cert.CertificateException |
            _: javax.net.ssl.SSLPeerUnverifiedException =>
          true
        case _ => false
      }
  }

  /** The SDK adds "OperationId <id>" (or "N/A") to the message of a failed queued submission. */
  private[v2] def hasOperationId(e: IngestException): Boolean =
    Option(e.getMessage).exists {
      case OperationIdInMessage(id) => !id.equalsIgnoreCase("N/A")
      case _ => false
    }

  /** The SDK puts the HTTP status in `failureCode` or, for queued submissions, in the message. */
  private[v2] def httpStatus(e: IngestException): Option[Int] =
    Option(e.getFailureCode)
      .map(_.intValue())
      .orElse(Option(e.getMessage).collect { case StatusInMessage(code) =>
        code.toInt
      })

  /**
   * The service's current limit of blobs per request, never above the planned one. The SDK
   * rejects larger requests, and the limit may have been lowered since the write was planned.
   */
  private[v2] def currentBatchLimit(planned: Int, configSource: IngestionConfigSource): Int =
    configSource.current().map(c => math.min(c.maxBlobsPerBatch, planned)).getOrElse(planned)

  /** Submits `items` in order, sizing each batch with the limit read just before it is sent. */
  private[v2] def inBatches[T, R](items: List[T], limit: () => Int)(
      send: List[T] => R): List[R] = {
    val results = List.newBuilder[R]
    var rest = items
    while (rest.nonEmpty) {
      val (batch, remaining) = rest.splitAt(math.max(1, limit()))
      results += send(batch)
      rest = remaining
    }
    results.result()
  }

  /** A new blob is only started with a SAS that stays valid at least this long. */
  private[v2] val SasExpiryMargin: Duration = Duration.ofMinutes(30)

  /**
   * The storage container for a new blob. The SAS read when the write was planned may expire
   * during a long write (the service renews it; the existing path also reads it again for every
   * blob), so the container is taken from the current configuration; a SAS that expires soon is
   * renewed, and the blob is not started if no newer one can be read. Only storage containers are
   * used, even if the configuration now prefers lake folders.
   */
  private[v2] def containerForNewBlob(
      planned: String,
      slot: Int,
      configSource: IngestionConfigSource,
      now: () => Instant = () => Instant.now()): String = {
    def pick(config: Option[IngestionConfig]): String =
      config
        .map(_.blobPaths)
        .filter(_.nonEmpty)
        .map(paths => paths(Math.floorMod(slot, paths.size)))
        .getOrElse(planned)
    def usable(url: String): Boolean =
      SasExpiry.of(url).forall(_.isAfter(now().plus(SasExpiryMargin)))

    val observedAt = System.nanoTime()
    val current = pick(configSource.current())
    if (usable(current)) {
      current
    } else {
      val renewed = pick(configSource.renew(observedAt))
      if (usable(renewed)) renewed
      else {
        throw new IllegalStateException(
          s"The SAS of the ingestion storage container expires within " +
            s"${SasExpiryMargin.toMinutes} minutes and no newer one could be read from the " +
            "ingestion configuration")
      }
    }
  }

  /** Waits for a submission with a hard upper bound, unwrapping the SDK's error. */
  private[v2] def awaitSubmit[T](future: CompletableFuture[T], timeoutMillis: Long): T = {
    try future.get(timeoutMillis, TimeUnit.MILLISECONDS)
    catch {
      case _: TimeoutException =>
        future.cancel(true)
        throw new TimeoutException(
          s"Submitting blobs to ingest-v2 did not finish within $SubmitTimeoutMinutes minutes")
      case e: ExecutionException if e.getCause != null => throw e.getCause
    } finally {
      if (!future.isDone) future.cancel(true)
    }
  }

  /**
   * Where the blobs of one partition are written. Lake folders are written with AAD tokens from
   * the StorageTokenProvider; storage containers with the SAS from the configuration.
   */
  private sealed trait BlobTarget {
    def newBlob(name: String): V2BlobWriteResource
  }

  private object BlobTarget {
    def apply(
        path: String,
        slot: Int,
        isLake: Boolean,
        writeOptions: WriteOptions,
        configSource: IngestionConfigSource): BlobTarget =
      if (isLake) {
        new LakeTarget(
          path,
          writeOptions.storageTokenProvider.getOrElse(
            throw new IllegalStateException(
              "Uploading to a OneLake lake folder requires a storage token provider " +
                "(storageTokenProviderClasspath)")))
      } else {
        new SasContainerTarget(path, slot, configSource)
      }
  }

  private final class SasContainerTarget(
      planned: String,
      slot: Int,
      configSource: IngestionConfigSource)
      extends BlobTarget {
    override def newBlob(name: String): V2BlobWriteResource = {
      val containerUrlWithSas = containerForNewBlob(planned, slot, configSource)
      val idx = containerUrlWithSas.indexOf('?')
      val (baseUrl, sas) =
        if (idx < 0) (containerUrlWithSas, "")
        else (containerUrlWithSas.substring(0, idx), containerUrlWithSas.substring(idx + 1))
      val blobUrl = if (sas.isEmpty) s"$baseUrl/$name" else s"$baseUrl/$name?$sas"
      val blob = new CloudBlockBlob(new URI(blobUrl))
      val options = new BlobRequestOptions()
      options.setConcurrentRequestCount(4)
      // The storage library logs full request URLs (with the SAS) when logging is enabled.
      val context = new OperationContext()
      context.setLoggingEnabled(false)
      V2BlobWriteResource(blob.openOutputStream(null, options, context), blobUrl)
    }
  }

  private final class LakeTarget(lakeFolder: String, tokenProvider: StorageTokenProvider)
      extends BlobTarget {
    private val location = LakeFolderLocation.parse(lakeFolder)
    private val containerClient: BlobContainerClient = new BlobContainerClientBuilder()
      .endpoint(location.containerUrl)
      .credential(new StorageProviderTokenCredential(tokenProvider))
      .buildClient()

    override def newBlob(name: String): V2BlobWriteResource = {
      val blobClient = containerClient.getBlobClient(location.blobPath(name))
      // Null request conditions overwrite, like getBlobOutputStream(true).
      val stream = blobClient.getBlockBlobClient
        .getBlobOutputStream(LakeUpload.TransferOptions, null, null, null, null)
      V2BlobWriteResource(stream, location.blobUrl(name))
    }
  }
}

private[v2] object LakeUpload {
  // Same memory per open blob as the storage-container path (4 blocks of 4 MiB in flight).
  val TransferOptions: ParallelTransferOptions = new ParallelTransferOptions()
    .setBlockSizeLong(4L * 1024 * 1024)
    .setMaxConcurrency(4)
}

/**
 * A lake folder URL split like the .NET SDK (`Kusto.Ingest.Common/Storage/LakeFolder.cs`): the
 * ".dfs." host label is replaced by ".blob.", the first path segment is the container (the
 * workspace) and the rest is the folder inside it. The URL is otherwise used exactly as returned
 * by the service; the host is not derived or checked here.
 */
private[v2] final case class LakeFolderLocation(
    containerUrl: String,
    folder: String,
    rawFolder: String) {

  /** Blob name inside the container, for the storage SDK (not URL encoded). */
  def blobPath(name: String): String = if (folder.isEmpty) name else s"$folder/$name"

  /**
   * URL of a blob in this folder, sent to the service. The folder keeps its '/' separators, like
   * the .NET client's `BlobClient.Uri`; the Java SDK's `getBlobUrl` encodes them as "%2F", which
   * the service cannot parse as a OneLake path.
   */
  def blobUrl(name: String): String =
    (Seq(containerUrl) ++ Seq(rawFolder).filter(_.nonEmpty) :+ Utility.urlEncode(name))
      .mkString("/")
}

private[v2] object LakeFolderLocation {
  def parse(lakeFolder: String): LakeFolderLocation = {
    val uri = new URI(lakeFolder.trim.replace(".dfs.", ".blob."))
    if (!"https".equalsIgnoreCase(uri.getScheme) || uri.getHost == null) {
      throw new IllegalArgumentException("The lake folder must be an absolute https URL")
    }
    val segments = Option(uri.getRawPath).getOrElse("").split('/').filter(_.nonEmpty)
    if (segments.isEmpty) {
      throw new IllegalArgumentException("The lake folder URL has no container segment")
    }
    LakeFolderLocation(
      containerUrl = s"https://${uri.getRawAuthority}/${segments.head}",
      folder = segments.tail.map(s => new URI(s"/$s").getPath.stripPrefix("/")).mkString("/"),
      rawFolder = segments.tail.mkString("/"))
  }
}

/** One gzipped CSV blob being written. */
private[v2] final case class V2BlobWriteResource(target: OutputStream, blobUrl: String) {
  private val gzip = new ReleasableGzipOutputStream(target)
  private val buffer =
    new BufferedWriter(
      new OutputStreamWriter(gzip, StandardCharsets.UTF_8),
      1000 * KCONST.DefaultBufferSize)
  val csvWriter: CountingWriter = CountingWriter(buffer)

  /** Flushes and commits the blob. */
  def close(): Unit = buffer.close()

  override def toString: String =
    s"V2BlobWriteResource(${IngestV2Redaction.redact(blobUrl)})"

  /** Best-effort release after a failure; the uncommitted blob is discarded by the service. */
  def abort(): Unit = {
    gzip.release()
    try target.close()
    catch { case _: Exception => }
  }
}

/** Reads the expiry ("se") of a SAS URL. */
private[v2] object SasExpiry {
  def of(url: String): Option[Instant] = {
    val query = url.indexOf('?')
    if (query < 0) None
    else
      url
        .substring(query + 1)
        .split('&')
        .collectFirst {
          case p if p.length > 3 && p.substring(0, 3).equalsIgnoreCase("se=") => p.substring(3)
        }
        .flatMap(v => Try(URLDecoder.decode(v, "UTF-8")).toOption)
        .flatMap(parse)
  }

  private def parse(value: String): Option[Instant] =
    Try(Instant.parse(value))
      .orElse(Try(OffsetDateTime.parse(value).toInstant))
      .orElse(Try(LocalDate.parse(value).atStartOfDay(ZoneOffset.UTC).toInstant))
      .toOption
}

/** GZIP stream whose native compressor can be freed without writing to the target. */
private[v2] final class ReleasableGzipOutputStream(target: OutputStream)
    extends GZIPOutputStream(target) {
  def release(): Unit = `def`.end()
}
