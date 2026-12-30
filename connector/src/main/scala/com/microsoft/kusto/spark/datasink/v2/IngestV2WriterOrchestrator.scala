// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.data.ClientRequestProperties
import com.fasterxml.jackson.databind.JsonNode
import com.microsoft.kusto.spark.authentication.KustoAuthentication
import com.microsoft.kusto.spark.common.KustoCoordinates
import com.microsoft.kusto.spark.datasink.IngestionFormat.IngestionFormat
import com.microsoft.kusto.spark.datasink.{
  IngestionFormat,
  SchemaAdjustmentMode,
  WriteMode,
  WriteOptions
}
import com.microsoft.kusto.spark.utils.CslCommandsGenerator.{
  generateTableAlterAutoDeletePolicy,
  generateTableAlterMergePolicyCommand
}
import com.microsoft.kusto.spark.utils.KustoConstants.IngestSkippedTrace
import com.microsoft.kusto.spark.utils.{
  ContainerProvider,
  ExtendedKustoClient,
  KustoClientCache,
  KustoIngestionUtils,
  KustoConstants => KCONST,
  KustoDataSourceUtils => KDSU
}
import org.apache.http.client.utils.URIBuilder
import org.apache.spark.SparkContext
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.types.StructType

import java.net.URI
import java.time.{Duration, Instant}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Await
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/**
 * Runs a queued or transactional write through ingest-v2.
 *
 * `plan` is called before the write changes anything and decides whether ingest-v2 can handle the
 * write at all. `write` is called by KustoWriter after the shared preparation (schema checks,
 * table and staging table creation) and mirrors the existing path: queued writes go straight to
 * the table and are not awaited; transactional writes go to the staging table, are awaited, and
 * are then moved to the table.
 *
 * A failure is turned into an IngestV2FallbackException (so KustoWriter retries on the existing
 * path) only when no data can reach the target table twice: either nothing was submitted yet, or
 * the write is transactional with a connector-owned staging table that is dropped first and the
 * move to the target table has not started.
 */
object IngestV2WriterOrchestrator {
  private val myName = this.getClass.getSimpleName

  /** Decisions taken before the write starts. */
  final case class Plan(
      dmUrl: String,
      config: IngestionConfig,
      targets: UploadTargets,
      format: IngestionFormat,
      authentication: KustoAuthentication)

  /** State prepared by KustoWriter for this write. */
  final case class WriteContext(
      data: DataFrame,
      coordinates: KustoCoordinates,
      authentication: KustoAuthentication,
      writeOptions: WriteOptions,
      stagingWriteOptions: WriteOptions,
      tmpTableName: String,
      crp: ClientRequestProperties,
      tableExists: Boolean,
      kustoClient: ExtendedKustoClient,
      sinkStartTime: Instant,
      batchIdIfExists: String)

  /** The DM endpoint, derived exactly like the existing ingestion client does. */
  def dmUrl(coordinates: KustoCoordinates): String =
    coordinates.ingestionUrl.getOrElse(
      new URIBuilder()
        .setScheme("https")
        .setHost(KDSU.IngestPrefix + new URI(coordinates.clusterUrl).getHost)
        .toString)

  /** Why the write's own settings need the existing path; asks the service nothing. */
  def unsupportedReason(writeOptions: WriteOptions): Option[String] =
    if (writeOptions.writeMode == WriteMode.KustoStreaming) {
      Some("streaming writes always use the existing path")
    } else if (writeOptions.maybeIngestionBlobStorage.exists(_.nonEmpty)) {
      Some("a user-provided ingestion storage is set")
    } else if (writeOptions.kustoCustomDebugWriteOptions.ensureNoDuplicatedBlobs) {
      Some("ensureNoDuplicatedBlobs is set")
    } else {
      // What CSV cannot send, Parquet cannot either; `plan` adds the Parquet-only limits.
      IngestV2RequestProperties.unsupportedReason(
        writeOptions.maybeSparkIngestionProperties,
        IngestionFormat.CSV)
    }

  /**
   * Returns the plan, or why this write must use the existing path. The write's own settings are
   * checked before, by [[unsupportedReason]].
   */
  def plan(
      coordinates: KustoCoordinates,
      authentication: KustoAuthentication,
      writeOptions: WriteOptions,
      config: IngestionConfig): Either[String, Plan] = {
    val dm = dmUrl(coordinates)
    Try(config.selectUploadTargets()) match {
      case Failure(e) => Left(IngestV2Redaction.redact(e.getMessage))
      case Success(targets) =>
        val format = effectiveFormat(writeOptions.ingestionFormat, targets)
        val generatesCsvMapping =
          writeOptions.adjustSchema == SchemaAdjustmentMode.GenerateDynamicCsvMapping ||
            writeOptions.kustoCustomDebugWriteOptions.addSourceLocationTransform
        val untrustedLakeFolder =
          if (targets.isLake) targets.paths.find(p => !isTrustedLakeFolder(p)) else None
        if (untrustedLakeFolder.isDefined) {
          Left(
            "the service returned a lake folder that is not on a known OneLake host: " +
              Try(new URI(untrustedLakeFolder.get).getHost).getOrElse("<invalid URL>"))
        } else if (format == IngestionFormat.CSV && targets.isLake && writeOptions.storageTokenProvider.isEmpty) {
          Left(
            "the service asks for OneLake uploads but no storage token provider " +
              "(storageTokenProviderClasspath) is configured")
        } else if (format == IngestionFormat.Parquet && generatesCsvMapping) {
          Left("a generated CSV mapping cannot be used with the parquet ingestion format")
        } else {
          // The format is only known now, so a CSV mapping on a Parquet write is found here.
          IngestV2RequestProperties.unsupportedReason(
            writeOptions.maybeSparkIngestionProperties,
            format) match {
            case Some(reason) => Left(reason)
            case None =>
              Try {
                if (format == IngestionFormat.CSV && targets.isLake) {
                  writeOptions.storageTokenProvider.foreach {
                    case provider: LazyStorageTokenProvider => provider.initialize()
                    case _ =>
                  }
                }
                IngestV2ClientCache
                  .withClient(dm, authentication, writeOptions.timeout)(_ => ())
              } match {
                case Failure(e: IngestV2CacheTimeoutException) => throw e
                case Failure(e) =>
                  Left(s"could not create the ingest-v2 client: ${IngestV2Redaction.describe(e)}")
                case Success(_) => Right(Plan(dm, config, targets, format, authentication))
              }
          }
        }
    }
  }

  /**
   * Workspace hosts used with Private Link: `{workspaceid}.z{xy}.dfs|blob.fabric.microsoft.com`
   * (https://learn.microsoft.com/fabric/onelake/onelake-manage-inbound-access), with an optional
   * environment prefix such as "daily-".
   */
  private val WorkspaceOneLakeHost =
    """(?i)^[0-9a-f]{32}\.z[0-9a-f]{2}\.(?:[a-z0-9]+-)?(?:dfs|blob|onelake)\.fabric\.microsoft\.com$""".r

  /**
   * Storage tokens are only ever sent to OneLake hosts. Lake folders may use the ".dfs." or the
   * ".blob." form of a host; both are checked against the same OneLake host list.
   */
  private[v2] def isTrustedLakeFolder(path: String): Boolean =
    Try(new URI(path.trim)).toOption.exists { uri =>
      "https".equalsIgnoreCase(uri.getScheme) && Option(uri.getHost).exists { host =>
        val dfsHost = host.toLowerCase(java.util.Locale.ROOT).replace(".blob.", ".dfs.")
        WorkspaceOneLakeHost.pattern.matcher(host).matches() ||
        ContainerProvider.isSupportedApiOneLakeHost(s"https://$dfsHost/")
      }
    }

  /** Parquet is written with Spark's writer over abfss, which only works for lake folders. */
  private[v2] def effectiveFormat(
      requested: IngestionFormat,
      targets: UploadTargets): IngestionFormat =
    if (requested == IngestionFormat.Parquet && !targets.isLake) {
      KDSU.logWarn(
        myName,
        "The parquet ingestion format needs OneLake lake folders, but the service returned " +
          "storage containers; writing CSV instead")
      IngestionFormat.CSV
    } else {
      requested
    }

  /**
   * Parquet columns are matched by name, CSV columns by position. When Parquet was asked for but
   * the data is written as CSV (the plan chose CSV, the existing path is used, or ingest-v2 fell
   * back at run time), the DataFrame columns must be in the table's order.
   */
  private[kusto] def validateCsvFallback(
      options: WriteOptions,
      selected: Option[IngestionFormat],
      sourceSchema: StructType,
      targetSchema: Array[JsonNode],
      runtimeFallback: Boolean = false): Unit = {
    def blank(value: String) = Option(value).forall(_.trim.isEmpty)
    val identityMapping =
      options.adjustSchema == SchemaAdjustmentMode.NoAdjustment &&
        !options.kustoCustomDebugWriteOptions.addSourceLocationTransform &&
        options.maybeSparkIngestionProperties.forall { properties =>
          blank(properties.csvMapping) && blank(properties.csvMappingNameReference)
        }
    val changesBinding = !selected.contains(IngestionFormat.Parquet) || runtimeFallback
    if (options.enableIngestV2 && options.writeMode != WriteMode.KustoStreaming &&
      options.ingestionFormat == IngestionFormat.Parquet &&
      changesBinding && identityMapping && targetSchema.nonEmpty) {
      KustoIngestionUtils.forceAdjustSchema(sourceSchema, targetSchema)
    }
  }

  /**
   * @param onAsyncFallback
   *   called (inside the background task) when an asynchronous write must be repeated on the
   *   existing path; synchronous writes throw the IngestV2FallbackException instead
   */
  def write(
      plan: Plan,
      ctx: WriteContext,
      onAsyncFallback: IngestV2FallbackException => Unit): Unit = {
    val options = ctx.writeOptions
    KDSU.logInfo(
      myName,
      s"Writing to '${ctx.coordinates.database}.${ctx.coordinates.table.get}' with ingest-v2 " +
        s"(mode: ${options.writeMode}, format: ${plan.format}, upload: ${plan.targets}), " +
        s"requestId: ${options.requestId} ${ctx.batchIdIfExists}")
    if (options.isAsync) {
      IngestV2Async
        .submit("write") {
          try run(plan, ctx, allowFallback = true)
          catch { case fallback: IngestV2FallbackException => onAsyncFallback(fallback) }
        }
        .onComplete {
          case Success(_) =>
          case Failure(e) =>
            KDSU.reportExceptionAndThrow(
              myName,
              e,
              "writing data with ingest-v2",
              ctx.coordinates.clusterUrl,
              ctx.coordinates.database,
              ctx.coordinates.table.get,
              options.requestId,
              shouldNotThrow = true)
            KDSU.logError(
              myName,
              "The exception is not visible in the driver since we're in async mode")
        }
      KDSU.logInfo(
        myName,
        s"asynchronous write to Kusto table '${ctx.coordinates.table.get}' in progress")
    } else {
      run(plan, ctx, allowFallback = true)
    }
  }

  /** How far a write got; updated by the finalizer thread, read when the write fails. */
  private[kusto] final class WriteProgress {
    @volatile var dataMayBeSubmitted = false
    @volatile var commitStarted = false
  }

  /**
   * Whether a failed write may be repeated on the existing path. Nothing may have reached the
   * target yet, and any submitted data must only be able to land in a staging table this write
   * owns (the retry uses a different one).
   */
  private[kusto] def mayRetryOnExistingPath(
      progress: WriteProgress,
      ownsStagingTable: Boolean,
      error: Throwable): Boolean =
    !progress.commitStarted && (!progress.dataMayBeSubmitted || ownsStagingTable) &&
      permitsFallback(error)

  private def run(plan: Plan, ctx: WriteContext, allowFallback: Boolean): Unit = {
    val options = ctx.writeOptions
    val transactional = options.writeMode == WriteMode.Transactional
    val ownsStagingTable = transactional && options.userTempTableName.isEmpty
    val progress = new WriteProgress

    try {
      val submitted = runJob(plan, ctx, () => progress.dataMayBeSubmitted = true)
      if (transactional) {
        finalizeWithOptions(options) {
          finalizeTransactional(plan, ctx, submitted.operations, progress)
        }
      } else {
        KDSU.logInfo(
          myName,
          s"Queued ${submitted.count} ingestion operation(s) for '${ctx.coordinates.table.get}', " +
            s"requestId: ${options.requestId} ${ctx.batchIdIfExists}")
      }
    } catch {
      // The finalizer may still be moving extents. It owns cleanup; a retry could duplicate data.
      case e: FinalizationTimeoutException => throw e
      case e: UncertainCommitException => throw e
      case NonFatal(raw) =>
        val e = IngestV2Redaction.sanitize(raw)
        if (ownsStagingTable && !progress.commitStarted) {
          releaseStagingTable(ctx, progress)
        }
        if (allowFallback && mayRetryOnExistingPath(progress, ownsStagingTable, raw)) {
          throw new IngestV2FallbackException(
            s"ingest-v2 write failed before any data could reach '${ctx.coordinates.table.get}': $e",
            e,
            stagingTableUsed = ownsStagingTable)
        }
        throw e
    }
  }

  @scala.annotation.tailrec
  private[v2] def isCacheTimeout(error: Throwable): Boolean =
    if (error == null) false
    else if (error.isInstanceOf[IngestV2CacheTimeoutException]) true
    else isCacheTimeout(error.getCause)

  @scala.annotation.tailrec
  private[kusto] def permitsFallback(error: Throwable): Boolean =
    if (error == null) true
    else
      error match {
        case _: InterruptedException | _: java.util.concurrent.CancellationException |
            _: IngestV2CacheTimeoutException | _: FinalizationTimeoutException |
            _: UncertainCommitException | _: RowTooLargeException =>
          false
        case spark: org.apache.spark.SparkThrowable
            if Option(spark.getErrorClass).exists(_.startsWith("SPARK_JOB_CANCELLED")) =>
          false
        case _ => permitsFallback(error.getCause)
      }

  private[kusto] final class UncertainCommitException(cause: Throwable)
      extends IllegalStateException(
        "The ingest-v2 extent-move job failed after dispatch; the move may still complete. " +
          "The staging table is preserved. Do not retry without checking the destination.",
        cause)

  private[kusto] def withFinalizationCleanup(finalize: => Unit)(
      cleanup: Boolean => Unit): Unit = {
    var completed = false
    var uncertain = false
    try {
      finalize
      completed = true
    } catch {
      case e: UncertainCommitException =>
        uncertain = true
        throw e
    } finally {
      if (!uncertain) cleanup(completed)
    }
  }

  private[v2] final class FinalizationTimeoutException(cause: Throwable)
      extends java.util.concurrent.TimeoutException(
        "Timed out finalizing ingest-v2. Finalization may still complete; its outcome is uncertain. " +
          "Do not retry the write without checking the destination.") {
    initCause(cause)
  }

  private[v2] def awaitFinalization(timeout: FiniteDuration)(finalize: => Unit): Unit = {
    val result = IngestV2Async.submit("finalize")(finalize)
    try Await.ready(result, timeout)
    catch {
      case e: java.util.concurrent.TimeoutException => throw new FinalizationTimeoutException(e)
    }
    result.value.get.get
  }

  private[v2] def finalizeWithOptions(options: WriteOptions)(finalize: => Unit): Unit =
    if (options.isAsync) finalize
    else awaitFinalization(options.timeout)(finalize)

  private[kusto] def runFinalizationStep(
      sparkContext: SparkContext,
      pollingOnDriver: Boolean,
      description: String,
      uncertainCommit: Boolean = false)(driver: () => Unit, executor: () => Unit): Unit = {
    def guarded(step: => Unit): Unit =
      try step
      catch {
        case e: InterruptedException if uncertainCommit =>
          Thread.currentThread().interrupt()
          throw new UncertainCommitException(e)
        case NonFatal(e) if uncertainCommit => throw new UncertainCommitException(e)
      }

    if (pollingOnDriver) guarded(driver())
    else {
      val previous = sparkContext.getLocalProperty("spark.job.description")
      try {
        sparkContext.setJobDescription(description)
        guarded(
          sparkContext
            .parallelize(Seq(1), numSlices = 1)
            .foreachPartition(_ => IngestV2Redaction.sanitizingErrors(executor())))
      } finally sparkContext.setJobDescription(previous)
    }
  }

  // Nothing has been moved if protecting the staging table fails, so only the move is uncertain.
  private[kusto] def protectAndMoveExtents(sparkContext: SparkContext, pollingOnDriver: Boolean)(
      protectOnDriver: () => Unit,
      protectOnExecutor: () => Unit,
      moveOnDriver: () => Unit,
      moveOnExecutor: () => Unit,
      beforeMove: () => Unit = () => ()): Unit = {
    runFinalizationStep(sparkContext, pollingOnDriver, "Protecting staging table from merge")(
      protectOnDriver,
      protectOnExecutor)
    // Runs on the driver: from here on the data may reach the target table.
    beforeMove()
    runFinalizationStep(
      sparkContext,
      pollingOnDriver,
      "Moving extents to target table",
      uncertainCommit = true)(moveOnDriver, moveOnExecutor)
  }

  /** Operations are only kept when they are awaited (transactional writes). */
  private final case class Submitted(operations: List[IngestV2SubmittedOperation], count: Long)

  private def runJob(plan: Plan, ctx: WriteContext, markSubmitted: () => Unit): Submitted = {
    val options = ctx.stagingWriteOptions
    val database = ctx.coordinates.database
    val transactional = options.writeMode == WriteMode.Transactional
    val table = if (transactional) ctx.tmpTableName else ctx.coordinates.table.get
    IngestV2TestHooks.lastWrite = Some((plan.format, plan.targets.isLake))

    if (plan.format == IngestionFormat.Parquet) {
      val operations =
        IngestV2ClientCache.withClient(plan.dmUrl, plan.authentication, options.timeout) {
          client =>
            IngestV2ParquetWriter.ingestDataFrame(
              ctx.data,
              database,
              table,
              client,
              // Spark writes all files of one write into one folder; writes are spread over folders.
              plan.targets.pathFor(options.requestId.hashCode),
              plan.config.maxBlobsPerBatch,
              plan.config.maxDataSizeBytes,
              options,
              markSubmitted,
              new CachedIngestionConfigSource(plan.dmUrl, plan.authentication))
        }
      Submitted(if (transactional) operations else Nil, operations.size.toLong)
    } else {
      val dmUrl = plan.dmUrl
      val authentication = plan.authentication
      val targets = plan.targets
      val maxBlobsPerBatch = plan.config.maxBlobsPerBatch
      val maxDataSize = plan.config.maxDataSizeBytes
      val maxBlobSize = math.min(options.batchLimit.toLong * KCONST.OneMegaByte, maxDataSize)
      val schema = ctx.data.schema
      val batchId = ctx.batchIdIfExists
      val rdd = ctx.data.queryExecution.toRdd
      val results = rdd.sparkContext.collectionAccumulator[IngestV2SubmittedOperation]
      val submittedCount = rdd.sparkContext.longAccumulator
      markSubmitted()
      rdd.foreachPartition { rows: Iterator[InternalRow] =>
        if (rows.hasNext) {
          val operations = IngestV2Redaction.sanitizingErrors {
            IngestV2ClientCache.withClient(dmUrl, authentication, options.timeout) { client =>
              IngestV2QueuedWriter.ingestPartition(
                rows,
                schema,
                database,
                table,
                client,
                targets,
                maxBlobsPerBatch,
                maxBlobSize,
                maxDataSize,
                options,
                batchId,
                new CachedIngestionConfigSource(dmUrl, authentication))
            }
          }
          submittedCount.add(operations.size.toLong)
          if (transactional) operations.foreach(results.add)
          if (operations.nonEmpty && IngestV2TestHooks.failAfterSubmit) {
            throw new IllegalStateException("test hook: failing after a submission was accepted")
          }
        }
      }
      Submitted(results.value.asScala.toList, submittedCount.value)
    }
  }

  /**
   * Mirrors FinalizeHelper on the existing path: wait for every operation, re-check ingest-by
   * tags, protect the staging table from merges and move its extents to the table, then drop it.
   * The tags are checked after waiting, right before the move, so a write that finished meanwhile
   * is seen. This is still not atomic with the move.
   */
  private def finalizeTransactional(
      plan: Plan,
      ctx: WriteContext,
      operations: List[IngestV2SubmittedOperation],
      progress: WriteProgress): Unit = {
    val options = ctx.writeOptions
    val coordinates = ctx.coordinates
    var skipped = false

    withFinalizationCleanup {
      val sparkContext = ctx.data.sparkSession.sparkContext
      val dm = plan.dmUrl
      val authentication = plan.authentication
      val poll = () => {
        if (operations.nonEmpty) {
          IngestV2ClientCache.withClient(dm, authentication, options.timeout) { client =>
            IngestV2StatusTracker.waitForCompletion(
              operations,
              client,
              Duration.ofMillis(options.timeout.toMillis),
              options.requestId)
          }
        }
      }
      runFinalizationStep(sparkContext, options.pollingOnDriver, "Polling on ingestion results")(
        poll,
        poll)

      // The target exists by now even if this write created it, so its tags are always checked.
      if (!ctx.kustoClient.shouldIngestData(
          coordinates,
          options.maybeSparkIngestionProperties,
          tableExists = true,
          ctx.crp)) {
        skipped = true
        KDSU.logInfo(myName, s"$IngestSkippedTrace '${coordinates.table.get}'")
      } else if (operations.nonEmpty) {
        KDSU.logInfo(
          myName,
          s"Final ingestion step: Moving extents from '${ctx.tmpTableName}', requestId: " +
            s"${options.requestId}, ${ctx.batchIdIfExists}")
        val staging = ctx.tmpTableName
        val crp = ctx.crp
        val sinkStartTime = ctx.sinkStartTime
        val engineAuthentication = ctx.authentication
        val engineClient = () =>
          KustoClientCache.getClient(
            coordinates.clusterUrl,
            engineAuthentication,
            coordinates.ingestionUrl,
            coordinates.clusterAlias)
        val protect = (client: ExtendedKustoClient) =>
          client.executeEngine(
            coordinates.database,
            generateTableAlterMergePolicyCommand(
              staging,
              allowMerge = false,
              allowRebuild = false),
            "alterMergePolicyCommand",
            crp)
        val move = (client: ExtendedKustoClient) =>
          client.moveExtents(
            coordinates.database,
            staging,
            coordinates.table.get,
            crp,
            options,
            sinkStartTime)
        protectAndMoveExtents(sparkContext, options.pollingOnDriver)(
          () => protect(ctx.kustoClient),
          () => protect(engineClient()),
          () => move(ctx.kustoClient),
          () => move(engineClient()),
          beforeMove = () => progress.commitStarted = true)
        KDSU.logInfo(
          myName,
          s"write to Kusto table '${coordinates.table.get}' finished successfully " +
            s"requestId: ${options.requestId} ${ctx.batchIdIfExists}")
      } else {
        KDSU.logWarn(
          myName,
          s"write to Kusto table '${coordinates.table.get}' finished with no data written " +
            s"requestId: ${options.requestId} ${ctx.batchIdIfExists}")
      }
    } { completed =>
      // The data is already in the table once the write completed, so failing to drop the
      // (now empty) staging table must not fail the write. A skipped write or a failure keeps a
      // staging table the user named, as on the existing path.
      val ownsStagingTable = options.userTempTableName.isEmpty
      if (completed && (!skipped || ownsStagingTable)) dropStagingTable(ctx, afterFailure = false)
      else if (!completed && ownsStagingTable) releaseStagingTable(ctx, progress)
    }
  }

  /**
   * Drops the connector's staging table after a failure, unless data may have been submitted:
   * dropping it then lets a late ingestion re-create it without any cleanup policy. Finished
   * polling does not rule this out, because a Spark task attempt that failed after submitting is
   * not tracked. It is kept with an auto-delete policy instead (also when a creation time
   * disabled the usual one), and kept even if setting that policy fails.
   */
  private def releaseStagingTable(ctx: WriteContext, progress: WriteProgress): Unit =
    if (!progress.dataMayBeSubmitted) dropStagingTable(ctx)
    else {
      val expiry = Instant.now.plusSeconds(ctx.writeOptions.autoCleanupTime.toSeconds)
      try {
        ctx.kustoClient.executeEngine(
          ctx.coordinates.database,
          generateTableAlterAutoDeletePolicy(ctx.tmpTableName, expiry),
          "alterAutoDelete",
          ctx.crp)
        IngestV2TestHooks.lastKeptStagingTable = Some(ctx.tmpTableName)
        KDSU.logWarn(
          myName,
          s"Keeping the staging table '${ctx.tmpTableName}' because submitted ingestions may " +
            s"still reach it; it is deleted automatically at $expiry")
      } catch {
        case NonFatal(e) =>
          KDSU.logWarn(
            myName,
            s"Could not set an auto-delete policy on the staging table '${ctx.tmpTableName}', " +
              s"which submitted ingestions may still reach; keeping it. Drop it manually once " +
              s"those ingestions finish: ${IngestV2Redaction.describe(e)}")
      }
    }

  private def dropStagingTable(ctx: WriteContext, afterFailure: Boolean = true): Unit =
    try
      ctx.kustoClient.cleanupIngestionByProducts(
        ctx.coordinates.database,
        ctx.tmpTableName,
        ctx.crp)
    catch {
      case NonFatal(e) =>
        val when = if (afterFailure) "after a failed write" else "after the write completed"
        KDSU.logWarn(
          myName,
          s"Could not drop the staging table '${ctx.tmpTableName}' $when; it is removed " +
            s"automatically by its retention policy: ${IngestV2Redaction.describe(e)}")
    }
}
