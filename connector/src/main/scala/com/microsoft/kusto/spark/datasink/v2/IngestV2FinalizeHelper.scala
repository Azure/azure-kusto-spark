// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.data.ClientRequestProperties
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient
import com.microsoft.kusto.spark.authentication.KustoAuthentication
import com.microsoft.kusto.spark.common.KustoCoordinates
import com.microsoft.kusto.spark.datasink.WriteOptions
import com.microsoft.kusto.spark.utils.{ExtendedKustoClient, KustoClientCache, KustoConstants}
import com.microsoft.kusto.spark.utils.{KustoDataSourceUtils => KDSU}
import com.microsoft.kusto.spark.utils.CslCommandsGenerator.generateTableAlterMergePolicyCommand
import org.apache.spark.SparkContext

import java.time.{Duration, Instant}
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{Await, TimeoutException}

object IngestV2FinalizeHelper {

  /** The driver closure may contain SDK clients and must never be serialized into a Spark job. */
  private[v2] def runFinalizationStep(sc: SparkContext, onDriver: Boolean, description: String)(
      driver: () => Unit,
      executor: () => Unit): Unit = {
    if (onDriver) driver()
    else {
      val previous = sc.getLocalProperty("spark.job.description")
      try {
        sc.setJobDescription(description)
        sc.parallelize(Seq(1), numSlices = 1).foreach(_ => executor())
      } finally sc.setLocalProperty("spark.job.description", previous)
    }
  }

  def finalizeTransactionalIngestion(
      operations: List[IngestV2SubmittedOperation],
      queuedClient: QueuedIngestClient,
      kustoClient: ExtendedKustoClient,
      coordinates: KustoCoordinates,
      tmpTableName: String,
      writeOptions: WriteOptions,
      crp: ClientRequestProperties,
      sinkStartTime: Instant,
      sc: SparkContext,
      authentication: KustoAuthentication,
      takeCleanupOwnership: () => Unit = () => ()): Unit = {
    val timeout = Duration.ofMillis(writeOptions.timeout.toMillis)
    val dmUrl = coordinates.ingestionUrl.getOrElse(
      s"https://ingest-${coordinates.clusterUrl.stripPrefix("https://")}")
    val requestContext = IngestV2RequestContext.capture(crp)
    val database = coordinates.database
    val table = coordinates.table.get

    def requireSuccess(success: Boolean): Unit =
      if (!success)
        throw new IllegalStateException("Transactional ingest-v2 status did not fully succeed")

    takeCleanupOwnership()
    complete(sc, operations.nonEmpty, writeOptions)(
      pollDriver = () =>
        requireSuccess(
          IngestV2StatusTracker.waitForCompletion(operations, queuedClient, timeout)),
      pollExecutor = () => {
        val client = IngestV2ClientCache
          .getClient(dmUrl, authentication, KustoConstants.ClientName)
          .queuedClient
        if (!IngestV2StatusTracker.waitForCompletion(operations, client, timeout))
          throw new IllegalStateException("Transactional ingest-v2 status did not fully succeed")
      },
      moveDriver = () =>
        protectAndMove(
          kustoClient,
          database,
          tmpTableName,
          table,
          crp,
          writeOptions,
          sinkStartTime),
      moveExecutor = () => {
        val client = KustoClientCache.getClient(
          coordinates.clusterUrl,
          authentication,
          coordinates.ingestionUrl,
          coordinates.clusterAlias)
        val requestProperties = requestContext.map(_.restore()).orNull
        protectAndMove(
          client,
          database,
          tmpTableName,
          table,
          requestProperties,
          writeOptions,
          sinkStartTime)
      },
      cleanup = () => kustoClient.cleanupIngestionByProducts(database, tmpTableName, crp))
  }

  private[v2] def protectAndMove(
      client: ExtendedKustoClient,
      database: String,
      staging: String,
      table: String,
      crp: ClientRequestProperties,
      options: WriteOptions,
      started: Instant): Unit = {
    val policy =
      generateTableAlterMergePolicyCommand(staging, allowMerge = false, allowRebuild = false)
    client.executeEngine(database, policy, "alterMergePolicyCommand", crp)
    client.moveExtents(database, staging, table, crp, options, started)
  }

  /** Once entered, this workflow (not its caller) owns staging cleanup, even after a timeout. */
  private[v2] def complete(sc: SparkContext, hasOperations: Boolean, options: WriteOptions)(
      pollDriver: () => Unit,
      pollExecutor: () => Unit,
      moveDriver: () => Unit,
      moveExecutor: () => Unit,
      cleanup: () => Unit): Unit = {
    val moveStarted = new AtomicBoolean(false)
    def finish(): Unit = {
      var succeeded = false
      var preserveStaging = false
      var primaryFailure: Throwable = null
      try {
        if (hasOperations) {
          runFinalizationStep(sc, options.pollingOnDriver, "Polling on ingestion results")(
            pollDriver,
            pollExecutor)
          // A timeout after dispatch cannot establish whether the atomic move committed.
          moveStarted.set(true)
          runFinalizationStep(sc, options.pollingOnDriver, "Moving extents to target table")(
            moveDriver,
            moveExecutor)
        }
        succeeded = true
      } catch {
        case error: Exception if moveStarted.get() =>
          preserveStaging = true
          if (error.isInstanceOf[InterruptedException]) Thread.currentThread().interrupt()
          val message =
            "Ingest-v2 move failed after dispatch; the commit outcome is uncertain. " +
              "Staging is preserved; do not blindly retry this write."
          KDSU.logWarn(getClass.getSimpleName, message)
          val uncertain = new IngestV2UncertainCommitException(message, error)
          primaryFailure = uncertain
          throw uncertain
        case error: Throwable =>
          primaryFailure = error
          throw error
      } finally {
        if (succeeded || (!preserveStaging && options.userTempTableName.isEmpty)) {
          if (primaryFailure == null) cleanup()
          else {
            try cleanup()
            catch {
              case cleanupFailure: Exception =>
                if (cleanupFailure ne primaryFailure) primaryFailure.addSuppressed(cleanupFailure)
                KDSU.logWarn(
                  getClass.getSimpleName,
                  s"Staging cleanup also failed after finalization failure: $cleanupFailure")
            }
          }
        }
      }

    }

    if (options.isAsync) finish()
    else {
      val work = IngestV2Async.submit(s"kusto-finalize-${options.requestId}")(finish())
      try Await.ready(work, options.timeout)
      catch {
        case _: TimeoutException =>
          throw new TimeoutException(
            "Ingest-v2 finalization timed out; the commit outcome is uncertain. " +
              "Do not retry without checking destination. " +
              "Background finalization may still move extents and retains staging cleanup ownership.")
      }
      work.value.get.get
    }
  }
}

private[v2] final class IngestV2UncertainCommitException(message: String, cause: Throwable)
    extends RuntimeException(message, cause)
