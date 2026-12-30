// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink

import com.microsoft.azure.kusto.data.ClientRequestProperties
import com.microsoft.azure.kusto.ingest.result.{IngestionResult, IngestionStatus, OperationStatus}
import com.microsoft.kusto.spark.common.KustoCoordinates
import com.microsoft.kusto.spark.utils.KustoClientCache.ClusterAndAuth
import com.microsoft.kusto.spark.utils.{
  ExtendedKustoClient,
  KustoClientCache,
  KustoCustomDebugWriteOptions
}
import org.apache.spark.util.CollectionAccumulator
import org.mockito.ArgumentMatchers.{any, eq => eqTo}
import org.mockito.MockMakers
import org.mockito.Mockito.{inOrder, mock, never, times, verify, when, withSettings}
import org.mockito.stubbing.OngoingStubbing
import org.scalatest.flatspec.AnyFlatSpec

import java.time.Instant
import java.util.Collections

class FinalizeHelperTest extends AnyFlatSpec {
  private val cluster = "https://finalize-test.kusto.windows.net"
  private val stagingTable = "staging"
  private val crp = new ClientRequestProperties

  // Mockito's default inline mock maker cannot mock these types on Java 21.
  private def subclassMock[T](mockedType: Class[T]): T =
    mock(mockedType, withSettings().mockMaker(MockMakers.SUBCLASS))

  private class Fixture(userTempTableName: Option[String] = None) {
    val client: ExtendedKustoClient = subclassMock(classOf[ExtendedKustoClient])
    val ingestion: IngestionResult = subclassMock(classOf[IngestionResult])
    private val status = new IngestionStatus
    status.status = OperationStatus.Succeeded
    when(ingestion.getIngestionStatusCollection).thenReturn(Collections.singletonList(status))

    def tagCheck: OngoingStubbing[Boolean] =
      when(client.shouldIngestData(any(), any(), eqTo(true), any()))

    def finalizeWrite(): Unit = {
      val results = new CollectionAccumulator[PartitionResult]
      results.add(PartitionResult(ingestion, 0))
      // The move takes its client from the cache.
      val cacheKey = ClusterAndAuth(cluster, null, None, "finalize-test", false)
      KustoClientCache.clientCache.put(cacheKey, client)
      try
        FinalizeHelper.finalizeIngestionWhenWorkersSucceeded(
          KustoCoordinates(cluster, "finalize-test", "database", Some("target")),
          batchIdIfExists = "",
          tmpTableName = stagingTable,
          partitionsResults = results,
          writeOptions = WriteOptions(
            pollingOnDriver = true,
            userTempTableName = userTempTableName,
            kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions()),
          crp = crp,
          sparkContext = null,
          authentication = null,
          kustoClient = client,
          sinkStartTime = Instant.now)
      finally KustoClientCache.clientCache.remove(cacheKey)
    }

    def verifyMoves(count: Int): Unit =
      verify(client, times(count)).moveExtents(any(), any(), any(), any(), any(), any())

    def verifyStagingTableKept(): Unit =
      verify(client, never()).cleanupIngestionByProducts(any(), any(), any())
  }

  "A write skipped at the final tag check" should
    "wait for its ingestions and then drop the connector's staging table" in new Fixture {
      tagCheck.thenReturn(false)
      finalizeWrite()

      private val order = inOrder(ingestion, client)
      order.verify(ingestion).getIngestionStatusCollection
      order.verify(client).shouldIngestData(any(), any(), eqTo(true), any())
      order.verify(client).cleanupIngestionByProducts("database", stagingTable, crp)
      verifyMoves(0)
    }

  it should "keep a staging table the user named" in new Fixture(Some(stagingTable)) {
    tagCheck.thenReturn(false)
    finalizeWrite()

    verify(ingestion).getIngestionStatusCollection
    verifyMoves(0)
    verifyStagingTableKept()
  }

  "A write whose final tag check fails" should "keep a staging table the user named" in
    new Fixture(Some(stagingTable)) {
      tagCheck.thenThrow(new IllegalStateException("tag check failed"))
      assertThrows[Exception](finalizeWrite())

      verifyMoves(0)
      verifyStagingTableKept()
    }

  "A successful write" should "move the data and then drop a staging table the user named" in
    new Fixture(Some(stagingTable)) {
      tagCheck.thenReturn(true)
      finalizeWrite()

      private val order = inOrder(client)
      order
        .verify(client)
        .moveExtents(eqTo("database"), eqTo(stagingTable), eqTo("target"), any(), any(), any())
      order.verify(client).cleanupIngestionByProducts("database", stagingTable, crp)
    }
}
