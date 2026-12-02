// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.kusto.spark.datasink._
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestKind
import com.microsoft.azure.kusto.ingest.v2.common.models.ExtendedIngestResponse
import com.microsoft.azure.kusto.ingest.v2.client.MultiIngestClient
import com.microsoft.azure.kusto.ingest.v2.models.{
  Format,
  IngestRequestProperties,
  IngestResponse,
  Status,
  StatusResponse
}
import com.microsoft.azure.kusto.ingest.v2.source.BlobSource
import com.microsoft.kusto.spark.authentication._
import com.microsoft.kusto.spark.common.KustoCoordinates
import com.microsoft.kusto.spark.utils.{
  ContainerAndSas,
  ExtendedKustoClient,
  KustoClientCache,
  KustoCustomDebugWriteOptions
}
import com.microsoft.azure.kusto.data.{ClientRequestProperties, KustoOperationResult}
import com.fasterxml.jackson.databind.JsonNode
import io.github.resilience4j.retry.RetryConfig
import org.apache.spark.sql.types.StructType
import java.time.{Duration, Instant}
import java.util.UUID
import java.util.concurrent.{CompletableFuture, CountDownLatch, TimeUnit, TimeoutException}
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters._
import com.microsoft.kusto.spark.utils.{KustoConstants, KustoDataSourceUtils => KDSU}
import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.mockito.ArgumentMatchers.{any, anyString}
import org.mockito.Mockito.{mock, when, withSettings}
import org.mockito.invocation.InvocationOnMock
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * Unit tests for the kusto-ingest-v2 integration. Tests configuration parsing, routing decisions,
 * and authentication mapping without requiring a live Kusto cluster.
 */
class IngestV2UnitTests extends AnyFlatSpec with Matchers {

  private val sparkConf: SparkConf = new SparkConf()
    .set("spark.testing", "true")
    .set("spark.ui.enabled", "false")
    .setAppName("IngestV2UnitTests")
    .setMaster("local[*]")
  private val spark: SparkSession = SparkSession.builder().config(sparkConf).getOrCreate()

  // =====================================================================
  // Config Parsing Tests
  // =====================================================================

  "useIngestV2 config" should "default to false when not specified" in {
    val defaultOptions = WriteOptions(kustoCustomDebugWriteOptions =
      new com.microsoft.kusto.spark.utils.KustoCustomDebugWriteOptions())
    defaultOptions.useIngestV2 shouldBe false
  }

  "useIngestV2 config" should "be true when set to 'true'" in {
    val defaultOptions = WriteOptions(
      kustoCustomDebugWriteOptions =
        new com.microsoft.kusto.spark.utils.KustoCustomDebugWriteOptions(),
      useIngestV2 = true)
    defaultOptions.useIngestV2 shouldBe true
  }

  "ingestionFormat config" should "default to CSV" in {
    val defaultOptions = WriteOptions(kustoCustomDebugWriteOptions =
      new com.microsoft.kusto.spark.utils.KustoCustomDebugWriteOptions())
    defaultOptions.ingestionFormat shouldBe IngestionFormat.CSV
  }

  "ingestionFormat config" should "be Parquet when set" in {
    val options = WriteOptions(
      kustoCustomDebugWriteOptions =
        new com.microsoft.kusto.spark.utils.KustoCustomDebugWriteOptions(),
      ingestionFormat = IngestionFormat.Parquet)
    options.ingestionFormat shouldBe IngestionFormat.Parquet
  }

  "IngestionFormat enum" should "have CSV and Parquet values" in {
    IngestionFormat.CSV should not be null
    IngestionFormat.Parquet should not be null
    IngestionFormat.CSV should not equal IngestionFormat.Parquet
  }

  // =====================================================================
  // Authentication Mapping Tests
  // =====================================================================

  "IngestV2Authentication" should "create TokenCredential from AadApplicationAuthentication" in {
    import com.microsoft.kusto.spark.authentication.AadApplicationAuthentication

    val auth = AadApplicationAuthentication("test-app-id", "test-app-key", "test-tenant-id")

    val credential = IngestV2Authentication.createTokenCredential(auth)
    credential should not be null
  }

  "IngestV2Authentication" should "create TokenCredential from KustoAccessTokenAuthentication" in {
    import com.microsoft.kusto.spark.authentication.KustoAccessTokenAuthentication

    val auth = KustoAccessTokenAuthentication("test-access-token-value")
    val credential = IngestV2Authentication.createTokenCredential(auth)
    credential should not be null
  }

  "IngestV2Authentication" should "create TokenCredential from KustoTokenProviderAuthentication" in {
    import com.microsoft.kusto.spark.authentication.KustoTokenProviderAuthentication

    val auth = KustoTokenProviderAuthentication(() => "dynamic-token-value")
    val credential = IngestV2Authentication.createTokenCredential(auth)
    credential should not be null
  }

  // =====================================================================
  // Write Mode Routing Tests
  // =====================================================================

  "WriteMode routing" should "use Parquet path for Queued + Parquet format" in {
    val options = WriteOptions(
      kustoCustomDebugWriteOptions =
        new com.microsoft.kusto.spark.utils.KustoCustomDebugWriteOptions(),
      useIngestV2 = true,
      ingestionFormat = IngestionFormat.Parquet,
      writeMode = WriteMode.Queued)

    (options.ingestionFormat == IngestionFormat.Parquet &&
      options.writeMode != WriteMode.KustoStreaming) shouldBe true
  }

  "WriteMode routing" should "use CSV path for KustoStreaming even with Parquet format" in {
    val options = WriteOptions(
      kustoCustomDebugWriteOptions =
        new com.microsoft.kusto.spark.utils.KustoCustomDebugWriteOptions(),
      useIngestV2 = true,
      ingestionFormat = IngestionFormat.Parquet,
      writeMode = WriteMode.KustoStreaming)

    // Streaming mode should NOT use Parquet
    (options.ingestionFormat == IngestionFormat.Parquet &&
      options.writeMode != WriteMode.KustoStreaming) shouldBe false
  }

  "WriteMode routing" should "use CSV path when format is CSV" in {
    val options = WriteOptions(
      kustoCustomDebugWriteOptions =
        new com.microsoft.kusto.spark.utils.KustoCustomDebugWriteOptions(),
      useIngestV2 = true,
      ingestionFormat = IngestionFormat.CSV,
      writeMode = WriteMode.Queued)

    options.ingestionFormat shouldBe IngestionFormat.CSV
  }

  // =====================================================================
  // Client Provider Tests
  // =====================================================================

  "IngestV2ClientProvider" should "create without throwing" in {
    import com.microsoft.kusto.spark.authentication.KustoAccessTokenAuthentication

    val auth = KustoAccessTokenAuthentication("test-token")
    noException should be thrownBy {
      new IngestV2ClientProvider(
        "https://ingest-test.kusto.windows.net",
        auth,
        "Kusto.Spark.Connector.Test")
    }
  }

  "Ingest-v2 cache" should "isolate colliding tokens and different application secrets" in {
    val endpoint = s"https://ingest-${UUID.randomUUID()}.kusto.windows.net"
    def cached(auth: KustoAuthentication): IngestV2ClientProvider =
      IngestV2ClientCache.getClient(endpoint, auth, "test")
    val aa = KustoAccessTokenAuthentication("Aa")
    val bb = KustoAccessTokenAuthentication("BB")
    aa.hashCode() shouldBe bb.hashCode()
    cached(aa) should not be theSameInstanceAs(cached(bb))
    cached(aa) should be theSameInstanceAs cached(aa.copy())

    val first = AadApplicationAuthentication("app", "secret-one", "tenant")
    val second = first.copy(password = "secret-two")
    first shouldEqual second // Legacy authentication equality must remain unchanged.
    cached(first) should not be theSameInstanceAs(cached(second))
    cached(first) should be theSameInstanceAs cached(first.copy())
  }

  it should "preserve callback equality without conflating callback classes" in {
    val endpoint = s"https://ingest-${UUID.randomUUID()}.kusto.windows.net"
    class Callback(val token: String) extends java.util.concurrent.Callable[String] {
      override def call(): String = token
    }
    val first = new Callback("one")
    val second = new Callback("two")
    def cached(callback: java.util.concurrent.Callable[String]): IngestV2ClientProvider =
      IngestV2ClientCache.getClient(endpoint, KustoTokenProviderAuthentication(callback), "test")
    cached(first) should be theSameInstanceAs cached(first)
    cached(first) should not be theSameInstanceAs(cached(second))
  }

  "Submitted operations" should "cross a real Spark accumulator boundary and reconstruct SDK operations" in {
    val records = List(
      IngestV2SubmittedOperation("op-one", "db", "table", IngestKind.QUEUED.name(), 2),
      IngestV2SubmittedOperation("op-two", "db", "table", IngestKind.QUEUED.name(), 1))
    val results = spark.sparkContext.collectionAccumulator[IngestV2SubmittedOperation]
    spark.sparkContext.parallelize(records, 2).foreach(record => results.add(record))
    results.value.asScala.toSet shouldBe records.toSet
    val sdk = results.value.get(0).toSdkOperation
    sdk.getDatabase shouldBe "db"
    sdk.getTable shouldBe "table"
    sdk.getIngestKind shouldBe IngestKind.QUEUED
  }

  "Transactional status" should "require every submitted blob to succeed" in {
    def status(succeeded: Long, failed: Long = 0, pending: Long = 0, canceled: Long = 0) =
      new Status(succeeded, failed, pending, canceled)
    IngestV2StatusTracker.isSuccess(status(2), 2) shouldBe true
    Seq(
      status(1, canceled = 1),
      status(1, failed = 1),
      status(1, pending = 1),
      status(1),
      status(0),
      status(3),
      new Status(null, null, null, null),
      null).foreach { s =>
      IngestV2StatusTracker.isSuccess(s, 2) shouldBe false
    }
  }

  it should "share one deadline across operations and stop polling after expiration" in {
    val record = IngestV2SubmittedOperation("op", "db", "table", "QUEUED", 1)
    var now = 0L
    val budgets = scala.collection.mutable.ListBuffer[Duration]()
    val success = new StatusResponse(null, null, new Status(1L, 0L, 0L, 0L), null)
    val result = IngestV2StatusTracker.waitForCompletion(
      List(record, record, record),
      Duration.ofSeconds(10),
      (_, remaining) => {
        budgets += remaining
        now += Duration.ofSeconds(6).toNanos
        CompletableFuture.completedFuture(success)
      },
      () => now)
    result shouldBe false
    budgets.toList shouldBe List(Duration.ofSeconds(10), Duration.ofSeconds(4))
  }

  it should "bound an unfinished SDK future by the remaining deadline" in {
    val record = IngestV2SubmittedOperation("op", "db", "table", "QUEUED", 1)
    val unfinished = new CompletableFuture[StatusResponse]()
    IngestV2StatusTracker.waitForCompletion(
      List(record),
      Duration.ofMillis(30),
      (_, _) => unfinished,
      () => System.nanoTime()) shouldBe false
    unfinished.isCancelled shouldBe true
  }

  "Queued CSV properties" should "preserve inline mapping, tags, creation time and batching" in {
    val props = new SparkIngestionProperties(
      flushImmediately = true,
      dropByTags = List("drop").asJava,
      ingestByTags = List("ingest").asJava,
      additionalTags = List("extra").asJava,
      ingestIfNotExists = List("once").asJava,
      creationTime = Instant.parse("2026-01-02T03:04:05Z"),
      csvMapping =
        """[{"columnName":"b","columnType":"string","properties":{"Ordinal":"0"}},{"columnName":"a","columnType":"string","properties":{"Ordinal":"1"}}]""")
    val options = WriteOptions(
      maybeSparkIngestionProperties = Some(props),
      kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
    val request = IngestV2QueuedWriter.buildIngestRequestProperties(options)
    request.getTags.asScala.toSet shouldBe Set("drop-by:drop", "ingest-by:ingest", "extra")
    request.getCreationTime.toInstant shouldBe props.creationTime
    request.getIngestIfNotExists.asScala.toList shouldBe List("once")
    request.getSkipBatching shouldBe java.lang.Boolean.TRUE
    request.getEnableTracking shouldBe java.lang.Boolean.TRUE
    val mapping =
      new com.fasterxml.jackson.databind.ObjectMapper().readTree(request.getIngestionMapping)
    mapping.get(0).get("columnName").asText() shouldBe "b"
    mapping.get(0).get("properties").get("Ordinal").asText() shouldBe "0"
    IngestV2QueuedWriter
      .buildIngestRequestProperties(options.copy(writeMode = WriteMode.Queued))
      .getEnableTracking shouldBe java.lang.Boolean.FALSE
  }

  it should "retain mapping references and reject untranslatable properties before work starts" in {
    val props = new SparkIngestionProperties(csvMappingNameReference = "mapping")
    val options = WriteOptions(
      maybeSparkIngestionProperties = Some(props),
      kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
    IngestV2QueuedWriter
      .buildIngestRequestProperties(options)
      .getIngestionMappingReference shouldBe "mapping"
    props.csvMapping = """[{"unknown":"shape"}]"""
    an[IllegalArgumentException] should be thrownBy {
      IngestV2QueuedWriter.ingestPartition(
        Iterator.empty,
        null,
        "db",
        "table",
        null,
        "",
        null,
        None,
        "",
        None,
        options,
        "")
    }
    props.csvMappingNameReference = null
    an[IllegalArgumentException] should be thrownBy {
      IngestV2QueuedWriter.buildIngestRequestProperties(options)
    }
    props.csvMapping = null
    props.csvMappingNameReference = "mapping"
    an[IllegalArgumentException] should be thrownBy {
      IngestV2ParquetWriter.ingestDataFrame(null, "db", "table", null, null, options, "")
    }
  }

  "Parquet staging" should "isolate attempts and normalize SAS tokens without mutating shared configuration" in {
    val first = IngestV2ParquetWriter.outputDirectory("same-request", "same-batch")
    val second = IngestV2ParquetWriter.outputDirectory("same-request", "same-batch")
    first should not equal second
    Seq("sv=1&sig=fake", "?sv=1&sig=fake").foreach { sas =>
      IngestV2ParquetWriter.blobUrl("https://account/container/dir", "part.parquet", sas) shouldBe
        "https://account/container/dir/part.parquet?sv=1&sig=fake"
    }
    IngestV2ParquetWriter.blobUrl("https://account/container", "part.parquet", "") shouldBe
      "https://account/container/part.parquet"
    val key = "fs.azure.sas.container.account.blob.core.windows.net"
    val shared = spark.sparkContext.hadoopConfiguration
    val before = shared.get(key)
    val options = IngestV2ParquetWriter.hadoopFsOptions(
      "account",
      "container",
      "?sig=fake",
      "blob.core.windows.net")
    options(key) shouldBe "sig=fake"
    shared.get(key) shouldBe before
  }

  it should "reject a staging container whose access token cannot read, list or delete" in {
    val writeOnly = ContainerAndSas("https://account/container", "?sv=1&sp=w&sr=c&sig=fake")
    val error = intercept[IllegalArgumentException] {
      IngestV2ParquetWriter.requireStagingAccess(writeOnly)
    }
    error.getMessage should include("'rld'")
    error.getMessage should not include ("sig=fake")
    IngestV2ParquetWriter.missingSasPermissions("sv=1&sp=rw&sig=fake") shouldBe Seq('l', 'd')
    Seq("?sv=1&sp=racwdl&sig=fake", "sv=1&si=policy&sig=fake", "").foreach { sas =>
      noException should be thrownBy IngestV2ParquetWriter.requireStagingAccess(
        ContainerAndSas("https://account/container", sas))
    }
  }

  "Ingest-v2 batching" should "respect lower advertised limits for both CSV and Parquet submissions" in {
    Seq(IngestionFormat.CSV, IngestionFormat.Parquet).foreach { format =>
      Seq(10, 70).foreach { configuredLimit =>
        val client =
          mock(classOf[MultiIngestClient], withSettings().mockMaker("mock-maker-subclass"))
        when(client.getMaxSourcesPerMultiIngestJava())
          .thenReturn(CompletableFuture.completedFuture(Integer.valueOf(configuredLimit)))
        val submittedSizes = scala.collection.mutable.ListBuffer[Int]()
        when(
          client.ingestAsyncJava(
            anyString(),
            anyString(),
            any[java.util.List[BlobSource]](),
            any[IngestRequestProperties]()))
          .thenAnswer((invocation: InvocationOnMock) => {
            val sources = invocation.getArgument[java.util.List[BlobSource]](2)
            sources.get(0).getFormat shouldBe
              (if (format == IngestionFormat.CSV) Format.csv else Format.parquet)
            sources.size() should be <= math.min(20, configuredLimit)
            submittedSizes += sources.size()
            CompletableFuture.completedFuture(
              new ExtendedIngestResponse(
                new IngestResponse(s"op-${submittedSizes.size}"),
                IngestKind.QUEUED))
          })
        val options = WriteOptions(kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
        val urls = (1 to 25).map(i => s"https://account/container/part-$i")
        val records = if (format == IngestionFormat.CSV) {
          IngestV2QueuedWriter.ingestBatch(
            client,
            "db",
            "table",
            urls.map(url => BlobSourceWithInfo(url, 1)).toList,
            options)
        } else {
          val props = IngestV2RequestProperties.build(None, format, enableTracking = true)
          IngestV2ParquetWriter.ingestFiles(urls, "db", "table", client, options, props)
        }
        val expected = if (configuredLimit == 10) List(10, 10, 5) else List(20, 5)
        submittedSizes.toList shouldBe expected
        records.map(_.blobCount) shouldBe expected
      }
    }
  }

  it should "reject invalid service limits and cancel a timed-out configuration request" in {
    val client = mock(classOf[MultiIngestClient], withSettings().mockMaker("mock-maker-subclass"))
    Seq[Integer](0, -1, null).foreach { limit =>
      when(client.getMaxSourcesPerMultiIngestJava())
        .thenReturn(CompletableFuture.completedFuture(limit))
      an[IllegalArgumentException] should be thrownBy {
        IngestV2Batching.batches(Seq("blob"), client, Duration.ofSeconds(1))
      }
    }
    val unfinished = new CompletableFuture[Integer]()
    when(client.getMaxSourcesPerMultiIngestJava()).thenReturn(unfinished)
    an[TimeoutException] should be thrownBy {
      IngestV2Batching.batches(Seq("blob"), client, Duration.ofMillis(30))
    }
    unfinished.isCancelled shouldBe true
  }

  it should "not combine full-blob forced flush with remainder batching properties" in {
    val client = mock(classOf[MultiIngestClient], withSettings().mockMaker("mock-maker-subclass"))
    when(client.getMaxSourcesPerMultiIngestJava())
      .thenReturn(CompletableFuture.completedFuture(Integer.valueOf(20)))
    val submitted = scala.collection.mutable.ListBuffer[(Int, Boolean)]()
    when(
      client.ingestAsyncJava(
        anyString(),
        anyString(),
        any[java.util.List[BlobSource]](),
        any[IngestRequestProperties]()))
      .thenAnswer((invocation: InvocationOnMock) => {
        val sources = invocation.getArgument[java.util.List[BlobSource]](2)
        val props = invocation.getArgument[IngestRequestProperties](3)
        submitted += ((
          sources.size(),
          Option(props.getSkipBatching).contains(java.lang.Boolean.TRUE)))
        CompletableFuture.completedFuture(
          new ExtendedIngestResponse(new IngestResponse("op"), IngestKind.QUEUED))
      })
    val blobs = List(
      BlobSourceWithInfo("https://account/container/full-1", 1, fullBlob = true),
      BlobSourceWithInfo("https://account/container/full-2", 1, fullBlob = true),
      BlobSourceWithInfo("https://account/container/remainder", 1))
    val options = WriteOptions(kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
    IngestV2QueuedWriter
      .ingestBatch(client, "db", "table", blobs, options)
      .map(_.blobCount)
      .sum shouldBe 3
    submitted.toSet shouldBe Set((2, true), (1, false))
  }

  private def withManagementClient(
      test: (KustoCoordinates, KustoAccessTokenAuthentication, ManagementStub) => Unit): Unit = {
    val auth = KustoAccessTokenAuthentication(UUID.randomUUID().toString)
    val coordinates =
      KustoCoordinates("https://test.kusto.windows.net", "test", "db", Some("table"))
    val key = KustoClientCache.ClusterAndAuth(
      coordinates.clusterUrl,
      auth,
      coordinates.ingestionUrl,
      coordinates.clusterAlias)
    val client = new ManagementStub
    KustoClientCache.clientCache.put(key, client)
    try test(coordinates, auth, client)
    finally KustoClientCache.clientCache.remove(key)
  }

  private class ManagementStub extends ExtendedKustoClient(null, null, "test") {
    val initialized = new AtomicInteger()
    val cleaned = new AtomicInteger()
    val cleanupDone = new CountDownLatch(1)
    val moved = new AtomicInteger()
    val mergePolicies = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    @volatile var mapping: SparkIngestionProperties = _
    @volatile var onMove: () => Unit = () => ()
    @volatile var onCleanup: () => Unit = () => ()
    override def executeEngine(
        database: String,
        command: String,
        activityName: String,
        crp: ClientRequestProperties,
        isMgmtCommand: Boolean,
        retryConfig: Option[RetryConfig]): KustoOperationResult = {
      if (activityName == "alterMergePolicyCommand") mergePolicies.add(command)
      new KustoOperationResult(
        """{"Tables":[{"TableName":"Table_0","Columns":[{"ColumnName":"Column","DataType":"Object","ColumnType":"dynamic"}],"Rows":[[{"Name":"id","Type":"System.Int64","CslType":"long"}]]}]}""",
        "v1")
    }
    override def initializeTablesBySchema(
        coordinates: KustoCoordinates,
        temp: String,
        schema: StructType,
        target: Iterable[JsonNode],
        options: WriteOptions,
        crp: ClientRequestProperties,
        retention: Boolean): Unit = { initialized.incrementAndGet(); () }
    override private[kusto] def setMappingOnStagingTableIfNeeded(
        props: SparkIngestionProperties,
        database: String,
        temp: String,
        original: String,
        crp: ClientRequestProperties): Unit = { mapping = props }
    override def moveExtents(
        database: String,
        temp: String,
        table: String,
        crp: ClientRequestProperties,
        options: WriteOptions,
        start: Instant): Unit = {
      moved.incrementAndGet()
      onMove()
    }
    override private[kusto] def cleanupIngestionByProducts(
        database: String,
        temp: String,
        crp: ClientRequestProperties): Unit = {
      onCleanup()
      cleaned.incrementAndGet()
      cleanupDone.countDown()
      ()
    }
    val stagingRequests = new AtomicInteger()
    @volatile var stagingContainers: List[ContainerAndSas] = Nil
    override def getTempBlobForIngestion(
        storage: Option[Array[IngestionStorageParameters]]): ContainerAndSas = {
      val request = stagingRequests.getAndIncrement()
      if (stagingContainers.isEmpty) {
        throw new IllegalStateException("intentional worker failure before upload")
      }
      stagingContainers(math.min(request, stagingContainers.size - 1))
    }
  }

  "Parquet ingest-v2" should "reject a write-only staging container before creating any table" in {
    withManagementClient { (coordinates, auth, client) =>
      client.stagingContainers = List(
        ContainerAndSas("https://account/container", "?sp=w&sig=fake"),
        ContainerAndSas("https://account/container", "?sp=rwdl&sig=fake"))
      val options = WriteOptions(
        useIngestV2 = true,
        ingestionFormat = IngestionFormat.Parquet,
        kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
      val error = intercept[IllegalArgumentException] {
        KustoWriter.write(None, spark.range(1).toDF(), coordinates, auth, options, null)
      }
      error.getMessage should include("'rld'")
      client.stagingRequests.get() shouldBe 1
      client.initialized.get() shouldBe 0
    }
  }

  it should "write to the staging container that was checked instead of fetching another" in {
    withManagementClient { (coordinates, auth, client) =>
      client.stagingContainers = List(ContainerAndSas("https://account/container", "?sp=w"))
      val real = spark.range(1).toDF()
      val data = mock(classOf[DataFrame], withSettings().mockMaker("mock-maker-subclass"))
      when(data.queryExecution).thenReturn(real.queryExecution)
      when(data.schema).thenReturn(real.schema)
      when(data.sparkSession).thenReturn(spark)
      when(data.write).thenThrow(new IllegalStateException("stopped before upload"))
      val options = WriteOptions(
        useIngestV2 = true,
        ingestionFormat = IngestionFormat.Parquet,
        kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
      val error = intercept[IllegalStateException] {
        IngestV2WriterOrchestrator.write(
          data,
          coordinates,
          auth,
          options,
          "prepared-staging",
          null,
          Instant.now(),
          Some(ContainerAndSas("https://account/container", "?sp=rwdl&sig=fake")))
      }
      error.getMessage shouldBe "stopped before upload"
      client.stagingRequests.get() shouldBe 0
    }
  }

  "KustoWriter ingest-v2 dispatch" should "prepare schema mappings but skip extent moves for empty writes" in {
    withManagementClient { (coordinates, auth, client) =>
      val options = WriteOptions(
        useIngestV2 = true,
        adjustSchema = SchemaAdjustmentMode.GenerateDynamicCsvMapping,
        kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
      KustoWriter.write(None, spark.range(0).toDF(), coordinates, auth, options, null)
      client.initialized.get() shouldBe 1
      client.mapping.csvMapping should include("id")
      client.moved.get() shouldBe 0
      client.cleaned.get() shouldBe 1
    }
  }

  it should "route native inline mappings to legacy without changing their JSON" in {
    withManagementClient { (coordinates, auth, client) =>
      val native = """[{"Column":"id","Properties":{"Ordinal":"0"}}]"""
      val options = WriteOptions(
        useIngestV2 = true,
        maybeSparkIngestionProperties = Some(new SparkIngestionProperties(csvMapping = native)),
        kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
      KustoWriter.write(None, spark.range(0).toDF(), coordinates, auth, options, null)
      client.mapping.csvMapping shouldBe native
      client.initialized.get() shouldBe 1
      client.moved.get() shouldBe 0
      client.cleaned.get() shouldBe 1
    }
  }

  it should "protect staging from merging and rebuilding before moving extents" in {
    withManagementClient { (coordinates, _, client) =>
      client.onMove = () => {
        client.mergePolicies.size() shouldBe 1
        client.mergePolicies.peek() should include(""""AllowMerge":"false"""")
        client.mergePolicies.peek() should include(""""AllowRebuild":"false"""")
      }
      val options = WriteOptions(kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
      IngestV2FinalizeHelper.protectAndMove(
        client,
        coordinates.database,
        "staging",
        coordinates.table.get,
        null,
        options,
        Instant.now())
      client.moved.get() shouldBe 1
    }
  }

  it should "reject unsupported mappings before creating staging tables or submitting tasks" in {
    withManagementClient { (coordinates, auth, client) =>
      val options = WriteOptions(
        useIngestV2 = true,
        ingestionFormat = IngestionFormat.Parquet,
        maybeSparkIngestionProperties =
          Some(new SparkIngestionProperties(csvMapping = """[{"unknown":"shape"}]""")),
        kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
      an[IllegalArgumentException] should be thrownBy {
        KustoWriter.write(None, spark.range(1).toDF(), coordinates, auth, options, null)
      }
      client.initialized.get() shouldBe 0
      client.moved.get() shouldBe 0
      client.cleaned.get() shouldBe 0
    }
  }

  it should "return asynchronously while finalization is still running" in {
    withManagementClient { (coordinates, auth, client) =>
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val finished = new CountDownLatch(1)
      client.onCleanup = () => {
        entered.countDown()
        try release.await(10, TimeUnit.SECONDS)
        finally finished.countDown()
        ()
      }
      val options = WriteOptions(
        useIngestV2 = true,
        isAsync = true,
        kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
      try {
        KustoWriter.write(None, spark.range(0).toDF(), coordinates, auth, options, null)
        entered.await(10, TimeUnit.SECONDS) shouldBe true
        client.cleaned.get() shouldBe 0
      } finally {
        release.countDown()
        finished.await(10, TimeUnit.SECONDS)
        client.cleanupDone.await(10, TimeUnit.SECONDS) shouldBe true
      }
    }
  }

  it should "preserve user staging tables but clean connector staging on new worker failures" in {
    Seq(Some("existing-staging"), None).foreach { staging =>
      withManagementClient { (coordinates, auth, client) =>
        val options = WriteOptions(
          useIngestV2 = true,
          userTempTableName = staging,
          kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
        an[Exception] should be thrownBy {
          KustoWriter.write(None, spark.range(1).toDF(), coordinates, auth, options, null)
        }
        client.moved.get() shouldBe 0
        client.cleaned.get() shouldBe (if (staging.isDefined) 0 else 1)
      }
    }
  }

  it should "clean owned staging when Spark plan materialization fails without dropping user staging" in {
    Seq(Some("existing-staging"), None).foreach { staging =>
      Seq(null, Instant.parse("2026-01-02T03:04:05Z")).foreach { creationTime =>
        withManagementClient { (coordinates, auth, client) =>
          val data = mock(classOf[DataFrame], withSettings().mockMaker("mock-maker-subclass"))
          when(data.queryExecution).thenThrow(
            new IllegalStateException("intentional plan failure"))
          val options = WriteOptions(
            useIngestV2 = true,
            userTempTableName = staging,
            maybeSparkIngestionProperties =
              Some(new SparkIngestionProperties(creationTime = creationTime)),
            kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
          val error = intercept[IllegalStateException] {
            IngestV2WriterOrchestrator.write(
              data,
              coordinates,
              auth,
              options,
              "prepared-staging",
              null,
              Instant.now())
          }
          error.getMessage shouldBe "intentional plan failure"
          client.moved.get() shouldBe 0
          client.cleaned.get() shouldBe (if (staging.isDefined) 0 else 1)
        }
      }
    }
  }

  it should "clean owned staging on provider construction failures including writes with creation time" in {
    Seq(Some("existing-staging"), None).foreach { staging =>
      Seq(null, Instant.parse("2026-01-02T03:04:05Z")).foreach { creationTime =>
        withManagementClient { (coordinates, _, client) =>
          val auth = KustoUserPromptAuthentication(UUID.randomUUID().toString)
          val key = KustoClientCache.ClusterAndAuth(
            coordinates.clusterUrl,
            auth,
            coordinates.ingestionUrl,
            coordinates.clusterAlias)
          KustoClientCache.clientCache.put(key, client)
          try {
            val options = WriteOptions(
              useIngestV2 = true,
              userTempTableName = staging,
              maybeSparkIngestionProperties =
                Some(new SparkIngestionProperties(creationTime = creationTime)),
              kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())
            an[UnsupportedOperationException] should be thrownBy {
              IngestV2WriterOrchestrator.write(
                spark.range(0).toDF(),
                coordinates,
                auth,
                options,
                "prepared-staging",
                null,
                Instant.now())
            }
            client.initialized.get() shouldBe 0
            client.moved.get() shouldBe 0
            client.cleaned.get() shouldBe (if (staging.isDefined) 0 else 1)
          } finally KustoClientCache.clientCache.remove(key)
        }
      }
    }
  }
}
