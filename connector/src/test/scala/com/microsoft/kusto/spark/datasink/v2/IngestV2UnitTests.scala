// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.microsoft.azure.kusto.ingest.v2.models.{
  ConfigurationResponse,
  ContainerInfo,
  ContainerSettings,
  IngestionSettings,
  Status
}
import com.microsoft.kusto.spark.authentication.{
  AadApplicationAuthentication,
  KustoAccessTokenAuthentication,
  KustoAuthentication,
  KustoTokenProviderAuthentication,
  KustoUserPromptAuthentication
}
import com.microsoft.kusto.spark.common.{KustoCoordinates, KustoDebugOptions}
import com.microsoft.kusto.spark.datasink._
import com.microsoft.kusto.spark.utils.{
  KustoClientCache,
  KustoCustomDebugWriteOptions,
  KustoDataSourceUtils
}
import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.time.{Duration, Instant, OffsetDateTime, ZoneOffset}
import java.util.Base64
import java.util.concurrent.{Callable, CountDownLatch, TimeUnit}
import scala.collection.mutable.ListBuffer
import scala.concurrent.duration._
import scala.collection.JavaConverters._

class IngestV2UnitTests extends AnyFlatSpec with Matchers {

  private val sas = "sv=2024&sig=secret"
  private val storage = s"https://acct.blob.core.windows.net/c1?$sas"
  private val lake =
    "https://ws1.z6.dfs.fabric.microsoft.com/11111111-2222-3333-4444-555555555555/item/Files/ingest"
  private val workspaceLake =
    "https://87e63f193aeb40a99407b9cdb8315ea9.z87.dfs.fabric.microsoft.com/87e63f19-3aeb-40a9-9407-b9cdb8315ea9/item/Ingestions"
  private val coordinates = KustoCoordinates(
    "https://trd-abc.z6.kusto.fabric.microsoft.com",
    "trd-abc",
    "db",
    Some("table"))

  private def config(
      ingestionMethod: Option[String] = None,
      uploadMethod: Option[String] = None,
      blobs: Seq[String] = Seq(storage),
      lakes: Seq[String] = Seq.empty) =
    IngestionConfig(ingestionMethod, uploadMethod, 70, 1024L, blobs, lakes)

  private def options(
      writeMode: WriteMode.Value = WriteMode.Transactional,
      enableIngestV2: Boolean = true,
      debug: KustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions(),
      props: Option[SparkIngestionProperties] = None,
      format: IngestionFormat.Value = IngestionFormat.CSV,
      adjustSchema: SchemaAdjustmentMode.Value = SchemaAdjustmentMode.NoAdjustment,
      userStorage: Option[Array[IngestionStorageParameters]] = None,
      tokenProvider: Option[StorageTokenProvider] = None) =
    WriteOptions(
      writeMode = writeMode,
      kustoCustomDebugWriteOptions = debug,
      enableIngestV2 = enableIngestV2,
      maybeSparkIngestionProperties = props,
      ingestionFormat = format,
      adjustSchema = adjustSchema,
      maybeIngestionBlobStorage = userStorage,
      storageTokenProvider = tokenProvider)

  private val auth = KustoAccessTokenAuthentication("token")
  private val mapping =
    """[{"columnName":"Id","columnType":"int","properties":{"Ordinal":"0"}},""" +
      """{"columnName":"Name","columnType":"string","properties":{"Ordinal":"1"}}]"""

  private def copyBySerialization[T](value: T): T = {
    val bytes = new java.io.ByteArrayOutputStream()
    val output = new java.io.ObjectOutputStream(bytes)
    try output.writeObject(value)
    finally output.close()
    val input = new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(bytes.toByteArray))
    try input.readObject().asInstanceOf[T]
    finally input.close()
  }

  "IngestV2Authentication.prepare" should "reuse callback registrations across task serialization without mixing registrations" in {
    val callback = new IngestV2IdentityTestCallback
    val original = KustoTokenProviderAuthentication(callback)
    val prepared = IngestV2Authentication.prepare(original)
    val restored = copyBySerialization(prepared)
    prepared shouldBe restored
    prepared.hashCode shouldBe restored.hashCode
    IngestV2Authentication.prepare(original) shouldBe prepared
    IngestV2Authentication.prepare(
      KustoTokenProviderAuthentication(new IngestV2IdentityTestCallback)) should not be prepared
    var creations = 0
    val cache = new IngestV2BoundedCache[
      com.microsoft.kusto.spark.authentication.KustoAuthentication,
      Object](2, _ => { creations += 1; new Object }, _ => ())
    cache.use(prepared)(identity) should be theSameInstanceAs cache.use(restored)(identity)
    creations shouldBe 1
  }

  "IngestV2BoundedCache" should "evict idle entries, never close an active lease, and release failed calls" in {
    val closed = scala.collection.mutable.Buffer.empty[String]
    val cache =
      new IngestV2BoundedCache[String, String](1, identity, value => { closed += value; () })
    cache.use("active") { _ =>
      an[IngestV2CacheTimeoutException] should be thrownBy
        cache.use("other", 5.millis)(_ => ())
      closed shouldBe empty
    }
    an[IllegalStateException] should be thrownBy cache.use("other") { _ =>
      throw new IllegalStateException("test failure")
    }
    closed.toList shouldBe List("active")
    cache.use("last")(_ => ())
    cache.size shouldBe 1
    closed.toList shouldBe List("active", "other")
    cache.clear()
    closed.toList shouldBe List("active", "other", "last")
    IngestV2WriterOrchestrator.isCacheTimeout(
      new org.apache.spark.SparkException(
        "worker failed",
        new IngestV2CacheTimeoutException)) shouldBe true
    IngestV2WriterOrchestrator.isCacheTimeout(
      new java.util.concurrent.TimeoutException("not a cache capacity failure")) shouldBe false
  }

  it should "close an evicted entry even when creating the new one fails" in {
    val closed = scala.collection.mutable.Buffer.empty[String]
    val cache = new IngestV2BoundedCache[String, String](
      1,
      key => if (key == "bad") throw new IllegalStateException("create failed") else key,
      value => { closed += value; () })
    cache.use("old")(_ => ())
    an[IllegalStateException] should be thrownBy cache.use("bad")(_ => ())
    closed.toList shouldBe List("old")
    cache.size shouldBe 0
  }

  it should "close entries left idle, but never one in use or the one asked for" in {
    val closed = scala.collection.mutable.Buffer.empty[String]
    var clock = 0L
    val cache = new IngestV2BoundedCache[String, String](
      10,
      identity,
      value => { closed += value; () },
      idleTimeout = 10.minutes,
      now = () => clock)
    cache.use("old")(_ => ())
    cache.use("busy") { _ =>
      clock += 11.minutes.toNanos
      cache.use("old")(_ => ()) // idle, but asked for: reused
      closed shouldBe empty
      clock += 11.minutes.toNanos
      cache.use("new")(_ => ()) // "old" expired; "busy" is in use
      closed.toList shouldBe List("old")
    }
    cache.size shouldBe 2
    clock += 11.minutes.toNanos
    cache.use("newer")(_ => ())
    closed.toSet shouldBe Set("old", "busy", "new")
    cache.size shouldBe 1
  }

  "IngestV2SdkLifecycle" should "close both real beta SDK HTTP transports" in {
    val dm = "https://ingest-lifecycle-test.kusto.windows.net"
    val configuration = new com.microsoft.azure.kusto.ingest.v2.ConfigurationClient(
      dm,
      IngestV2Authentication.createTokenCredential(auth, dm),
      false,
      new com.microsoft.azure.kusto.ingest.v2.common.models.ClientDetails("test", "test", ""),
      null,
      null)
    val provider = new IngestV2ClientProvider(dm, auth)
    try {
      val configHttp = IngestV2SdkLifecycle.initialize(configuration)
      val queuedHttp = IngestV2SdkLifecycle.initialize(provider.queuedClient)
      val configJob = kotlinx.coroutines.JobKt.getJob(configHttp.getCoroutineContext)
      val queuedJob = kotlinx.coroutines.JobKt.getJob(queuedHttp.getCoroutineContext)
      configJob.isActive shouldBe true
      queuedJob.isActive shouldBe true
      IngestV2SdkLifecycle.close(configuration)
      provider.close()
      configJob.isCompleted shouldBe true
      queuedJob.isCompleted shouldBe true
    } finally {
      IngestV2SdkLifecycle.close(configuration)
      provider.close()
    }
  }

  "IngestV2ClientProvider" should "send the existing path's application name plus an ingest-v2 marker" in {
    val existing = KustoClientCache
      .getClient(
        "https://client-name-test.kusto.windows.net",
        auth,
        Some("https://ingest-client-name-test.kusto.windows.net"),
        "client-name-test")
      .ingestKcsb
      .getApplicationNameForTracing
    IngestV2ClientProvider.clientDetails.getApplicationForTracing shouldBe
      s"$existing|ingest:{v2}"

    val provider =
      new IngestV2ClientProvider("https://ingest-client-name-test.kusto.windows.net", auth)
    try {
      val apiClient = classOf[com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient]
        .getDeclaredField("apiClient")
      apiClient.setAccessible(true)
      apiClient
        .get(provider.queuedClient)
        .asInstanceOf[com.microsoft.azure.kusto.ingest.v2.KustoBaseApiClient]
        .getClientDetails shouldBe IngestV2ClientProvider.clientDetails
    } finally provider.close()
  }

  "IngestV2QueuedWriter.awaitSubmit" should "cancel an unfinished SDK call before an interrupted lease is released" in {
    val pending = new java.util.concurrent.CompletableFuture[String]() {
      override def get(timeout: Long, unit: TimeUnit): String =
        throw new InterruptedException("task canceled")
    }
    an[InterruptedException] should be thrownBy IngestV2QueuedWriter.awaitSubmit(pending, 1000)
    pending.isCancelled shouldBe true
  }

  "Ingest-v2 Parquet fallback" should "reject positional CSV binding that differs from Parquet name binding" in {
    val target = new com.fasterxml.jackson.databind.ObjectMapper()
      .readTree("""[{"Name":"a"},{"Name":"b"}]""")
      .elements()
      .asScala
      .toArray
    val reversed = StructType(Array(StructField("b", StringType), StructField("a", StringType)))
    val parquet = options(format = IngestionFormat.Parquet)
    val blankMapping = new SparkIngestionProperties()
    blankMapping.csvMapping = " "
    blankMapping.csvMappingNameReference = " "
    // None: the existing path was chosen while planning (e.g. the configuration could not be read).
    for {
      selected <- Seq(Some(IngestionFormat.CSV), None)
      runtimeFallback <- Seq(false, true)
      props <- Seq(None, Some(blankMapping))
    } {
      an[com.microsoft.kusto.spark.exceptions.SchemaMatchException] should be thrownBy
        IngestV2WriterOrchestrator.validateCsvFallback(
          parquet.copy(maybeSparkIngestionProperties = props),
          selected,
          reversed,
          target,
          runtimeFallback)
    }
    an[com.microsoft.kusto.spark.exceptions.SchemaMatchException] should be thrownBy
      IngestV2WriterOrchestrator.validateCsvFallback(
        parquet,
        Some(IngestionFormat.Parquet),
        reversed,
        target,
        runtimeFallback = true)
    IngestV2WriterOrchestrator.validateCsvFallback(
      parquet,
      Some(IngestionFormat.CSV),
      StructType(reversed.fields.reverse),
      target)
    IngestV2WriterOrchestrator.validateCsvFallback(
      parquet,
      Some(IngestionFormat.Parquet),
      reversed,
      target)
    IngestV2WriterOrchestrator.validateCsvFallback(
      parquet.copy(enableIngestV2 = false),
      None,
      reversed,
      target)
    IngestV2WriterOrchestrator.validateCsvFallback(
      parquet.copy(writeMode = WriteMode.KustoStreaming),
      None,
      reversed,
      target)
    IngestV2WriterOrchestrator.validateCsvFallback(
      parquet.copy(adjustSchema = SchemaAdjustmentMode.GenerateDynamicCsvMapping),
      None,
      reversed,
      target)
  }

  "Ingest-v2 finalization" should "bound the caller's wait without canceling or retrying a possible commit" in {
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val finished = new CountDownLatch(1)
    try {
      val error = intercept[IngestV2WriterOrchestrator.FinalizationTimeoutException] {
        IngestV2WriterOrchestrator.awaitFinalization(50.millis) {
          started.countDown()
          try release.await(5, TimeUnit.SECONDS)
          finally finished.countDown()
        }
      }
      started.await(5, TimeUnit.SECONDS) shouldBe true
      error.getMessage should include("outcome is uncertain")
      finished.getCount shouldBe 1L
    } finally {
      release.countDown()
      finished.await(5, TimeUnit.SECONDS) shouldBe true
    }
    val failure = new java.util.concurrent.TimeoutException("polling finished with a timeout")
    intercept[java.util.concurrent.TimeoutException] {
      IngestV2WriterOrchestrator.awaitFinalization(5.seconds) { throw failure }
    } should be theSameInstanceAs failure
  }

  "LazyStorageTokenProvider" should "construct providers only when needed and preserve initialized providers during serialization" in {
    IngestV2DeferredStorageTestProvider.created.set(0)
    val parameters = CaseInsensitiveMap(Map("token" -> "test-token"))
    val provider = new LazyStorageTokenProvider(
      classOf[IngestV2DeferredStorageTestProvider].getName,
      parameters)
    val restored = copyBySerialization(provider)
    IngestV2DeferredStorageTestProvider.created.get shouldBe 0
    restored.getToken shouldBe "test-token"
    restored.getToken shouldBe "test-token"
    IngestV2DeferredStorageTestProvider.created.get shouldBe 1
    copyBySerialization(restored).getToken shouldBe "test-token"
    IngestV2DeferredStorageTestProvider.created.get shouldBe 1
  }

  "Asynchronous finalization" should "not impose the synchronous caller-wait deadline" in {
    val finished = new CountDownLatch(1)
    try {
      IngestV2WriterOrchestrator.finalizeWithOptions(
        options().copy(isAsync = true, timeout = 1.millis)) {
        try Thread.sleep(25)
        finally finished.countDown()
      }
      finished.getCount shouldBe 0L
    } finally finished.await(5, TimeUnit.SECONDS) shouldBe true
  }

  it should "not load an unused provider for streaming or storage-only CSV but reject a broken OneLake CSV provider before submission" in {
    val missing = new LazyStorageTokenProvider("missing.StorageTokenProvider", Map.empty)
    val base = Map(
      KustoSinkOptions.KUSTO_CLUSTER -> "https://c.kusto.windows.net",
      KustoSinkOptions.KUSTO_DATABASE -> "db",
      KustoSinkOptions.KUSTO_TABLE -> "t",
      KustoSinkOptions.KUSTO_ACCESS_TOKEN -> "token",
      KustoSinkOptions.KUSTO_WRITE_MODE -> WriteMode.KustoStreaming.toString,
      KustoDebugOptions.KUSTO_ENABLE_INGEST_V2 -> "true",
      KustoSinkOptions.KUSTO_STORAGE_TOKEN_PROVIDER_CLASSPATH -> "missing.StorageTokenProvider")
    KustoDataSourceUtils.parseSinkParameters(base).writeOptions.storageTokenProvider shouldBe None
    // With ingest-v2 off (or the flag present but null), its options are ignored as before.
    for (flag <- Seq("false", null)) {
      val off = KustoDataSourceUtils
        .parseSinkParameters(
          base - KustoSinkOptions.KUSTO_WRITE_MODE +
            (KustoDebugOptions.KUSTO_ENABLE_INGEST_V2 -> flag) +
            (KustoSinkOptions.KUSTO_INGESTION_FORMAT -> "avro"))
        .writeOptions
      off.enableIngestV2 shouldBe false
      off.storageTokenProvider shouldBe None
      off.ingestionFormat shouldBe IngestionFormat.CSV
    }
    IngestV2WriterOrchestrator
      .plan(coordinates, auth, options(tokenProvider = Some(missing)), config())
      .isRight shouldBe true
    IngestV2WriterOrchestrator
      .plan(
        coordinates,
        auth,
        options(tokenProvider = Some(missing)),
        config(uploadMethod = Some("Lake"), lakes = Seq(workspaceLake)))
      .isLeft shouldBe true
  }

  "ingestionFormat" should "accept only csv or parquet, and parquet only with UTC" in {
    import java.security.InvalidParameterException
    import KustoDataSourceUtils.parseIngestionFormat
    val utc = "UTC"
    parseIngestionFormat(None, utc, ingestV2Applies = true) shouldBe IngestionFormat.CSV
    parseIngestionFormat(Some(" "), utc, ingestV2Applies = true) shouldBe IngestionFormat.CSV
    parseIngestionFormat(Some("CSV"), "Asia/Kolkata", ingestV2Applies = true) shouldBe
      IngestionFormat.CSV
    // Unknown ids count as UTC, as in the CSV writer (java.util.TimeZone).
    Seq("UTC", "Etc/UTC", "GMT", "GMT+00:00", "utc", "not-a-zone").foreach { zone =>
      parseIngestionFormat(Some(" Parquet "), zone, ingestV2Applies = true) shouldBe
        IngestionFormat.Parquet
    }
    Seq("America/New_York", "Europe/London", "PST", "GMT+05:30").foreach { zone =>
      an[InvalidParameterException] should be thrownBy
        parseIngestionFormat(Some("parquet"), zone, ingestV2Applies = true)
    }
    val error = the[InvalidParameterException] thrownBy
      parseIngestionFormat(Some("avro-secret"), utc, ingestV2Applies = true)
    error.getMessage should not include "avro-secret"
    // Not checked when ingest-v2 is not used (off, or streaming writes).
    parseIngestionFormat(Some("avro"), utc, ingestV2Applies = false) shouldBe IngestionFormat.CSV
    parseIngestionFormat(Some("parquet"), "America/New_York", ingestV2Applies = false) shouldBe
      IngestionFormat.Parquet
  }

  "enableIngestV2" should "be off unless the option is set" in {
    val base = Map(
      KustoSinkOptions.KUSTO_CLUSTER -> "https://c.kusto.windows.net",
      KustoSinkOptions.KUSTO_DATABASE -> "db",
      KustoSinkOptions.KUSTO_TABLE -> "t",
      KustoSinkOptions.KUSTO_ACCESS_TOKEN -> "token")
    KustoDataSourceUtils.parseSinkParameters(base).writeOptions.enableIngestV2 shouldBe false
    KustoDataSourceUtils
      .parseSinkParameters(base + (KustoDebugOptions.KUSTO_ENABLE_INGEST_V2 -> "true"))
      .writeOptions
      .enableIngestV2 shouldBe true
  }

  "KustoWriter.planIngestV2" should "never use ingest-v2 when off or streaming, without calling the service" in {
    // An unreachable DM: if the configuration were requested, the call would fail or hang.
    val offline = coordinates.copy(ingestionUrl = Some("https://ingest-unreachable.invalid"))
    KustoWriter.planIngestV2(offline, auth, options(enableIngestV2 = false)) shouldBe None
    KustoWriter.planIngestV2(
      offline,
      auth,
      options(writeMode = WriteMode.KustoStreaming)) shouldBe None
  }

  it should "check the write's own settings before asking the service for its configuration" in {
    val offline = coordinates.copy(ingestionUrl = Some("https://ingest-unreachable.invalid"))
    val bothMappings =
      new SparkIngestionProperties(csvMapping = mapping, csvMappingNameReference = "m")
    IngestV2TestHooks.failInsteadOfFallback = true
    try {
      Seq(
        options(userStorage =
          Some(Array(new IngestionStorageParameters("https://s", "c", "", "sas")))) ->
          "user-provided ingestion storage",
        options(debug = KustoCustomDebugWriteOptions(ensureNoDuplicatedBlobs = true)) ->
          "ensureNoDuplicatedBlobs",
        options(props = Some(bothMappings)) -> "mapping reference").foreach { case (o, reason) =>
        // Asking the unreachable service first would report that failure instead.
        the[IllegalStateException] thrownBy KustoWriter
          .planIngestV2(offline, auth, o) should have message
          s"ingest-v2 was not used: ${IngestV2WriterOrchestrator.unsupportedReason(o).get}"
        IngestV2WriterOrchestrator.unsupportedReason(o).get should include(reason)
      }
    } finally {
      IngestV2TestHooks.reset()
      IngestV2ConfigurationProvider.clearCache()
    }
  }

  "IngestionConfig" should "prefer ingest-v2 only for Rest ingestion with Lake upload, ignoring case" in {
    for {
      (ingestion, upload, expected) <- Seq(
        (Some("Rest"), Some("Lake"), true),
        (Some(" rest "), Some("LAKE"), true),
        // Outbound access protection without Private Link.
        (Some("Queue"), Some("Lake"), false),
        (Some("Rest"), Some("Storage"), false),
        (Some("Queue"), Some("Storage"), false),
        (Some("Rest"), None, false),
        (None, Some("Lake"), false),
        (None, None, false))
    } withClue(s"$ingestion, $upload: ") {
      config(ingestionMethod = ingestion, uploadMethod = upload).isV2Preferred shouldBe expected
    }
  }

  it should "select upload targets like the SDK" in {
    config(lakes = Seq(lake)).selectUploadTargets() shouldBe UploadTargets(
      Seq(storage),
      isLake = false)
    config(uploadMethod = Some("lake"), lakes = Seq(lake)).selectUploadTargets() shouldBe
      UploadTargets(Seq(lake), isLake = true)
    config(blobs = Seq.empty, lakes = Seq(lake)).selectUploadTargets().isLake shouldBe true
    config(uploadMethod = Some("Lake")).selectUploadTargets().isLake shouldBe false
    an[IllegalStateException] should be thrownBy config(blobs = Seq.empty).selectUploadTargets()
  }

  it should "never print container URLs" in {
    val text = config(lakes = Seq(lake)).toString + config().selectUploadTargets().toString
    text should not include "secret"
    text should not include "acct"
  }

  it should "read the service response and replace invalid limits with defaults" in {
    val response = new ConfigurationResponse(
      new ContainerSettings(
        List(new ContainerInfo(storage), new ContainerInfo(" ")).asJava,
        List(new ContainerInfo(lake)).asJava,
        "01:00:00",
        "Lake"),
      new IngestionSettings(0L, -1L, "Rest"))
    val parsed = IngestionConfig.fromConfigurationResponse(response).get
    parsed.blobPaths shouldBe Seq(storage)
    parsed.oneLakePaths shouldBe Seq(lake)
    parsed.maxBlobsPerBatch shouldBe IngestionConfig.DefaultMaxBlobsPerBatch
    parsed.maxDataSizeBytes shouldBe IngestionConfig.DefaultMaxDataSizeBytes
    parsed.prefersLakeUpload shouldBe true
    IngestionConfig.fromConfigurationResponse(null) shouldBe None
  }

  it should "never put more blobs in one request than the service accepts" in {
    def parsed(maxBlobs: Long) =
      IngestionConfig
        .fromConfigurationResponse(
          new ConfigurationResponse(
            new ContainerSettings(List(new ContainerInfo(storage)).asJava, null, null, null),
            new IngestionSettings(maxBlobs, 1L, null)))
        .get
        .maxBlobsPerBatch
    parsed(100) shouldBe IngestionConfig.MaxBlobsPerRequest
    parsed(5) shouldBe 5
  }

  "UploadTargets.pathFor" should "spread partitions, including negative ids" in {
    val targets = UploadTargets(Seq("a", "b"), isLake = false)
    Seq(0, 1, 2, -1).map(targets.pathFor) shouldBe Seq("a", "b", "a", "b")
  }

  "IngestV2ConfigurationProvider" should "parse .NET time spans and bound the cache time" in {
    import IngestV2ConfigurationProvider._
    parseTimeSpan("00:30:00") shouldBe Some(Duration.ofMinutes(30))
    parseTimeSpan("1.02:00:00.5") shouldBe Some(Duration.ofHours(26))
    parseTimeSpan("PT1H") shouldBe None
    parseTimeSpan(null) shouldBe None
    cacheTtl(Some(Duration.ofSeconds(5))) shouldBe Duration.ofSeconds(5)
    cacheTtl(Some(Duration.ZERO)) shouldBe MaxCacheTtl
    cacheTtl(Some(Duration.ofSeconds(-1))) shouldBe MaxCacheTtl
    cacheTtl(Some(Duration.ofMinutes(10))) shouldBe Duration.ofMinutes(10)
    cacheTtl(Some(Duration.ofDays(1))) shouldBe MaxCacheTtl
    cacheTtl(None) shouldBe MaxCacheTtl
  }

  "AccessTokens" should "use the JWT expiry and treat other tokens as expiring now" in {
    val exp = 4102444800L // 2100-01-01
    def part(s: String) =
      Base64.getUrlEncoder.withoutPadding.encodeToString(s.getBytes(StandardCharsets.UTF_8))
    val jwt = s"${part("""{"alg":"none"}""")}.${part(s"""{"exp":$exp}""")}.sig"
    AccessTokens.fromRawToken(jwt).getExpiresAt.toEpochSecond shouldBe exp
    AccessTokens.expiryOf("not-a-jwt") shouldBe None
    AccessTokens
      .fromRawToken("not-a-jwt")
      .getExpiresAt
      .isAfter(OffsetDateTime.now().plusMinutes(1)) shouldBe false
  }

  "KustoResourceCredential" should "use the endpoint audience like the .NET Kusto.Ingest.V2 client" in {
    import com.azure.core.credential.{AccessToken, TokenCredential, TokenRequestContext}
    import com.microsoft.azure.kusto.data.auth.CloudInfo
    import com.microsoft.azure.kusto.data.exceptions.{
      DataClientException,
      DataServiceException,
      ExceptionUtils,
      KustoClientInvalidConnectionStringException
    }
    import reactor.core.publisher.Mono

    def endpoint(name: String, metadata: Mono[CloudInfo]): String = {
      val dm = s"https://ingest-$name.kusto.windows.net"
      CloudInfo.manuallyAddToCache(dm, metadata)
      dm
    }
    def scopesSeen(dm: String, rescope: Boolean = true): Set[String] = {
      val seen = new java.util.concurrent.CopyOnWriteArrayList[String]()
      val inner = new TokenCredential {
        override def getToken(r: TokenRequestContext) =
          Mono.fromCallable(() => getTokenSync(r))
        override def getTokenSync(r: TokenRequestContext) = {
          seen.addAll(r.getScopes)
          new AccessToken("t", OffsetDateTime.now().plusHours(1))
        }
      }
      val credential = new KustoResourceCredential(inner, dm, rescope)
      val sdkRequest = new TokenRequestContext().addScopes(s"$dm/.default")
      credential.getTokenSync(sdkRequest)
      credential.getToken(sdkRequest).block()
      seen.asScala.toSet
    }
    def cloud(resource: String, mfa: Boolean = false) =
      Mono.just(
        new CloudInfo(
          mfa,
          CloudInfo.DEFAULT_PUBLIC_LOGIN_URL,
          "app",
          "redirect",
          resource,
          "fpa"))

    // Metadata resource kept as is (no ".kustomfa." rewrite, no slash trimming), like .NET.
    scopesSeen(
      endpoint(
        "aud-meta",
        cloud("https://kusto.example.kusto.windows.net/", mfa = true))) shouldBe
      Set("https://kusto.example.kusto.windows.net//.default")
    // Empty resource, or an error status from the metadata endpoint: public cloud default.
    val defaultScope = Set("https://kusto.kusto.windows.net/.default")
    scopesSeen(endpoint("aud-empty", cloud(""))) shouldBe defaultScope
    scopesSeen(
      endpoint(
        "aud-status",
        Mono.error(
          new DataServiceException(
            "x",
            "Error in metadata endpoint, got code: 500",
            true)))) shouldBe defaultScope
    // A 429 that persists after retries, as CloudInfo reports it.
    val throttled = ExceptionUtils.unwrapCloudInfoException(
      "x",
      new DataServiceException(
        "x",
        "Error in metadata endpoint, got code: 429\nWith error: ",
        false))
    throttled shouldBe a[DataClientException]
    scopesSeen(endpoint("aud-429", Mono.error(throttled))) shouldBe defaultScope
    // Unreachable metadata endpoint: fail, like .NET.
    val unreachable = endpoint(
      "aud-down",
      Mono.error(
        new DataServiceException("x", "IOException", new java.io.IOException("down"), false)))
    a[DataServiceException] should be thrownBy scopesSeen(unreachable)
    val down = ExceptionUtils.unwrapCloudInfoException("x", new java.net.ConnectException("down"))
    an[Exception] should be thrownBy scopesSeen(endpoint("aud-down2", Mono.error(down)))
    // User tokens keep the requested scope but still need a trusted endpoint.
    val requested = endpoint("aud-raw", cloud("https://kusto.kusto.windows.net"))
    scopesSeen(requested, rescope = false) shouldBe Set(s"$requested/.default")
    val untrusted = "https://ingest-aud.not-kusto.example.com"
    CloudInfo.manuallyAddToCache(untrusted, cloud("https://kusto.kusto.windows.net"))
    a[KustoClientInvalidConnectionStringException] should be thrownBy scopesSeen(
      untrusted,
      rescope = false)
  }

  "LakeFolderLocation" should "split the URL like the .NET LakeFolder" in {
    val location = LakeFolderLocation.parse(
      "https://ws1.z6.dfs.fabric.microsoft.com/workspace-id/item/Files/my%20folder")
    location.containerUrl shouldBe "https://ws1.z6.blob.fabric.microsoft.com/workspace-id"
    location.folder shouldBe "item/Files/my folder"
    location.rawFolder shouldBe "item/Files/my%20folder"
    location.blobPath("a.csv.gz") shouldBe "item/Files/my folder/a.csv.gz"
    LakeFolderLocation.parse("https://h.blob.x.com/ws").blobPath("a") shouldBe "a"
    location.blobUrl("a b+c.csv.gz") shouldBe
      "https://ws1.z6.blob.fabric.microsoft.com/workspace-id/item/Files/my%20folder/a%20b%2Bc.csv.gz"
    LakeFolderLocation
      .parse("https://h.blob.x.com/ws")
      .blobUrl("a") shouldBe "https://h.blob.x.com/ws/a"
    an[IllegalArgumentException] should be thrownBy LakeFolderLocation.parse(
      "http://h.dfs.x.com/ws/f")
    an[IllegalArgumentException] should be thrownBy LakeFolderLocation.parse(
      "https://h.dfs.x.com/")
  }

  "IngestV2ParquetWriter" should "stage under a unique folder and keep the shared Hadoop settings unchanged" in {
    val staging = IngestV2ParquetWriter.stagingLocation(lake, "req-1")
    staging.abfssDir should startWith(
      "abfss://11111111-2222-3333-4444-555555555555@ws1.z6.dfs.fabric.microsoft.com/item/Files/ingest/spark-ingest-v2/")
    staging.blobDirUrl should startWith(
      "https://ws1.z6.blob.fabric.microsoft.com/11111111-2222-3333-4444-555555555555/item/Files/ingest/spark-ingest-v2/")
    IngestV2ParquetWriter.stagingLocation(lake, "req-1") should not equal staging

    val key = IngestV2ParquetWriter.ValidEndpointsKey
    val conf = new Configuration(false)
    IngestV2ParquetWriter.hadoopOptions(conf, staging.abfssDir) shouldBe empty
    conf.set(key, "dfs.core.windows.net")
    IngestV2ParquetWriter.hadoopOptions(conf, staging.abfssDir) shouldBe
      Map(key -> "dfs.core.windows.net,ws1.z6.dfs.fabric.microsoft.com")
    conf.get(key) shouldBe "dfs.core.windows.net"
    conf.set(key, "WS1.z6.dfs.fabric.microsoft.com")
    IngestV2ParquetWriter.hadoopOptions(conf, staging.abfssDir) shouldBe empty

    val spaced = IngestV2ParquetWriter.stagingLocation(s"$lake/my%20folder", "req-1")
    spaced.abfssDir should include("/my folder/")
    conf.set(key, "dfs.core.windows.net")
    IngestV2ParquetWriter.hadoopOptions(conf, spaced.abfssDir) shouldBe
      Map(key -> "dfs.core.windows.net,ws1.z6.dfs.fabric.microsoft.com")
  }

  "IngestV2RequestProperties" should "convert the connector's CSV mapping and reject anything else" in {
    val columns = IngestV2RequestProperties.parseCsvMapping(mapping).get.asScala
    columns.map(_.getColumnName) shouldBe Seq("Id", "Name")
    IngestV2RequestProperties.parseCsvMapping(
      """[{"Name":"Id","DataType":"int"}]""") shouldBe None
    IngestV2RequestProperties.parseCsvMapping(
      """[{"columnName":"Id","columnType":"int","extra":1}]""") shouldBe None
    IngestV2RequestProperties.parseCsvMapping("[]") shouldBe None
    IngestV2RequestProperties.parseCsvMapping("not json") shouldBe None
  }

  it should "report settings that ingest-v2 cannot honour" in {
    def reason(p: SparkIngestionProperties, f: IngestionFormat.Value = IngestionFormat.CSV) =
      IngestV2RequestProperties.unsupportedReason(Some(p), f)
    reason(new SparkIngestionProperties(csvMapping = mapping)) shouldBe None
    reason(
      new SparkIngestionProperties(
        csvMapping = mapping,
        csvMappingNameReference = "m")) should not be empty
    reason(
      new SparkIngestionProperties(csvMappingNameReference = "m"),
      IngestionFormat.Parquet) should not be empty
    reason(new SparkIngestionProperties(csvMapping = """{"x":1}""")) should not be empty
    IngestV2RequestProperties.unsupportedReason(None, IngestionFormat.Parquet) shouldBe None
  }

  it should "carry the user's ingestion properties" in {
    val created = Instant.parse("2021-07-01T00:00:00Z")
    val props = new SparkIngestionProperties(
      dropByTags = List("d").asJava,
      ingestByTags = List("i").asJava,
      additionalTags = List("a").asJava,
      ingestIfNotExists = List("i").asJava,
      creationTime = created,
      csvMappingNameReference = "map")
    val built = IngestV2RequestProperties.build(Some(props), IngestionFormat.CSV)
    built.getEnableTracking shouldBe true
    Option(built.getSkipBatching).exists(_.booleanValue()) shouldBe false
    built.getTags.asScala should contain allOf ("drop-by:d", "ingest-by:i", "a")
    built.getIngestIfNotExists.asScala shouldBe Seq("i")
    built.getCreationTime shouldBe OffsetDateTime.ofInstant(created, ZoneOffset.UTC)
    built.getIngestionMappingReference shouldBe "map"
    IngestV2RequestProperties
      .build(None, IngestionFormat.CSV, forceSkipBatching = true)
      .getSkipBatching shouldBe true
    IngestV2RequestProperties
      .build(None, IngestionFormat.CSV, enableTracking = false)
      .getEnableTracking shouldBe false
  }

  it should "match the legacy SDK properties for default, named and inline CSV mappings" in {
    val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
    def values(list: java.util.List[String]): Seq[String] =
      Option(list).map(_.asScala.toSeq).getOrElse(Seq.empty)
    for {
      flush <- Seq(false, true)
      mappingKind <- Seq("none", "named", "inline")
      populated <- Seq(false, true)
    } withClue(s"flush=$flush, mapping=$mappingKind, populated=$populated: ") {
      val properties = new SparkIngestionProperties(
        flushImmediately = flush,
        dropByTags = if (populated) List("drop-1", "drop-2").asJava else null,
        ingestByTags = if (populated) List("ingest-1").asJava else null,
        additionalTags = if (populated) List("custom-tag").asJava else null,
        ingestIfNotExists = if (populated) List("ingest-1").asJava else null,
        creationTime = if (populated) Instant.parse("2024-02-29T12:34:56.123456789Z") else null,
        csvMapping = if (mappingKind == "inline") mapping else null,
        csvMappingNameReference = if (mappingKind == "named") "named mapping" else null)
      val legacy = properties.toIngestionProperties("db", "table")
      val v2 = IngestV2RequestProperties.build(Some(properties), IngestionFormat.CSV)
      Option(v2.getSkipBatching).exists(_.booleanValue()) shouldBe legacy.getFlushImmediately
      val legacyTags = values(legacy.getAdditionalTags) ++
        values(legacy.getIngestByTags).map("ingest-by:" + _) ++
        values(legacy.getDropByTags).map("drop-by:" + _)
      values(v2.getTags).sorted shouldBe legacyTags.sorted
      values(v2.getIngestIfNotExists) shouldBe values(legacy.getIngestIfNotExists)
      Option(v2.getCreationTime).map(_.toInstant) shouldBe
        Option(legacy.getAdditionalProperties.get("creationTime")).map(Instant.parse)
      Option(v2.getIngestionMappingReference) shouldBe
        Option(legacy.getIngestionMapping.getIngestionMappingReference)
      Option(v2.getIngestionMapping).map(mapper.readTree) shouldBe
        Option(legacy.getAdditionalProperties.get("ingestionMapping")).map(mapper.readTree)
    }
  }

  "IngestV2StatusTracker" should "succeed only when every blob succeeded" in {
    import IngestV2StatusTracker._
    def status(succeeded: Long, failed: Long, inProgress: Long, canceled: Long) =
      new Status(succeeded, failed, inProgress, canceled)
    val done = Counts.of(status(2, 0, 0, 0))
    isDone(done, 2) shouldBe true
    isSuccess(done, 2) shouldBe true
    isSuccess(done, 3) shouldBe false
    val failed = Counts.of(status(1, 1, 0, 0))
    isDone(failed, 2) shouldBe true
    isSuccess(failed, 2) shouldBe false
    isDone(Counts.of(status(1, 0, 1, 0)), 2) shouldBe false
    isSuccess(Counts.of(status(2, 0, 0, 1)), 2) shouldBe false
    Counts.of(null) shouldBe Counts(0, 0, 0, 0)
  }

  "IngestV2WriterOrchestrator" should "derive the DM URL like the existing client" in {
    IngestV2WriterOrchestrator.dmUrl(coordinates) shouldBe
      "https://ingest-trd-abc.z6.kusto.fabric.microsoft.com"
    IngestV2WriterOrchestrator.dmUrl(coordinates.copy(ingestionUrl = Some("https://dm"))) shouldBe
      "https://dm"
  }

  it should "keep the existing path for settings ingest-v2 does not support" in {
    def plan(o: WriteOptions, c: IngestionConfig = config(ingestionMethod = Some("Rest"))) =
      IngestV2WriterOrchestrator.plan(coordinates, auth, o, c)
    val lakeConfig =
      config(uploadMethod = Some("Lake"), blobs = Seq.empty, lakes = Seq(workspaceLake))

    plan(
      options(),
      config(ingestionMethod = Some("Rest"), blobs = Seq.empty)).isLeft shouldBe true
    plan(options(), lakeConfig).left.get should include("storage token provider")
    plan(
      options(
        format = IngestionFormat.Parquet,
        adjustSchema = SchemaAdjustmentMode.GenerateDynamicCsvMapping),
      lakeConfig).isLeft shouldBe true
    plan(
      options(
        format = IngestionFormat.Parquet,
        props = Some(new SparkIngestionProperties(csvMappingNameReference = "m"))),
      lakeConfig).left.get should include("CSV mapping")
  }

  it should "write CSV when parquet is asked for but only storage containers exist" in {
    IngestV2WriterOrchestrator.effectiveFormat(
      IngestionFormat.Parquet,
      UploadTargets(Seq(storage), isLake = false)) shouldBe IngestionFormat.CSV
    IngestV2WriterOrchestrator.effectiveFormat(
      IngestionFormat.Parquet,
      UploadTargets(Seq(lake), isLake = true)) shouldBe IngestionFormat.Parquet
  }

  "IngestV2SubmittedOperation" should "be serializable, since it is sent from executors to the driver" in {
    val op = IngestV2SubmittedOperation("id", "db", "t", "QUEUED", 3)
    val bytes = new java.io.ByteArrayOutputStream()
    new java.io.ObjectOutputStream(bytes).writeObject(op)
    new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(bytes.toByteArray))
      .readObject() shouldBe op
  }

  private val privateLinkLake =
    "https://0a1b.z87.daily-onelake.fabric.microsoft.com/0a1b/item/Ingestions/20261103-lakedata"

  it should "send storage tokens only to OneLake hosts" in {
    import IngestV2WriterOrchestrator.isTrustedLakeFolder
    Seq(
      privateLinkLake,
      workspaceLake,
      workspaceLake.replace(".dfs.", ".blob."),
      "https://87e63f193aeb40a99407b9cdb8315ea9.z87.daily-dfs.fabric.microsoft.com/ws/item",
      "https://onelake.dfs.fabric.microsoft.com/ws/item/Files",
      "https://onelake.blob.fabric.microsoft.com/ws/item/Files",
      "https://daily-api.onelake.fabric.microsoft.com/ws/item/Ingestions").foreach { url =>
      withClue(url)(isTrustedLakeFolder(url) shouldBe true)
    }
    Seq(
      "http://onelake.dfs.fabric.microsoft.com/ws/item",
      "https://onelake.dfs.fabric.microsoft.com.evil.com/ws/item",
      "https://evil.com/onelake.dfs.fabric.microsoft.com/ws",
      "https://acct.blob.core.windows.net/c",
      "https://ws1.z6.dfs.fabric.microsoft.com/ws/item",
      "https://87e63f193aeb40a99407b9cdb8315ea9.z87.dfs.fabric.microsoft.com.evil.com/ws",
      "not a url").foreach { url =>
      withClue(url)(isTrustedLakeFolder(url) shouldBe false)
    }
    val untrusted = config(uploadMethod = Some("Lake"), lakes = Seq("https://evil.com/ws/item"))
    IngestV2WriterOrchestrator
      .plan(coordinates, auth, options(tokenProvider = Some(new TestTokenProvider)), untrusted)
      .left
      .get should include("evil.com")
    IngestV2WriterOrchestrator
      .plan(
        coordinates,
        auth,
        options(tokenProvider = Some(new TestTokenProvider)),
        config(uploadMethod = Some("Lake"), lakes = Seq(privateLinkLake)))
      .isRight shouldBe true
  }

  "Utf8CountingWriter" should "count the UTF-8 bytes of a row, including nested values" in {
    import org.apache.spark.sql.catalyst.InternalRow
    import org.apache.spark.sql.catalyst.util.GenericArrayData
    import org.apache.spark.sql.types.ArrayType
    import org.apache.spark.unsafe.types.UTF8String
    val out = new java.io.CharArrayWriter()
    val writer = new Utf8CountingWriter(out)
    writer.write('é')
    writer.write("日本")
    writer.writeStringField("a\"b😀")
    writer.writeUnescaped("{\"k\":\"ü\"}")
    writer.newLine()
    val schema =
      StructType(Seq(StructField("s", StringType), StructField("a", ArrayType(StringType))))
    val row = InternalRow(
      UTF8String.fromString("ça \"va\" 😀"),
      new GenericArrayData(Array[Any](UTF8String.fromString("ñ"), UTF8String.fromString("€"))))
    RowCSVWriterUtils.writeRowAsCSV(row, schema, java.time.ZoneOffset.UTC, writer)
    writer.getCounter shouldBe out.toString.getBytes(StandardCharsets.UTF_8).length
  }

  "IngestV2QueuedWriter.writeBlobs" should "keep every blob within the service's size limit" in {
    val streams = ListBuffer[(String, java.io.ByteArrayOutputStream)]()
    def newBlob(): V2BlobWriteResource = {
      val stream = new java.io.ByteArrayOutputStream()
      streams += (s"blob${streams.size}" -> stream)
      V2BlobWriteResource(stream, s"blob${streams.size - 1}")
    }
    def content(url: String): String = {
      val bytes = streams.find(_._1 == url).get._2.toByteArray
      new String(
        new java.util.zip.GZIPInputStream(new java.io.ByteArrayInputStream(bytes)).readAllBytes(),
        StandardCharsets.UTF_8)
    }
    val write = (row: String, w: Writer) => w.write(row + "\n")
    def writeBlobs(rows: Seq[String], soft: Long, hard: Long, buffered: Int = 1 << 20)(
        beforeLast: () => Unit = () => ())(full: String => Unit) =
      IngestV2QueuedWriter.writeBlobs(
        rows.iterator,
        write,
        soft,
        hard,
        newBlob _,
        beforeLast,
        buffered)(full)
    // Each row is 3 characters but 5 UTF-8 bytes, so only two rows fit in 12 bytes.
    val rows = Seq("éé", "üü", "ññ", "çç", "àà")
    val full = ListBuffer[String]()
    for (buffered <- Seq(1 << 20, 2)) {
      // With a 2-character buffer every row is counted first and then written out again.
      streams.clear(); full.clear()
      val last = writeBlobs(rows, 12L, 12L, buffered)()(full += _)
      full.toList shouldBe List("blob0", "blob1")
      last shouldBe Some("blob2")
      (full :+ last.get).map(content).mkString shouldBe rows.map(_ + "\n").mkString
      (full :+ last.get).map(content(_).getBytes(StandardCharsets.UTF_8).length) shouldBe
        List(10, 10, 5)
    }

    // The soft limit seals a blob as soon as it is reached.
    streams.clear(); full.clear()
    writeBlobs(rows, 5L, 12L)()(full += _) shouldBe None
    full should have size 5

    // If the pending submissions fail, the last blob is discarded, not left behind complete.
    streams.clear(); full.clear()
    an[IllegalStateException] should be thrownBy
      writeBlobs(rows.take(3), 12L, 12L)(() => throw new IllegalStateException("submit"))(
        full += _)
    full.toList shouldBe List("blob0")
    streams.map(_._1).toList shouldBe List("blob0", "blob1")
    an[java.io.EOFException] should be thrownBy content("blob1")

    // A single row above the limit fails the write, and the write does not fall back.
    streams.clear(); full.clear()
    val error = intercept[RowTooLargeException] {
      writeBlobs(Seq("ab", "x" * 20), 100L, 12L, buffered = 4)()(full += _)
    }
    error.getMessage should include("21 bytes")
    full shouldBe empty
    IngestV2WriterOrchestrator.permitsFallback(
      new org.apache.spark.SparkException("Job aborted", error)) shouldBe false
  }

  "IngestV2WriterOrchestrator.mayRetryOnExistingPath" should "retry only when no data can reach the target twice" in {
    import IngestV2WriterOrchestrator.{mayRetryOnExistingPath, WriteProgress}
    def progress(submitted: Boolean, commit: Boolean = false) = {
      val p = new WriteProgress
      p.dataMayBeSubmitted = submitted
      p.commitStarted = commit
      p
    }
    val plain = new IllegalStateException("submit failed")
    val cancelled = new org.apache.spark.SparkException(
      "aborted",
      new java.util.concurrent.CancellationException("cancelled"))

    // Nothing submitted: any write mode may retry.
    mayRetryOnExistingPath(
      progress(submitted = false),
      ownsStagingTable = false,
      plain) shouldBe true
    mayRetryOnExistingPath(
      progress(submitted = false),
      ownsStagingTable = true,
      plain) shouldBe true
    // Submitted to the connector's own staging table: the retry uses another one.
    mayRetryOnExistingPath(
      progress(submitted = true),
      ownsStagingTable = true,
      plain) shouldBe true
    // Submitted to the target (queued) or to a staging table the user named: never retried.
    mayRetryOnExistingPath(
      progress(submitted = true),
      ownsStagingTable = false,
      plain) shouldBe false
    // The move started, or the write was cancelled: never retried.
    mayRetryOnExistingPath(
      progress(submitted = true, commit = true),
      ownsStagingTable = true,
      plain) shouldBe false
    mayRetryOnExistingPath(
      progress(submitted = false),
      ownsStagingTable = true,
      cancelled) shouldBe
      false
  }

  "IngestV2ParquetWriter.tooLarge" should "reject a file above the service limit before submitting" in {
    IngestV2ParquetWriter.tooLarge(Seq("a" -> 10L, "b" -> 100L), 100L) shouldBe None
    IngestV2ParquetWriter.tooLarge(Seq("a" -> 10L, "b" -> 101L), 100L).get should
      (include("'b'") and include("repartition"))
  }

  "IngestV2QueuedWriter" should "resubmit only when the service cannot have accepted the request" in {
    import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
    import IngestV2QueuedWriter.isSafeToResubmit
    def ingest(message: String, code: Integer = null) =
      new IngestException(message, null, code, null, null)
    isSafeToResubmit(ingest("Failed. Status: 429, Body: {}")) shouldBe true
    isSafeToResubmit(ingest("x", 429)) shouldBe true
    isSafeToResubmit(ingest("Failed. Status: 429, Body: x. OperationId N/A")) shouldBe true
    // A gateway can answer 503 after the service accepted the request.
    isSafeToResubmit(ingest("Failed. Status: 503, Body: {}")) shouldBe false
    isSafeToResubmit(ingest("x", 503)) shouldBe false
    isSafeToResubmit(ingest("Failed. Status: 503, Body: x. OperationId N/A")) shouldBe false
    // The service answered with an operation id, so it may have accepted the blobs.
    isSafeToResubmit(ingest("Failed. Status: 503, Body: x. OperationId 0f1e-77")) shouldBe false
    isSafeToResubmit(ingest("Failed. Status: 429, Body: x. OperationId 0f1e-77")) shouldBe false
    isSafeToResubmit(ingest("Failed. Status: 500, Body: {}")) shouldBe false
    isSafeToResubmit(ingest("Failed. Status: 504, Body: {}")) shouldBe false
    isSafeToResubmit(ingest("no status")) shouldBe false
    // The SDK reports 404 with a ConnectException cause; it must not be retried as a connect error.
    isSafeToResubmit(
      new IngestException(
        "not found",
        new java.net.ConnectException(),
        404,
        null,
        false)) shouldBe
      false
    isSafeToResubmit(new RuntimeException(new java.net.ConnectException("refused"))) shouldBe true
    isSafeToResubmit(new java.net.UnknownHostException("dm")) shouldBe true
    isSafeToResubmit(new java.net.SocketTimeoutException("read")) shouldBe false
    isSafeToResubmit(new java.util.concurrent.TimeoutException()) shouldBe false
  }

  it should "not resend a submit that got no answer" in {
    import IngestV2QueuedWriter.withSubmitRetries
    val noAnswer = new java.io.IOException("header parser received no bytes")
    def deadline(seconds: Long) = System.nanoTime() + Duration.ofSeconds(seconds).toNanos

    var calls = 0
    the[java.io.IOException] thrownBy withSubmitRetries(deadline(600), "t", _ => ()) { _ =>
      calls += 1
      throw noAnswer
    } shouldBe noAnswer
    calls shouldBe 1

    for (unknown <- Seq(
        new java.net.SocketTimeoutException("read"),
        new RuntimeException(new java.net.SocketException("Connection reset")),
        new io.ktor.client.plugins.HttpRequestTimeoutException("https://dm", 60000L, null))) {
      calls = 0
      an[Exception] should be thrownBy withSubmitRetries(deadline(600), "t", _ => ()) { _ =>
        calls += 1
        throw unknown
      }
      calls shouldBe 1
    }

    // Errors that cannot have been accepted are retried, but an unknown outcome still ends it.
    calls = 0
    the[java.io.IOException] thrownBy withSubmitRetries(deadline(600), "t", _ => ()) { _ =>
      calls += 1
      if (calls == 1) throw new java.net.ConnectException("refused")
      throw noAnswer
    } shouldBe noAnswer
    calls shouldBe 2
  }

  it should "not resend a submit that failed on the server certificate" in {
    import IngestV2QueuedWriter.isSafeToResubmit
    val untrusted = new javax.net.ssl.SSLHandshakeException("PKIX path building failed")
    untrusted.initCause(new java.security.cert.CertificateException("unable to find valid path"))
    val unverified = new java.io.IOException(new javax.net.ssl.SSLPeerUnverifiedException("peer"))
    for (e <- Seq(untrusted, unverified)) {
      isSafeToResubmit(e) shouldBe false
    }
  }

  it should "not resend once the task is cancelled or the deadline passed during the wait" in {
    import IngestV2QueuedWriter.withSubmitRetries
    def deadline(millis: Long) = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis)
    val cancelled = new java.util.concurrent.CancellationException("cancelled")
    cancelled.initCause(new java.net.ConnectException("refused"))

    var calls = 0
    a[java.util.concurrent.CancellationException] should be thrownBy
      withSubmitRetries(deadline(600000), "t", _ => ()) { _ =>
        calls += 1
        throw cancelled
      }
    calls shouldBe 1

    calls = 0
    a[java.net.ConnectException] should be thrownBy
      withSubmitRetries(deadline(60000), "t", _ => Thread.currentThread().interrupt()) { _ =>
        calls += 1
        throw new java.net.ConnectException("refused")
      }
    Thread.interrupted() shouldBe true
    calls shouldBe 1

    val end = deadline(3000)
    calls = 0
    a[java.net.ConnectException] should be thrownBy
      withSubmitRetries(end, "t", _ => while (System.nanoTime() < end) Thread.sleep(10)) { _ =>
        calls += 1
        throw new java.net.ConnectException("refused")
      }
    calls shouldBe 1
  }

  it should "not resend a real SDK submit when the connection drops without an answer" in {
    import com.azure.core.credential.{AccessToken, TokenCredential, TokenRequestContext}
    import com.microsoft.azure.kusto.ingest.v2.builders.QueuedIngestClientBuilder
    import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
    import com.microsoft.azure.kusto.ingest.v2.common.models.IngestRequestPropertiesBuilder
    import reactor.core.publisher.Mono

    // A minimal ingestion service: each queued submission gets the next scripted answer.
    def run(answers: String*): (Either[Throwable, String], Seq[String]) = {
      val server = new java.net.ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress)
      val posts = new java.util.concurrent.CopyOnWriteArrayList[String]()
      val script = new java.util.concurrent.ConcurrentLinkedQueue[String](answers.asJava)
      val serving = new Thread(() =>
        try {
          while (true) {
            val s = server.accept()
            try {
              val in = new java.io.DataInputStream(s.getInputStream)
              val sb = new java.lang.StringBuilder
              while (!sb.toString.endsWith("\r\n\r\n")) sb.append(in.readUnsignedByte().toChar)
              val head = sb.toString
              val length = """(?i)content-length:\s*(\d+)""".r
                .findFirstMatchIn(head)
                .map(_.group(1).toInt)
                .getOrElse(0)
              val body = new Array[Byte](length)
              in.readFully(body)
              val isPost = head.startsWith("POST")
              if (isPost) posts.add(new String(body, StandardCharsets.UTF_8))
              val json = "{\"ingestionOperationId\":\"op1\"}"
              def reply(status: String, b: String, declared: Int) =
                s.getOutputStream.write(
                  (s"HTTP/1.1 $status\r\nContent-Type: application/json\r\nConnection: close\r\n" +
                    s"Content-Length: $declared\r\n\r\n$b").getBytes(StandardCharsets.UTF_8))
              (if (isPost) Option(script.poll()).getOrElse("ok") else "config") match {
                case "drop" =>
                case "cut" => reply("200 OK", json.take(10), json.length)
                case "500" => reply("500 Internal Server Error", "{}", 2)
                case "config" => reply("200 OK", "{}", 2)
                case _ => reply("200 OK", json, json.length)
              }
            } finally s.close()
          }
        } catch { case _: java.io.IOException => })
      serving.setDaemon(true)
      serving.start()
      val credential = new TokenCredential {
        override def getToken(r: TokenRequestContext) =
          Mono.just(new AccessToken("t", OffsetDateTime.now().plusHours(1)))
      }
      val client = QueuedIngestClientBuilder
        .create(s"http://127.0.0.1:${server.getLocalPort}")
        .withAuthentication(credential)
        .build()
      try {
        val result =
          try {
            Right(
              IngestV2QueuedWriter
                .submit(
                  client,
                  "db",
                  "t",
                  List("https://a.blob.core.windows.net/c/b.csv.gz"),
                  IngestRequestPropertiesBuilder.create().build())
                .operationId)
          } catch { case e: Exception => Left(e) }
        (result, posts.asScala.toList)
      } finally {
        client.close()
        server.close()
      }
    }

    // The JDK client reports a connection closed without an answer as "header parser received
    // no bytes", as seen against Fabric. The service may have queued the blobs, so it is not
    // resent.
    val (dropped, droppedPosts) = run("drop", "ok")
    dropped.isLeft shouldBe true
    droppedPosts should have size 1

    // An answer that is cut off is also an unknown outcome.
    val (cut, cutPosts) = run("cut", "ok")
    cut.isLeft shouldBe true
    cutPosts should have size 1

    val (ok, okPosts) = run("ok")
    ok shouldBe Right("op1")
    okPosts should have size 1

    val (failed, failedPosts) = run("500")
    failed.left.toOption.get shouldBe an[IngestException]
    failedPosts should have size 1
  }

  it should "retry within one deadline and a bounded number of attempts" in {
    import IngestV2QueuedWriter.{withSubmitRetries, MaxSubmitAttempts}
    val retryable = new java.net.ConnectException("refused")
    def deadline(seconds: Long) = System.nanoTime() + Duration.ofSeconds(seconds).toNanos

    var calls = 0
    val sleeps = scala.collection.mutable.ArrayBuffer[Long]()
    withSubmitRetries(deadline(600), "t", sleeps += _) { _ =>
      calls += 1
      if (calls < 3) throw retryable else "ok"
    } shouldBe "ok"
    calls shouldBe 3
    sleeps should have size 2
    sleeps.head should (be >= 1000L and be <= 2000L)
    sleeps(1) should (be >= 2000L and be <= 4000L)

    calls = 0
    the[java.net.ConnectException] thrownBy withSubmitRetries(deadline(600), "t", _ => ()) { _ =>
      calls += 1
      throw retryable
    }
    calls shouldBe MaxSubmitAttempts

    // A 503 may come after the service accepted the blobs, so it is sent only once.
    calls = 0
    a[com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException] should be thrownBy
      withSubmitRetries(deadline(600), "t", _ => ()) { _ =>
        calls += 1
        throw new com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException(
          "Failed. Status: 503, Body: {}. OperationId N/A",
          null,
          503,
          null,
          null)
      }
    calls shouldBe 1

    calls = 0
    an[IllegalStateException] should be thrownBy withSubmitRetries(deadline(600), "t", _ => ()) {
      _ =>
        calls += 1
        throw new IllegalStateException("bad request")
    }
    calls shouldBe 1

    calls = 0
    a[java.net.ConnectException] should be thrownBy withSubmitRetries(deadline(1), "t", _ => ()) {
      _ =>
        calls += 1
        throw retryable
    }
    calls shouldBe 1
  }

  "IngestV2StatusTracker.waitForCompletion" should "poll until every blob succeeded" in {
    val ops = (1 to 70).map(i => IngestV2SubmittedOperation(s"op$i", "db", "t", "QUEUED", 2))
    val reads = new java.util.concurrent.atomic.AtomicInteger()
    var sleeps = 0
    IngestV2StatusTracker.waitForCompletion(
      ops,
      Duration.ofMinutes(5),
      "req",
      _ => {
        val round = reads.incrementAndGet() > ops.size
        completed(if (round) status(2, 0, 0, 0) else status(1, 0, 1, 0))
      },
      _ => sleeps += 1)
    reads.get shouldBe 140
    sleeps shouldBe 1
  }

  it should "fail at once when a blob failed, was canceled or went missing" in {
    def run(s: Status) = {
      var sleeps = 0
      val e = the[IllegalStateException] thrownBy IngestV2StatusTracker.waitForCompletion(
        Seq(IngestV2SubmittedOperation("op", "db", "t", "QUEUED", 3)),
        Duration.ofMinutes(5),
        "req",
        _ => completed(s),
        _ => sleeps += 1)
      sleeps shouldBe 0
      e.getMessage should include(".show ingestion failures")
    }
    run(status(2, 1, 0, 0))
    run(status(2, 0, 0, 1))

    // A failure in the first group is reported before the next group is read.
    val ops = (1 to IngestV2StatusTracker.MaxParallelStatusCalls + 1)
      .map(i => IngestV2SubmittedOperation(s"op$i", "db", "t", "QUEUED", 1))
    var reads = 0
    an[IllegalStateException] should be thrownBy IngestV2StatusTracker.waitForCompletion(
      ops,
      Duration.ofMinutes(5),
      "req",
      _ => { reads += 1; completed(status(0, 1, 0, 0)) },
      _ => ())
    reads shouldBe IngestV2StatusTracker.MaxParallelStatusCalls
    run(status(2, 0, 0, 0))
    run(status(1, 1, 1, 0))
  }

  it should "stop on permanent status errors and retry other errors" in {
    import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
    val op = Seq(IngestV2SubmittedOperation("op", "db", "t", "QUEUED", 1))
    val forbidden = new IngestException("forbidden", null, 403, null, null)
    the[IngestException] thrownBy IngestV2StatusTracker.waitForCompletion(
      op,
      Duration.ofMinutes(5),
      "req",
      _ => failed(forbidden),
      _ => ()) shouldBe forbidden

    var reads = 0
    IngestV2StatusTracker.waitForCompletion(
      op,
      Duration.ofMinutes(5),
      "req",
      _ => {
        reads += 1
        reads match {
          case 1 => failed(new IngestException("busy", null, 503, null, null))
          case 2 => failed(new IngestException("not found", null, 404, null, null))
          case 3 => completed(status(0, 0, 0, 0))
          case _ => completed(status(1, 0, 0, 0))
        }
      },
      _ => ())
    reads shouldBe 4
  }

  it should "limit how long real SDK errors without a status code are retried" in {
    import com.azure.core.credential.{AccessToken, TokenCredential, TokenRequestContext}
    import com.microsoft.azure.kusto.ingest.v2.builders.QueuedIngestClientBuilder
    import com.microsoft.azure.kusto.ingest.v2.client.IngestionOperation
    import reactor.core.publisher.Mono

    @volatile var answers = List.empty[(Int, String)]
    val server = com.sun.net.httpserver.HttpServer
      .create(new java.net.InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      "/",
      exchange => {
        val (code, body) = answers.head
        if (answers.tail.nonEmpty) answers = answers.tail
        val bytes = body.getBytes(StandardCharsets.UTF_8)
        if (bytes.nonEmpty) exchange.getResponseHeaders.add("Content-Type", "application/json")
        exchange.sendResponseHeaders(code, if (bytes.isEmpty) -1 else bytes.length)
        if (bytes.nonEmpty) exchange.getResponseBody.write(bytes)
        exchange.close()
      })
    server.start()
    try {
      val credential = new TokenCredential {
        override def getToken(r: TokenRequestContext) =
          Mono.just(new AccessToken("t", OffsetDateTime.now().plusHours(1)))
      }
      val client = QueuedIngestClientBuilder
        .create(s"http://127.0.0.1:${server.getAddress.getPort}")
        .withAuthentication(credential)
        .build()
      try {
        def waitFor(maxUnknown: Duration, script: (Int, String)*): Unit = {
          answers = script.toList
          IngestV2StatusTracker.waitForCompletion(
            Seq(IngestV2SubmittedOperation("op", "db", "t", "QUEUED", 1)),
            Duration.ofSeconds(20),
            "req",
            (o: IngestionOperation) => client.getOperationSummaryAsyncJava(o),
            _ => Thread.sleep(10),
            maxUnknown)
        }
        val succeeded = 200 -> """{"status":{"succeeded":1}}"""
        val json = """{"error":{"code":"c","@permanent":true}}"""
        // Not a StatusResponse, so the SDK reports no code and quotes this body.
        val misleading = "{\"status\":503,\"x\":\"\nResponse status `401 Unauthorized`\"}"

        Seq(400, 401, 403, 404).foreach { code =>
          withClue(s"empty $code: ") {
            val e = the[IllegalStateException] thrownBy waitFor(Duration.ZERO, code -> "")
            e.getMessage should include(s"Response status `$code")
          }
        }
        // On a 401 the SDK gets a new token and asks once more within the same call.
        Seq(400, 401, 403).foreach { code =>
          withClue(s"$code with a body: ") {
            val e =
              the[com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException] thrownBy
                waitFor(Duration.ofMinutes(5), code -> json, code -> json, succeeded)
            e.getFailureCode shouldBe code
          }
        }
        // An empty 401 on both of those attempts can still clear up on a later call.
        waitFor(Duration.ofMinutes(5), 401 -> "", 401 -> "", 401 -> "", succeeded)
        waitFor(Duration.ZERO, 429 -> "", 503 -> "", 503 -> json, 503 -> misleading, succeeded)
      } finally IngestV2SdkLifecycle.close(client)
    } finally server.stop(0)
  }

  it should "give up at the deadline with the last error" in {
    val op = Seq(IngestV2SubmittedOperation("op", "db", "t", "QUEUED", 1))
    a[java.util.concurrent.TimeoutException] should be thrownBy IngestV2StatusTracker
      .waitForCompletion(
        op,
        Duration.ofMillis(200),
        "req",
        _ => completed(status(0, 0, 1, 0)),
        ms => Thread.sleep(ms))
    val busy = new RuntimeException("busy")
    the[RuntimeException] thrownBy IngestV2StatusTracker.waitForCompletion(
      op,
      Duration.ofMillis(200),
      "req",
      _ => failed(busy),
      ms => Thread.sleep(ms)) shouldBe busy
  }

  "IngestV2ConfigurationProvider.withRetries" should "retry transient errors only" in {
    import scala.util.{Failure, Success}
    var calls = 0
    IngestV2ConfigurationProvider.withRetries(3, Duration.ZERO) {
      calls += 1
      if (calls < 3) Failure(new RuntimeException("503")) else Success("ok")
    } shouldBe Success("ok")
    calls = 0
    IngestV2ConfigurationProvider
      .withRetries(3, Duration.ZERO) {
        calls += 1
        Failure(new RuntimeException("503"))
      }
      .isFailure shouldBe true
    calls shouldBe 3
    calls = 0
    IngestV2ConfigurationProvider
      .withRetries(3, Duration.ZERO) {
        calls += 1
        Failure(new java.util.concurrent.TimeoutException())
      }
      .isFailure shouldBe true
    calls shouldBe 1
    calls = 0
    IngestV2ConfigurationProvider
      .withRetries(3, Duration.ZERO) {
        calls += 1
        scala.util.Try(IngestV2Authentication
          .createTokenCredential(KustoUserPromptAuthentication("tenant"), "https://dm"))
      }
      .failed
      .get shouldBe an[UnsupportedOperationException]
    calls shouldBe 1
  }

  "IngestV2ConfigurationCache" should "give the SDK the connector's cached configuration" in {
    val dm = "https://ingest-cache-test.kusto.windows.net"
    val response = new ConfigurationResponse(
      new ContainerSettings(List(new ContainerInfo(storage)).asJava, null, null, null),
      new IngestionSettings(5L, 1L, "Rest"))
    IngestV2ConfigurationProvider.seed(
      dm,
      auth,
      response,
      IngestionConfig.fromConfigurationResponse(response).get)
    try {
      val cache = new IngestV2ConfigurationCache(dm, auth)
      val data = cache
        .getConfiguration(null)
        .asInstanceOf[com.microsoft.azure.kusto.ingest.v2.common.CachedConfigurationData]
      data.getResponse shouldBe response
      IngestV2ConfigurationProvider.getConfiguration(dm, auth).get.maxBlobsPerBatch shouldBe 5
    } finally IngestV2ConfigurationProvider.clearCache()
  }

  "Ingest-v2 caches" should "isolate colliding tokens and different application secrets" in {
    val dm = "https://ingest-credential-test.kusto.windows.net"
    def response(maxBlobs: Long) = new ConfigurationResponse(
      new ContainerSettings(List(new ContainerInfo(storage)).asJava, null, null, null),
      new IngestionSettings(maxBlobs, 1L, "Rest"))
    def seed(authentication: KustoAuthentication, value: ConfigurationResponse): Unit =
      IngestV2ConfigurationProvider.seed(
        dm,
        authentication,
        value,
        IngestionConfig.fromConfigurationResponse(value).get)
    def cached(authentication: KustoAuthentication) =
      IngestV2ConfigurationProvider.getResponse(dm, authentication).get

    val aa = KustoAccessTokenAuthentication("Aa")
    val bb = KustoAccessTokenAuthentication("BB")
    val first = AadApplicationAuthentication("app", "secret-one", "tenant")
    val second = first.copy(password = "secret-two")
    aa.hashCode shouldBe bb.hashCode
    first shouldEqual second // Legacy authentication equality must remain unchanged.
    val responses = Seq(aa, bb, first, second).zipWithIndex.map { case (a, i) =>
      a -> response(i + 1L)
    }
    try {
      responses.foreach { case (a, r) => seed(a, r) }
      responses.foreach { case (a, r) => cached(a) should be theSameInstanceAs r }
      cached(aa.copy()) should be theSameInstanceAs responses.head._2
      cached(first.copy()) should be theSameInstanceAs responses(2)._2
    } finally IngestV2ConfigurationProvider.clearCache()
  }

  "IngestV2Redaction" should "remove SAS tokens from text" in {
    import IngestV2Redaction.{redact, Redacted}
    redact(s"PUT $storage failed") shouldBe
      "PUT https://acct.blob.core.windows.net/c1?<redacted> failed"
    redact("upload: sv=1&sig=abc&se=2") shouldBe "upload: sv=1&sig=<redacted>&se=2"
    redact("x?sv%3D1%26sig%3Dabc") shouldBe "x?sv%3D1%26sig%3D<redacted>"
    val amp = "\\" + "u0026" // a JSON-escaped '&', as in a quoted response body
    redact(s"https://a.b/c?sv=1${amp}sig=abc") shouldBe "https://a.b/c?<redacted>"
    val eq = "\\" + "u003d" // a JSON-escaped '='
    redact(s"https:\\/\\/a.b\\/c?sv=1${amp}SIG${eq}abc") should not include "abc"
    val plus = "\\" + "u002B"
    val escAmp = "\\" + "u0026"
    val escaped = redact(s"sig${eq}ab${plus}cd${escAmp}se=2030")
    escaped should not include "cd"
    escaped should endWith(s"${escAmp}se=2030")
    val slash = "\\/"
    val url = redact(
      s"""{"u":"https:$slash${slash}a.b${slash}c?sv=1${escAmp}sig=ab${slash}cd${escAmp}se=1"}""")
    url should not include "cd"
    url should not include "se=1"
    url should include(s"${slash}c?$Redacted")
    val longPath = "%2F" * 20000
    redact(s"https://a.b/$longPath?sig=${longPath}x") shouldBe s"https://a.b/$longPath?$Redacted"
    redact(s"sig=${longPath}x") shouldBe s"sig=$Redacted"
    redact("Status: 403, OperationId op-1, design=kept") shouldBe
      "Status: 403, OperationId op-1, design=kept"
    redact(null) shouldBe null
  }

  it should "keep clean exceptions and rebuild only the ones carrying a SAS" in {
    import IngestV2Redaction.{sanitize, sanitizingErrors}
    def printed(e: Throwable): String = {
      val out = new java.io.StringWriter()
      e.printStackTrace(new java.io.PrintWriter(out))
      out.toString
    }
    val clean = new IllegalStateException("Status: 500", new java.io.IOException("down"))
    sanitize(clean) should be theSameInstanceAs clean

    val root = new java.net.SocketTimeoutException("read timed out")
    val upload = new java.io.IOException(s"PUT $storage", root)
    val top = new IllegalStateException("Status: 403 OperationId op-1", upload)
    top.addSuppressed(new RuntimeException(s"also $storage"))
    val sanitized = sanitize(top)
    sanitized shouldBe an[IngestV2RedactedException]
    sanitized.toString shouldBe "java.lang.IllegalStateException: Status: 403 OperationId op-1"
    sanitized.getStackTrace shouldBe top.getStackTrace
    sanitized.getCause.toString shouldBe
      "java.io.IOException: PUT https://acct.blob.core.windows.net/c1?<redacted>"
    sanitized.getCause.getCause should be theSameInstanceAs root
    sanitized.getSuppressed should have size 1
    printed(sanitized) should not include "secret"
    printed(top) should include("secret")

    // Messages built from a cause's toString are redacted too.
    printed(sanitize(new RuntimeException(upload))) should not include "secret"
    val thrown = the[IngestV2RedactedException] thrownBy sanitizingErrors(throw upload)
    thrown.originalClass shouldBe "java.io.IOException"
    sanitizingErrors(42) shouldBe 42

    // A SAS below the inspected depth is dropped, not kept.
    val deep =
      (1 to 40).foldLeft[Throwable](upload)((cause, i) => new RuntimeException(s"$i", cause))
    printed(sanitize(deep)) should not include "secret"
  }

  "IngestV2QueuedWriter.inBatches" should "size every batch with the limit read just before it" in {
    val limits = Iterator(3, 1, 2, 5)
    IngestV2QueuedWriter.inBatches((1 to 8).toList, () => limits.next())(identity) shouldBe
      List(List(1, 2, 3), List(4), List(5, 6), List(7, 8))
    IngestV2QueuedWriter.inBatches(List.empty[Int], () => fail("not asked"))(identity) shouldBe
      empty
  }

  "V2BlobWriteResource" should "not print the SAS of its blob" in {
    V2BlobWriteResource(new java.io.ByteArrayOutputStream(), storage).toString should not include
      "secret"
  }

  "SasExpiry" should "read the expiry of a SAS URL" in {
    SasExpiry.of("https://a/c?sv=1&se=2026-01-02T03%3A04%3A05Z&sig=x") shouldBe
      Some(Instant.parse("2026-01-02T03:04:05Z"))
    SasExpiry.of("https://a/c?SE=2026-01-02T03:04:05%2B01:00") shouldBe
      Some(Instant.parse("2026-01-02T02:04:05Z"))
    SasExpiry.of("https://a/c?sig=x&se=2026-01-02") shouldBe
      Some(Instant.parse("2026-01-02T00:00:00Z"))
    SasExpiry.of("https://a/c?sig=x") shouldBe None
    SasExpiry.of("https://a/c?se=soon") shouldBe None
    SasExpiry.of("https://a/c") shouldBe None
  }

  "IngestV2QueuedWriter.containerForNewBlob" should "renew a SAS that expires soon, never switching to lake folders" in {
    val now = Instant.parse("2026-01-01T00:00:00Z")
    def container(name: String, expiresIn: Duration) =
      s"https://acct.blob.core.windows.net/$name?se=${now.plus(expiresIn)}&sig=s"
    val expiring = container("old", Duration.ofMinutes(5))
    val valid = container("new", Duration.ofHours(2))
    final class Source(now: Option[IngestionConfig], renewed: Option[IngestionConfig])
        extends IngestionConfigSource {
      var renewals = 0
      override def current(): Option[IngestionConfig] = now
      override def renew(observedAtNanos: Long): Option[IngestionConfig] = {
        renewals += 1
        renewed
      }
    }
    def pick(planned: String, source: Source, slot: Int = 0) =
      IngestV2QueuedWriter.containerForNewBlob(planned, slot, source, () => now)

    // A valid SAS from the current configuration is used without asking the service.
    val fresh = new Source(Some(config(blobs = Seq(expiring, valid))), None)
    pick(expiring, fresh, slot = 3) shouldBe valid
    fresh.renewals shouldBe 0
    // Expiring soon: renewed.
    val renewing =
      new Source(Some(config(blobs = Seq(expiring))), Some(config(blobs = Seq(valid))))
    pick(expiring, renewing) shouldBe valid
    renewing.renewals shouldBe 1
    // No configuration: the planned container; a SAS without a readable expiry is used as is.
    pick(storage, new Source(None, None)) shouldBe storage
    // Lake folders only: the planned container, not a lake folder.
    pick(
      valid,
      new Source(Some(config(blobs = Seq.empty, lakes = Seq(lake))), None)) shouldBe valid
    // Still expiring after renewing: fail without printing the URL.
    val error = the[IllegalStateException] thrownBy pick(
      expiring,
      new Source(Some(config(blobs = Seq(expiring))), Some(config(blobs = Seq(expiring)))))
    error.getMessage should not include "sig="

    // Batches never exceed the current service limit, nor the planned one.
    IngestV2QueuedWriter.currentBatchLimit(20, new Source(Some(config()), None)) shouldBe 20
    IngestV2QueuedWriter.currentBatchLimit(
      20,
      new Source(Some(config().copy(maxBlobsPerBatch = 5)), None)) shouldBe 5
    IngestV2QueuedWriter.currentBatchLimit(20, new Source(None, None)) shouldBe 20
  }

  "IngestV2ConfigurationProvider.expire" should "make one refresh for every task that saw the same configuration" in {
    val dm = "https://ingest-expire-test.kusto.windows.net"
    val response = new ConfigurationResponse(
      new ContainerSettings(List(new ContainerInfo(storage)).asJava, null, null, null),
      new IngestionSettings(5L, 1L, "Rest"))
    try {
      val seenBefore = System.nanoTime()
      IngestV2ConfigurationProvider.seed(
        dm,
        auth,
        response,
        IngestionConfig.fromConfigurationResponse(response).get)
      // A task that read an older configuration does not discard the newer one.
      IngestV2ConfigurationProvider.expire(dm, auth, seenBefore)
      IngestV2ConfigurationProvider.isCached(dm, auth) shouldBe true
      IngestV2ConfigurationProvider.expire(dm, auth, System.nanoTime())
      IngestV2ConfigurationProvider.isCached(dm, auth) shouldBe false
    } finally IngestV2ConfigurationProvider.clearCache()
  }

  "IngestV2Audience.authorityHost" should "use the login endpoint published by the endpoint" in {
    import com.microsoft.azure.kusto.data.auth.CloudInfo
    import reactor.core.publisher.Mono
    def endpoint(name: String, login: String): String = {
      val dm = s"https://ingest-authority-$name.kusto.windows.net"
      CloudInfo.manuallyAddToCache(
        dm,
        Mono.just(new CloudInfo(false, login, "app", "redirect", "https://kusto.x", "fpa")))
      dm
    }
    IngestV2Audience.authorityHost(endpoint("gov", "https://login.microsoftonline.us")) shouldBe
      "https://login.microsoftonline.us"
    IngestV2Audience.authorityHost(endpoint("blank", "")) shouldBe
      CloudInfo.DEFAULT_PUBLIC_LOGIN_URL
    // A public-cloud endpoint that publishes no login endpoint is still trusted.
    IngestV2Audience.resolve(endpoint("blank-resolve", " ")) shouldBe "https://kusto.x"
    Seq("http://login.example.com", "https://login.example.com?x=1", "https:///path").foreach {
      login =>
        an[IllegalArgumentException] should be thrownBy IngestV2Audience.authorityHost(
          endpoint(Integer.toHexString(login.hashCode), login))
    }
  }

  private def status(succeeded: Long, failed: Long, inProgress: Long, canceled: Long) =
    new Status(succeeded, failed, inProgress, canceled)
  private def completed(s: Status) = java.util.concurrent.CompletableFuture.completedFuture(s)
  private def failed(e: Throwable) = {
    val f = new java.util.concurrent.CompletableFuture[Status]()
    f.completeExceptionally(e)
    f
  }

  private class TestTokenProvider extends StorageTokenProvider {
    override def getToken: String = "token"
  }
}

private[v2] class IngestV2IdentityTestCallback extends Callable[String] with Serializable {
  override def call(): String = "test-token"
}

private[v2] object IngestV2DeferredStorageTestProvider {
  val created = new java.util.concurrent.atomic.AtomicInteger()
}

private[v2] class IngestV2DeferredStorageTestProvider(parameters: CaseInsensitiveMap[String])
    extends StorageTokenProvider {
  IngestV2DeferredStorageTestProvider.created.incrementAndGet()
  override def getToken: String = parameters("token")
}
