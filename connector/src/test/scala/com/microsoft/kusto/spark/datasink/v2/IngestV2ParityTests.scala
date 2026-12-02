// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark.datasink.v2

import com.fasterxml.jackson.databind.ObjectMapper
import com.microsoft.kusto.spark.authentication._
import com.microsoft.kusto.spark.common.KustoCoordinates
import com.microsoft.kusto.spark.datasink._
import com.microsoft.kusto.spark.utils.KustoCustomDebugWriteOptions
import org.apache.spark.{SparkConf, TaskContext}
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.SparkSession
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.UUID
import java.util.concurrent.{
  CancellationException,
  ConcurrentLinkedQueue,
  CountDownLatch,
  TimeUnit
}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Await, Future, TimeoutException}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

class IngestV2ParityTests extends AnyFlatSpec with Matchers {
  private val spark = SparkSession
    .builder()
    .config(
      new SparkConf()
        .setMaster("local[2]")
        .setAppName("IngestV2ParityTests")
        .set("spark.testing", "true")
        .set("spark.ui.enabled", "false"))
    .getOrCreate()
  private val sc = spark.sparkContext
  private val mapper = new ObjectMapper()
  private val noop: () => Unit = () => ()
  private def options: WriteOptions =
    WriteOptions(kustoCustomDebugWriteOptions = KustoCustomDebugWriteOptions())

  "Executor request context" should "preserve parameters, options and tracing headers across Spark serialization" in {
    val original = new com.microsoft.azure.kusto.data.ClientRequestProperties()
    original.setClientRequestId("caller-request")
    original.setApplication("caller-application")
    original.setUser("caller-user")
    original.setOption("deferpartialqueryfailures", java.lang.Boolean.TRUE)
    original.setParameter("test_parameter", "parameter-value")
    val snapshot = IngestV2RequestContext.capture(original).get
    val restored = sc
      .parallelize(Seq(snapshot), 1)
      .map { context =>
        val properties = context.restore()
        (
          properties.getClientRequestId,
          properties.getApplication,
          properties.getUser,
          properties.getOption("deferpartialqueryfailures"),
          properties.getParameter("test_parameter"))
      }
      .collect()
      .head
    restored shouldBe ((
      "caller-request",
      "caller-application",
      "caller-user",
      java.lang.Boolean.TRUE,
      "parameter-value"))
  }

  for {
    mapping <- Seq("default", "named", "generated")
    flush <- Seq(false, true)
    metadata <- Seq(false, true)
  } {
    "CSV request parity" should s"preserve $mapping mappings (flush=$flush, metadata=$metadata)" in {
      val props = new SparkIngestionProperties(flushImmediately = flush)
      if (mapping == "named") props.csvMappingNameReference = "mapping"
      if (mapping == "generated")
        props.csvMapping =
          """[{"columnName":"b","columnType":"string","properties":{"Ordinal":"0"}},{"columnName":"a","columnType":"string","properties":{"Ordinal":"1"}}]"""
      if (metadata) {
        props.dropByTags = List("drop").asJava
        props.ingestByTags = List("ingest").asJava
        props.additionalTags = List("extra").asJava
        props.ingestIfNotExists = List("once").asJava
        props.creationTime = Instant.parse("2026-01-02T03:04:05Z")
      }
      val legacy = props.toIngestionProperties("db", "table")
      val v2 = IngestV2QueuedWriter.buildIngestRequestProperties(
        options.copy(maybeSparkIngestionProperties = Some(props)))
      Option(v2.getSkipBatching).contains(
        java.lang.Boolean.TRUE) shouldBe legacy.getFlushImmediately
      def strings(value: java.util.List[String]): List[String] =
        Option(value).map(_.asScala.toList).getOrElse(Nil)
      strings(v2.getTags).toSet shouldBe (strings(legacy.getAdditionalTags) ++
        strings(legacy.getIngestByTags).map("ingest-by:" + _) ++
        strings(legacy.getDropByTags).map("drop-by:" + _)).toSet
      strings(v2.getIngestIfNotExists) shouldBe strings(legacy.getIngestIfNotExists)
      Option(v2.getCreationTime).map(_.toInstant.toString) shouldBe
        Option(legacy.getAdditionalProperties.get("creationTime"))
      if (mapping == "named")
        v2.getIngestionMappingReference shouldBe legacy.getIngestionMapping.getIngestionMappingReference
      if (mapping == "generated")
        mapper.readTree(v2.getIngestionMapping) shouldBe
          mapper.readTree(legacy.getAdditionalProperties.get("ingestionMapping"))
    }
  }

  "CSV full blobs" should "match legacy forced flush while preserving final-remainder user settings" in {
    for (full <- Seq(false, true); disable <- Seq(false, true); userFlush <- Seq(false, true)) {
      val props = new SparkIngestionProperties(flushImmediately = userFlush)
      val legacy = props.toIngestionProperties("db", "table")
      if (full && !disable) legacy.setFlushImmediately(true)
      val v2 = IngestV2QueuedWriter.buildIngestRequestProperties(
        options.copy(
          maybeSparkIngestionProperties = Some(props),
          kustoCustomDebugWriteOptions =
            KustoCustomDebugWriteOptions(disableFlushImmediately = disable)),
        fullBlob = full)
      Option(v2.getSkipBatching).contains(
        java.lang.Boolean.TRUE) shouldBe legacy.getFlushImmediately
    }
  }

  "Compatibility routing" should "retain native mappings, legacy authentication and dedup behavior without SDK requests" in {
    val coordinates =
      KustoCoordinates("https://engine.kusto.windows.net", "engine", "db", Some("table"))
    val token = KustoAccessTokenAuthentication("fake")
    def reason(
        auth: KustoAuthentication,
        opts: WriteOptions,
        coords: KustoCoordinates = coordinates) =
      IngestV2WriterOrchestrator.compatibilityReason(coords, auth, opts)
    val native = """[{"Column":"a","Properties":{"Ordinal":"0"}}]"""
    val props = new SparkIngestionProperties(csvMapping = native)
    props
      .toIngestionProperties("db", "table")
      .getAdditionalProperties
      .get("ingestionMapping") shouldBe native
    reason(token, options.copy(maybeSparkIngestionProperties = Some(props))) shouldBe defined
    reason(KustoUserPromptAuthentication("tenant"), options) shouldBe defined
    reason(
      token,
      options.copy(kustoCustomDebugWriteOptions =
        KustoCustomDebugWriteOptions(ensureNoDuplicatedBlobs = true))) shouldBe defined
    reason(
      token,
      options.copy(writeMode = WriteMode.KustoStreaming),
      coordinates.copy(ingestionUrl =
        Some("https://different-dm.kusto.windows.net"))) shouldBe defined
    reason(token, options.copy(writeMode = WriteMode.KustoStreaming)) shouldBe None
    reason(token, options) shouldBe None // Default executor polling must not disable ingest-v2.
  }

  "Empty transactional writes" should "skip polling and movement but clean both owned and user staging" in {
    Seq(None, Some("user-staging")).foreach { staging =>
      val steps = new AtomicInteger()
      val cleanup = new AtomicInteger()
      val unexpected = () => { steps.incrementAndGet(); () }
      IngestV2FinalizeHelper.complete(
        sc,
        hasOperations = false,
        options.copy(userTempTableName = staging))(
        unexpected,
        unexpected,
        unexpected,
        unexpected,
        () => { cleanup.incrementAndGet(); () })
      steps.get() shouldBe 0
      cleanup.get() shouldBe 1
    }
  }

  "Finalization placement" should "run polling and moving on the selected side without serializing driver clients" in {
    Seq(true, false).foreach { onDriver =>
      val events = sc.collectionAccumulator[String]
      val nonSerializableClient = new Object()
      val pollDriver = () => { nonSerializableClient.hashCode(); events.add("poll-driver") }
      val moveDriver = () => { nonSerializableClient.hashCode(); events.add("move-driver") }
      val pollExecutor = () => events.add(s"poll-executor-${TaskContext.get() != null}")
      val moveExecutor = () => events.add(s"move-executor-${TaskContext.get() != null}")
      IngestV2FinalizeHelper.complete(
        sc,
        hasOperations = true,
        options.copy(pollingOnDriver = onDriver, timeout = 10.seconds))(
        pollDriver,
        pollExecutor,
        moveDriver,
        moveExecutor,
        noop)
      events.value.asScala.toList shouldBe (if (onDriver) List("poll-driver", "move-driver")
                                            else List("poll-executor-true", "move-executor-true"))
    }
  }

  it should "bound the whole synchronous finalization without premature cleanup during a pending move" in {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val cleaned = new CountDownLatch(1)
    val move = () => { entered.countDown(); release.await(10, TimeUnit.SECONDS); () }
    try {
      val error = intercept[TimeoutException] {
        IngestV2FinalizeHelper.complete(
          sc,
          hasOperations = true,
          options.copy(pollingOnDriver = true, timeout = 150.millis))(
          noop,
          noop,
          move,
          noop,
          () => cleaned.countDown())
      }
      entered.await(5, TimeUnit.SECONDS) shouldBe true
      error.getMessage should include("commit outcome is uncertain")
      cleaned.getCount shouldBe 1L
    } finally {
      release.countDown()
      cleaned.await(10, TimeUnit.SECONDS) shouldBe true
    }
  }

  it should "leave asynchronous finalization running beyond the synchronous wait limit" in {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val opts = options.copy(isAsync = true, pollingOnDriver = true, timeout = 30.millis)
    val move = () => { entered.countDown(); release.await(10, TimeUnit.SECONDS); () }
    val work = IngestV2Async.submit("async-finalization-test") {
      IngestV2FinalizeHelper.complete(sc, hasOperations = true, opts)(
        noop,
        noop,
        move,
        noop,
        noop)
    }
    try {
      entered.await(5, TimeUnit.SECONDS) shouldBe true
      Thread.sleep(100)
      work.isCompleted shouldBe false
    } finally {
      release.countDown()
      Await.result(work, 10.seconds)
    }
  }

  it should "warn of an uncertain commit when polling outlives the caller and later dispatches a move" in {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val cleaned = new CountDownLatch(1)
    val moved = new AtomicInteger()
    val poll = () => { entered.countDown(); release.await(10, TimeUnit.SECONDS); () }
    val move = () => { moved.incrementAndGet(); () }
    try {
      val error = intercept[TimeoutException] {
        IngestV2FinalizeHelper.complete(
          sc,
          hasOperations = true,
          options.copy(pollingOnDriver = true, timeout = 150.millis))(
          poll,
          noop,
          move,
          noop,
          () => cleaned.countDown())
      }
      entered.await(5, TimeUnit.SECONDS) shouldBe true
      error.getMessage should include("commit outcome is uncertain")
      error.getMessage should include("Do not retry without checking destination")
      moved.get() shouldBe 0
      cleaned.getCount shouldBe 1L
    } finally {
      release.countDown()
      cleaned.await(10, TimeUnit.SECONDS) shouldBe true
    }
    moved.get() shouldBe 1
  }

  it should "retain a primary polling cancellation when staging cleanup also fails" in {
    val cancellation = new CancellationException("polling canceled")
    val cleanupFailure = new IllegalStateException("cleanup failed")
    val reported = intercept[CancellationException] {
      IngestV2FinalizeHelper.complete(
        sc,
        hasOperations = true,
        options.copy(pollingOnDriver = true, timeout = 5.seconds))(
        () => throw cancellation,
        noop,
        noop,
        noop,
        () => throw cleanupFailure)
    }
    reported should be theSameInstanceAs cancellation
    reported.getSuppressed.toList should contain(cleanupFailure)
  }

  it should "report cleanup failures normally when finalization itself succeeds" in {
    val cleanupFailure = new IllegalStateException("cleanup failed")
    val reported = intercept[IllegalStateException] {
      IngestV2FinalizeHelper.complete(
        sc,
        hasOperations = false,
        options.copy(pollingOnDriver = true, timeout = 5.seconds))(
        noop,
        noop,
        noop,
        noop,
        () => throw cleanupFailure)
    }
    reported should be theSameInstanceAs cleanupFailure
  }

  "Async Spark context" should "inherit caller properties for worker, polling and moving jobs after global-pool warmup" in {
    Await.result(Future.sequence((1 to 16).map(_ => Future(()))), 10.seconds)
    val group = UUID.randomUUID().toString
    val keys = List("spark.jobGroup.id", "spark.scheduler.pool", "kusto.test.local")
    val savedKeys = keys ++ List("spark.job.description", "spark.job.interruptOnCancel")
    val previous = savedKeys.map(key => key -> sc.getLocalProperty(key))
    val observed = new ConcurrentLinkedQueue[List[String]]()
    val jobs = new CountDownLatch(3)
    val listener = new SparkListener {
      override def onJobStart(event: SparkListenerJobStart): Unit =
        if (event.properties.getProperty("spark.jobGroup.id") == group) {
          observed.add(keys.map(event.properties.getProperty))
          jobs.countDown()
        }

    }

    val results = sc.collectionAccumulator[String]
    val poll =
      () => results.add("poll:" + keys.map(TaskContext.get().getLocalProperty).mkString("|"))
    val move =
      () => results.add("move:" + keys.map(TaskContext.get().getLocalProperty).mkString("|"))
    val opts = options.copy(isAsync = true, pollingOnDriver = false, timeout = 10.seconds)
    sc.addSparkListener(listener)
    try {
      sc.setJobGroup(group, "caller-description")
      sc.setLocalProperty("spark.scheduler.pool", "parity-pool")
      sc.setLocalProperty("kusto.test.local", "caller-custom")
      val work = IngestV2Async.submit("context-test") {
        sc.parallelize(Seq(1), 1).foreach { _ =>
          results.add("worker:" + keys.map(TaskContext.get().getLocalProperty).mkString("|"))
        }
        IngestV2FinalizeHelper.complete(sc, hasOperations = true, opts)(
          noop,
          poll,
          noop,
          move,
          noop)
        sc.setLocalProperty("kusto.test.local", "child-only")
        Thread.currentThread().isDaemon
      }
      Await.result(work, 15.seconds) shouldBe true
      jobs.await(10, TimeUnit.SECONDS) shouldBe true
      val expected = List(group, "parity-pool", "caller-custom")
      observed.asScala.toList shouldBe List.fill(3)(expected)
      results.value.asScala.toSet shouldBe Set("worker", "poll", "move").map(
        _ + ":" + expected.mkString("|"))
      keys.map(sc.getLocalProperty) shouldBe expected
      sc.getLocalProperty("spark.job.description") shouldBe "caller-description"
    } finally {
      previous.foreach { case (key, value) => sc.setLocalProperty(key, value) }
      sc.removeSparkListener(listener)
    }
  }

  "Finalization cancellation" should "be terminal for canceled and interrupted polling without a move or retry" in {
    Seq(new CancellationException("canceled"), new InterruptedException("interrupted")).foreach {
      failure =>
        val moves = new AtomicInteger()
        val cleanups = new AtomicInteger()
        val thrown = intercept[Exception] {
          IngestV2FinalizeHelper.complete(
            sc,
            hasOperations = true,
            options.copy(pollingOnDriver = true, timeout = 5.seconds))(
            () => throw failure,
            noop,
            () => { moves.incrementAndGet(); () },
            noop,
            () => { cleanups.incrementAndGet(); () })
        }
        Iterator
          .iterate[Throwable](thrown)(_.getCause)
          .takeWhile(_ != null)
          .toList should contain(failure)
        moves.get() shouldBe 0
        cleanups.get() shouldBe 1
    }
  }

  it should "not dispatch another job after a real Spark polling cancellation" in {
    val group = UUID.randomUUID().toString
    val keys = List("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel")
    val previous = keys.map(key => key -> sc.getLocalProperty(key))
    val cleanups = new AtomicInteger()
    val moves = sc.longAccumulator
    val poll = () => IngestV2CancellationProbe.hold()
    val move = () => moves.add(1)
    IngestV2CancellationProbe.reset()
    try {
      sc.setJobGroup(group, "cancel polling", interruptOnCancel = true)
      val work = IngestV2Async.submit("cancel-poll") {
        IngestV2FinalizeHelper.complete(
          sc,
          hasOperations = true,
          options.copy(isAsync = true, pollingOnDriver = false))(
          noop,
          poll,
          noop,
          move,
          () => { cleanups.incrementAndGet(); () })
      }
      IngestV2CancellationProbe.entered.await(10, TimeUnit.SECONDS) shouldBe true
      sc.cancelJobGroup(group)
      val error = intercept[org.apache.spark.SparkException] { Await.result(work, 10.seconds) }
      error.getMessage should include("SPARK_JOB_CANCELLED")
      moves.value shouldBe 0L
      cleanups.get() shouldBe 1
    } finally {
      IngestV2CancellationProbe.release.countDown()
      IngestV2CancellationProbe.completed.await(10, TimeUnit.SECONDS) shouldBe true
      previous.foreach { case (key, value) => sc.setLocalProperty(key, value) }
    }
  }

  it should "preserve staging when a canceled Spark move returns before the held worker stops" in {
    val group = UUID.randomUUID().toString
    val keys = List("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel")
    val previous = keys.map(key => key -> sc.getLocalProperty(key))
    val cleanups = new AtomicInteger()
    val move = () => IngestV2CancellationProbe.hold()
    IngestV2CancellationProbe.reset()
    try {
      sc.setJobGroup(group, "cancel move", interruptOnCancel = true)
      val work = IngestV2Async.submit("cancel-move") {
        IngestV2FinalizeHelper.complete(
          sc,
          hasOperations = true,
          options.copy(isAsync = true, pollingOnDriver = false))(
          noop,
          () => (),
          noop,
          move,
          () => { cleanups.incrementAndGet(); () })
      }
      IngestV2CancellationProbe.entered.await(10, TimeUnit.SECONDS) shouldBe true
      sc.cancelJobGroup(group)
      val error = intercept[IngestV2UncertainCommitException] { Await.result(work, 10.seconds) }
      error.getMessage should include("commit outcome is uncertain")
      error.getCause.getMessage should include("SPARK_JOB_CANCELLED")
      IngestV2CancellationProbe.completed.getCount shouldBe 1L
      cleanups.get() shouldBe 0
    } finally {
      IngestV2CancellationProbe.release.countDown()
      IngestV2CancellationProbe.completed.await(10, TimeUnit.SECONDS) shouldBe true
      previous.foreach { case (key, value) => sc.setLocalProperty(key, value) }
    }
    cleanups.get() shouldBe 0
  }
}

private[v2] object IngestV2CancellationProbe {
  @volatile var entered = new CountDownLatch(1)
  @volatile var release = new CountDownLatch(1)
  @volatile var completed = new CountDownLatch(1)
  def reset(): Unit = {
    entered = new CountDownLatch(1)
    release = new CountDownLatch(1)
    completed = new CountDownLatch(1)
  }
  def hold(): Unit = {
    entered.countDown()
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20)
    var done = false
    try {
      while (!done && System.nanoTime() < deadline) {
        try done = release.await(20, TimeUnit.MILLISECONDS)
        // Simulate a remote command that continues even after its Spark task is interrupted.
        catch { case _: InterruptedException => () }
      }
    } finally completed.countDown()
  }
}
