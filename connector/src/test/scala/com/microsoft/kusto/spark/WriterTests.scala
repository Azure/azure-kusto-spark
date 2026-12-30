// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package com.microsoft.kusto.spark

import com.fasterxml.jackson.databind.ObjectMapper
import com.microsoft.kusto.spark.datasink._
import com.microsoft.kusto.spark.utils.{KustoConstants, KustoDataSourceUtils => KDSU}
import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.{BufferedWriter, ByteArrayOutputStream, OutputStreamWriter}
import java.nio.charset.StandardCharsets
import java.sql.{Date, Timestamp}
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util.TimeZone
import java.util.zip.GZIPOutputStream

private object IngestV2CancellationProbe {
  final class State {
    val started = new java.util.concurrent.CountDownLatch(1)
    val release = new java.util.concurrent.CountDownLatch(1)
    val finished = new java.util.concurrent.CountDownLatch(1)
  }
  val states = new java.util.concurrent.ConcurrentHashMap[String, State]()
}

class WriterTests extends AnyFlatSpec with Matchers {

  val objectMapper = new ObjectMapper

  val lineSep: String = System.lineSeparator()
  val sparkConf: SparkConf = new SparkConf()
    .set("spark.testing", "true")
    .set("spark.ui.enabled", "false")
    .setAppName("SimpleKustoDataSink")
    .setMaster("local[*]")
  val sparkSession: SparkSession = SparkSession.builder().config(sparkConf).getOrCreate()

  "Ingest-v2 finalization" should "honor driver and executor placement without shipping the driver client" in {
    val context = sparkSession.sparkContext
    val driverOnly = new Object()
    val workers = context.longAccumulator
    var driverCalls = 0
    val driver = () => {
      require(org.apache.spark.TaskContext.get() == null)
      driverOnly.toString
      driverCalls += 1
    }
    val executor = () => {
      require(org.apache.spark.TaskContext.get() != null)
      workers.add(1)
    }
    val previous = context.getLocalProperty("spark.job.description")
    try {
      context.setJobDescription("caller description")
      datasink.v2.IngestV2WriterOrchestrator.runFinalizationStep(
        context,
        pollingOnDriver = true,
        "Polling on ingestion results")(driver, executor)
      driverCalls shouldBe 1
      workers.value shouldBe 0L
      datasink.v2.IngestV2WriterOrchestrator.runFinalizationStep(
        context,
        pollingOnDriver = false,
        "Moving extents to target table")(driver, executor)
      driverCalls shouldBe 1
      workers.value shouldBe 1L
      context.getLocalProperty("spark.job.description") shouldBe "caller description"
    } finally context.setJobDescription(previous)
  }

  it should "preserve caller Spark properties for background writes and finalization jobs" in {
    import scala.concurrent.{Await, Future}
    import scala.concurrent.duration._
    import scala.concurrent.ExecutionContext.Implicits.global
    Await.result(Future(Thread.currentThread().getName), 5.seconds)
    val context = sparkSession.sparkContext
    val group = s"v2-parity-${java.util.UUID.randomUUID()}"
    val customKey = "kusto.parity.caller"
    val keys =
      Seq("spark.jobGroup.id", "spark.scheduler.pool", "spark.job.description", customKey)
    val saved = keys.map(key => key -> context.getLocalProperty(key))
    val observed = new java.util.concurrent.ConcurrentLinkedQueue[Seq[String]]()
    val jobs = new java.util.concurrent.CountDownLatch(3)
    val listener = new org.apache.spark.scheduler.SparkListener {
      override def onJobStart(event: org.apache.spark.scheduler.SparkListenerJobStart): Unit = {
        if (group == event.properties.getProperty("spark.jobGroup.id")) {
          observed.add(keys.map(event.properties.getProperty))
          jobs.countDown()
        }
      }
    }
    context.addSparkListener(listener)
    try {
      context.setLocalProperty("spark.jobGroup.id", group)
      context.setLocalProperty("spark.scheduler.pool", "parity-pool")
      context.setJobDescription("caller description")
      context.setLocalProperty(customKey, "caller value")
      val loader = Thread.currentThread().getContextClassLoader
      Await.result(
        datasink.v2.IngestV2Async.submit("write") {
          require(Thread.currentThread().getContextClassLoader eq loader)
          context.parallelize(Seq(1), 1).count()
          context.setLocalProperty(customKey, "child value")
        },
        10.seconds)
      Await.result(
        datasink.v2.IngestV2Async.submit("finalize") {
          for (description <- Seq(
              "Polling on ingestion results",
              "Moving extents to target table")) {
            datasink.v2.IngestV2WriterOrchestrator
              .runFinalizationStep(context, pollingOnDriver = false, description)(
                () => throw new IllegalStateException("driver action must not run"),
                () => ())
          }
        },
        10.seconds)
      jobs.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      import scala.jdk.CollectionConverters._
      observed.asScala.map(_.take(2)).toList shouldBe
        List.fill(3)(Seq(group, "parity-pool"))
      observed.asScala.map(_.last).toList shouldBe List.fill(3)("caller value")
      keys.map(context.getLocalProperty) shouldBe
        Seq(group, "parity-pool", "caller description", "caller value")
    } finally {
      context.removeSparkListener(listener)
      saved.foreach { case (key, value) => context.setLocalProperty(key, value) }
    }
  }

  it should "not retry canceled polling or drop staging while a canceled move is still running" in {
    import scala.concurrent.Await
    import scala.concurrent.duration._
    import datasink.v2.IngestV2WriterOrchestrator._
    val context = sparkSession.sparkContext
    val keys = Seq("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel")
    val saved = keys.map(key => key -> context.getLocalProperty(key))
    try {
      for (commit <- Seq(false, true)) {
        val group = s"v2-cancel-${java.util.UUID.randomUUID()}"
        val state = new IngestV2CancellationProbe.State
        val cleanupCalls = new java.util.concurrent.atomic.AtomicInteger()
        IngestV2CancellationProbe.states.put(group, state)
        context.setJobGroup(group, "cancel finalization", interruptOnCancel = false)
        val worker = () => {
          val pending = IngestV2CancellationProbe.states.get(group)
          pending.started.countDown()
          try {
            require(pending.release.await(30, java.util.concurrent.TimeUnit.SECONDS))
          } finally pending.finished.countDown()
        }
        val result = datasink.v2.IngestV2Async.submit("cancellation-test") {
          withFinalizationCleanup {
            runFinalizationStep(
              context,
              pollingOnDriver = false,
              "cancel finalization",
              uncertainCommit = commit)(
              () => throw new IllegalStateException("driver action must not run"),
              worker)
          } { _ => cleanupCalls.incrementAndGet(); () }
        }
        try {
          state.started.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
          context.cancelJobGroup(group)
          val error = intercept[Exception](Await.result(result, 10.seconds))
          permitsFallback(error) shouldBe false
          permitsFallback(new RuntimeException("wrapped cancellation", error)) shouldBe false
          state.finished.getCount shouldBe 1L
          cleanupCalls.get() shouldBe (if (commit) 0 else 1)
          if (commit) error.getMessage should include("Do not retry")
        } finally {
          state.release.countDown()
          state.finished.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
          Await.ready(result, 10.seconds)
          IngestV2CancellationProbe.states.remove(group)
        }
      }
    } finally saved.foreach { case (key, value) => context.setLocalProperty(key, value) }
  }

  it should "preserve staging when a driver-side move outcome is unknown" in {
    import datasink.v2.IngestV2WriterOrchestrator._
    val context = sparkSession.sparkContext
    for (commit <- Seq(false, true)) {
      val cleanupCalls = new java.util.concurrent.atomic.AtomicInteger()
      val error = intercept[Exception] {
        withFinalizationCleanup {
          runFinalizationStep(
            context,
            pollingOnDriver = true,
            "driver move",
            uncertainCommit = commit)(
            () => throw new java.util.concurrent.TimeoutException("move status unknown"),
            () => throw new IllegalStateException("executor action must not run"))
        } { _ => cleanupCalls.incrementAndGet(); () }
      }
      cleanupCalls.get() shouldBe (if (commit) 0 else 1)
      permitsFallback(error) shouldBe !commit
      if (commit) error.getMessage should include("Do not retry")
      else error.getMessage shouldBe "move status unknown"
    }
  }

  it should "drop staging when protecting it from merge fails, and keep it when the move fails" in {
    import datasink.v2.IngestV2WriterOrchestrator._
    val context = sparkSession.sparkContext
    def fail(message: String): () => Unit = () => throw new IllegalStateException(message)
    for (onDriver <- Seq(true, false)) {
      val cleanupCalls = new java.util.concurrent.atomic.AtomicInteger()
      var moveStarted = false
      val protectError = intercept[Exception] {
        withFinalizationCleanup {
          protectAndMoveExtents(context, onDriver)(
            fail("alter failed"),
            fail("alter failed"),
            fail("move must not run"),
            fail("move must not run"),
            () => moveStarted = true)
        } { _ => cleanupCalls.incrementAndGet(); () }
      }
      protectError shouldNot be(an[UncertainCommitException])
      protectError.getMessage should include("alter failed")
      cleanupCalls.get() shouldBe 1
      moveStarted shouldBe false

      val moveError = intercept[UncertainCommitException] {
        withFinalizationCleanup {
          protectAndMoveExtents(context, onDriver)(
            () => (),
            () => (),
            fail("move failed"),
            fail("move failed"),
            () => moveStarted = true)
        } { _ => cleanupCalls.incrementAndGet(); () }
      }
      moveError.getMessage should include("Do not retry")
      cleanupCalls.get() shouldBe 1
      moveStarted shouldBe true
    }
  }

  def getDF(isNestedSchema: Boolean): DataFrame = {
    val customSchema =
      if (isNestedSchema)
        StructType(
          Array(
            StructField(KustoConstants.Schema.NAME, StringType, nullable = true),
            StructField("Number", IntegerType, nullable = true)))
      else null
    if (isNestedSchema)
      sparkSession.read
        .format("csv")
        .option("header", "false")
        .schema(customSchema)
        .load("src/test/resources/ShortTestData/ShortTestData.csv")
    else
      sparkSession.read
        .format("json")
        .option("header", "true")
        .load("src/test/resources/TestData/json/TestDynamicFields.json")
  }

  "convertRowToCsv" should "convert the row as expected" in {
    val df: DataFrame = getDF(isNestedSchema = true)
    val dfRow: InternalRow = df.queryExecution.toRdd.collect().head

    val byteArrayOutputStream = new ByteArrayOutputStream()
    val streamWriter = new OutputStreamWriter(byteArrayOutputStream)
    val writer = new BufferedWriter(streamWriter)
    val csvWriter = CountingWriter(writer)
    RowCSVWriterUtils.writeRowAsCSV(
      dfRow,
      df.schema,
      TimeZone.getTimeZone("UTC").toZoneId,
      csvWriter)
    writer.flush()
    writer.close()
    byteArrayOutputStream.toString() shouldEqual "\"John,\"\" Doe\",1" + lineSep
  }

  "convertRowToCsv" should "convert the row as expected, including nested types." in {
    val df: DataFrame = getDF(isNestedSchema = false)
    val dfRow: InternalRow = df.queryExecution.toRdd.collect().head
    val expected =
      """"[true,false,null]","[1,2,3,null]",,"value","[""a"",""b"",""c"",null]","[[""a"",""b"",""c""],null]","{""bool"":true,""dict_ar"":[{""int"":1,""string"":""a""},{""int"":2,""string"":""b""}],""int"":1,""int_ar"":[1,2,3],""string"":""abc"",""string_ar"":[""a"",""b"",""c""]}""""
        .concat(lineSep)

    val byteArrayOutputStream = new ByteArrayOutputStream()
    val streamWriter = new OutputStreamWriter(byteArrayOutputStream)
    val writer = new BufferedWriter(streamWriter)
    val csvWriter = CountingWriter(writer)
    RowCSVWriterUtils.writeRowAsCSV(
      dfRow,
      df.schema,
      TimeZone.getTimeZone("UTC").toZoneId,
      csvWriter)
    writer.flush()
    val got = byteArrayOutputStream.toString()

    got shouldEqual expected
  }

  "convertRowToCsv" should "calculate row size as expected" in {
    val df: DataFrame = getDF(isNestedSchema = true)
    val dfRow: InternalRow = df.queryExecution.toRdd.collect().head
    val expectedSize = ("\"John,\"\" Doe\",1" + lineSep).getBytes(StandardCharsets.UTF_8).length
    val byteArrayOutputStream = new ByteArrayOutputStream()
    val streamWriter = new OutputStreamWriter(byteArrayOutputStream)
    val writer = new BufferedWriter(streamWriter)
    val csvWriter = CountingWriter(writer)

    RowCSVWriterUtils.writeRowAsCSV(
      dfRow,
      df.schema,
      TimeZone.getTimeZone("UTC").toZoneId,
      csvWriter)
    writer.flush()
    writer.close()
    csvWriter.getCounter shouldEqual expectedSize
  }

  "finalizeFileWrite" should "should flush and close buffers" in {
    val byteArrayOutputStream = new ByteArrayOutputStream()
    val gzip = new GZIPOutputStream(byteArrayOutputStream)
    val outputStreamWriter = new OutputStreamWriter(gzip, StandardCharsets.UTF_8)
    val buffer = new BufferedWriter(outputStreamWriter)
    val csvWriter = CountingWriter(buffer)

    // Write some data to ensure the streams are actually working
    buffer.write("test data")
    val fileWriteResource = BlobWriteResource(buffer, gzip, csvWriter, null, null)
    // Before finalize, the output should be empty or incomplete (buffered)
    val _ = byteArrayOutputStream.size()
    // Finalize should flush and close everything
    KustoWriter.finalizeBlobWrite(fileWriteResource)

    // After finalize, data should be flushed and streams closed
    val afterFinalize = byteArrayOutputStream.size()

    // Verify that data was actually written (gzip compressed output should be > 0)
    afterFinalize should be > 0

    // Verify streams are closed by attempting to write again (should throw exception)
    an[Exception] should be thrownBy {
      buffer.write("more data")
      buffer.flush()
    }
  }

  "getColumnsSchema" should "parse table schema correctly" in {
    // Verify part of the following schema:
    // "{\"Name\":\"Subscriptions\",\"OrderedColumns\":[{\"Name\":\"SubscriptionGuid\",\"Type\":\"System.String\",\"CslType\":\"string\"},{\"Name\":\"Identifier\",\"Type\":\"System.String\",\"CslType\":\"string\"},{\"Name\":\"SomeNumber\",\"Type\":\"System.Int64\",\"CslType\":\"long\"},{\"Name\":\"IsCurrent\",\"Type\":\"System.SByte\",\"CslType\":\"bool\"},{\"Name\":\"LastModifiedOn\",\"Type\":\"System.DateTime\",\"CslType\":\"datetime\"},{\"Name\":\"IntegerValue\",\"Type\":\"System.Int32\",\"CslType\":\"int\"}]}"
    val element1 = objectMapper.createObjectNode
    element1.put(KustoConstants.Schema.CSLTYPE, "string")
    element1.put(KustoConstants.Schema.NAME, "SubscriptionGuid")
    element1.put(KustoConstants.Schema.TYPE, "System.String")

    val element2 = objectMapper.createObjectNode
    element2.put(KustoConstants.Schema.NAME, "Identifier")
    element2.put(KustoConstants.Schema.CSLTYPE, "string")
    element2.put(KustoConstants.Schema.TYPE, "System.String")

    val element3 = objectMapper.createObjectNode
    element3.put(KustoConstants.Schema.TYPE, "System.Int64")
    element3.put(KustoConstants.Schema.CSLTYPE, "long")
    element3.put(KustoConstants.Schema.NAME, "SomeNumber")

    val resultTable = objectMapper.createArrayNode()
    resultTable.add(element1)
    resultTable.add(element2)
    resultTable.add(element3)

    val parsedSchema = KDSU.extractSchemaFromResultTable(resultTable)
    // We could add new elements for IsCurrent:bool,LastModifiedOn:datetime,IntegerValue:int
    parsedSchema shouldEqual "['SubscriptionGuid']:string,['Identifier']:string,['SomeNumber']:long"
  }

  "convertRowToCsv" should "convert the row as expected with maps and right escaping" in {
    val sparkConf: SparkConf = new SparkConf()
      .set("spark.testing", "true")
      .set("spark.ui.enabled", "false")
      .setAppName("SimpleKustoDataSink")
      .setMaster("local[*]")
    val sparkSession: SparkSession = SparkSession.builder().config(sparkConf).getOrCreate()

    val someData =
      List(Map("asd" -> Row(Array("stringVal\n\r\\\"")), "asd2" -> Row(Array("stringVal2\b\f"))))

    val tz = ZonedDateTime.parse("2018-06-18T15:00:00.123456789+04:00")
    val ts =
      Timestamp.valueOf(tz.withZoneSameInstant(TimeZone.getDefault.toZoneId).toLocalDateTime)

    val someDateData = List(
      Map(
        "asd" -> Row(
          Date.valueOf("1991-09-07"),
          ts,
          false,
          java.math.BigDecimal.valueOf(1 / 100000.toDouble))))

    val someEmptyArrays = List(Row(Row(Array(null, ""), "")), Row(Row(null, "")))

    val someDecimalData = List(
      Row(BigDecimal("123456789.123456789")),
      Row(BigDecimal("123456789123456789.123456789123456789")),
      Row(BigDecimal("-123456789123456789.123456789123456789")),
      Row(BigDecimal("0.123456789123456789")))
    val otherDecimalData = List(
      Row(BigDecimal("-123456789123456789")),
      Row(BigDecimal("0")),
      Row(BigDecimal("0.1")),
      Row(BigDecimal("-0.1")))

    val someSchema = List(
      StructField(
        "mapToArray",
        MapType(
          StringType,
          new StructType()
            .add("arrayStrings", ArrayType(StringType, containsNull = true), nullable = true),
          valueContainsNull = true),
        nullable = true))
    val someDateSchema = List(
      StructField(
        "mapToStruct",
        MapType(
          StringType,
          new StructType()
            .add("date", DateType, nullable = true)
            .add("time", TimestampType)
            .add("booly", BooleanType)
            .add("deci", DataTypes.createDecimalType(20, 14)),
          valueContainsNull = true),
        nullable = true))
    val someEmptyArraysSchema = List(
      StructField(
        "emptyStruct",
        new StructType()
          .add("emptyArray", ArrayType(StringType, containsNull = true), nullable = true)
          .add("emptyString", StringType)))
    val someDecimalSchema = List(StructField("BigDecimals", DataTypes.createDecimalType(38, 10)))

    val df = sparkSession.createDataFrame(
      sparkSession.sparkContext.parallelize(WriterTests.asRows(someData)),
      StructType(WriterTests.asSchema(someSchema)))

    val dateDf = sparkSession.createDataFrame(
      sparkSession.sparkContext.parallelize(WriterTests.asRows(someDateData)),
      StructType(WriterTests.asSchema(someDateSchema)))

    val emptyArraysDf = sparkSession.createDataFrame(
      sparkSession.sparkContext.parallelize(WriterTests.asRows(someEmptyArrays)),
      StructType(WriterTests.asSchema(someEmptyArraysSchema)))

    val someDecimalDf = sparkSession.createDataFrame(
      sparkSession.sparkContext.parallelize(WriterTests.asRows(someDecimalData)),
      StructType(WriterTests.asSchema(someDecimalSchema)))

    val otherDecimalDf = sparkSession.createDataFrame(
      sparkSession.sparkContext.parallelize(WriterTests.asRows(otherDecimalData)),
      StructType(WriterTests.asSchema(someDecimalSchema)))

    val dfRow: InternalRow = df.queryExecution.toRdd.collect().head
    val dfRow2 = dateDf.queryExecution.toRdd.collect().head
    val dfRows3 = emptyArraysDf.queryExecution.toRdd.collect()
    val dfRows4 = someDecimalDf.queryExecution.toRdd.collect()
    val dfRows5 = otherDecimalDf.queryExecution.toRdd.collect()

    val byteArrayOutputStream = new ByteArrayOutputStream()
    val streamWriter = new OutputStreamWriter(byteArrayOutputStream)
    val writer = new BufferedWriter(streamWriter)
    val csvWriter = CountingWriter(writer)

    RowCSVWriterUtils.writeRowAsCSV(dfRow, df.schema, tz.getZone, csvWriter)

    writer.flush()
    val res1 = byteArrayOutputStream.toString
    res1 shouldEqual "\"{\"\"asd\"\":{\"\"arrayStrings\"\":[\"\"stringVal\\n\\r\\\\\\\"\"\"\"]},\"\"asd2\"\":{\"\"arrayStrings\"\":[\"\"stringVal2\\b\\f\"\"]}}\"" + lineSep
    val sdf = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS")

    byteArrayOutputStream.reset()
    RowCSVWriterUtils.writeRowAsCSV(dfRow2, dateDf.schema, tz.getZone, csvWriter)
    writer.flush()
    val res2 = byteArrayOutputStream.toString
    res2 shouldEqual "\"{\"\"asd\"\":{\"\"date\"\":\"\"1991-09-07\"\"," +
      s"""""time"":""${sdf.format(ts.toInstant.atZone(tz.getZone))}"",""" +
      "\"\"booly\"\":false,\"\"deci\"\":\"\"0.00001000000000\"\"}}\"" + lineSep

    byteArrayOutputStream.reset()
    RowCSVWriterUtils.writeRowAsCSV(dfRows3(0), emptyArraysDf.schema, tz.getZone, csvWriter)
    RowCSVWriterUtils.writeRowAsCSV(dfRows3(1), emptyArraysDf.schema, tz.getZone, csvWriter)
    writer.flush()
    val res3 = byteArrayOutputStream.toString
    res3 shouldEqual "\"{\"\"emptyArray\"\":[null,\"\"\"\"],\"\"emptyString\"\":\"\"\"\"}\"" + lineSep + "\"{\"\"emptyString\"\":\"\"\"\"}\"" + lineSep

    byteArrayOutputStream.reset()
    for (row <- dfRows4) {
      RowCSVWriterUtils.writeRowAsCSV(row, someDecimalDf.schema, tz.getZone, csvWriter)
    }

    writer.flush()
    val res4 = byteArrayOutputStream.toString
    res4 shouldEqual "\"123456789.1234567890\"" + lineSep + "\"123456789123456789.1234567891\"" + lineSep + "\"-123456789123456789.1234567891\"" + lineSep +
      "\"0.1234567891\"" + lineSep

    byteArrayOutputStream.reset()
    for (row <- dfRows5) {
      RowCSVWriterUtils.writeRowAsCSV(row, someDecimalDf.schema, tz.getZone, csvWriter)
    }

    writer.flush()
    writer.close()
    val res5 = byteArrayOutputStream.toString
    res5 shouldEqual "\"-123456789123456789.0000000000\"" + lineSep + "\"0.0000000000\"" + lineSep + "\"0.1000000000\"" +
      lineSep + "\"-0.1000000000\"" + lineSep
  }

  "convertRowToCsv" should "convert the row as expected with binary data" in {
    val sparkConf: SparkConf = new SparkConf()
      .set("spark.testing", "true")
      .set("spark.ui.enabled", "false")
      .setAppName("SimpleKustoDataSink")
      .setMaster("local[*]")
    val sparkSession: SparkSession = SparkSession.builder().config(sparkConf).getOrCreate()
    val byteArrayOutputStream = new ByteArrayOutputStream()
    val streamWriter = new OutputStreamWriter(byteArrayOutputStream)
    val writer = new BufferedWriter(streamWriter)
    val csvWriter = CountingWriter(writer)

    val someData =
      List(
        "Test string for spark binary".getBytes(),
        "A second test string for spark binary".getBytes(),
        null)

    val someSchema = List(StructField("binaryString", BinaryType, nullable = true))

    val df = sparkSession.createDataFrame(
      sparkSession.sparkContext.parallelize(WriterTests.asRows(someData)),
      StructType(WriterTests.asSchema(someSchema)))

    val dfRows: Array[InternalRow] = df.queryExecution.toRdd.collect()

    RowCSVWriterUtils.writeRowAsCSV(
      dfRows(0),
      df.schema,
      TimeZone.getTimeZone("UTC").toZoneId,
      csvWriter)
    RowCSVWriterUtils.writeRowAsCSV(
      dfRows(1),
      df.schema,
      TimeZone.getTimeZone("UTC").toZoneId,
      csvWriter)
    RowCSVWriterUtils.writeRowAsCSV(
      dfRows(2),
      df.schema,
      TimeZone.getTimeZone("UTC").toZoneId,
      csvWriter)

    writer.flush()
    val res1 = byteArrayOutputStream.toString
    res1 shouldEqual "\"VGVzdCBzdHJpbmcgZm9yIHNwYXJrIGJpbmFyeQ==\"" + lineSep + "\"QSBzZWNvbmQgdGVzdCBzdHJpbmcgZm9yIHNwYXJrIGJpbmFyeQ==\"" + lineSep + lineSep
  }
}

object WriterTests {
  def asRows[U](values: List[U]): List[Row] = {
    values.map {
      case row: Row => row.asInstanceOf[Row]
      case prod: Product => Row(prod.productIterator.toList: _*)
      case any => Row(any)
    }
  }

  def asSchema[U <: Product](fields: List[U]): List[StructField] = {
    fields.map {
      case x: StructField => x.asInstanceOf[StructField]
      case (name: String, dataType: DataType, nullable: Boolean) =>
        StructField(name, dataType, nullable)
    }
  }
}
