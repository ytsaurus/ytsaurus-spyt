package org.apache.spark.shuffle.ytsaurus

import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.shuffle.ytsaurus.Config.{YTSAURUS_SHUFFLE_CONFIG, YTSAURUS_SHUFFLE_PUSH_BASED_ENABLED}
import org.apache.spark.sql.functions.{col, count, sum}
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.{SparkConf, SparkEnv, Success}
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks
import tech.ytsaurus.client.CompoundClient
import tech.ytsaurus.client.request.CreateShuffleReader
import tech.ytsaurus.core.tables.{ColumnValueType, TableSchema}
import tech.ytsaurus.spyt._
import tech.ytsaurus.spyt.shuffle.CommitShufflePartitionsListener
import tech.ytsaurus.spyt.test.{ExecutorKillerSparkListener, LocalSpark, ShuffleMetricsSparkListener, TestUtils, TmpDir}
import tech.ytsaurus.spyt.wrapper.YtWrapper
import tech.ytsaurus.spyt.wrapper.client.{SpytRpcClientListener, YtClientConfiguration, YtClientProvider}

import java.nio.file.{Files, Paths, StandardOpenOption}

import scala.collection.mutable.ArrayBuffer
import scala.util.Random

class YTsaurusShuffleTest extends AnyFlatSpec with Matchers with LocalSpark with TmpDir with TestUtils
  with TableDrivenPropertyChecks {
  import YTsaurusShuffleTest._

  behavior of "YTsaurus shuffle service"

  private val schema = TableSchema.builder()
    .addValue("id", ColumnValueType.INT64)
    .addValue("value", ColumnValueType.INT64)
    .build()

  override def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.ytsaurus.YTsaurusShuffleManager")
      .set("spark.shuffle.sort.io.plugin.class", "tech.ytsaurus.spyt.shuffle.YTsaurusShuffleDataIO")

      .set("spark.sql.autoBroadcastJoinThreshold", "-1")
      .set("spark.sql.shuffle.partitions", "9")
      .set("spark.sql.adaptive.coalescePartitions.enabled", "false")
      .set("spark.shuffle.readHostLocalDisk", "false")
      .set("spark.task.maxFailures", "100") // To allow retries on tests with failures so Spark job won't be aborted

      //For skewed partitions test
      .set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "1k")
      .set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "1k")

      .set("spark.ytsaurus.shuffle.write.row.size", "16k")
      .set("spark.ytsaurus.shuffle.replication.factor", "1")
  }

  override def sparkMaster: String = "local-cluster[3, 4, 1024]"

  override def reinstantiateSparkSession: Boolean = true

  private def testName(numRows: Int, failAtProcess: Boolean, failAfterCommit: Boolean): String =
    s"be used to write shuffle data and to read shuffle data when one of the executors is lost " +
      s"for $numRows number of rows, Fail at process: $failAtProcess, Fail after commit: $failAfterCommit"

  private def readSourceData(_spark: SparkSession, path: String, failAtProcess: Boolean): Dataset[SourceRow] = {
    val sqlImplicits = SparkAdapter.instance.sparkImplicits(_spark)
    import sqlImplicits._
    _spark.read.yt(path).repartition(24).as[SourceRow].mapPartitions { pIter => new Iterator[SourceRow] {

      override def hasNext: Boolean = {
        if (!pIter.hasNext && failAtProcess && pseudoRandom.nextInt(10) == 0) {
          // Exploding at the end of a partition, thus writing some data to it, then failing a task and causing
          // to reprocess this data again
          throw new RuntimeException("BOOOM")
        } else {
          pIter.hasNext
        }
      }

      override def next(): SourceRow = pIter.next()
    }}
  }

  private def createShuffledTable(path: String, numRows: Int, valueGen: Int => Int): Unit = {
    val rows = (1 to numRows).map(n => s"""{id = $n; value = ${s"value ${valueGen(n)}".hashCode}}""")
    writeTableFromYson(pseudoRandom.shuffle(rows), path, schema)
  }

  private def testTemplate(
    numRows: Int,
    failAtProcess: Boolean,
    failAfterCommit: Boolean,
    useCompression: Boolean
  ): Unit = it should testName(numRows, failAtProcess, failAfterCommit) in withSparkSession(
    Map("spark.shuffle.compress" -> useCompression.toString) ++
      (if (failAfterCommit) Map("spark.ytsaurus.test.failAfterCommit" -> "true") else Map.empty)
  ) { _spark =>
    val sqlImplicits = SparkAdapter.instance.sparkImplicits(_spark)
    import sqlImplicits._
    val numRowsX2 = numRows * 2

    YtWrapper.createDir(s"$tmpPath")
    val inPathFirst = s"$tmpPath/first"
    val inPathSecond = s"$tmpPath/second"

    createShuffledTable(inPathFirst, numRows, identity)
    createShuffledTable(inPathSecond, numRowsX2, x => x*x)

    ExecutorKillerSparkListener.scheduleExecutorKillByStage(_spark) { stageSubmitted =>
      stageSubmitted.properties.getProperty("spark.rdd.scope", "").contains("\"name\":\"collect\"")
    }

    val df1 = readSourceData(_spark, inPathFirst, failAtProcess)
    val df2 = readSourceData(_spark, inPathSecond, failAtProcess)

    val result = df2.join(df1, df2("id") === df1("id") * 2, "left")
      .select(df2("id"), df2("value"), df1("id").as("joined_id"), df1("value").as("joined_value"))
    val resultData = result.as[JoinResult].collect()
    resultData.length shouldBe numRowsX2

    val sortedResultData = resultData.sortBy(_.id)
    val expectedResult = (1 to numRowsX2).map { n =>
      val joinedN = Some(n).filter(_ % 2 == 0).map(_.toLong / 2)
      JoinResult(n, s"value ${n * n}".hashCode, joinedN, joinedN.map(i => s"value $i".hashCode))
    }

    sortedResultData should contain theSameElementsInOrderAs expectedResult
  }

  private val testParameters = Table(
    ("Number of rows", "Fail at process", "Fail after commit", "Compression"),
    (100, false, false, false),
    (1000, true, false, false),
    (10000, false, true, false),
    (100000, false, false, true),
    (10000000, true, true, true)
  )
  forEvery(testParameters)(testTemplate)

  def testWithPushBasedShuffle(testName: String, extraConf: Map[String, String] = Map.empty)(
    testBody: SparkSession => Unit
  ): Unit = {
    Seq(false, true).foreach { enabled =>
      it should s"$testName: pushBasedShuffleEnabled = $enabled" in {
        withSparkSession(
          extraConf + (YTSAURUS_SHUFFLE_PUSH_BASED_ENABLED.key -> enabled.toString)
        ) { _spark =>
          testBody(_spark)
        }
      }
    }
  }


  testWithPushBasedShuffle("sort a table using YTsaurus shuffle service") {
    checkSort
  }

  testWithPushBasedShuffle("report the wait for YTsaurus as shuffle fetch wait time") { _spark =>
    val metrics = ShuffleMetricsSparkListener.attachTo(_spark)

    checkSort(_spark)
    _spark.sparkContext.listenerBus.waitUntilEmpty()

    // Reading a shuffle partition from YTsaurus is a blocking round trip, so the reduce tasks must report a
    // non-zero wait.
    withClue(s"shuffle fetch wait time over all tasks: ${metrics.shuffleFetchWaitMillis} ms: ") {
      metrics.shuffleFetchWaitMillis should be > 0L
    }
  }

  it should "pass a custom shuffle config to the shuffle service" in {
    withSparkSession(
      Map(YTSAURUS_SHUFFLE_CONFIG.key ->
        """{pull={writer={block_size=1048576};reader={window_size=1048576;group_size=1048576}}}""")
    ) {
      checkSort
    }
  }

  it should "pass a custom shuffle config to the shuffle service when push-based shuffle is enabled" in {
    withSparkSession(
      Map(
        YTSAURUS_SHUFFLE_PUSH_BASED_ENABLED.key -> "true",
        YTSAURUS_SHUFFLE_CONFIG.key -> """{push={writer={max_send_attempts=5};reader={max_bytes_per_read=1048576}}}"""
      )
    ) {
      checkSort
    }
  }

  // bypassMergeThreshold=0 forces SortShuffleManager to pick the serialized handle, so the map tasks run through
  // UnsafeShuffleWriter. Only that writer asks for a single-spill writer, and without one it counts the bytes of
  // the single spill file twice: once while spilling and once while merging.
  private val unsafeShuffleWriterConf = Map("spark.shuffle.sort.bypassMergeThreshold" -> "0")

  testWithPushBasedShuffle("report shuffle bytes written once, not twice", unsafeShuffleWriterConf)(
    checkSingleSpillWrittenOnce)

  // With IO encryption every partition of a spill file is a separately encrypted stream, which is the form a reader
  // expects of one map output block, so the single-spill writer can transfer the file as is.
  testWithPushBasedShuffle("transfer an encrypted single spill file and report its bytes once",
    unsafeShuffleWriterConf + ("spark.io.encryption.enabled" -> "true")
  ) { _spark =>
    // Map tasks encrypt their spill files with the serializer manager of their executor.
    val executorsEncrypt = _spark.sparkContext.parallelize(1 to 3, 3)
      .map(_ => SparkEnv.get.serializerManager.encryptionEnabled)
      .collect()
    executorsEncrypt should contain only true

    checkSingleSpillWrittenOnce(_spark)
  }

  private def checkSingleSpillWrittenOnce(_spark: SparkSession): Unit = {
    val metrics = ShuffleMetricsSparkListener.attachTo(_spark)

    checkSort(_spark)
    _spark.sparkContext.listenerBus.waitUntilEmpty()

    // Nothing spilled before the final sort of a map task, so each map task produced exactly one spill file.
    metrics.diskBytesSpilled shouldBe 0L
    val written = metrics.shuffleBytesWritten
    val read = metrics.shuffleBytesRead
    written should be > 0L
    read should be > 0L
    // The reader also counts the 8-byte map id header of every row, so here the bytes written are about 0.7 of the
    // bytes read. The merge path that Spark takes without the single-spill writer counts the spill file twice and
    // makes them about 1.4.
    withClue(s"shuffle bytes written $written vs read $read, ratio ${written.toDouble / read}: ") {
      written should be <= (read * 6 / 5)
    }
  }

  private def checkSort(_spark: SparkSession): Unit = {
    val sqlImplicits = SparkAdapter.instance.sparkImplicits(spark)
    import sqlImplicits._
    // Create a large table with shuffled sort key
    val numRows = 300
    createShuffledTable(tmpPath, numRows, identity)

    // Repartition it so the dataframe will consist of more than one partition
    val df = _spark.read.yt(tmpPath)

    // Sort it using spark
    val result = df.repartition(3).sort($"id".asc).as[SourceRow].collect()

    // Check the result
    val expectedResult = (1 to numRows).map(id => SourceRow(id, s"value $id".hashCode))
    result should contain theSameElementsInOrderAs expectedResult
  }

  testWithPushBasedShuffle("correctly coalesce shuffle partitions",
    Map("spark.sql.adaptive.coalescePartitions.enabled" -> "true")
  ) { _spark =>
    val sqlImplicits = SparkAdapter.instance.sparkImplicits(_spark)
    import sqlImplicits._
    val nRows = 100
    val df1 = (1 to nRows).zip((1 to nRows).map(x => x * x)).toDF("key", "square")
    val df2 = (1 to nRows).zip((1 to nRows).map(x => x * x * x)).toDF("key", "cube")

    val joined = df1.join(df2, "key")

    val result = joined.collect()
    result.length shouldBe nRows
  }

  it should "avoid opening empty shuffle partitions in a coalesced read" taggedAs(SmallShuffleLatency) in {
    // The local-cluster executors run in separate JVMs and share the driver's filesystem.
    val readerCalls = Files.createTempFile("shuffle-reader-calls", ".bin")
    try {
      withSparkSession(Map(
        "spark.sql.adaptive.coalescePartitions.enabled" -> "true",
        "spark.sql.adaptive.coalescePartitions.parallelismFirst" -> "false",
        "spark.ytsaurus.client.provider.class" -> classOf[CountingYtClientProvider].getName,
        ReaderCallsPath -> readerCalls.toString
      )) { _spark =>
        def measureRead(partitions: Int): (Long, Long) = {
          val callsBefore = Files.size(readerCalls)
          _spark.conf.set("spark.sql.shuffle.partitions", partitions.toString)
          val tasks = runSmallShuffleAggregation(_spark, 8192L, 8)
          val reduceTasks = tasks.filter(_.taskType == "ResultTask")
          reduceTasks.size shouldBe 1
          val fetchWaitMillis = reduceTasks.head.taskMetrics.shuffleReadMetrics.fetchWaitTime
          (Files.size(readerCalls) - callsBefore, fetchWaitMillis)
        }

        val (singleReaderCalls, singleFetchWait) = measureRead(1)
        val (coalescedReaderCalls, coalescedFetchWait) = measureRead(32)
        singleReaderCalls shouldBe 1L
        withClue(s"32 partitions took $coalescedFetchWait ms of fetch wait vs $singleFetchWait ms for one: ") {
          coalescedReaderCalls should be <= 8L
        }
      }
    } finally {
      Files.deleteIfExists(readerCalls)
    }
  }

  it should "write small map outputs with and without AQE coalescing" taggedAs(SmallShuffleLatency) in {
    val coalescingOptions = Seq(true, false)

    def measureWrites(conf: Map[String, String]): Seq[Long] = {
      try {
        val _spark = sparkSessionBuilder(conf + ("spark.sql.shuffle.partitions" -> "32")).getOrCreate()
        runSmallShuffleAggregation(_spark, 8192L, 8)
        coalescingOptions.map { coalesce =>
          _spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", coalesce.toString)
          val tasks = runSmallShuffleAggregation(_spark, 1000000L, 1000)
          val mapTasks = tasks.filter(_.taskType == "ShuffleMapTask")
          mapTasks.size shouldBe 1000
          mapTasks.map(_.taskInfo.finishTime).max - mapTasks.map(_.taskInfo.launchTime).min
        }
      } finally {
        LocalSpark.stop()
      }
    }

    val localMillis = measureWrites(Map(
      "spark.shuffle.manager" -> "sort",
      "spark.shuffle.sort.io.plugin.class" -> "org.apache.spark.shuffle.sort.io.LocalDiskShuffleDataIO"
    ))
    val ytMillis = measureWrites(Map.empty)
    info(s"Map stage times in ms with AQE coalescing on/off, YTsaurus $ytMillis vs local $localMillis")
  }

  private def runSmallShuffleAggregation(
    _spark: SparkSession,
    rows: Long,
    mapPartitions: Int
  ): Seq[SparkListenerTaskEnd] = {
    val tasks = ArrayBuffer.empty[SparkListenerTaskEnd]
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
        if (event.reason == Success) {
          tasks.synchronized { tasks += event }
        }
      }
    }
    val sc = _spark.sparkContext
    sc.addSparkListener(listener)
    try {
      val result = _spark.range(0, rows, 1, mapPartitions)
        .groupBy((col("id") % 8).as("key"))
        .agg(count("*"), sum("id"))
        .collect()
        .map(row => (row.getLong(0), row.getLong(1), row.getLong(2)))
        .sortBy(_._1)
      val rowsPerKey = rows / 8
      val expected = (0L until 8L).map(key => (key, rowsPerKey, rowsPerKey * (key + 4 * (rowsPerKey - 1))))
      result should contain theSameElementsInOrderAs expected
      sc.listenerBus.waitUntilEmpty()
      tasks.synchronized { tasks.toVector }
    } finally {
      sc.removeSparkListener(listener)
    }
  }

  private def generateKeyValueDataframe(_spark: SparkSession, nRows: Int,
    percentOfOnes: Int, numPartitions: Option[Int] = None): DataFrame = {
    val sqlImplicits = SparkAdapter.instance.sparkImplicits(_spark)
    import sqlImplicits._
    val nOnes = nRows * percentOfOnes / 100
    val nRest = nRows - nOnes + 1
    val seq = (Seq.fill(nOnes)(1) ++ (2 to nRest)).zip(1 to nRows)
    val rdd = numPartitions match {
      case Some(nPartitions) => _spark.sparkContext.parallelize(seq, nPartitions)
      case None => _spark.sparkContext.parallelize(seq)
    }

    rdd.toDF("key", "value")
  }

  testWithPushBasedShuffle("correctly work with skewed partitions in join scenario") { _spark =>
    val sqlImplicits = SparkAdapter.instance.sparkImplicits(_spark)
    import sqlImplicits._
    val df1 = generateKeyValueDataframe(_spark, 1000, 95)
    val df2 = (1 to 10).zip(111 to 120).toDF("key", "value2")
    val joinedDf = df1.join(df2, Seq("key"), "left")

    val result = joinedDf.collect()

    result.length shouldBe 1000
  }

  testWithPushBasedShuffle("correctly work with skewed partitions in rebalance scenario",
    Map("spark.shuffle.compress" -> "false")
  ) { _spark =>
    val sqlImplicits = SparkAdapter.instance.sparkImplicits(_spark)
    import sqlImplicits._
    val nRows = 1000
    val df = generateKeyValueDataframe(_spark, nRows, 90, Some(200))

    df.repartition($"key").cache().createOrReplaceTempView("repartitioned")

    val result = _spark.sql("SELECT /*+ REBALANCE */ * FROM repartitioned")

    result.collect().length shouldBe nRows
  }

  testWithPushBasedShuffle("deal with exceptions thrown by createShuffleReader method",
    Map("spark.ytsaurus.client.provider.class" ->
      "org.apache.spark.shuffle.ytsaurus.YTsaurusShuffleTest$BogusYtClientProvider")
  ) { _spark =>
    val sqlImplicits = SparkAdapter.instance.sparkImplicits(_spark)
    import sqlImplicits._
    val df = (1 to 10000).toDF("id")
    val result = df.groupBy($"id" % 11).count().collect()

    result.length shouldBe 11
  }
}

object YTsaurusShuffleTest {
  // Random sequence should be determenistic in order to fail at predictable times
  val pseudoRandom = new Random(4097)

  case class SourceRow(id: Long, value: Long)

  case class JoinResult(id: Long, value: Long, joined_id: Option[Long], joined_value: Option[Long])

  object SmallShuffleLatency extends org.scalatest.Tag("SPYT-1283")

  private val ReaderCallsPath = "spark.ytsaurus.test.readerCallsPath"

  class CountingYtClientProvider extends YtClientProvider {
    override def ytClient(conf: YtClientConfiguration,
      rpcClientListener: Option[SpytRpcClientListener]): CompoundClient = {
      val spyClient = Mockito.spy(YtClientProvider.ytClient(conf))
      Mockito.doAnswer { invocation =>
        val path = Paths.get(SparkEnv.get.conf.get(ReaderCallsPath))
        Files.write(path, Array[Byte](1), StandardOpenOption.APPEND)
        invocation.callRealMethod()
      }.when(spyClient).createShuffleReader(any[CreateShuffleReader]())
      spyClient
    }
  }

  class TestCommitShufflePartitionsListener extends CommitShufflePartitionsListener {

    override def onCommitPartitions(): Unit = {
      val failAfterCommit = SparkEnv.get.conf.getBoolean("spark.ytsaurus.test.failAfterCommit", defaultValue = false)
      if (failAfterCommit && pseudoRandom.nextInt(6) == 0) {
        throw new RuntimeException("BOOOM!!!")
      }
    }
  }

  class BogusYtClientProvider extends YtClientProvider {
    override def ytClient(conf: YtClientConfiguration,
      rpcClientListener: Option[SpytRpcClientListener]): CompoundClient = {
      val realClient = YtClientProvider.ytClient(conf)
      val spyClient = Mockito.spy(realClient)

      Mockito.doAnswer { invocation =>
        if (pseudoRandom.nextInt(4) == 0) {
          throw new RuntimeException("BOOOM!!!")
        }
        invocation.callRealMethod()
      }.when(spyClient).createShuffleReader(any())

      spyClient
    }
  }
}
