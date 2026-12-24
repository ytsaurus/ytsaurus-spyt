package tech.ytsaurus.spyt.format.optimizer

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import tech.ytsaurus.core.tables.{ColumnValueType, TableSchema}
import tech.ytsaurus.spyt.YtReader
import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.{CompositeBroadcastMaxBytes, KeyOnlyBroadcastMaxBytes}
import tech.ytsaurus.spyt.test.{LocalSpark, TestUtils, TmpDir}

import java.util.UUID

class YtCostBasedBroadcastStrategyTest extends AnyFlatSpec with Matchers with LocalSpark with TmpDir with TestUtils {

  override lazy val testDir: String = s"${super.testDir}-${UUID.randomUUID()}"

  private val build = s"$testDir/build"
  private val probe = s"$testDir/probe"
  private val schema = TableSchema.builder()
    .addValue("k", ColumnValueType.INT64)
    .addValue("s", ColumnValueType.INT64)
    .addValue("v", ColumnValueType.INT64)
    .build()

  override def reinstantiateSparkSession: Boolean = true

  override def sparkConf: SparkConf = super.sparkConf
    .set("spark.executor.instances", "2")
    .set("spark.sql.autoBroadcastJoinThreshold", "1")
    .set("spark.sql.adaptive.enabled", "false")
    .set("spark.sql.cbo.enabled", "true")
    .set("spark.sql.shuffle.partitions", "2")

  override def beforeAll(): Unit = {
    super.beforeAll()
    writeTableFromYson(Seq("{k=1;s=1;v=2}", "{k=1;s=1;v=3}", "{k=2;s=2;v=0}", "{s=1;v=2}"), build, schema)
    val probeRows = (1 to 100).map(i => s"{k=$i;s=$i;v=$i}") :+ "{s=1;v=2}"
    writeTableFromYson(probeRows, probe, schema)
  }

  private def registerTables(): Unit = {
    spark.read.yt(probe).createOrReplaceTempView("probe_rows")
    spark.read.yt(build).createOrReplaceTempView("build_rows")
  }

  it should "broadcast the filtered side of a composite join within its replication budget" in {
    registerTables()
    val sql = "FROM probe_rows p JOIN build_rows b ON p.k = b.k AND p.s = b.s"
    def query = spark.sql(s"SELECT p.k, b.v $sql WHERE b.v > 0")
    val baseline = query
    baseline.queryExecution.executedPlan.collect { case j: BroadcastHashJoinExec => j } shouldBe empty

    withConf(CompositeBroadcastMaxBytes, 1048576L) {
      val enabled = query
      enabled.queryExecution.executedPlan.collect { case j: BroadcastHashJoinExec => j } should have size 1
      enabled.schema shouldBe baseline.schema
      enabled.collect().toSeq should contain theSameElementsAs Seq(Row(1L, 2L), Row(1L, 3L))

      val hinted = spark.sql(s"SELECT /*+ MERGE(b) */ p.k, b.v $sql WHERE b.v > 0")
      hinted.queryExecution.executedPlan.collect { case j: BroadcastHashJoinExec => j } shouldBe empty
      val equallySized = spark.sql(
        "SELECT p.k, b.v FROM build_rows p JOIN build_rows b ON p.k = b.k AND p.s = b.s WHERE b.v > 0")
      equallySized.queryExecution.executedPlan.collect { case j: BroadcastHashJoinExec => j } shouldBe empty
      val unfiltered = spark.sql(s"SELECT p.k, b.v $sql")
      unfiltered.queryExecution.executedPlan.collect { case j: BroadcastHashJoinExec => j } shouldBe empty
    }
    withConf(CompositeBroadcastMaxBytes, 2L) {
      query.queryExecution.executedPlan.collect { case j: BroadcastHashJoinExec => j } shouldBe empty
    }
  }

  it should "broadcast only a single BIGINT output within the YT row bound" in {
    registerTables()
    val from = "FROM probe_rows p"
    val source = "build_rows"
    val condition = "ON p.k = b.k"
    def inner = spark.sql(s"SELECT p.k $from JOIN $source b $condition")
    val groupedKeys = s"(SELECT k FROM $source GROUP BY k HAVING max(v) >= 0)"
    def semi = spark.sql(s"SELECT p.k $from LEFT SEMI JOIN $groupedKeys b $condition")
    val baseline = inner
    baseline.queryExecution.executedPlan.collect { case j: BroadcastHashJoinExec => j } shouldBe empty

    withConf(KeyOnlyBroadcastMaxBytes, 1048576L) {
      val enabled = inner
      enabled.queryExecution.executedPlan.collect { case j: BroadcastHashJoinExec => j } should have size 1
      enabled.schema shouldBe baseline.schema
      enabled.collect().toSeq should contain theSameElementsAs Seq(Row(1L), Row(1L), Row(2L))
      val grouped = semi
      grouped.queryExecution.executedPlan.collect { case j: BroadcastHashJoinExec => j } should have size 1
      grouped.collect().toSeq should contain theSameElementsAs Seq(Row(1L), Row(2L))

      val payload = spark.sql(s"SELECT p.k, b.v $from JOIN $source b $condition")
      payload.queryExecution.executedPlan.collect { case j: BroadcastHashJoinExec => j } shouldBe empty
      val computed = spark.sql(s"SELECT p.k $from JOIN $source b ON p.k = b.k + 1")
      computed.queryExecution.executedPlan.collect { case j: BroadcastHashJoinExec => j } shouldBe empty
    }
  }

  Seq("spark.driver.maxResultSize" -> "96", "spark.driver.memory" -> "2m").foreach { case (setting, limit) =>
    it should s"decline a key broadcast with $setting=$limit" in {
      withSparkSession(Map(setting -> limit)) { session =>
        registerTables()
        withConf(KeyOnlyBroadcastMaxBytes, 1048576L) {
          val joined = session.sql("SELECT p.k FROM probe_rows p JOIN build_rows b ON p.k = b.k")
          joined.queryExecution.executedPlan.collect { case j: BroadcastHashJoinExec => j } shouldBe empty
        }
      }
    }
  }
}
