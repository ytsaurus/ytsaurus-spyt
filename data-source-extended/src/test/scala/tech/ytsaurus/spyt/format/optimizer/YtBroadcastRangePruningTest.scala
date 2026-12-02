package tech.ytsaurus.spyt.format.optimizer

import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.functions.{broadcast, col}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import tech.ytsaurus.core.tables.{ColumnValueType, TableSchema}
import tech.ytsaurus.spyt._
import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.KeyColumnsFilterPushdown
import tech.ytsaurus.spyt.test.{LocalSpark, TestUtils, TmpDir}
import tech.ytsaurus.spyt.wrapper.YtWrapper

class YtBroadcastRangePruningTest extends AnyFlatSpec with Matchers with LocalSpark with TmpDir with TestUtils {

  private def scans(plan: SparkPlan): Seq[BatchScanExec] = plan match {
    case batch: BatchScanExec => Seq(batch)
    case adaptive: AdaptiveSparkPlanExec => scans(adaptive.executedPlan)
    case stage: QueryStageExec => scans(stage.plan)
    case _ => plan.children.flatMap(scans)
  }

  private def writeKeys(name: String, keys: Seq[Long]): Unit = {
    val schema = TableSchema.builder().addKey(name, ColumnValueType.INT64).build()
    writeTableFromYson(keys.map(k => s"{$name=$k}"), s"$tmpPath/$name", schema)
  }

  for ((enabled, rowLimit, expectedRead) <- Seq((true, 2, 2L), (false, 2, 11L), (true, 1, 11L))) {
    it should s"read $expectedRead rows per UNION branch with pruning $enabled and row limit $rowLimit" in {
      assume(SparkVersionUtils.greaterThanOrEqual("4.2.0"))
      YtWrapper.createDir(tmpPath)
      val factKeys = (0L to 9L).toList :+ 9L
      writeKeys("first", factKeys)
      writeKeys("second", factKeys)
      writeKeys("dimension", Seq(9L, 9L))

      withConfs(Map(
        s"spark.yt.${KeyColumnsFilterPushdown.Enabled.name}" -> "true",
        s"spark.yt.${KeyColumnsFilterPushdown.UnionBroadcastPruningEnabled.name}" -> enabled.toString,
        s"spark.yt.${KeyColumnsFilterPushdown.YtPathCountLimit.name}" -> rowLimit.toString)) {
        val union = spark.read.yt(s"$tmpPath/first").select(col("first").as("k"))
          .union(spark.read.yt(s"$tmpPath/second").select(col("second").as("k")))
        val dimension = spark.read.yt(s"$tmpPath/dimension")
        val result = union.join(broadcast(dimension), col("k") === col("dimension")).select("k")
        result.collect().toSeq shouldBe Seq.fill(8)(Row(9L))
        val factScans = scans(result.queryExecution.executedPlan).filter(_.output.exists(a => a.name != "dimension"))
        factScans.map(_.metrics("numOutputRows").value) shouldBe Seq.fill(2)(expectedRead)
      }
    }
  }

  it should "prune only branches joined on the first physical sort key" in {
    assume(SparkVersionUtils.greaterThanOrEqual("4.2.0"))
    YtWrapper.createDir(tmpPath)
    val keys = 1L to 3L
    writeKeys("first", keys)
    writeKeys("dimension", Seq(2L))
    val schema = TableSchema.builder().addKey("prefix", ColumnValueType.INT64).addKey("suffix", ColumnValueType.INT64)
    writeTableFromYson(keys.map(k => s"{prefix=1;suffix=$k}"), s"$tmpPath/composite", schema.build())
    withConfs(Map(
      s"spark.yt.${KeyColumnsFilterPushdown.Enabled.name}" -> "true",
      s"spark.yt.${KeyColumnsFilterPushdown.UnionBroadcastPruningEnabled.name}" -> "true")) {
      val union = spark.read.yt(s"$tmpPath/first").select(col("first").as("k"))
        .union(spark.read.yt(s"$tmpPath/composite").select(col("suffix").as("k")))
      val dimension = spark.read.yt(s"$tmpPath/dimension")
      val result = broadcast(dimension).join(union, col("dimension") === col("k")).select("k")
      result.collect().toSeq shouldBe Seq(Row(2L), Row(2L))
      val readByKey = scans(result.queryExecution.executedPlan).map(scan =>
        scan.output.head.name -> scan.metrics("numOutputRows").value).toMap
      readByKey("first") shouldBe 1L
      readByKey("suffix") shouldBe 3L
    }
  }

  for ((enabled, expectedRead) <- Seq((true, 2L), (false, 11L))) {
    it should s"read $expectedRead probe rows with direct pruning $enabled and a Spark runtime Bloom filter" in {
      assume(SparkVersionUtils.greaterThanOrEqual("4.2.0"))
      YtWrapper.createDir(tmpPath)
      writeKeys("fact", (0L to 9L).toList :+ 9L)
      writeKeys("dimension", (0L to 9L).toList :+ 9L)
      val schema = TableSchema.builder().addKey("filter_key", ColumnValueType.INT64)
        .addValue("selected", ColumnValueType.INT64).build()
      writeTableFromYson(Seq("{filter_key=9;selected=1}", "{filter_key=10;selected=0}"), s"$tmpPath/filter", schema)
      withConfs(Map(
        s"spark.yt.${KeyColumnsFilterPushdown.Enabled.name}" -> "true",
        s"spark.yt.${KeyColumnsFilterPushdown.DirectBroadcastPruningEnabled.name}" -> enabled.toString,
        "spark.sql.adaptive.enabled" -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1",
        "spark.sql.optimizer.excludedRules" -> "org.apache.spark.sql.execution.dynamicpruning.PartitionPruning",
        "spark.sql.optimizer.runtime.bloomFilter.enabled" -> "true",
        "spark.sql.optimizer.runtime.bloomFilter.applicationSideScanSizeThreshold" -> "0")) {
        val fact = spark.read.yt(s"$tmpPath/fact")
        val dimension = spark.read.yt(s"$tmpPath/dimension")
        val filter = spark.read.yt(s"$tmpPath/filter").filter(col("selected") === 1L)
        val build = dimension.join(filter, col("dimension") === col("filter_key")).select("dimension")
        val result = fact.join(broadcast(build), col("fact") === col("dimension")).select("fact")
        result.queryExecution.optimizedPlan.toString should include ("might_contain")
        result.queryExecution.optimizedPlan.toString should include ("bloom_filter_agg")
        result.collect().toSeq shouldBe Seq.fill(4)(Row(9L))
        result.queryExecution.executedPlan.toString should include ("might_contain")
        val factScans = scans(result.queryExecution.executedPlan).filter(_.output.exists(_.name == "fact"))
        if (enabled) {
          pendingUntilFixed {
            factScans.map(_.metrics("numOutputRows").value) shouldBe Seq(expectedRead)
          }
        } else {
          factScans.map(_.metrics("numOutputRows").value) shouldBe Seq(expectedRead)
        }
      }
    }
  }
}
