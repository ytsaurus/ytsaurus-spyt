package org.apache.spark.sql.v2

import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode
import org.apache.spark.sql.connector.expressions.FieldReference
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.internal.SQLConf.{CODEGEN_FACTORY_MODE, WHOLESTAGE_CODEGEN_ENABLED}
import org.apache.spark.sql.v2.Utils.getStatistics
import org.apache.spark.sql.{DataFrame, Row}
import org.mockito.scalatest.MockitoSugar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import tech.ytsaurus.spyt.test.{DynTableTestUtils, LocalSpark, TmpDir}
import tech.ytsaurus.spyt.wrapper.YtWrapper
import tech.ytsaurus.spyt.{SparkAdapter, YtDistributedReadingTestUtils, YtReader, YtWriter}

class YtTableStatisticsTest extends AnyFlatSpec with Matchers with LocalSpark with TmpDir with MockitoSugar
   with YtDistributedReadingTestUtils {

  private val sqlImplicits = SparkAdapter.instance.sparkImplicits(spark)
  import sqlImplicits._

  protected val conf = Map(
    WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
    CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.NO_CODEGEN.toString,
    "spark.sql.adaptive.enabled" -> "false",
    "spark.sql.autoBroadcastJoinThreshold" -> "-1",
    "spark.sql.cbo.enabled" -> "true",
    "spark.sql.cbo.joinReorder.enabled" -> "true",
  )

  testWithDistributedReading("calc table statistics"){ _ =>
    val data = (0 until 123).map(x => (x / 100, x / 10, x, -x))
    data.toDF("a", "b", "c", "d").write.yt(tmpPath)
    val size = YtWrapper.fileSize(tmpPath, None)

    val statistics = getStatistics(spark.read.yt(tmpPath))
    statistics.numRows().getAsLong shouldBe 123
    statistics.sizeInBytes().getAsLong shouldBe size
  }

  testWithDistributedReading("calc table statistics for directory"){ _ =>
    YtWrapper.createDir(tmpPath)
    (0 until 150).toDF("a").write.yt(s"$tmpPath/t1")
    (0 until 71).map(x => -x).toDF("a").write.yt(s"$tmpPath/t2")
    val size = YtWrapper.fileSize(s"$tmpPath/t1", None) + YtWrapper.fileSize(s"$tmpPath/t2", None)

    val statistics = getStatistics(spark.read.yt(tmpPath))
    statistics.numRows().getAsLong shouldBe 221
    statistics.sizeInBytes().getAsLong shouldBe size
  }

  it should "merge column statistics across the partitions selected for a scan" in {
    whenSparkVersionAtLeast("3.4.0") {
      withConfs(conf) {
        val partitions = Seq(1 -> Seq(Some(1L), Some(2L)), 2 -> Seq(Some(2L), Some(3L), None))
        for ((p, values) <- partitions) {
          val dir = s"$tmpPath/p=$p"
          YtWrapper.createDir(dir)
          values.toDF("v").coalesce(1).write
            .option("table_writer", "{enable_large_columnar_statistics=%true}").yt(s"$dir/data")
        }

        val data = spark.read.option("recursiveFileLookup", "false").yt(tmpPath)
        val plan = data.select("v").queryExecution.optimizedPlan
        plan.stats.rowCount shouldBe Some(BigInt(5))
        val allValues = plan.stats.attributeStats(plan.output.head)
        allValues.min shouldBe Some(1L)
        allValues.max shouldBe Some(3L)
        allValues.nullCount shouldBe Some(BigInt(1))
        allValues.distinctCount shouldBe Some(BigInt(3))

        val selected = getStatistics(data.where("p = 1").select("v"))
        selected.numRows().getAsLong shouldBe 2L
        selected.sizeInBytes().getAsLong shouldBe YtWrapper.fileSize(s"$tmpPath/p=1/data", None)
        val column = selected.columnStats().get(FieldReference.column("v"))
        column.min().get() shouldBe 1L
        column.max().get() shouldBe 2L
        column.nullCount().getAsLong shouldBe 0L
        column.distinctCount().getAsLong shouldBe 2L

        val empty = getStatistics(data.where("p = 3").select("v"))
        empty.numRows().getAsLong shouldBe 0L
        empty.sizeInBytes().getAsLong shouldBe 0L
        empty.columnStats().isEmpty shouldBe true
      }
    }
  }

  private def findAllScans(query: DataFrame): Seq[YtScan] = {
    query.queryExecution.executedPlan.collect {
      case s: BatchScanExec => s.scan.asInstanceOf[YtScan]
    }
  }

  testWithDistributedReading("reorder joins"){ _ =>
    withConfs(conf) {
      YtWrapper.createDir(tmpPath)
      (0 until 100).map(x => (x / 10, -x)).toDF("a", "b").write.yt(s"$tmpPath/t1")
      (0 until 20).map(x => (x / 2, x)).toDF("a", "c").write.yt(s"$tmpPath/t2")
      (0 until 5).map(x => (x, "string")).toDF("a", "d").write.yt(s"$tmpPath/t3")

      val query = spark.read.yt(s"$tmpPath/t1")
        .join(spark.read.yt(s"$tmpPath/t2"), "a")
        .join(spark.read.yt(s"$tmpPath/t3"), "a")
      val res = query.collect()
      val expected = (0 until 100).map(x => Row(x / 20, -x / 2, 2 * (x / 20) + x % 2, "string"))
      res should contain theSameElementsAs expected

      val files = findAllScans(query).map { scan =>
        SparkAdapter.instance.getHadoopFilePath(scan.getPartitions.head.files.head).getName
      }
      files should contain theSameElementsAs Seq("t1", "t2", "t3")
      files shouldNot contain theSameElementsInOrderAs Seq("t1", "t2", "t3")
    }
  }
}
