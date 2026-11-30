package tech.ytsaurus.spyt.format.optimizer

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.logical.WithCTE
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import tech.ytsaurus.spyt._
import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.EarlyAggregateReuseEnabled
import tech.ytsaurus.spyt.test.{LocalSpark, TestUtils, TmpDir}

class YtEarlyAggregateReuseTest extends AnyFlatSpec with Matchers with LocalSpark with TmpDir with TestUtils {

  private val aggregateSql =
    """SELECT a.total, b.total FROM
      |(SELECT COUNT(value) AS total FROM early_aggregate_input WHERE value > 9) a CROSS JOIN
      |(SELECT COUNT(DISTINCT value) AS total FROM early_aggregate_input WHERE value < 3) b""".stripMargin

  behavior of "Early aggregate reuse"

  it should "share a YT scan while preserving COUNT on empty and nullable inputs" in {
    withAggregateInput {
      val controlSchema = withConf(EarlyAggregateReuseEnabled, false) {
        val control = spark.sql(aggregateSql)
        control.queryExecution.normalized.exists(_.isInstanceOf[WithCTE]) shouldBe false
        control.collect().toSeq shouldEqual Seq(Row(0L, 1L))
        control.schema.fields.map(_.nullable).toSeq shouldEqual Seq(false, false)
        control.schema
      }
      withConf(EarlyAggregateReuseEnabled, true) {
        val merged = spark.sql(aggregateSql)
        merged.queryExecution.normalized.exists(_.isInstanceOf[WithCTE]) shouldBe true
        merged.schema shouldEqual controlSchema
        merged.collect().toSeq shouldEqual Seq(Row(0L, 1L))
      }
    }
  }

  it should "skip early reuse when the query projects a typed null" in {
    withAggregateInput {
      withConf(EarlyAggregateReuseEnabled, true) {
        val projectedNull = spark.sql(s"SELECT CAST(NULL AS BIGINT) AS n, result.* FROM ($aggregateSql) result")
        projectedNull.queryExecution.normalized.exists(_.isInstanceOf[WithCTE]) shouldBe false
        projectedNull.collect().toSeq shouldEqual Seq(Row(null, 0L, 1L))
      }
    }
  }

  private def withAggregateInput(f: => Unit): Unit = {
    whenSparkVersionAtLeast("4.2.0") {
      writeTableFromYson(Seq("{value=1}", "{value=1}", "{value=#}"), tmpPath, longColumnSchema)
      spark.read.yt(tmpPath).createOrReplaceTempView("early_aggregate_input")
      try {
        withConf("spark.sql.optimizer.mergeSubplans.filterPropagation.symmetricFilterPropagation.enabled", "true")(f)
      } finally {
        spark.catalog.dropTempView("early_aggregate_input")
      }
    }
  }
}
