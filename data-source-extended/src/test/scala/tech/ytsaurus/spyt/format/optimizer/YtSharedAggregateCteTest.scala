package tech.ytsaurus.spyt.format.optimizer

import org.apache.spark.sql.Row
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import tech.ytsaurus.spyt._
import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.SharedAggregateCteEnabled
import tech.ytsaurus.spyt.test.{LocalSpark, TestUtils, TmpDir}

class YtSharedAggregateCteTest extends AnyFlatSpec with Matchers with LocalSpark with TmpDir with TestUtils {

  "A shared aggregate CTE" should "reuse a grouping and preserve duplicate join inputs and NULL keys" in {
    whenSparkVersionAtLeast("4.2.0") {
      writeTableFromYson(Seq("{value=1}", "{value=1}", "{value=2}", "{value=#}"), tmpPath, longColumnSchema)
      spark.read.yt(tmpPath).createOrReplaceTempView("shared_cte_input")
      try {
        val definition =
          """WITH c AS (SELECT a.value AS k, SUM(b.value) AS amount
            |FROM shared_cte_input a JOIN shared_cte_input b ON a.value = b.value
            |GROUP BY a.value) SELECT k, amount FROM c WHERE amount >= """.stripMargin
        val sql = definition + "(SELECT AVG(amount) FROM c)"
        val control = spark.sql(sql)
        control.collect().toSeq shouldEqual Seq(Row(1L, 4L))
        control.queryExecution.normalized.toString should not include "PreserveCte"
        withConf(SharedAggregateCteEnabled, true) {
          val shared = spark.sql(sql)
          shared.queryExecution.normalized.toString should include ("PreserveCte")
          shared.collect().toSeq shouldEqual Seq(Row(1L, 4L))
          shared.schema shouldEqual control.schema
          shared.queryExecution.executedPlan.toString.linesIterator.exists { line =>
            line.contains("ReusedExchange") && line.contains("RoundRobinPartitioning")
          } shouldBe true

          val filtered = spark.sql(definition + "(SELECT AVG(amount) FROM c WHERE k < 2) AND k > 0")
          filtered.queryExecution.normalized.toString should not include "PreserveCte"
          filtered.collect().toSeq shouldEqual Seq(Row(1L, 4L))
        }
      } finally {
        spark.catalog.dropTempView("shared_cte_input")
      }
    }
  }
}
