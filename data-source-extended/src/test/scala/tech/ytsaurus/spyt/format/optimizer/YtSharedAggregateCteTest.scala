package tech.ytsaurus.spyt.format.optimizer

import org.apache.spark.sql.Row
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import tech.ytsaurus.spyt._
import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.SharedAggregateCteEnabled
import tech.ytsaurus.spyt.test.{LocalSpark, TestUtils, TmpDir}

class YtSharedAggregateCteTest extends AnyFlatSpec with Matchers with LocalSpark with TmpDir with TestUtils {

  "A shared aggregate CTE" should "reuse a grouping and preserve duplicate join inputs and NULL keys" in {
    withCteInput {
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
    }
  }

  for (enabled <- Seq(false, true)) {
    it should s"avoid an extra shuffle for grouping sets with sharedAggregateCte=$enabled" in {
      withCteInput {
        val sql =
          """WITH c AS (
            |  SELECT x, y, COUNT(*) AS n
            |  FROM (SELECT a.value AS x, b.value AS y FROM shared_cte_input a JOIN shared_cte_input b
            |        ON a.value = b.value)
            |  GROUP BY GROUPING SETS ((x), (y))
            |)
            |SELECT 1, SUM(n), COUNT(x) FROM c
            |UNION ALL
            |SELECT 2, SUM(n), COUNT(y) FROM c""".stripMargin
        withConf(SharedAggregateCteEnabled, enabled) {
          val result = spark.sql(sql)
          result.collect().toSeq should contain theSameElementsAs Seq(Row(1, 10L, 2L), Row(2, 10L, 2L))
          result.queryExecution.executedPlan.toString should not include "RoundRobinPartitioning"
        }
      }
    }
  }

  it should "share grouping sets when consumers use different measures" in {
    withCteInput {
      withConf(SharedAggregateCteEnabled, true) {
        val result = spark.sql(
          """WITH c AS (
            |  SELECT SUM(v) AS a, SUM(w) AS b, SUM(u) AS c
            |  FROM (SELECT l.value AS x, r.value AS y, l.value AS v, r.value + 1 AS w, l.value * r.value AS u
            |        FROM shared_cte_input l JOIN shared_cte_input r ON l.value = r.value)
            |  GROUP BY GROUPING SETS ((x), (y))
            |)
            |SELECT 1, SUM(a) FROM c
            |UNION ALL SELECT 2, SUM(b) FROM c
            |UNION ALL SELECT 3, SUM(c) FROM c""".stripMargin)
        result.collect().toSeq should contain theSameElementsAs Seq(Row(1, 12L), Row(2, 22L), Row(3, 16L))
        result.queryExecution.executedPlan.toString.linesIterator.count { line =>
          line.contains("ReusedExchange") && line.contains("RoundRobinPartitioning")
        } shouldBe 2
      }
    }
  }

  private def withCteInput(f: => Unit): Unit = {
    whenSparkVersionAtLeast("4.2.0") {
      writeTableFromYson(Seq("{value=1}", "{value=1}", "{value=2}", "{value=#}"), tmpPath, longColumnSchema)
      spark.read.yt(tmpPath).createOrReplaceTempView("shared_cte_input")
      try {
        f
      } finally {
        spark.catalog.dropTempView("shared_cte_input")
      }
    }
  }
}
