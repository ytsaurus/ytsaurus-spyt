package tech.ytsaurus.spyt.format.optimizer

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.logical.WithCTE
import org.apache.spark.sql.types.MetadataBuilder
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import tech.ytsaurus.core.tables.{ColumnValueType, TableSchema}
import tech.ytsaurus.spyt._
import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.EarlyAggregateReuseEnabled
import tech.ytsaurus.spyt.serializers.SchemaConverter.MetadataFields.KEY_ID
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

  it should "ignore a string key id on a non-YT column" in {
    whenSparkVersionAtLeast("4.2.0") {
      writeTableFromYson(Seq("{value=7}"), tmpPath, longColumnSchema)
      val metadata = new MetadataBuilder().putString(KEY_ID, "0").build()
      val input = spark.range(3)
      input.select(input("id").as("value", metadata)).createOrReplaceTempView("early_aggregate_input")
      withAggregateView {
        withConf(EarlyAggregateReuseEnabled, true) {
          val result = spark.sql(aggregateSql).crossJoin(spark.read.yt(tmpPath))
          result.queryExecution.normalized.exists(_.isInstanceOf[WithCTE]) shouldBe true
          result.collect().toSeq shouldEqual Seq(Row(0L, 3L, 7L))
        }
      }
    }
  }

  it should "merge independent counts next to an existing filtered DISTINCT" in {
    withAggregateInput {
      val path = s"$testDir/sorted"
      val schema = TableSchema.builder().addKey("k", ColumnValueType.INT64).build()
      writeTableFromYson(Seq("{k=1}", "{k=3}"), path, schema)
      spark.read.yt(path).createOrReplaceTempView("sorted_input")
      try {
        withConf(EarlyAggregateReuseEnabled, true) {
          val result = spark.sql(
            s"""SELECT t.*, c.* FROM ($aggregateSql) t CROSS JOIN
               |(SELECT COUNT(*), COUNT(DISTINCT k) FILTER (WHERE k < 3) FROM sorted_input) c""".stripMargin)
          result.queryExecution.normalized.exists(_.isInstanceOf[WithCTE]) shouldBe true
          result.collect().toSeq shouldEqual Seq(Row(0L, 1L, 2L, 1L))
        }
      } finally {
        spark.catalog.dropTempView("sorted_input")
      }
    }
  }

  for (enabled <- Seq(false, true)) {
    it should s"keep the DISTINCT key range separate with earlyAggregateReuse=$enabled" in {
      whenSparkVersionAtLeast("4.2.0") {
        val schema = TableSchema.builder().addKey("client_id", ColumnValueType.INT64).build()
        writeTableFromYson(Seq("{client_id=10}", "{client_id=10}", "{client_id=11}"), tmpPath, schema)
        spark.read.yt(tmpPath).selectExpr("client_id AS value").createOrReplaceTempView("early_aggregate_input")
        withAggregateView {
          withConf(EarlyAggregateReuseEnabled, enabled) {
            val result = spark.sql(aggregateSql)
            result.collect().toSeq shouldEqual Seq(Row(3L, 0L))
            result.schema.fields.map(_.nullable).toSeq shouldEqual Seq(false, false)
            result.queryExecution.executedPlan.toString should not include "Expand"
          }
        }
      }
    }
  }

  for ((filterKey, shouldMerge) <- Seq("k1" -> false, "k2" -> true)) {
    it should s"choose the expected plan for DISTINCT on k2 filtered by $filterKey" in {
      whenSparkVersionAtLeast("4.2.0") {
        val schema = TableSchema.builder()
          .addKey("k1", ColumnValueType.INT64)
          .addKey("k2", ColumnValueType.INT64)
          .build()
        writeTableFromYson(Seq("{k1=10;k2=10}", "{k1=10;k2=11}"), tmpPath, schema)
        spark.read.yt(tmpPath).createOrReplaceTempView("early_aggregate_input")
        withAggregateView {
          withConf(EarlyAggregateReuseEnabled, true) {
            val result = spark.sql(
              s"""SELECT a.n, b.n FROM
                 |(SELECT COUNT(k2) AS n FROM early_aggregate_input WHERE k1 > 9) a CROSS JOIN
                 |(SELECT COUNT(DISTINCT k2) AS n FROM early_aggregate_input WHERE $filterKey < 3) b""".stripMargin)
            result.queryExecution.normalized.exists(_.isInstanceOf[WithCTE]) shouldBe shouldMerge
            result.collect().toSeq shouldEqual Seq(Row(2L, 0L))
          }
        }
      }
    }
  }

  private def withAggregateInput(f: => Unit): Unit = {
    whenSparkVersionAtLeast("4.2.0") {
      writeTableFromYson(Seq("{value=1}", "{value=1}", "{value=#}"), tmpPath, longColumnSchema)
      spark.read.yt(tmpPath).createOrReplaceTempView("early_aggregate_input")
      withAggregateView(f)
    }
  }

  private def withAggregateView(f: => Unit): Unit = {
    try {
      withConf("spark.sql.optimizer.mergeSubplans.filterPropagation.symmetricFilterPropagation.enabled", "true")(f)
    } finally {
      spark.catalog.dropTempView("early_aggregate_input")
    }
  }
}
