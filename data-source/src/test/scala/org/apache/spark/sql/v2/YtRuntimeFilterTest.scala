package org.apache.spark.sql.v2

import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.{RuntimeConfig, SparkSession}
import org.apache.spark.sql.execution.datasources.PartitioningAwareFileIndex
import org.apache.spark.sql.internal.{SQLConf, SessionState}
import org.apache.spark.sql.sources.{Filter, In}
import org.apache.spark.sql.types.{LongType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.mockito.ArgumentMatchers.anyString
import org.mockito.Mockito.when
import org.mockito.invocation.InvocationOnMock
import org.mockito.scalatest.MockitoSugar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import tech.ytsaurus.spyt.common.utils.{PInfinity, RealValue, Segment, SegmentSet}
import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.KeyColumnsFilterPushdown

import java.math.BigDecimal

class YtRuntimeFilterTest extends AnyFlatSpec with Matchers with MockitoSugar {
  behavior of "YtScan runtime filter budget"

  for ((keyCounts, expectedConversions) <- Seq(Seq(3) -> 3, Seq(4) -> 0, Seq(2, 2) -> 0)) {
    it should s"convert $expectedConversions keys from IN lists of sizes ${keyCounts.mkString(", ")} at limit 3" in {
      val spark = mock[SparkSession]
      val sessionState = mock[SessionState]
      val runtimeConf = mock[RuntimeConfig]
      val sqlConf = new SQLConf
      sqlConf.setConfString(s"spark.yt.${KeyColumnsFilterPushdown.RuntimeInValueLimit.name}", "3")
      sqlConf.setConfString(s"spark.yt.${KeyColumnsFilterPushdown.Enabled.name}", "true")
      when(spark.sessionState).thenReturn(sessionState)
      when(sessionState.conf).thenReturn(sqlConf)
      when(spark.conf).thenReturn(runtimeConf)
      when(runtimeConf.getOption(anyString())).thenAnswer { invocation: InvocationOnMock =>
        Option(sqlConf.getConfString(invocation.getArgument[String](0), null))
      }

      val index = mock[PartitioningAwareFileIndex]
      when(index.rootPaths).thenReturn(Nil)
      val schema = new StructType().add("client_id", LongType)
      val pushed = SegmentSet("client_id", Segment(RealValue(17L), PInfinity()))
      val scan = YtScan(
        spark,
        new Configuration(false),
        index,
        schema,
        schema,
        new StructType(),
        CaseInsensitiveStringMap.empty(),
        Nil,
        Nil,
        schema,
        pushed,
        Some(Nil))

      var converted = 0
      val filters = keyCounts.map { keyCount =>
        val keys = Array.tabulate[Any](keyCount) { i =>
          new BigDecimal(101L * i + 17L) {
            override def longValue(): Long = {
              converted += 1
              super.longValue()
            }
          }
        }
        In("client_id", keys)
      }

      scan.filter(filters.toArray[Filter])

      converted shouldBe expectedConversions
      scan.description() should include ("PushedFilters: [GreaterThanOrEqual(client_id,17)]")
      (scan.description().contains("RuntimeFilters:")) shouldBe (expectedConversions > 0)
    }
  }
}
