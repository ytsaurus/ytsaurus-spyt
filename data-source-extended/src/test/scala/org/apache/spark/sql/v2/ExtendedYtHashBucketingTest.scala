package org.apache.spark.sql.v2

import org.apache.spark.sql.connector.expressions.Expressions
import org.apache.spark.sql.spyt.types.UInt64Type
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import tech.ytsaurus.spyt.format.bucketing.HashBucketingTestUtils
import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.KeyColumnsFilterPushdown
import tech.ytsaurus.spyt.test.{LocalSpark, TmpDir}
import tech.ytsaurus.spyt.types.UInt64Long

class ExtendedYtHashBucketingTest extends AnyFlatSpec with Matchers with LocalSpark with TmpDir
  with HashBucketingTestUtils {
  behavior of "YtScan"

  private val buckets = 10
  private val bucketedTable = s"$tmpPath-bucketed"

  it should "read each bucket of a UInt64Type hash column into its own partition keyed by the Long bucket value" in {
    awaitTables(startBucketedKeyTable(bucketedTable, buckets, 1L to 24L, valueFactor = 10L))
    withConfs(bucketingConf) {
      val df = catalogTable(bucketedTable)
      df.schema(hashColumn).dataType shouldBe UInt64Type
      val scan = ytScan(df)
      keyGroupedPartitioning(scan).keys().toSeq shouldEqual Seq(Expressions.bucket(buckets, keyColumn))
      shouldKeyPartitionsByBucket(scan, buckets)
      shouldReadRowsIntoTheirBuckets(df, storedRows(bucketedTable)) { row =>
        (row.getAs[UInt64Long](hashColumn).toLong, row.getAs[Long](keyColumn), row.getAs[Long](valueColumn))
      }
    }
  }

  it should "keep matching UInt64 buckets when the pushed filter contains Long literals" in {
    awaitTables(startBucketedKeyTable(tmpPath, buckets, 1L to 100L, valueFactor = 10L))
    withConfs(bucketingConf + (s"spark.yt.${KeyColumnsFilterPushdown.Enabled.name}" -> "true")) {
      val df = catalogTable(tmpPath).filter(s"$hashColumn IN (0, 2)")
      df.schema(hashColumn).dataType shouldBe UInt64Type
      val expected = storedRows(tmpPath).filter(row => row._1 == 0L || row._1 == 2L)
      expected.map(_._1).toSet shouldEqual Set(0L, 2L)
      shouldKeyPartitionsByBucket(ytScan(df), buckets)
      shouldReadRowsIntoTheirBuckets(df, expected) { row =>
        (row.getAs[UInt64Long](hashColumn).toLong, row.getAs[Long](keyColumn), row.getAs[Long](valueColumn))
      }
    }
  }
}
