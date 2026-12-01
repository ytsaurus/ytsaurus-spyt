package org.apache.spark.sql.v2

import com.google.protobuf.ByteString
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import tech.ytsaurus.THyperLogLogDigest
import tech.ytsaurus.client.request.ColumnarStatistics
import tech.ytsaurus.rpcproxy.TColumnarStatistics

class YtHyperLogLogTest extends AnyFlatSpec with Matchers {

  it should "distinguish an empty column from a missing digest" in {
    YtHyperLogLog.estimate(Seq.empty, 0) shouldBe None
    YtHyperLogLog.estimate(Seq(table(new Array[Byte](16))), 0) shouldBe Some(0L)
    YtHyperLogLog.estimate(Seq(table(Array.fill[Byte](16)(1)), table()), 0) shouldBe None
  }

  it should "saturate an unsigned estimate before applying the Spark row count bound" in {
    YtHyperLogLog.estimate(Seq(table(Array.fill[Byte](16)(60))), 0) shouldBe Some(Long.MaxValue)
  }

  private def table(digests: Array[Byte]*): ColumnarStatistics = {
    val stats = TColumnarStatistics.newBuilder()
    digests.foreach { registers =>
      stats.addColumnHyperloglogDigests(THyperLogLogDigest.newBuilder().setData(ByteString.copyFrom(registers)))
    }
    ColumnarStatistics.fromProto(stats.build())
  }
}
