package org.apache.spark.sql.v2

import tech.ytsaurus.client.request.ColumnarStatistics

import scala.jdk.CollectionConverters._

private[v2] object YtHyperLogLog {

  def estimate(tables: Seq[ColumnarStatistics], column: Int): Option[Long] = {
    val digests = tables.flatMap(_.getColumnHyperLogLogDigests.asScala.lift(column))
    if (digests.size != tables.size) {
      return None
    }
    try {
      digests.reduceOption(_.merge(_)).map(_.estimateCardinality())
    } catch {
      // The unsigned estimate exceeds any row count Spark can represent.
      case _: ArithmeticException => Some(Long.MaxValue)
    }
  }
}
