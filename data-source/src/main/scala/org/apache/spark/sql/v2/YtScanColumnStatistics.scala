package org.apache.spark.sql.v2

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.connector.expressions.{FieldReference, NamedReference}
import org.apache.spark.sql.connector.read.colstats.ColumnStatistics
import org.apache.spark.sql.types._
import org.slf4j.LoggerFactory

import tech.ytsaurus.client.request.ColumnarStatistics
import tech.ytsaurus.client.rows.UnversionedValue
import tech.ytsaurus.core.tables.ColumnValueType
import tech.ytsaurus.spyt.format.StatisticsReporter
import tech.ytsaurus.spyt.fs.YtHadoopPath
import tech.ytsaurus.spyt.serializers.SchemaConverter.MetadataFields
import tech.ytsaurus.spyt.wrapper.YtJavaConverters.toOptional
import tech.ytsaurus.spyt.wrapper.YtWrapper
import tech.ytsaurus.spyt.wrapper.client.YtClientConfigurationConverter.ytClientConfiguration
import tech.ytsaurus.spyt.wrapper.client.YtClientProvider

import java.util.{Map => JMap, Optional, OptionalLong}
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

private[v2] object YtScanColumnStatistics {

  private val log = LoggerFactory.getLogger(getClass)

  def load(
    spark: SparkSession,
    paths: Seq[YtHadoopPath],
    fields: Seq[StructField]): JMap[NamedReference, ColumnStatistics] = {
    try {
      if (paths.isEmpty || fields.isEmpty ||
        paths.exists(path => path.meta.isDynamic || !path.toYPath.getRanges.isEmpty)) {
        return java.util.Collections.emptyMap()
      }
      val columns = fields.map(MetadataFields.getOriginalName).asJava
      val tables = paths.groupBy(path => (path.ypath.cluster, path.ypath.transaction)).toSeq.flatMap {
        case ((cluster, transaction), group) =>
          val client = YtClientProvider.ytClientWithProxy(
            ytClientConfiguration(spark.sessionState.conf),
            cluster,
            Some(StatisticsReporter))
          val statistics = YtWrapper.columnarStatistics(group.map(_.toYPath.withColumns(columns)), transaction)(client)
          require(
            statistics.size == group.size,
            s"Expected statistics for ${group.size} tables, got ${statistics.size}")
          group.zip(statistics)
      }
      // YT reports whole-chunk statistics. Only use a response covering every row of this scan.
      if (tables.exists { case (path, stats) =>
        stats.getLegacyChunkRowCount.orElse(-1L) != 0L || stats.getChunkRowCount.orElse(-1L) != path.meta.rowCount
      }) {
        return java.util.Collections.emptyMap()
      }
      val stats = tables.map(_._2)
      val rows = paths.map(_.meta.rowCount).foldLeft(0L)(Math.addExact)
      fields.zipWithIndex.flatMap { case (field, i) =>
        forColumn(field.dataType, i, stats, rows).map(FieldReference(Seq(field.name)) -> _)
      }.toMap[NamedReference, ColumnStatistics].asJava
    } catch {
      case NonFatal(e) =>
        log.warn(s"Could not load column statistics for ${paths.size} YTsaurus tables " +
          s"starting with ${paths.head.toStringPath}", e)
        java.util.Collections.emptyMap()
    }
  }

  private def forColumn(
    dataType: DataType,
    index: Int,
    tables: Seq[ColumnarStatistics],
    rows: Long): Option[ColumnStatistics] = {
    val nonNullCounts = tables.map(t => t.getColumnNonNullValueCounts.asScala.lift(index).map(_.longValue()))
    val nonNull = if (nonNullCounts.forall(_.isDefined)) {
      Some(nonNullCounts.flatten.sum).filter(n => n >= 0 && n <= rows)
    } else {
      None
    }
    val distinct = YtHyperLogLog.estimate(tables, index).map(_.min(nonNull.getOrElse(rows)))
    // All-null tables contribute no extrema. A missing bound in any other table makes that bound unknown.
    val nonEmpty = tables.zip(nonNullCounts).collect { case (table, count) if !count.contains(0L) => table }
    def bound(values: ColumnarStatistics => java.util.List[UnversionedValue], minimum: Boolean): Option[AnyRef] = {
      val bounds = nonEmpty.flatMap(t => values(t).asScala.lift(index).flatMap(toSparkBound(dataType, _)))
      if (bounds.isEmpty || bounds.size != nonEmpty.size) {
        None
      } else {
        val ordering = TypeUtils.getInterpretedOrdering(dataType)
        Some(if (minimum) bounds.min(ordering) else bounds.max(ordering))
      }
    }
    val lower = bound(_.getColumnMinValues, minimum = true)
    val upper = bound(_.getColumnMaxValues, minimum = false)
    if (distinct.isEmpty && nonNull.isEmpty && lower.isEmpty && upper.isEmpty) {
      None
    } else {
      Some(new ColumnStatistics {
        override val distinctCount: OptionalLong = distinct.fold(OptionalLong.empty())(OptionalLong.of)
        override val nullCount: OptionalLong = nonNull.fold(OptionalLong.empty())(n => OptionalLong.of(rows - n))
        override val min: Optional[AnyRef] = toOptional(lower)
        override val max: Optional[AnyRef] = toOptional(upper)
      })
    }
  }

  private def toSparkBound(dataType: DataType, value: UnversionedValue): Option[AnyRef] = value.getType match {
    case ColumnValueType.INT64 | ColumnValueType.UINT64 =>
      val n = value.longValue()
      dataType match {
        case ByteType if n.isValidByte => Some(Byte.box(n.toByte))
        case ShortType if n.isValidShort => Some(Short.box(n.toShort))
        case IntegerType if n.isValidInt => Some(Int.box(n.toInt))
        case LongType => Some(Long.box(n))
        case _ => None
      }
    case ColumnValueType.BOOLEAN if dataType == BooleanType => Some(Boolean.box(value.booleanValue()))
    case _ => None
  }
}
