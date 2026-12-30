package tech.ytsaurus.spyt.format

import org.apache.hadoop.mapreduce.InputSplit
import org.apache.logging.log4j.Level
import org.apache.spark.sql.types.StructType
import org.slf4j.LoggerFactory
import tech.ytsaurus.spyt.common.utils.Segment.Segment
import tech.ytsaurus.spyt.common.utils.TupleSegment.TupleSegment
import tech.ytsaurus.spyt.common.utils._
import tech.ytsaurus.spyt.format.YPathUtils.RichRangeCriteria
import tech.ytsaurus.spyt.format.YtInputSplit._
import tech.ytsaurus.spyt.logger.YtLogger
import tech.ytsaurus.core.cypress.{Exact, Range, RangeCriteria, RangeLimit, YPath}
import tech.ytsaurus.spyt.serializers.SchemaConverter.MetadataFields
import tech.ytsaurus.spyt.common.utils.{AbstractSegment, ExpressionTransformer, MInfinity, PInfinity, Point, RealValue, SegmentSet}
import tech.ytsaurus.spyt.format.YtPartitionedFileDelegate.YtPartitionedFile
import tech.ytsaurus.spyt.format.conf.FilterPushdownConfig
import tech.ytsaurus.spyt.logger.{YtDynTableLogger, YtDynTableLoggerConfig}
import tech.ytsaurus.spyt.serializers.SchemaConverter
import tech.ytsaurus.spyt.types.UInt64Long
import tech.ytsaurus.ysontree.{YTreeBooleanNodeImpl, YTreeBuilder, YTreeDoubleNodeImpl, YTreeEntityNodeImpl, YTreeIntegerNodeImpl, YTreeNode, YTreeStringNodeImpl}

import java.util.concurrent.ConcurrentHashMap

import scala.jdk.CollectionConverters._
import scala.annotation.tailrec


case class YtInputSplit(file: YtPartitionedFile, schema: StructType,
                        pushedFilters: SegmentSet = SegmentSet(),
                        filterPushdownConfig: FilterPushdownConfig,
                        ytLoggerConfig: Option[YtDynTableLoggerConfig]) extends InputSplit {
  private implicit lazy val ytLog: YtLogger = YtDynTableLogger.pushdown(ytLoggerConfig)
  private val logMessageInfo = Map(
    "segments" -> pushedFilters.toString,
    "keysInSchema" -> SchemaConverter.keys(schema).mkString(", ")
  )

  override def getLength: Long = 1

  override def getLocations: Array[String] = Array.empty

  private val basePath: YPath = addColumnsList(file.delegate.ypath, schema)

  lazy val ytPath: YPath = calculateYtPath(pushing = false)
  lazy val ytPathWithFiltersDetailed: YPath = calculateYtPath(pushing = true, union = false)
  lazy val ytPathWithFilters: YPath = calculateYtPath(pushing = true, union = true)

  private def calculateYtPath(pushing: Boolean, union: Boolean = true): YPath = {
    val tableKeys = SchemaConverter.filterPushdownKeys(schema)
    if (pushing && filterPushdownConfig.enabled && tableKeys.nonEmpty) {
      val res = applyPushdownFilters(basePath, tableKeys, pushedFilters, filterPushdownConfig, union)
      logPushdown(res, tableKeys, union)
      res
    } else {
      basePath
    }
  }

  private def logPushdown(res: YPath, tableKeys: Seq[Option[String]], union: Boolean): Unit = {
    if (tableKeys.length > 1 || tableKeys.contains(None)) {
      ytLog.warn("YtInputSplit pushed filters with more than one key column", logMessageInfo ++
        Map("union" -> filterPushdownConfig.unionEnabled.toString, "ypath" -> res.toString))
    }
    if (!pushedFilters.map.isEmpty) {
      ytLog.logYt("YtInputSplit pushed filters to ypath",
        logMessageInfo ++ Map("union" -> union.toString, "ypath" -> res.toString),
        level = if (file.delegate.isDynamic) Level.WARN else Level.INFO
      )
    }
  }
}

object YtInputSplit {
  @transient private val log = LoggerFactory.getLogger(getClass)

  private[format] final class SegmentSummary(
    segments: Seq[Segment],
    val original: Option[Seq[Segment]] = None,
    val suffixCount: Long = 1L) {

    val size: Int = segments.size
    val originalSize: Int = original.fold(size)(_.size)
    lazy val covering: Segment = Segment.covering(segments)
  }

  // Reused only while building one set of buckets; the hash filter still changes per bucket.
  final class PreparedBucketFilters private[format](
    val filters: SegmentSet,
    private[format] val summaries: Map[String, SegmentSummary])

  def prepareBucketFilters(
    filters: SegmentSet,
    hashKey: String,
    keys: Seq[Option[String]],
    config: FilterPushdownConfig): PreparedBucketFilters = {
    val otherColumns = filters.map.asScala.toMap - hashKey
    val otherFilters = SegmentSet(otherColumns.asJava)
    val (normalized, summaries) = if (config.mergeAdjacentEnabled && !otherColumns.values.exists(_.isEmpty)) {
      // Each bucket fixes the hash key to one point before ranges are built.
      val otherKeys = keys.dropWhile(_.contains(hashKey))
      prepareKeySegments(otherFilters, otherKeys, unionOnOverflow = false)
    } else {
      (otherFilters, otherColumns.iterator.map { case (key, segments) => key -> new SegmentSummary(segments) }.toMap)
    }
    val combined = new java.util.HashMap[String, Seq[Segment]](normalized.map)
    Option(filters.map.get(hashKey)).foreach(segments => combined.put(hashKey, segments))
    new PreparedBucketFilters(SegmentSet(combined), summaries)
  }

  def applyPreparedBucketFilters(basePath: YPath, keys: Seq[Option[String]], filters: SegmentSet,
    prepared: PreparedBucketFilters, config: FilterPushdownConfig): YPath = {
    val criteria = criteriaForSegments(filters, keys, config, true,
      YPathUtils.getPath(basePath), prepared.summaries)
    applySegmentsToYPath(criteria, basePath)
  }

  def applyPushdownFilters(basePath: YPath, tableKeys: Seq[Option[String]], pushedFilters: SegmentSet,
    filterPushdownConfig: FilterPushdownConfig, union: Boolean = true, fromPlanning: Boolean = false): YPath = {
    if (filterPushdownConfig.enabled && tableKeys.nonEmpty) {
      pushdownFiltersToYPath(union, pushedFilters, tableKeys, filterPushdownConfig, basePath, fromPlanning)
    } else {
      basePath
    }
  }

  private[format] def pushdownFiltersToYPath(single: Boolean, pushedFilters: SegmentSet, keys: Seq[Option[String]],
    filterPushdownConfig: FilterPushdownConfig, basePath: YPath, fromPlanning: Boolean = false) = {
    val pushdownCriteria = getCriteriaSeq(single && filterPushdownConfig.unionEnabled, pushedFilters,
      keys, filterPushdownConfig, fromPlanning, YPathUtils.getPath(basePath))
    applySegmentsToYPath(pushdownCriteria, basePath)
  }

  private[format] def applySegmentsToYPath(tupleSegments: Seq[TupleSegment], ypath: YPath): YPath = {
    val newRanges = ypath.getRanges.asScala.flatMap {
      criteria =>
        val range = criteria.toRange
        val beginKey = range.lower.key.asScala
        val endKey = range.upper.key.asScala
        if (beginKey.forall(ExpressionTransformer.isSupportedNodeType) &&
          endKey.forall(ExpressionTransformer.isSupportedNodeType)) {
          if (tupleSegments.isEmpty) {
            // Filters selects no data.
            Seq(emptyRange)
          } else {
            val begin = TuplePoint(beginKey.map(ExpressionTransformer.nodeToPoint).toSeq)
            // Otherwise, empty end key will be recognized like -infinity.
            val end = if (endKey.nonEmpty) {
              TuplePoint(endKey.map(ExpressionTransformer.nodeToPoint).toSeq)
            } else {
              TuplePoint(Seq(PInfinity()))
            }
            val intercept = AbstractSegment.intercept(Seq(Seq(TupleSegment(begin, end)), tupleSegments))
            if (intercept.isEmpty) {
              // Segment filters with chunk limits selects no data.
              Seq(emptyRange)
            } else {
              intercept.map {
                segmentList =>
                  val newLower = range.lower.toBuilder.setKey(prepareKey(segmentList.left): _*).build()
                  val newUpper = range.upper.toBuilder.setKey(prepareKey(segmentList.right): _*).build()
                  new Range(newLower, newUpper)
              }
            }
          }
        } else {
          Seq(criteria)
        }
    }

    ypath.ranges(newRanges.toSeq : _*)
  }

  private[format] def getCriteriaSeq(single: Boolean, pushedFilters: SegmentSet, keys: Seq[Option[String]],
    filterPushdownConfig: FilterPushdownConfig, fromPlanning: Boolean = false, tablePath: String = "")
    (implicit ytLog: YtLogger = YtLogger.noop): Seq[TupleSegment] = {

    if (pushedFilters.map.values().asScala.exists(_.isEmpty)) {
      Nil
    } else {
      val (filters, summaries) = if (filterPushdownConfig.mergeAdjacentEnabled) {
        prepareKeySegments(pushedFilters, keys, unionOnOverflow = single)
      } else {
        (pushedFilters, Map.empty[String, SegmentSummary])
      }
      criteriaForSegments(filters, keys, filterPushdownConfig, fromPlanning, tablePath, summaries, single)
    }
  }

  private def prepareKeySegments(
    filters: SegmentSet,
    keys: Seq[Option[String]],
    unionOnOverflow: Boolean): (SegmentSet, Map[String, SegmentSummary]) = {
    val (mergedFilters, prefix) = filters.mergeAdjacentKeySegments(keys)
    val summaries = Map.newBuilder[String, SegmentSummary]
    var suffixCount = 1L
    prefix.reverseIterator.foreach { key =>
      val merged = mergedFilters.map.get(key)
      val original = if (key == prefix.last) None else Some(filters.map.get(key))
      // Only point prefixes can keep suffix ranges disjoint after merging.
      val reserved = if (unionOnOverflow || merged.exists(s => s.left == s.right)) suffixCount else 1L
      val summary = new SegmentSummary(merged, original, reserved)
      summaries += key -> summary
      // Reserve the merged suffix. Counts above any Int limit are equivalent.
      suffixCount = math.min(Int.MaxValue + 1L, summary.size * suffixCount)
    }
    (mergedFilters, summaries.result())
  }

  private def criteriaForSegments(
    filters: SegmentSet,
    keys: Seq[Option[String]],
    config: FilterPushdownConfig,
    fromPlanning: Boolean,
    tablePath: String,
    summaries: Map[String, SegmentSummary],
    unionOnOverflow: Boolean = false)
    (implicit ytLog: YtLogger = YtLogger.noop): Seq[TupleSegment] = {
    val rawYPathFilterSegments = recursiveGetFilterSegmentsImpl(
      filters, keys.toList.flatten, config.ytPathCountLimit, fromPlanning, tablePath, summaries, unionOnOverflow)(ytLog)
      .map(_.toMap)

    getTupleSegmentRanges(rawYPathFilterSegments, keys)
  }

  private[format] def getTupleSegmentRanges(segments: List[Map[String, Segment]],
                                            keys: Seq[Option[String]]): Seq[TupleSegment] = {
    val ranges = segments.map {
      map =>
        TupleSegment(
          TuplePoint(getLeftPoints(map, keys)),
          // Upper limit must be excluded.
          TuplePoint(getRightPoints(map, keys) :+ PInfinity())
        )
    }
    AbstractSegment.union(ranges.map(Seq(_)))
  }

  private lazy val emptyRange: RangeCriteria = {
    new Range(getRangeLimit(TuplePoint(Seq(PInfinity()))), getRangeLimit(TuplePoint(Seq(MInfinity()))))
  }

  private val reportedBailouts = ConcurrentHashMap.newKeySet[String]()
  private val reportedBailoutsLimit = 64

  private def logPushdownLimitExceeded(tablePath: String, headKey: String, tailKeys: List[String],
    segmentCount: Int, result: List[List[(String, Segment)]], pathCountLimit: Int, fromPlanning: Boolean): Unit = {
    val logEnabled = if (fromPlanning) log.isWarnEnabled else log.isDebugEnabled
    if (logEnabled) {
      val appliedKeys = result.headOption.map(_.map(_._1).reverse).getOrElse(Nil)
      val effect = if (appliedKeys.isEmpty) {
        "no key column keeps an exact filter"
      } else {
        s"key columns [${appliedKeys.mkString(", ")}] still keep exact filters"
      }
      val dropped = if (tailKeys.isEmpty) {
        ""
      } else {
        s", exact filtering is dropped for key columns [${tailKeys.mkString(", ")}]"
      }
      val target = if (tablePath.isEmpty) s"column '$headKey'" else s"table '$tablePath' column '$headKey'"
      val message =
        s"Key columns filter pushdown stopped on $target: $segmentCount segments x " +
          s"${result.size} accumulated ranges = ${segmentCount.toLong * result.size} exceeds " +
          s"spark.yt.read.keyColumnsFilterPushdown.ytPathCount.limit=$pathCountLimit. " +
          s"Column '$headKey' is narrowed to the range covering all its segments instead of an " +
          s"exact filter$dropped, so the scan reads a wider key range, $effect. " +
          s"Raise the limit to keep the exact pushdown."
      if (fromPlanning && reportedBailouts.size < reportedBailoutsLimit && reportedBailouts.add(message)) {
        log.warn(message)
      } else if (!fromPlanning) {
        log.debug(message)
      }
    }
  }

  private[format] def getKeyFilterSegments(filterSegments: SegmentSet, keys: List[String], pathCountLimit: Int,
    fromPlanning: Boolean = false, tablePath: String = "")
    (implicit ytLog: YtLogger = YtLogger.noop): List[List[(String, Segment)]] = {
    recursiveGetFilterSegmentsImpl(filterSegments, keys, pathCountLimit, fromPlanning, tablePath, Map.empty)(ytLog)
  }

  @tailrec
  private def recursiveGetFilterSegmentsImpl(
    filterSegments: SegmentSet,
    keys: List[String],
    pathCountLimit: Int,
    fromPlanning: Boolean,
    tablePath: String,
    summaries: Map[String, SegmentSummary],
    unionOnOverflow: Boolean = false,
    result: List[List[(String, Segment)]] = List(Nil))
    (implicit ytLog: YtLogger = YtLogger.noop): List[List[(String, Segment)]] = {
    keys match {
      case _ if result.isEmpty => Nil
      case headKey :: tailKeys =>
        if (filterSegments.map.containsKey(headKey)) {
          val merged = filterSegments.map.get(headKey)
          val summary = summaries.getOrElse(headKey, new SegmentSummary(merged))
          val remaining = pathCountLimit / result.size
          val segmentCount = summary.size
          if (segmentCount > remaining) {
            if (unionOnOverflow) {
              List(filterSegments.covering)
            } else {
              logPushdownLimitExceeded(tablePath, headKey, tailKeys, segmentCount, result, pathCountLimit,
                fromPlanning)
              ytLog.debug(s"YtInputSplit got more than ${pathCountLimit} segments and stopped")
              val covering = summary.covering
              val suffix = if (summary.original.isDefined) {
                tailKeys.flatMap(key => summaries.get(key).map(s => key -> s.covering))
              } else {
                Nil
              }
              result.map(res => ((headKey, covering) +: res).reverse ::: suffix)
            }
          } else {
            // Keep the prefix exact if even merging it forces the next varying key into one covering range.
            val isSuffixCoveringRequired = !unionOnOverflow && summary.originalSize > segmentCount &&
              tailKeys.iterator.flatMap(summaries.get).find(_.originalSize > 1)
                .exists(_.size.toLong * segmentCount > remaining)
            val reserved = if (isSuffixCoveringRequired) 1L else summary.suffixCount
            val hasBudgetForOriginal = summary.originalSize * reserved <= remaining
            val segments = if (hasBudgetForOriginal) summary.original.getOrElse(merged) else merged
            recursiveGetFilterSegmentsImpl(
              filterSegments,
              tailKeys,
              pathCountLimit,
              fromPlanning,
              tablePath,
              summaries,
              unionOnOverflow,
              result.flatMap(res => segments.map((headKey, _) +: res)))
          }
        } else {
          recursiveGetFilterSegmentsImpl(filterSegments, tailKeys, pathCountLimit, fromPlanning, tablePath,
            summaries, unionOnOverflow, result)
        }
      case Nil =>
        result.map(_.reverse)
    }
  }

  private def getRangeLimit(point: TuplePoint, rowIndex: Long = -1): RangeLimit = {
    getRangeLimit(prepareKey(point), rowIndex)
  }

  private def prepareKey(point: TuplePoint): Seq[YTreeNode] = {
    point.points.map(prepareKey)
  }

  private def getRangeLimit(keys: Seq[YTreeNode], rowIndex: Long): RangeLimit = {
    RangeLimit.builder().setKey(keys.toList.asJava).setRowIndex(rowIndex).build()
  }

  private def getSpecifiedEntity(value: String): YTreeNode = {
    new YTreeEntityNodeImpl(java.util.Map.of("type", new YTreeStringNodeImpl(value, null)))
  }

  private lazy val minimumKey: YTreeNode = getSpecifiedEntity("min")

  private lazy val maximumKey: YTreeNode = getSpecifiedEntity("max")

  def prepareKey(point: Point): YTreeNode = point match {
    case MInfinity() => minimumKey
    case PInfinity() => maximumKey
    case rValue: RealValue[_] if rValue.value == null =>
      new YTreeEntityNodeImpl(null)
    case rValue: RealValue[_] if rValue.value.isInstanceOf[Double] =>
      new YTreeDoubleNodeImpl(rValue.value.asInstanceOf[Double], null)
    case rValue: RealValue[_] if rValue.value.isInstanceOf[Long] =>
      new YTreeIntegerNodeImpl(true, rValue.value.asInstanceOf[Long], null)
    case RealValue(uLong: UInt64Long) =>
      new YTreeIntegerNodeImpl(false, uLong.value, null)
    case rValue: RealValue[_] if rValue.value.isInstanceOf[Boolean] =>
      new YTreeBooleanNodeImpl(rValue.value.asInstanceOf[Boolean], null)
    case rValue: RealValue[_] if rValue.value.isInstanceOf[String] =>
      new YTreeStringNodeImpl(rValue.value.asInstanceOf[String], null)
  }

  private def getKeys(array: Map[String, Segment], keys: Seq[Option[String]],
                      segmentToPoint: Segment => Point, default: Point): Seq[Point] = {
    keys.map {
      case None => default
      case Some(key) => array.get(key).map(segmentToPoint).getOrElse(default)
    }
  }

  private def getLeftPoints(array: Map[String, Segment], keys: Seq[Option[String]]): Seq[Point] = {
    getKeys(array, keys, s => s.left, MInfinity())
  }

  private def getRightPoints(array: Map[String, Segment], keys: Seq[Option[String]]): Seq[Point] = {
    getKeys(array, keys, s => s.right, PInfinity())
  }

  def addColumnsList(yPath: YPath, schema: StructType): YPath = {
    val originalFieldNames = schema.fields.map(MetadataFields.getOriginalName)
    val columns = java.util.List.of(originalFieldNames: _*)
    val res = yPath.withAdditionalAttributes(java.util.Map.of("columns", new YTreeBuilder().value(columns).build()))
    res
  }
}
