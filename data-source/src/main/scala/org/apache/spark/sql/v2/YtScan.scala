package org.apache.spark.sql.v2

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateUnsafeProjection
import org.apache.spark.sql.connector.expressions.{FieldReference, NamedReference}
import org.apache.spark.sql.connector.read.colstats.ColumnStatistics
import org.apache.spark.sql.connector.read.partitioning.{KeyGroupedPartitioning, Partitioning, UnknownPartitioning}
import org.apache.spark.sql.connector.read.{PartitionReaderFactory, Statistics, SupportsReportPartitioning, SupportsRuntimeFiltering}
import org.apache.spark.sql.execution.datasources.v2.FileScan
import org.apache.spark.sql.execution.datasources.{FilePartition, PartitionDirectory, PartitionedFile, PartitioningAwareFileIndex}
import org.apache.spark.sql.sources.{And, Filter, In, Or}
import org.apache.spark.sql.types.{AtomicType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.v2.YtFilePartition.tryGetKeyPartitions
import org.apache.spark.sql.SparkSession
import org.apache.spark.util.SerializableConfiguration
import org.slf4j.LoggerFactory

import tech.ytsaurus.client.rows.UnversionedValue
import tech.ytsaurus.core.tables.ColumnValueType
import tech.ytsaurus.spyt.SparkAdapter
import tech.ytsaurus.spyt.common.utils.{ExpressionTransformer, Point, RealValue, SegmentSet}
import tech.ytsaurus.spyt.format.StatisticsReporter
import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.KeyColumnsFilterPushdown.RuntimeInValueLimit
import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.YtReadSettingsFactory
import tech.ytsaurus.spyt.format.conf.{FilterPushdownConfig, KeyPartitioningConfig, SparkYtConfiguration, YtTableSparkSettings}
import tech.ytsaurus.spyt.fs.YtHadoopPath
import tech.ytsaurus.spyt.logger.{YtDynTableLogger, YtDynTableLoggerConfig, YtLogger}
import tech.ytsaurus.spyt.serializers.SchemaConverter
import tech.ytsaurus.spyt.types.UInt64Long
import tech.ytsaurus.spyt.wrapper.YtJavaConverters.toOption
import tech.ytsaurus.spyt.wrapper.YtWrapper
import tech.ytsaurus.spyt.wrapper.client.YtClientConfigurationConverter.ytClientConfiguration
import tech.ytsaurus.spyt.wrapper.client.{YtClientProvider, YtThrottle}
import tech.ytsaurus.spyt.wrapper.config.SparkYtSparkSession

import java.util.concurrent.CompletableFuture
import java.util.{Locale, OptionalLong}
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

case class YtScan(
  sparkSession: SparkSession,
  hadoopConf: Configuration,
  fileIndex: PartitioningAwareFileIndex,
  dataSchema: StructType,
  readDataSchema: StructType,
  readPartitionSchema: StructType,
  options: CaseInsensitiveStringMap,
  partitionFilters: Seq[Expression],
  dataFilters: Seq[Expression],
  fullDataSchema: StructType,
  pushedFilterSegments: SegmentSet = SegmentSet(),
  keyPartitionsHint: Option[Seq[FilePartition]] = None) extends FileScan
  with SupportsReportPartitioning
  with SupportsRuntimeFiltering {

  private val filterPushdownConf = FilterPushdownConfig(sparkSession)
  private val keyPartitioningConf = KeyPartitioningConfig(sparkSession)
  private val runtimeInValueLimit = math.max(0, sparkSession.ytConf(RuntimeInValueLimit))

  @transient private var runtimeFilterSegments: SegmentSet = SegmentSet()

  @transient private var cachedPartitions: Option[Seq[FilePartition]] = None

  @transient private lazy val selectedPartitions = fileIndex.listFiles(partitionFilters, dataFilters)
  @transient private lazy val selectedFiles = selectedPartitions.flatMap(SparkAdapter.instance.getPartitionFileStatuses)
  @transient private lazy val selectedYtPaths: Option[Seq[YtHadoopPath]] = {
    val paths = selectedFiles.map(file => YtHadoopPath.fromPath(file.getPath)).collect {
      case path: YtHadoopPath => path
    }
    if (paths.size == selectedFiles.size) Some(paths) else None
  }

  @transient private lazy val hashBucketing: Option[YtHashBucketing] = {
    if (keyPartitionsHint.isDefined) {
      None
    } else {
      YtHashBucketing.tryBuild(
        sparkSession,
        fileIndex,
        fullDataSchema,
        readDataSchema,
        readPartitionSchema,
        options.asScala.toMap,
        (path, columns) => YtScan.fetchKeyBounds(sparkSession, path, columns))
    }
  }

  private def effectiveFilterSegments: SegmentSet = {
    SegmentSet.intercept(pushedFilterSegments, runtimeFilterSegments)
  }

  private val pushedFiltersStr: String = pushedFilterSegments.toFilters.mkString("[", ", ", "]")

  override def filterAttributes(): Array[NamedReference] = {
    val keyColumns = SchemaConverter.keys(dataSchema).flatten
    val result = keyColumns.map(name => FieldReference.column(SchemaConverter.normalizeFieldName(name))).toArray
    result
  }

  @transient private lazy val pushdownLoggerConfig: Option[YtDynTableLoggerConfig] =
    YtDynTableLoggerConfig.fromSpark(sparkSession)

  @transient private lazy val pushdownYtLog: YtLogger = YtDynTableLogger.pushdown(pushdownLoggerConfig)

  override def filter(filters: Array[Filter]): Unit = {
    implicit val ytLog: YtLogger = pushdownYtLog
    val exceedsLimit = filters.iterator.map(YtScan.countInValues).scanLeft(0L)(_ + _).exists(_ > runtimeInValueLimit)
    if (exceedsLimit) {
      ytLog.debug(s"Skipping runtime filters in YtScan: total IN value count exceeds the limit of $runtimeInValueLimit")
      runtimeFilterSegments = SegmentSet()
      cachedPartitions = None
      return
    }

    val newRuntimeSegments = ExpressionTransformer.filtersToSegmentSet(filters.toSeq)
    if (pushdownLoggerConfig.isDefined) {
      val logInfo = Map(
        "filters" -> filters.mkString(", "),
        "keyColumns" -> SchemaConverter.keys(dataSchema).mkString(", "),
        "segments" -> newRuntimeSegments.toString,
        "paths" -> options.get("paths")
      )
      if (!newRuntimeSegments.map.isEmpty) {
        ytLog.info("Pushing runtime filters in YtScan, filters contain some key columns", logInfo)
      } else {
        ytLog.debug("Pushing runtime filters in YtScan", logInfo)
      }
    }
    runtimeFilterSegments = newRuntimeSegments
    cachedPartitions = None
  }

  def supportsKeyPartitioning: Boolean = {
    keyPartitionsHint.isDefined || hashBucketing.exists(_.transform.isDefined)
  }

  override def isSplitable(path: Path): Boolean = true

  private lazy val broadcastedConf = sparkSession.sparkContext.broadcast(
    new SerializableConfiguration(hadoopConf))

  override def createReaderFactory(): PartitionReaderFactory = {
    val keyPartitionedOptions = Map(YtTableSparkSettings.KeyPartitioned.name -> keyPartitionsHint.isDefined.toString)

    val adapter = YtPartitionReaderFactoryAdapter(sparkSession.sessionState.conf, broadcastedConf,
      dataSchema, readDataSchema, readPartitionSchema,
      options.asScala.toMap ++ keyPartitionedOptions,
      effectiveFilterSegments, filterPushdownConf, YtDynTableLoggerConfig.fromSpark(sparkSession),
      YtReadSettingsFactory.fromSpark(sparkSession).copy(unordered = keyPartitionsHint.isEmpty)
    )
    SparkAdapter.instance.createYtPartitionReaderFactory(adapter)
  }

  override def equals(obj: Any): Boolean = obj match {
    case p: YtScan =>
      super.equals(p) && dataSchema == p.dataSchema && options == p.options
    case _ => false
  }

  override def hashCode(): Int = getClass.hashCode()

  override def description(): String = {
    val runtimeFiltersStr = if (!runtimeFilterSegments.map.isEmpty) {
      s", RuntimeFilters: ${runtimeFilterSegments.toFilters.mkString("[", ", ", "]")}"
    } else {
      ""
    }
    super.description() +
      ", PushedFilters: " + pushedFiltersStr +
      runtimeFiltersStr +
      ", filter pushdown enabled: " + filterPushdownConf.enabled +
      ", key partitioned: " + supportsKeyPartitioning
  }

  // Left for backward compatibility with Spark 3.2.x
  def withFilters(partitionFilters: Seq[Expression], dataFilters: Seq[Expression]): FileScan = {
    this.copy(partitionFilters = partitionFilters, dataFilters = dataFilters)
  }

  private val maybeReadParallelism = Option(options.get("readParallelism")).map(_.toInt)

  private val isCaseSensitive = sparkSession.sessionState.conf.caseSensitiveAnalysis

  private def normalizeName(name: String): String = {
    if (isCaseSensitive) {
      name
    } else {
      name.toLowerCase(Locale.ROOT)
    }
  }

  // for tests
  def getPartitions: Seq[FilePartition] = partitions

  private def tryGetKeyPartitioning(columns: Option[Seq[String]] = None): Option[Seq[FilePartition]] = {
    val splitFiles = preparePartitioning()
    tryGetKeyPartitions(sparkSession, splitFiles, readDataSchema, keyPartitioningConf, columns)
  }

  private def addKeyPartitioningHint(partitions: Seq[FilePartition]): YtScan = {
    copy(keyPartitionsHint = Some(partitions))
  }

  def tryKeyPartitioning(columns: Option[Seq[String]] = None): Option[YtScan] = {
    tryGetKeyPartitioning(columns).map(addKeyPartitioningHint)
  }

  override protected def partitions: Seq[FilePartition] = {
    cachedPartitions.getOrElse {
      val computed = keyPartitionsHint.orElse(hashBucketing.filter { bucketing =>
        bucketing.transform.isDefined || bucketing.canPrune(effectiveFilterSegments, filterPushdownConf)
      }.map { bucketing =>
        bucketing.partitions(effectiveFilterSegments, filterPushdownConf)
      }).getOrElse {
        val splitFiles = preparePartitioning()
        YtFilePartition.getFilePartitions(splitFiles)
      }
      cachedPartitions = Some(computed)
      computed
    }
  }

  private def preparePartitioning(): Seq[PartitionedFile] = {
    val maxSplitBytes = YtFilePartition.maxSplitBytes(sparkSession, selectedPartitions, maybeReadParallelism)
    getSplitFiles(selectedPartitions, maxSplitBytes)
  }

  private def getSplitFiles(selectedPartitions: Seq[PartitionDirectory], maxSplitBytes: Long): Seq[PartitionedFile] = {
    val partitionAttributes = SparkAdapter.instance.schemaToAttributes(fileIndex.partitionSchema)
    val attributeMap = partitionAttributes.map(a => normalizeName(a.name) -> a).toMap
    val readPartitionAttributes = readPartitionSchema.map { readField =>
      attributeMap.getOrElse(
        normalizeName(readField.name),
        throw SparkAdapter.instance.createAnalysisException(s"Can't find required partition column ${readField.name} " +
          s"in partition schema ${fileIndex.partitionSchema}")
      )
    }
    lazy val partitionValueProject = GenerateUnsafeProjection.generate(readPartitionAttributes, partitionAttributes)
    val throttle = YtThrottle(sparkSession.ytConf(SparkYtConfiguration.Throttling.MaxConcurrency))
    val splitFilesFutures = selectedPartitions.map { partition =>
      // Prune partition values if part of the partition columns are not required.
      val partitionValues = if (readPartitionAttributes != partitionAttributes) {
        partitionValueProject(partition.values).copy()
      } else {
        partition.values
      }
      val fileFutures = SparkAdapter.instance.getPartitionFileStatuses(partition).map { file =>
        throttle.gate {
          YtFilePartition.splitFilesAsync(
            sparkSession = sparkSession,
            file = file,
            filePath = file.getPath,
            maxSplitBytes = maxSplitBytes,
            partitionValues = partitionValues,
            pushedFilterSegments = effectiveFilterSegments,
            readDataSchema = Some(readDataSchema)
          )
        }
      }

      fileFutures.foldLeft(CompletableFuture.completedFuture(Seq.empty[PartitionedFile])) { (acc, fileFuture) =>
        acc.thenCombine[Seq[PartitionedFile], Seq[PartitionedFile]](
          fileFuture, (accFiles: Seq[PartitionedFile], files: Seq[PartitionedFile]) => accFiles ++ files)
      }
    }

    CompletableFuture.allOf(splitFilesFutures: _*).join()
    splitFilesFutures.flatMap(_.get())
  }

  // A hash-bucketed scan reports KeyGroupedPartitioning, so Spark can join it without shuffling this side
  // (storage-partitioned join); its partitions are bucket key ranges and need no partition_tables call.
  // Any other scan reports UnknownPartitioning: Spark drops it in V2ScanPartitioningAndOrdering and never reads
  // its partition count, so computing the partitions here would only cost an extra partition_tables call.
  override def outputPartitioning(): Partitioning = {
    hashBucketing.flatMap(bucketing => bucketing.transform.map(_ -> bucketing.numBuckets)) match {
      case Some((transform, numBuckets)) =>
        new KeyGroupedPartitioning(Array(transform), numBuckets)
      case None =>
        new UnknownPartitioning(0)
    }
  }

  @transient private lazy val ytColumnStatistics = {
    val hints = SchemaConverter.hintedColumns(options.asScala.toMap)
    val fields = readDataSchema.fields.filter { field =>
      field.dataType.isInstanceOf[AtomicType] && field.metadata.contains(SchemaConverter.MetadataFields.ORIGINAL_NAME) &&
        !hints.contains(field.name.toLowerCase(Locale.ROOT))
    }
    YtScanColumnStatistics.load(sparkSession, selectedYtPaths.getOrElse(Seq.empty), fields.toIndexedSeq)
  }

  override def estimateStatistics(): Statistics = new Statistics {
    override def columnStats(): java.util.Map[NamedReference, ColumnStatistics] = {
      val conf = sparkSession.sessionState.conf
      if (conf.cboEnabled || conf.planStatsEnabled) {
        ytColumnStatistics
      } else {
        java.util.Collections.emptyMap()
      }
    }

    override val sizeInBytes: OptionalLong = OptionalLong.of(selectedFiles.iterator.map(_.getLen).sum)

    override val numRows: OptionalLong = selectedYtPaths match {
      case Some(paths) => OptionalLong.of(paths.iterator.map(_.meta.rowCount).sum)
      case None => OptionalLong.empty()
    }
  }
}

object YtScan {
  private val log = LoggerFactory.getLogger(getClass)

  private def countInValues(filter: Filter): Long = filter match {
    case In(_, values) => values.length.toLong
    case And(left, right) => countInValues(left) + countInValues(right)
    case Or(left, right) => countInValues(left) + countInValues(right)
    case _ => 0L
  }

  private def fetchKeyBounds(
    spark: SparkSession,
    path: YtHadoopPath,
    columns: Seq[String]): Map[String, (Point, Point)] = {
    try {
      implicit val yt = YtClientProvider.ytClientWithProxy(
        ytClientConfiguration(spark.sessionState.conf), path.ypath.cluster, Some(StatisticsReporter))
      val paths = Seq(path.toYPath.withColumns(columns.asJava))
      val stats = YtWrapper.columnarStatistics(paths, path.ypath.transaction).head
      if (!toOption(stats.getLegacyChunkRowCount).exists(_.longValue() == 0L)) {
        Map.empty
      } else {
        columns.zip(stats.getColumnMinValues.asScala.zip(stats.getColumnMaxValues.asScala)).flatMap {
          case (column, (min, max)) =>
            for {
              lo <- integerPoint(min)
              hi <- integerPoint(max)
            } yield column -> (lo, hi)
        }.toMap
      }
    } catch {
      case NonFatal(e) =>
        log.warn(s"Could not fetch bucket key bounds for ${path.toStringPath}", e)
        Map.empty
    }
  }

  private def integerPoint(value: UnversionedValue): Option[Point] = value.getType match {
    case ColumnValueType.INT64 => Some(RealValue(value.longValue()))
    case ColumnValueType.UINT64 => Some(RealValue(UInt64Long(value.longValue())))
    case _ => None
  }

  type ScanDescription = (YtScan, Seq[String])

  def trySyncKeyPartitioning(leftScanDescO: Option[ScanDescription], rightScanDescO: Option[ScanDescription]
                            ): (Option[ScanDescription], Option[ScanDescription]) = {
    def singleKeyPartitioning(scanDescO: Option[ScanDescription]): Option[ScanDescription] = {
      scanDescO.flatMap { case (scan, vars) => scan.tryKeyPartitioning(Some(vars)).map((_, vars)) }
    }

    (leftScanDescO, rightScanDescO) match {
      case (Some(leftDesc), Some(rightDesc)) =>
        trySyncKeyPartitioning(leftDesc, rightDesc)
      case _ =>
        (singleKeyPartitioning(leftScanDescO), singleKeyPartitioning(rightScanDescO))
    }
  }

  def trySyncKeyPartitioning(leftYtScanDesc: ScanDescription, rightYtScanDesc: ScanDescription
                            ): (Option[ScanDescription], Option[ScanDescription]) = {
    val (leftYtScan, leftVars) = leftYtScanDesc
    val (rightYtScan, rightVars) = rightYtScanDesc
    val leftPartitioningO = leftYtScan.tryGetKeyPartitioning(Some(leftVars))
    val rightPartitioningO = rightYtScan.tryGetKeyPartitioning(Some(rightVars))
    val (leftPartitioning, rightPartitioning) = (leftPartitioningO, rightPartitioningO) match {
      case (Some(leftPartitioning), Some(rightPartitioning)) =>
        val leftPivots = YtFilePartition.getPivotFromHintFiles(leftVars, leftPartitioning)
        val rightPivots = YtFilePartition.getPivotFromHintFiles(rightVars, rightPartitioning)
        val newLeftPartitioning = YtFilePartition.addPivots(leftPartitioning, leftVars, rightPivots)
        val newRightPartitioning = YtFilePartition.addPivots(rightPartitioning, rightVars, leftPivots)
        (Some(newLeftPartitioning), Some(newRightPartitioning))
      case p =>
        p
    }
    (
      leftPartitioning.map(leftYtScan.addKeyPartitioningHint).map((_, leftVars)),
      rightPartitioning.map(rightYtScan.addKeyPartitioningHint).map((_, rightVars))
    )
  }
}
