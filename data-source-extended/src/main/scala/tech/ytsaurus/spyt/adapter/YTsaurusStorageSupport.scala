package tech.ytsaurus.spyt.adapter

import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.catalog.YTsaurusExternalCatalog
import org.apache.spark.sql.execution.datasources.{PartitionDirectory, PartitionedFile}
import org.apache.spark.sql.v2.YtFilePartition
import org.apache.spark.sql.yt.YtSourceScanExec
import tech.ytsaurus.spyt.common.utils.ExpressionTransformer
import tech.ytsaurus.spyt.format.optimizer.YtSortedTableMarkerRule

class YTsaurusStorageSupport extends StorageSupport {
  override def shouldUseYtSplitFiles(): Boolean = {
    YtSourceScanExec.currentThreadInstance.get() != null
  }

  override def splitFiles(sparkSession: SparkSession, file: FileStatus, filePath: Path,
    maxSplitBytes: Long, partitionValues: InternalRow): Seq[PartitionedFile] = {
    val ytSourceScanExec = YtSourceScanExec.currentThreadInstance.get()
    val readDataSchema = Option(ytSourceScanExec).map(_.requiredSchema)
    val pushedFilterSegments = ExpressionTransformer.filtersToSegmentSet(ytSourceScanExec.pushedDownFilters)

    YtFilePartition.splitFiles(sparkSession, file, filePath, maxSplitBytes, partitionValues,
      pushedFilterSegments = pushedFilterSegments, readDataSchema = readDataSchema)
  }

  override def maxSplitBytes(sparkSession: SparkSession, selectedPartitions: Seq[PartitionDirectory]): Long = {
    val ytSourceScanExec = YtSourceScanExec.currentThreadInstance.get()
    YtFilePartition.maxSplitBytes(sparkSession, selectedPartitions, ytSourceScanExec.maybeReadParallelism)
  }

  override def registerExtraOptimizations(spark: SparkSession): Unit = {
    val experimental = spark.experimental
    experimental.synchronized {
      val rules = experimental.extraOptimizations
      if (!rules.exists(_.isInstanceOf[YtSortedTableMarkerRule])) {
        experimental.extraOptimizations = rules :+ new YtSortedTableMarkerRule(spark)
      }
    }
  }

  override val ytsaurusExternalCatalogName: String = classOf[YTsaurusExternalCatalog].getCanonicalName
}
