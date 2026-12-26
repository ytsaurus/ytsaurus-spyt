package tech.ytsaurus.spyt.format.conf

import org.apache.spark.sql.SparkSession
import tech.ytsaurus.spyt.wrapper.config.{ConfigEntry, SparkYtSparkSession}
import tech.ytsaurus.spyt.wrapper.table.YtReadSettings

import java.time.Duration

object SparkYtConfiguration {
  import ConfigEntry.implicits._

  case object ColumnarUdfEnabled
    extends ConfigEntry[Boolean]("spark.ytsaurus.columnar.udf.enabled", Some(false))

  object Write {

    private val prefix = "write"

    case object BufferSize extends ConfigEntry[Int](s"$prefix.bufferSize", Some(1000),
      List(s"$prefix.miniBatchSize"))

    case object DynBatchSize extends ConfigEntry[Int](s"$prefix.dynBatchSize", Some(50000))

    case object Timeout extends ConfigEntry[Duration](s"$prefix.timeout", Some(Duration.ofSeconds(300)))

    case object TypeV3 extends ConfigEntry[Boolean](s"$prefix.typeV3.enabled", Some(false), List(
      s"$prefix.writingTypeV3.enabled", s"$prefix.typeV3Format.enabled"
    ))

    object Distributed {

      private val prefix = s"${Write.prefix}.distributed"

      case object Enabled extends ConfigEntry[Boolean](s"$prefix.enabled", Some(true))
    }
  }

  object Read {

    private val prefix = "read"

    case object VectorizedCapacity extends ConfigEntry[Int](s"$prefix.vectorized.capacity", Some(1000))

    case object ArrowEnabled extends ConfigEntry[Boolean](s"$prefix.arrow.enabled", Some(true))

    case object YtPartitioningEnabled extends ConfigEntry[Boolean](s"$prefix.ytPartitioning.enabled", Some(false))

    case object YtPartitioningCompressedSizeEnabled
      extends ConfigEntry[Boolean](s"$prefix.ytPartitioning.compressedSize.enabled", Some(false))

    case object YtOmitInaccessibleRowsEnabled
      extends ConfigEntry[Boolean](s"$prefix.ytOmitInaccessibleRows.enabled", Some(true))

    case object YtOmitInaccessibleColumnsEnabled
      extends ConfigEntry[Boolean](s"$prefix.ytOmitInaccessibleColumns.enabled", Some(true))

    case object YtDistributedReadingEnabled
      extends ConfigEntry[Boolean](s"$prefix.ytDistributedReading.enabled", Some(true))

    /** Merge compatible YT aggregates before scan pushdown on Spark 4.2 or later. */
    case object EarlyAggregateReuseEnabled
      extends ConfigEntry[Boolean](s"$prefix.earlyAggregateReuse.enabled", Some(false))

    /** Share a multi-use YT aggregate CTE when a consumer needs every row on Spark 4.2 or later. */
    case object SharedAggregateCteEnabled
      extends ConfigEntry[Boolean](s"$prefix.sharedAggregateCte.enabled", Some(false))

    case object CountOptimizationEnabled
      extends ConfigEntry[Boolean](s"$prefix.countOptimization.enabled", Some(true))

    case object PlanOptimizationEnabled extends ConfigEntry[Boolean](s"$prefix.planOptimization.enabled", Some(false))

    /** Maximum estimated bytes for broadcasting a single BIGINT key. Zero disables the strategy. */
    case object KeyOnlyBroadcastMaxBytes extends ConfigEntry[Long](s"$prefix.keyOnlyBroadcastMaxBytes", Some(0L))

    /** Maximum estimated bytes for a filtered composite-key join build side. Zero disables the strategy. */
    case object CompositeBroadcastMaxBytes extends ConfigEntry[Long](s"$prefix.compositeBroadcastMaxBytes", Some(0L))

    case object TypeV3 extends ConfigEntry[Boolean](s"$prefix.typeV3.enabled", Some(false), List(
      s"$prefix.parsingTypeV3.enabled"
    ))

    /** Read top-level yson columns that have no schema hint as Spark Variant; needs Spark 4.0 or later. */
    case object YsonAsVariant extends ConfigEntry[Boolean](s"$prefix.ysonAsVariant.enabled", Some(false))

    object KeyPartitioning {

      private val prefix: String = s"${Read.prefix}.keyPartitioningSortedTables"

      case object Enabled extends ConfigEntry[Boolean](s"$prefix.enabled", Some(false))

      case object UnionLimit extends ConfigEntry[Int](s"$prefix.unionLimit", Some(1))
    }

    /** Read farm_hash(...) % N bucketed static tables as N key-grouped partitions, up to MaxBuckets buckets. */
    object HashBucketing {
      private val prefix: String = s"${Read.prefix}.hashBucketing"

      case object Enabled extends ConfigEntry[Boolean](s"$prefix.enabled", Some(false))

      case object MaxBuckets extends ConfigEntry[Int](s"$prefix.maxBuckets", Some(4096))

      // TODO: Consider removing this setting when bucketing is stable.
      case object ClipRangesByStatistics extends ConfigEntry[Boolean](s"$prefix.clipRangesByStatistics", Some(true))
    }

    object KeyColumnsFilterPushdown {

      private val prefix: String = s"${Read.prefix}.keyColumnsFilterPushdown"

      case object Enabled extends ConfigEntry[Boolean](s"$prefix.enabled", Some(false))

      case object DirectBroadcastPruningEnabled
        extends ConfigEntry[Boolean](s"$prefix.directBroadcastPruning.enabled", Some(false))

      case object UnionBroadcastPruningEnabled
        extends ConfigEntry[Boolean](s"$prefix.unionBroadcastPruning.enabled", Some(false))

      case object UnionEnabled extends ConfigEntry[Boolean](s"$prefix.union.enabled", Some(false))

      case object MergeAdjacentEnabled extends ConfigEntry[Boolean](s"$prefix.mergeAdjacent.enabled", Some(false))

      case object YtPathCountLimit extends ConfigEntry[Int](s"$prefix.ytPathCount.limit", Some(100))

      case object RuntimeInValueLimit extends ConfigEntry[Int](s"$prefix.runtimeInValueLimit", Some(10000)) {
        override val doc: Option[String] = Some(
          "Maximum total IN values in one runtime filter call. Above this limit, the scan skips runtime filters " +
            "before building ranges and keeps static filters. Zero skips runtime filters with any IN values.")
      }
    }

    case object Transactional extends ConfigEntry[Boolean](s"$prefix.transactional", Some(true))

    case object ListParentDirectories extends ConfigEntry[Boolean](s"$prefix.listParentDirectories", Some(true))
  }

  object Throttling {

    private val prefix = "throttling"

    case object MaxConcurrency extends ConfigEntry[Int](s"$prefix.maxConcurrency", Some(0))
  }

  case object MinPartitionBytes extends ConfigEntry[String]("minPartitionBytes", Some("1G"))

  object Streaming {
    case object Transactional extends ConfigEntry[Boolean]("streaming.transactional", Some(false))
  }

  object Transaction {

    private val prefix = "transaction"

    case object Timeout extends ConfigEntry[Duration](s"$prefix.timeout", Some(Duration.ofMinutes(5)))

    case object PingInterval extends ConfigEntry[Duration](s"$prefix.pingInterval", Some(Duration.ofSeconds(30)))

  }

  object GlobalTransaction {

    private val prefix = "globalTransaction"

    case object Timeout extends ConfigEntry[Duration](s"$prefix.timeout", Some(Duration.ofMinutes(2)))

    case object Enabled extends ConfigEntry[Boolean](s"$prefix.enabled", Some(false))

    case object Id extends ConfigEntry[String](s"$prefix.id", None)
  }

  object Schema {

    private val prefix = "schema"

    case object ForcingNullableIfNoMetadata extends ConfigEntry[Boolean](s"$prefix.forcingNullableIfNoMetadata.enabled", Some(true))
  }

  object YtReadSettingsFactory {
    def fromSpark(spark: SparkSession): YtReadSettings = {
      import SparkYtConfiguration.Read._
      val omitColumns = spark.ytConf(YtOmitInaccessibleColumnsEnabled)
      val omitRows = spark.ytConf(YtOmitInaccessibleRowsEnabled)
      val distributedReading = spark.ytConf(YtDistributedReadingEnabled)
      val useCompressedSizeForPartitioning = spark.ytConf(YtPartitioningCompressedSizeEnabled)
      YtReadSettings(omitColumns, omitRows, distributedReading, useCompressedSizeForPartitioning,
        unordered = true)
    }
  }

}
