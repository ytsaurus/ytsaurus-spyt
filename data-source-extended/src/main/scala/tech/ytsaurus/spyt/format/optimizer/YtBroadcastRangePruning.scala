package tech.ytsaurus.spyt.format.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, BloomFilterMightContain}
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.execution.{FilterExec, ProjectExec, SparkPlan, UnionExec}
import org.apache.spark.sql.execution.adaptive.{BroadcastQueryStageExec, QueryStageExec}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.v2.YtScan

import tech.ytsaurus.spyt.SparkAdapter
import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.KeyColumnsFilterPushdown
import tech.ytsaurus.spyt.fs.YtHadoopPath
import tech.ytsaurus.spyt.serializers.SchemaConverter
import tech.ytsaurus.spyt.wrapper.config.SparkYtSparkSession

class YtBroadcastRangePruning(session: SparkSession) extends Rule[SparkPlan] {

  private type AddFilter = (BatchScanExec, Scan, Attribute) => BatchScanExec

  override def apply(plan: SparkPlan): SparkPlan = {
    val unionEnabled = session.ytConf(KeyColumnsFilterPushdown.UnionBroadcastPruningEnabled)
    val directEnabled = session.ytConf(KeyColumnsFilterPushdown.DirectBroadcastPruningEnabled)
    if (!(unionEnabled || directEnabled) ||
      !conf.dynamicPartitionPruningEnabled || !session.ytConf(KeyColumnsFilterPushdown.Enabled)) {
      return plan
    }
    val maxRows = session.ytConf(KeyColumnsFilterPushdown.YtPathCountLimit)
    plan.transformUp {
      case join: BroadcastHashJoinExec if join.joinType == Inner =>
        val buildRight = join.buildSide == BuildRight
        val (probe, build, probeKeys, buildKeys) = if (buildRight) {
          (join.left, join.right, join.leftKeys, join.rightKeys)
        } else {
          (join.right, join.left, join.rightKeys, join.leftKeys)
        }
        (build, probeKeys, buildKeys) match {
          case (stage: BroadcastQueryStageExec, Seq(key: Attribute), Seq(buildKey: Attribute))
            if key.dataType == LongType && buildKey.dataType == LongType && stage.isMaterialized &&
              stage.getRuntimeStatistics.rowCount.exists(n => n > 0 && n <= maxRows) =>
            val updated = probe match {
              case union: UnionExec if unionEnabled =>
                val index = union.output.indexWhere(_.exprId == key.exprId)
                if (index < 0) union else {
                  val addFilter = SparkAdapter.instance.broadcastRangeFilter("YT union pruning", buildKey, stage)
                  union.mapChildren(child => pruneScan(child, child.output(index), addFilter))
                }
              case _ if directEnabled && hasBloomFilter(stage.plan) =>
                val addFilter = SparkAdapter.instance.broadcastRangeFilter("YT direct pruning", buildKey, stage)
                pruneScan(probe, key, addFilter)
              case _ => probe
            }
            if (buildRight) join.withNewChildren(Seq(updated, build)) else join.withNewChildren(Seq(build, updated))
          case _ => join
        }
    }
  }

  private def hasBloomFilter(plan: SparkPlan): Boolean = {
    plan.exists {
      case stage: QueryStageExec => hasBloomFilter(stage.plan)
      case node => node.expressions.exists(_.exists(_.isInstanceOf[BloomFilterMightContain]))
    }
  }

  private def pruneScan(plan: SparkPlan, key: Attribute, addFilter: AddFilter): SparkPlan = plan match {
    case project: ProjectExec if project.projectList.forall(_.deterministic) =>
      project.projectList.find(_.exprId == key.exprId).flatMap {
        case attr: Attribute => Some(attr)
        case Alias(attr: Attribute, _) => Some(attr)
        case _ => None
      }.map(attr => project.mapChildren(pruneScan(_, attr, addFilter))).getOrElse(project)
    case filter: FilterExec if filter.condition.deterministic =>
      filter.mapChildren(pruneScan(_, key, addFilter))
    case batch: BatchScanExec if batch.runtimeFilters.isEmpty && batch.outputSet.contains(key) =>
      batch.scan match {
        case yt: YtScan if canPrune(yt, key) =>
          // Each scan owns the mutable reader state populated by Spark's runtime filter.
          addFilter(batch, yt.copy(), key)
        case _ => batch
      }
    case _ => plan
  }

  private def canPrune(scan: YtScan, key: Attribute): Boolean = {
    SchemaConverter.prefixKeys(scan.fullDataSchema).headOption.contains(key.name) &&
      !scan.supportsKeyPartitioning && scan.fileIndex.allFiles().forall { file =>
        YtHadoopPath.fromPath(file.getPath) match {
          case path: YtHadoopPath => !path.meta.isDynamic
          case _ => false
        }
      }
  }
}
