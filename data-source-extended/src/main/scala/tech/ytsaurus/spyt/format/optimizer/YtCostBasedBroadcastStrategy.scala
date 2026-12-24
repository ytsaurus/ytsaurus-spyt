package tech.ytsaurus.spyt.format.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.{Inner, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy}
import org.apache.spark.sql.types.{ByteType, DataType, IntegerType, LongType, ShortType}
import org.apache.spark.sql.v2.YtUtils

import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.{CompositeBroadcastMaxBytes, KeyOnlyBroadcastMaxBytes}
import tech.ytsaurus.spyt.wrapper.config.SparkYtSparkSession

class YtCostBasedBroadcastStrategy(session: SparkSession) extends SparkStrategy with PredicateHelper {

  private val executorConf = session.sparkContext.getConf
  private val executors = executorConf.getInt("spark.executor.instances", 0)
  private val fixedExecutors = executors > 0 && !executorConf.getBoolean("spark.dynamicAllocation.enabled", false)
  private val integralTypes = Set[DataType](ByteType, ShortType, IntegerType, LongType)
  private val broadcastHint = Some(HintInfo(Some(BROADCAST)))

  private lazy val driverResultLimit = executorConf.getSizeAsBytes("spark.driver.maxResultSize", "1g")
  private lazy val smallerHeapBytes = BigInt(executorConf.getSizeAsMb("spark.executor.memory", "1g")
    .min(executorConf.getSizeAsMb("spark.driver.memory", "1g"))) << 20

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case join: Join if fixedExecutors && join.hint == JoinHint.NONE && !join.isStreaming &&
      (join.joinType == Inner || join.joinType == LeftSemi) =>
      val compositeCap = session.ytConf(CompositeBroadcastMaxBytes)
      val keyCap = session.ytConf(KeyOnlyBroadcastMaxBytes)
      val threshold = session.sessionState.conf.autoBroadcastJoinThreshold
      if (threshold < 0 || compositeCap.max(keyCap) <= threshold || !join.condition.exists(_.deterministic)) {
        Nil
      } else {
        ExtractEquiJoinKeys.unapply(join).toSeq.flatMap { case (kind, leftKeys, rightKeys, other, _, left, right, _) =>
          val hint = (leftKeys, rightKeys) match {
            case (Seq(l: Attribute), Seq(r: Attribute))
              if keyCap > threshold && other.isEmpty && l.dataType == LongType && r.dataType == LongType =>
              buildHint(
                kind == Inner && canBroadcastKey(left, l, right, threshold, keyCap),
                canBroadcastKey(right, r, left, threshold, keyCap))
            case _ if kind == Inner && compositeCap > threshold && leftKeys.size >= 2 &&
              leftKeys.zip(rightKeys).forall { case (l, r) => matchingIntegralAttributes(l, r) } =>
              buildHint(
                canBroadcastComposite(left, right, threshold, compositeCap),
                canBroadcastComposite(right, left, threshold, compositeCap))
            case _ => None
          }
          hint.toSeq.flatMap(h => session.sessionState.planner.JoinSelection(join.copy(hint = h)))
        }
      }
    case _ => Nil
  }

  private def buildHint(canBuildLeft: => Boolean, canBuildRight: => Boolean): Option[JoinHint] = {
    if (canBuildRight) Some(JoinHint(None, broadcastHint))
    else if (canBuildLeft) Some(JoinHint(broadcastHint, None))
    else None
  }

  private def matchingIntegralAttributes(left: Expression, right: Expression): Boolean = {
    left.isInstanceOf[Attribute] && right.isInstanceOf[Attribute] &&
      left.dataType == right.dataType && integralTypes.contains(left.dataType)
  }

  private def canBroadcastComposite(build: LogicalPlan, probe: LogicalPlan, threshold: Long, cap: Long): Boolean = {
    build.stats.rowCount.exists(_ > 0) && probe.stats.rowCount.exists(_ > 0) &&
      withinReplicationBudget(build, probe, threshold, cap) &&
      build.exists {
        case Filter(condition, _) => splitConjunctivePredicates(condition).exists(isLiteralFilter)
        case _ => false
      } && allStaticNonEmpty(build) && allStaticNonEmpty(probe)
  }

  private def withinReplicationBudget(build: LogicalPlan, probe: LogicalPlan, threshold: Long, cap: Long): Boolean = {
    val bytes = build.stats.sizeInBytes
    bytes > threshold && bytes <= cap && bytes * executors < probe.stats.sizeInBytes
  }

  private def canBroadcastKey(
    build: LogicalPlan,
    key: Attribute,
    probe: LogicalPlan,
    threshold: Long,
    cap: Long): Boolean = {
    build.output.size == 1 && build.output.head.exprId == key.exprId &&
      withinReplicationBudget(build, probe, threshold, cap) &&
      probe.collectLeaves().forall(YtUtils.staticTableRowCount(_).isDefined) && rowUpperBound(build).exists { rows =>
        YtCostBasedBroadcastStrategy.fitsKeyBroadcastBudget(rows, smallerHeapBytes, driverResultLimit)
      }
  }

  private def rowUpperBound(plan: LogicalPlan): Option[BigInt] = plan match {
    case Project(_, child) => rowUpperBound(child)
    case Filter(_, child) => rowUpperBound(child)
    case agg: Aggregate => agg.groupingExpressions match {
      // Include one group for NULL.
      case Seq(key: Attribute) => keyDomainUpperBound(agg.child, key).map(_ + 1)
      case _ => None
    }
    case _ => YtUtils.staticTableRowCount(plan).map(BigInt(_))
  }

  /** Inner and semi joins can duplicate input values but cannot enlarge the originating key's domain. */
  private def keyDomainUpperBound(plan: LogicalPlan, key: Attribute): Option[BigInt] = plan match {
    case Project(fields, child) =>
      fields.find(_.exprId == key.exprId).flatMap {
        case attr: Attribute => keyDomainUpperBound(child, attr)
        case Alias(attr: Attribute, _) => keyDomainUpperBound(child, attr)
        case _ => None
      }
    case Filter(_, child) => keyDomainUpperBound(child, key)
    case join: Join if join.joinType == Inner || join.joinType == LeftSemi =>
      join.children.find(_.outputSet.contains(key)).flatMap(keyDomainUpperBound(_, key))
    case _ if plan.outputSet.contains(key) => YtUtils.staticTableRowCount(plan).map(BigInt(_))
    case _ => None
  }

  private def allStaticNonEmpty(plan: LogicalPlan): Boolean = {
    plan.collectLeaves().forall(YtUtils.staticTableRowCount(_).exists(_ > 0))
  }

  private def isLiteralFilter(expression: Expression): Boolean = expression match {
    case cmp: BinaryComparison => cmp.deterministic && (cmp.left.foldable || cmp.right.foldable)
    case In(value, literals) => value.deterministic && literals.nonEmpty && literals.forall(_.foldable)
    case in: InSet => in.child.deterministic && in.hset.nonEmpty
    case _ => false
  }
}

private[optimizer] object YtCostBasedBroadcastStrategy {
  private val COLLECT_BYTES_PER_ROW = 32
  private val HASH_INDEX_BYTES_PER_KEY = 16
  private val HASH_ROW_BYTES = 24
  private val INITIAL_HASH_KEYS = 64
  private val INITIAL_HASH_PAGE_BYTES = 1 << 20

  def fitsKeyBroadcastBudget(rows: BigInt, heapBytes: BigInt, driverResultLimit: Long): Boolean = {
    if (rows <= 0 || (driverResultLimit != 0 && rows * COLLECT_BYTES_PER_ROW > driverResultLimit)) {
      false
    } else {
      // LongToUnsafeRowMap stores a key and an address per slot and grows above 50% occupancy.
      val indexBytes = nextPowerOfTwo((rows * 2).max(INITIAL_HASH_KEYS)) * HASH_INDEX_BYTES_PER_KEY
      // Each one-long UnsafeRow uses 16 bytes plus an 8-byte pointer in the hash page.
      val pageBytes = nextPowerOfTwo((rows * HASH_ROW_BYTES).max(INITIAL_HASH_PAGE_BYTES))
      // Rehashing keeps the previous half-sized index alive until the new index is ready.
      val hashBytes = indexBytes + indexBytes / 2 + pageBytes
      // Reserve half the smaller heap for collected rows and other allocations.
      hashBytes <= heapBytes / 2
    }
  }

  private def nextPowerOfTwo(value: BigInt): BigInt = BigInt(1) << (value - 1).bitLength
}
