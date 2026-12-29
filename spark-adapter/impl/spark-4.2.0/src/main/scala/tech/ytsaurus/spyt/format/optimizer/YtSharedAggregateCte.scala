package tech.ytsaurus.spyt.format.optimizer

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeSet, OuterReference, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{CTE, CURRENT_LIKE}
import org.apache.spark.sql.connector.catalog.Table
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

import scala.annotation.tailrec

private[spyt] class YtSharedAggregateCte(enabled: () => Boolean, isYtTable: Table => Boolean)
  extends Rule[LogicalPlan] {

  import YtSharedAggregateCte._

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!enabled() || !plan.containsPattern(CTE) || !conf.exchangeReuseEnabled || !plan.resolved || plan.isStreaming ||
      conf.optimizerExcludedRules.exists(_.split(",").exists(_.trim == RemovePreserveCte.ruleName))) {
      return plan
    }

    val references = plan.collectWithSubqueries { case ref: CTERelationRef => ref.cteId }
    val counts = references.groupMapReduce(identity)(_ => 1)(_ + _)
    val consumers = plan.collectWithSubqueries {
      case agg: Aggregate if agg.groupingExpressions.isEmpty => unfilteredCte(agg.child, agg.references)
    }.flatten.groupMap(_._1)(_._2)

    plan.transformUpWithSubqueries {
      case cte: CTERelationDef if consumers.contains(cte.id) && counts.getOrElse(cte.id, 0) > 1 && canShare(cte) =>
        val uses = consumers(cte.id)
        if (uses.size == counts(cte.id) && canInlineGroupingSets(cte.child, uses)) {
          cte
        } else {
          cte.withNewChildren(Seq(PreserveCte(freshGroupingOutputs(cte.child))))
        }
    }
  }

  // References to the same CTE can have different expression IDs. Compare columns by position.
  @tailrec
  private def unfilteredCte(plan: LogicalPlan, required: AttributeSet): Option[(Long, Set[Int])] = plan match {
    case ref: CTERelationRef =>
      Some(ref.cteId -> ref.output.indices.filter(i => required.contains(ref.output(i))).toSet)
    case alias: SubqueryAlias => unfilteredCte(alias.child, required)
    case project: Project =>
      val used = project.projectList.filter(expr => required.contains(expr.toAttribute))
      unfilteredCte(project.child, AttributeSet(used.flatMap(_.references)))
    case _ => None
  }

  // Pruning different measures produces different partial aggregates and prevents exchange reuse.
  @tailrec
  private def canInlineGroupingSets(plan: LogicalPlan, uses: Seq[Set[Int]]): Boolean = plan match {
    case alias: SubqueryAlias => canInlineGroupingSets(alias.child, uses)
    case agg: Aggregate if agg.child.isInstanceOf[Expand] =>
      val measures = agg.aggregateExpressions.zipWithIndex.collect {
        case (expr, index) if expr.exists(_.isInstanceOf[AggregateExpression]) => index
      }.toSet
      uses.map(_ intersect measures).distinct.size == 1
    case _ => false
  }

  // Give all consumers the same remapping in ReplaceCTERefWithRepartition. Otherwise only the
  // first one keeps the original Expand output IDs and its exchange cannot be reused.
  private def freshGroupingOutputs(plan: LogicalPlan): LogicalPlan = plan match {
    case alias: SubqueryAlias => alias.withNewChildren(Seq(freshGroupingOutputs(alias.child)))
    case agg: Aggregate if agg.child.isInstanceOf[Expand] =>
      agg.copy(aggregateExpressions = agg.aggregateExpressions.map {
        case alias: Alias => alias.newInstance()
        case other => other
      })
    case _ => plan
  }

  private def canShare(cte: CTERelationDef): Boolean = {
    val query = cte.child
    !cte.underSubquery && cte.maxDepth.isEmpty && !query.isStreaming && query.deterministic &&
      query.exists(_.isInstanceOf[Aggregate]) && query.exists(_.isInstanceOf[Join]) &&
      query.exists {
        case relation: DataSourceV2Relation => isYtTable(relation.table)
        case _ => false
      } && !query.exists {
        case _: CTERelationRef | _: Sort | _: GlobalLimit | _: LocalLimit | _: Window | _: Sample => true
        case node => node.expressions.exists(_.exists {
          case _: OuterReference | _: SubqueryExpression => true
          case aggregate: AggregateExpression => aggregate.aggregateFunction match {
            case _: Sum | _: Count | _: Max | _: Min | _: Average => false
            case _ => true
          }
          case expr => expr.containsPattern(CURRENT_LIKE)
        })
      }
  }
}

private[spyt] object YtSharedAggregateCte {

  // InlineCTE always inlines deterministic definitions. Hold this one until the operator optimization batch,
  // when Spark can push predicates from all consumers and materialize the definition with its native CTE shuffle.
  private case class PreserveCte(child: LogicalPlan) extends UnaryNode {

    override val nodePatterns = Seq(CTE)

    override lazy val deterministic: Boolean = false

    override def output: Seq[Attribute] = child.output

    override protected def withNewChildInternal(next: LogicalPlan): LogicalPlan = copy(child = next)
  }

  object RemovePreserveCte extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = {
      if (!plan.containsPattern(CTE)) return plan
      plan.transformUpWithSubqueries {
        case PreserveCte(child) => child
      }
    }
  }
}
