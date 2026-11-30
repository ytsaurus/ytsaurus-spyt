package tech.ytsaurus.spyt.format.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, Cast, Coalesce, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Command, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.v2.YtTable

import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.EarlyAggregateReuseEnabled
import tech.ytsaurus.spyt.wrapper.config.SparkYtSparkSession

import scala.annotation.tailrec

private[spyt] class YtEarlyAggregateReuse(session: SparkSession, mergeSubplans: Rule[LogicalPlan])
  extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!session.ytConf(EarlyAggregateReuseEnabled) || !plan.resolved || plan.isStreaming ||
      conf.optimizerExcludedRules.exists(_.split(",").exists(_.trim == mergeSubplans.ruleName))) {
      return plan
    }
    plan match {
      case _: Command => plan.mapChildren(mergeAggregates)
      case query => mergeAggregates(query)
    }
  }

  private def mergeAggregates(query: LogicalPlan): LogicalPlan = {
    val readsYt = query.exists {
      case relation: DataSourceV2Relation => relation.table.isInstanceOf[YtTable]
      case _ => false
    }
    // Let Spark fold typed NULL projections before attempting to merge the aggregates.
    if (!readsYt || query.exists(_.expressions.exists {
      case alias: Alias => isNullConstant(alias.child)
      case _ => false
    })) {
      return query
    }
    val merged = mergeSubplans(query)
    if (merged.fastEquals(query)) return query

    val countIds = query.collect { case aggregate: Aggregate =>
      aggregate.aggregateExpressions.collect {
        case alias @ Alias(expr: AggregateExpression, _) if expr.aggregateFunction.isInstanceOf[Count] => alias.exprId
      }
    }.flatten.toSet
    // Spark's merged scalar projection can make a COUNT nullable on empty input.
    val restored = merged.transformAllExpressionsWithSubqueries {
      case alias: Alias if countIds(alias.exprId) && alias.child.nullable && alias.child.dataType == LongType =>
        alias.withNewChildren(Seq(Coalesce(Seq(alias.child, Literal(0L)))))
    }
    if (restored.schema == query.schema && restored.output.map(_.exprId) == query.output.map(_.exprId)) {
      restored
    } else {
      query
    }
  }

  @tailrec
  private def isNullConstant(expression: Expression): Boolean = expression match {
    case Literal(null, _) => true
    case cast: Cast => isNullConstant(cast.child)
    case _ => false
  }
}
