package tech.ytsaurus.spyt.format.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Command, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.v2.YtTable

import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration.Read.EarlyAggregateReuseEnabled
import tech.ytsaurus.spyt.serializers.SchemaConverter.MetadataFields.KEY_ID
import tech.ytsaurus.spyt.wrapper.config.SparkYtSparkSession

import scala.annotation.tailrec
import scala.util.Try

private[spyt] class YtEarlyAggregateReuse(session: SparkSession, mergeSubplans: Rule[LogicalPlan])
  extends Rule[LogicalPlan] with PredicateHelper {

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

    val originalAggregates = query.collect { case agg: Aggregate => agg }.toSet
    if (merged.exists {
      case agg: Aggregate => !originalAggregates.contains(agg) && hasFilteredDistinctKey(agg)
      case _ => false
    }) {
      return query
    }

    val countIds = originalAggregates.flatMap { aggregate =>
      aggregate.aggregateExpressions.collect {
        case alias @ Alias(expr: AggregateExpression, _) if expr.aggregateFunction.isInstanceOf[Count] => alias.exprId
      }
    }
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

  // A merged DISTINCT with a FILTER groups keys from the other branches too, even for an empty key range.
  private def hasFilteredDistinctKey(agg: Aggregate): Boolean = {
    agg.groupingExpressions.isEmpty && agg.aggregateExpressions.size > 1 &&
      agg.aggregateExpressions.exists(_.exists {
        case expr: AggregateExpression if expr.isDistinct && expr.filter.isDefined =>
          val keys = expr.aggregateFunction.references.iterator.flatMap(keyId).toSet
          keys.contains(0L) || (keys.exists(_ > 0L) && expr.filter.exists(filtersLeadingKey(_, agg.child)))
        case _ => false
      })
  }

  // MergeSubplans can project the filter as a boolean alias above the original key range.
  private def filtersLeadingKey(filter: Expression, child: LogicalPlan): Boolean = {
    findExpressionAndTrackLineageDown(filter, child).exists {
      case (condition, relation: DataSourceV2Relation) if relation.table.isInstanceOf[YtTable] =>
        condition.references.exists(attr => keyId(attr).contains(0L))
      case _ => false
    }
  }

  // Other sources can use the same metadata key with a different type.
  private def keyId(attr: Attribute): Option[Long] = {
    if (attr.metadata.contains(KEY_ID)) Try(attr.metadata.getLong(KEY_ID)).toOption else None
  }

  @tailrec
  private def isNullConstant(expression: Expression): Boolean = expression match {
    case Literal(null, _) => true
    case cast: Cast => isNullConstant(cast.child)
    case _ => false
  }
}
