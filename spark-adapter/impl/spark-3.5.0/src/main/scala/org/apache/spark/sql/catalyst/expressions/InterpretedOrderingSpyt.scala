package org.apache.spark.sql.catalyst.expressions

import org.apache.spark.sql.catalyst.expressions.BindReferences.bindReferences
import org.apache.spark.sql.types.LongType

import tech.ytsaurus.spyt.adapter.TypeSupport.{instance => ts}
import tech.ytsaurus.spyt.patch.annotations.{Applicability, OriginClass, Subclass}

@Subclass
@OriginClass("org.apache.spark.sql.catalyst.expressions.InterpretedOrdering")
@Applicability(from = "3.5.0")
class InterpretedOrderingSpyt(ordering: Seq[SortOrder])
  extends InterpretedOrdering(InterpretedOrderingSpyt.signedSortKeys(ordering)) {

  def this(ordering: Seq[SortOrder], inputSchema: Seq[Attribute]) = {
    this(bindReferences(ordering, inputSchema))
  }
}

object InterpretedOrderingSpyt {

  def signedSortKeys(ordering: Seq[SortOrder]): Seq[SortOrder] = ordering.map { order =>
    if (order.dataType == ts.uInt64DataType) {
      // Flipping the high bit preserves UInt64 order when Spark compares the keys as signed longs.
      order.copy(child = BitwiseXor(Cast(order.child, LongType), Literal(Long.MinValue)))
    } else {
      order
    }
  }
}
