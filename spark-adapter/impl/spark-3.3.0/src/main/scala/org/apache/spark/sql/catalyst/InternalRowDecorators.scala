package org.apache.spark.sql.catalyst

import org.apache.spark.sql.types.{DataType, LongType}

import tech.ytsaurus.spyt.adapter.TypeSupport.{instance => ts}
import tech.ytsaurus.spyt.patch.annotations.{Decorate, DecoratedMethod, OriginClass}

@Decorate
@OriginClass("org.apache.spark.sql.catalyst.InternalRow$")
object InternalRowDecorators {

  @DecoratedMethod
  def getWriter(ordinal: Int, dataType: DataType): (InternalRow, Any) => Unit = dataType match {
    case ts.uInt64DataType => __getWriter(ordinal, LongType)
    case _ => __getWriter(ordinal, dataType)
  }

  def __getWriter(ordinal: Int, dataType: DataType): (InternalRow, Any) => Unit = ???
}
