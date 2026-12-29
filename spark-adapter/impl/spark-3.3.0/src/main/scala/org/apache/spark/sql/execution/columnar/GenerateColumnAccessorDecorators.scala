package org.apache.spark.sql.execution.columnar

import org.apache.spark.sql.execution.columnar.YtColumnarTypes.patchColumnTypes
import org.apache.spark.sql.types.DataType

import tech.ytsaurus.spyt.patch.annotations.{Decorate, DecoratedMethod, OriginClass}

@Decorate
@OriginClass("org.apache.spark.sql.execution.columnar.GenerateColumnAccessor$")
object GenerateColumnAccessorDecorators {

  @DecoratedMethod
  protected def create(columnTypes: Seq[DataType]): ColumnarIterator = {
    __create(patchColumnTypes(columnTypes))
  }

  protected def __create(columnTypes: Seq[DataType]): ColumnarIterator = ???
}
