package org.apache.spark.sql.execution.columnar

import org.apache.spark.sql.types.{ArrayType, DataType, LongType, MapType, StructType}

import tech.ytsaurus.spyt.adapter.TypeSupport.{instance => ts}

private[execution] object YtColumnarTypes {

  def patchColumnTypes(columnTypes: Seq[DataType]): Seq[DataType] = columnTypes.map(patchColumnType)

  def patchColumnTypes(schema: StructType): StructType = {
    if (schema.existsRecursively(_ == ts.uInt64DataType)) patchStructType(schema) else schema
  }

  private def patchStructType(schema: StructType): StructType = {
    StructType(schema.fields.map(field => field.copy(dataType = patchColumnType(field.dataType))))
  }

  private def patchColumnType(dataType: DataType): DataType = dataType match {
    case ts.uInt64DataType => LongType
    case array: ArrayType => array.copy(elementType = patchColumnType(array.elementType))
    case map: MapType => map.copy(keyType = patchColumnType(map.keyType), valueType = patchColumnType(map.valueType))
    case struct: StructType => patchStructType(struct)
    case other => other
  }
}
