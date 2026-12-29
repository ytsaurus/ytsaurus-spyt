package org.apache.spark.sql.execution.python

import org.apache.spark.PartitionEvaluator
import org.apache.spark.sql.catalyst.expressions.{Attribute, PythonUDF}
import org.apache.spark.sql.execution.columnar.YtColumnarTypes.patchColumnTypes
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.vectorized.ColumnarBatch

import tech.ytsaurus.spyt.patch.annotations.{Applicability, OriginClass, Subclass}

@Subclass
@OriginClass("org.apache.spark.sql.execution.python.ColumnarArrowEvalPythonEvaluatorFactory")
@Applicability(from = "4.2.0")
private[python] class ColumnarArrowEvalPythonEvaluatorFactorySpyt(
  childOutput: Seq[Attribute],
  udfs: Seq[PythonUDF],
  output: Seq[Attribute],
  outputSchema: StructType,
  batchSize: Int,
  evalType: Int,
  sessionLocalTimeZone: String,
  largeVarTypes: Boolean,
  pythonRunnerConf: Map[String, String],
  pythonMetrics: Map[String, SQLMetric],
  jobArtifactUUID: Option[String],
  sessionUUID: Option[String])
  extends ColumnarArrowEvalPythonEvaluatorFactory(
    childOutput,
    udfs,
    output,
    // Spark's row-to-column converter needs the physical types of pass-through UInt64 columns.
    patchColumnTypes(outputSchema),
    batchSize,
    evalType,
    sessionLocalTimeZone,
    largeVarTypes,
    pythonRunnerConf,
    pythonMetrics,
    jobArtifactUUID,
    sessionUUID) {

  override def createEvaluator(): PartitionEvaluator[ColumnarBatch, ColumnarBatch] = {
    ColumnarArrowEvalPythonEvaluatorFactorySpyt.evaluatorConstructor.newInstance(this)
  }
}

private[python] object ColumnarArrowEvalPythonEvaluatorFactorySpyt {

  private val factoryClass = classOf[ColumnarArrowEvalPythonEvaluatorFactory]
  private val evaluatorConstructor = Class.forName(factoryClass.getName + "$ColumnarArrowEvalPythonPartitionEvaluator")
    .asSubclass(classOf[PartitionEvaluator[ColumnarBatch, ColumnarBatch]])
    .getConstructor(factoryClass)
}
