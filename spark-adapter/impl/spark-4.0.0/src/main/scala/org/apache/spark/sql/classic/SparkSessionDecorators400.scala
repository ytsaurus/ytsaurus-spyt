package org.apache.spark.sql.classic

import tech.ytsaurus.spyt.adapter.StorageSupport
import tech.ytsaurus.spyt.patch.annotations.{Applicability, Decorate, DecoratedMethod, OriginClass}

@Decorate
@OriginClass("org.apache.spark.sql.classic.SparkSession")
@Applicability(from = "4.0.0")
class SparkSessionDecorators400 {

  @DecoratedMethod
  def newSession(): SparkSession = {
    val spark = __newSession()
    // Connect creates sessions here, bypassing the builder's extra optimizer registration.
    StorageSupport.instance.registerExtraOptimizations(spark)
    spark
  }

  def __newSession(): SparkSession = ???
}
