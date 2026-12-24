package tech.ytsaurus.spyt.format.types

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf.{CODEGEN_FACTORY_MODE, WHOLESTAGE_CODEGEN_ENABLED}
import org.apache.spark.sql.types.{DecimalType, LongType, Metadata, StringType, StructField}
import org.apache.spark.sql.spyt.types.UInt64Support.{fromStringUdf, toStringUdf}
import org.apache.spark.sql.spyt.types.UInt64Type
import org.apache.spark.storage.StorageLevel
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import tech.ytsaurus.spyt._
import tech.ytsaurus.spyt.test.{LocalSpark, TestUtils, TmpDir}
import tech.ytsaurus.core.tables.{ColumnValueType, TableSchema}
import tech.ytsaurus.spyt.format.conf.SparkYtConfiguration
import tech.ytsaurus.spyt.types.UInt64Long
import tech.ytsaurus.spyt.wrapper.YtWrapper
import tech.ytsaurus.typeinfo.TiType

class UInt64Test extends AnyFlatSpec with Matchers with LocalSpark with TmpDir with TestUtils {
  behavior of "YtDataSource"

  private val sqlImplicits = SparkAdapter.instance.sparkImplicits(spark)
  import sqlImplicits._

  private def createSampleTable(): Unit = {
    val tableSchema = TableSchema.builder()
      .addValue("id", ColumnValueType.UINT64)
      .addValue("value", ColumnValueType.STRING)
      .build()

    writeTableFromYson(Seq(
      """{id = 1u; value = "value 1"}""",
      """{id = 2u; value = "value 2"}""",
      """{id = 3u; value = "value 3"}""",
      """{id = 9223372036854775816u; value = "value 4"}""",
      """{id = 9223372036854775813u; value = "value 5"}""",
      """{id = 18446744073709551615u; value = "value 6"}""" // 2^64 - 1
    ), tmpPath, tableSchema)
  }

  private def readTestTemplate(dfTransformer: DataFrame => DataFrame): Unit = {
    createSampleTable()

    val df = dfTransformer(spark.read.yt(tmpPath))
    df.schema.fields.map(_.copy(metadata = Metadata.empty)) should contain theSameElementsInOrderAs Seq(
      StructField("id", UInt64Type),
      StructField("value", StringType)
    )
    df.select("id").as[UInt64Long].collect() should contain theSameElementsAs Seq(
      UInt64Long(1L), UInt64Long(2L), UInt64Long(3L), UInt64Long("9223372036854775813"),
      UInt64Long("9223372036854775816"), UInt64Long("18446744073709551615")
    )
  }

  it should "read a table with uint64 column" in {
    readTestTemplate(identity)
  }

  it should "work correctly with caching dataframes containing uint64 columns" in {
    readTestTemplate(_.cache())
  }

  private val storageLevels = List("NONE", "DISK_ONLY", "DISK_ONLY_2", "DISK_ONLY_3", "MEMORY_ONLY", "MEMORY_ONLY_2",
    "MEMORY_ONLY_SER", "MEMORY_ONLY_SER_2", "MEMORY_AND_DISK", "MEMORY_AND_DISK_2", "MEMORY_AND_DISK_SER",
    "MEMORY_AND_DISK_SER_2", "OFF_HEAP")

  storageLevels.foreach { storageLevel =>
    it should s"work correctly with persisting dataframes containing uint64 columns using $storageLevel StorageLevel" in {
      readTestTemplate(_.persist(StorageLevel.fromString(storageLevel)))
    }
  }

  it should "correctly call show method for dataframe with uint64 columns" in {
    createSampleTable()

    val df = spark.read.yt(tmpPath)

    val result = SparkAdapter.instance.dfShowString(df, 6, 20)
    val expected =
      """|+--------------------+-------+
         ||                  id|  value|
         |+--------------------+-------+
         ||                   1|value 1|
         ||                   2|value 2|
         ||                   3|value 3|
         || 9223372036854775816|value 4|
         || 9223372036854775813|value 5|
         ||18446744073709551615|value 6|
         |+--------------------+-------+
         |""".stripMargin

    result shouldEqual expected
  }

  it should "filter values by uint64 column" in {
    createSampleTable()

    val result = spark.read.yt(tmpPath).where($"id" >= 3L).select("id").collect()

    result should contain theSameElementsAs Seq(
      Row(UInt64Long(3L)),
      Row(UInt64Long("9223372036854775813")),
      Row(UInt64Long("9223372036854775816")),
      Row(UInt64Long("18446744073709551615"))
    )
  }

  it should "write to a table with uint64 column" in {
    val df = Seq(
      UInt64Long(1L), UInt64Long(2L), UInt64Long(3L), UInt64Long("9223372036854775813"),
      UInt64Long("9223372036854775816"), UInt64Long("18446744073709551615")
    ).toDF("a")
    df.write.yt(tmpPath)

    val schema = TableSchema.fromYTree(YtWrapper.attribute(tmpPath, "schema"))
    schema.getColumnNames should contain theSameElementsAs Seq("a")
    schema.getColumnNames should have size 1
    schema.getColumnType(0) shouldEqual ColumnValueType.UINT64

    val data = readTableAsYson(tmpPath).map(_.asMap().get("a").longValue())
    val expected = Seq(1L, 2L, 3L, java.lang.Long.parseUnsignedLong("9223372036854775813"),
      java.lang.Long.parseUnsignedLong("9223372036854775816"), java.lang.Long.parseUnsignedLong("18446744073709551615"))

    data should contain theSameElementsAs expected
  }

  it should "cast UInt64Long to Long" in {
    import org.apache.spark.sql.functions._
    val df = Seq(UInt64Long(1L), UInt64Long(2L), null,
      UInt64Long("9223372036854775816"), UInt64Long("18446744073709551615"))
      .toDF("a").withColumn("a", col("a").cast(LongType))

    df.select("a").collect() should contain theSameElementsAs Seq(
      Row(1L), Row(2L), Row(null), Row(-9223372036854775800L), Row(-1L)
    )
  }

  it should "cast Long to UInt64Long" in {
    import org.apache.spark.sql.functions._
    val df = Seq(Some(1L), Some(2L), None, Some(-1L))
      .toDF("a").withColumn("a", col("a").cast(UInt64Type))

    df.select("a").collect() should contain theSameElementsAs Seq(
      Row(UInt64Long(1L)), Row(UInt64Long(2L)), Row(null), Row(UInt64Long("18446744073709551615"))
    )
  }

  it should "cast UInt64Long to String" in {
    import org.apache.spark.sql.functions._
    val df = Seq(UInt64Long(1L), UInt64Long(2L), null,
      UInt64Long("9223372036854775816"), UInt64Long("18446744073709551615"))
      .toDF("a").withColumn("a", toStringUdf(col("a")))

    df.select("a").collect() should contain theSameElementsAs Seq(
      Row("1"), Row("2"), Row(null), Row("9223372036854775816"), Row("18446744073709551615")
    )
  }

  it should "cast String to UInt64Long" in {
    import org.apache.spark.sql.functions._
    val df = Seq("1", "2", null, "9223372036854775816", "18446744073709551615")
      .toDF("a").withColumn("a", fromStringUdf(col("a")))

    df.select("a").collect() should contain theSameElementsAs Seq(
      Row(UInt64Long(1L)), Row(UInt64Long(2L)), Row(null),
      Row(UInt64Long("9223372036854775816")), Row(UInt64Long("18446744073709551615"))
    )
  }

  it should "read UInt64Long" in {
    writeTableFromYson(Seq(
      """{a = 1}""",
      """{a = 2}""",
      """{a = #}"""
    ), tmpPath, TableSchema.builder()
      .setUniqueKeys(false)
      .addValue("a", ColumnValueType.UINT64)
      .build()
    )

    val res = spark.read.yt(tmpPath)
    res.select("a").collect() should contain theSameElementsAs Seq(
      Row(UInt64Long(1L)), Row(UInt64Long(2L)), Row(null)
    )
  }

  it should "write UInt64Long" in {
    Seq(UInt64Long(1L), UInt64Long(2L), null)
      .toDF("a").write.yt(tmpPath)

    val res = spark.read.yt(tmpPath)
    res.select("a").collect() should contain theSameElementsAs Seq(
      Row(UInt64Long(1L)), Row(UInt64Long(2L)), Row(null)
    )
  }

  it should "group by uint64 column" in {
    Seq(UInt64Long(1L), UInt64Long(2L), UInt64Long(2L), UInt64Long(2L), UInt64Long(3L), UInt64Long(1L))
      .toDF("a").write.yt(tmpPath)

    val df = spark.read.yt(tmpPath)

    val res = df.groupBy("a").count().collect()
    res should contain theSameElementsAs Seq(
      Row(UInt64Long(1L), 2L),
      Row(UInt64Long(2L), 3L),
      Row(UInt64Long(3L), 1L)
    )
  }

  it should "support ObjectHashAggregation" in {
    val dataset = Seq(
      (UInt64Long(0), Seq.empty[UInt64Long]),
      (UInt64Long(1), Seq(UInt64Long(1), UInt64Long(1))),
      (UInt64Long(0), Seq(UInt64Long(2), UInt64Long(2)))).toDF("id", "nums")
    val q = dataset.groupBy("id").agg(collect_list("nums"))

    q.collect() should contain theSameElementsAs Seq(
      Row(UInt64Long(0), Seq(Seq.empty[UInt64Long], Seq(UInt64Long(2), UInt64Long(2)))),
      Row(UInt64Long(1), Seq(Seq(UInt64Long(1), UInt64Long(1))))
    )
  }

  it should "support fallback to sort for ObjectHashAggregation and compile without error" in {
    val dataset = (0 until 1000 map (i => (UInt64Long(i), 0 to i map(UInt64Long(_))))).toDF("id", "nums")
    val q = dataset.groupBy("id").agg(collect_list("nums"))
    q.collect()
  }

  it should "sort by uint64 column" in {
    val data = Seq(UInt64Long("9223372036854775813"),
      UInt64Long(0L), UInt64Long(1L), UInt64Long("9223372036854775816"))
    val sortedData = Seq(UInt64Long(0L), UInt64Long(1L), UInt64Long("9223372036854775813"),
      UInt64Long("9223372036854775816"))
    data.toDF("a").write.yt(tmpPath)

    val df = spark.read.yt(tmpPath)
    val res = df.sort("a").collect()
    res shouldBe sortedData.map(Row(_))
  }

  it should "write and read big uint64" in {
    val df = Seq(UInt64Long(1L), UInt64Long("9223372036854775816"), UInt64Long("9223372036854775813"), null)
      .toDF("a")

    val res = df
      .withColumn("a", $"a".cast(LongType))
      .withColumn("a", $"a" + 1)
      .withColumn("a", $"a".cast(UInt64Type))

    res.collect() should contain theSameElementsAs Seq(
      Row(UInt64Long(2L)),
      Row(UInt64Long("9223372036854775817")),
      Row(UInt64Long("9223372036854775814")),
      Row(null)
    )
  }

  it should "join dataframes by uint64 column" in {
    val df1 = Seq(UInt64Long(1L) -> "a1", UInt64Long(2L) -> "b1").toDF("a", "b")
    val df2 = Seq(UInt64Long(1L) -> "a2", UInt64Long(2L) -> "b2", UInt64Long(3L) -> "c2").toDF("a", "c")

    df1.join(df2, Seq("a"), "outer").collect() should contain theSameElementsAs Seq(
      Row(UInt64Long(1L), "a1", "a2"),
      Row(UInt64Long(2L), "b1", "b2"),
      Row(UInt64Long(3L), null, "c2")
    )
  }

  it should "join dataframes by uint64 column when casted from other type" in {
    val df1 = Seq("1" -> "a1", "2" -> "b1").toDF("a", "b")
    val df2 = Seq(UInt64Long(1L) -> "a2", UInt64Long(2L) -> "b2", UInt64Long(3L) -> "c2").toDF("a", "c")

    val result = df2.join(df1, Seq("a"), "outer")
    result.select($"a".cast(StringType), $"c", $"b").collect() should contain theSameElementsAs Seq(
      Row("1", "a2", "a1"),
      Row("2", "b2", "b1"),
      Row("3", "c2", null)
    )
  }

  it should "execute SortAggregate on dataframe with uint64 column" in {
    val data = Seq(
      (UInt64Long(1L), "a", 1),
      (UInt64Long(2L), "b", 1),
      (UInt64Long(3L), "c", 1)
    )
    data.toDF("a", "b", "c").write.yt(tmpPath)

    val res = withConf(org.apache.spark.sql.internal.SQLConf.USE_OBJECT_HASH_AGG, "false") {
      spark.read.yt(tmpPath).dropDuplicates("c").collect()
    }

    res.length shouldEqual 1
    res should contain oneElementOf Seq(
      Row(UInt64Long(1L), "a", 1),
      Row(UInt64Long(2L), "b", 1),
      Row(UInt64Long(3L), "c", 1)
    )
  }

  private def createDecimalBoundaryTable(): Unit = {
    val tableSchema = TableSchema.builder().addValue("id", ColumnValueType.UINT64).build()
    writeTableFromYson(Seq(
      "{id = 0u}",
      "{id = 9223372036854775807u}",
      "{id = 9223372036854775808u}",
      "{id = 18446744073709551615u}",
      "{id = #}"
    ), tmpPath, tableSchema)
  }

  private def decimal(value: String): java.math.BigDecimal = new java.math.BigDecimal(value)

  private val noCodegenConf = Map(
    WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
    CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.NO_CODEGEN.toString
  )

  private def createUInt64KeyTable(rows: Seq[String]): Unit = {
    val tableSchema = TableSchema.builder()
      .addValue("id", ColumnValueType.INT64)
      .addValue("key", ColumnValueType.UINT64)
      .build()

    writeTableFromYson(rows, tmpPath, tableSchema)
  }

  it should "use unsigned ordering for min_by with code generation" in {
    createUInt64KeyTable(Seq(
      "{id = 1; key = 1u}",
      "{id = 2; key = 9223372036854775808u}",
      "{id = 3; key = 2u}"
    ))

    val result = withConfs(Map(
      WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
      CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.FALLBACK.toString
    )) {
      // Feed the high-bit key between the two low keys in the same aggregation partition.
      spark.read.yt(tmpPath).coalesce(1).sortWithinPartitions("id")
        .agg(min_by(col("id"), col("key"))).collect()
    }

    result shouldBe Array(Row(1L))
  }

  it should "aggregate a uint64 min_by key without code generation" in {
    createUInt64KeyTable(Seq("{id = 0; key = 0u}"))

    val result = withConfs(noCodegenConf) {
      spark.read.yt(tmpPath).agg(min_by(col("id"), col("key"))).collect()
    }

    result shouldBe Array(Row(0L))
  }

  it should "sort uint64 keys in unsigned order without code generation" in {
    createUInt64KeyTable(Seq(
      "{id = 0; key = 0u}",
      "{id = 1; key = 18446744073709551615u}"
    ))

    val result = withConfs(noCodegenConf) {
      spark.read.yt(tmpPath).orderBy("key").select("id").collect()
    }

    result shouldBe Array(Row(0L), Row(1L))
  }

  it should "compare uint64 keys as unsigned values without code generation" in {
    val tableSchema = TableSchema.builder()
      .addValue("id", ColumnValueType.INT64)
      .addValue("key", ColumnValueType.UINT64)
      .addValue("zero", ColumnValueType.UINT64)
      .build()

    writeTableFromYson(Seq(
      "{id = 0; key = 0u; zero = 0u}",
      "{id = 1; key = 18446744073709551615u; zero = 0u}"
    ), tmpPath, tableSchema)

    val result = withConfs(noCodegenConf) {
      spark.read.yt(tmpPath).select(col("id"), col("key") > col("zero")).collect()
    }

    result should contain theSameElementsAs Seq(Row(0L, false), Row(1L, true))
  }

  private val evaluationModes = Seq(
    "code generation" -> Map.empty[String, String],
    "interpreted evaluation" -> noCodegenConf
  )

  evaluationModes.foreach { case (mode, conf) =>
    it should s"cast uint64 to decimal using $mode" in {
      createDecimalBoundaryTable()

      val res = withConfs(conf) {
        spark.read.yt(tmpPath).select(
          col("id").cast(DecimalType(20, 0)),
          col("id").cast(DecimalType(22, 2)),
          col("id").cast(DecimalType(19, 0))
        ).collect()
      }

      res should contain theSameElementsAs Seq(
        Row(decimal("0"), decimal("0.00"), decimal("0")),
        Row(decimal("9223372036854775807"), decimal("9223372036854775807.00"), decimal("9223372036854775807")),
        Row(decimal("9223372036854775808"), decimal("9223372036854775808.00"), decimal("9223372036854775808")),
        Row(decimal("18446744073709551615"), decimal("18446744073709551615.00"), null),
        Row(null, null, null)
      )
    }
  }

  it should "cast required uint64 column to decimal" in {
    val tableSchema = TableSchema.builder().addValue("id", TiType.uint64()).build()
    writeTableFromYson(Seq("{id = 0u}", "{id = 18446744073709551615u}"), tmpPath, tableSchema)

    withConf(SparkYtConfiguration.Schema.ForcingNullableIfNoMetadata, false) {
      val df = spark.read.yt(tmpPath).select(
        col("id").cast(DecimalType(20, 0)),
        col("id").cast(DecimalType(19, 0))
      )

      df.schema.map(_.nullable) shouldBe Seq(false, true)
      df.collect() should contain theSameElementsAs Seq(
        Row(decimal("0"), decimal("0")),
        Row(decimal("18446744073709551615"), null)
      )
    }
  }

  it should "filter by uint64 column cast to decimal" in {
    createDecimalBoundaryTable()

    val res = spark.read.yt(tmpPath)
      .where(col("id").cast(DecimalType(20, 0)) > lit(decimal("9223372036854775807")))
      .collect()

    res should contain theSameElementsAs Seq(
      Row(UInt64Long("9223372036854775808")), Row(UInt64Long("18446744073709551615"))
    )
  }

  it should "filter by uint64 column cast to decimal with literals outside of uint64 range" in {
    createDecimalBoundaryTable()

    val df = spark.read.yt(tmpPath)
    val exactDecimal = col("id").cast(DecimalType(20, 0))

    df.where(exactDecimal > lit(decimal("-1"))).count() shouldBe 4
    df.where(exactDecimal < lit(decimal("18446744073709551616"))).count() shouldBe 4
    df.where(exactDecimal === lit(decimal("-1"))).count() shouldBe 0
  }
}
