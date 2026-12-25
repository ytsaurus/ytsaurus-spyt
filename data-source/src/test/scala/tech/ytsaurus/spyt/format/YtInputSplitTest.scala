package tech.ytsaurus.spyt.format

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression, PredicateHelper, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Implicits.TableHelper
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, PushDownUtils}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.sources._
import org.apache.spark.sql.Row
import org.apache.spark.sql.v2.{Utils => TUtils}
import tech.ytsaurus.spyt._
import tech.ytsaurus.spyt.common.utils.ExpressionTransformer.expressionToSegmentSet
import tech.ytsaurus.spyt.format.YPathUtils.RichRangeCriteria
import tech.ytsaurus.spyt.format.YtInputSplit.{getKeyFilterSegments, pushdownFiltersToYPath}
import tech.ytsaurus.spyt.wrapper.YtWrapper
import tech.ytsaurus.spyt.wrapper.table.OptimizeMode
import tech.ytsaurus.core.cypress.{RangeLimit, YPath}
import tech.ytsaurus.core.tables.{ColumnValueType, TableSchema}
import tech.ytsaurus.spyt.common.utils.Segment.Segment
import tech.ytsaurus.spyt.common.utils.{MInfinity, PInfinity, RealValue, Segment, SegmentSet}
import tech.ytsaurus.spyt.format.conf.{FilterPushdownConfig, SparkYtConfiguration, YtTableSparkSettings}
import tech.ytsaurus.spyt.test.TestRow
import tech.ytsaurus.spyt.types.UInt64Long

import java.util.{Map => JMap}
import scala.jdk.CollectionConverters._
import scala.util.Random

class YtInputSplitTest extends YtInputSplitTestBase {
  private val sqlImplicits = SparkAdapter.instance.sparkImplicits(spark)
  import sqlImplicits._

  // U+FB01 LATIN SMALL LIGATURE FI and U+1D400 MATHEMATICAL BOLD CAPITAL A, encoded in UTF-16 as 0xD835 0xDC00: UTF-16
  // orders these strings the other way than their UTF-8 bytes, which YTsaurus and Spark compare.
  private val ligature = new String(Character.toChars(0xFB01))
  private val boldLetter = new String(Character.toChars(0x1D400))

  it should "create SegmentSet from Filter" in {
    val a1 = LessThan("a", 5L)
    val a2 = GreaterThan("a", 3L)
    val b = GreaterThanOrEqual("b", 2L)

    val a1SS = expressionToSegmentSet(a1)
    val a2SS = expressionToSegmentSet(a2)
    val bSS = expressionToSegmentSet(b)
    val union = expressionToSegmentSet(Or(Or(a1, a2), b))
    val intercept = expressionToSegmentSet(And(And(a1, a2), b))
    a1SS shouldBe SegmentSet("a", Segment(MInfinity(), RealValue(5L)))
    a2SS shouldBe SegmentSet("a", Segment(RealValue(3L), PInfinity()))
    bSS shouldBe SegmentSet("b", Segment(RealValue(2L), PInfinity()))
    union shouldBe SegmentSet()
    intercept shouldBe
      SegmentSet(
        JMap.of(
          "a", Seq(Segment(RealValue(3L), RealValue(5L))),
          "b", Seq(Segment(RealValue(2L), PInfinity())),
        )
      )
  }

  it should "not change pushed filter segments when runtime filter SegmentSet is default" in {
    val pushedFilterSegments = SegmentSet(
      JMap.of(
        "a", Seq(Segment(RealValue(3L), RealValue(5L))),
        "b", Seq(Segment(RealValue(2L), PInfinity()))
      )
    )

    val runtimeFilterSegments = SegmentSet()

    SegmentSet.intercept(pushedFilterSegments, runtimeFilterSegments) shouldBe pushedFilterSegments
  }

  it should "push compatible filters" in {
    writeTableFromYson(Seq(
      """{c = 1; a = 1}"""
    ), tmpPath, TableSchema.builder()
      .setUniqueKeys(false)
      .addKey("c", ColumnValueType.INT64)
      .addKey("a", ColumnValueType.INT64)
      .build()
    )
    val df = spark.read.yt(tmpPath)

    val test = Seq(
      (
        df("a").isin(1L, 2L, 3L) && df("c") === 1L,
        Seq(
          In("a", Array(1L, 2L, 3L)),
          In("c", Array(1L))
        )
      ), (
        df("a") === 1L || df("a") === 4L || df("a") < 3L,
        Seq(
          Or(In("a", Array(4L)), LessThanOrEqual("a", 3L))
        )
      ), (
        df("a") === 1L || df("c") === 2L,
        Seq()
      )
    )

    test.foreach {
      case (input, output) =>
        val query = df.filter(input)

        val plan = query.queryExecution.optimizedPlan

        checkPushedFilters(plan, output)
    }
  }

  it should "read with pushed data filters" in {
    val data = (1L to 1000L).map(x => (x, x % 2, 0L))
    val df = data
      .toDF("a", "b", "c")
      .coalesce(2)

    df.write.sortedBy("a", "b", "c").yt(tmpPath)

    val res = spark.read.yt(tmpPath)
    val test = Seq(
      (
        (res("a") <= 50 && res("a") >= 50 - 1) && res("b") === 1L,
        data.filter { case (a, b, c) => a >= 49 && a <= 50 && b == 1 }
      ), (
        res("a") >= 77L && res("b").isin(0L) && res("c") === 0L,
        data.filter { case (a, b, c) => a >= 77 && b == 0 && c == 0 }
      ), (
        res("a") === 1L || res("b") === 2L,
        data.filter { case (a, b, c) => a == 1 || b == 2 }
      )
    )
    test.foreach {
      case (input, output) =>
        res.filter(input).collect() should contain theSameElementsAs output.map(Row.fromTuple)
    }
  }

  it should "read with pushed random range filters" in {
    val rng = new Random(0)
    val data = List.fill(1000)(rng.nextInt()).sorted
    val df = data
      .toDF("a")
      .coalesce(4)

    df.write.sortedBy("a").yt(tmpPath)

    val res = spark.read.yt(tmpPath)

    (1 to 100).foreach {
      _ =>
        val aL = rng.nextInt()
        val aH = rng.nextInt()
        val filtered = res.filter(res("a") <= aH && res("a") > aL)
        filtered.collect() should contain theSameElementsAs data
          .filter { a => a <= aH && a > aL }
          .map {
            Row(_)
          }
    }
  }

  it should "read with pushed random isin filters" in {
    val rng = new Random(0)
    val data = List.fill(1000)(rng.nextInt(100)).sorted
    val df = data
      .toDF("a")

    df.write.sortedBy("a").yt(tmpPath)

    val res = spark.read.yt(tmpPath)

    (1 to 100).foreach {
      _ =>
        val isin = (1 to 10).map(_ => rng.nextInt(100))
        res.filter(res("a").isin(isin: _*)).collect() should contain theSameElementsAs data
          .filter { a => isin.contains(a) }
          .map {
            Row(_)
          }
    }
  }

  it should "reduce number of read rows" in {
    val data = 1L to 1000L
    val df = data
      .toDF("a")
      .coalesce(2)

    df.write.sortedBy("a").yt(tmpPath)

    val res = spark.read.yt(tmpPath)
    val test = Seq(
      (res("a") <= 50, 60L),
      (res("a") >= 123L && res("a") % 2 === 0, 900L),
      (res("a") === 1L || res("a").isin(5L, 10L, 15L, 20L), 30L),
      (res("a") < 10 && res("a") > 20, 0L)
    )
    test.foreach {
      case (filter, rowLimit) =>
        val numOutputRows = getNumOutputRows(res, filter)
        numOutputRows should be <= rowLimit
    }
  }

  it should "push double filters" in {
    val rng = new Random(0)
    val data = (1L to 1000L).map(x => (x / 100).doubleValue())
      .map(x => (x, x + rng.nextDouble(), x * rng.nextDouble())).sorted
    // [0..10]
    val df = data
      .toDF("a", "b", "c")
      .coalesce(3)

    df.write.sortedBy("a", "b", "c").yt(tmpPath)

    val res = spark.read.yt(tmpPath)
    val test = Seq(
      (
        (res("a") <= 7.0 || res("a") >= 7.0) &&
          (res("b") >= 6.0 && res("b") >= 5.0) &&
          res("c") < 5.0,
        data.filter { case (a, b, c) => b >= 6.0 && c < 5.0 }
      ), (
        res("c") < 5.0,
        data.filter { case (a, b, c) => c < 5.0 }
      )
    )
    test.foreach {
      case (input, output) =>
        res.filter(input).count() shouldBe output.size
        res.filter(input).collect() should contain theSameElementsAs output.map(Row.fromTuple)
    }
  }

  it should "push string filters" in {
    val data = (10L to 98L)
      .map(x => ((x + 1).toString, x.toString, x))
    // [0..10]
    val df = data
      .toDF("a", "b", "c")
      .coalesce(3)

    df.write.sortedBy("a", "b").yt(tmpPath)

    val res = spark.read.disableArrow.yt(tmpPath)
    val test = Seq(
      (
        res("b") <= "20",
        data.filter { case (_, _, c) => c <= 20 }
      ), (
        res("a") > "10" && res("b") <= "20",
        data.filter { case (_, _, c) => c <= 20 && c >= 10 }
      )
    )
    test.foreach {
      case (input, output) =>
        res.filter(input).count() shouldBe output.size
        res.filter(input).collect() should contain theSameElementsAs output.map(Row.fromTuple)
    }
  }

  it should "read matching rows when the first sort key is a YT decimal" in {
    val amounts = Seq(7, 9).toDF("value").select(col("value").cast("decimal(9,0)").as("amount"))
    amounts.write.sortedBy("amount").option(YtTableSparkSettings.WriteTypeV3.name, value = true).yt(tmpPath)

    val seven = new java.math.BigDecimal("7")
    withConf(SparkYtConfiguration.Read.TypeV3, true) {
      val filtered = spark.read.yt(tmpPath).filter(col("amount") === seven)
      filtered.collect().toSeq shouldEqual Seq(Row(seven))
    }
  }

  it should "read rows by a string key range whose bounds UTF-16 orders the other way than YTsaurus" in {
    Seq("a", ligature, boldLetter, "z").toDF("a").write.sortedBy("a").yt(tmpPath)

    val res = spark.read.yt(tmpPath)
    val filtered = res.filter(res("a") >= ligature && res("a") <= boldLetter)

    filtered.collect().map(_.getString(0)) should contain theSameElementsAs Seq(ligature, boldLetter)
  }

  it should "not duplicate data" in {
    val data = Seq((0, 1), (1, 5), (2, 1))
    val df = data
      .toDF("a", "b")
      .coalesce(3)

    df.write.sortedBy("a", "b").yt(tmpPath)

    val res = spark.read.yt(tmpPath)
    val test = Seq(
      (res("b") === 1 || res("b") === 5, data)
    )
    test.foreach {
      case (input, output) =>
        res.filter(input).collect() should contain theSameElementsAs output.map(Row.fromTuple)
    }
  }

  it should "support null filters" in {
    val data = Seq((null, 1), (null, 7), ("0", 1), ("1", 5), ("2", 1))
    data.toDF("a", "b").write.sortedBy("a", "b").yt(tmpPath)

    val res = spark.read.yt(tmpPath)
    val test = Seq(
      (res("a").isNotNull, data.filter { case (s, _) => s != null }),
      (res("a").isNull || res("a") > "1", data.filter { case (s, _) => s == null || s > "1" }),
      (res("a") < "1", data.filter { case (s, _) => s != null && s < "1" }),
    )
    test.foreach {
      case (input, output) =>
        res.filter(input).collect() should contain theSameElementsAs output.map(Row.fromTuple)
    }
  }

  private val segmentMInfTo5 = Segment(MInfinity(), RealValue(5L))
  private val segment2To20 = Segment(RealValue(2L), RealValue(20L))
  private val segment10To30 = Segment(RealValue(10L), RealValue(30L))
  private val segment15ToPInf = Segment(RealValue(15L), PInfinity())

  private val exampleSet1 = SegmentSet(JMap.of(
    "a", Seq(segmentMInfTo5, segment15ToPInf),
    "b", Seq(segment2To20)))
  private val exampleSet2 = SegmentSet(JMap.of(
    "a", Seq(segment2To20),
    "b", Seq(segment10To30),
    "c", Seq(segment10To30)))

  it should "get key filter segments" in {
    val res1 = getKeyFilterSegments(exampleSet1, List("a", "b"), 5)
    res1 should contain theSameElementsAs Seq(
      Seq(("a", segmentMInfTo5), ("b", segment2To20)),
      Seq(("a", segment15ToPInf), ("b", segment2To20))
    )

    val res2 = getKeyFilterSegments(exampleSet2, List("c", "a"), 5)
    res2 should contain theSameElementsAs Seq(
      Seq(("c", segment10To30), ("a", segment2To20))
    )

    val res3 = getKeyFilterSegments(exampleSet2, List("z"), 5)
    res3 should contain theSameElementsAs Seq(Seq())

    val res4 = getKeyFilterSegments(exampleSet1, List("b", "a"), 1)
    res4 should contain theSameElementsAs Seq(
      Seq(("b", segment2To20), ("a", Segment(MInfinity(), PInfinity())))
    )
  }

  it should "clamp overflowing key column to a covering segment on bail-out" in {
    val scattered = SegmentSet(JMap.of(
      "a", Seq(segment2To20),
      "b", Seq(Segment(RealValue(1L), RealValue(2L)), Segment(RealValue(5L), RealValue(6L)),
        Segment(RealValue(9L), RealValue(10L)))))

    val clampedTail = getKeyFilterSegments(scattered, List("a", "b"), 2)
    clampedTail should contain theSameElementsAs Seq(
      Seq(("a", segment2To20), ("b", Segment(RealValue(1L), RealValue(10L))))
    )

    val clampedHead = getKeyFilterSegments(scattered, List("b", "a"), 2)
    clampedHead should contain theSameElementsAs Seq(
      Seq(("b", Segment(RealValue(1L), RealValue(10L))))
    )

    val unsigned = SegmentSet(JMap.of(
      "a", Seq(Segment(RealValue(UInt64Long(1L)), RealValue(UInt64Long(2L))),
        Segment(RealValue(UInt64Long(-1L)), RealValue(UInt64Long(-1L))))))
    val clampedUnsigned = getKeyFilterSegments(unsigned, List("a"), 1)
    clampedUnsigned should contain theSameElementsAs Seq(
      Seq(("a", Segment(RealValue(UInt64Long(1L)), RealValue(UInt64Long(-1L)))))
    )

    val unordered = SegmentSet(JMap.of(
      "a", Seq(Segment(RealValue(9L), RealValue(10L)), Segment(RealValue(1L), RealValue(2L)),
        Segment(RealValue(5L), RealValue(6L)))))
    val clampedUnordered = getKeyFilterSegments(unordered, List("a"), 1)
    clampedUnordered should contain theSameElementsAs Seq(
      Seq(("a", Segment(RealValue(1L), RealValue(10L))))
    )
  }

  it should "merge adjacent key segments into fewer ypath ranges" in {
    val keyColumns = List("a")
    val file = YtPartitionedFileDelegate.static("//dir/path", 2, 5, 10)
    val baseYPath = file.delegate.ypath.withColumns(keyColumns: _*)
    val consecutive: Seq[Segment] = (1L to 5L).map(x => Segment(RealValue(x), RealValue(x)))
    val segments = SegmentSet(JMap.of("a", consecutive))
    val merging = FilterPushdownConfig(enabled = true, unionEnabled = false, mergeAdjacentEnabled = true,
      ytPathCountLimit = 100)
    val plain = merging.copy(mergeAdjacentEnabled = false)

    pushdownFiltersToYPath(single = false, segments, keyColumns.map(Some(_)), merging, baseYPath)
      .getRanges.size shouldBe 1
    pushdownFiltersToYPath(single = false, segments, keyColumns.map(Some(_)), plain, baseYPath)
      .getRanges.size shouldBe 5
  }

  it should "keep a string key segment whose bounds UTF-16 orders the other way than YTsaurus" in {
    expressionToSegmentSet(And(GreaterThanOrEqual("a", ligature), LessThanOrEqual("a", boldLetter))) shouldBe
      SegmentSet("a", Segment(RealValue(ligature), RealValue(boldLetter)))
  }

  it should "order the ypath ranges of string keys as YTsaurus orders the keys" in {
    val keyColumns = List("a")
    val file = YtPartitionedFileDelegate.static("//dir/path", 2, 5, 10)
    val baseYPath = file.delegate.ypath.withColumns(keyColumns: _*)
    val segments = expressionToSegmentSet(In("a", Array(boldLetter, ligature)))
    val config = FilterPushdownConfig(
      enabled = true,
      unionEnabled = false,
      mergeAdjacentEnabled = false,
      ytPathCountLimit = 100)

    val ranges = pushdownFiltersToYPath(single = false, segments, keyColumns.map(Some(_)), config, baseYPath).getRanges

    ranges.asScala.map(_.toRange.lower.key.get(0).stringValue()) shouldBe Seq(ligature, boldLetter)
  }

  it should "get ypath" in {
    val keyColumns = List("a", "b")
    val file = YtPartitionedFileDelegate.static("//dir/path", 2, 5, 10)
    val baseYPath = file.delegate.ypath.withColumns(keyColumns: _*)
    val config = FilterPushdownConfig(enabled = true, unionEnabled = true, mergeAdjacentEnabled = true,
      ytPathCountLimit = 5)
    val exactPath =
      """<"ranges"=
        |[{"lower_limit"={"row_index"=2;"key"=[<"type"="min";>#;2;];};
        |"upper_limit"={"row_index"=5;"key"=[5;20;<"type"="max";>#;];};};
        |{"lower_limit"={"row_index"=2;"key"=[15;2;];};
        |"upper_limit"={"row_index"=5;"key"=[<"type"="max";>#;];};};];
        |"columns"=["a";"b";];>//dir/path""".stripMargin.replaceAll("\n", "")

    Seq(false, true).foreach { single =>
      pushdownFiltersToYPath(single, exampleSet1, keyColumns.map(Some(_)), config, baseYPath).toString shouldBe
        exactPath
    }

    pushdownFiltersToYPath(single = true, exampleSet1, keyColumns.map(Some(_)), config.copy(ytPathCountLimit = 1),
      baseYPath).toString shouldBe
      """<"ranges"=
        |[{"lower_limit"={"row_index"=2;"key"=[<"type"="min";>#;2;];};
        |"upper_limit"={"row_index"=5;"key"=[<"type"="max";>#;];};};];
        |"columns"=["a";"b";];>//dir/path""".stripMargin.replaceAll("\n", "")
  }

  it should "preserve an empty key range with union pushdown enabled" in {
    val baseYPath = YPath.simple("//dir/path").withRange(RangeLimit.key(), RangeLimit.key())
    val segments = expressionToSegmentSet(And(In("id", Array[Any](1L, 2L, 3L)), GreaterThan("id", 5L)))
    val config = FilterPushdownConfig(enabled = true, unionEnabled = true, mergeAdjacentEnabled = false,
      ytPathCountLimit = 100)

    val path = pushdownFiltersToYPath(single = true, segments, Seq(Some("id")), config, baseYPath,
      fromPlanning = true)
    val ranges = path.getRanges.asScala.map(_.toRange)

    ranges.map(range => (range.lower.key.asScala.toSeq, range.upper.key.asScala.toSeq)).toSeq shouldBe Seq(
      (Seq(YtInputSplit.prepareKey(PInfinity())), Seq(YtInputSplit.prepareKey(MInfinity()))))
  }

  it should "preserve disjoint key ranges with union pushdown until the path count limit is exceeded" in {
    val baseYPath = YPath.simple("//dir/path").withRange(RangeLimit.key(), RangeLimit.key())
    val values = Seq(2200000L, 13200000L, 26400000L, 39600000L)
    val segments = expressionToSegmentSet(In("value", values.toArray[Any]))
    val config = FilterPushdownConfig(enabled = true, unionEnabled = true, mergeAdjacentEnabled = false,
      ytPathCountLimit = values.size)
    val keyNodes = values.map(value => YtInputSplit.prepareKey(RealValue(value)))
    val maxKey = YtInputSplit.prepareKey(PInfinity())

    def rangeBounds(path: YPath) = path.getRanges.asScala.map { criteria =>
      val range = criteria.toRange
      (range.lower.key.asScala.toSeq, range.upper.key.asScala.toSeq)
    }.toSeq

    val coveringPath = pushdownFiltersToYPath(single = true, segments, Seq(Some("value")),
      config.copy(ytPathCountLimit = values.size - 1), baseYPath, fromPlanning = true)
    rangeBounds(coveringPath) shouldBe Seq((Seq(keyNodes.head), Seq(keyNodes.last, maxKey)))

    val exactPath = pushdownFiltersToYPath(single = true, segments, Seq(Some("value")), config, baseYPath,
      fromPlanning = true)
    rangeBounds(exactPath) shouldBe keyNodes.map(key => (Seq(key), Seq(key, maxKey)))
  }

  private val atomicSchema = TableSchema.builder()
    .setUniqueKeys(false)
    .addKey("a", ColumnValueType.INT64)
    .addKey("b", ColumnValueType.STRING)
    .addValue("c", ColumnValueType.DOUBLE)
    .build()

  it should "read directory" in {
    YtWrapper.createDir(tmpPath)
    val table1 = s"$tmpPath/t1"
    val table2 = s"$tmpPath/t2"
    writeTableFromYson(Seq(
      """{a = 1; b = "a"; c = 0.3}""",
      """{a = 2; b = "b"; c = 0.5}"""
    ), table1, atomicSchema)
    writeTableFromYson(Seq(
      """{a = 3; b = "c"; c = 0.1}"""
    ), table2, atomicSchema)

    val df = spark.read.yt(tmpPath)

    val query = df.filter(col("a") >= 2)

    val plan = query.queryExecution.optimizedPlan

    checkPushedFilters(plan, Seq(GreaterThanOrEqual("a", 2L)))

    query.collect() should contain theSameElementsAs Seq(
      Row(2, "b", 0.5),
      Row(3, "c", 0.1)
    )
  }

  it should "support vectorized reader" in {
    val data = 1L to 10000L
    val df = data
      .toDF("a")

    df.write.sortedBy("a").optimizeFor(OptimizeMode.Scan).yt(tmpPath)

    spark.read.enableArrow.yt(tmpPath)
      .filter(col("a") === 0)
      .count() shouldBe 0

    spark.read.enableArrow.yt(tmpPath)
      .filter(col("a") === 2)
      .count() shouldBe 1
  }

  it should "read filtered dynamic tables" in {
    val data = (1L to 1000L).map(x => (x / 10, x % 10, 0.toString))
    prepareTestTable(tmpPath,
      data.map { case (a, b, c) => TestRow(a, b, c) }, Seq(Seq(), Seq(6, 0), Seq(7, 0), Seq(50), Seq(80, 0)))

    val res = spark.read.option("enable_inconsistent_read", "true").yt(tmpPath)
    val test = Seq(
      (
        (res("a") <= 50 && res("a") >= 50 - 1) && res("b") === 1L,
        data.filter { case (a, b, c) => a >= 49 && a <= 50 && b == 1 }
      ), (
        res("a") >= 77L && res("b").isin(0L) && res("c") === "0",
        data.filter { case (a, b, c) => a >= 77 && b == 0 && c == "0" }
      ), (
        res("a") === 1L || res("b") === 2L,
        data.filter { case (a, b, c) => a == 1 || b == 2 }
      ), (
        res("b") === 1L || res("b") === 0,
        data.filter { case (a, b, c) => b == 1 || b == 0 }
      ), (
        res("a") < 10 || res("a") > 20,
        data.filter { case (a, b, c) => a < 10 || a > 20 }
      ), (
        res("a") < 10 && res("a") > 20,
        data.filter { case (a, b, c) => a < 10 && a > 20 }
      ), (
        res("a") < 50 && res("c") < "1",
        data.filter { case (a, b, c) => a < 50 && c < "1" }
      ), (
        res("c") === "0",
        data.filter { case (a, b, c) => c == "0" }
      ), (
        res("a") <= 6,
        data.filter { case (a, b, c) => a <= 6 }
      ), (
        res("a") === 6,
        data.filter { case (a, b, c) => a == 6 }
      )
    )
    test.foreach {
      case (input, output) =>
        res.filter(input).count() shouldBe output.size
        res.filter(input).collect() should contain theSameElementsAs output.map(Row.fromTuple)
    }
  }

  private def checkPushedFilters(plan: LogicalPlan, expected: Seq[Filter]) = {
    val (actualFilters, expectedFilters) = (plan collectFirst {
      case org.apache.spark.sql.catalyst.plans.logical.Filter(condition, relation: DataSourceV2Relation) =>
        val scanBuilder = relation.table.asReadable.newScanBuilder(relation.options)

        val filters = predicateHelper.splitConditions(condition)

        val normalizedFilters = filters.map { e =>
          e transform {
            case a: AttributeReference =>
              a.withName( relation.output.find(_.semanticEquals(a)).getOrElse(a).name)
          }
        }
        val (_, normalizedFiltersWithoutSubquery) = normalizedFilters.partition(SubqueryExpression.hasSubquery)

        val filtersOrPredicates = SparkAdapter.instance.pushFilters(scanBuilder, normalizedFiltersWithoutSubquery)
        filtersOrPredicates match {
          case Left(filters) => (filters, expected)
          case Right(predicates) => (predicates, expected.map(TUtils.filterToPredicate))
        }
    }).getOrElse(Nil -> Nil)

    actualFilters should contain theSameElementsAs expectedFilters
  }

  private object predicateHelper extends PredicateHelper {
    def splitConditions(condition: Expression): Seq[Expression] = {
      splitConjunctivePredicates(condition)
    }
  }
}

