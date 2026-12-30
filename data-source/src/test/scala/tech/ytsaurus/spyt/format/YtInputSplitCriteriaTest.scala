package tech.ytsaurus.spyt.format

import org.apache.spark.sql.sources.{And, EqualTo, In}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import tech.ytsaurus.spyt.common.utils.ExpressionTransformer.expressionToSegmentSet
import tech.ytsaurus.spyt.common.utils.{MInfinity, PInfinity, RealValue, TuplePoint, TupleSegment}
import tech.ytsaurus.spyt.format.conf.FilterPushdownConfig

class YtInputSplitCriteriaTest extends AnyFlatSpec with Matchers {

  private val keys = Seq(Some("day_id"), Some("item_id"))
  private val pushdown = FilterPushdownConfig(
    enabled = true,
    unionEnabled = false,
    mergeAdjacentEnabled = true,
    ytPathCountLimit = 100)

  Seq(false, true).foreach { mergeAdjacentEnabled =>
    "getCriteriaSeq" should s"keep exact composite keys for adjacent days with mergeAdjacent=$mergeAdjacentEnabled" in {
      val days = Seq(1L, 2L, 3L, 4L)
      val filters = expressionToSegmentSet(And(In("day_id", days.toArray[Any]), EqualTo("item_id", 42L)))
      val config = pushdown.copy(mergeAdjacentEnabled = mergeAdjacentEnabled)
      val ranges = YtInputSplit.getCriteriaSeq(single = false, filters, keys, config)

      val expected = days.map { day =>
        val key = Seq(RealValue(day), RealValue(42L))
        TupleSegment(TuplePoint(key), TuplePoint(key :+ PInfinity()))
      }
      ranges should contain theSameElementsAs expected
    }
  }

  it should "merge adjacent days when the item key is unrestricted" in {
    val filters = expressionToSegmentSet(In("day_id", Array(1L, 2L)))

    val ranges = YtInputSplit.getCriteriaSeq(single = false, filters, keys, pushdown)

    val lower = TuplePoint(Seq(RealValue(1L), MInfinity()))
    val upper = TuplePoint(Seq(RealValue(2L), PInfinity(), PInfinity()))
    ranges shouldBe Seq(TupleSegment(lower, upper))
  }

  Seq(Some("shop_id"), None).foreach { shopKey =>
    it should s"merge adjacent days across an unrestricted intermediate key $shopKey" in {
      val tableKeys = Seq(Some("day_id"), shopKey, Some("item_id"))
      val filters = expressionToSegmentSet(And(In("day_id", Array(1L, 2L)), EqualTo("item_id", 42L)))

      val ranges = YtInputSplit.getCriteriaSeq(single = false, filters, tableKeys, pushdown)

      val lower = TuplePoint(Seq(RealValue(1L), MInfinity(), MInfinity()))
      val upper = TuplePoint(Seq(RealValue(2L), PInfinity(), PInfinity(), PInfinity()))
      ranges shouldBe Seq(TupleSegment(lower, upper))
    }
  }

  it should "keep adjacent days separate when the intermediate shop key is fixed" in {
    val tableKeys = Seq(Some("day_id"), Some("shop_id"), Some("item_id"))
    val shopsAndItems = And(EqualTo("shop_id", 10L), EqualTo("item_id", 42L))
    val filters = expressionToSegmentSet(And(In("day_id", Array(1L, 2L)), shopsAndItems))

    val ranges = YtInputSplit.getCriteriaSeq(single = false, filters, tableKeys, pushdown)

    val expected = Seq(1L, 2L).map { day =>
      val key = Seq(RealValue(day), RealValue(10L), RealValue(42L))
      TupleSegment(TuplePoint(key), TuplePoint(key :+ PInfinity()))
    }
    ranges should contain theSameElementsAs expected
  }

  it should "merge adjacent shops but keep days separate when only two ranges fit" in {
    val tableKeys = Seq(Some("day_id"), Some("shop_id"), Some("item_id"))
    val shopsAndItems = And(In("shop_id", Array(10L, 11L)), EqualTo("item_id", 42L))
    val filters = expressionToSegmentSet(And(In("day_id", Array(1L, 2L)), shopsAndItems))
    val config = pushdown.copy(ytPathCountLimit = 2)

    val ranges = YtInputSplit.getCriteriaSeq(single = false, filters, tableKeys, config)

    val expected = Seq(1L, 2L).map { day =>
      val lower = TuplePoint(Seq(RealValue(day), RealValue(10L), RealValue(42L)))
      val upper = TuplePoint(Seq(RealValue(day), RealValue(11L), RealValue(42L), PInfinity()))
      TupleSegment(lower, upper)
    }
    ranges should contain theSameElementsAs expected
  }

  it should "merge adjacent suffixes before checking the range limit" in {
    val filters = expressionToSegmentSet(And(In("day_id", Array(1L, 2L)), In("item_id", Array(42L, 43L))))
    val config = pushdown.copy(ytPathCountLimit = 2)

    val ranges = YtInputSplit.getCriteriaSeq(single = false, filters, keys, config)

    val expected = Seq(1L, 2L).map { day =>
      val lower = TuplePoint(Seq(RealValue(day), RealValue(42L)))
      val upper = TuplePoint(Seq(RealValue(day), RealValue(43L), PInfinity()))
      TupleSegment(lower, upper)
    }
    ranges should contain theSameElementsAs expected
  }

  it should "keep adjacent days separate when nonadjacent items exceed the range limit" in {
    val filters = expressionToSegmentSet(And(In("day_id", Array(1L, 2L)), In("item_id", Array(40L, 42L, 44L))))
    val config = pushdown.copy(ytPathCountLimit = 2)

    val ranges = YtInputSplit.getCriteriaSeq(single = false, filters, keys, config)

    val expected = Seq(1L, 2L).map { day =>
      val lower = TuplePoint(Seq(RealValue(day), RealValue(40L)))
      val upper = TuplePoint(Seq(RealValue(day), RealValue(44L), PInfinity()))
      TupleSegment(lower, upper)
    }
    ranges should contain theSameElementsAs expected
  }

  it should "merge adjacent prefixes when exact ranges exceed the limit" in {
    val filters = expressionToSegmentSet(And(In("day_id", Array(1L, 2L)), EqualTo("item_id", 42L)))
    val config = pushdown.copy(ytPathCountLimit = 1)

    val ranges = YtInputSplit.getCriteriaSeq(single = false, filters, keys, config)

    val lower = TuplePoint(Seq(RealValue(1L), RealValue(42L)))
    val upper = TuplePoint(Seq(RealValue(2L), RealValue(42L), PInfinity()))
    ranges shouldBe Seq(TupleSegment(lower, upper))
  }
}
