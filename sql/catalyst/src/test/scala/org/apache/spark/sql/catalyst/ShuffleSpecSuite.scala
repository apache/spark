/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.catalyst

import org.apache.logging.log4j.Level

import org.apache.spark.{SparkFunSuite, SparkUnsupportedOperationException}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, DirectShufflePartitionID, Expression, GetStructField, TransformExpression}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.connector.catalog.functions.{FlipLowBitFunction, Reducer, ReducibleFunction, ScalarFunction}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, IntegerType, LongType, StructType}

class ShuffleSpecSuite extends SparkFunSuite with SQLHelper {
  private val passThrough_a_10 = ShufflePartitionIdPassThrough(DirectShufflePartitionID($"a"), 10)
  private val passThrough_b_10 = ShufflePartitionIdPassThrough(DirectShufflePartitionID($"b"), 10)
  private val passThrough_c_10 = ShufflePartitionIdPassThrough(DirectShufflePartitionID($"c"), 10)

  /**
   * A bucket-like reducible function: like the built-in `bucket`, a pair of the same function with
   * coarser/finer bucket counts is compatible (a reducer exists) but not the same function. Local
   * to the suite because catalyst has no BucketFunction.
   */
  private class FakeBucket extends ScalarFunction[java.lang.Long]
      with ReducibleFunction[java.lang.Long, java.lang.Long] {
    override def inputTypes(): Array[DataType] = Array(LongType)
    override def resultType(): DataType = LongType
    override def name(): String = "test.fakeBucket"
    override def canonicalName(): String = name()
    override def produceResult(input: InternalRow): java.lang.Long = input.getLong(0)
    override def reducer(
        thisNumBuckets: Int,
        other: ReducibleFunction[_, _],
        otherNumBuckets: Int): Reducer[java.lang.Long, java.lang.Long] =
      if (other.isInstanceOf[FakeBucket] && thisNumBuckets != otherNumBuckets &&
          thisNumBuckets % otherNumBuckets == 0) {
        new Reducer[java.lang.Long, java.lang.Long] {
          override def reduce(v: java.lang.Long): java.lang.Long = v % otherNumBuckets
          override def resultType(): DataType = LongType
        }
      } else {
        null
      }
  }

  /** A bound function with a stable canonical name, enough to build a `TransformExpression`. */
  private object TestBucketFunction extends ScalarFunction[Int] {
    override def inputTypes(): Array[DataType] = Array(IntegerType)
    override def resultType(): DataType = IntegerType
    override def name(): String = "bucket"
    override def canonicalName(): String = "test.bucket"
  }

  /**
   * A non-bucket reducible function: it implements only the one-argument overload, which the
   * `ReducibleFunction` contract assigns to every other function. Local to the suite for the same
   * reason as `FakeBucket`.
   */
  private class FakeDays extends ScalarFunction[java.lang.Long]
      with ReducibleFunction[java.lang.Long, java.lang.Long] {
    override def inputTypes(): Array[DataType] = Array(LongType)
    override def resultType(): DataType = LongType
    override def name(): String = "test.fakeDays"
    override def canonicalName(): String = name()
    override def produceResult(input: InternalRow): java.lang.Long = input.getLong(0)
    override def reducer(other: ReducibleFunction[_, _]): Reducer[java.lang.Long, java.lang.Long] =
      null
  }

  test("SPARK-62742: a bucket transform has no reducer onto a plain function") {
    val a = $"a".long
    val bucket = TransformExpression(new FakeBucket, Seq(a), Some(4))
    val days = TransformExpression(new FakeDays, Seq(a), None)
    // One side carries a bucket count and the other does not, so the dispatch asks the
    // one-argument overload of the bucket function, which its contract leaves unimplemented.
    assert(!bucket.isCompatible(days))
    assert(!days.isCompatible(bucket))
    assert(bucket.reducers(days).isEmpty)
    assert(days.reducers(bucket).isEmpty)

    // The count lives on the transform, so a plain function carrying one is the same class. Both
    // sides then carry a count, and the dispatch asks the bucket overload, which a plain function
    // does not implement. That is also no reducer, not a failed lookup.
    val counted = TransformExpression(new FakeDays, Seq(a), Some(8))
    assert(!bucket.isCompatible(counted))
    assert(!counted.isCompatible(bucket))
    assert(bucket.reducers(counted).isEmpty)
    assert(counted.reducers(bucket).isEmpty)

    // The same function on both sides with no count on either side: a lookup in one direction
    // asks the one-argument overload, which the bucket function does not implement.
    val unbucketed = TransformExpression(new FakeBucket, Seq(a), None)
    assert(unbucketed.reducers(unbucketed).isEmpty)
  }

  /**
   * A bucket-like reducible function that reduces from the finer side onto the greatest common
   * divisor of the two bucket counts, and implements no reducer from the coarser side. That reduce
   * is two-sided when neither count divides the other, as for 12 and 8. Local to the suite for the
   * same reason as `FakeBucket`.
   */
  private class FinerSideBucket extends ScalarFunction[java.lang.Long]
      with ReducibleFunction[java.lang.Long, java.lang.Long] {
    override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
    override def resultType(): DataType = LongType
    override def name(): String = "test.finerSideBucket"
    override def canonicalName(): String = name()
    override def produceResult(input: InternalRow): java.lang.Long = input.getLong(1)
    override def reducer(
        thisNumBuckets: Int,
        other: ReducibleFunction[_, _],
        otherNumBuckets: Int): Reducer[java.lang.Long, java.lang.Long] = {
      if (thisNumBuckets < otherNumBuckets) {
        throw new UnsupportedOperationException("no reducer from the coarser side")
      }
      val gcd = BigInt(thisNumBuckets).gcd(BigInt(otherNumBuckets)).toInt
      new Reducer[java.lang.Long, java.lang.Long] {
        override def reduce(v: java.lang.Long): java.lang.Long = v % gcd
        override def resultType(): DataType = LongType
      }
    }
  }

  /**
   * A non-bucket reducible function with a reducer onto any other function, through the
   * one-argument overload. Local to the suite for the same reason as `FakeBucket`.
   */
  private class FakeHours extends FakeDays {
    override def name(): String = "test.fakeHours"
    override def reducer(other: ReducibleFunction[_, _]): Reducer[java.lang.Long, java.lang.Long] =
      new Reducer[java.lang.Long, java.lang.Long] {
        override def reduce(v: java.lang.Long): java.lang.Long = v / 24
        override def resultType(): DataType = LongType
      }
  }

  /** A reducible function that implements neither `reducer` overload. */
  private class FakeNoReducer extends ScalarFunction[java.lang.Long]
      with ReducibleFunction[java.lang.Long, java.lang.Long] {
    override def inputTypes(): Array[DataType] = Array(LongType)
    override def resultType(): DataType = LongType
    override def name(): String = "test.fakeNoReducer"
    override def canonicalName(): String = name()
    override def produceResult(input: InternalRow): java.lang.Long = input.getLong(0)
  }

  test("SPARK-62858: a reducer from one direction does not pair with one that implements none") {
    val a = $"a".long
    val fn = new FinerSideBucket
    val bucket12 = TransformExpression(fn, Seq(a), Some(12))
    val bucket8 = TransformExpression(fn, Seq(a), Some(8))
    assert(bucket12.reducers(bucket8).isDefined, "test setup: the finer side has a reducer")
    assert(bucket8.reducers(bucket12).isEmpty, "test setup: the coarser side implements none")
    def spec(expression: Expression): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(expression), Seq(InternalRow(0L), InternalRow(1L))),
      ClusteredDistribution(Seq(a)))

    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      // The reducer is two-sided, so reducing only the finer side would pair keys from two key
      // spaces. With no answer from the coarser side, Spark cannot tell, and the pair has no
      // reducer in either order, for the compatibility check and the reduce alike.
      Seq((bucket12, bucket8), (bucket8, bucket12)).foreach { case (left, right) =>
        assert(!left.isCompatible(right), s"$left vs $right")
        assert(left.pairReducers(right) == ((None, None)), s"$left vs $right")
        assert(!spec(left).areKeysCompatible(spec(right), allowReduce = true), s"$left vs $right")
        assert(spec(left).reducersBothWays(spec(right)) == ((None, None)), s"$left vs $right")
      }

      // The same through the one-argument overload, for functions without a bucket count.
      val hours = TransformExpression(new FakeHours, Seq(a))
      val noReducer = TransformExpression(new FakeNoReducer, Seq(a))
      assert(hours.reducers(noReducer).isDefined, "test setup: the hours side has a reducer")
      Seq((hours, noReducer), (noReducer, hours)).foreach { case (left, right) =>
        assert(!left.isCompatible(right), s"$left vs $right")
        assert(left.pairReducers(right) == ((None, None)), s"$left vs $right")
        assert(!spec(left).areKeysCompatible(spec(right), allowReduce = true), s"$left vs $right")
        assert(spec(left).reducersBothWays(spec(right)) == ((None, None)), s"$left vs $right")
      }
      // Positive control for the one-argument overload: `FakeDays` returns `null`.
      val days = TransformExpression(new FakeDays, Seq(a))
      assert(hours.isCompatible(days))
      val (hoursReducer, daysReducer) = hours.pairReducers(days)
      assert(hoursReducer.isDefined && daysReducer.isEmpty)

      // Positive control for the bucket overload: `FakeBucket(4)` returns `null` onto 8.
      val bucket8Fake = TransformExpression(new FakeBucket, Seq(a), Some(8))
      val bucket4Fake = TransformExpression(new FakeBucket, Seq(a), Some(4))
      assert(bucket8Fake.isCompatible(bucket4Fake))
      assert(bucket4Fake.isCompatible(bucket8Fake))
      val (finer, coarser) = bucket8Fake.pairReducers(bucket4Fake)
      assert(finer.isDefined && coarser.isEmpty)
      assert(spec(bucket8Fake).reducersBothWays(spec(bucket4Fake))._1.isDefined)
    }
  }

  /**
   * Two bucket-like functions that share a canonical name, so a pair of them with one bucket count
   * is the same function to Spark. `HalvingBucket` reduces onto any other bucket function by % 2,
   * which is two-sided, and `SilentBucket` implements neither `reducer` overload.
   */
  private class HalvingBucket extends FakeBucket {
    override def name(): String = "test.sameBucket"
    override def reducer(
        thisNumBuckets: Int,
        other: ReducibleFunction[_, _],
        otherNumBuckets: Int): Reducer[java.lang.Long, java.lang.Long] =
      new Reducer[java.lang.Long, java.lang.Long] {
        override def reduce(v: java.lang.Long): java.lang.Long = v % 2
        override def resultType(): DataType = LongType
      }
  }

  private class SilentBucket extends FakeNoReducer {
    override def name(): String = "test.sameBucket"
  }

  /** A `SilentBucket` that answers `null` from the bucket overload instead of implementing none. */
  private class NullBucket extends SilentBucket {
    override def reducer(
        thisNumBuckets: Int,
        other: ReducibleFunction[_, _],
        otherNumBuckets: Int): Reducer[java.lang.Long, java.lang.Long] = null
  }

  test("SPARK-62858: a same-function pair keeps its keys when one direction implements none") {
    // `readsAsItStands` admits the pair, so its two sides' keys share one key space already, and
    // `reducersBothWays` asks the connector nothing for it. A one-side reduce would pair keys
    // reduced by % 2 with raw keys. With `null` back, `pairReducers` reads the % 2 as one-sided,
    // so asking it at all would do that.
    val a = $"a".long
    def bucket(function: ScalarFunction[_], numBuckets: Int = 4): TransformExpression =
      TransformExpression(function, Seq(a), Some(numBuckets))
    val halving = bucket(new HalvingBucket)
    val silent = bucket(new SilentBucket)
    val answersNull = bucket(new NullBucket)
    def spec(expression: Expression): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(expression), Seq(InternalRow(0L), InternalRow(1L))),
      ClusteredDistribution(Seq(a)))
    assert(halving.isSameFunction(silent), "test setup: one function to Spark")
    assert(halving.reducers(silent).isDefined, "test setup: one direction has a reducer")
    assert(halving.pairReducers(answersNull)._1.isDefined,
      "test setup: with `null` back, the reducer reads as one-sided")
    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      Seq((halving, silent), (silent, halving)).foreach { case (left, right) =>
        assert(left.pairReducers(right) == ((None, None)), s"$left vs $right")
        assert(spec(left).reducersBothWays(spec(right)) == ((None, None)), s"$left vs $right")
      }
      Seq((halving, answersNull), (answersNull, halving)).foreach { case (left, right) =>
        assert(left.isCompatible(right), s"$left vs $right")
        assert(spec(left).reducersBothWays(spec(right)) == ((None, None)), s"$left vs $right")
      }

      // Since nothing asks the connector for such a pair, nothing logs a reducer it does not
      // use. Bucket counts no other test uses, since the line is logged once per JVM.
      val appender = new LogAppender("a same-function pair")
      val logger = TransformExpression.getClass.getName.stripSuffix("$")
      withLogAppender(appender, loggerNames = Seq(logger), level = Some(Level.INFO)) {
        val (left, right) = (bucket(new HalvingBucket, 6), bucket(new SilentBucket, 6))
        assert(left.isCompatible(right))
        assert(spec(left).reducersBothWays(spec(right)) == ((None, None)))
      }
      assert(!appender.loggingEvents.exists(
        _.getMessage.getFormattedMessage.contains("does not use the reducer")))
    }
  }

  /**
   * A `SilentBucket` that reports `reported` as its result type, for `isCompatible`'s comparison
   * of result types. Never evaluated.
   */
  private class SilentBucketOf(reported: DataType) extends SilentBucket {
    override def resultType(): DataType = reported
  }

  test("SPARK-62858: a same-function pair is read as it stands when its result types are alike") {
    val a = $"a".long
    def bucket(function: ScalarFunction[_]): TransformExpression =
      TransformExpression(function, Seq(a), Some(4))
    // Result types that differ only in naming and nullability compare alike as partition key types,
    // so the pair is read as it stands. Neither side implements a reducer, so asking the connector
    // would refuse it.
    val named = bucket(new SilentBucketOf(new StructType().add("x", IntegerType)))
    val renamed =
      bucket(new SilentBucketOf(new StructType().add("y", IntegerType, nullable = false)))
    assert(named.isCompatible(renamed))
    assert(renamed.isCompatible(named))

    // Result types that differ cannot be read as they stand, so the pair asks for reducers. The
    // `LONG` side's reducer is not used, since the `INT` side implements none back.
    val halving = bucket(new HalvingBucket)
    val intSide = bucket(new SilentBucketOf(IntegerType))
    assert(halving.isSameFunction(intSide), "test setup: one function to Spark")
    Seq((halving, intSide), (intSide, halving)).foreach { case (left, right) =>
      assert(!left.isCompatible(right), s"$left vs $right")
    }
    // Positive control: the same function with one result type is read as it stands.
    assert(halving.isCompatible(bucket(new SilentBucket)))
  }

  test("SPARK-62877: with no reduce, a same-function pair is read as it stands only when its " +
      "result types are alike") {
    val a = $"a".long
    def spec(reported: DataType, key: Any): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(TransformExpression(new SilentBucketOf(reported), Seq(a), Some(4))),
        Seq(InternalRow(key))),
      ClusteredDistribution(Seq(a)))
    // Without compatible transforms, and under partial clustering, nothing reduces the keys.
    Seq(
      Seq(SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "false"),
      Seq(SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true")
    ).foreach { confs =>
      withSQLConf((SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true") +: confs: _*) {
        // Naming and nullability aside, the types are alike, so the keys compare as they stand.
        val named = spec(new StructType().add("x", IntegerType), InternalRow(0))
        val renamed =
          spec(new StructType().add("y", IntegerType, nullable = false), InternalRow(0))
        assert(named.areKeysCompatible(renamed, allowReduce = true), confs)
        assert(renamed.areKeysCompatible(named, allowReduce = true), confs)
        assert(named.isCompatibleWith(renamed), confs)
        // Two result types: nothing reduces them onto one, so the pair is refused.
        val long = spec(LongType, 0L)
        val int = spec(IntegerType, 0)
        assert(!long.areKeysCompatible(int, allowReduce = true), confs)
        assert(!int.areKeysCompatible(long, allowReduce = true), confs)
      }
    }
  }

  /**
   * A `FinerSideBucket` that keeps the default `canonicalName()`, which is a fresh random name on
   * every call.
   */
  private class DefaultNameBucket extends ScalarFunction[java.lang.Long]
      with ReducibleFunction[java.lang.Long, java.lang.Long] {
    private val finerSide = new FinerSideBucket
    override def inputTypes(): Array[DataType] = finerSide.inputTypes()
    override def resultType(): DataType = LongType
    override def name(): String = "test.defaultNameBucket"
    override def produceResult(input: InternalRow): java.lang.Long = input.getLong(1)
    override def reducer(
        thisNumBuckets: Int,
        other: ReducibleFunction[_, _],
        otherNumBuckets: Int): Reducer[java.lang.Long, java.lang.Long] =
      finerSide.reducer(thisNumBuckets, other, otherNumBuckets)
  }

  test("SPARK-62858: an unused reducer of a function with the default canonical name logs once") {
    // Each query binds the function and builds its transforms again, and each transform asks for
    // a fresh random canonical name. Three rounds of fresh transforms stand for three queries. A
    // line keyed by canonical name would be logged, and its key kept for the JVM, in each.
    val a = $"a".long
    val appender = new LogAppender("an unused reducer of a function with the default name")
    val logger = TransformExpression.getClass.getName.stripSuffix("$")
    val names = scala.collection.mutable.ArrayBuffer.empty[String]
    withLogAppender(appender, loggerNames = Seq(logger), level = Some(Level.INFO)) {
      (1 to 3).foreach { _ =>
        val bucket18 = TransformExpression(new DefaultNameBucket, Seq(a), Some(18))
        val bucket12 = TransformExpression(new DefaultNameBucket, Seq(a), Some(12))
        assert(bucket18.pairReducers(bucket12) == ((None, None)))
        names += bucket18.functionId.canonicalName
      }
    }
    assert(names.distinct.size == 3, s"test setup: a fresh canonical name per round: $names")
    val lines = appender.loggingEvents.filter(_.getLevel == Level.INFO)
      .map(_.getMessage.getFormattedMessage)
      .filter(_.contains("does not use the reducer"))
    assert(lines.size == 1, lines.mkString("\n"))
    // The line names the function by `name()`, not by its random canonical name.
    Seq("test.defaultNameBucket(18)", "test.defaultNameBucket(12)").foreach { text =>
      assert(lines.head.contains(text), s"$text in ${lines.head}")
    }
  }

  /**
   * A reducible function without a bucket count, one class bound under several names: it reduces
   * onto a function of a higher `rank` and implements no reducer onto any other.
   */
  private class RankedFunction(val rank: Int, functionName: String) extends FakeNoReducer {
    override def name(): String = functionName
    override def reducer(other: ReducibleFunction[_, _]): Reducer[java.lang.Long, java.lang.Long] =
      other match {
        case o: RankedFunction if o.rank > rank =>
          new Reducer[java.lang.Long, java.lang.Long] {
            override def reduce(v: java.lang.Long): java.lang.Long = v
            override def resultType(): DataType = LongType
          }
        case _ => throw new UnsupportedOperationException()
      }
  }

  /** A `RankedFunction` of another class, for a pair that differs from another only in class. */
  private class OtherRankedFunction(rank: Int, functionName: String)
    extends RankedFunction(rank, functionName)

  test("SPARK-62858: an unused reducer is logged once per pair of transforms by name and class") {
    // One class bound as three functions, none with a bucket count: hours onto days and days onto
    // months, each with nothing back. A line keyed by class and bucket count alone would log only
    // the first pair. The same names under another class are a pair of their own. Names no other
    // test uses, since each line is logged once per JVM.
    val a = $"a".long
    def ranked(rank: Int, name: String): TransformExpression =
      TransformExpression(new RankedFunction(rank, name), Seq(a))
    val (hours, days, months) =
      (ranked(1, "test.rankedHours"), ranked(2, "test.rankedDays"), ranked(3, "test.rankedMonths"))
    val appender = new LogAppender("an unused reducer of one class under several names")
    val logger = TransformExpression.getClass.getName.stripSuffix("$")
    withLogAppender(appender, loggerNames = Seq(logger), level = Some(Level.INFO)) {
      assert(hours.pairReducers(days) == ((None, None)))
      assert(days.pairReducers(months) == ((None, None)))
      val otherHours = TransformExpression(new OtherRankedFunction(1, "test.rankedHours"), Seq(a))
      val otherDays = TransformExpression(new OtherRankedFunction(2, "test.rankedDays"), Seq(a))
      assert(otherHours.pairReducers(otherDays) == ((None, None)))
    }
    val lines = appender.loggingEvents.filter(_.getLevel == Level.INFO)
      .map(_.getMessage.getFormattedMessage)
      .filter(_.contains("does not use the reducer"))
    assert(lines.size == 3, lines.mkString("\n"))
    assert(lines(2).contains(classOf[OtherRankedFunction].getName), lines(2))
    assert(lines.head.contains("test.rankedHours") && lines.head.contains("test.rankedDays"),
      lines.head)
    assert(lines(1).contains("test.rankedDays") && lines(1).contains("test.rankedMonths"), lines(1))
  }

  test("SPARK-62858: a reducer that is not used is logged once per pair of bucket counts") {
    // Pairs of bucket counts no other test uses, since each line is logged once per JVM. Four
    // pairs of one class give four lines, so the line is keyed by both sides' bucket counts, not
    // only the classes.
    val a = $"a".long
    val fn = new FinerSideBucket
    val bucket18 = TransformExpression(fn, Seq(a), Some(18))
    val bucket12 = TransformExpression(fn, Seq(a), Some(12))
    val bucket27 = TransformExpression(fn, Seq(a), Some(27))
    val bucket9 = TransformExpression(fn, Seq(a), Some(9))
    val bucket24 = TransformExpression(fn, Seq(a), Some(24))
    val appender = new LogAppender("a reducer that is not used")
    val logger = TransformExpression.getClass.getName.stripSuffix("$")
    withLogAppender(appender, loggerNames = Seq(logger), level = Some(Level.INFO)) {
      assert(bucket18.pairReducers(bucket12) == ((None, None)))
      assert(bucket12.pairReducers(bucket18) == ((None, None)))
      assert(bucket27.pairReducers(bucket18) == ((None, None)))
      // The same reducing side onto another count is a pair of its own.
      assert(bucket18.pairReducers(bucket9) == ((None, None)))
      // Another reducing side onto the same count is a pair of its own as well.
      assert(bucket24.pairReducers(bucket12) == ((None, None)))
    }
    val lines = appender.loggingEvents.filter(_.getLevel == Level.INFO)
      .map(_.getMessage.getFormattedMessage)
      .filter(_.contains("does not use the reducer"))
    assert(lines.size == 4, lines.mkString("\n"))
    Seq(
      "test.finerSideBucket(18)",
      "test.finerSideBucket(12)",
      classOf[FinerSideBucket].getName,
      "returning it restores the reduce",
      "returning null").foreach { text =>
      assert(lines.head.contains(text), s"$text in ${lines.head}")
    }
    assert(lines(1).contains("test.finerSideBucket(27)"), lines(1))
    assert(lines(2).contains("test.finerSideBucket(9)"), lines(2))
    assert(lines(3).contains("test.finerSideBucket(24)"), lines(3))
  }

  protected def checkCompatible(
      left: ShuffleSpec,
      right: ShuffleSpec,
      expected: Boolean): Unit = {
    val actual = left.isCompatibleWith(right)
    if (actual != expected) {
      fail(
        s"""
           |== Left ShuffleSpec
           |$left
           |== Right ShuffleSpec
           |$right
           |== Is left compatible with right? ==
           |Expected $expected but got $actual
           |""".stripMargin
      )
    }
  }

  protected def checkCreatePartitioning(
      spec: ShuffleSpec,
      dist: ClusteredDistribution,
      expected: Partitioning): Unit = {
    val actual = spec.createPartitioning(dist.clustering)
    if (actual != expected) {
      fail(
        s"""
           |== ShuffleSpec
           |$spec
           |== Distribution
           |$dist
           |== Result ==
           |Expected $expected but got $actual
           |""".stripMargin
      )
    }
  }

  private def testHashShuffleSpecLike(
      shuffleSpecName: String,
      create: (HashPartitioning, ClusteredDistribution) => ShuffleSpec): Unit = {

    test(s"compatibility: $shuffleSpecName on both sides") {
      checkCompatible(
        create(HashPartitioning(Seq($"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        create(HashPartitioning(Seq($"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        expected = true
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a"), 10), ClusteredDistribution(Seq($"a", $"b"))),
        create(HashPartitioning(Seq($"a"), 10), ClusteredDistribution(Seq($"a", $"b"))),
        expected = true
      )

      checkCompatible(
        create(HashPartitioning(Seq($"b"), 10), ClusteredDistribution(Seq($"a", $"b"))),
        create(HashPartitioning(Seq($"d"), 10), ClusteredDistribution(Seq($"c", $"d"))),
        expected = true
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a", $"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        create(HashPartitioning(Seq($"c", $"c", $"d"), 10),
          ClusteredDistribution(Seq($"c", $"d"))),
        expected = true
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b", $"b"))),
        create(HashPartitioning(Seq($"a", $"d"), 10),
          ClusteredDistribution(Seq($"a", $"c", $"d"))),
        expected = true
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a", $"b", $"a"), 10),
          ClusteredDistribution(Seq($"a", $"b", $"b"))),
        create(HashPartitioning(Seq($"a", $"c", $"a"), 10),
          ClusteredDistribution(Seq($"a", $"c", $"c"))),
        expected = true
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a", $"b", $"a"), 10),
          ClusteredDistribution(Seq($"a", $"b", $"b"))),
        create(HashPartitioning(Seq($"a", $"c", $"a"), 10),
          ClusteredDistribution(Seq($"a", $"c", $"d"))),
        expected = true
      )

      // negative cases
      checkCompatible(
        create(HashPartitioning(Seq($"a"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        create(HashPartitioning(Seq($"c"), 5),
          ClusteredDistribution(Seq($"c", $"d"))),
        expected = false
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        create(HashPartitioning(Seq($"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        expected = false
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        create(HashPartitioning(Seq($"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        expected = false
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        create(HashPartitioning(Seq($"d"), 10),
          ClusteredDistribution(Seq($"c", $"d"))),
        expected = false
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        create(HashPartitioning(Seq($"d"), 10),
          ClusteredDistribution(Seq($"c", $"d"))),
        expected = false
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a", $"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        create(HashPartitioning(Seq($"a", $"b", $"a"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        expected = false
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a", $"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b", $"b"))),
        create(HashPartitioning(Seq($"a", $"b", $"a"), 10),
          ClusteredDistribution(Seq($"a", $"b", $"b"))),
        expected = false
      )
    }

    test(s"compatibility: Only one side is $shuffleSpecName") {
      checkCompatible(
        create(HashPartitioning(Seq($"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        SinglePartitionShuffleSpec,
        expected = false
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a", $"b"), 1),
          ClusteredDistribution(Seq($"a", $"b"))),
        SinglePartitionShuffleSpec,
        expected = true
      )

      checkCompatible(
        SinglePartitionShuffleSpec,
        create(HashPartitioning(Seq($"a", $"b"), 1),
          ClusteredDistribution(Seq($"a", $"b"))),
        expected = true
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        RangeShuffleSpec(10, ClusteredDistribution(Seq($"a", $"b"))),
        expected = false
      )

      checkCompatible(
        RangeShuffleSpec(10, ClusteredDistribution(Seq($"a", $"b"))),
        create(HashPartitioning(Seq($"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        expected = false
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        ShuffleSpecCollection(Seq(
          create(HashPartitioning(Seq($"a", $"b"), 10),
            ClusteredDistribution(Seq($"a", $"b"))))),
        expected = true
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        ShuffleSpecCollection(Seq(
          create(HashPartitioning(Seq($"a"), 10),
            ClusteredDistribution(Seq($"a", $"b"))),
          create(HashPartitioning(Seq($"a", $"b"), 10),
            ClusteredDistribution(Seq($"a", $"b"))))),
        expected = true
      )

      checkCompatible(
        create(HashPartitioning(Seq($"a", $"b"), 10),
          ClusteredDistribution(Seq($"a", $"b"))),
        ShuffleSpecCollection(Seq(
          create(HashPartitioning(Seq($"a"), 10),
            ClusteredDistribution(Seq($"a", $"b"))),
          create(HashPartitioning(Seq($"a", $"b", $"c"), 10),
            ClusteredDistribution(Seq($"a", $"b", $"c"))))),
        expected = false
      )

      checkCompatible(
        ShuffleSpecCollection(Seq(
          create(HashPartitioning(Seq($"b"), 10),
            ClusteredDistribution(Seq($"a", $"b"))),
          create(HashPartitioning(Seq($"a", $"b"), 10),
            ClusteredDistribution(Seq($"a", $"b"))))),
        ShuffleSpecCollection(Seq(
          create(HashPartitioning(Seq($"a", $"b", $"c"), 10),
            ClusteredDistribution(Seq($"a", $"b", $"c"))),
          create(HashPartitioning(Seq($"d"), 10),
            ClusteredDistribution(Seq($"c", $"d"))))),
        expected = true
      )

      checkCompatible(
        ShuffleSpecCollection(Seq(
          create(HashPartitioning(Seq($"b"), 10),
            ClusteredDistribution(Seq($"a", $"b"))),
          create(HashPartitioning(Seq($"a", $"b"), 10),
            ClusteredDistribution(Seq($"a", $"b"))))),
        ShuffleSpecCollection(Seq(
          create(HashPartitioning(Seq($"a", $"b", $"c"), 10),
            ClusteredDistribution(Seq($"a", $"b", $"c"))),
          create(HashPartitioning(Seq($"c"), 10),
            ClusteredDistribution(Seq($"c", $"d"))))),
        expected = false
      )
    }
  }

  testHashShuffleSpecLike("HashShuffleSpec",
    (partitioning, distribution) => HashShuffleSpec(partitioning, distribution))
   testHashShuffleSpecLike("CoalescedHashShuffleSpec",
    (partitioning, distribution) => {
      val partitions = if (partitioning.numPartitions == 1) {
        Seq(CoalescedBoundary(0, 1))
      } else {
        Seq(CoalescedBoundary(0, 1), CoalescedBoundary(0, partitioning.numPartitions))
      }
      CoalescedHashShuffleSpec(HashShuffleSpec(partitioning, distribution), partitions)
  })

  test("compatibility: CoalescedHashShuffleSpec other specs") {
      val hashShuffleSpec = HashShuffleSpec(
        HashPartitioning(Seq($"a", $"b"), 10), ClusteredDistribution(Seq($"a", $"b")))
      checkCompatible(
        hashShuffleSpec,
        CoalescedHashShuffleSpec(hashShuffleSpec, Seq(CoalescedBoundary(0, 10))),
        expected = false
      )

      checkCompatible(
        CoalescedHashShuffleSpec(hashShuffleSpec,
          Seq(CoalescedBoundary(0, 5), CoalescedBoundary(5, 10))),
        CoalescedHashShuffleSpec(hashShuffleSpec,
          Seq(CoalescedBoundary(0, 5), CoalescedBoundary(5, 10))),
        expected = true
      )

      checkCompatible(
        CoalescedHashShuffleSpec(hashShuffleSpec,
          Seq(CoalescedBoundary(0, 4), CoalescedBoundary(4, 10))),
        CoalescedHashShuffleSpec(hashShuffleSpec,
          Seq(CoalescedBoundary(0, 5), CoalescedBoundary(5, 10))),
        expected = false
      )
  }

  test("compatibility: other specs") {
    checkCompatible(
      SinglePartitionShuffleSpec, SinglePartitionShuffleSpec, expected = true
    )

    checkCompatible(
      SinglePartitionShuffleSpec,
      RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))),
      expected = true
    )

    checkCompatible(
      SinglePartitionShuffleSpec,
      ShuffleSpecCollection(Seq(
        RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))), SinglePartitionShuffleSpec)),
      expected = true
    )

    checkCompatible(
      RangeShuffleSpec(10, ClusteredDistribution(Seq($"a", $"b"))),
      RangeShuffleSpec(10, ClusteredDistribution(Seq($"a", $"b"))),
      expected = false
    )

    checkCompatible(
      RangeShuffleSpec(10, ClusteredDistribution(Seq($"a", $"b"))),
      SinglePartitionShuffleSpec,
      expected = false
    )

    checkCompatible(
      RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))),
      SinglePartitionShuffleSpec,
      expected = true
    )

    checkCompatible(
      RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))),
      ShuffleSpecCollection(Seq(
        RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))), SinglePartitionShuffleSpec)),
      expected = true
    )

    checkCompatible(
      RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))),
      ShuffleSpecCollection(Seq(
        RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))),
        RangeShuffleSpec(1, ClusteredDistribution(Seq($"c", $"d"))))),
      expected = false
    )

    checkCompatible(
      ShuffleSpecCollection(Seq(
        RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))), SinglePartitionShuffleSpec)),
      SinglePartitionShuffleSpec,
      expected = true
    )

    checkCompatible(
      ShuffleSpecCollection(Seq(
        RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))), SinglePartitionShuffleSpec)),
      ShuffleSpecCollection(Seq(
        SinglePartitionShuffleSpec, RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))))),
      expected = true
    )

    checkCompatible(
      ShuffleSpecCollection(Seq(
        RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))), SinglePartitionShuffleSpec)),
      ShuffleSpecCollection(Seq(
        HashShuffleSpec(HashPartitioning(Seq($"a", $"b"), 1),
          ClusteredDistribution(Seq($"a", $"b"))),
        RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))))),
      expected = true
    )

    checkCompatible(
      ShuffleSpecCollection(Seq(
        RangeShuffleSpec(1, ClusteredDistribution(Seq($"a", $"b"))), SinglePartitionShuffleSpec)),
      ShuffleSpecCollection(Seq(
        HashShuffleSpec(HashPartitioning(Seq($"a", $"b"), 2),
          ClusteredDistribution(Seq($"a", $"b"))),
        RangeShuffleSpec(2, ClusteredDistribution(Seq($"a", $"b"))))),
      expected = false
    )
  }

  test("canCreatePartitioning") {
    val distribution = ClusteredDistribution(Seq($"a", $"b"))
    withSQLConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      assert(HashShuffleSpec(HashPartitioning(Seq($"a"), 10), distribution).canCreatePartitioning)
    }
    withSQLConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
      assert(!HashShuffleSpec(HashPartitioning(Seq($"a"), 10), distribution)
        .canCreatePartitioning)
      assert(HashShuffleSpec(HashPartitioning(Seq($"a", $"b"), 10), distribution)
        .canCreatePartitioning)
    }
    assert(!SinglePartitionShuffleSpec.canCreatePartitioning)
    withSQLConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      assert(ShuffleSpecCollection(Seq(
        HashShuffleSpec(HashPartitioning(Seq($"a"), 10), distribution),
        HashShuffleSpec(HashPartitioning(Seq($"a", $"b"), 10), distribution)))
        .canCreatePartitioning)
    }
    assert(!RangeShuffleSpec(10, distribution).canCreatePartitioning)
  }

  test("SPARK-59022: canCreatePartitioning: KeyedShuffleSpec requires grouped partition keys") {
    val a = $"a".int
    val distribution = ClusteredDistribution(Seq(a))
    def keyedSpec(keys: Seq[Int]): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(a), keys.map(k => InternalRow(k))), distribution)

    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val grouped = keyedSpec(Seq(2, 1))
      assert(grouped.partitioning.isGrouped)
      assert(grouped.canCreatePartitioning,
        "unsorted keys are fine, the shuffle follows the declared order")

      // Duplicate keys mean one key spans several partitions, which a KeyGroupedPartitioner cannot
      // reproduce, so this spec must not be the target for shuffling the other child.
      val ungrouped = keyedSpec(Seq(1, 1, 2))
      assert(!ungrouped.partitioning.isGrouped)
      assert(!ungrouped.canCreatePartitioning)
    }
  }

  test("SPARK-59121: canCreatePartitioning: KeyedShuffleSpec refuses reduced keys") {
    // A `bucket(12, a)` partitioning whose keys a join reduced together with a `bucket(8, a)` one.
    // The keys are `a % 4`, which is not what evaluating `bucket(12, a)` on a row produces, so the
    // other child cannot be shuffled onto them. This replaces SPARK-59120's data-type proxy,
    // which both bucket transforms pass, since the reduced keys keep their `IntegerType`.
    val a = $"a".int
    val bucket12 = TransformExpression(TestBucketFunction, Seq(a), Some(12))
    val bucket8 = TransformExpression(TestBucketFunction, Seq(a), Some(8))
    // `builtWith` types the key row, `declared` is what the partitioning reports, so the two can be
    // made to disagree the way `createPartitioning` does.
    def divergingSpec(
        builtWith: Expression,
        declared: Expression,
        key: InternalRow): KeyedShuffleSpec =
      KeyedShuffleSpec(
        KeyedPartitioning(Seq(builtWith), Seq(key)).copy(expressions = Seq(declared)),
        ClusteredDistribution(declared.references.toSeq))
    def spec(expression: Expression): KeyedShuffleSpec =
      divergingSpec(expression, expression, InternalRow(1))

    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      assert(spec(bucket12).canCreatePartitioning,
        "keys the expression describes can be evaluated per row")
      assert(!spec(bucket12.reducedTogetherWith(bucket8)).canCreatePartitioning,
        "reduced keys cannot")

      // The gate no longer looks at data types, which SPARK-59120's proxy did. That proxy had to
      // compare struct keys by shape, because `createPartitioning` puts the other child's
      // expressions over these keys and the two sides can name a field differently. This builds
      // that divergence, with the key row at `struct<f>` and the partitioning declaring
      // `struct<g>`.
      def struct(field: String): Attribute =
        $"a".struct(new StructType().add(field, IntegerType))
      assert(divergingSpec(struct("f"), struct("g"), InternalRow(InternalRow(1)))
        .canCreatePartitioning,
        "a key row reads the same either way, so the field names must not matter")
    }
  }

  test("SPARK-59120: createShuffleSpec sorts the projected keys at their built-with types") {
    val a = $"a".timestamp
    val b = $"b".int
    // A reducer left `(year, bucket)` values, both `IntegerType`, under expressions that still
    // declare `(TimestampType, IntegerType)`. Projecting to the `a` position sorts them. An
    // ordering built from the declared types reads the year as a Long and throws.
    val reduced =
      KeyedPartitioning(Seq($"a".int, b), Seq(InternalRow(2021, 1), InternalRow(2020, 0)))
        .copy(expressions = Seq(a, b))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val spec = reduced.createShuffleSpec(ClusteredDistribution(Seq(a)))
        .asInstanceOf[KeyedShuffleSpec]
      assert(spec.joinKeyPositions === Some(Seq(0)))
      assert(spec.partitioning.partitionKeys.map(_.row.getInt(0)) === Seq(2020, 2021))
    }
  }

  test("areKeysCompatible: unknown partition keys only allow a subset of the declared keys") {
    val a = $"a".int
    val distribution = ClusteredDistribution(Seq(a))
    def keyedSpec(
        keys: Seq[Int],
        hasUnknown: Boolean = false): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(a), keys.map(k => InternalRow(k)))
        .copy(mayContainUnknownPartitionKeys = hasUnknown), distribution)

    // A partitioning with unknown partition keys (e.g. a side re-shuffled onto a keyed layout by
    // `KeyedShuffleSpec.createPartitioning`) only guarantees co-location for its declared keys, so
    // it can only be co-partitioned with a side whose keys are a subset of the declared keys.
    val unknown12 = keyedSpec(Seq(1, 2), hasUnknown = true)
    // hasUnknown=true is still compatible with a subset (or equal) partner: every such key is
    // co-located on both sides.
    assert(unknown12.areKeysCompatible(keyedSpec(Seq(1)), allowReduce = true),
      "subset keys must be compatible")
    assert(unknown12.areKeysCompatible(keyedSpec(Seq(2)), allowReduce = true),
      "another subset key must be compatible")
    assert(unknown12.areKeysCompatible(keyedSpec(Seq(1, 2)), allowReduce = true),
      "equal keys must be compatible")
    assert(keyedSpec(Seq(1)).areKeysCompatible(unknown12, allowReduce = true),
      "compatibility must be symmetric for a subset partner")

    // A larger partner's keys are not all covered by the declared keys.
    assert(!unknown12.areKeysCompatible(keyedSpec(Seq(1, 2, 3)), allowReduce = true),
      "a larger key set must not be compatible with an unknown-keyed partitioning")
    assert(!keyedSpec(Seq(1, 2, 3)).areKeysCompatible(unknown12, allowReduce = true),
      "an unknown-keyed partitioning cannot cover a larger partner's keys")

    // Both sides unknown with the same declared keys: `KeyGroupedPartitioner`'s out-of-set-key
    // fallback is a deterministic hash of the key, so both sides route those keys to the same
    // partition and stay compatible, but only when the declared key order also agrees, since a
    // GroupPartitionsExec regrouping re-labels partitions by each side's declared order. Different
    // declared keys or a different order are rejected.
    assert(unknown12.areKeysCompatible(keyedSpec(Seq(1, 2), hasUnknown = true), allowReduce = true),
      "two unknown-keyed partitionings with the same declared keys must be compatible")
    assert(!unknown12.areKeysCompatible(
        keyedSpec(Seq(2, 1), hasUnknown = true), allowReduce = true),
      "two unknown-keyed partitionings must agree on the declared key order")
    assert(!unknown12.areKeysCompatible(
        keyedSpec(Seq(1, 2, 3), hasUnknown = true), allowReduce = true),
      "two unknown-keyed partitionings with different declared keys must not be compatible")

    // Without the marker, key sets are not compared, only the partition expressions are.
    assert(keyedSpec(Seq(1, 2)).areKeysCompatible(keyedSpec(Seq(1, 2, 3)), allowReduce = true),
      "without unknown keys, different key sets remain expression-compatible")
  }

  test("areKeysCompatible: unknown partition keys require the same partition functions") {
    // A stand-in for a connector partition function such as `bucket`: only the canonical name
    // matters here, since `TransformExpression.isSameFunction` compares names and bucket counts.
    val bucketFn = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(LongType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "test.bucket"
      override def canonicalName(): String = "test.bucket"
    }
    def bucket(numBuckets: Int, expr: Expression): TransformExpression =
      TransformExpression(bucketFn, Seq(expr), Some(numBuckets))

    val a = $"a".long
    val distribution = ClusteredDistribution(Seq(a))
    def bucketSpec(
        keys: Seq[Long],
        hasUnknown: Boolean = false): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(bucket(4, a)), keys.map(k => InternalRow(k)))
        .copy(mayContainUnknownPartitionKeys = hasUnknown), distribution)
    def keyedSpec(
        keys: Seq[Long],
        hasUnknown: Boolean = false): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(a), keys.map(k => InternalRow(k)))
        .copy(mayContainUnknownPartitionKeys = hasUnknown), distribution)

    // `isExpressionCompatible` admits an identity-vs-transform pair when compatible transforms
    // are allowed, but then the two sides' partition keys live in different domains: raw values
    // on the identity side and bucket ids on the transform side. The unknown-keyed subset test
    // would compare unrelated numbers, so the marker path must require the same partition
    // function per position instead.
    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      assert(!keyedSpec(Seq(1), hasUnknown = true).areKeysCompatible(
          bucketSpec(Seq(0, 1)), allowReduce = true),
        "an unknown-keyed identity partitioning must not pair with a transform partitioning")
      assert(!bucketSpec(Seq(0, 1)).areKeysCompatible(
          keyedSpec(Seq(1), hasUnknown = true), allowReduce = true),
        "the incompatibility must be symmetric")
      assert(!keyedSpec(Seq(1), hasUnknown = true).areKeysCompatible(
          bucketSpec(Seq(0, 1), hasUnknown = true), allowReduce = true),
        "the identity-vs-transform pair must not pair even when both sides are unknown-keyed")
      // Two unmarked sides keep the pre-existing behavior: the pair stays admissible, and
      // `EnsureRequirements` computes reducers to reconcile the two key domains.
      assert(keyedSpec(Seq(1)).areKeysCompatible(bucketSpec(Seq(0, 1)), allowReduce = true),
        "unmarked identity-vs-transform pairs remain admissible")
    }
  }

  test("isCompatibleWith: a pair whose keys a join would reduce is not compatible as it stands") {
    // `flip_low_bit` permutes its key space and keeps its argument's type, so the two sides can
    // report the same key list while a key stands for different rows on each, the identity side
    // holding raw values and this one its outputs. The same fixture the end-to-end test uses.
    val a = $"a".long
    val distribution = ClusteredDistribution(Seq(a))
    def spec(expression: Expression): KeyedShuffleSpec =
      KeyedShuffleSpec(
        KeyedPartitioning(Seq(expression), Seq(InternalRow(0L), InternalRow(1L))), distribution)
    val identity = spec(a)
    val flip = spec(TransformExpression(FlipLowBitFunction, Seq(a)))
    assert(identity.partitioning.partitionKeys == flip.partitioning.partitionKeys,
      "test setup: both sides report the same key rows at the same type, so a refusal below can " +
        "only come from the key spaces differing")

    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      assert(identity.areKeysCompatible(flip, allowReduce = true),
        "the pair stays admissible, since `EnsureRequirements` reduces the identity side onto it")
      assert(!identity.isCompatibleWith(flip),
        "equal key rows in two key spaces are not compatible before that reduce runs")
      assert(!flip.isCompatibleWith(identity), "the refusal must be symmetric")

      // The same for two reducible transforms that differ in their bucket count: a reducer exists,
      // so the pair is admitted for the reduce path, and the two key lists can still coincide.
      val bucketFn = new FakeBucket
      val bucket8 = TransformExpression(bucketFn, Seq(a), Some(8))
      val bucket4 = TransformExpression(bucketFn, Seq(a), Some(4))
      assert(spec(bucket8).areKeysCompatible(spec(bucket4), allowReduce = true),
        "a reducer reconciles the two bucket counts, so the pair stays admissible")
      assert(!spec(bucket8).isCompatibleWith(spec(bucket4)),
        "two bucket counts are not lined up until that reducer has run")
      // Positive control: the same function is lined up as it stands, so the refusals above are the
      // key spaces' doing rather than this path always answering false.
      assert(spec(bucket8).isCompatibleWith(spec(bucket8)),
        "one function over one key list is compatible with itself")

      // A pair an earlier join reduced together is in one key space already, so it stays
      // compatible. This is what keeps a chained storage-partitioned join from shuffling.
      assert(spec(bucket8.reducedTogetherWith(bucket4))
        .isCompatibleWith(spec(bucket4.reducedTogetherWith(bucket8))),
        "two sides reduced together share one key space")
    }
  }

  test("SPARK-59887: a spec over a transform of an expression pairs only with the same shape") {
    // A join pairs its two sides up by the column each partition expression references. Over
    // `a = b` it would pair `bucket(4, a + 1)` with `bucket(4, b)`, and over `s = t` it would pair
    // `bucket(4, s.x)` with `bucket(4, t.y)`. A row with `a = b` sits in a different bucket on each
    // side. `bucket(4, a + 1)` and `bucket(4, b + 1)` are the same function of `a` and of `b`, so
    // they pair up.
    val fn = new FakeBucket
    val a = $"a".long
    val b = $"b".long
    val structType = new StructType().add("x", LongType).add("y", LongType)
    val s = $"s".struct(structType)
    val t = $"t".struct(structType)
    // A spec clustered on the column its one partition expression references.
    def keyed(expression: Expression): KeyedShuffleSpec =
      KeyedShuffleSpec(
        KeyedPartitioning(Seq(expression), Seq(InternalRow(0L), InternalRow(1L))),
        ClusteredDistribution(expression.references.toSeq))
    def bucket(numBuckets: Int, argument: Expression): TransformExpression =
      TransformExpression(fn, Seq(argument), Some(numBuckets))
    def spec(numBuckets: Int, argument: Expression): KeyedShuffleSpec =
      keyed(bucket(numBuckets, argument))
    // Whether the two sides of one reduce, `bucket(8, left)` with `bucket(4, right)`, pair up.
    def pairedByReduce(left: Expression, right: Expression): Boolean =
      keyed(bucket(8, left).reducedTogetherWith(bucket(4, right)))
        .isCompatibleWith(keyed(bucket(4, right).reducedTogetherWith(bucket(8, left))))
    val column = spec(4, b)

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      assert(spec(4, a).isCompatibleWith(column), "two columns pair up")
      assert(spec(4, a).canCreatePartitioning)
      assert(spec(8, a).areKeysCompatible(column, allowReduce = true),
        "the fixture reduces two columns")
      assert(pairedByReduce(a, b), "two columns reduced together share one key space")
      assert(keyed(b).areKeysCompatible(spec(4, a), allowReduce = true),
        "an identity side reduces onto a column's transform")

      Seq(
        ("an expression", a + 1L, b + 1L, b + 2L),
        ("a struct field", GetStructField(s, 0), GetStructField(t, 0), GetStructField(t, 1))
      ).foreach { case (shape, argument, sameShape, otherShape) =>
        val over = spec(4, argument)
        assert(over.isCompatibleWith(spec(4, sameShape)), s"over $shape, the same shape")
        assert(over.isCompatibleWith(over), s"over $shape, with itself")
        assert(!over.isCompatibleWith(spec(4, otherShape)), s"over $shape, another shape")
        assert(!over.isCompatibleWith(column), s"over $shape, against a column")
        assert(!column.isCompatibleWith(over), s"over $shape, the other way round")
        assert(!over.canCreatePartitioning, s"over $shape, no layout to shuffle onto")

        // Over the same shape, such a pair reduces as two columns do, whichever side reduces. It
        // does not reduce onto another shape or a column, and an identity side does not reduce
        // onto it.
        assert(spec(8, argument).areKeysCompatible(spec(4, sameShape), allowReduce = true),
          s"over $shape, reducing the same shape")
        assert(spec(4, sameShape).areKeysCompatible(spec(8, argument), allowReduce = true),
          s"over $shape, reducing the same shape the other way round")
        assert(!spec(8, argument).areKeysCompatible(spec(4, otherShape), allowReduce = true),
          s"over $shape, reducing another shape")
        assert(!spec(8, argument).areKeysCompatible(column, allowReduce = true), s"over $shape")
        assert(!column.areKeysCompatible(spec(8, argument), allowReduce = true), s"over $shape")
        assert(!over.areKeysCompatible(spec(8, b), allowReduce = true), s"over $shape")
        assert(!keyed(b).areKeysCompatible(over, allowReduce = true),
          s"over $shape, reducing an identity side")
        // Keys an earlier join reduced are in the space of that reduce. Two transforms reduced
        // through the same pairing pair over the same shape, as two columns do. `bucket(12)`
        // reduced with `bucket(8)` holds buckets of 4, with `bucket(18)` buckets of 6, and
        // unreduced buckets of 12.
        assert(pairedByReduce(argument, sameShape), s"over $shape, reduced together")
        assert(!pairedByReduce(argument, otherShape),
          s"over $shape, another shape reduced together")
        val reducedWith8 = keyed(bucket(12, argument).reducedTogetherWith(bucket(8, a)))
        assert(!reducedWith8.isCompatibleWith(
          keyed(bucket(12, sameShape).reducedTogetherWith(bucket(18, b)))),
          s"over $shape, reduced through different pairings")
        assert(!reducedWith8.isCompatibleWith(spec(12, sameShape)),
          s"over $shape, reduced against unreduced")
        assert(!spec(12, sameShape).isCompatibleWith(reducedWith8),
          s"over $shape, unreduced against reduced")

        // One such member does not keep a sibling from serving as the layout.
        assert(ShuffleSpecCollection(Seq(over, spec(4, a))).canCreatePartitioning)
      }
    }
  }

  test("SPARK-59901: an expression over two columns maps to no cluster key") {
    // A one-side shuffle builds its partition expression over the other side's join key, which can
    // reference two columns. No single cluster key stands for it.
    val a = $"a".long
    val b = $"b".long
    Seq(a + b, TransformExpression(new FakeBucket, Seq(a + b), Some(4))).foreach { e =>
      val twoColumns = KeyedShuffleSpec(
        KeyedPartitioning(Seq(e), Seq(InternalRow(0L), InternalRow(1L))),
        ClusteredDistribution(Seq(a, b)))
      assert(twoColumns.keyPositions.forall(_.isEmpty), s"$e")
      assert(!twoColumns.isCompatibleWith(twoColumns), s"$e")
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
        assert(!twoColumns.canCreatePartitioning, s"$e")
      }
    }
  }

  test("createShuffleSpec: a marked narrowing projection yields an unusable spec") {
    val a = $"a".int
    val b = $"b".int
    val marked = KeyedPartitioning(Seq(a, b), Seq(InternalRow(1, 2), InternalRow(3, 4)))
      .copy(mayContainUnknownPartitionKeys = true)
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val spec = marked.createShuffleSpec(ClusteredDistribution(Seq(a)))
        .asInstanceOf[KeyedShuffleSpec]
      // The refusal returns the unprojected spec whose `b` expression maps to no clustering
      // key; that position must make the spec unusable as a shuffle template, or
      // `createPartitioning` would index an empty position set.
      assert(spec.joinKeyPositions.isEmpty)
      assert(!spec.canCreatePartitioning)
    }
  }

  test("areKeysCompatible: unknown keys require the same function, not just a compatible one") {
    val fn = new FakeBucket
    val a = $"a".long
    def bucketSpec(numBuckets: Int, hasUnknown: Boolean): KeyedShuffleSpec =
      KeyedShuffleSpec(
        KeyedPartitioning(
          Seq(TransformExpression(fn, Seq(a), Some(numBuckets))),
          Seq(InternalRow(0L), InternalRow(1L)))
          .copy(mayContainUnknownPartitionKeys = hasUnknown),
        ClusteredDistribution(Seq(a)))

    // `allowCompatibleTransforms` lets a differing-bucket-count pair through
    // `isExpressionCompatible`, and both specs declare the key set {0, 1}, so any
    // refusal below can only come from the same-function gate on the marker path, not the keys.
    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      assert(!bucketSpec(4, true).areKeysCompatible(bucketSpec(8, true), allowReduce = true),
        "two marked sides must agree on the exact function, not just a compatible one")
      assert(!bucketSpec(4, true).areKeysCompatible(bucketSpec(8, false), allowReduce = true),
        "a marked side must not pair across bucket counts")
      assert(!bucketSpec(8, false).areKeysCompatible(bucketSpec(4, true), allowReduce = true),
        "the refusal must be symmetric")
      // Unmarked, the compatible-transform relaxation still pairs them (pre-existing behavior).
      assert(bucketSpec(4, false).areKeysCompatible(bucketSpec(8, false), allowReduce = true),
        "unmarked compatible transforms remain admissible")
      // Positive control: the same marked function with the same keys must stay compatible, so
      // the refusals above are the function difference's doing, not the marker path always false.
      assert(bucketSpec(4, true).areKeysCompatible(bucketSpec(4, true), allowReduce = true),
        "identical marked functions remain compatible")
    }
  }

  test("createPartitioning: HashShuffleSpec") {
    checkCreatePartitioning(
      HashShuffleSpec(HashPartitioning(Seq($"a"), 10), ClusteredDistribution(Seq($"a", $"b"))),
      ClusteredDistribution(Seq($"c", $"d")),
      HashPartitioning(Seq($"c"), 10)
    )

    checkCreatePartitioning(
      HashShuffleSpec(HashPartitioning(Seq($"a", $"b", $"a"), 10),
        ClusteredDistribution(Seq($"a", $"b", $"b"))),
      ClusteredDistribution(Seq($"a", $"c", $"c")),
      HashPartitioning(Seq($"a", $"c", $"a"), 10)
    )

    checkCreatePartitioning(
      HashShuffleSpec(HashPartitioning(Seq($"a", $"b", $"a"), 10),
        ClusteredDistribution(Seq($"a", $"b", $"b"))),
      ClusteredDistribution(Seq($"a", $"c", $"c")),
      HashPartitioning(Seq($"a", $"c", $"a"), 10)
    )

    checkCreatePartitioning(
      HashShuffleSpec(HashPartitioning(Seq($"a", $"d"), 10),
        ClusteredDistribution(Seq($"a", $"d", $"a", $"d"))),
      ClusteredDistribution(Seq($"a", $"b", $"c", $"d")),
      HashPartitioning(Seq($"a", $"b"), 10)
    )
  }

  test("compatibility: NullAwareHashShuffleSpec") {
    val spreadAB = ClusteredDistribution(Seq($"a", $"b"), allowNullKeySpreading = true)
    val spreadCD = ClusteredDistribution(Seq($"c", $"d"), allowNullKeySpreading = true)
    val regularAB = ClusteredDistribution(Seq($"a", $"b"))

    val nullAwareAB = NullAwareHashShuffleSpec(
      NullAwareHashPartitioning(Seq($"a", $"b"), 10), spreadAB)
    val nullAwareCD = NullAwareHashShuffleSpec(
      NullAwareHashPartitioning(Seq($"c", $"d"), 10), spreadCD)
    val regularABSpec = HashShuffleSpec(
      HashPartitioning(Seq($"a", $"b"), 10), regularAB)
    val spreadABHashSpec = HashShuffleSpec(
      HashPartitioning(Seq($"a", $"b"), 10), spreadAB)

    checkCompatible(nullAwareAB, nullAwareCD, expected = true)
    checkCompatible(nullAwareAB, SinglePartitionShuffleSpec, expected = false)
    checkCompatible(
      NullAwareHashShuffleSpec(NullAwareHashPartitioning(Seq($"a", $"b"), 1), spreadAB),
      SinglePartitionShuffleSpec,
      expected = true)
    checkCompatible(nullAwareAB, regularABSpec, expected = false)
    checkCompatible(nullAwareAB, spreadABHashSpec, expected = true)
    checkCompatible(spreadABHashSpec, nullAwareAB, expected = true)
  }

  test("canCreatePartitioning: NullAwareHashShuffleSpec") {
    val spreadDistribution =
      ClusteredDistribution(Seq($"a", $"b"), allowNullKeySpreading = true)
    val partialSpec = NullAwareHashShuffleSpec(
      NullAwareHashPartitioning(Seq($"a"), 10), spreadDistribution)
    val fullSpec = NullAwareHashShuffleSpec(
      NullAwareHashPartitioning(Seq($"a", $"b"), 10), spreadDistribution)

    withSQLConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      assert(partialSpec.canCreatePartitioning)
    }
    withSQLConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
      assert(!partialSpec.canCreatePartitioning)
      assert(fullSpec.canCreatePartitioning)
    }
  }

  test("createPartitioning: NullAwareHashShuffleSpec") {
    checkCreatePartitioning(
      NullAwareHashShuffleSpec(
        NullAwareHashPartitioning(Seq($"a"), 10),
        ClusteredDistribution(Seq($"a", $"b"), allowNullKeySpreading = true)),
      ClusteredDistribution(Seq($"c", $"d"), allowNullKeySpreading = true),
      NullAwareHashPartitioning(Seq($"c"), 10)
    )

    checkCreatePartitioning(
      HashShuffleSpec(
        HashPartitioning(Seq($"a"), 10),
        ClusteredDistribution(Seq($"a", $"b"), allowNullKeySpreading = true)),
      ClusteredDistribution(Seq($"c", $"d"), allowNullKeySpreading = true),
      NullAwareHashPartitioning(Seq($"c"), 10)
    )
  }

  test("createPartitioning: other specs") {
    val distribution = ClusteredDistribution(Seq($"a", $"b"))
    checkCreatePartitioning(SinglePartitionShuffleSpec,
      distribution,
      SinglePartition
    )

    checkCreatePartitioning(SinglePartitionShuffleSpec,
      distribution,
      SinglePartition
    )

    checkCreatePartitioning(ShuffleSpecCollection(Seq(
      HashShuffleSpec(HashPartitioning(Seq($"a"), 10), distribution),
        RangeShuffleSpec(10, distribution))),
      ClusteredDistribution(Seq($"c", $"d")),
      HashPartitioning(Seq($"c"), 10)
    )

    // unsupported cases

    checkError(
      exception = intercept[SparkUnsupportedOperationException] {
        RangeShuffleSpec(10, distribution).createPartitioning(distribution.clustering)
      },
      condition = "UNSUPPORTED_CALL.WITHOUT_SUGGESTION",
      parameters = Map(
        "methodName" -> "createPartitioning$",
        "className" -> "org.apache.spark.sql.catalyst.plans.physical.ShuffleSpec"))
  }

  test("compatibility: ShufflePartitionIdPassThroughSpec on both sides") {
    val ab = ClusteredDistribution(Seq($"a", $"b"))
    val cd = ClusteredDistribution(Seq($"c", $"d"))

    // Identical specs should be compatible
    checkCompatible(
      passThrough_a_10.createShuffleSpec(ab),
      passThrough_c_10.createShuffleSpec(cd),
      expected = true
    )

    // Different number of partitions should be incompatible
    checkCompatible(
      passThrough_a_10.createShuffleSpec(ab),
      ShufflePartitionIdPassThrough(DirectShufflePartitionID($"c"), 5).createShuffleSpec(cd),
      expected = false
    )

    // Mismatched key positions should be incompatible
    checkCompatible(
      passThrough_b_10.createShuffleSpec(ab),
      passThrough_c_10.createShuffleSpec(cd),
      expected = false
    )

    // Mismatched clustering keys
    checkCompatible(
      passThrough_a_10.createShuffleSpec(ClusteredDistribution(Seq($"e", $"b"))),
      passThrough_c_10.createShuffleSpec(ab),
      expected = false
    )
  }

  test("compatibility: ShufflePartitionIdPassThroughSpec vs other specs") {
    val ab = ClusteredDistribution(Seq($"a", $"b"))
    val cd = ClusteredDistribution(Seq($"c", $"d"))

    // Compatibility with SinglePartitionShuffleSpec when numPartitions is 1
    checkCompatible(
      ShufflePartitionIdPassThrough(DirectShufflePartitionID($"a"), 1).createShuffleSpec(ab),
      SinglePartitionShuffleSpec,
      expected = true
    )

    // Incompatible with SinglePartitionShuffleSpec when numPartitions > 1
    checkCompatible(
      passThrough_a_10.createShuffleSpec(ab),
      SinglePartitionShuffleSpec,
      expected = false
    )

    // Incompatible with HashShuffleSpec
    checkCompatible(
      passThrough_a_10.createShuffleSpec(ab),
      HashShuffleSpec(HashPartitioning(Seq($"c"), 10), cd),
      expected = false
    )
  }

  test("SPARK-59080: a collection whose members cover different key subsets disagrees") {
    val id = AttributeReference("id", IntegerType)()
    val t1 = AttributeReference("t1", IntegerType)()
    val t2 = AttributeReference("t2", IntegerType)()
    val keys = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 1))

    // The shape an alias cross-product produces: same arity, same keys, different expressions. The
    // operation clusters on (id, t1), so the first member projects onto both positions and keeps
    // three partitions, while the second matches only `id` and keeps two.
    val collection = PartitioningCollection.fromPartitionings(Seq(
      KeyedPartitioning(Seq(id, t1), keys),
      KeyedPartitioning(Seq(id, t2), keys)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val spec = collection.createShuffleSpec(ClusteredDistribution(Seq(id, t1)))
        .asInstanceOf[ShuffleSpecCollection]

      // The disagreement is kept rather than resolved here. Every member has to stay for
      // `isCompatibleWith`, which answers for any of them, and the collection cannot know which one
      // the other side matched. `EnsureRequirements` resolves that and asks the member, not the
      // collection.
      assert(spec.specs.map(_.numPartitions).toSet === Set(3, 2))
      assert(spec.isCompatibleWith(spec), "every member stays available for matching")

      // So asking the collection for a single answer is the caller's mistake, and it says so.
      val e = intercept[IllegalArgumentException](spec.createPartitioning(Seq(id, t1)))
      assert(e.getMessage.contains("expected all specs in the collection to have the same number"))
    }
  }

  test("SPARK-59187: reduceKeys reports the types its keys are compared at") {
    // A reducer's result type comes from the connector, so it can name a struct field. See
    // `KeyedPartitioning.reduceKeys`.
    val named = new StructType().add("reduced", IntegerType)
    val reducer = new Reducer[Int, InternalRow] {
      override def resultType(): DataType = named
      override def reduce(value: Int): InternalRow = InternalRow(value)
    }
    val transform = TransformExpression(TestBucketFunction, Seq($"a".int), Some(4))
    val partitioning = KeyedPartitioning(Seq($"a".int), Seq(InternalRow(1), InternalRow(2)))

    val (reducedDataTypes, reducedKeys) =
      partitioning.reduceKeys(Seq(Some(KeyReducer(reducer, transform))))
    assert(reducedDataTypes !== Seq(named), "test setup: the reducer names a field to erase")
    assert(reducedKeys.map(_.dataTypes).distinct === Seq(reducedDataTypes),
      "the reported types are the ones the keys hold")
  }
}
