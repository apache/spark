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

import scala.collection.immutable.BitSet

import org.apache.logging.log4j.Level

import org.apache.spark.{SparkException, SparkFunSuite, SparkUnsupportedOperationException}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{Abs, Ascending, Attribute, AttributeReference, BindReferences, DirectShufflePartitionID, Expression, GetStructField, Literal, SortOrder, TransformExpression}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, GenericArrayData}
import org.apache.spark.sql.connector.catalog.functions.{BoundFunction, FlipLowBitFunction, NonScalarBucketFunction, Reducer, ReducibleFunction, ScalarFunction}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, CharType, DataType, DateType, DayTimeIntervalType, DecimalType, DoubleType, IntegerType, LongType, MapType, ShortType, StringType, StructType, TimestampLTZNanosType, TimestampNTZNanosType, TimestampNTZType, TimestampType, TimeType, VarcharType, YearMonthIntervalType}

class ShuffleSpecSuite extends SparkFunSuite with SQLHelper {

  private val passThrough_a_10 = ShufflePartitionIdPassThrough(DirectShufflePartitionID($"a"), 10)
  private val passThrough_b_10 = ShufflePartitionIdPassThrough(DirectShufflePartitionID($"b"), 10)
  private val passThrough_c_10 = ShufflePartitionIdPassThrough(DirectShufflePartitionID($"c"), 10)

  /**
   * A bound function with a stable canonical name, enough to build a `TransformExpression`. It
   * declares the bucket count and the value, as `TransformExpression` passes both, and implements
   * `produceResult`, so Spark can evaluate it.
   */
  private object TestBucketFunction extends ScalarFunction[Int] {
    override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
    override def resultType(): DataType = IntegerType
    override def name(): String = "bucket"
    override def canonicalName(): String = "test.bucket"
    override def produceResult(input: InternalRow): Int =
      Math.floorMod(input.getInt(1), input.getInt(0))
  }

  /**
   * A bucket-like reducible function: like the built-in `bucket`, a pair of the same function with
   * coarser/finer bucket counts is compatible (a reducer exists) but not the same function. Local
   * to the suite because catalyst has no BucketFunction.
   */
  private class FakeBucket extends ScalarFunction[java.lang.Long]
      with ReducibleFunction[java.lang.Long, java.lang.Long] {
    override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
    override def resultType(): DataType = LongType
    override def name(): String = "test.fakeBucket"
    override def canonicalName(): String = name()
    override def produceResult(input: InternalRow): java.lang.Long = input.getLong(1)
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

  /**
   * `fn(numBuckets, argument)` as a scan resolves a V2 `bucket` transform, marked as one, see
   * `TransformExpression.fromBucketTransform`.
   */
  private def bucketTransform(
      fn: BoundFunction,
      numBuckets: Int,
      argument: Expression): TransformExpression =
    TransformExpression(
      fn, Seq(Literal(numBuckets), argument), BitSet(0), fromBucketTransform = true)

  /**
   * A non-bucket reducible function: it implements only the one-argument overload, as `days` does.
   * Local to the suite for the same reason as `FakeBucket`.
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
    val bucket = bucketTransform(new FakeBucket, 4, a)
    val days = TransformExpression(new FakeDays, Seq(a), BitSet.empty)
    // A bucket against a transform with no parameter is asked the one-argument overload: the
    // bucket function does not implement it and the other returns null, so there is no reducer.
    assert(!bucket.isCompatible(days))
    assert(!days.isCompatible(bucket))
    assert(bucket.reducers(days).isEmpty)
    assert(days.reducers(bucket).isEmpty)

    // The count lives on the transform, so a plain function carrying one is the same class. Both
    // sides then carry a count, and the dispatch asks the bucket overload, which a plain function
    // does not implement. That is also no reducer, not a failed lookup.
    val counted = bucketTransform(new FakeDays, 8, a)
    assert(!bucket.isCompatible(counted))
    assert(!counted.isCompatible(bucket))
    assert(bucket.reducers(counted).isEmpty)
    assert(counted.reducers(bucket).isEmpty)

    // The same function on both sides with no count on either side: a lookup in one direction
    // asks the one-argument overload, which the bucket function does not implement.
    val unbucketed = TransformExpression(new FakeBucket, Seq(a), BitSet.empty)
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
    val bucket12 = bucketTransform(fn, 12, a)
    val bucket8 = bucketTransform(fn, 8, a)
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
        // The matching across positions (SPARK-62737) asks the same compatibility check.
        withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
          assert(spec(left).pairedProjections(spec(right)).isEmpty, s"$left vs $right")
        }
      }
      // With two positions against one, only the matching across positions could pair them:
      // the pairing at equal indices is refused on master too. The pair of `bucket(4)` and
      // `bucket(8)` is refused by the veto as well, although 8 onto 4 is one-sided, because
      // `FinerSideBucket` implements no reducer from 4 back to 8.
      withSQLConf(
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION.key -> "false") {
        val bucket4 = bucketTransform(fn, 4, a)
        def specOf(expressions: Expression*): KeyedShuffleSpec = KeyedShuffleSpec(
          KeyedPartitioning(expressions, Seq(InternalRow.fromSeq(expressions.map(_ => 0L)),
            InternalRow.fromSeq(expressions.map(_ => 1L)))),
          ClusteredDistribution(Seq(a)))
        assert(specOf(bucket12, bucket4).pairedProjections(specOf(bucket8)).isEmpty)
        assert(specOf(bucket8).pairedProjections(specOf(bucket12, bucket4)).isEmpty)
      }

      // The same through the one-argument overload, for functions without a bucket count.
      val hours = TransformExpression(new FakeHours, Seq(a), BitSet.empty)
      val noReducer = TransformExpression(new FakeNoReducer, Seq(a), BitSet.empty)
      assert(hours.reducers(noReducer).isDefined, "test setup: the hours side has a reducer")
      Seq((hours, noReducer), (noReducer, hours)).foreach { case (left, right) =>
        assert(!left.isCompatible(right), s"$left vs $right")
        assert(left.pairReducers(right) == ((None, None)), s"$left vs $right")
        assert(!spec(left).areKeysCompatible(spec(right), allowReduce = true), s"$left vs $right")
        assert(spec(left).reducersBothWays(spec(right)) == ((None, None)), s"$left vs $right")
      }
      // Positive control for the one-argument overload: `FakeDays` returns `null`.
      val days = TransformExpression(new FakeDays, Seq(a), BitSet.empty)
      assert(hours.isCompatible(days))
      val (hoursReducer, daysReducer) = hours.pairReducers(days)
      assert(hoursReducer.isDefined && daysReducer.isEmpty)

      // Positive control for the bucket overload: `FakeBucket(4)` returns `null` onto 8.
      val bucket8Fake = bucketTransform(new FakeBucket, 8, a)
      val bucket4Fake = bucketTransform(new FakeBucket, 4, a)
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
      bucketTransform(function, numBuckets, a)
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

  test("SPARK-50593: a layout with no identity of its own is compatible with itself") {
    // `canonicalName()` keeps its default, a fresh name per call. A transform over a literal key
    // has no identity of its own, so the pair is compared over the shared key.
    val fn = new ScalarFunction[java.lang.Long] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
      override def resultType(): DataType = LongType
      override def name(): String = "bucket"
    }
    val k = $"k".long
    val transform = bucketTransform(fn, 8, k).rewriteColumnSlots(_ => Literal(1L))
    val spec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(transform), Seq(InternalRow(0L))),
      ClusteredDistribution(Seq(Literal(1L))))
    assert(spec.isCompatibleWith(spec))
  }

  test("SPARK-50593: a transform over a literal offers a reducer its parameters only") {
    // `bucket(8, id)` rebuilt over `Literal(8)`: values and types are the same, and only the count
    // is a parameter. Both sides take the shared key as their argument, so the pair is compared
    // over it, see `KeyedShuffleSpec.readOverSharedKey`.
    val offered = scala.collection.mutable.ArrayBuffer.empty[(Seq[Any], Seq[Any])]
    val fn = new FakeBucket {
      override def reducer(
          thisParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]],
          other: ReducibleFunction[_, _],
          otherParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]])
          : Reducer[java.lang.Long, java.lang.Long] = {
        offered += ((thisParams.toSeq.map(_.value), otherParams.toSeq.map(_.value)))
        null
      }
    }
    val k = $"k".int
    def spec(transform: TransformExpression, key: Expression): KeyedShuffleSpec =
      KeyedShuffleSpec(
        KeyedPartitioning(Seq(transform), Seq(InternalRow(0L))), ClusteredDistribution(Seq(key)))
    val overLiteral = bucketTransform(fn, 8, k).rewriteColumnSlots(_ => Literal(8))
    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      spec(overLiteral, Literal(8)).reducersBothWays(spec(bucketTransform(fn, 4, k), k))
    }
    assert(offered.toSet == Set((Seq(8), Seq(4)), (Seq(4), Seq(8))), offered)
  }

  test("SPARK-62858: a same-function pair is read as it stands when its result types are alike") {
    val a = $"a".long
    def bucket(function: ScalarFunction[_]): TransformExpression =
      bucketTransform(function, 4, a)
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
      KeyedPartitioning(Seq(bucketTransform(new SilentBucketOf(reported), 4, a)),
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

        // With the subset permission, the matching across positions (SPARK-62737) leaves that
        // pair out and pairs the two layouts on the column they share as it stands.
        withSQLConf(
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION.key -> "false") {
          val (b, c, d) = ($"b".long, $"c".int, $"d".int)
          def twoPositions(
              reported: DataType,
              column: Attribute,
              other: Attribute,
              key: Long => Any): KeyedShuffleSpec = KeyedShuffleSpec(
            KeyedPartitioning(
              Seq(bucketTransform(new SilentBucketOf(reported), 4, column), other),
              Seq(InternalRow(key(0L), 1), InternalRow(key(1L), 2))),
            ClusteredDistribution(Seq(column, other)))
          val longSide = twoPositions(LongType, a, c, identity)
          val intSide = twoPositions(IntegerType, b, d, _.toInt)
          Seq((longSide, intSide, c, d), (intSide, longSide, d, c)).foreach {
            case (left, right, leftColumn, rightColumn) =>
              val projected = left.pairedProjections(right).map { case (l, r) =>
                (l.partitioning.expressions, r.partitioning.expressions)
              }
              assert(projected == Some((Seq(leftColumn), Seq(rightColumn))), confs)
          }
        }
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
        val bucket18 = bucketTransform(new DefaultNameBucket, 18, a)
        val bucket12 = bucketTransform(new DefaultNameBucket, 12, a)
        assert(bucket18.pairReducers(bucket12) == ((None, None)))
        names += bucket18.functionId.get.canonicalName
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
      TransformExpression(new RankedFunction(rank, name), Seq(a), BitSet.empty)
    val (hours, days, months) =
      (ranked(1, "test.rankedHours"), ranked(2, "test.rankedDays"), ranked(3, "test.rankedMonths"))
    val appender = new LogAppender("an unused reducer of one class under several names")
    val logger = TransformExpression.getClass.getName.stripSuffix("$")
    withLogAppender(appender, loggerNames = Seq(logger), level = Some(Level.INFO)) {
      assert(hours.pairReducers(days) == ((None, None)))
      assert(days.pairReducers(months) == ((None, None)))
      val otherHours = TransformExpression(
        new OtherRankedFunction(1, "test.rankedHours"), Seq(a), BitSet.empty)
      val otherDays = TransformExpression(
        new OtherRankedFunction(2, "test.rankedDays"), Seq(a), BitSet.empty)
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
    val bucket18 = bucketTransform(fn, 18, a)
    val bucket12 = bucketTransform(fn, 12, a)
    val bucket27 = bucketTransform(fn, 27, a)
    val bucket9 = bucketTransform(fn, 9, a)
    val bucket24 = bucketTransform(fn, 24, a)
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

  test("SPARK-59289: createShuffleSpec keeps a member that only satisfies after a projection") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val clustered = ClusteredDistribution(Seq(a))
    // Grouped, but `a = 1` sits on two partitions, so projecting the keys onto [a] merges them and
    // the member satisfies only once a `GroupPartitionsExec` has. Filtering the members on the
    // strict `satisfies` would drop it and leave an empty collection, which its own `require`
    // rejects.
    val merging = KeyedPartitioning(
      Seq(a, b), Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 1)))
    assert(merging.isGrouped, "test setup: the member is grouped on its own keys")

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      assert(!merging.satisfies(clustered), "test setup: it does not serve as it stands")
      val collection = PartitioningCollection(Seq(merging, merging))
      val spec = collection.createShuffleSpec(clustered)
      assert(spec.asInstanceOf[ShuffleSpecCollection].specs.size == 2)
      // Each member's spec describes the projected layout the node would emit, one partition per
      // distinct `a`.
      assert(spec.flatten.map(_.numPartitions) == Seq(2, 2))
    }
  }

  test("SPARK-59289: createShuffleSpec drops a keyed member that is not grouped") {
    val a = AttributeReference("a", IntegerType)()
    val clustered = ClusteredDistribution(Seq(a))
    // A node would group this one too, but a collection is a layout the plan holds, so it stays
    // what the strict question admitted before a projection was allowed to answer it.
    val ungrouped = KeyedPartitioning(Seq(a), Seq(InternalRow(1), InternalRow(1), InternalRow(2)))
    val grouped = KeyedPartitioning(Seq(a), Seq(InternalRow(1), InternalRow(2), InternalRow(3)))
    assert(!ungrouped.isGrouped && grouped.isGrouped, "test setup")

    assert(!PartitioningCollection.maySatisfyAfterProjection(ungrouped, clustered))
    assert(PartitioningCollection.maySatisfyAfterProjection(grouped, clustered))

    // And through the filter itself, which is the predicate's one caller. The keyed member goes and
    // the hash member stays, so the collection keeps a spec and its `require` is not tripped. The
    // pairing is asked of a mixed collection rather than of two keyed members, because
    // `checkKeyedPartitioningInvariant` forces one `KeyLayout` on all keyed members and `isGrouped`
    // is therefore uniform across them: a collection cannot hold one of each.
    val mixed = PartitioningCollection(Seq(ungrouped, HashPartitioning(Seq(a), 3)))
    val specs = mixed.createShuffleSpec(clustered).asInstanceOf[ShuffleSpecCollection].specs
    assert(specs.size == 1, s"only the hash member survives the filter, got $specs")
    assert(specs.head.isInstanceOf[HashShuffleSpec], s"and it is the hash one, got $specs")
  }

  test("SPARK-62737: a pair is projected onto the positions where its two sides meet") {
    val b = $"b".int
    val d = $"d".int
    val x = $"x".int
    val y = $"y".int
    val bucketD = bucketTransform(TestBucketFunction, 4, d)
    val bucketY = bucketTransform(TestBucketFunction, 4, y)
    // Dropping the identity position leaves `b` uncovered. The reference position covers only `d`.
    val left = KeyedShuffleSpec(
      KeyedPartitioning(Seq(b, bucketD), Seq(InternalRow(1, 0), InternalRow(2, 1))),
      ClusteredDistribution(Seq(b, d)))
    val rightDistribution = ClusteredDistribution(Seq(x, y))
    def right(expressions: Seq[Expression], keys: Seq[InternalRow]): KeyedShuffleSpec =
      KeyedShuffleSpec(KeyedPartitioning(expressions, keys), rightDistribution)
    val byBucket = right(Seq(bucketY), Seq(InternalRow(0), InternalRow(1)))
    val byKey = right(Seq(x), Seq(InternalRow(1), InternalRow(2)))
    val both = right(Seq(x, bucketY), Seq(InternalRow(1, 0), InternalRow(2, 1)))
    val reversed = right(Seq(bucketY, x), Seq(InternalRow(0, 1), InternalRow(1, 2)))

    def positions(pair: Option[(KeyedShuffleSpec, KeyedShuffleSpec)])
        : Option[(Option[Seq[Int]], Option[Seq[Int]])] =
      pair.map { case (l, r) => (l.joinKeyPositions, r.joinKeyPositions) }

    withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      // The reference-form position alone.
      assert(positions(left.pairedProjections(byBucket)) ===
        Some((Some(Seq(1)), None)))
      // The identity-form position alone.
      assert(positions(left.pairedProjections(byKey)) ===
        Some((Some(Seq(0)), None)))
      // Both positions in the same order: nothing to project.
      assert(left.pairedProjections(both) === Some((left, both)))
      // Both positions in the other order: this side keeps its order and the other side is
      // reordered onto it.
      val reorderedPair = left.pairedProjections(reversed)
      assert(positions(reorderedPair) === Some((None, Some(Seq(1, 0)))))
      assert(reorderedPair.get._2.partitioning.expressions === Seq(x, bucketY))
      assert(left.isCompatibleWith(reorderedPair.get._2))
      // The projection is decided by the pair, so it is the same from the other side.
      assert(positions(byKey.pairedProjections(left)) ===
        Some((None, Some(Seq(0)))))

      // The unprojected layout covers every cluster key, so only the projection can fail the
      // co-partition key requirement: dropping `b` would leave it uncovered.
      withSQLConf(
          SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
        assert(left.partitioning.mayCoPartition(left.distribution))
        assert(left.pairedProjections(byBucket).isEmpty)
        // The mirror is refused by the check on `other`'s projection alone: only `left` is
        // projected there, and it is the side whose cluster key the projection drops. Asserting
        // it keeps a failure signal on the second admission check.
        assert(byBucket.pairedProjections(left).isEmpty)
        assert(left.pairedProjections(both) === Some((left, both)))
      }

      // A layout that may hold undeclared rows is never projected: it pairs only where the
      // matching keeps it whole and in its own order, and then only the other side is projected.
      val marked = KeyedShuffleSpec(
        left.partitioning.withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING))),
        left.distribution)
      assert(marked.pairedProjections(byBucket).isEmpty)
      assert(byBucket.pairedProjections(marked).isEmpty)
      val markedPair = reversed.pairedProjections(marked)
      assert(positions(markedPair) === Some((Some(Seq(1, 0)), None)))
      assert(markedPair.get._2 eq marked)
      assert(positions(marked.pairedProjections(reversed)) ===
        Some((None, Some(Seq(1, 0)))))
    }

    // Without the subset permission nothing is projected either.
    withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      assert(left.pairedProjections(byBucket).isEmpty)
      assert(left.pairedProjections(reversed).isEmpty)
      assert(left.pairedProjections(both) === Some((left, both)))
    }
  }

  test("SPARK-62737: maximumMatching finds a largest matching in preference order") {
    def matching(otherSize: Int, candidates: Seq[Int]*): Seq[(Int, Int)] =
      KeyedPartitioning.maximumMatching(candidates.toIndexedSeq, otherSize)

    // Nothing to match.
    assert(matching(0) === Nil)
    assert(matching(3) === Nil)
    assert(matching(0, Nil, Nil) === Nil)
    assert(matching(2, Nil, Nil) === Nil, "no position has a partner")

    // Sides that line up keep the alignment, even where other partners exist.
    assert(matching(3, Seq(0), Seq(1), Seq(2)) === Seq((0, 0), (1, 1), (2, 2)))
    assert(matching(2, Seq(0, 1), Seq(0, 1)) === Seq((0, 0), (1, 1)))
    // Reordered, dropped and contended positions.
    assert(matching(2, Seq(1), Seq(0)) === Seq((0, 1), (1, 0)))
    assert(matching(1, Nil, Seq(0)) === Seq((1, 0)))
    assert(matching(1, Seq(0), Seq(0)) === Seq((0, 0)), "the first position wins a shared partner")
    assert(matching(2, Seq(0, 1), Seq(0, 1), Seq(0, 1)) === Seq((0, 0), (1, 1)),
      "more positions than partners")
    // Partners the other side has but no position meets.
    assert(matching(8, Seq(7), Seq(3)) === Seq((0, 7), (1, 3)))

    // A position gives up a partner a later position needs, along a chain of moves.
    assert(matching(2, Seq(0, 1), Seq(0)) === Seq((0, 1), (1, 0)))
    assert(matching(3, Seq(0, 1), Seq(1, 2), Seq(0)) === Seq((0, 1), (1, 2), (2, 0)))

    // The candidate order is the preference, and the size of the matching overrides it.
    assert(matching(2, Seq(1, 0)) === Seq((0, 1)))
    assert(matching(2, Seq(1, 0), Seq(1)) === Seq((0, 0), (1, 1)))

    // Twenty positions that each meet every partner: no search, so this stays fast.
    assert(matching(20, Seq.fill(20)(0 until 20): _*) === (0 until 20).map(i => (i, i)))
    assert(matching(20, Seq.fill(21)(0 until 20): _*).size === 20)
  }

  test("SPARK-62737: maximumMatching agrees with an exhaustive search") {
    // The search the method avoids: each position tries its partners in order, then going
    // unpaired, and the first largest result wins.
    def exhaustive(candidates: IndexedSeq[Seq[Int]], i: Int, used: Set[Int]): Seq[(Int, Int)] = {
      if (i == candidates.length) {
        Nil
      } else {
        val options = candidates(i).filterNot(used).map { j =>
          (i, j) +: exhaustive(candidates, i + 1, used + j)
        } :+ exhaustive(candidates, i + 1, used)
        options.maxBy(_.length)
      }
    }
    val random = new scala.util.Random(62614)
    (1 to 2000).foreach { _ =>
      val size = random.nextInt(7)
      val otherSize = random.nextInt(7)
      val density = random.nextDouble()
      val candidates = IndexedSeq.fill(size) {
        random.shuffle((0 until otherSize).filter(_ => random.nextDouble() < density).toList)
      }
      assert(KeyedPartitioning.maximumMatching(candidates, otherSize) ===
        exhaustive(candidates, 0, Set.empty), s"candidates $candidates over $otherSize")
    }
  }

  test("SPARK-62737: positions that all meet every partner still pair as many as they can") {
    val p = $"p".int
    val a = $"a".int
    def bucketOf(e: Expression): TransformExpression =
      bucketTransform(TestBucketFunction, 4, e)
    // Every cluster key on the left is `a`, so each `bucket(4, a)` position meets all nine right
    // positions. The leading `bucket(4, p)` meets none, which keeps the pair from lining up by
    // index, so the matching is searched for, and all nine `bucket(4, a)` positions pair.
    val leftExpressions = bucketOf(p) +: Seq.fill(9)(bucketOf(a))
    val left = KeyedShuffleSpec(
      KeyedPartitioning(leftExpressions, Seq(InternalRow.fromSeq(leftExpressions.map(_ => 0)))),
      ClusteredDistribution(Seq.fill(9)(a)))
    val xs = (0 until 9).map(i => AttributeReference(s"x$i", IntegerType)())
    val right = KeyedShuffleSpec(
      KeyedPartitioning(xs.map(bucketOf), Seq(InternalRow.fromSeq(xs.map(_ => 0)))),
      ClusteredDistribution(xs))

    withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      val pair = left.pairedProjections(right)
      assert(pair.map { case (l, r) => (l.joinKeyPositions, r.joinKeyPositions) } ===
        Some((Some(1 to 9), None)))
    }
  }

  test("SPARK-62614: createShuffleSpec keeps an identity-form position") {
    val a = $"a".int
    val b = $"b".int
    val d = $"d".int
    val x = $"x".int
    val key = a + b
    val bucketD = bucketTransform(TestBucketFunction, 4, d)
    val bucketX = bucketTransform(TestBucketFunction, 4, x)
    val clustered = ClusteredDistribution(Seq(key, d))
    // `a + b` is its own cluster key, which `keyPositions` maps to nothing, while `bucket(4, d)`
    // maps through its reference. Deriving the projection from `keyPositions` alone dropped the
    // identity-form position and left a layout that neither keeps the keyed side's arity nor
    // pairs.
    val member = KeyedPartitioning(Seq(key, bucketD), Seq(InternalRow(2, 0), InternalRow(3, 1)))
    // A position covering no cluster key is still projected away. White-box: the fixture pins
    // `project` and `joinKeyPositions` directly.
    val withExtra = KeyedPartitioning(Seq(key, bucketX, bucketD),
      Seq(InternalRow(2, 0, 0), InternalRow(3, 1, 1)))
    assert(member.isGrouped && withExtra.isGrouped, "test setup")

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val spec = member.createShuffleSpec(clustered)
      assert(spec.joinKeyPositions.isEmpty, "both positions cover a cluster key")
      assert(spec.partitioning == member, s"the identity-form position is not projected, got $spec")

      val narrowed = withExtra.createShuffleSpec(clustered)
      assert(narrowed.joinKeyPositions.contains(Seq(0, 2)),
        s"only the uncovered position goes, got $narrowed")
      assert(narrowed.partitioning.expressions == Seq(key, bucketD))
    }
  }

  test("SPARK-62614: an identity-form layout serves as a template") {
    // `bucket(4, a)` clustered on itself, a shape only a hand-built distribution produces, since a
    // query cannot name a transform as its cluster key; a scan bucketed by the join key `a` is
    // clustered on `a`, the reference form. Only the identity form places this layout, and it lays
    // another child out on that child's key at the position. The transform is never rebuilt, so a
    // function Spark cannot evaluate is no obstacle, and the requirement is met by the expression
    // *being* the cluster key.
    val a = $"a".int
    val k = $"k".int
    val identityKey = bucketTransform(NonScalarBucketFunction, 4, a)
    val spec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(identityKey), Seq(InternalRow(1), InternalRow(2))),
      ClusteredDistribution(Seq(identityKey)))

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
      assert(spec.canCreatePartitioning, "the identity form places it")
      assert(spec.canEvaluatePartitioning, "nothing is rebuilt, so nothing is evaluated")
      val built = spec.createPartitioning(Seq(k)).asInstanceOf[KeyedPartitioning]
      assert(built.expressions == Seq(k), "the other side's key, as it stands")
    }
  }

  test("SPARK-62614: a transform-argument layout serves as a template") {
    // `bucket(4, a + b)` clustered on `a + b` is a transform applied to the cluster key itself.
    // Only the transform-argument form places it: the expression is not a cluster key, and it has
    // two references, so neither the identity nor the reference form matches. The template applies
    // the same function to the other child's key at that position.
    val a = $"a".int
    val b = $"b".int
    val k = $"k".int
    val compositeKey = a + b
    val bucket4 = bucketTransform(TestBucketFunction, 4, compositeKey)
    def spec(transform: TransformExpression): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(transform), Seq(InternalRow(0), InternalRow(1))),
      ClusteredDistribution(Seq(compositeKey)))
    val member = spec(bucket4)

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
      assert(member.canCreatePartitioning, "the transform-argument form places it")
      assert(member.canEvaluatePartitioning, "the rebuilt transform applies the same function")
      val built = member.createPartitioning(Seq(k)).asInstanceOf[KeyedPartitioning]
      // The bucket count is a child too, so it has to be kept next to the new argument.
      assert(built.expressions == Seq(bucketTransform(TestBucketFunction, 4, k)),
        "the same function applied to the other side's key")

      // The column argument, not the first child, gives the type a key is compared with: the
      // count is an `INT`, so reading it would store a `BIGINT` key as it is (`storedKey`).
      val longBucket = new FakeBucket
      val (la, lb, lk) = ($"a".long, $"b".long, $"k".long)
      val longMember = KeyedShuffleSpec(
        KeyedPartitioning(Seq(bucketTransform(longBucket, 4, la + lb)),
          Seq(InternalRow(0L), InternalRow(1L))),
        ClusteredDistribution(Seq(la + lb)))
      val longBuilt = longMember.createPartitioning(Seq(lk)).asInstanceOf[KeyedPartitioning]
      assert(longBuilt.expressions == Seq(bucketTransform(longBucket, 4, lk)),
        s"a key of the argument's type goes to the function as a value, got $longBuilt")

      // The rebuilt transform is evaluated, unlike the identity template's key expression.
      val nonEvaluable =
        spec(bucketTransform(NonScalarBucketFunction, 4, compositeKey))
      assert(nonEvaluable.canCreatePartitioning, "the form still places it")
      assert(!nonEvaluable.canEvaluatePartitioning, "the rebuilt transform is evaluated")
    }

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val bucketX = bucketTransform(TestBucketFunction, 4, $"x".int)
      val withExtra = KeyedPartitioning(Seq(bucket4, bucketX),
        Seq(InternalRow(0, 0), InternalRow(1, 1)))
      val narrowed = withExtra.createShuffleSpec(ClusteredDistribution(Seq(compositeKey)))
      assert(narrowed.joinKeyPositions.contains(Seq(0)),
        s"the transform-argument position stays and the uncovered one goes, got $narrowed")
      assert(narrowed.partitioning.expressions == Seq(bucket4))
      val kept = KeyedPartitioning(Seq(bucket4), Seq(InternalRow(0), InternalRow(1)))
        .createShuffleSpec(ClusteredDistribution(Seq(compositeKey)))
      assert(kept.joinKeyPositions.isEmpty && kept.partitioning.expressions == Seq(bucket4),
        s"the transform-argument position is a template position, got $kept")
    }
  }

  test("SPARK-62614: a transform template checks the argument type, not its reference type") {
    val a = $"a".int
    val key = a.cast(LongType)
    val transform = bucketTransform(new FakeBucket, 4, key)
    val layout = KeyedPartitioning(Seq(transform), Seq(InternalRow(1L)))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
      val spec = KeyedShuffleSpec(layout, ClusteredDistribution(Seq(key)))
      assert(spec.canCreatePartitioning && spec.canEvaluatePartitioning)
      val error = intercept[SparkException](spec.createPartitioning(Seq($"other".int)))
      assert(error.getCondition == "STORAGE_PARTITION_JOIN_KEY_TYPE_MISMATCH")
      assert(error.getMessageParameters.get("columnType") == "\"BIGINT\"")
      assert(error.getMessageParameters.get("keyType") == "\"INT\"")

      // A key of the argument's type, not of its reference's, goes to the function as a value.
      val fn = new FakeBucket
      val castSpec = KeyedShuffleSpec(
        KeyedPartitioning(Seq(bucketTransform(fn, 4, key)), Seq(InternalRow(1L))),
        ClusteredDistribution(Seq(key)))
      val other = $"other".long
      val built = castSpec.createPartitioning(Seq(other)).asInstanceOf[KeyedPartitioning]
      assert(built.expressions == Seq(bucketTransform(fn, 4, other)), built)

      // Replacing the argument when only `a` is a key would lose the cast.
      val unplaced = KeyedShuffleSpec(layout, ClusteredDistribution(Seq(a)))
      assert(!unplaced.canCreatePartitioning)
      assert(!unplaced.canEvaluatePartitioning)
    }
  }

  /** A `FakeBucket` that counts the calls of its `canonicalName()`. */
  private class CountingBucket extends FakeBucket {
    var canonicalNameCalls = 0
    override def canonicalName(): String = {
      canonicalNameCalls += 1
      super.canonicalName()
    }
  }

  test("SPARK-50593: a pair of transforms over bare columns is not read again over the key") {
    // A pair over two bare columns would read over the shared key as it reads as it is, so it is
    // not rebuilt over that key, which would ask the function for its canonical name again.
    val (a, b) = ($"a".long, $"b".long)
    def canonicalNameCalls(otherNumBuckets: Int): Int = {
      val fn = new CountingBucket
      val left = KeyedShuffleSpec(
        KeyedPartitioning(Seq(bucketTransform(fn, 8, a)), Seq(InternalRow(0L))),
        ClusteredDistribution(Seq(a)))
      val right = KeyedShuffleSpec(
        KeyedPartitioning(Seq(bucketTransform(fn, otherNumBuckets, b)), Seq(InternalRow(0L))),
        ClusteredDistribution(Seq(b)))
      left.isCompatibleWith(right)
      fn.canonicalNameCalls
    }
    // A pair that does not compare as it is asks no more often than one that does.
    assert(canonicalNameCalls(4) == canonicalNameCalls(8),
      s"${canonicalNameCalls(4)} calls against ${canonicalNameCalls(8)}")
  }

  test("SPARK-59436: plan strings truncate the per-partition origins as one argument") {
    val a = AttributeReference("a", IntegerType)()
    val keys = Seq.fill(8)(InternalRow(1))
    val partitioning = KeyedPartitioning(Seq(a), keys).withLayout(
      _.copy(ungroupingOrigins = Some(Seq(SPLIT_FOR_JOIN))))
    assert(partitioning.toString.endsWith(", false, false, SPLIT_FOR_JOIN)"))
    assert(partitioning.argString(2) == "[[1], [1], ... 6 more fields], false, false, " +
      "SPLIT_FOR_JOIN")
    val mixed = partitioning.withLayout(_.copy(ungroupingOrigins = Some(
      Seq.fill(4)(SPLIT_FOR_JOIN) ++ Seq.fill(4)(REPLICATED_FOR_JOIN))))
    val truncated = mixed.argString(2)
    assert(truncated == "[[1], [1], ... 6 more fields], false, false, " +
      "[SPLIT_FOR_JOIN, SPLIT_FOR_JOIN, ... 6 more fields]")
    assert(mixed.argString(0) ==
      "[... 8 more fields], false, false, [... 8 more fields]")
    assert(mixed.argString(8).endsWith(
      (Seq.fill(4)(SPLIT_FOR_JOIN) ++ Seq.fill(4)(REPLICATED_FOR_JOIN)).mkString("[", ", ", "]")))
    assert(truncated.sliding("SPLIT_FOR_JOIN".length).count(_ == "SPLIT_FOR_JOIN") == 2)
    assert(truncated.contains("more fields"), truncated)
  }

  test("SPARK-59671: the specs a side offers are the layouts it reports") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val cd = ClusteredDistribution(Seq(a))
    // An ungrouped member is offered where its layout says where the ungrouping comes from: one
    // side of an alignment keeps its splits and spreads them. A finished plan is judged on the
    // layouts it holds, so the reason is read off them rather than off a configuration.
    val spread = KeyedPartitioning(Seq(a), Seq(InternalRow(1), InternalRow(1), InternalRow(2)))
      .withLayout(_.copy(ungroupingOrigins =
        Some(Seq(SPLIT_FOR_JOIN))))
    val specs = PartitioningCollection.specsForPairing(spread, cd)
    assert(specs.size == 1, s"one member, one spec, got $specs")
    val spec = specs.head.asInstanceOf[KeyedShuffleSpec]
    assert((spec.partitioning eq spread) && spec.joinKeyPositions.isEmpty,
      s"its own layout, no projection to make, got $specs")

    // A member that does not say why it is ungrouped is waiting for the node that would settle it,
    // and a finished plan has none left to insert.
    val unsettled = spread.withLayout(_.copy(ungroupingOrigins = None))
    assert(PartitioningCollection.specsForPairing(unsettled, cd).isEmpty,
      "an ungrouped member is a plan only where a producer built one")

    // An origin is read for the distribution it is good for. A spread an ordering requirement is
    // read through is no side of a clustering, and a clustering is what asks here.
    val forOrdering = spread.withLayout(_.copy(ungroupingOrigins =
      Some(Seq(SPLIT_FOR_ORDERING))))
    assert(PartitioningCollection.specsForPairing(forOrdering, cd).isEmpty,
      "an origin a clustering does not read is not offered to it")

    // The side that repeats a key's whole group is the other half of that alignment, and it is
    // offered the same way.
    val repeat = spread.withLayout(_.copy(ungroupingOrigins =
      Some(Seq(REPLICATED_FOR_JOIN))))
    assert(PartitioningCollection.specsForPairing(repeat, cd).size == 1)

    // A count the operation pinned is asked as it stands, which `satisfies` asks for every member,
    // the ones whose layout says why they are ungrouped included.
    val four = KeyedPartitioning(Seq(a), (1 to 4).map(InternalRow(_)))
      .withLayout(_.copy(ungroupingOrigins = Some(Seq(SPLIT_FOR_JOIN))))
    assert(PartitioningCollection
      .specsForPairing(four, ClusteredDistribution(Seq(a), requiredNumPartitions = Some(4)))
      .size == 1, "the size the operation asks for is the one the member reports")
    assert(PartitioningCollection
      .specsForPairing(four, ClusteredDistribution(Seq(a), requiredNumPartitions = Some(3)))
      .isEmpty, "a member of another size does not serve the distribution")

    // The subset permission applies where the operation's keys are a subset of the member's
    // partitioning keys, so a member may carry an expression the operation does not cluster on. It
    // is offered as its own partitions under the key the operation clusters on: that expression is
    // left out, and no key is deduped or re-sorted for it.
    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val source = KeyedPartitioning(Seq(a, b), Seq(InternalRow(1, 1), InternalRow(2, 2)))
      val offered = PartitioningCollection.specsForPairing(source, cd)
        .head.asInstanceOf[KeyedShuffleSpec]
      assert(offered.partitioning.expressions === Seq(a) &&
        offered.partitioning.numPartitions === source.numPartitions &&
        offered.joinKeyPositions === Some(Seq(0)),
        s"the member's own partitions under the operation's key, got $offered")

      // A marked layout is never offered through a projection: the projecting half of `keysSatisfy`
      // excludes a marked member, so the keys an offered marked one carries are the keys its claim
      // is over.
      val marked = source.withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
      assert(PartitioningCollection.specsForPairing(marked, cd).isEmpty,
        "a marked member is not offered through a projection")
    }

    // A member whose keys do not cover the clustering is not offered, and a member that is not
    // keyed is asked for its own spec.
    val elsewhere = KeyedPartitioning(Seq(b), Seq(InternalRow(1), InternalRow(2)))
    assert(PartitioningCollection.specsForPairing(elsewhere, cd).isEmpty)
    assert(PartitioningCollection
      .specsForPairing(HashPartitioning(Seq(a), 2), cd).head.isInstanceOf[HashShuffleSpec])
  }

  test("SPARK-59671: carriers keep one agreed origin and grouping spends it") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val keys = Seq(InternalRow(1), InternalRow(1), InternalRow(2))
    def stamped(attr: AttributeReference, role: UngroupingOrigin): KeyedPartitioning =
      KeyedPartitioning(Seq(attr), keys).withLayout(
        _.copy(ungroupingOrigins = Some(Seq(role))))
    val spread = stamped(a, SPLIT_FOR_JOIN)
    val repeat = stamped(a, REPLICATED_FOR_JOIN)

    // Grouping spends the claim: the keys are unique afterwards, so there are no splits left to
    // spread and no group left to repeat, and a kept stamp would turn a sound pair of grouped
    // sides away in `isCompatibleWith`, which reads a stamp as one side of an ungrouped pair.
    assert(spread.toGrouped.isGrouped && spread.toGrouped.ungroupingOrigins.isEmpty)

    // A concatenation stands for the claim all of its members make: one role survives it, and
    // two roles stand for nothing.
    assert(KeyedPartitioning.concat(Seq(spread, spread)).ungroupingOrigins ===
      Some(Seq(SPLIT_FOR_JOIN)))
    assert(KeyedPartitioning.concat(Seq(spread, repeat)).ungroupingOrigins.isEmpty)

    // Members holding one role each agree however many partitions each holds it over, so the
    // concatenation of a side and a smaller side of it carries the role over the merged keys.
    val twoKeys = keys.take(2)
    val smaller = KeyedPartitioning(Seq(a), twoKeys).withLayout(
      l => l.copy(ungroupingOrigins = Some(Seq(SPLIT_FOR_JOIN))))
    assert(KeyedPartitioning.concat(Seq(spread, smaller)).ungroupingOrigins ===
      Some(Seq(SPLIT_FOR_JOIN)),
      "the role every member holds throughout carries over the whole concatenation")

    // A collection holds one canonical layout its members share, and it agrees the same way. An
    // aligned pair's joined output is the disagreeing case: the zip of a spread side and a
    // repeating side is a layout neither claim describes, so it comes out inert.
    val agreed = PartitioningCollection.fromPartitionings(
      Seq(spread, stamped(b, SPLIT_FOR_JOIN)))
    assert(agreed.partitionings.forall(p => p.asInstanceOf[KeyedPartitioning]
      .ungroupingOrigins === Some(Seq(SPLIT_FOR_JOIN))),
      "one role, one canonical layout")
    val joined = PartitioningCollection.fromPartitionings(Seq(spread, repeat))
    assert(joined.partitionings.forall(_.asInstanceOf[KeyedPartitioning]
      .ungroupingOrigins.isEmpty), "two roles agree on nothing")
  }

  test("SPARK-59671: roles are held per partition, and a merge keeps them as they agree") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    // Key 1 in two slots and key 2 in one: the runs a key's roles cover.
    val keys = Seq(InternalRow(1), InternalRow(1), InternalRow(2))
    val spreadKey1 = Seq(SPLIT_FOR_JOIN, SPLIT_FOR_JOIN, REPLICATED_FOR_JOIN)
    def mixed(attr: AttributeReference, roles: Seq[UngroupingOrigin]): KeyedPartitioning =
      KeyedPartitioning(Seq(attr), keys)
        .withLayout(_.copy(ungroupingOrigins = Some(roles)))

    // One node's own roles: it spreads key 1 and repeats key 2, so it takes no single role, and
    // the pairing reads the sequence rather than one value per layout.
    assert(mixed(a, spreadKey1).ungroupingOrigins.contains(spreadKey1))
    // A collection's members are alternatives describing the same partitions, so the claim
    // survives where they agree on it, key by key.
    val agreed = PartitioningCollection.fromPartitionings(
      Seq(mixed(a, spreadKey1), mixed(b, spreadKey1)))
    assert(agreed.partitionings.forall(
      _.asInstanceOf[KeyedPartitioning].ungroupingOrigins.contains(spreadKey1)),
      "the members agree on every key, so they keep the claim")
    val disagreed = PartitioningCollection.fromPartitionings(
      Seq(mixed(a, spreadKey1), mixed(b, spreadKey1.reverse)))
    assert(disagreed.partitionings.forall(
      _.asInstanceOf[KeyedPartitioning].ungroupingOrigins.isEmpty),
      "two role sequences agree on nothing")

    // A concatenation merges layouts that describe different partitions, so a varying claim has
    // no one role to carry over it and goes; a uniform one every member makes survives.
    assert(KeyedPartitioning.concat(Seq(mixed(a, spreadKey1), mixed(b, spreadKey1)))
      .ungroupingOrigins.isEmpty)
    val uniform = mixed(a, spreadKey1).withLayout(l => l.copy(ungroupingOrigins =
        Some(Seq(SPLIT_FOR_JOIN))))
    assert(KeyedPartitioning.concat(Seq(uniform, uniform)).ungroupingOrigins ===
      Some(Seq(SPLIT_FOR_JOIN)),
      "one role every member makes survives the concatenation")
  }

  test("SPARK-59671: an ordering reads sorted keys, a clustering reads the pairing") {
    val a = AttributeReference("a", IntegerType)()
    def layout(keys: Seq[Int], role: Option[UngroupingOrigin]): KeyedPartitioning =
      KeyedPartitioning(Seq(a), keys.map(InternalRow(_))).withLayout { l =>
        role.fold(l.copy(ungroupingOrigins = None))(r =>
          l.copy(ungroupingOrigins = Some(Seq(r))))
      }
    val sorted = Seq(1, 1, 2)
    val ordering = OrderedDistribution(Seq(SortOrder(a, Ascending)))
    val clustered = ClusteredDistribution(Seq(a))

    withSQLConf(SQLConf.V2_BUCKETING_SORTING_ENABLED.key -> "true") {
      // An ordering pairs no partition with another, so it asks no settling, but it does ask
      // the keys to ascend, which a grouped layout has by construction and an ungrouped one
      // only where something sorted it.
      assert(layout(sorted, None).satisfies(ordering))
      assert(layout(sorted, Some(SPLIT_FOR_ORDERING)).satisfies(ordering))
      assert(!layout(Seq(1, 2, 1, 2), None).satisfies(ordering),
        "an ungrouped layout nothing sorted does not claim an ordering")
      assert(!layout(Seq(2, 1), None).satisfies(ordering),
        "a grouped layout whose keys do not ascend does not claim an ordering")
      // The two pairing roles were built for a clustering, not for an ordering.
      assert(!layout(sorted, Some(SPLIT_FOR_JOIN)).satisfies(ordering))
      assert(!layout(sorted, Some(REPLICATED_FOR_JOIN)).satisfies(ordering))
      // A clustering asks that a key's rows share a partition, which no ungrouped layout gives
      // on its own: an alignment side's stamp is read where the pair is judged
      // (`specsForPairing`, pinned above), not here.
      Seq(None, Some(SPLIT_FOR_ORDERING), Some(SPLIT_FOR_JOIN), Some(REPLICATED_FOR_JOIN)).foreach {
        role => assert(!layout(sorted, role).satisfies(clustered))
      }
      assert(layout(Seq(1, 2), None).satisfies(clustered),
        "a grouped layout answers a clustering as it stands")
    }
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
      spec: LeafShuffleSpec,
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
    val bucket12 = bucketTransform(TestBucketFunction, 12, a)
    val bucket8 = bucketTransform(TestBucketFunction, 8, a)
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

  test("SPARK-60522: KeyedShuffleSpec refuses a transform Spark cannot evaluate") {
    // A connector may bind its partition transform to a `BoundFunction` that is not a
    // `ScalarFunction`, or to a `ScalarFunction` whose `produceResult` is inherited, which
    // resolving it does not find. `TransformExpression.eval` cannot run either, so an identity
    // side is not reduced onto it and no other child is shuffled onto it. The gates answer that
    // without throwing, since they are asked of candidates that may not be chosen.
    val nonScalarBucket = NonScalarBucketFunction
    abstract class BucketBase extends ScalarFunction[Int] {
      override def produceResult(input: InternalRow): Int = input.getInt(1)
    }
    // Declares the bucket count too, so that only the inherited `produceResult` refuses it.
    val inheritedBucket = new BucketBase {
      override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
    }
    val a = $"a".int
    def spec(expression: Expression): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(expression), Seq(InternalRow(1))), ClusteredDistribution(Seq(a)))
    val identity = spec(a)

    Seq(
      ("scalar", TestBucketFunction, true),
      ("non-scalar", nonScalarBucket, false),
      ("inherited produceResult", inheritedBucket, false)
    ).foreach {
      case (name, fn, evaluable) =>
        val bucket = spec(bucketTransform(fn, 4, a))
        withSQLConf(
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
          assert(identity.areKeysCompatible(bucket, allowReduce = true) == evaluable, name)
          assert(bucket.areKeysCompatible(identity, allowReduce = true) == evaluable, name)
        }
        withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
          assert(bucket.canCreatePartitioning, s"$name: a layout as it stands")
          assert(bucket.canEvaluatePartitioning == evaluable, name)
        }
    }
  }

  test("SPARK-60027: KeyedShuffleSpec refuses a transform whose arguments miss its input types") {
    // Nothing casts a transform's arguments, the bucket count included, to its function's
    // `inputTypes()` after analysis, so the call would get the raw values. So the gates require
    // the arguments to suit the input types in number and type: types stored alike go as they
    // are, apart from two datetime or interval types, see the table below, and a narrower numeric
    // argument, integral or floating-point, is cast, which gives the value Java's widening gave a
    // magic `invoke`. Anything else is refused.
    def bucketFunction(declared: DataType*): ScalarFunction[Int] = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = declared.toArray
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    def spec(expression: Expression, key: InternalRow): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(expression), Seq(key)),
      ClusteredDistribution(expression.references.toSeq))

    // (the function's input types, the column's type, whether Spark can evaluate the transform)
    Seq(
      (Seq(IntegerType, LongType), LongType, true),
      (Seq(IntegerType, LongType), IntegerType, true),
      (Seq(IntegerType, LongType), ShortType, true),
      // A wider floating-point type too, which a magic `invoke` got from Java's widening.
      (Seq(IntegerType, DoubleType), IntegerType, true),
      (Seq(IntegerType, DoubleType), LongType, true),
      (Seq(IntegerType, IntegerType), DoubleType, false),
      (Seq(IntegerType, IntegerType), LongType, false),
      (Seq(IntegerType, StringType), IntegerType, false),
      (Seq(LongType, LongType), LongType, true),
      (Seq(ShortType, LongType), LongType, false),
      (Seq(LongType), LongType, false),
      (Seq(IntegerType, LongType, LongType), LongType, false),
      // A `CHAR`, `VARCHAR` or `STRING` is held as a string of its collation, so it suits any of
      // them of that collation. Not another collation, which compares strings differently.
      (Seq(IntegerType, StringType), VarcharType(10), true),
      (Seq(IntegerType, StringType), CharType(5), true),
      (Seq(IntegerType, VarcharType(5)), StringType, true),
      (Seq(IntegerType, StringType), StringType("UTF8_LCASE"), false),
      (Seq(IntegerType, StringType("UTF8_LCASE")), VarcharType(10), false),
      // A decimal suits a declared decimal of its scale, so that its unscaled digits are what a
      // function reads, at the top level at any precision. Not one of another scale.
      (Seq(IntegerType, DecimalType(38, 2)), DecimalType(10, 2), true),
      (Seq(IntegerType, DecimalType(38, 18)), DecimalType(10, 2), false),
      (Seq(IntegerType, DecimalType(10, 2)), DecimalType(5, 0), false),
      // A `DATE` and a `TIMESTAMP` are held as an `INT` and a `BIGINT`, so they suit those.
      (Seq(IntegerType, IntegerType), DateType, true),
      (Seq(IntegerType, LongType), TimestampType, true),
      (Seq(IntegerType, DecimalType(10, 2)), DecimalType(38, 18), false),
      (Seq(IntegerType, DecimalType(10, 4)), DecimalType(10, 2), false)
    ).foreach { case (declared, columnType, evaluable) =>
      val name = s"${declared.mkString("(", ", ", ")")} over $columnType"
      val column = AttributeReference("k", columnType)()
      val bucket = spec(
        bucketTransform(bucketFunction(declared: _*), 4, column), InternalRow(1))
      // The key is a placeholder: compatibility compares partition keys only when they are unknown.
      val identity = spec(column, InternalRow(1))
      withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        assert(identity.areKeysCompatible(bucket, allowReduce = true) == evaluable, name)
        assert(bucket.areKeysCompatible(identity, allowReduce = true) == evaluable, name)
      }
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
        assert(bucket.canCreatePartitioning, s"$name: a layout as it stands")
        assert(bucket.canEvaluatePartitioning == evaluable, name)
      }
    }

    // A `years`-like transform over a datetime or interval column. A `DATE` matches only a
    // declared `DATE`, as Iceberg's `years` declares, and an `INT`, which a `DATE` is held as. Not
    // a `TIMESTAMP`, as the test catalog's `years` declares, which is held as a `BIGINT`, since
    // its cast takes the session time zone. Nor a `TIMESTAMP_NTZ`, also held as a `BIGINT`.
    // SPARK-60813 and SPARK-61650: two datetime or interval types go as they are only where
    // `TransformExpression.datetimeCastKeepsValue` says. A datetime type against the integer it
    // is held as is taken as it is.
    // (the column's type, the function's input type, whether Spark can evaluate the transform)
    Seq(
      (DateType, DateType, true),
      (DateType, TimestampType, false),
      (DateType, IntegerType, true),
      (DateType, TimestampNTZType, false),
      (TimeType(), TimestampType, false),
      (TimeType(), TimestampNTZType, false),
      (TimeType(), DayTimeIntervalType(), false),
      (YearMonthIntervalType(), DateType, false),
      (DayTimeIntervalType(), TimestampType, false),
      (TimestampNTZType, TimestampType, false),
      (TimestampType, TimestampNTZType, false),
      (TimeType(3), TimeType(6), true),
      (TimeType(6), TimeType(3), false),
      (DayTimeIntervalType(0, 1), DayTimeIntervalType(), true),
      (DayTimeIntervalType(), DayTimeIntervalType(0, 1), false),
      (YearMonthIntervalType(0, 0), YearMonthIntervalType(), true),
      (YearMonthIntervalType(), YearMonthIntervalType(0, 0), false),
      (TimestampNTZNanosType(7), TimestampNTZNanosType(9), true),
      (TimestampNTZNanosType(9), TimestampNTZNanosType(7), false),
      (TimestampLTZNanosType(7), TimestampLTZNanosType(9), true),
      (TimestampType, LongType, true),
      (YearMonthIntervalType(), IntegerType, true)
    ).foreach { case (columnType, declared, evaluable) =>
      val name = s"$columnType against $declared"
      val column = AttributeReference("c", columnType)()
      val years = spec(
        TransformExpression(bucketFunction(declared), Seq(column), BitSet.empty), InternalRow(1))
      val identity = spec(column, InternalRow(1))
      withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        assert(identity.areKeysCompatible(years, allowReduce = true) == evaluable, name)
        assert(years.areKeysCompatible(identity, allowReduce = true) == evaluable, name)
      }
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
        assert(years.canEvaluatePartitioning == evaluable, name)
      }
    }
  }

  test("SPARK-60522: createPartitioning refuses a layout Spark cannot evaluate") {
    // `canCreatePartitioning` answers for a layout read as it stands, which evaluates nothing, so
    // a caller that shuffles a child onto the layout has to ask `canEvaluatePartitioning` too.
    // One that does not fails while planning, not on an executor.
    val nonScalar = NonScalarBucketFunction
    val a = $"a".int
    val spec = KeyedShuffleSpec(KeyedPartitioning(
      Seq(bucketTransform(nonScalar, 4, a)), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(a)))
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      assert(spec.canCreatePartitioning && !spec.canEvaluatePartitioning)
      val e = intercept[AssertionError](spec.createPartitioning(Seq($"b".int)))
      assert(e.getMessage.contains("Cannot shuffle a child onto a layout Spark cannot evaluate"))
    }
  }

  test("SPARK-62319: what resolving the call over the other key throws is the error's cause") {
    // `canEvaluatePartitioning` resolves the layout's own call first, so connector code that
    // throws only on a later call gets here. The call is asked quietly, so the error carries it.
    var broken = false
    val function = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] =
        if (broken) throw new IllegalStateException("connector bug")
        else Array(IntegerType, IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    val a = $"a".int
    val spec = KeyedShuffleSpec(KeyedPartitioning(
      Seq(bucketTransform(function, 4, a)), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(a)))
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      assert(spec.canCreatePartitioning && spec.canEvaluatePartitioning)
      broken = true
      val e = intercept[SparkException](spec.createPartitioning(Seq($"b".int)))
      assert(e.getCondition == "STORAGE_PARTITION_JOIN_KEY_TYPE_MISMATCH")
      assert(e.getCause.getMessage == "connector bug")
    }
  }

  test("SPARK-60027: a layout over a nested column places the rows of a more nullable key") {
    // A join compares two keys that differ only in nullability without a cast, so the side
    // shuffled onto a layout can have a more nullable key than the column the layout's transform
    // is over. The partitioning built over that key is evaluated on each of its rows, so it has to
    // take the key as the function did before the input type check.
    def nestedBucket(declared: DataType)(value: InternalRow => Int): ScalarFunction[Int] =
      new ScalarFunction[Int] {
        override def inputTypes(): Array[DataType] = Array(IntegerType, declared)
        override def resultType(): DataType = IntegerType
        override def name(): String = "bucket"
        override def canonicalName(): String = "test.bucket"
        override def produceResult(input: InternalRow): Int =
          Math.floorMod(value(input), input.getInt(0))
      }
    val notNullStruct = new StructType().add("a", IntegerType, nullable = false)
    Seq(
      (notNullStruct, new StructType().add("a", IntegerType, nullable = true),
        nestedBucket(notNullStruct)(_.getStruct(1, 1).getInt(0)), InternalRow(5)),
      (ArrayType(IntegerType, containsNull = false), ArrayType(IntegerType, containsNull = true),
        nestedBucket(ArrayType(IntegerType, containsNull = false))(_.getArray(1).getInt(0)),
        new GenericArrayData(Array[Any](5))),
      (MapType(IntegerType, IntegerType, valueContainsNull = false),
        MapType(IntegerType, IntegerType, valueContainsNull = true),
        nestedBucket(MapType(IntegerType, IntegerType, valueContainsNull = false))(
          _.getMap(1).valueArray().getInt(0)),
        ArrayBasedMapData(Map(1 -> 5)))
    ).foreach { case (columnType, keyType, fn, value) =>
      val k = AttributeReference("k", columnType)()
      val r = AttributeReference("r", keyType)()
      val spec = KeyedShuffleSpec(KeyedPartitioning(
        Seq(bucketTransform(fn, 4, k)), Seq(InternalRow(1))),
        ClusteredDistribution(Seq(k)))
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
        assert(spec.canCreatePartitioning && spec.canEvaluatePartitioning, s"$columnType")
        val built = spec.createPartitioning(Seq(r)).asInstanceOf[KeyedPartitioning]
        val bound = BindReferences.bindReference(built.expressions.head, Seq(r))
        assert(bound.eval(InternalRow(value)) == 1, s"$columnType placing a $keyType key")
      }
    }
  }

  test("SPARK-60027: an identity side whose struct differs only in nullability is reduced") {
    // A join compares two structs that differ only in nullability without a cast, so they pair,
    // and the reduce evaluates the transform over the identity side's column. It is taken in
    // either direction of nullability, and with the identity side on either side of the pair, as
    // it was before the input type check: a function declaring a non-nullable field gets the
    // values a nullable one holds.
    val notNull = new StructType().add("x", IntegerType, nullable = false)
    val nullable = new StructType().add("x", IntegerType, nullable = true)
    def structBucket(declared: DataType): ScalarFunction[Int] = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, declared)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int =
        Math.floorMod(input.getStruct(1, 1).getInt(0), input.getInt(0))
    }
    def reduce(reducer: Option[Seq[Option[KeyReducer]]]): Any =
      reducer.get.head.get.reducer.asInstanceOf[Reducer[Any, Any]].reduce(InternalRow(5))
    Seq(notNull -> nullable, nullable -> notNull).foreach { case (transformType, identityType) =>
      val k = AttributeReference("k", transformType)()
      val a = AttributeReference("a", identityType)()
      val bucket = KeyedShuffleSpec(KeyedPartitioning(
        Seq(bucketTransform(structBucket(transformType), 4, k)),
        Seq(InternalRow(1))), ClusteredDistribution(Seq(k)))
      val identity = KeyedShuffleSpec(KeyedPartitioning(Seq(a), Seq(InternalRow(InternalRow(5)))),
        ClusteredDistribution(Seq(a)))
      val name = s"transform over $transformType, identity $identityType"
      withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        assert(identity.areKeysCompatible(bucket, allowReduce = true), name)
        assert(bucket.areKeysCompatible(identity, allowReduce = true), name)
        assert(reduce(identity.reducersBothWays(bucket)._1) == 1, name)
        assert(reduce(bucket.reducersBothWays(identity)._2) == 1, name)
      }
    }
  }

  test("SPARK-59971: canCreatePartitioning: KeyedShuffleSpec requires all the cluster keys") {
    val a = $"a".int
    val b = $"b".int
    val distribution = ClusteredDistribution(Seq(a, b))
    def spec(expressions: Expression*): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(expressions, Seq(InternalRow.fromSeq(expressions.map(_ => 1)))),
      distribution)
    val bucketA = bucketTransform(TestBucketFunction, 4, a)

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
      // Key order does not matter, and a transform covers the column it is over.
      Seq(spec(a, b), spec(b, a), spec(bucketA, b)).foreach { s =>
        assert(s.canCreatePartitioning, s"${s.partitioning.expressions} covers [a, b]")
      }
      Seq(spec(a), spec(bucketA)).foreach { s =>
        assert(!s.canCreatePartitioning, s"${s.partitioning.expressions} does not cover b")
      }
      // The same specs are accepted without the requirement, so it is what turns them away.
      withSQLConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
        Seq(spec(a), spec(bucketA)).foreach { s =>
          assert(s.canCreatePartitioning, s"${s.partitioning.expressions} without the requirement")
        }
      }
    }
  }

  test("SPARK-59971: the V2 co-partition key requirement overrides the general one") {
    val a = $"a".int
    val b = $"b".int
    val distribution = ClusteredDistribution(Seq(a, b))
    val keyed = KeyedShuffleSpec(KeyedPartitioning(Seq(a), Seq(InternalRow(1))), distribution)
    val hashed = HashShuffleSpec(HashPartitioning(Seq(a), 4), distribution)
    val v2Key = SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key

    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      // Unset, the V2 config follows the general one.
      Seq(true, false).foreach { requireAll =>
        withSQLConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> requireAll.toString) {
          assert(keyed.canCreatePartitioning == !requireAll, s"requireAll = $requireAll")
        }
      }
      // Set, it decides for a keyed spec only. A hash spec still follows the general config.
      withSQLConf(
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true",
          v2Key -> "false") {
        assert(keyed.canCreatePartitioning, "the V2 config lifts the requirement")
        assert(!hashed.canCreatePartitioning, "a hash spec keeps the general requirement")
      }
      withSQLConf(
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
          v2Key -> "true") {
        assert(!keyed.canCreatePartitioning, "the V2 config keeps the requirement")
        assert(hashed.canCreatePartitioning, "a hash spec follows the general config")
      }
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
      assert(spec.joinKeyPositions === Some(Seq(0)))
      assert(spec.partitioning.partitionKeys.map(_.row.getInt(0)) === Seq(2020, 2021))
    }
  }

  test("SPARK-59256: createShuffleSpec reports no projection when it changes nothing") {
    val a = $"a".int
    val b = $"b".int
    val distribution = ClusteredDistribution(Seq(a, b))
    val sortedKeys = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 1))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      // Every position is a cluster key and the keys are already grouped and sorted, so the
      // projection and the regrouping both rebuild this partitioning. Reporting positions here
      // would make a consumer insert a `GroupPartitionsExec` that projects nothing.
      val unchanged = KeyedPartitioning(Seq(a, b), sortedKeys).createShuffleSpec(distribution)
      assert(unchanged.joinKeyPositions === None)
      assert(unchanged.partitioning == KeyedPartitioning(Seq(a, b), sortedKeys))

      // The same positions, but the keys arrive unsorted, so `toGrouped` reorders them. That is a
      // different partitioning, and the positions say so. This is why the question is not simply
      // whether every position was kept.
      val resorted = KeyedPartitioning(Seq(a, b), sortedKeys.reverse)
        .createShuffleSpec(distribution)
      assert(resorted.joinKeyPositions === Some(Seq(0, 1)))
      assert(resorted.partitioning.partitionKeys.map(_.row.getInt(1)) === Seq(1, 2, 1))

      // And a position that is no cluster key is dropped, which has always been reported.
      val narrowed = KeyedPartitioning(Seq(a, $"z".int), sortedKeys)
        .createShuffleSpec(ClusteredDistribution(Seq(a)))
      assert(narrowed.joinKeyPositions === Some(Seq(0)))
    }
  }

  test("areKeysCompatible: unknown partition keys only allow a subset of the declared keys") {
    val a = $"a".int
    val distribution = ClusteredDistribution(Seq(a))
    def routing(hasUnknown: Boolean): Option[UnknownKeysOrigin] =
      Option.when(hasUnknown)(HASH_ROUTING)
    def keyedSpec(
        keys: Seq[Int],
        hasUnknown: Boolean = false): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(a), keys.map(k => InternalRow(k)))
        .withLayout(_.copy(unknownKeysOrigin = routing(hasUnknown))), distribution)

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
    // A stand-in for a connector partition function such as `bucket`.
    // `TransformExpression.isSameFunction` compares its canonical name and argument shapes,
    // literal parameters included. An identity-vs-transform pair also asks whether Spark can
    // evaluate it, so it declares the bucket count and the value and implements `produceResult`,
    // rather than relying on the mixin forwarder to the default one.
    val bucketFn = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "test.bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int =
        Math.floorMod(input.getLong(1), input.getInt(0).toLong).toInt
    }
    def bucket(numBuckets: Int, expr: Expression): TransformExpression =
      bucketTransform(bucketFn, numBuckets, expr)

    val a = $"a".long
    val distribution = ClusteredDistribution(Seq(a))
    def routing(hasUnknown: Boolean): Option[UnknownKeysOrigin] =
      Option.when(hasUnknown)(HASH_ROUTING)
    def bucketSpec(
        keys: Seq[Long],
        hasUnknown: Boolean = false): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(bucket(4, a)), keys.map(k => InternalRow(k)))
        .withLayout(_.copy(unknownKeysOrigin = routing(hasUnknown))), distribution)
    def keyedSpec(
        keys: Seq[Long],
        hasUnknown: Boolean = false): KeyedShuffleSpec = KeyedShuffleSpec(
      KeyedPartitioning(Seq(a), keys.map(k => InternalRow(k)))
        .withLayout(_.copy(unknownKeysOrigin = routing(hasUnknown))), distribution)

    // `isTransformExpressionCompatible` admits an identity-vs-transform pair when compatible
    // transforms are allowed, but then the two sides' partition keys live in different domains:
    // raw values on the identity side and bucket ids on the transform side. The unknown-keyed
    // subset test would compare unrelated numbers, so the marker path must require the same
    // partition function per position instead.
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
    val flip = spec(TransformExpression(FlipLowBitFunction, Seq(a), BitSet.empty))
    assert(identity.partitioning.layout.describesSameKeys(flip.partitioning.layout),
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
      val bucket8 = bucketTransform(bucketFn, 8, a)
      val bucket4 = bucketTransform(bucketFn, 4, a)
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

  test("KeyLayout: the key list is asked in order, the layout state beside it") {
    val a = $"a".long
    def layout(keys: Long*): KeyLayout =
      KeyedPartitioning(Seq(a), keys.map(InternalRow(_))).layout
    val ascending = layout(1L, 2L)
    val descending = layout(2L, 1L)
    assert(!ascending.describesSameKeys(descending), "the lists differ in order")
    assert(ascending.describesSameLayoutState(descending))
    // Repeats change the layout state: a repeated key means the layout is ungrouped.
    assert(!ascending.describesSameLayoutState(layout(1L, 1L, 2L)),
      "a repeated key means the layout is not grouped")
    val collapsed = ascending.copy(isCollapsed = true)
    assert(!ascending.describesSameLayoutState(collapsed))
    // The key types are part of the comparison: two empty key lists compare equal whatever they
    // describe, so the type clause is the only thing that separates these.
    val otherKey = $"b".int
    def otherLayout(keys: Int*): KeyLayout =
      KeyedPartitioning(Seq(otherKey), keys.map(InternalRow(_))).layout
    assert(!ascending.describesSameKeys(otherLayout(1, 2)))
    assert(!layout().describesSameKeys(otherLayout()))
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
      bucketTransform(fn, numBuckets, argument)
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
    Seq(a + b, bucketTransform(new FakeBucket, 4, a + b)).foreach { e =>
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

  test("SPARK-62561: a layout placed by its own cluster key pairs as it stands") {
    // A one-side shuffle builds the shuffled side's layout on its own join key expression, which
    // can be over several columns. `keyPositions` maps that expression to nothing, yet the layout
    // is placed by the key it *is*, and `keysSatisfy` admits the form. Pairing it with the keyed
    // side must take it as it stands; otherwise the rule shuffles it onto the keys it already has.
    val id = $"id".int
    val otherId = $"otherId".int
    val a = $"a".int
    val b = $"b".int
    val key = a + b
    val otherKey = $"k".int
    val left = KeyedShuffleSpec(
      KeyedPartitioning(Seq(key), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(id, key)))
    val right = KeyedShuffleSpec(
      KeyedPartitioning(Seq(otherKey), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(otherId, otherKey)))

    assert(left.keyPositions.forall(_.isEmpty), "test setup: two references map to no position")
    assert(left.isCompatibleWith(right) && right.isCompatibleWith(left))
    assert(left.areKeysCompatible(right, allowReduce = false))

    // The mark a one-side shuffle leaves does not change the answer: the other side's declared
    // keys are a subset of the marked side's, which is what the unknown-key rule asks for.
    val marked = left.copy(partitioning =
      left.partitioning.withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING))))
    assert(marked.isCompatibleWith(right))
    // Two marked sides pair only while both still route their undeclared rows by the hash.
    val lost = right.copy(partitioning =
      right.partitioning.withLayout(_.copy(unknownKeysOrigin = Some(ROUTING_LOST))))
    assert(!marked.isCompatibleWith(lost), "routing lost on the other side")

    // Equal positions are not enough: both layouts have to describe the same partition keys.
    val otherKeys = KeyedShuffleSpec(
      KeyedPartitioning(Seq(otherKey), Seq(InternalRow(2))),
      ClusteredDistribution(Seq(otherId, otherKey)))
    assert(!left.isCompatibleWith(otherKeys), "different partition key rows")

    // The partition count is checked as well.
    val morePartitions = KeyedShuffleSpec(
      KeyedPartitioning(Seq(otherKey), Seq(InternalRow(1), InternalRow(2))),
      ClusteredDistribution(Seq(otherId, otherKey)))
    assert(!left.isCompatibleWith(morePartitions), "different partition counts")

    // Both expressions have to be the key at the same position.
    val swapped = KeyedShuffleSpec(
      KeyedPartitioning(Seq(otherKey), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(otherKey, otherId)))
    assert(!left.isCompatibleWith(swapped), "position 1 against position 0")

    // A transform over the key is not the key, and still needs the shuffle.
    val transformed = KeyedShuffleSpec(
      KeyedPartitioning(
        Seq(bucketTransform(TestBucketFunction, 4, key)), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(id, key)))
    assert(!transformed.isCompatibleWith(right))

    // A transform that *is* the cluster key of its distribution pairs the same way.
    val bucketA = bucketTransform(TestBucketFunction, 4, a)
    val bucketB = bucketTransform(TestBucketFunction, 4, b)
    val byBucket = KeyedShuffleSpec(
      KeyedPartitioning(Seq(bucketA), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(bucketA)))
    val byBucketOther = KeyedShuffleSpec(
      KeyedPartitioning(Seq(bucketB), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(bucketB)))
    assert(byBucket.isCompatibleWith(byBucketOther))

    // A transform over an argument that is not a bare column does not pair as its own key:
    // `canPairAsItsKey` refuses it. It would pair through the transform's argument when that
    // argument is a cluster key, which this distribution does not name.
    val overExpression = bucketTransform(TestBucketFunction, 4, key)
    val byOverExpression = KeyedShuffleSpec(
      KeyedPartitioning(Seq(overExpression), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(overExpression)))
    assert(!byOverExpression.isCompatibleWith(byOverExpression))
  }

  test("SPARK-62615: a transform pairs through the key it is applied to") {
    val a = $"a".int
    val b = $"b".int
    val x = $"x".int
    val y = $"y".int
    def bucketOf(e: Expression): TransformExpression =
      bucketTransform(TestBucketFunction, 4, e)
    def specOf(transform: TransformExpression, key: Expression): KeyedShuffleSpec =
      KeyedShuffleSpec(
        KeyedPartitioning(Seq(transform), Seq(InternalRow(1))),
        ClusteredDistribution(Seq(key)))

    // Both take the shared key as the transform's argument, so one function of one key space.
    val overSum = specOf(bucketOf(a + b), a + b)
    val overSumOther = specOf(bucketOf(x + y), x + y)
    assert(overSum.isCompatibleWith(overSumOther))
    assert(overSumOther.isCompatibleWith(overSum))

    // The argument is not the key, so the same function is not one key space.
    assert(!specOf(bucketOf(b + 1), b).isCompatibleWith(specOf(bucketOf(x), x)))

    // The key positions differ: the first is a function of position 0 and the second of
    // position 1, so they are not compatible at either index.
    val first = KeyedShuffleSpec(
      KeyedPartitioning(Seq(bucketOf(b - 1)), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(b - 1, b)))
    val second = KeyedShuffleSpec(
      KeyedPartitioning(Seq(bucketOf(x + 1)), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(x, x + 1)))
    assert(!first.areKeysCompatible(second, allowReduce = true))

    // A function of the key that is not the key itself is not admitted: the positional
    // predicates do not recognize it either, so `satisfies` stays false and no consumer keeps a
    // layout it cannot project.
    val c = $"c".int
    val nested = KeyedShuffleSpec(
      KeyedPartitioning(Seq(bucketTransform(TestBucketFunction, 4, Abs(b + c))),
        Seq(InternalRow(1))),
      ClusteredDistribution(Seq(b + c)))
    assert(!nested.partitioning.satisfies(nested.distribution))
    assert(nested.partitioning.positionsCoveringClusterKeys(nested.distribution).isEmpty)
  }

  test("SPARK-62561: a side placed by its own key does not pair with a function of the other key") {
    // `byItsKey` places rows by `bucketOfA`, its own join key, and `byFunctionOfKey` by
    // `bucketOfB`, a function of its join key `b`. The join `bucket(4, a) = b` puts a matching row
    // under `bucket(4, a)` on one side and under `bucket(4, b)` on the other, so the two transforms
    // are not one key space and pairing them on the function alone loses the row.
    val a = $"a".int
    val b = $"b".int
    val bucketOfA = bucketTransform(TestBucketFunction, 4, a)
    val bucketOfB = bucketTransform(TestBucketFunction, 4, b)
    val byItsKey = KeyedShuffleSpec(
      KeyedPartitioning(Seq(bucketOfA), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(bucketOfA)))
    val byFunctionOfKey = KeyedShuffleSpec(
      KeyedPartitioning(Seq(bucketOfB), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(b)))

    assert(byItsKey.keyPositions.forall(_.isEmpty),
      "test setup: the identity side maps to no reference")
    assert(byFunctionOfKey.keyPositions.exists(_.nonEmpty),
      "test setup: the other side is a function of its key")
    assert(!byItsKey.isCompatibleWith(byFunctionOfKey))
    assert(!byFunctionOfKey.isCompatibleWith(byItsKey))
    assert(!byItsKey.areKeysCompatible(byFunctionOfKey, allowReduce = false))
    assert(!byFunctionOfKey.areKeysCompatible(byItsKey, allowReduce = false))
    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      // The reduce does not help: the pair shares no position through the reference form, and
      // re-keying an expression that is already the join key would move matching rows apart.
      assert(!byItsKey.areKeysCompatible(byFunctionOfKey, allowReduce = true))
      assert(!byFunctionOfKey.areKeysCompatible(byItsKey, allowReduce = true))
    }
  }

  test("SPARK-62561: an own-key expression does not pair with a transform of a cluster key") {
    // `byItsKey` is `a + b` clustered on itself and maps to no reference, so it is not a function
    // of the other side's key `k`; admitting it would widen the reduce past what it can rebuild.
    // A bare column is a reference as well as its own key, and that pair stays admitted.
    val key = $"a".int + $"b".int
    val k = $"k".int
    val byItsKey = KeyedShuffleSpec(
      KeyedPartitioning(Seq(key), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(key)))
    val bucketOfK = KeyedShuffleSpec(
      KeyedPartitioning(
        Seq(bucketTransform(TestBucketFunction, 4, k)), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(k)))
    val bareK = KeyedShuffleSpec(
      KeyedPartitioning(Seq(k), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(k)))

    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      assert(!byItsKey.areKeysCompatible(bucketOfK, allowReduce = true))
      assert(!bucketOfK.areKeysCompatible(byItsKey, allowReduce = true))
      assert(bareK.areKeysCompatible(bucketOfK, allowReduce = true))
      assert(bucketOfK.areKeysCompatible(bareK, allowReduce = true))
    }
  }

  test("SPARK-62561: a collection member placed by its own key pairs") {
    // A join output reports a `PartitioningCollection` holding the member its one-side shuffle laid
    // out on the join key expression. The next join over that expression asks the collection's
    // spec, and the member has to pair as it stands.
    val a = $"a".int
    val b = $"b".int
    val key = a + b
    val otherKey = $"k".int
    val base = KeyedPartitioning(Seq(key), Seq(InternalRow(1)))
    // Same layout and arity, as a collection requires; the other member does not serve `key`.
    val collection = PartitioningCollection(Seq(base, base.copy(expressions = Seq(a))))
    val spec = collection.createShuffleSpec(ClusteredDistribution(Seq(key)))
    val bare = KeyedShuffleSpec(
      KeyedPartitioning(Seq(otherKey), Seq(InternalRow(1))),
      ClusteredDistribution(Seq(otherKey)))

    assert(spec.isInstanceOf[ShuffleSpecCollection], "test setup: a collection builds a spec")
    assert(spec.isCompatibleWith(bare))
    assert(bare.isCompatibleWith(spec))
  }

  test("SPARK-62561: the identity form suppresses reducers for two own-key transforms") {
    // Both sides are transforms that are their own cluster key, e.g. `bucket(8, a)` and
    // `bucket(4, b)` for a join `bucket(8, a) = bucket(4, b)`. Their keys already are the join
    // key's values, so no reducer re-keys either side, although the two bucket counts are
    // reducible and would otherwise re-key one side onto the other's bucket space.
    val fn = new FakeBucket
    val a = $"a".long
    val b = $"b".long
    def ownKey(numBuckets: Int, argument: Expression): KeyedShuffleSpec = {
      val expression = bucketTransform(fn, numBuckets, argument)
      KeyedShuffleSpec(
        KeyedPartitioning(Seq(expression), Seq(InternalRow(0L), InternalRow(1L))),
        ClusteredDistribution(Seq(expression)))
    }
    val left = ownKey(8, a)
    val right = ownKey(4, b)

    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      assert(left.areKeysCompatible(right, allowReduce = true))
      assert(right.areKeysCompatible(left, allowReduce = true))
      assert(left.reducersBothWays(right) == (None, None))
      assert(right.reducersBothWays(left) == (None, None))
    }
  }

  test("SPARK-60277: concat preserves routing only for one grouped nonempty leg") {
    val a = $"a".int
    def kp(keys: Int*): KeyedPartitioning =
      KeyedPartitioning(Seq(a), keys.map(InternalRow(_)))
    val marked = kp(1, 2, 3).withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    val accurate = kp(4, 5)
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      Seq(Seq(marked, accurate), Seq(accurate, marked)).foreach { legs =>
        val out = KeyedPartitioning.concat(legs)
        assert(out.isGrouped && out.mayContainUnknownPartitionKeys && !out.unknownKeysRouted)
        assert(!KeyedShuffleSpec(out, ClusteredDistribution(Seq(a))).canCreatePartitioning)
      }
      val unchanged = KeyedPartitioning.concat(Seq(kp(), marked, kp()))
      assert(unchanged.isGrouped && unchanged.unknownKeysOrigin.contains(HASH_ROUTING))
      assert(KeyedShuffleSpec(unchanged, ClusteredDistribution(Seq(a))).canCreatePartitioning)
    }
    val repeated = kp(1, 1, 2).withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    assert(!KeyedPartitioning.concat(Seq(kp(), repeated)).unknownKeysRouted)
  }

  test("SPARK-60277: keyed plan strings show bare unknown-key origins") {
    val base = KeyedPartitioning(Seq($"a".int), Seq(InternalRow(1)))
    assert(!base.toString.contains("None"))
    Seq(HASH_ROUTING, ROUTING_LOST).foreach { origin =>
      val rendered = base.withLayout(_.copy(unknownKeysOrigin = Some(origin))).toString
      assert(rendered.contains(origin.toString))
      assert(!rendered.contains("Some("))
    }
  }

  test("SPARK-60277: toGrouped gives the routing up") {
    val a = $"a".int
    val marked = KeyedPartitioning(Seq(a), Seq(InternalRow(1), InternalRow(1), InternalRow(2)))
      .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    assert(!marked.isGrouped, "test setup: the duplicate key keeps the layout ungrouped")
    val grouped = marked.toGrouped
    assert(grouped.isGrouped && grouped.mayContainUnknownPartitionKeys &&
      !grouped.unknownKeysRouted,
      s"dedup and sort move the keys off the routing: $grouped")
  }

  test("createShuffleSpec: a marked narrowing projection yields an unusable spec") {
    val a = $"a".int
    val b = $"b".int
    val marked = KeyedPartitioning(Seq(a, b), Seq(InternalRow(1, 2), InternalRow(3, 4)))
      .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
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

  test("createShuffleSpec: a marked covering projection yields a usable unprojected spec") {
    val a = $"a".int
    // Grouped but not sorted, which is what a one-side shuffle onto a union's key order leaves
    // behind. Every partition expression covers a clustering key here, so the projection that is
    // refused would only have re-sorted the keys.
    val marked = KeyedPartitioning(Seq(a),
      Seq(InternalRow(3), InternalRow(4), InternalRow(1), InternalRow(2)))
      .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    assert(marked.isGrouped, "test setup: the keys are distinct, so the layout is grouped")
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val spec = marked.createShuffleSpec(ClusteredDistribution(Seq(a)))
        .asInstanceOf[KeyedShuffleSpec]
      // The refusal leaves the child's own layout, and unlike the narrowing case above that spec
      // is usable: a consumer is laid out on the keys in the order this side reports them. Sorting
      // them would send the consumer's undeclared rows where this side does not hold them.
      assert(spec.joinKeyPositions.isEmpty)
      assert(spec.canCreatePartitioning)
      assert(spec.partitioning.partitionKeys == marked.partitionKeys)
    }
  }

  test("areKeysCompatible: unknown keys require the same function, not just a compatible one") {
    val fn = new FakeBucket
    val a = $"a".long
    def bucketSpec(numBuckets: Int, hasUnknown: Boolean): KeyedShuffleSpec =
      KeyedShuffleSpec(
        KeyedPartitioning(
          Seq(bucketTransform(fn, numBuckets, a)),
          Seq(InternalRow(0L), InternalRow(1L)))
          .withLayout(_.copy(unknownKeysOrigin = Option.when(hasUnknown)(HASH_ROUTING))),
        ClusteredDistribution(Seq(a)))

    // `allowCompatibleTransforms` lets a differing-bucket-count pair through
    // `isTransformExpressionCompatible`, and both specs declare the key set {0, 1}, so any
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

    // unsupported cases

    checkError(
      exception = intercept[SparkUnsupportedOperationException] {
        RangeShuffleSpec(10, distribution).createPartitioning(distribution.clustering)
      },
      condition = "UNSUPPORTED_CALL.WITHOUT_SUGGESTION",
      parameters = Map(
        "methodName" -> "createPartitioning$",
        "className" -> "org.apache.spark.sql.catalyst.plans.physical.LeafShuffleSpec"))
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

      // The disagreement is kept rather than resolved here. Every member has to stay for
      // `isCompatibleWith`, which answers for any of them, and the collection cannot know which one
      // the other side matched. `EnsureRequirements` resolves that and asks the member, so the
      // collection has no partition count of its own to read.
      val memberPartitions = spec.flatten.map(_.numPartitions)
      assert(memberPartitions.toSet === Set(3, 2))
      assert(spec.isCompatibleWith(spec), "every member stays available for matching")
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
    val transform = bucketTransform(TestBucketFunction, 4, $"a".int)
    val partitioning = KeyedPartitioning(Seq($"a".int), Seq(InternalRow(1), InternalRow(2)))

    val (reducedDataTypes, reducedKeys) =
      partitioning.reduceKeys(Seq(Some(KeyReducer(reducer, transform))))
    assert(reducedDataTypes !== Seq(named), "test setup: the reducer names a field to erase")
    assert(reducedKeys.map(_.dataTypes).distinct === Seq(reducedDataTypes),
      "the reported types are the ones the keys hold")
  }

  test("SPARK-59256: a single-partition side needs every member of a collection to be one") {
    val id = AttributeReference("id", IntegerType)()
    val t1 = AttributeReference("t1", IntegerType)()
    val t2 = AttributeReference("t2", IntegerType)()
    // Clustering on (id, t1) again. The first member matches `id` only and collapses to one
    // partition, the second projects onto both positions and keeps three. The members disagree, so
    // no single answer holds for whichever one the plan settles on.
    val keys = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(1, 3))
    val collection = PartitioningCollection.fromPartitionings(Seq(
      KeyedPartitioning(Seq(id, t2), keys),
      KeyedPartitioning(Seq(id, t1), keys)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val spec = collection.createShuffleSpec(ClusteredDistribution(Seq(id, t1)))
      val memberPartitions = spec.flatten.map(_.numPartitions)
      // Ordered, not just as a set: the whole point is that the head is the wrong one to read.
      assert(memberPartitions === Seq(1, 3))

      // Reading the head's count answers one partition and claims a co-partitioning that does not
      // hold. Only this direction is asserted: `KeyedShuffleSpec` has no
      // `SinglePartitionShuffleSpec` case at all, so the reverse is false whatever the member
      // counts are. That asymmetry is pre-existing and is not what this change is about.
      assert(!SinglePartitionShuffleSpec.isCompatibleWith(spec))
    }
  }

  test("SPARK-59256: an empty collection is rejected at construction, not at the first read") {
    // `numPartitions` carried this `require` and threw the same way, but only once something asked.
    // `flatten` would answer `Nil` instead, and the ranking's `max` over it throws a worse message.
    val e = intercept[IllegalArgumentException](ShuffleSpecCollection(Nil))
    assert(e.getMessage.contains("expected specs to be non-empty"))
  }

  test("SPARK-59256: flattening reaches the members of a nested collection") {
    val distribution = ClusteredDistribution(Seq($"a", $"b"))
    val buried = HashShuffleSpec(HashPartitioning(Seq($"a"), 10), distribution)
    val direct = HashShuffleSpec(HashPartitioning(Seq($"b"), 10), distribution)
    // A `PartitioningCollection` can hold another one, so a spec collection can nest too.
    val collection = ShuffleSpecCollection(Seq(ShuffleSpecCollection(Seq(buried)), direct))

    assert(collection.flatten === Seq(buried, direct))
  }
}
