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

import org.scalatest.time.{Seconds, Span}

import org.apache.spark.{SparkConf, SparkFunSuite}
import org.apache.spark.serializer.JavaSerializer
/* Implicit conversions */
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{Add, Ascending, Ascii, AttributeReference, Cast,
  Ceil, CollationAwareMurmur3Hash, ElementAt, Expression, Floor, GetArrayItem, GetArrayStructFields,
  GetStructField, Length, Literal, Multiply, Pmod, Rand, SortOrder, StringSplit,
  TransformExpression, Upper}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.connector.catalog.functions.ScalarFunction
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, DecimalType, DoubleType, ExampleBaseTypeUDT, ExampleDoubleUDT, ExampleStoredAsUDT, FloatType, IntegerType, LongType, MapType, StringType, StructField, StructType, TestUDT}
import org.apache.spark.unsafe.types.UTF8String

class DistributionSuite extends SparkFunSuite with SQLHelper {

  /** A bound function with a stable canonical name, enough to build a `TransformExpression`. */
  private object TestYearsFunction extends ScalarFunction[Int] {
    override def inputTypes(): Array[DataType] = Array(IntegerType)
    override def resultType(): DataType = IntegerType
    override def name(): String = "years"
    override def canonicalName(): String = "test.years"
  }

  protected def checkSatisfied(
      inputPartitioning: Partitioning,
      requiredDistribution: Distribution,
      satisfied: Boolean): Unit = {
    if (inputPartitioning.satisfies(requiredDistribution) != satisfied) {
      fail(
        s"""
        |== Input Partitioning ==
        |$inputPartitioning
        |== Required Distribution ==
        |$requiredDistribution
        |== Does input partitioning satisfy required distribution? ==
        |Expected $satisfied got ${inputPartitioning.satisfies(requiredDistribution)}
        """.stripMargin)
    }
  }

  test("UnspecifiedDistribution and AllTuples") {
    // all partitioning can satisfy UnspecifiedDistribution
    checkSatisfied(
      UnknownPartitioning(-1),
      UnspecifiedDistribution,
      true)

    checkSatisfied(
      RoundRobinPartitioning(10),
      UnspecifiedDistribution,
      true)

    checkSatisfied(
      SinglePartition,
      UnspecifiedDistribution,
      true)

    checkSatisfied(
      HashPartitioning(Seq($"a"), 10),
      UnspecifiedDistribution,
      true)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc), 10),
      UnspecifiedDistribution,
      true)

    checkSatisfied(
      BroadcastPartitioning(IdentityBroadcastMode),
      UnspecifiedDistribution,
      true)

    // except `BroadcastPartitioning`, all other partitioning can satisfy AllTuples if they have
    // only one partition.
    checkSatisfied(
      UnknownPartitioning(1),
      AllTuples,
      true)

    checkSatisfied(
      UnknownPartitioning(10),
      AllTuples,
      false)

    checkSatisfied(
      RoundRobinPartitioning(1),
      AllTuples,
      true)

    checkSatisfied(
      RoundRobinPartitioning(10),
      AllTuples,
      false)

    checkSatisfied(
      SinglePartition,
      AllTuples,
      true)

    checkSatisfied(
      HashPartitioning(Seq($"a"), 1),
      AllTuples,
      true)

    checkSatisfied(
      HashPartitioning(Seq($"a"), 10),
      AllTuples,
      false)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc), 1),
      AllTuples,
      true)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc), 10),
      AllTuples,
      false)

    checkSatisfied(
      BroadcastPartitioning(IdentityBroadcastMode),
      AllTuples,
      false)
  }

  test("SinglePartition is the output partitioning") {
    // SinglePartition can satisfy all the distributions except `BroadcastDistribution`
    checkSatisfied(
      SinglePartition,
      ClusteredDistribution(Seq($"a", $"b", $"c")),
      true)

    checkSatisfied(
      SinglePartition,
      OrderedDistribution(Seq($"a".asc, $"b".asc, $"c".asc)),
      true)

    checkSatisfied(
      SinglePartition,
      BroadcastDistribution(IdentityBroadcastMode),
      false)
  }

  private def testHashPartitioningLike(
      partitioningName: String,
      create: (Seq[Expression], Int) => Partitioning): Unit = {

    test(s"$partitioningName is the output partitioning") {
      // HashPartitioning can satisfy ClusteredDistribution iff its hash expressions are a subset of
      // the required clustering expressions.
      checkSatisfied(
        create(Seq($"a", $"b", $"c"), 10),
        ClusteredDistribution(Seq($"a", $"b", $"c")),
        true)

      checkSatisfied(
        create(Seq($"b", $"c"), 10),
        ClusteredDistribution(Seq($"a", $"b", $"c")),
        true)

      checkSatisfied(
        create(Seq($"a", $"b", $"c"), 10),
        ClusteredDistribution(Seq($"b", $"c")),
        false)

      checkSatisfied(
        create(Seq($"a", $"b", $"c"), 10),
        ClusteredDistribution(Seq($"d", $"e")),
        false)

      // When ClusteredDistribution.requireAllClusterKeys is set to true,
      // HashPartitioning can only satisfy ClusteredDistribution iff its hash expressions are
      // exactly same as the required clustering expressions.
      checkSatisfied(
        create(Seq($"a", $"b", $"c"), 10),
        ClusteredDistribution(Seq($"a", $"b", $"c"), requireAllClusterKeys = true),
        true)

      checkSatisfied(
        create(Seq($"b", $"c"), 10),
        ClusteredDistribution(Seq($"a", $"b", $"c"), requireAllClusterKeys = true),
        false)

      checkSatisfied(
        create(Seq($"b", $"a", $"c"), 10),
        ClusteredDistribution(Seq($"a", $"b", $"c"), requireAllClusterKeys = true),
        false)

      // HashPartitioning cannot satisfy OrderedDistribution
      checkSatisfied(
        create(Seq($"a", $"b", $"c"), 10),
        OrderedDistribution(Seq($"a".asc, $"b".asc, $"c".asc)),
        false)

      checkSatisfied(
        create(Seq($"a", $"b", $"c"), 1),
        OrderedDistribution(Seq($"a".asc, $"b".asc, $"c".asc)),
        false) // TODO: this can be relaxed.

      checkSatisfied(
        create(Seq($"b", $"c"), 10),
        OrderedDistribution(Seq($"a".asc, $"b".asc, $"c".asc)),
        false)
    }
  }

  testHashPartitioningLike("HashPartitioning",
    (expressions, numPartitions) => HashPartitioning(expressions, numPartitions))

  testHashPartitioningLike("CoalescedHashPartitioning", (expressions, numPartitions) =>
      CoalescedHashPartitioning(
        HashPartitioning(expressions, numPartitions), Seq(CoalescedBoundary(0, numPartitions))))

  test("RangePartitioning is the output partitioning") {
    // RangePartitioning can satisfy OrderedDistribution iff its ordering is a prefix
    // of the required ordering, or the required ordering is a prefix of its ordering.
    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      OrderedDistribution(Seq($"a".asc, $"b".asc, $"c".asc)),
      true)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      OrderedDistribution(Seq($"a".asc, $"b".asc)),
      true)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      OrderedDistribution(Seq($"a".asc, $"b".asc, $"c".asc, $"d".desc)),
      true)

    // TODO: We can have an optimization to first sort the dataset
    // by a.asc and then sort b, and c in a partition. This optimization
    // should tradeoff the benefit of a less number of Exchange operators
    // and the parallelism.
    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      OrderedDistribution(Seq($"a".asc, $"b".desc, $"c".asc)),
      false)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      OrderedDistribution(Seq($"b".asc, $"a".asc)),
      false)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      OrderedDistribution(Seq($"a".asc, $"b".asc, $"d".desc)),
      false)

    // RangePartitioning can satisfy ClusteredDistribution iff its ordering expressions are a subset
    // of the required clustering expressions.
    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      ClusteredDistribution(Seq($"a", $"b", $"c")),
      true)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      ClusteredDistribution(Seq($"c", $"b", $"a")),
      true)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      ClusteredDistribution(Seq($"b", $"c", $"a", $"d")),
      true)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      ClusteredDistribution(Seq($"a", $"b")),
      false)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      ClusteredDistribution(Seq($"c", $"d")),
      false)

    // When ClusteredDistribution.requireAllClusterKeys is set to true,
    // RangePartitioning can only satisfy ClusteredDistribution iff its ordering expressions are
    // exactly same as the required clustering expressions.
    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      ClusteredDistribution(Seq($"a", $"b", $"c"), requireAllClusterKeys = true),
      true)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc), 10),
      ClusteredDistribution(Seq($"a", $"b", $"c"), requireAllClusterKeys = true),
      false)

    checkSatisfied(
      RangePartitioning(Seq($"b".asc, $"a".asc, $"c".asc), 10),
      ClusteredDistribution(Seq($"a", $"b", $"c"), requireAllClusterKeys = true),
      false)
  }

  test("Partitioning.numPartitions must match Distribution.requiredNumPartitions to satisfy it") {
    checkSatisfied(
      SinglePartition,
      ClusteredDistribution(Seq($"a", $"b", $"c"), requiredNumPartitions = Some(10)),
      false)

    checkSatisfied(
      HashPartitioning(Seq($"a", $"b", $"c"), 10),
      ClusteredDistribution(Seq($"a", $"b", $"c"), requiredNumPartitions = Some(5)),
      false)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      ClusteredDistribution(Seq($"a", $"b", $"c"), requiredNumPartitions = Some(5)),
      false)
  }

  test("Structured Streaming output partitioning and distribution") {
    // Validate HashPartitioning.partitionIdExpression to be exactly expected format, because
    // Structured Streaming state store requires it to be consistent across Spark versions.
    val expressions = Seq($"a", $"b", $"c")
    val hashPartitioning = HashPartitioning(expressions, 10)
    hashPartitioning.partitionIdExpression match {
      case Pmod(CollationAwareMurmur3Hash(es, 42), Literal(10, IntegerType), _) =>
        assert(es.length == expressions.length && es.zip(expressions).forall {
          case (l, r) => l.semanticEquals(r)
        })
      case x => fail(s"Unexpected partitionIdExpression $x for $hashPartitioning")
    }

    // Validate only HashPartitioning (and HashPartitioning in PartitioningCollection) can satisfy
    // StatefulOpClusteredDistribution. SinglePartition can also satisfy this distribution when
    // `_requiredNumPartitions` is 1.
    checkSatisfied(
      HashPartitioning(Seq($"a", $"b", $"c"), 10),
      StatefulOpClusteredDistribution(Seq($"a", $"b", $"c"), 10),
      true)

    checkSatisfied(
      PartitioningCollection(Seq(
        HashPartitioning(Seq($"a", $"b", $"c"), 10),
        RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10))),
      StatefulOpClusteredDistribution(Seq($"a", $"b", $"c"), 10),
      true)

    checkSatisfied(
      SinglePartition,
      StatefulOpClusteredDistribution(Seq($"a", $"b", $"c"), 1),
      true)

    checkSatisfied(
      PartitioningCollection(Seq(
        HashPartitioning(Seq($"a", $"b"), 1),
        SinglePartition)),
      StatefulOpClusteredDistribution(Seq($"a", $"b", $"c"), 1),
      true)

    checkSatisfied(
      HashPartitioning(Seq($"a", $"b"), 10),
      StatefulOpClusteredDistribution(Seq($"a", $"b", $"c"), 10),
      false)

    checkSatisfied(
      HashPartitioning(Seq($"a", $"b", $"c"), 5),
      StatefulOpClusteredDistribution(Seq($"a", $"b", $"c"), 10),
      false)

    checkSatisfied(
      RangePartitioning(Seq($"a".asc, $"b".asc, $"c".asc), 10),
      StatefulOpClusteredDistribution(Seq($"a", $"b", $"c"), 10),
      false)

    checkSatisfied(
      SinglePartition,
      StatefulOpClusteredDistribution(Seq($"a", $"b", $"c"), 10),
      false)

    checkSatisfied(
      BroadcastPartitioning(IdentityBroadcastMode),
      StatefulOpClusteredDistribution(Seq($"a", $"b", $"c"), 10),
      false)

    checkSatisfied(
      RoundRobinPartitioning(10),
      StatefulOpClusteredDistribution(Seq($"a", $"b", $"c"), 10),
      false)

    checkSatisfied(
      UnknownPartitioning(10),
      StatefulOpClusteredDistribution(Seq($"a", $"b", $"c"), 10),
      false)
  }

  test("SPARK-56615: non-grouped KeyedPartitioning does not satisfy ClusteredDistribution") {
    val x = AttributeReference("x", IntegerType)()

    // Non-grouped: duplicate partition key (1 appears twice), so isGrouped=false.
    val nonGroupedKP =
      KeyedPartitioning(Seq(x), Seq(InternalRow(1), InternalRow(1), InternalRow(2)))
    assert(!nonGroupedKP.isGrouped)
    // satisfies() must return false: the partitions are not yet grouped.
    checkSatisfied(nonGroupedKP, ClusteredDistribution(Seq(x)), false)
    // mayGroupToSatisfy() returns true, because grouping them makes it satisfy.
    assert(nonGroupedKP.mayGroupToSatisfy(ClusteredDistribution(Seq(x))))

    // Grouped: all distinct keys, so isGrouped=true and satisfies() delegates to
    // keysSatisfy().
    val groupedKP = KeyedPartitioning(Seq(x), Seq(InternalRow(1), InternalRow(2), InternalRow(3)))
    assert(groupedKP.isGrouped)
    checkSatisfied(groupedKP, ClusteredDistribution(Seq(x)), true)
  }

  test("SPARK-59289: satisfies is strict about a projection that merges partitions") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val clustered = ClusteredDistribution(Seq(a))

    // Partitioned by [a, b], clustered on [a] alone. Both are grouped, so the only question is
    // whether rows sharing `a` share a partition.
    val merging = KeyedPartitioning(Seq(a, b), Seq(InternalRow(1, 1), InternalRow(1, 2)))
    val notMerging = KeyedPartitioning(Seq(a, b), Seq(InternalRow(1, 1), InternalRow(2, 2)))
    assert(merging.isGrouped && notMerging.isGrouped)

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      // a = 1 sits on two partitions, so this satisfies nothing until a GroupPartitionsExec
      // projects the keys onto [a]. `keysMaySatisfy` is the question that says so.
      checkSatisfied(merging, clustered, false)
      assert(merging.keysMaySatisfy(clustered))

      // Projecting here would merge no partition, so every `a` already sits on one and the
      // partitioning satisfies as it stands. Keeping it beats projecting, since it still names `b`
      // for a downstream operator to co-partition on.
      checkSatisfied(notMerging, clustered, true)
    }
  }

  test("SPARK-59289: satisfies accepts a partition expression that is itself a cluster key") {
    val ts = AttributeReference("ts", IntegerType)()
    val other = AttributeReference("other", IntegerType)()
    val years = TransformExpression(TestYearsFunction, Seq(ts))
    val partitioning = KeyedPartitioning(Seq(years), Seq(InternalRow(1), InternalRow(2)))
    assert(partitioning.isGrouped)

    // The clustering names the transform rather than the column it reads, so rows sharing
    // `years(ts)` already sit on one partition and nothing has to be re-partitioned. The test that
    // decides this reads the expression as well as its references, and it runs on the default
    // configuration.
    checkSatisfied(partitioning, ClusteredDistribution(Seq(years)), true)

    // The `requireAllClusterKeys` arm has always accepted this shape, since it compares
    // expressions rather than references, so the two arms agree now.
    checkSatisfied(
      partitioning, ClusteredDistribution(Seq(years), requireAllClusterKeys = true), true)

    // Clustered on the column the transform reads, rows sharing `ts` share a partition too, since
    // the partition expression is a function of it.
    checkSatisfied(partitioning, ClusteredDistribution(Seq(ts)), true)

    // Neither the expression nor its reference is a cluster key here, so this is refused.
    checkSatisfied(partitioning, ClusteredDistribution(Seq(other)), false)
  }

  test("SPARK-62150: a function of a cluster key covers it only where equal values are " +
      "stored alike") {
    def transformOf(e: Expression): TransformExpression =
      TransformExpression(TestYearsFunction, Seq(e))
    def transformedBy(e: Expression): KeyedPartitioning =
      KeyedPartitioning(Seq(transformOf(e)), Seq(InternalRow(1), InternalRow(2)))
    val lcase = StringType("UTF8_LCASE")
    Seq(
      StringType -> true,
      IntegerType -> true,
      lcase -> false,
      StringType("UTF8_BINARY_RTRIM") -> false,
      DoubleType -> false,
      FloatType -> false,
      ArrayType(DoubleType) -> false,
      StructType(Seq(StructField("f", lcase))) -> false
    ).foreach { case (dataType, covers) =>
      val c = AttributeReference("c", dataType)()
      // Rows sharing `c` have equal values of it, and a function of `c` maps them to one key only
      // if its type stores equal values alike: 'A' and 'a' under UTF8_LCASE, or 0.0 and -0.0, are
      // equal but stored differently.
      checkSatisfied(transformedBy(c), ClusteredDistribution(Seq(c)), covers)
      // A clustering that names the transform itself is satisfied whatever it reads.
      checkSatisfied(transformedBy(c), ClusteredDistribution(Seq(transformOf(c))), true)
    }

    // A column as a key of its own covers itself, since partition keys are compared under their
    // type's equality.
    val s = AttributeReference("s", lcase)()
    val d = AttributeReference("d", DoubleType)()
    checkSatisfied(KeyedPartitioning(Seq(s),
      Seq(InternalRow(UTF8String.fromString("a")), InternalRow(UTF8String.fromString("b")))),
      ClusteredDistribution(Seq(s)), true)
    checkSatisfied(KeyedPartitioning(Seq(d), Seq(InternalRow(0.5), InternalRow(1.5))),
      ClusteredDistribution(Seq(d)), true)

    // A function of a binary string built over a collated column, as a broadcast join builds over
    // a build side's key `s COLLATE UTF8_BINARY`, is a function of the collated column.
    checkSatisfied(transformedBy(Cast(s, StringType)), ClusteredDistribution(Seq(s)), false)
    // But that expression as a cluster key of its own is covered as it stands, as the layout a
    // one-side shuffle lays out over a join key `s COLLATE UTF8_BINARY` is: its reference `s` is
    // not a cluster key there, so only the expression itself counts.
    val binaryOfS = Cast(s, StringType)
    assert(KeyedPartitioning(Seq(binaryOfS),
      Seq(InternalRow(UTF8String.fromString("a")), InternalRow(UTF8String.fromString("b"))))
      .positionsCoveringClusterKeys(ClusteredDistribution(Seq(binaryOfS))) == Set(0))

    // In a layout of several positions, only a covering one is kept to project onto.
    val id = AttributeReference("id", IntegerType)()
    val mixed =
      KeyedPartitioning(Seq(id, transformOf(s)), Seq(InternalRow(1, 1), InternalRow(1, 2)))
    val onBoth = ClusteredDistribution(Seq(id, s))
    assert(mixed.positionsCoveringClusterKeys(onBoth) == Set(0))
    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
      checkSatisfied(mixed, onBoth, false)
      assert(!mixed.keysMaySatisfy(onBoth))
    }
    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      // Grouped on `id` alone, which needs the conf, the two partitions of `id` 1 merge.
      checkSatisfied(mixed, onBoth, false)
      assert(mixed.keysMaySatisfy(onBoth))
    }

    // A field of a struct as a key of its own covers the struct, whatever the field's type or the
    // other fields' types: equal structs have equal fields, and partition keys are compared under
    // their type's equality. A transform of a field covers the struct only if that field stores
    // equal values alike, whatever the other fields hold; one of the whole struct does not.
    val struct = AttributeReference("st", StructType(Seq(StructField("a", IntegerType),
      StructField("d", DoubleType), StructField("s", lcase))))()
    val onStruct = ClusteredDistribution(Seq(struct))
    Seq(
      GetStructField(struct, 0) -> Seq(InternalRow(1), InternalRow(2)),
      GetStructField(struct, 1) -> Seq(InternalRow(0.5), InternalRow(1.5)),
      GetStructField(struct, 2) ->
        Seq(InternalRow(UTF8String.fromString("a")), InternalRow(UTF8String.fromString("b")))
    ).foreach { case (field, keys) =>
      checkSatisfied(KeyedPartitioning(Seq(field), keys), onStruct, true)
    }
    checkSatisfied(transformedBy(GetStructField(struct, 0)), onStruct, true)
    checkSatisfied(transformedBy(GetStructField(struct, 1)), onStruct, false)
    checkSatisfied(transformedBy(GetStructField(struct, 2)), onStruct, false)
    checkSatisfied(transformedBy(struct), onStruct, false)

    // The same through an array: an element at a constant index, and the field of each element.
    val array = AttributeReference("arr", ArrayType(StructType(Seq(StructField("a", IntegerType),
      StructField("s", lcase)))))()
    val onArray = ClusteredDistribution(Seq(array))
    val firstA = GetStructField(GetArrayItem(array, Literal(0)), 0)
    checkSatisfied(KeyedPartitioning(Seq(firstA), Seq(InternalRow(1), InternalRow(2))), onArray,
      true)
    checkSatisfied(transformedBy(firstA), onArray, true)
    checkSatisfied(transformedBy(GetStructField(GetArrayItem(array, Literal(0)), 1)), onArray,
      false)
    checkSatisfied(transformedBy(GetArrayStructFields(array, StructField("s", lcase), 1, 2, true)),
      onArray, false)
    val eachA = GetArrayStructFields(array, StructField("a", IntegerType), 0, 2, true)
    checkSatisfied(KeyedPartitioning(Seq(eachA), Seq(InternalRow(ArrayData.toArrayData(Array(1))),
      InternalRow(ArrayData.toArrayData(Array(2))))), onArray, true)
    checkSatisfied(transformedBy(eachA), onArray, true)
    val firstByElementAt = GetStructField(ElementAt(array, Literal(1)), 0)
    checkSatisfied(transformedBy(firstByElementAt), onArray, true)
    checkSatisfied(KeyedPartitioning(Seq(GetStructField(ElementAt(array, Literal(1)), 1)),
      Seq(InternalRow(UTF8String.fromString("a")), InternalRow(UTF8String.fromString("b")))),
      onArray, true)
    // An element at an index taken from another column is a function of both: it covers a
    // clustering on both, not one on the array alone.
    val i = AttributeReference("i", IntegerType)()
    val byColumn = transformedBy(GetStructField(GetArrayItem(array, i), 0))
    checkSatisfied(byColumn, ClusteredDistribution(Seq(array, i)), true)
    checkSatisfied(byColumn, onArray, false)
    // Not an index computed from a collated or floating point column, as a key of its own or
    // under a transform. Such an index can pick different elements for equal values, as
    // `ascii(c)` does for 'A' and 'a', and `length(CAST(f AS STRING))` for 0.0 and -0.0. Spark
    // cannot tell a function of a collated string that does not, e.g. `CAST(c AS INT)`, from one
    // that does, so it refuses that one too, conservatively.
    val lc = AttributeReference("c", lcase)()
    val dbl = AttributeReference("f", DoubleType)()
    Seq(lc -> Ascii(lc), dbl -> Length(Cast(dbl, StringType)),
        lc -> Cast(lc, IntegerType)).foreach { case (col, index) =>
      withClue(s"index ${index.sql}: ") {
        val onBoth = ClusteredDistribution(Seq(array, col))
        checkSatisfied(KeyedPartitioning(Seq(GetStructField(GetArrayItem(array, index), 0)),
          Seq(InternalRow(1), InternalRow(2))), onBoth, false)
        checkSatisfied(transformedBy(GetStructField(ElementAt(array, index), 0)), onBoth, false)
        // Nor one that reads such a column along with a stable one.
        val mixedIndex = Add(i, index)
        checkSatisfied(KeyedPartitioning(Seq(GetStructField(GetArrayItem(array, mixedIndex), 0)),
          Seq(InternalRow(1), InternalRow(2))), ClusteredDistribution(Seq(array, i, col)), false)
      }
    }
    // A cast of a floating point column to an integral type maps 0.0 and -0.0 to one index, so an
    // element at it is a part of the array as well.
    checkSatisfied(KeyedPartitioning(Seq(GetStructField(GetArrayItem(array, Cast(dbl, IntegerType)),
      0)), Seq(InternalRow(1), InternalRow(2))), ClusteredDistribution(Seq(array, dbl)), true)
    // Nor an element of an array that is not a part of a column, e.g. one split out of a string
    // of a DOUBLE, whose strings tell 0.0 from -0.0.
    checkSatisfied(KeyedPartitioning(
      Seq(GetArrayItem(StringSplit(Cast(dbl, StringType), Literal("x"), Literal(-1)), Literal(0))),
      Seq(InternalRow(UTF8String.fromString("0.0")), InternalRow(UTF8String.fromString("-0.0")))),
      ClusteredDistribution(Seq(dbl)), false)
    // Nor an element of a map, which `element_at` also reads, nor one with a default value.
    val map = AttributeReference("m", MapType(IntegerType, DoubleType))()
    checkSatisfied(KeyedPartitioning(Seq(ElementAt(map, Literal(1))),
      Seq(InternalRow(0.5), InternalRow(1.5))), ClusteredDistribution(Seq(map)), false)
    checkSatisfied(transformedBy(GetStructField(ElementAt(array, Literal(1),
      Some(Literal.create(null, array.dataType.asInstanceOf[ArrayType].elementType))), 0)),
      onArray, false)

    // Nor an element at an index that is not deterministic.
    checkSatisfied(transformedBy(GetStructField(GetArrayItem(array,
      Cast(Rand(Literal(1L)), IntegerType)), 0)), onArray, false)

    // An index nested in indexes is read once per level, so a deep chain of unstable indexes is
    // decided in linear time. A walk that reads an index's paths again at each level doubles its
    // work per level, and would take minutes here.
    val ints = AttributeReference("ints", ArrayType(IntegerType))()
    val collated = AttributeReference("cs", lcase)()
    val deep = (1 to 30).foldLeft(Cast(collated, IntegerType): Expression) { (index, _) =>
      GetArrayItem(ints, Cast(index, IntegerType))
    }
    // The same through casts of floating point elements to an integral index, each read once.
    val doubles = AttributeReference("dbls", ArrayType(DoubleType))()
    val deepCasts = (1 to 30).foldLeft(Cast(collated, DoubleType): Expression) { (element, _) =>
      GetArrayItem(doubles, Cast(element, IntegerType))
    }
    failAfter(Span(10, Seconds)) {
      checkSatisfied(transformedBy(deep), ClusteredDistribution(Seq(ints, collated)), false)
      checkSatisfied(transformedBy(deepCasts), ClusteredDistribution(Seq(doubles, collated)),
        false)
    }

    // Only what an expression reads of a reference decides whether that reference is covered: a
    // function of `id` and of a DOUBLE `d` covers `id`, though not `d`.
    val ofBoth = TransformExpression(TestYearsFunction, Seq(Add(id, Cast(d, IntegerType))))
    assert(KeyedPartitioning(Seq(ofBoth), Seq(InternalRow(1), InternalRow(2)))
      .positionsCoveringClusterKeys(ClusteredDistribution(Seq(id))) == Set(0))

    // Some of Spark's own functions of a floating point value map equal values to one value of a
    // stable type: a cast to an integral or decimal type, and `floor` or `ceil` returning BIGINT,
    // of the column, a part of one, or a FLOAT widened to DOUBLE. A transform of one covers the
    // column. A cast to STRING does not, since 0.0 and -0.0 give different strings, and neither
    // does such a function of anything else, e.g. `CAST(d * 2 AS BIGINT)`.
    val fl = AttributeReference("fl", FloatType)()
    val pt = AttributeReference("pt", StructType(Seq(StructField("d", DoubleType),
      StructField("s", lcase))))()
    val ptD = GetStructField(pt, 0)
    Seq(
      (d, Cast(d, LongType), true),
      (d, Cast(d, IntegerType), true),
      (d, Cast(d, DecimalType(10, 0)), true),
      (d, Floor(d), true),
      (d, Ceil(d), true),
      (fl, Cast(fl, LongType), true),
      (fl, Floor(Cast(fl, DoubleType)), true),
      (pt, Cast(ptD, LongType), true),
      (d, Cast(d, StringType), false),
      (d, Cast(Multiply(d, Literal(2.0)), LongType), false),
      (fl, Cast(fl, DoubleType), false),
      (s, Cast(s, IntegerType), false)
    ).foreach { case (col, argument, covers) =>
      withClue(s"${argument.sql}: ") {
        checkSatisfied(transformedBy(argument), ClusteredDistribution(Seq(col)), covers)
      }
    }

    // Two sides pair through the reference form only where both cover their cluster key: a
    // transform of a binary string does, the same transform of a collated one does not, so the
    // two do not pair, in either order.
    val bin = AttributeReference("bin", StringType)()
    val keys = Seq(InternalRow(1), InternalRow(2))
    val ofBinary = KeyedShuffleSpec(KeyedPartitioning(Seq(transformOf(bin)), keys),
      ClusteredDistribution(Seq(bin)))
    val ofCollated = KeyedShuffleSpec(KeyedPartitioning(Seq(transformOf(s)), keys),
      ClusteredDistribution(Seq(s)))
    assert(!ofBinary.areKeysCompatible(ofCollated, allowReduce = true))
    assert(!ofCollated.areKeysCompatible(ofBinary, allowReduce = true))
    assert(ofBinary.areKeysCompatible(ofBinary.copy(), allowReduce = true))

    // Nor where a position covers another cluster key only through its transform's argument:
    // `transformOf(s COLLATE UTF8_BINARY)` covers its key 1 through the argument, while its
    // reference `s`, the collated key 0, is not covered. A side whose argument is its key 2 meets
    // it on no key both cover, so the two are not one key space; one whose argument is its key 1
    // is.
    val w = AttributeReference("w", StringType)()
    val x = AttributeReference("x", lcase)()
    val z = AttributeReference("z", StringType)()
    val left = KeyedShuffleSpec(KeyedPartitioning(Seq(transformOf(Cast(s, StringType))), keys),
      ClusteredDistribution(Seq(s, Cast(s, StringType), w)))
    val crossed = KeyedShuffleSpec(KeyedPartitioning(Seq(transformOf(Cast(x, StringType))), keys),
      ClusteredDistribution(Seq(x, z, Cast(x, StringType))))
    val aligned = KeyedShuffleSpec(KeyedPartitioning(Seq(transformOf(Cast(x, StringType))), keys),
      ClusteredDistribution(Seq(x, Cast(x, StringType), z)))
    Seq("false", "true").foreach { subset =>
      withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> subset,
          SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
        assert(!left.isCompatibleWith(crossed), s"subset=$subset")
        assert(left.pairedProjections(crossed).isEmpty, s"subset=$subset")
        assert(left.isCompatibleWith(aligned), s"subset=$subset")
      }
    }
    // Nor two transforms that are cluster keys of their own at different keys: each one's
    // reference is the collated key 0, which neither covers, and `transformArgument` refuses their
    // arguments `s` and `x`, which are key 0 too.
    val ownLeft = KeyedShuffleSpec(KeyedPartitioning(Seq(transformOf(s)), keys),
      ClusteredDistribution(Seq(s, transformOf(s), w)))
    val ownCrossed = KeyedShuffleSpec(KeyedPartitioning(Seq(transformOf(x)), keys),
      ClusteredDistribution(Seq(x, z, transformOf(x))))
    assert(!ownLeft.isCompatibleWith(ownCrossed))

    // A transform of a collated field, clustered on the field itself, covers it only through the
    // transform's argument, since its reference is the struct, so only the argument's own type
    // decides. The legacy conf takes the argument whatever its type.
    val wf = AttributeReference("wf", StructType(Seq(StructField("c", lcase))))()
    val field = GetStructField(wf, 0)
    checkSatisfied(transformedBy(field), ClusteredDistribution(Seq(field)), false)
    withSQLConf(SQLConf.LEGACY_V2_BUCKETING_TRANSFORM_CLUSTERS_UNSTABLE_COLUMNS.key -> "true") {
      checkSatisfied(transformedBy(field), ClusteredDistribution(Seq(field)), true)
    }

    // Such an argument is no shuffle template either: no other side is laid out on a transform of
    // a collated one. The co-partition key requirement is off, since it would turn the layout away
    // before its template is asked for.
    Seq(StringType -> true, lcase -> false).foreach { case (dataType, placed) =>
      val argument = Upper(AttributeReference("c", dataType)())
      val spec = KeyedShuffleSpec(transformedBy(argument), ClusteredDistribution(Seq(argument)))
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
        assert(spec.canCreatePartitioning == placed, dataType)
      }
    }

    // A sort-merge join compares a user-defined type as its `sqlType`, so one stored as a DOUBLE,
    // or holding one, splits under a transform as a DOUBLE does, as a reference and as the
    // transform's argument. One stored as integers does not. The legacy conf takes them all.
    val doubleUDT = new ExampleDoubleUDT
    Seq(
      doubleUDT -> false,
      new TestUDT.MyDenseVectorUDT -> false,
      StructType(Seq(StructField("u", doubleUDT))) -> false,
      ArrayType(doubleUDT) -> false,
      // Inside another user-defined type's `sqlType`, and stored as a collated string.
      new ExampleStoredAsUDT(StructType(Seq(StructField("d", doubleUDT)))) -> false,
      new ExampleStoredAsUDT(StringType("UTF8_LCASE")) -> false,
      new ExampleBaseTypeUDT -> true
    ).foreach { case (dataType, covers) =>
      val col = AttributeReference("u", dataType)()
      withClue(s"${dataType.catalogString}: ") {
        checkSatisfied(transformedBy(col), ClusteredDistribution(Seq(col)), covers)
        withSQLConf(
            SQLConf.LEGACY_V2_BUCKETING_TRANSFORM_CLUSTERS_UNSTABLE_COLUMNS.key -> "true") {
          checkSatisfied(transformedBy(col), ClusteredDistribution(Seq(col)), true)
        }
      }
    }
    val wu = AttributeReference("wu", StructType(Seq(StructField("u", doubleUDT))))()
    val udtField = GetStructField(wu, 0)
    checkSatisfied(transformedBy(udtField), ClusteredDistribution(Seq(udtField)), false)
    // An index computed from such a type is not stable either: the strings of 0.0 and -0.0 stored
    // as it differ in length, so they pick different elements.
    val udtIndexed = AttributeReference("ints", ArrayType(IntegerType))()
    val ud = AttributeReference("ud", doubleUDT)()
    checkSatisfied(KeyedPartitioning(Seq(GetArrayItem(udtIndexed, Length(Cast(ud, StringType)))),
      Seq(InternalRow(1), InternalRow(2))), ClusteredDistribution(Seq(udtIndexed, ud)), false)

    // `spark.sql.legacy.v2.bucketing.transformClustersUnstableColumns.enabled` restores the rule
    // from before: a reference that is a cluster key covers it, whatever its type.
    withSQLConf(SQLConf.LEGACY_V2_BUCKETING_TRANSFORM_CLUSTERS_UNSTABLE_COLUMNS.key -> "true") {
      Seq(s -> transformOf(s), d -> transformOf(d), d -> transformOf(Cast(d, StringType)))
        .foreach { case (col, transform) =>
          checkSatisfied(KeyedPartitioning(Seq(transform), Seq(InternalRow(1), InternalRow(2))),
            ClusteredDistribution(Seq(col)), true)
        }
      assert(mixed.positionsCoveringClusterKeys(onBoth) == Set(0, 1))
    }

    // A position over several columns covers a key through one of them, but is not one to project
    // onto, since no single cluster key stands for it: `(a, bucket(b + c))` clustered on `(a, b)`
    // projects onto `a` alone.
    val (a, b, c) = (AttributeReference("a", IntegerType)(), AttributeReference("b", IntegerType)(),
      AttributeReference("c", IntegerType)())
    val overTwo = KeyedPartitioning(Seq(a, transformOf(Add(b, c))),
      Seq(InternalRow(1, 1), InternalRow(2, 2)))
    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val spec = overTwo.createShuffleSpec(ClusteredDistribution(Seq(a, b)))
      assert(spec.joinKeyPositions == Some(Seq(0)))
      assert(spec.partitioning.expressions == Seq(a))
    }
  }

  test("SPARK-56877: fromPartitionings reuses already-consistent nested collections") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()

    // No KeyedPartitioning anywhere in the subtree: the nested collection is returned as-is.
    // Rebuilding it would make outputPartitioning of deeply nested collections (e.g. chains of
    // same-key shuffle joins) quadratic in the nesting depth.
    val hashCollection = PartitioningCollection.fromPartitionings(
      Seq(HashPartitioning(Seq(x), 10), HashPartitioning(Seq(y), 10)))
    val wrapped = PartitioningCollection.fromPartitionings(
      Seq(hashCollection, HashPartitioning(Seq(y), 10)))
    assert(wrapped.partitionings.head eq hashCollection)

    // KeyedPartitionings already share the canonical partitionKeys reference: also as-is.
    val kpX = KeyedPartitioning(Seq(x), Seq(InternalRow(1), InternalRow(2), InternalRow(3)))
    val kpY = kpX.copy(expressions = Seq(y))
    val keyedCollection = PartitioningCollection.fromPartitionings(Seq(kpX, kpY))
    val keyedWrapped = PartitioningCollection.fromPartitionings(Seq(keyedCollection, kpX))
    assert(keyedWrapped.partitionings.head eq keyedCollection)
  }

  test("SPARK-56877: fromPartitionings interns partitionKeys across nested collections") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()

    val kpX = KeyedPartitioning(Seq(x), Seq(InternalRow(1), InternalRow(2)))
    val nested = PartitioningCollection.fromPartitionings(Seq(kpX))
    // Structurally equal but reference-distinct partitionKeys.
    val kpY = KeyedPartitioning(Seq(y), Seq(InternalRow(1), InternalRow(2)))
    assert(kpX.partitionKeys ne kpY.partitionKeys)

    val combined = PartitioningCollection.fromPartitionings(Seq(nested, kpY))
    val interned = combined.partitionings.last.asInstanceOf[KeyedPartitioning]
    assert(interned.layout eq kpX.layout, "the whole layout is interned, keys and all")
  }

  test("SPARK-60859: a KeyedPartitioning plan string summarizes the partition keys") {
    val x = AttributeReference("x", IntegerType)()
    val keys = (1 to 12).map(InternalRow(_))

    withSQLConf(SQLConf.MAX_TO_STRING_FIELDS.key -> "10") {
      // One expression and the two flags leave the keys seven of the ten slots.
      assert(KeyedPartitioning(Seq(x), keys).toString ==
        s"keyedpartitioning($x, [[1], [2], [3], [4], [5], [6], [7], ... 5 more fields], " +
          "true, false)")

      // A list that fits is printed whole.
      assert(KeyedPartitioning(Seq(x), keys.take(7)).toString ==
        s"keyedpartitioning($x, [[1], [2], [3], [4], [5], [6], [7]], true, false)")

      assert(KeyedPartitioning(Seq(x), keys.take(8)).toString ==
        s"keyedpartitioning($x, [[1], [2], [3], [4], [5], [6], [7], ... 1 more fields], " +
          "true, false)")

      // An origin after the flags takes a slot from the keys in turn.
      val marked = KeyedPartitioning(Seq(x), keys)
        .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
      assert(marked.toString ==
        s"keyedpartitioning($x, [[1], [2], [3], [4], [5], [6], ... 6 more fields], " +
          "true, false, HASH_ROUTING)")

      // Both origins take a slot each.
      val stamped = marked.withLayout(_.copy(ungroupingOrigin = Some(SPLIT_FOR_JOIN)))
      assert(stamped.toString ==
        s"keyedpartitioning($x, [[1], [2], [3], [4], [5], ... 7 more fields], " +
          "true, false, HASH_ROUTING, SPLIT_FOR_JOIN)")

      // The expressions take a slot each too.
      val y = AttributeReference("y", IntegerType)()
      val z = AttributeReference("z", IntegerType)()
      val composite = (1 to 12).map(i => InternalRow(i, i, i))
      assert(KeyedPartitioning(Seq(x, y, z), composite).toString ==
        s"keyedpartitioning($x, $y, $z, [[1,1,1], [2,2,2], [3,3,3], [4,4,4], [5,5,5], " +
          "... 7 more fields], true, false)")

      // An empty key list prints nothing, as before.
      assert(KeyedPartitioning(Seq(x), Seq.empty).toString ==
        s"keyedpartitioning($x, true, false)")
    }

    // With no slot left for the keys, the fields after them win.
    withSQLConf(SQLConf.MAX_TO_STRING_FIELDS.key -> "3") {
      assert(KeyedPartitioning(Seq(x), keys).toString ==
        s"keyedpartitioning($x, true, false)")
    }

    // `simpleString` takes the whole field budget from its argument: the expression and the two
    // flags come first, and the keys get what is left.
    val plain = KeyedPartitioning(Seq(x), keys)
    assert(plain.simpleString(3) == s"keyedpartitioning($x, true, false)")
    assert(plain.simpleString(4) ==
      s"keyedpartitioning($x, [[1], ... 11 more fields], true, false)")
    assert(plain.simpleString(5) ==
      s"keyedpartitioning($x, [[1], [2], ... 10 more fields], true, false)")

    // Below the fields around the keys, the budget cuts the trailing fields too.
    assert(plain.simpleString(2) == s"keyedpartitioning($x, true, ... 1 more fields)")

    // A partitioning that crossed the wire has no key rows, and printing it must not throw.
    val serializer = new JavaSerializer(new SparkConf()).newInstance()
    val restored = serializer.deserialize[KeyedPartitioning](
      serializer.serialize(KeyedPartitioning(Seq(x), keys)))
    assert(restored.toString == s"keyedpartitioning($x, null, true, false)")
  }

  test("SPARK-59050: a marked one-partition layout keeps the global ordering claim") {
    // The one-partition exemption inside `keysSatisfy`'s ordered branch: a single partition
    // holds every row, so an out-of-set key cannot break the cross-partition sequence, while
    // two partitions can (the e2e `ORDER BY` repro measures that). Positive control: an
    // always-false gate would shuffle these plans for nothing.
    val a = AttributeReference("a", IntegerType)()
    val ordered = OrderedDistribution(Seq(SortOrder(a, Ascending)))
    val markedOne = KeyedPartitioning(Seq(a), Seq(InternalRow(1)))
      .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    val markedTwo = KeyedPartitioning(Seq(a), Seq(InternalRow(1), InternalRow(2)))
      .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    withSQLConf(SQLConf.V2_BUCKETING_SORTING_ENABLED.key -> "true") {
      checkSatisfied(markedOne, ordered, true)
      checkSatisfied(markedTwo, ordered, false)
    }
  }

  test("SPARK-59050: fromPartitionings normalizes the unknown-keys marker by OR") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val marked = KeyedPartitioning(Seq(x), Seq(InternalRow(1), InternalRow(2)))
      .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    val plain = KeyedPartitioning(Seq(y), Seq(InternalRow(1), InternalRow(2)))
    val combined = PartitioningCollection.fromPartitionings(Seq(marked, plain))
    // The conservative direction: an unmarked member must never excuse marked data, because a
    // merged marker only costs a shuffle while dropping one could cost correctness.
    val members = combined.partitionings.map(_.asInstanceOf[KeyedPartitioning])
    assert(members.forall(_.mayContainUnknownPartitionKeys), members.toString)
    assert(members.last.layout eq members.head.layout)

    // A member that lost the routing makes the joint layout lose it as well.
    val lost = KeyedPartitioning(Seq(x), Seq(InternalRow(1), InternalRow(2)))
      .withLayout(_.copy(unknownKeysOrigin = Some(ROUTING_LOST)))
    val withLost = PartitioningCollection.fromPartitionings(Seq(lost, plain))
    val lostMembers = withLost.partitionings.map(_.asInstanceOf[KeyedPartitioning])
    assert(lostMembers.forall(_.mayContainUnknownPartitionKeys), lostMembers.toString)
    assert(lostMembers.forall(!_.unknownKeysRouted), lostMembers.toString)
    assert(lostMembers.last.layout eq lostMembers.head.layout)
  }

  test("SPARK-59050: PartitioningCollection requires members to agree on the marker") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val keys = Seq(InternalRow(1), InternalRow(2))
    val base = KeyedPartitioning(Seq(x), keys)
    val marked = base.withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    // The marker lives on the layout, so two members that disagree on it hold two layouts, and the
    // one `eq` on the layout refuses them. There is no clause of its own to reach.
    val disagree =
      KeyedPartitioning(Seq(y), marked.layout.copy(unknownKeysOrigin = None))
    val err = intercept[IllegalArgumentException] {
      PartitioningCollection(Seq(marked, disagree))
    }
    assert(err.getMessage.contains("share the same KeyLayout reference"))
  }

  test("SPARK-59050: fromPartitionings normalizes the unknown-keys marker through nesting") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val keys = Seq(InternalRow(1), InternalRow(2))
    val marked = KeyedPartitioning(Seq(x), keys)
      .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    val plainNested = PartitioningCollection.fromPartitionings(
      Seq(KeyedPartitioning(Seq(y), keys)))
    val combined = PartitioningCollection.fromPartitionings(Seq(marked, plainNested))
    // The nested collection must be rebuilt with the OR'd-on marker, not excused: only the
    // recursive arm of `fromPartitionings` carries the flag into it.
    val leaves = PartitioningCollection.flatten(combined)
      .collect { case k: KeyedPartitioning => k }
    assert(leaves.length === 2, combined.toString)
    assert(leaves.forall(_.mayContainUnknownPartitionKeys), leaves.toString)
    assert(leaves.forall(_.layout eq leaves.head.layout),
      "the interned layout must survive the rebuild")
  }

  test("SPARK-59050: PartitioningCollection requires a nested collection to agree on the " +
    "marker") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val keys = Seq(InternalRow(1), InternalRow(2))
    val base = KeyedPartitioning(Seq(x), keys)
    val markedNested = PartitioningCollection.fromPartitionings(Seq(
      base.withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))))
    val plain = base.copy(expressions = Seq(y))
    // The nested collection is internally uniform, so its own construction passes. The outer
    // constructor must still catch its representative against the unmarked sibling, and the marker
    // living on the layout is what makes that one `eq` enough.
    val err = intercept[IllegalArgumentException] {
      PartitioningCollection(Seq(markedNested, plain))
    }
    assert(err.getMessage.contains("share the same KeyLayout reference"))
  }

  test("SPARK-56877: PartitioningCollection enforces the invariant through nesting") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()

    val kpX = KeyedPartitioning(Seq(x), Seq(InternalRow(1), InternalRow(2)))
    val nested = PartitioningCollection.fromPartitionings(Seq(kpX))

    val kpY = KeyedPartitioning(Seq(y), Seq(InternalRow(1), InternalRow(2)))
    val refMismatch = intercept[IllegalArgumentException] {
      PartitioningCollection(Seq(nested, kpY))
    }
    assert(refMismatch.getMessage.contains("share the same KeyLayout reference"))

    val kpXY = KeyedPartitioning(Seq(x, y), Seq(InternalRow(1, 1), InternalRow(2, 2)))
    val arityMismatch = intercept[IllegalArgumentException] {
      PartitioningCollection(Seq(nested, kpXY))
    }
    assert(arityMismatch.getMessage.contains("matching expression arity"))
  }

  test("SPARK-59285: fromPartitionings refuses a member that disagrees on isGrouped") {
    // Interning now replaces a member's layout whole, where it used to keep each member's own
    // `isGrouped`. Whether the keys are unique is a property of the keys, so a member that
    // disagrees about it over equal keys is wrong, and interning would hide that.
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val keys = Seq(InternalRow(1), InternalRow(2))

    val kpX = KeyedPartitioning(Seq(x), keys)
    val ungrouped = KeyedPartitioning(Seq(y), keys).withLayout(_.copy(isGrouped = false))
    val mismatch = intercept[IllegalArgumentException] {
      PartitioningCollection.fromPartitionings(Seq(kpX, ungrouped))
    }
    assert(mismatch.getMessage.contains("must agree on isGrouped"))
  }

  test("SPARK-59057: toGrouped and KeyedShuffleSpec.createPartitioning keep isCollapsed sticky") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()

    val collapsedKP = KeyedPartitioning(Seq(x), Seq(InternalRow(1), InternalRow(1), InternalRow(2)))
      .withLayout(_.copy(isCollapsed = true))
    assert(collapsedKP.toGrouped.isCollapsed, "toGrouped must keep isCollapsed sticky")

    val spec = KeyedShuffleSpec(collapsedKP, ClusteredDistribution(Seq(x)))
    val created = spec.createPartitioning(Seq(y)).asInstanceOf[KeyedPartitioning]
    assert(created.isCollapsed, "createPartitioning must keep isCollapsed sticky")
  }
}
