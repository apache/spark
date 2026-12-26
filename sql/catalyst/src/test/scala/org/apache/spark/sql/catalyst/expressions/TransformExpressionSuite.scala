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

package org.apache.spark.sql.catalyst.expressions

import scala.collection.immutable.BitSet

import org.apache.logging.log4j.Level

import org.apache.spark.{SparkArithmeticException, SparkException, SparkFunSuite, SparkThrowable}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{AnsiTypeCoercion, TypeCoercion}
import org.apache.spark.sql.catalyst.encoders.{ExamplePoint, ExamplePointUDT}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenContext
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke}
import org.apache.spark.sql.catalyst.plans.physical.KeyedPartitioning
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, DateTimeUtils, GenericArrayData, IntervalUtils}
import org.apache.spark.sql.connector.catalog.functions.{BoundFunction, Reducer, ReducibleFunction, ScalarFunction}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.types.{ArrayType, BinaryType, CalendarIntervalType, DataType, DataTypeTestUtils, DateType, DayTimeIntervalType, Decimal, DecimalType, DoubleType, FloatType, IntegerType, LongType, MapType, ShortType, StringType, StructField, StructType, TimestampFamily, TimestampLTZNanosType, TimestampNTZNanosType, TimestampNTZType, TimestampType, TimeType, UserDefinedType, VarcharType, VariantType, VectorDataType, YearMonthIntervalType}
import org.apache.spark.unsafe.types.{CalendarInterval, TimestampNanosVal, UTF8String}

class TransformExpressionSuite extends SparkFunSuite with ExpressionEvalHelper {

  /** The logger the log tests attach their appender to, so that other loggers stay out. */
  private val transformLogger = Seq(classOf[TransformExpression].getName)

  /**
   * A bound function with a stable canonical name and no `equals` of its own. A plain class, NOT a
   * case class: a case class would bring structural `equals`, which is the connector-provided
   * comparison these tests are trying to do without.
   */
  private class NamedFunction(canonical: String) extends ScalarFunction[Int] {
    override def inputTypes(): Array[DataType] = Array(IntegerType)
    override def resultType(): DataType = IntegerType
    override def name(): String = canonical
    override def canonicalName(): String = canonical
  }

  /** Honours the contract in `BoundFunction#equals`. */
  private class ComparableFunction extends NamedFunction("test.comparable") {
    override def equals(other: Any): Boolean = other.isInstanceOf[ComparableFunction]
    override def hashCode(): Int = canonicalName().hashCode
  }

  private val a = AttributeReference("a", IntegerType)()
  private val b = AttributeReference("b", IntegerType)()

  private def bucket(function: BoundFunction, child: Expression, numBuckets: Int = 4) =
    TransformExpression(function, Seq(Literal(numBuckets), child), BitSet(0))

  test("SPARK-50593: a scan reports a layout over keys the key ordering can compare") {
    // The scan sorts the reported keys with `groupedKeyRowOrdering`, which compares a map entry by
    // entry, a `CALENDAR INTERVAL` in generated code, and an array, struct or UDT by what it holds,
    // but not a `VARIANT`. So a key over a type that holds a map, or an interval, is reported, one
    // that holds a `VARIANT` anywhere is not, and the ordering can compare two values of each type
    // that is.
    val mapType = MapType(IntegerType, IntegerType)
    val mapUdt = new UserDefinedType[Map[Int, Int]] {
      override def sqlType: DataType = mapType
      override def serialize(m: Map[Int, Int]): Any = ArrayBasedMapData(m)
      override def deserialize(datum: Any): Map[Int, Int] = Map.empty
      override def userClass: Class[Map[Int, Int]] = classOf[Map[Int, Int]]
    }
    def map(k: Int, v: Int): Any = ArrayBasedMapData(Map(k -> v))
    Seq[(DataType, Any, Any)](
      (mapType, map(1, 10), map(1, 20)),
      (ArrayType(mapType), new GenericArrayData(Array(map(1, 10))),
        new GenericArrayData(Array(map(2, 10)))),
      (StructType(Seq(StructField("x", mapType))), InternalRow(map(1, 10)),
        InternalRow(map(1, 11))),
      (mapUdt, map(1, 10), map(3, 10)),
      (CalendarIntervalType, new CalendarInterval(0, 1, 0),
        new CalendarInterval(0, 2, 0))).foreach { case (dataType, lo, hi) =>
      val key = AttributeReference("k", dataType)()
      assert(KeyedPartitioning.supportsExpressions(Seq(key)), dataType)
      val ordering = KeyedPartitioning.groupedKeyRowOrdering(Seq(dataType))
      assert(ordering.compare(InternalRow(lo), InternalRow(hi)) < 0, dataType)
    }
    Seq[DataType](VariantType, MapType(IntegerType, VariantType), ArrayType(VariantType),
        StructType(Seq(StructField("x", MapType(IntegerType, VariantType))))).foreach { dataType =>
      assert(!KeyedPartitioning.supportsExpressions(Seq(AttributeReference("k", dataType)())),
        dataType)
    }
  }

  test("SPARK-50593: only a new parameterized transform needs a column stored alike") {
    // A transform with literal parameters over a `UTF8_LCASE` string or a column that is or holds a
    // `FLOAT` or `DOUBLE`, a map key and a UDT's underlying type included, may split equal values,
    // so it is not reported. A `bucket` and a transform without parameters over the same columns
    // are not refused here; SPARK-62150 is to refuse them through the clustering inference.
    val lcase = AttributeReference("s", StringType("UTF8_LCASE"))()
    val double = AttributeReference("d", DoubleType)()
    val float = AttributeReference("f", FloatType)()
    val nested = AttributeReference("n", StructType(Seq(StructField("x", DoubleType))))()
    val doubles = AttributeReference("ds", ArrayType(DoubleType))()
    val doubleValues = AttributeReference("dm", MapType(IntegerType, DoubleType))()
    val nestedLcase =
      AttributeReference("ns", StructType(Seq(StructField("x", StringType("UTF8_LCASE")))))()
    val lcases = AttributeReference("as", ArrayType(StringType("UTF8_LCASE")))()
    val doubleKeys = AttributeReference("dk", MapType(DoubleType, IntegerType))()
    // An `ExamplePointUDT` point is stored as an array of two `DOUBLE`s.
    val point = AttributeReference("pt", new ExamplePointUDT)()
    class LcaseUDT extends UserDefinedType[UTF8String] {
      override def sqlType: DataType = StringType("UTF8_LCASE")
      override def serialize(obj: UTF8String): Any = obj
      override def deserialize(datum: Any): UTF8String = datum.asInstanceOf[UTF8String]
      override def userClass: Class[UTF8String] = classOf[UTF8String]
    }
    val lcaseUdt = AttributeReference("lu", new LcaseUDT)()
    val floats = AttributeReference("fv", VectorDataType(FloatType, 3))()
    val columns = Seq(lcase, double, float, nested, doubles, doubleValues, nestedLcase, lcases,
      doubleKeys, point, lcaseUdt, floats)
    columns.foreach { column =>
      val withParameter = TransformExpression(new NamedFunction("test.param"), Seq(column,
        Literal(1)), BitSet(1))
      val bucketed = TransformExpression(
        new NamedFunction("bucket"), Seq(Literal(4), column), BitSet(0),
        fromBucketTransform = true)
      val parameterless = TransformExpression(
        new NamedFunction("test.plain"), Seq(column), BitSet.empty)
      assert(!KeyedPartitioning.supportsExpressions(Seq(withParameter)), withParameter)
      assert(KeyedPartitioning.supportsExpressions(Seq(bucketed)), bucketed)
      assert(KeyedPartitioning.supportsExpressions(Seq(parameterless)), parameterless)
    }
    // A UDT is judged by its underlying type, so one stored as an `INT` is reported.
    class IntUDT extends UserDefinedType[Integer] {
      override def sqlType: DataType = IntegerType
      override def serialize(obj: Integer): Any = obj
      override def deserialize(datum: Any): Integer = datum.asInstanceOf[Integer]
      override def userClass: Class[Integer] = classOf[Integer]
    }
    val intUdt = AttributeReference("iu", new IntUDT)()
    val overIntUdt = TransformExpression(
      new NamedFunction("test.param"), Seq(intUdt, Literal(1)), BitSet(1))
    assert(KeyedPartitioning.supportsExpressions(Seq(overIntUdt)), overIntUdt)
  }

  test("SPARK-58769: expression equality follows the function's own equals") {
    // Spark does not derive transform identity itself -- it defers to the connector, because only
    // the connector knows which of its state matters. Separate instances of a function that does
    // not implement `equals` therefore yield expressions that do not compare equal. See
    // BoundFunction#equals.
    assert(
      bucket(new NamedFunction("test.bucket"), a) != bucket(new NamedFunction("test.bucket"), a),
      "no equals on the function means no equality across binds")

    val shared = new NamedFunction("test.bucket")
    assert(bucket(shared, a) == bucket(shared, a), "a shared instance is equal either way")

    // A function that does implement it gets the deduplication.
    val left = bucket(new ComparableFunction, a)
    val right = bucket(new ComparableFunction, a)
    assert(left.function ne right.function, "the fixture must use distinct function instances")
    assert(left == right)
    assert(left.semanticEquals(right))
    assert(ExpressionSet(Seq(left, right)).size == 1)
  }

  test("SPARK-58769: the two comparisons agree for a function that follows the contract") {
    // `equals` is the finer comparison and the canonical name the coarser one, so a function that
    // overrides both answers both consistently. They still differ in what they take into account:
    // `isSameFunction` ignores which column an argument is, because a join compares
    // bucket(4, left.id) against bucket(4, right.id) and recovers the positions separately, while
    // equality does not. It still compares the literals and the arguments' shapes.
    val left = bucket(new ComparableFunction, a)
    val right = bucket(new ComparableFunction, b)
    assert(left.function ne right.function, "the fixture must use distinct function instances")
    assert(left.function == right.function)
    assert(left.function.canonicalName() == right.function.canonicalName())
    assert(left.isSameFunction(right), "the same partition function, arguments aside")
    assert(left != right, "but not the same expression, since the arguments differ")
  }

  test("SPARK-58769: the function's equals does not override the arguments") {
    // A coarse comparison on the connector's side does not have to carry the whole identity: the
    // transform's arguments and bucket count are compared separately, by Spark.
    assert(bucket(new ComparableFunction, a) != bucket(new ComparableFunction, b),
      "different argument")
    assert(bucket(new ComparableFunction, a, 4) != bucket(new ComparableFunction, a, 8),
      "different bucket count")
  }

  test("SPARK-59121: hasSameReducedKeys recognises the pairing that reduced both sides") {
    // A join that reduces both sides leaves their keys in a space neither transform names, and the
    // pairing that produced it is the only thing that tells two such spaces apart.
    val fn = new NamedFunction("test.bucket")
    val b12 = bucket(fn, a, 12)
    val b8 = bucket(fn, a, 8)
    val b18 = bucket(fn, a, 18)
    val left = b12.reducedTogetherWith(b8)
    val right = b8.reducedTogetherWith(b12)

    assert(TransformExpression.hasReducedKeys(left) && TransformExpression.hasReducedKeys(right))
    assert(left.hasSameReducedKeys(left), "an expression shares its own key space")
    assert(left.hasSameReducedKeys(right), "the two sides of one reduce share theirs")
    assert(right.hasSameReducedKeys(left), "and the relation is symmetric")

    assert(!left.hasSameReducedKeys(b12.reducedTogetherWith(b18)),
      "another pairing is another key space")
    assert(!left.hasSameReducedKeys(b12), "an unreduced side never shares one")
    assert(!b12.hasSameReducedKeys(left))
    assert(!b12.hasSameReducedKeys(b8), "nor do two unreduced ones")
  }

  test("SPARK-50593: a floating point parameter leaves a transform with no identity") {
    // `Literal` equals 0.0 and -0.0, and every NaN, while a function can tell them apart. So a
    // transform with such a parameter is not the same as any other, itself included.
    val fn = new NamedFunction("test.scale")
    def t(p: Any, dataType: DataType): TransformExpression =
      TransformExpression(fn, Seq(a, Literal(p, dataType)), BitSet(1))
    assert(t(0.0, DoubleType).functionId.isEmpty && t(0.0f, FloatType).functionId.isEmpty)
    assert(t(1.5, DoubleType).functionId.isEmpty, "the type decides, not the value")
    val nested = Literal.create(Seq(0.0), ArrayType(DoubleType))
    assert(TransformExpression(fn, Seq(a, nested), BitSet(1)).functionId.isEmpty)
    // Also behind a UDT, whose values are stored as its underlying type.
    val point = new ExamplePointUDT
    val udtParam = Literal.create(point.serialize(new ExamplePoint(0.0, 1.0)), point)
    assert(TransformExpression(fn, Seq(a, udtParam), BitSet(1)).functionId.isEmpty)
    // A scan asks the same of its transform without the identity, which calls the connector's
    // canonicalName(), so both refuse each of these. A floating point column is not a
    // parameter, but a transform with parameters over one is not reported either, since it may
    // put `0.0` and `-0.0`, which are equal, under two keys.
    val mapParam = Literal.create(Map(1 -> 0.0), MapType(IntegerType, DoubleType))
    val mapKeyParam = Literal.create(Map(0.0 -> 1), MapType(DoubleType, IntegerType))
    val structParam = Literal.create(InternalRow(0.0),
      StructType(Seq(StructField("d", DoubleType))))
    Seq(t(0.0, DoubleType), t(0.0f, FloatType), TransformExpression(fn, Seq(a, nested), BitSet(1)),
        TransformExpression(fn, Seq(a, udtParam), BitSet(1)),
        TransformExpression(fn, Seq(a, mapParam), BitSet(1)),
        TransformExpression(fn, Seq(a, mapKeyParam), BitSet(1)),
        TransformExpression(fn, Seq(a, structParam), BitSet(1)),
        TransformExpression(fn, Seq(a, Literal(2), Literal(0.0)), BitSet(1, 2))).foreach { p =>
      assert(p.functionId.isEmpty, p)
      assert(!KeyedPartitioning.supportsExpressions(Seq(p)), p)
    }
    // So is a nested transform's own parameter, and a transform with no column or two, which no
    // scan reports.
    val twoColumns = TransformExpression(fn, Seq(a, b, Literal(0.0)), BitSet(2))
    Seq(TransformExpression(fn, Seq(Literal(4), t(0.0, DoubleType)), BitSet(0)),
        TransformExpression(fn, Seq(Literal(0.0)), BitSet(0)), twoColumns).foreach { p =>
      assert(p.functionId.isEmpty, p)
    }
    val d = AttributeReference("d", DoubleType)()
    val overDouble = TransformExpression(fn, Seq(d, Literal(2)), BitSet(1))
    assert(!KeyedPartitioning.supportsExpressions(Seq(overDouble)), overDouble)
    // An exact fractional type is a parameter like any other.
    val decimal = t(Decimal(BigDecimal("1.50"), 10, 2), DecimalType(10, 2))
    assert(decimal.functionId.isDefined && KeyedPartitioning.supportsExpressions(Seq(decimal)))
    assert(!t(0.0, DoubleType).isSameFunction(t(-0.0, DoubleType)))
    assert(!t(1.5, DoubleType).isSameFunction(t(1.5, DoubleType)))
    assert(t(2, IntegerType).isSameFunction(t(2, IntegerType)), "other types keep their identity")
    // Nor is it reduced, whichever entry point asks: the connector is never asked about it.
    var asked = 0
    val reducible = new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, DoubleType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "test.reducible_scale"
      override def canonicalName(): String = name()
      override def reducer(
          thisParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]],
          otherFunction: ReducibleFunction[_, _],
          otherParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]])
          : Reducer[Int, Int] = { asked += 1; null }
    }
    def r(p: Double): TransformExpression =
      TransformExpression(reducible, Seq(a, Literal(p, DoubleType)), BitSet(1))
    assert(r(0.0).pairReducers(r(-0.0)) == ((None, None)) && r(0.0).reducers(r(-0.0)).isEmpty)
    assert(asked == 0)
  }

  test("SPARK-50593: a bucket and a parameterless transform are offered reducer(other) only") {
    // Their arguments do not line up, as the bucket's count comes first, so the generalized
    // overload is not asked. A bucket that returns null from the parameterless one keeps the
    // other side's reducer.
    var generalized = 0
    val reducer = new Reducer[Int, Int] {
      override def reduce(v: Int): Int = v
      override def resultType(): DataType = IntegerType
    }
    def function(canonical: String, onto: Reducer[Int, Int])
        : ScalarFunction[Int] with ReducibleFunction[Int, Int] = new ScalarFunction[Int]
        with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = canonical
      override def canonicalName(): String = canonical
      override def reducer(other: ReducibleFunction[_, _]): Reducer[Int, Int] = onto
      override def reducer(
          thisParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]],
          otherFunction: ReducibleFunction[_, _],
          otherParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]])
          : Reducer[Int, Int] = { generalized += 1; null }
    }
    val bucket = TransformExpression(function("test.bucket", null), Seq(Literal(4), a), BitSet(0),
      fromBucketTransform = true)
    val days = TransformExpression(function("test.days", reducer), Seq(b), BitSet.empty)

    assert(bucket.pairReducers(days) == ((None, Some(reducer))))
    assert(days.pairReducers(bucket) == ((Some(reducer), None)))
    assert(bucket.isCompatible(days) && days.isCompatible(bucket))
    // Over columns that do not line up, or for a transform that is not a V2 `bucket`, neither
    // is asked.
    val overExpression = TransformExpression(days.function, Seq(Add(b, Literal(1))), BitSet.empty)
    assert(bucket.pairReducers(overExpression) == ((None, None)))
    assert(bucket.copy(fromBucketTransform = false).pairReducers(days) == ((None, None)))
    // A transform with a parameter in another position is offered neither overload.
    val truncate = TransformExpression(days.function, Seq(b, Literal(3)), BitSet(1))
    assert(bucket.pairReducers(truncate) == ((None, None)))
    assert(truncate.pairReducers(bucket) == ((None, None)))
    assert(generalized == 0)
  }

  /** A reducer for the tests that only ask whether one is given. */
  private val unchanged = new Reducer[Int, Int] {
    override def reduce(v: Int): Int = v
    override def resultType(): DataType = IntegerType
  }

  /** A function of a column and a parameter, whose generalized reducer gives `answer`. */
  private def widthFunction(canonical: String, declared: DataType, answer: Reducer[Int, Int])
      : ScalarFunction[Int] with ReducibleFunction[Int, Int] =
    new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, declared)
      override def resultType(): DataType = IntegerType
      override def name(): String = canonical
      override def canonicalName(): String = canonical
      override def reducer(
          thisParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]],
          otherFunction: ReducibleFunction[_, _],
          otherParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]])
          : Reducer[Int, Int] = answer
    }

  test("SPARK-50593: what the other side cannot take limits which reducers are asked") {
    def width(f: BoundFunction, column: Expression, parameter: Literal): TransformExpression =
      TransformExpression(f, Seq(column, parameter), BitSet(1))
    val whole = width(widthFunction("test.whole", IntegerType, unchanged), a, Literal(3))
    // A null parameter, which no reducer is given.
    val nullWidth = width(widthFunction("test.null_width", IntegerType, null), b,
      Literal(null, IntegerType))
    // A floating point parameter, which leaves the transform with no identity.
    val floating = width(widthFunction("test.floating", DoubleType, null), b, Literal(2.0d))
    Seq(nullWidth, floating).foreach { other =>
      assert(whole.pairReducers(other) == ((None, None)), other)
      assert(other.pairReducers(whole) == ((None, None)), other)
    }

    // The other bucket's count is an INT where its function declares a BIGINT, so neither side is
    // asked the generalized overload, and this one reduces through the deprecated one.
    var generalized = 0
    def bucketFunction(declaredCount: DataType, answer: Reducer[Int, Int])
        : ScalarFunction[Int] with ReducibleFunction[Int, Int] =
      new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
        override def inputTypes(): Array[DataType] = Array(declaredCount, IntegerType)
        override def resultType(): DataType = IntegerType
        override def name(): String = "bucket"
        override def canonicalName(): String = "test.bucket_" + declaredCount.typeName
        override def reducer(
            thisParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]],
            otherFunction: ReducibleFunction[_, _],
            otherParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]])
            : Reducer[Int, Int] = { generalized += 1; null }
        override def reducer(
            thisNumBuckets: Int,
            otherBucketFunction: ReducibleFunction[_, _],
            otherNumBuckets: Int): Reducer[Int, Int] = answer
      }
    def v2Bucket(f: BoundFunction, column: Expression, numBuckets: Int): TransformExpression =
      TransformExpression(f, Seq(Literal(numBuckets), column), BitSet(0),
        fromBucketTransform = true)
    val declared = v2Bucket(bucketFunction(IntegerType, unchanged), a, 4)
    val differs = v2Bucket(bucketFunction(LongType, null), b, 2)
    assert(declared.pairReducers(differs) == ((Some(unchanged), None)))
    assert(generalized == 0)
  }

  test("SPARK-50593: reducer(other) is offered only a pair it can answer for") {
    // Implements only `reducer(other)`, as a `days` function does.
    val plain = new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "test.plain"
      override def canonicalName(): String = name()
      override def reducer(other: ReducibleFunction[_, _]): Reducer[Int, Int] = unchanged
    }
    // Not a pair where a side has a parameter, which the overload does not take, unless it is a
    // bucket against a transform with none.
    val days = TransformExpression(plain, Seq(a), BitSet.empty)
    val truncate = TransformExpression(widthFunction("test.width", IntegerType, null),
      Seq(b, Literal(3)), BitSet(1))
    assert(days.pairReducers(truncate) == ((None, None)))
    assert(truncate.pairReducers(days) == ((None, None)))
    // Nor where the side with the parameter is the one that keeps the generalized default.
    val legacyTruncate = TransformExpression(plain, Seq(b, Literal(3)), BitSet(1))
    val hours = TransformExpression(widthFunction("test.hours", IntegerType, null), Seq(a),
      BitSet.empty)
    assert(legacyTruncate.pairReducers(hours) == ((None, None)))

    // Nor a pair whose generalized overload returned `null`, which is final.
    def refusing(canonical: String)
        : ScalarFunction[Int] with ReducibleFunction[Int, Int] = new ScalarFunction[Int]
        with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = canonical
      override def canonicalName(): String = canonical
      override def reducer(other: ReducibleFunction[_, _]): Reducer[Int, Int] = unchanged
      override def reducer(
          thisParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]],
          otherFunction: ReducibleFunction[_, _],
          otherParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]])
          : Reducer[Int, Int] = null
    }
    val left = TransformExpression(refusing("test.left"), Seq(a), BitSet.empty)
    val right = TransformExpression(refusing("test.right"), Seq(b), BitSet.empty)
    assert(left.pairReducers(right) == ((None, None)))

    // Nor a bucket and a transform over more columns than the bucket has.
    val bucketOfA = TransformExpression(plain, Seq(Literal(4), a), BitSet(0),
      fromBucketTransform = true)
    val twoColumns = TransformExpression(plain, Seq(a, b), BitSet.empty)
    assert(bucketOfA.pairReducers(twoColumns) == ((None, None)))
  }

  test("SPARK-50593: a bucket and a parameterless transform log a missing reducer at DEBUG") {
    // The warning asks to override the generalized overload, which is never asked of this pair.
    // The bucket function implements no reducer at all, and the others' `reducer(other)` returns
    // null.
    val bucketFunction = new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.unreducible_bucket"
    }
    val daysFunction = new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "days"
      override def canonicalName(): String = "test.null_days"
      override def reducer(other: ReducibleFunction[_, _]): Reducer[Int, Int] = null
    }
    val hoursFunction = new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "hours"
      override def canonicalName(): String = "test.null_hours"
      override def reducer(other: ReducibleFunction[_, _]): Reducer[Int, Int] = null
    }
    val bucket = TransformExpression(bucketFunction, Seq(Literal(4), a), BitSet(0),
      fromBucketTransform = true)
    val days = TransformExpression(daysFunction, Seq(b), BitSet.empty)
    val hours = TransformExpression(hoursFunction, Seq(b), BitSet.empty)

    val appender = new LogAppender("a bucket and a parameterless transform")
    appender.setThreshold(Level.DEBUG)
    // The line's context is filled only with structured logging on.
    val structured = Logging.isStructuredLoggingEnabled
    Logging.enableStructuredLogging()
    try {
      withLogAppender(appender, loggerNames = transformLogger, level = Some(Level.DEBUG)) {
        Seq(days, hours).foreach { other =>
          assert(bucket.pairReducers(other) == ((None, None)))
          assert(other.pairReducers(bucket) == ((None, None)))
        }
      }
    } finally {
      if (!structured) Logging.disableStructuredLogging()
    }
    val lines = appender.loggingEvents.map(_.getMessage.getFormattedMessage)
    assert(!lines.exists(_.contains("implements no reducer")), lines)
    // A DEBUG line says the bucket function has none, once per pair of function classes, and its
    // context names the bucket function as well as the other.
    val noReducer = appender.loggingEvents.filter(
      _.getMessage.getFormattedMessage.contains("No reducer between"))
    assert(noReducer.size == 2, lines)
    noReducer.foreach { event =>
      assert(event.getLevel == Level.DEBUG)
      val context = event.getContextData.toMap.values().toString
      assert(context.contains(bucketFunction.getClass.getName), context)
    }
  }

  test("SPARK-50593: a float literal inside a column expression is compared by its bits") {
    // `Literal` equality equates 0.0 with -0.0 and every NaN with every other, which
    // `CAST(0.0D / a AS STRING)` and `CAST(-0.0D / a AS STRING)` tell apart.
    def t(column: Expression): TransformExpression =
      TransformExpression(new NamedFunction("test.truncate"), Seq(column, Literal(3)), BitSet(1))
    def divided(value: Double, x: Expression): TransformExpression =
      t(Cast(Divide(Literal(value), Cast(x, DoubleType)), StringType))
    val otherNaN = java.lang.Double.longBitsToDouble(0x7ff8000000000001L)

    assert(!divided(0.0, a).isSameFunction(divided(-0.0, b)))
    assert(!divided(Double.NaN, a).isSameFunction(divided(otherNaN, b)))
    assert(!t(Coalesce(Seq(Cast(a, FloatType), Literal(0.0f))))
      .isSameFunction(t(Coalesce(Seq(Cast(b, FloatType), Literal(-0.0f))))))
    val otherFloatNaN = java.lang.Float.intBitsToFloat(0x7fc00001)
    assert(!t(Coalesce(Seq(Cast(a, FloatType), Literal(Float.NaN))))
      .isSameFunction(t(Coalesce(Seq(Cast(b, FloatType), Literal(otherFloatNaN))))))
    // Nor does a float literal match a `BIGINT` literal of its bits, which `hash` takes too.
    assert(!t(Murmur3Hash(Seq(a, Literal(0.0)), 42))
      .isSameFunction(t(Murmur3Hash(Seq(b, Literal(0L)), 42))))
    // The same literal, and an expression without one, keep matching over another column.
    assert(divided(-0.0, a).isSameFunction(divided(-0.0, b)))
    assert(t(Add(a, Literal(1))).isSameFunction(t(Add(b, Literal(1)))))
  }

  test("SPARK-50593: a non-deterministic column expression has no identity") {
    val random = Add(a, Cast(Rand(Literal(1L)), IntegerType))
    val t = TransformExpression(
      new NamedFunction("test.truncate"), Seq(random, Literal(3)), BitSet(1))
    assert(t.functionId.isEmpty)
  }

  test("SPARK-50593: parameter positions, not literals, say which arguments are parameters") {
    // `bucket(8, id)` over a literal key has the key in its column's place. Only the count is a
    // parameter, and a literal column gives the transform no identity of its own.
    val fn = new NamedFunction("test.bucket")
    val overLiteral = TransformExpression(fn, Seq(Literal(8), Literal(8)), BitSet(0))
    assert(overLiteral.literalParameters == Seq(Literal(8)))
    assert(overLiteral.columnSlots == Seq(Literal(8)))
    assert(overLiteral.functionId.isEmpty)
    assert(overLiteral != TransformExpression(fn, Seq(Literal(8), Literal(8)), BitSet(0, 1)))
    // A parameterless transform over a literal input, e.g. `days` of a literal timestamp, has no
    // parameter.
    val ofLiteral = TransformExpression(fn, Seq(Literal(1L)), BitSet.empty)
    assert(ofLiteral.literalParameters.isEmpty && ofLiteral.columnSlots == Seq(Literal(1L)))
  }

  test("SPARK-50593: a parameter position has to hold a literal") {
    // So a rebuild that drops or moves a parameter, e.g. `copy(children = Seq(key))`, fails.
    val transform = bucket(new NamedFunction("test.bucket"), a)
    intercept[IllegalArgumentException](transform.copy(children = Seq(a)))
    intercept[IllegalArgumentException](transform.copy(children = Seq(b, a)))
    intercept[IllegalArgumentException](transform.copy(parameterPositions = BitSet(2)))
  }

  test("SPARK-50593: a transform rebuilt over a literal keeps its parameters") {
    // `bucket(8, id)` over `Literal(8)`: values and types are the same, and only the first
    // argument is a parameter. Rebuilt over a column again, the column replaces the literal there.
    val overLiteral = bucket(new NamedFunction("test.bucket"), a, numBuckets = 8)
      .rewriteColumnSlots(_ => Literal(8))
    assert(overLiteral.children == Seq(Literal(8), Literal(8)))
    assert(overLiteral.literalParameters == Seq(Literal(8)))
    assert(overLiteral.rewriteColumnSlots(_ => b).children == Seq(Literal(8), b))
  }

  test("SPARK-50593: rewriting a reduced transform's column keeps its partner's shape in step") {
    // A broadcast join's key expansion, or an alias projection, rewrites a reduced member's column
    // through withNewChildren. Both sides of one reduce are rewritten the same way, so they must
    // still share a key space, and a member over the expression must not share one with a member
    // over the column.
    val fn = new NamedFunction("test.bucket")
    val x = AttributeReference("x", IntegerType)()
    val z = AttributeReference("z", IntegerType)()
    val left = bucket(fn, a, 8).reducedTogetherWith(bucket(fn, b, 12))
    val right = bucket(fn, b, 12).reducedTogetherWith(bucket(fn, a, 8))
    assert(left.hasSameReducedKeys(right), "test setup")
    def over(t: TransformExpression, from: Expression, to: Expression): TransformExpression =
      t.transform { case e if e == from => to }.asInstanceOf[TransformExpression]
    val leftPlusOne = over(left, a, Add(x, Literal(1)))
    val rightPlusOne = over(right, b, Add(z, Literal(1)))
    assert(leftPlusOne.hasSameReducedKeys(rightPlusOne))
    assert(!leftPlusOne.hasSameReducedKeys(right))
  }

  test("SPARK-50593: hasSameReducedKeys discriminates non-bucket (truncate-style) reductions") {
    // Truncate reductions onto different key spaces must not compare equal: 3 with 5 lands on
    // lcm 15, and 7 with 11 on lcm 77. They would if identity ignored the width.
    val fn = new NamedFunction("test.truncate")
    def truncate(width: Int): TransformExpression = bucket(fn, a, width)

    val trunc3x5 = truncate(3).reducedTogetherWith(truncate(5))
    val trunc5x3 = truncate(5).reducedTogetherWith(truncate(3))
    val trunc7x11 = truncate(7).reducedTogetherWith(truncate(11))

    assert(trunc3x5.hasSameReducedKeys(trunc5x3), "the two sides of one reduce share their space")
    assert(!trunc3x5.hasSameReducedKeys(trunc7x11),
      "different truncate widths must reduce onto different key spaces")
    assert(!trunc7x11.hasSameReducedKeys(trunc3x5), "and symmetrically")
  }
  test("SPARK-50593: transform identity is per-argument-position, not a bag of literals") {
    // `KeyedPartitioning.supportsExpressions` requires one *column* child, not one child, so a
    // multi-argument transform reaches identity comparison. If identity collected only the literal
    // values and dropped their positions, `truncate(col, 2)` and `truncate(2, col)` would share a
    // TransformFunctionId: `isSameFunction` would answer true, `isCompatible` would short-circuit
    // on it, and `sameArgumentLayout` -- the guard that exists for exactly this -- would never run,
    // because it only executes inside `reducerOutcome`. The pair would then be treated as lined up
    // as it stands and joined with no reduce, pairing partitions that do not hold the same rows.
    val fn = new NamedFunction("test.truncate")
    val colThenLit = TransformExpression(fn, Seq(a, Literal(2)), BitSet(1))
    val litThenCol = TransformExpression(fn, Seq(Literal(2), b), BitSet(0))

    assert(colThenLit.functionId != litThenCol.functionId,
      "a literal in a different argument position is a different identity")
    assert(!colThenLit.isSameFunction(litThenCol),
      "differing argument layouts are not the same function")
    assert(!litThenCol.isSameFunction(colThenLit), "and symmetrically")
    assert(!colThenLit.isCompatible(litThenCol),
      "isCompatible must not short-circuit two differing layouts into compatible")

    // Same layout, different column: still the same function -- column identity is reconciled
    // separately, through `keyPositions`.
    assert(colThenLit.isSameFunction(TransformExpression(fn, Seq(b, Literal(2)), BitSet(1))))
    // Same layout, different literal: still distinguished.
    assert(!colThenLit.isSameFunction(TransformExpression(fn, Seq(a, Literal(3)), BitSet(1))))
    // A zero-argument transform is unaffected.
    val days = new NamedFunction("test.days")
    assert(TransformExpression(days, Seq(a), BitSet.empty).isSameFunction(
      TransformExpression(days, Seq(b), BitSet.empty)))

    // Nested transforms are compared recursively: the same outer function and literal over a
    // different inner transform is not the same function, although both literal lists are [4].
    val years = new NamedFunction("test.years")
    val outer = new NamedFunction("test.bucket")
    val overYears = bucket(outer, TransformExpression(years, Seq(a), BitSet.empty))
    val overDays = bucket(outer, TransformExpression(days, Seq(a), BitSet.empty))
    assert(!overYears.isSameFunction(overDays), "nested transforms must be compared recursively")
    assert(
      overYears.isSameFunction(bucket(outer, TransformExpression(years, Seq(b), BitSet.empty))),
      "the same nested function over a different column is still the same function")

    // An expression argument is compared by its shape: `a + 1` and `b + 1` are the same function of
    // their columns, while `a + 1` and `a + 2`, or `a + 1` and a bare column, are not.
    assert(bucket(outer, Add(a, Literal(1))).isSameFunction(bucket(outer, Add(b, Literal(1)))))
    assert(!bucket(outer, Add(a, Literal(1))).isSameFunction(bucket(outer, Add(a, Literal(2)))))
    assert(!bucket(outer, Add(a, Literal(1))).isSameFunction(bucket(outer, a)))
  }

  test("SPARK-50593: hasSameReducedKeys tells nested transforms apart, like isSameFunction") {
    // A nested transform is part of the identity, so bucket(4, years(c)) and bucket(4, days(c))
    // reduce onto different key spaces, just as isSameFunction tells them apart.
    val outer = new NamedFunction("test.bucket")
    val years = new NamedFunction("test.years")
    val days = new NamedFunction("test.days")
    val partner = bucket(outer, a, 8)
    val overYears = bucket(outer, TransformExpression(years, Seq(a), BitSet.empty))
    val overDays = bucket(outer, TransformExpression(days, Seq(a), BitSet.empty))

    assert(!overYears.isSameFunction(overDays))
    assert(!overYears.reducedTogetherWith(partner)
      .hasSameReducedKeys(overDays.reducedTogetherWith(partner)),
      "a different nested transform is a different reduced key space")
    assert(overYears.reducedTogetherWith(partner)
      .hasSameReducedKeys(
        bucket(outer, TransformExpression(years, Seq(b), BitSet.empty)).reducedTogetherWith(
          partner)),
      "the same nested transform over another column is the same key space")
  }

  test("SPARK-50593: a transform with an argument over two columns has no identity") {
    val fn = new NamedFunction("test.bucket")
    val plusOne = bucket(fn, Add(a, b))
    assert(plusOne.functionId.isEmpty)
    assert(!plusOne.isSameFunction(plusOne), "never the same, not even as itself")
    // Nesting one inside a transform takes the identity away from the outer one too.
    val nested = bucket(fn, TransformExpression(fn, Seq(Add(a, b)), BitSet.empty))
    assert(nested.functionId.isEmpty)
    // One column, however wrapped, has an identity.
    assert(bucket(fn, Add(a, a)).functionId.isDefined)

    // Recording a reduce needs an identity on both sides: reducedWith stores the partner's, and
    // silently skipping the mark would report reduced keys as raw. So it fails loudly.
    val ok = bucket(fn, a, 8)
    Seq(() => plusOne.reducedTogetherWith(ok), () => ok.reducedTogetherWith(plusOne)).foreach { f =>
      val e = intercept[SparkException](f())
      assert(e.getMessage.contains("without an identity"))
    }
  }

  test("SPARK-50593: isSameFunction and hasSameReducedKeys agree on every pair") {
    // The two questions are answered from one value, `functionId`. Pin that they cannot drift:
    // for every pair of transforms that have an identity, "same function" and "reduced onto the
    // same key space with the same partner" must give the same answer.
    val bucketFn = new NamedFunction("test.bucket")
    val truncFn = new NamedFunction("test.truncate")
    val years = new NamedFunction("test.years")
    val days = new NamedFunction("test.days")
    val s = AttributeReference("s", StructType(Seq(StructField("f", IntegerType))))()
    val shapes: Seq[TransformExpression] = Seq(
      bucket(bucketFn, a, 4), bucket(bucketFn, b, 4), bucket(bucketFn, a, 8),
      TransformExpression(truncFn, Seq(a, Literal(2)), BitSet(1)),
      TransformExpression(truncFn, Seq(Literal(2), b), BitSet(0)),
      TransformExpression(truncFn, Seq(a, Literal(3)), BitSet(1)),
      bucket(bucketFn, GetStructField(s, 0)),
      bucket(bucketFn, TransformExpression(years, Seq(a), BitSet.empty)),
      bucket(bucketFn, TransformExpression(days, Seq(b), BitSet.empty)),
      TransformExpression(years, Seq(a), BitSet.empty),
        TransformExpression(days, Seq(a), BitSet.empty))
    assert(shapes.forall(_.functionId.isDefined), "the fixture needs identities throughout")
    val partner = bucket(bucketFn, a, 16)
    for (x <- shapes; y <- shapes) {
      val sameFunction = x.isSameFunction(y)
      val sameKeys =
        x.reducedTogetherWith(partner).hasSameReducedKeys(y.reducedTogetherWith(partner))
      assert(sameFunction == sameKeys, s"disagree on $x vs $y: $sameFunction vs $sameKeys")
    }
  }

  test("SPARK-60027: eval casts only a narrower numeric argument to the function's input type") {
    // Reads the value at the declared `BIGINT`, so it fails on an `INT` that is not cast.
    val longBucket = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int =
        Math.floorMod(input.getLong(1), input.getInt(0).toLong).toInt
    }
    Seq(Literal(7), Literal(7L), Literal(7.toShort)).foreach { value =>
      val transform = bucket(longBucket, value)
      assert(transform.evaluableFunction.isDefined, value.dataType)
      assert(transform.eval(InternalRow.empty) == 3, value.dataType)
    }
    // A wider floating-point type too, as a magic `invoke` got it from Java's widening.
    val doubleBucket = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, DoubleType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int =
        Math.floorMod(input.getDouble(1).toLong, input.getInt(0).toLong).toInt
    }
    Seq(Literal(7), Literal(7L), Literal(7.0f)).foreach { value =>
      val transform = bucket(doubleBucket, value)
      assert(transform.evaluableFunction.isDefined, value.dataType)
      assert(transform.eval(InternalRow.empty) == 3, value.dataType)
    }

    // Wider than declared, not numeric, or the wrong number of arguments: refused.
    val intBucket = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int = input.getInt(1)
    }
    Seq(
      bucket(intBucket, Literal(7L)),
      bucket(longBucket, Literal("7")),
      TransformExpression(longBucket, Seq(Literal(7L)), BitSet(0)),
      TransformExpression(longBucket, Seq(Literal(4), Literal(7L), Literal(7L)), BitSet(0, 1, 2))
    ).foreach { transform =>
      assert(transform.evaluableFunction.isEmpty, transform)
      intercept[SparkException](transform.eval(InternalRow.empty))
    }

    // A decimal that a declared decimal of its scale can hold, and a `VARCHAR` against a plain
    // string, go as they are, with the value a function read before this check.
    val decimalBucket = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, DecimalType(38, 2))
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int =
        input.getDecimal(1, 38, 2).toUnscaledLong.toInt
    }
    val decimal = bucket(decimalBucket, Literal(Decimal(BigDecimal("12.34"), 10, 2)))
    assert(!decimal.evaluableFunction.get.exists(_.isInstanceOf[Cast]))
    assert(decimal.eval(InternalRow.empty) == 1234, "the unscaled digits at the declared scale")
    // At another scale its unscaled digits would be another number, so it is refused.
    assert(bucket(decimalBucket, Literal(Decimal(BigDecimal("12.3"), 10, 1)))
      .evaluableFunction.isEmpty)
    val stringBucket = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, StringType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int = input.getUTF8String(1).numChars()
    }
    val varchar = bucket(stringBucket,
      Literal.create(UTF8String.fromString("abc"), VarcharType(10)))
    assert(!varchar.evaluableFunction.get.exists(_.isInstanceOf[Cast]))
    assert(varchar.eval(InternalRow.empty) == 3)

    // The write path coerces the arguments itself, so it keeps the uncast call.
    val stringArgument = bucket(longBucket, Literal("7"))
    assert(stringArgument.resolvedFunction.isDefined)
    assert(!stringArgument.resolvedFunction.get.collectFirst { case c: Cast => c }.isDefined)
  }

  test("SPARK-60027: an argument is taken as it is when it is stored as the declared type is") {
    // A function declaring `declared` reads a value of `argumentType` as it is, field by field and
    // by position, when the two are stored alike, as it did before the input type check, apart
    // from two datetime or interval types, see `TransformExpression.datetimeCastKeepsValue`. The
    // value is read from an unsafe row, as a one-side shuffle reads it, since that is where a
    // nested decimal is stored by its precision.
    class IntUDT extends UserDefinedType[Integer] {
      override def sqlType: DataType = IntegerType
      override def serialize(obj: Integer): Any = obj
      override def deserialize(datum: Any): Integer = datum.asInstanceOf[Integer]
      override def userClass: Class[Integer] = classOf[Integer]
    }
    def function(declared: DataType)(read: InternalRow => Int): ScalarFunction[Int] =
      new ScalarFunction[Int] {
        override def inputTypes(): Array[DataType] = Array(IntegerType, declared)
        override def resultType(): DataType = IntegerType
        override def name(): String = "bucket"
        override def canonicalName(): String = "test.bucket"
        override def produceResult(input: InternalRow): Int =
          Math.floorMod(read(input), input.getInt(0))
      }
    def struct(field: String, dataType: DataType): StructType =
      new StructType().add(field, dataType)
    val structField = (row: InternalRow) => row.getStruct(1, 1).getInt(0)
    val fiveCents = Decimal(BigDecimal("0.05"), 10, 2)
    def unscaled(decimal: InternalRow => Decimal): InternalRow => Int =
      row => decimal(row).toUnscaledLong.toInt
    // (what, the argument's type, the declared type, the value, how the function reads it,
    //  whether it is taken)
    Seq(
      ("a field name in another case", struct("a", IntegerType), struct("A", IntegerType),
        InternalRow(5), structField, true),
      ("a renamed field", struct("x", IntegerType), struct("y", IntegerType), InternalRow(5),
        structField, true),
      ("a DATE field against an INT one", struct("d", DateType), struct("d", IntegerType),
        InternalRow(5), structField, true),
      ("a user-defined type against its sqlType", new IntUDT, IntegerType, 5,
        (row: InternalRow) => row.getInt(1), true),
      // At the top level the function gets the `Decimal` itself, so a key of the declared scale
      // with more precision, e.g. a cogroup's, is taken.
      ("a decimal with more precision at the declared scale",
        DecimalType(12, 2), DecimalType(10, 2), Decimal(BigDecimal("123.45"), 12, 2),
        unscaled(_.getDecimal(1, 10, 2)), true),
      // Nested in an unsafe row, a decimal of up to 18 digits is a `long`, and a wider one bytes,
      // and it is read at the declared precision. So it is taken only with no more precision than
      // declared, and on the same side of 18 digits.
      ("a nested decimal with more precision on the long side",
        struct("d", DecimalType(10, 2)), struct("d", DecimalType(18, 2)), InternalRow(fiveCents),
        unscaled(_.getStruct(1, 1).getDecimal(0, 18, 2)), true),
      ("an array element decimal with more precision on the long side",
        ArrayType(DecimalType(10, 2)), ArrayType(DecimalType(18, 2)),
        new GenericArrayData(Array[Any](fiveCents)),
        unscaled(_.getArray(1).getDecimal(0, 18, 2)), true),
      ("a map value decimal with more precision on the long side",
        MapType(IntegerType, DecimalType(10, 2)), MapType(IntegerType, DecimalType(18, 2)),
        ArrayBasedMapData(Map(1 -> fiveCents)),
        unscaled(_.getMap(1).valueArray().getDecimal(0, 18, 2)), true),
      ("a nested decimal across the long and the bytes storage",
        struct("d", DecimalType(10, 2)), struct("d", DecimalType(38, 2)), InternalRow(fiveCents),
        structField, false),
      ("an array element decimal across the long and the bytes storage",
        ArrayType(DecimalType(10, 2)), ArrayType(DecimalType(38, 2)),
        new GenericArrayData(Array[Any](fiveCents)), structField, false),
      ("a map value decimal across the long and the bytes storage",
        MapType(IntegerType, DecimalType(10, 2)), MapType(IntegerType, DecimalType(38, 2)),
        ArrayBasedMapData(Map(1 -> fiveCents)), structField, false),
      ("a nested decimal with more precision than declared",
        struct("d", DecimalType(12, 2)), struct("d", DecimalType(10, 2)),
        InternalRow(Decimal(BigDecimal("0.05"), 12, 2)), structField, false),
      ("a field of another physical type", struct("d", DateType), struct("d", LongType),
        InternalRow(5), structField, false),
      ("a struct with another number of fields", struct("a", IntegerType),
        struct("a", IntegerType).add("b", IntegerType), InternalRow(5), structField, false),
      // SPARK-60813 and SPARK-61650, see `TransformExpression.datetimeCastKeepsValue`.
      ("a TIME against a TIMESTAMP", TimeType(), TimestampType, 5L, structField, false),
      ("a nested TIME against a nested TIMESTAMP", struct("t", TimeType()),
        struct("t", TimestampType), InternalRow(5L), structField, false),
      ("a TIMESTAMP_NTZ against a TIMESTAMP", TimestampNTZType, TimestampType, 5L, structField,
        false),
      ("a nested TIMESTAMP_NTZ against a nested TIMESTAMP", struct("t", TimestampNTZType),
        struct("t", TimestampType), InternalRow(5L), structField, false),
      ("a TIME of a coarser precision", TimeType(3), TimeType(6), 5000000L,
        (row: InternalRow) => (row.getLong(1) / 1000000L).toInt, true),
      ("a TIME of a finer precision", TimeType(6), TimeType(3), 5000L, structField, false),
      ("a DAY TO SECOND interval against a DAY TO HOUR one", DayTimeIntervalType(),
        DayTimeIntervalType(0, 1), 5L, structField, false)
    ).foreach { case (what, argumentType, declared, value, read, taken) =>
      val argument = BoundReference(0, argumentType, nullable = true)
      val transform = bucket(function(declared)(read), argument)
      assert(transform.evaluableFunction.isDefined == taken, what)
      if (taken) {
        val unsafe = UnsafeProjection.create(Seq(argument)).apply(InternalRow(value))
        assert(transform.eval(unsafe) == 1, what)
      }
    }
  }

  test("SPARK-61650: a datetime or interval value goes as another type only as its cast keeps it") {
    // The write path can cast an argument to the declared type, so a datetime or interval value a
    // function takes as it is has to be the value that cast gives, in a session time zone other
    // than UTC too, or the two place a row in different partitions. A datetime or interval value
    // against the integer it is held as is taken as it is too, though a cast between them would
    // change it, e.g. a `TIMESTAMP` to its seconds: no implicit cast exists between them, in
    // either mode, so the write path passes it as it is as well.
    val zones = Seq("UTC", "America/Los_Angeles", "Asia/Kolkata")
    val types: Seq[DataType] = Seq(DateType, TimestampType, TimestampNTZType, TimeType(6)) ++
      DataTypeTestUtils.timestampNanosTypes ++ DataTypeTestUtils.timeTypes ++
      DataTypeTestUtils.yearMonthIntervalTypes ++ DataTypeTestUtils.dayTimeIntervalTypes
    def value(dataType: DataType): Any = dataType match {
      case DateType => 5
      case TimestampType | TimestampNTZType => 3600123456L
      case t @ (_: TimestampNTZNanosType | _: TimestampLTZNanosType) =>
        DateTimeUtils.truncateTimestampNanosToPrecision(
          TimestampNanosVal.fromParts(3600123456L, 789.toShort),
          TimestampFamily.fractionalPrecision(t).get)
      case TimeType(precision) => DateTimeUtils.truncateTimeToPrecision(3600123456789L, precision)
      case YearMonthIntervalType(_, end) =>
        IntervalUtils.periodToMonths(IntervalUtils.monthsToPeriod(14), end)
      case DayTimeIntervalType(_, end) =>
        IntervalUtils.durationToMicros(IntervalUtils.microsToDuration(90061123456L), end)
    }
    def taken(from: DataType, to: DataType): Boolean = TransformExpression(
      new ScalarFunction[Int] {
        override def inputTypes(): Array[DataType] = Array(to)
        override def resultType(): DataType = IntegerType
        override def name(): String = "years"
        override def canonicalName(): String = "test.years"
        override def produceResult(input: InternalRow): Int = 0
      }, Seq(BoundReference(0, from, nullable = true)), BitSet.empty).evaluableFunction.isDefined
    val takenPairs = for (from <- types; to <- types if from != to && taken(from, to))
      yield (from, to)
    takenPairs.foreach { case (from, to) =>
      val raw = value(from)
      zones.foreach { zone =>
        assert(Cast(Literal(raw, from), to, Some(zone)).eval() == raw, s"$from against $to, $zone")
      }
    }
    assert(takenPairs.contains((TimeType(3), TimeType(6))) &&
      takenPairs.contains((DayTimeIntervalType(0, 1), DayTimeIntervalType(0, 3))) &&
      takenPairs.contains((TimestampNTZNanosType(7), TimestampNTZNanosType(9))) &&
      !takenPairs.contains((TimestampNTZType, TimestampType)), takenPairs)

    Seq[(DataType, DataType)](
      (DateType, IntegerType), (TimestampType, LongType), (TimestampNTZType, LongType),
      (TimeType(), LongType), (YearMonthIntervalType(), IntegerType),
      (DayTimeIntervalType(), LongType), (IntegerType, DateType), (LongType, TimestampType),
      (LongType, TimestampNTZType), (LongType, TimeType()), (IntegerType, YearMonthIntervalType()),
      (LongType, DayTimeIntervalType())
    ).foreach { case (from, to) =>
      assert(taken(from, to), s"$from against $to")
      val argument = BoundReference(0, from, nullable = true)
      assert(TypeCoercion.implicitCast(argument, to).isEmpty, s"$from to $to")
      assert(AnsiTypeCoercion.implicitCast(argument, to).isEmpty, s"$from to $to, ANSI")
    }
  }

  test("SPARK-60027: a user-defined type is refused where a magic invoke cannot take it") {
    // A user-defined type goes as its `sqlType`, and `resolveScalarFunction` finds a magic
    // `invoke` from the declared types. But `Invoke` and `StaticInvoke` look the method up again
    // from the arguments' classes, a user-defined type's being `Object`, so that call cannot be
    // made and is refused, as the argument mismatch it is: logged at info level, not warned about
    // as a call that fails to resolve. A `produceResult` reads the row, so it takes the value.
    class IntUDT extends UserDefinedType[Integer] {
      override def sqlType: DataType = IntegerType
      override def serialize(obj: Integer): Any = obj
      override def deserialize(datum: Any): Integer = datum.asInstanceOf[Integer]
      override def userClass: Class[Integer] = classOf[Integer]
    }
    val withInvoke = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "udt_bucket"
      override def canonicalName(): String = "test.bucket"
      def invoke(numBuckets: Int, value: Int): Int = Math.floorMod(value, numBuckets)
    }
    val withProduceResult = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int =
        Math.floorMod(input.getInt(1), input.getInt(0))
    }
    val argument = BoundReference(0, new IntUDT, nullable = true)
    val appender = new LogAppender("a user-defined type a magic invoke cannot take")
    withLogAppender(appender, loggerNames = transformLogger, level = Some(Level.INFO)) {
      assert(bucket(withInvoke, argument).evaluableFunction.isEmpty, "a magic invoke")
    }
    val logged = appender.loggingEvents
      .filter(_.getMessage.getFormattedMessage.contains("udt_bucket"))
    assert(logged.map(_.getLevel) == Seq(Level.INFO), logged.map(_.getMessage.getFormattedMessage))
    val message = logged.head.getMessage.getFormattedMessage
    // The arguments suit the input types, so the line says the method cannot be reached with
    // them, names the user-defined type by its class, not as the `int` of its `sqlType`, and ends
    // with the lookup's own text, without the condition and SQL state that would read as a Spark
    // bug.
    assert(message.contains("but the method its call resolves to cannot be invoked with " +
      s"arguments of types (int, ${argument.dataType.getClass.getName}(int)), since it or its " +
      "class is not public or it does not take their Java classes"), message)
    assert(message.contains("does not evaluate it: Couldn't find method invoke"), message)
    assert(!message.contains("INTERNAL_ERROR") && !message.contains("SQLSTATE"), message)
    val transform = bucket(withProduceResult, argument)
    assert(transform.evaluableFunction.isDefined, "produceResult")
    assert(transform.eval(InternalRow(5)) == 1)
  }

  test("SPARK-60813: a transform's plan string names its reduction and its key marker when set") {
    // An unset `reducedWith` or `storedKey` stays out of the plan string, so the ordinary form is
    // unchanged, and a set one prints, since it changes how the call resolves or what the
    // transform equals.
    val transform = bucket(new NamedFunction("test.bucket"), a)
    val marked = transform.copy(storedKey = true)
    assert(marked.toString == transform.toString.stripSuffix(")") + ", storedKey)",
      marked.toString)
    assert(!transform.toString.contains("None") && !transform.toString.contains("false"),
      transform.toString)
    // A set `reducedWith` prints the partner's identity, its name and argument shapes.
    val reduced = transform.reducedTogetherWith(bucket(new NamedFunction("other"), a, 2))
    assert(reduced.toString.endsWith(
      ", Some(TransformFunctionId(other,List(Param(2), ColumnRef))))"), reduced.toString)
  }

  test("SPARK-60027: cogroup keys are stored alike when their key rows compare alike") {
    // A cogroup pairs the groups of its two sides by comparing their key rows, so a key shuffled
    // onto a layout has to be stored as the layout's column is: apart from nullability and field
    // names, and, for a decimal of one scale, its precision, while both are stored as a `long` or
    // both as bytes. The answer does not depend on which side is which.
    class IntUDT extends UserDefinedType[Integer] {
      override def sqlType: DataType = IntegerType
      override def serialize(obj: Integer): Any = obj
      override def deserialize(datum: Any): Integer = datum.asInstanceOf[Integer]
      override def userClass: Class[Integer] = classOf[Integer]
    }
    Seq[(DataType, DataType, Boolean)](
      (IntegerType, IntegerType, true),
      (DateType, IntegerType, true),
      (TimestampNTZType, TimestampType, true),
      (ArrayType(TimestampNTZType), ArrayType(TimestampType), true),
      (TimeType(3), TimeType(6), true),
      (StringType, VarcharType(5), true),
      (new IntUDT, IntegerType, true),
      (new StructType().add("x", IntegerType, nullable = false),
        new StructType().add("y", IntegerType, nullable = true), true),
      (ArrayType(IntegerType, containsNull = false), ArrayType(IntegerType), true),
      (DecimalType(10, 2), DecimalType(12, 2), true),
      (DecimalType(20, 2), DecimalType(38, 2), true),
      (ArrayType(DecimalType(10, 2)), ArrayType(DecimalType(18, 2)), true),
      (MapType(IntegerType, DecimalType(10, 2)), MapType(IntegerType, DecimalType(15, 2)), true),
      (new StructType().add("d", DecimalType(10, 2)),
        new StructType().add("d", DecimalType(15, 2)), true),
      (IntegerType, LongType, false),
      (ShortType, IntegerType, false),
      (IntegerType, DoubleType, false),
      (StringType, StringType("UTF8_LCASE"), false),
      (DecimalType(10, 2), DecimalType(20, 2), false),
      (DecimalType(10, 2), DecimalType(10, 3), false),
      // Datetime and interval keys by their storage alone, as the hash shuffle compares them.
      (TimeType(), TimestampType, true),
      (YearMonthIntervalType(), DateType, true),
      (DayTimeIntervalType(), TimestampType, true),
      (new StructType().add("x", IntegerType), new StructType().add("x", LongType), false),
      (ArrayType(IntegerType), ArrayType(LongType), false),
      (new StructType().add("x", IntegerType),
        new StructType().add("x", IntegerType).add("y", IntegerType), false)
    ).foreach { case (one, other, alike) =>
      assert(TransformExpression.keysStoredAlike(one, other) == alike, s"$one and $other")
      assert(TransformExpression.keysStoredAlike(other, one) == alike, s"$other and $one")
    }
  }

  test("SPARK-60027: a transform whose call fails to resolve is not evaluable, and says why") {
    // Connector code can throw while Spark resolves the call. That counts as cannot evaluate, and
    // the answer is kept, so the connector is asked once. `eval` rethrows what it threw.
    var calls = 0
    val failing = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = {
        calls += 1
        throw new IllegalStateException("connector bug")
      }
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    val transform = bucket(failing, Literal(7))
    assert(transform.evaluableFunction.isEmpty)
    assert(transform.evaluableFunction.isEmpty)
    assert(calls == 1, "asked once")
    val e = intercept[IllegalStateException](transform.eval(InternalRow.empty))
    assert(e.getMessage == "connector bug")
  }

  test("SPARK-60027: a function whose call fails to resolve is warned about once") {
    // The planner asks this of layouts it does not pick, on every query, so another transform
    // over the same function class is not warned about again.
    val failing = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = throw new IllegalStateException("connector bug")
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    val appender = new LogAppender("cannot resolve a partition transform call")
    withLogAppender(appender, loggerNames = transformLogger, level = Some(Level.WARN)) {
      Seq(Literal(1), Literal(2), Literal(3)).foreach { value =>
        assert(bucket(failing, value).evaluableFunction.isEmpty)
      }
    }
    val warnings = appender.loggingEvents
      .filter(_.getLevel == Level.WARN)
      .map(_.getMessage.getFormattedMessage)
    assert(warnings.size == 1, warnings)
    assert(warnings.head.contains("connector bug"))
  }

  test("SPARK-60027: a function that cannot be linked is not evaluable, nor fails the logging") {
    // A connector class whose dependency is missing throws a `LinkageError` while Spark looks up
    // its methods, which `Try` would let through, and its `name()` can throw too.
    val unlinked = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = {
        // scalastyle:off throwerror
        throw new NoClassDefFoundError("missing/Dep")
        // scalastyle:on throwerror
      }
      override def resultType(): DataType = IntegerType
      override def name(): String = throw new IllegalStateException("no name")
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    val transform = bucket(unlinked, Literal(7))
    assert(transform.evaluableFunction.isEmpty)
    intercept[NoClassDefFoundError](transform.eval(InternalRow.empty))
  }

  test("SPARK-60027: a function whose name and failure cannot be linked still logs its failure") {
    // `name()` and the failure's message are connector code too, and a missing dependency can make
    // them throw a `LinkageError`. The warning falls back to the class names instead.
    class UnlinkedFailure extends IllegalStateException {
      override def getMessage: String = {
        // scalastyle:off throwerror
        throw new NoClassDefFoundError("missing/Message")
        // scalastyle:on throwerror
      }
    }
    val unlinked = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = throw new UnlinkedFailure
      override def resultType(): DataType = IntegerType
      override def name(): String = {
        // scalastyle:off throwerror
        throw new NoClassDefFoundError("missing/Name")
        // scalastyle:on throwerror
      }
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    val appender = new LogAppender("partition transform call failure with unlinked text")
    withLogAppender(appender, loggerNames = transformLogger, level = Some(Level.WARN)) {
      assert(bucket(unlinked, Literal(7)).evaluableFunction.isEmpty)
    }
    val warnings = appender.loggingEvents
      .filter(_.getLevel == Level.WARN)
      .map(_.getMessage.getFormattedMessage)
    assert(warnings.size == 1, warnings)
    assert(warnings.head.contains(unlinked.getClass.getName), warnings.head)
    assert(warnings.head.contains(classOf[UnlinkedFailure].getName), warnings.head)
  }

  test("SPARK-60027: arguments that do not suit the input types are logged once per types") {
    // A mismatch makes a storage-partitioned join shuffle where it would not otherwise, so it is
    // logged, once per function class and argument types.
    class IntBucket extends ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "int_bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    val appender = new LogAppender("partition transform argument mismatches")
    withLogAppender(appender, loggerNames = transformLogger, level = Some(Level.INFO)) {
      Seq(Literal(7L), Literal(8L), Literal("7")).foreach { value =>
        assert(bucket(new IntBucket, value).evaluableFunction.isEmpty, value.dataType)
      }
      assert(bucket(new IntBucket, Literal(7)).evaluableFunction.isDefined, "matching types")
    }
    val logged = appender.loggingEvents
      .filter(_.getLevel == Level.INFO)
      .map(_.getMessage.getFormattedMessage)
    assert(logged.size == 2, logged)
    assert(logged.exists(m => m.contains("int_bucket") && m.contains("(int, int)") &&
      m.contains("(int, bigint)")), logged)
    assert(logged.exists(_.contains("(int, string)")), logged)
  }

  test("SPARK-62319: isEvaluableQuietly tells whether a transform is evaluable without logging") {
    // Classes of their own, since what was logged is shared by the JVM.
    class QuietUDT extends UserDefinedType[Integer] {
      override def sqlType: DataType = IntegerType
      override def serialize(obj: Integer): Any = obj
      override def deserialize(datum: Any): Integer = datum.asInstanceOf[Integer]
      override def userClass: Class[Integer] = classOf[Integer]
    }
    class QuietBucket extends IntBucketFunction {
      override def produceResult(input: InternalRow): Int = 0
    }
    class QuietInvokeBucket extends IntBucketFunction {
      def invoke(numBuckets: Int, value: Int): Int = 0
    }
    class QuietNotScalar extends BoundFunction {
      override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "quiet_bucket"
    }
    class QuietFailing extends QuietBucket {
      override def inputTypes(): Array[DataType] = throw new IllegalStateException("connector bug")
    }
    val appender = new LogAppender("transforms asked quietly")
    withLogAppender(appender, loggerNames = transformLogger, level = Some(Level.DEBUG)) {
      assert(bucket(ProduceResultBucketFunction, Literal(7)).isEvaluableQuietly.get)
      assert(!bucket(new QuietBucket, Literal(7L)).isEvaluableQuietly.get)
      val udt = BoundReference(0, new QuietUDT, nullable = true)
      assert(!bucket(new QuietInvokeBucket, udt).isEvaluableQuietly.get)
      assert(!bucket(new QuietNotScalar, Literal(7)).isEvaluableQuietly.get)
      assert(bucket(new QuietFailing, Literal(7)).isEvaluableQuietly.isFailure)
    }
    assert(appender.loggingEvents.isEmpty,
      appender.loggingEvents.map(_.getMessage.getFormattedMessage))
  }

  test("SPARK-60027: a function that is not a ScalarFunction is logged once per class") {
    // A class of its own, since the set of classes logged for is shared by the JVM.
    class NotScalar extends BoundFunction {
      override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
    }
    val appender = new LogAppender("partition transform that is not a ScalarFunction")
    withLogAppender(appender, loggerNames = transformLogger, level = Some(Level.INFO)) {
      Seq(Literal(1L), Literal(2L)).foreach { value =>
        assert(bucket(new NotScalar, value).evaluableFunction.isEmpty)
      }
    }
    val logged = appender.loggingEvents
      .filter(_.getLevel == Level.INFO)
      .map(_.getMessage.getFormattedMessage)
      .filter(_.contains("is not a ScalarFunction"))
    assert(logged.size == 1, logged)
    // Any evaluation asks for the call, e.g. the V2 write path's, not only a storage-partitioned
    // join's.
    assert(logged.head.endsWith("is not a ScalarFunction, so Spark does not evaluate it"),
      logged.head)
  }

  test("SPARK-60027: a mismatch is logged once per argument and declared types") {
    // One class can declare other input types per instance, e.g. one per column type, so each
    // declared signature a mismatch is logged for gets its own line.
    class TypedBucket(valueType: DataType) extends ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, valueType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "typed_bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    val appender = new LogAppender("partition transform mismatches per declared types")
    withLogAppender(appender, loggerNames = transformLogger, level = Some(Level.INFO)) {
      Seq(StringType, BinaryType, StringType).foreach { declared =>
        assert(bucket(new TypedBucket(declared), Literal(7L)).evaluableFunction.isEmpty)
      }
    }
    val logged = appender.loggingEvents
      .filter(_.getLevel == Level.INFO)
      .map(_.getMessage.getFormattedMessage)
      .filter(_.contains("typed_bucket"))
    assert(logged.size == 2, logged)
    assert(logged.exists(_.contains("(int, string)")) && logged.exists(_.contains("(int, binary)")))
  }

  test("SPARK-60027: an argument mismatch line carries an error only for a lookup failure") {
    // What a structured log gets: the `error` field holds what the lookup says, alone, and a
    // mismatch the declared types explain has no `error` field at all. The line's context is
    // filled only with structured logging on.
    val structured = Logging.isStructuredLoggingEnabled
    Logging.enableStructuredLogging()
    try {
      val function = new ScalarFunction[Int] {
        override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
        override def resultType(): DataType = IntegerType
        override def name(): String = "line_bucket"
        override def canonicalName(): String = "test.bucket"
        override def produceResult(input: InternalRow): Int = 0
      }
      val mismatch = TransformExpression.argumentsMismatchMessage(function, "(int, bigint)",
        "(int, int)", None)
      assert(mismatch.message.endsWith("which do not take arguments of types (int, bigint), so a " +
        "storage-partitioned join does not evaluate it"), mismatch.message)
      assert(!mismatch.context.containsKey("error"), mismatch.context)
      assert(mismatch.context.get("args") == "(int, bigint)", mismatch.context)

      val lookup = QueryExecutionErrors.methodNotFoundError(
        classOf[String], "invoke", Seq(classOf[Int], classOf[Object]))
      val unreachable = TransformExpression.argumentsMismatchMessage(function, "(int, int)",
        "(int, int)", Some(lookup))
      val text = "Couldn't find method invoke with arguments (int, class java.lang.Object) on " +
        "class java.lang.String."
      assert(unreachable.context.get("error") == text, unreachable.context)
      // It names both reasons the lookup fails for, not only the argument types.
      assert(unreachable.message.endsWith("but the method its call resolves to cannot be invoked " +
        "with arguments of types (int, int), since it or its class is not public or it does not " +
        s"take their Java classes, so a storage-partitioned join does not evaluate it: $text"),
        unreachable.message)
    } finally {
      if (!structured) Logging.disableStructuredLogging()
    }
  }

  test("SPARK-60027: a failure is logged by its own text") {
    // A `SparkThrowable` by its filled-in template, without the condition and SQL state that its
    // message carries, whichever parameters it has; anything else by `toString`. Its class alone
    // when that text throws, is null or is empty.
    val lookup = QueryExecutionErrors.methodNotFoundError(
      classOf[String], "invoke", Seq(classOf[Int], classOf[Object]))
    assert(TransformExpression.failureText(lookup) == "Couldn't find method invoke with " +
      "arguments (int, class java.lang.Object) on class java.lang.String.")
    val outOfRange = new SparkArithmeticException(
      errorClass = "NUMERIC_VALUE_OUT_OF_RANGE.WITH_ROUND_ATTEMPT",
      messageParameters = Map("roundedValue" -> "1.5", "originalValue" -> "1.45",
        "precision" -> "1", "scale" -> "0"),
      context = Array.empty, summary = "")
    val outOfRangeText = TransformExpression.failureText(outOfRange)
    assert(outOfRangeText.startsWith("The 1.5 rounded half up from 1.45 cannot be represented"),
      outOfRangeText)
    assert(!outOfRangeText.contains("NUMERIC_VALUE_OUT_OF_RANGE") &&
      !outOfRangeText.contains("SQLSTATE"), outOfRangeText)
    assert(TransformExpression.failureText(new NoSuchMethodException("m")) ==
      "java.lang.NoSuchMethodException: m")
    val unreadable = new IllegalStateException() {
      override def toString: String = throw new IllegalArgumentException("unreadable")
    }
    assert(TransformExpression.failureText(unreadable) == unreadable.getClass.getName)
    val noText = new RuntimeException() with SparkThrowable {
      override def getCondition: String = null
      override def toString: String = null
    }
    assert(TransformExpression.failureText(noText) == noText.getClass.getName)
    val emptyTemplate = new SparkException(errorClass = "INTERNAL_ERROR",
      messageParameters = Map("message" -> " "), cause = null)
    assert(TransformExpression.failureText(emptyTemplate) == classOf[SparkException].getName)
  }

  test("SPARK-60027: a method that cannot be invoked is logged for the types it was looked up") {
    // The call is resolved over the arguments cast to the declared types, so the line names those
    // types, e.g. a `SMALLINT` cast to `INT`, which the lookup failure's classes match. The whole
    // failure is logged at debug level.
    class IntUDT extends UserDefinedType[Integer] {
      override def sqlType: DataType = IntegerType
      override def serialize(obj: Integer): Any = obj
      override def deserialize(datum: Any): Integer = datum.asInstanceOf[Integer]
      override def userClass: Class[Integer] = classOf[Integer]
    }
    val withInvoke = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType, IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "cast_bucket"
      override def canonicalName(): String = "test.bucket"
      def invoke(numBuckets: Int, a: Int, b: Int): Int = Math.floorMod(a + b, numBuckets)
    }
    val udt = new IntUDT
    val appender = new LogAppender("a method that cannot be invoked over cast arguments")
    appender.setThreshold(Level.DEBUG)
    withLogAppender(appender, loggerNames = transformLogger, level = Some(Level.DEBUG)) {
      assert(TransformExpression(withInvoke, Seq(Literal(4),
        BoundReference(0, ShortType, nullable = true),
        BoundReference(1, udt, nullable = true)), BitSet(0)).evaluableFunction.isEmpty)
    }
    val info = appender.loggingEvents.filter(_.getLevel == Level.INFO)
      .map(_.getMessage.getFormattedMessage)
    assert(info.size == 1, info)
    assert(info.head.contains(s"arguments of types (int, int, ${udt.getClass.getName}(int))"),
      info.head)
    assert(!info.head.contains("smallint"), info.head)
    val debug = appender.loggingEvents.filter(_.getLevel == Level.DEBUG)
    assert(debug.exists(e => e.getThrown != null &&
      e.getThrown.getMessage.contains("Couldn't find method invoke")), debug)
  }

  test("SPARK-60027: a line its level drops is logged once the level is on") {
    // The once-only key is taken only while the line's level is on, so a refusal first seen with
    // INFO off is still logged once INFO is turned on.
    val function = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "level_bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    def refusals(level: Level): Seq[String] = {
      val appender = new LogAppender(s"a mismatch at $level")
      withLogAppender(appender, loggerNames = transformLogger, level = Some(level)) {
        assert(bucket(function, Literal(7L)).evaluableFunction.isEmpty)
      }
      appender.loggingEvents.map(_.getMessage.getFormattedMessage)
        .filter(_.contains("level_bucket")).toSeq
    }
    assert(refusals(Level.WARN).isEmpty)
    assert(refusals(Level.INFO).size == 1)
    assert(refusals(Level.INFO).isEmpty, "logged once")
  }

  test("SPARK-60027: a function class that fails in another way is warned about again") {
    class Failing(failure: () => Throwable) extends ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = throw failure()
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "test.bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    val appender = new LogAppender("partition transform call failures by kind")
    withLogAppender(appender, loggerNames = transformLogger, level = Some(Level.WARN)) {
      Seq[() => Throwable](
        () => new IllegalStateException("first"),
        () => new IllegalArgumentException("second"),
        () => new IllegalStateException("first again")
      ).foreach { failure =>
        assert(bucket(new Failing(failure), Literal(7)).evaluableFunction.isEmpty)
      }
    }
    val warnings = appender.loggingEvents
      .filter(_.getLevel == Level.WARN)
      .map(_.getMessage.getFormattedMessage)
    assert(warnings.size == 2, warnings)
    assert(warnings.exists(_.contains("first")) && warnings.exists(_.contains("second")))
  }

  test("SPARK-60541: the generated code computes what eval does") {
    // `checkEvaluation` runs both the interpreted and the generated path. Each function resolves to
    // one of the calls `V2ExpressionUtils.resolveScalarFunction` builds.
    val input = BoundReference(0, IntegerType, nullable = true)
    Seq(
      InvokeBucketFunction -> classOf[Invoke],
      new StaticInvokeBucketFunction -> classOf[StaticInvoke],
      ProduceResultBucketFunction -> classOf[ApplyFunctionExpression]
    ).foreach { case (fn, call) =>
      val transform = bucket(fn, input)
      assert(call.isInstance(transform.evaluableFunction.get), transform.evaluableFunction)
      checkEvaluation(transform, 3, create_row(7))
      checkEvaluation(transform, 2, create_row(6))
    }
  }

  test("SPARK-60541: a transform whose call falls back leaves its arguments to `eval`") {
    // Subexpression elimination and `With` treat it as they treat a `CodegenFallback`.
    val sum = Add(BoundReference(0, IntegerType, nullable = true),
      BoundReference(1, IntegerType, nullable = true))
    def commonSubexpressions(fn: BoundFunction): Seq[Expression] = {
      val equivalence = new EquivalentExpressions
      equivalence.addExprTree(bucket(fn, sum))
      equivalence.addExprTree(sum)
      equivalence.getCommonSubexpressions
    }
    assert(commonSubexpressions(InvokeBucketFunction) == Seq(sum),
      "the generated call shares the sum")
    assert(commonSubexpressions(ProduceResultBucketFunction).isEmpty,
      "the call that falls back computes the sum itself")

    def refUnderCodegenFallback(fn: BoundFunction): Boolean =
      With(sum) { refs => bucket(fn, refs.head) }.refUnderCodegenFallback
    assert(!refUnderCodegenFallback(InvokeBucketFunction))
    assert(refUnderCodegenFallback(ProduceResultBucketFunction))
  }

  test("SPARK-60541: a transform whose keys a join reduced generates no code") {
    // The call no longer computes such keys, so it must not run in the generated path either.
    // `reducedTogetherWith` records a partner only for a transform of a column, which a bound
    // input is not, so the partner is set directly.
    val input = BoundReference(0, IntegerType, nullable = true)
    val reduced = bucket(InvokeBucketFunction, input, 12)
      .copy(reducedWith = bucket(InvokeBucketFunction, a, 8).functionId)
    checkError(
      exception = intercept[SparkException](reduced.genCode(new CodegenContext)),
      condition = "INTERNAL_ERROR",
      parameters = Map("message" -> s"Cannot generate code for expression: $reduced"))
  }
}

/** `bucket` over integers. The functions below differ only in how Spark calls them. */
private trait IntBucketFunction extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "bucket"
}

/** Called through the magic `invoke` method, whose call generates code. */
private object InvokeBucketFunction extends IntBucketFunction {
  def invoke(numBuckets: Int, value: Int): Int = Math.floorMod(value, numBuckets)
}

/** Called through a static `invoke` method, as a Java function would be. */
private class StaticInvokeBucketFunction extends IntBucketFunction

private object StaticInvokeBucketFunction {
  def invoke(numBuckets: Int, value: Int): Int = Math.floorMod(value, numBuckets)
}

/** Called through `produceResult`, whose call falls back to `eval`. */
private object ProduceResultBucketFunction extends IntBucketFunction {
  override def produceResult(input: InternalRow): Int =
    Math.floorMod(input.getInt(1), input.getInt(0))
}
