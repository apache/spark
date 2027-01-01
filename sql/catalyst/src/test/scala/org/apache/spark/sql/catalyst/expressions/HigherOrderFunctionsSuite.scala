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

import org.apache.spark.{SparkException, SparkFunSuite, SparkRuntimeException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodegenFallback}
import org.apache.spark.sql.catalyst.util.{GenericArrayData, MapData}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class HigherOrderFunctionsSuite extends SparkFunSuite with ExpressionEvalHelper {
  import org.apache.spark.sql.catalyst.dsl.expressions._

  private def createLambda(
      dt: DataType,
      nullable: Boolean,
      f: Expression => Expression): Expression = {
    val lv = NamedLambdaVariable("arg", dt, nullable)
    val function = f(lv)
    LambdaFunction(function, Seq(lv))
  }

  private def createLambda(
      dt1: DataType,
      nullable1: Boolean,
      dt2: DataType,
      nullable2: Boolean,
      f: (Expression, Expression) => Expression): Expression = {
    val lv1 = NamedLambdaVariable("arg1", dt1, nullable1)
    val lv2 = NamedLambdaVariable("arg2", dt2, nullable2)
    val function = f(lv1, lv2)
    LambdaFunction(function, Seq(lv1, lv2))
  }

  private def createLambda(
      dt1: DataType,
      nullable1: Boolean,
      dt2: DataType,
      nullable2: Boolean,
      dt3: DataType,
      nullable3: Boolean,
      f: (Expression, Expression, Expression) => Expression): Expression = {
    val lv1 = NamedLambdaVariable("arg1", dt1, nullable1)
    val lv2 = NamedLambdaVariable("arg2", dt2, nullable2)
    val lv3 = NamedLambdaVariable("arg3", dt3, nullable3)
    val function = f(lv1, lv2, lv3)
    LambdaFunction(function, Seq(lv1, lv2, lv3))
  }

  private def validateBinding(
      e: Expression,
      argInfo: Seq[(DataType, Boolean)]): LambdaFunction = e match {
    case f: LambdaFunction =>
      assert(f.arguments.size === argInfo.size)
      f.arguments.zip(argInfo).foreach {
        case (arg, (dataType, nullable)) =>
          assert(arg.dataType === dataType)
          assert(arg.nullable === nullable)
      }
      f
  }

  def transform(expr: Expression, f: Expression => Expression): Expression = {
    val ArrayType(et, cn) = expr.dataType
    ArrayTransform(expr, createLambda(et, cn, f)).bind(validateBinding)
  }

  def transform(expr: Expression, f: (Expression, Expression) => Expression): Expression = {
    val ArrayType(et, cn) = expr.dataType
    ArrayTransform(expr, createLambda(et, cn, IntegerType, false, f)).bind(validateBinding)
  }

  def arraySort(expr: Expression): Expression = {
    arraySort(expr, ArraySort.comparator)
  }

  def arraySort(expr: Expression, f: (Expression, Expression) => Expression): Expression = {
    val ArrayType(et, cn) = expr.dataType
    ArraySort(expr, createLambda(et, cn, et, cn, f)).bind(validateBinding)
  }

  def filter(expr: Expression, f: Expression => Expression): Expression = {
    val ArrayType(et, cn) = expr.dataType
    ArrayFilter(expr, createLambda(et, cn, f)).bind(validateBinding)
  }

  def filter(expr: Expression, f: (Expression, Expression) => Expression): Expression = {
    val ArrayType(et, cn) = expr.dataType
    ArrayFilter(expr, createLambda(et, cn, IntegerType, false, f)).bind(validateBinding)
  }

  def transformKeys(expr: Expression, f: (Expression, Expression) => Expression): Expression = {
    val MapType(kt, vt, vcn) = expr.dataType
    TransformKeys(expr, createLambda(kt, false, vt, vcn, f)).bind(validateBinding)
  }

  def aggregate(
      expr: Expression,
      zero: Expression,
      merge: (Expression, Expression) => Expression,
      finish: Expression => Expression): Expression = {
    val ArrayType(et, cn) = expr.dataType
    val zeroType = zero.dataType
    ArrayAggregate(
      expr,
      zero,
      createLambda(zeroType, true, et, cn, merge),
      createLambda(zeroType, true, finish))
      .bind(validateBinding)
  }

  def aggregate(
      expr: Expression,
      zero: Expression,
      merge: (Expression, Expression) => Expression): Expression = {
    aggregate(expr, zero, merge, identity)
  }

  def transformValues(expr: Expression, f: (Expression, Expression) => Expression): Expression = {
    val MapType(kt, vt, vcn) = expr.dataType
    TransformValues(expr, createLambda(kt, false, vt, vcn, f)).bind(validateBinding)
  }

  def mapFilter(expr: Expression, f: (Expression, Expression) => Expression): Expression = {
    val MapType(kt, vt, vcn) = expr.dataType
    MapFilter(expr, createLambda(kt, false, vt, vcn, f)).bind(validateBinding)
  }

  def zipWith(
      left: Expression,
      right: Expression,
      f: (Expression, Expression) => Expression): Expression = {
    val ArrayType(leftT, _) = left.dataType
    val ArrayType(rightT, _) = right.dataType
    ZipWith(left, right, createLambda(leftT, true, rightT, true, f)).bind(validateBinding)
  }

  test("ArrayTransform") {
    val ai0 = Literal.create(Seq(1, 2, 3), ArrayType(IntegerType, containsNull = false))
    val ai1 = Literal.create(Seq[Integer](1, null, 3), ArrayType(IntegerType, containsNull = true))
    val ain = Literal.create(null, ArrayType(IntegerType, containsNull = false))

    val plusOne: Expression => Expression = x => x + 1
    val plusIndex: (Expression, Expression) => Expression = (x, i) => x + i
    val plusOneFallback: Expression => Expression = x => CodegenFallbackExpr(x + 1)

    checkEvaluation(transform(ai0, plusOne), Seq(2, 3, 4))
    checkEvaluation(transform(ai0, plusIndex), Seq(1, 3, 5))
    checkEvaluation(transform(transform(ai0, plusIndex), plusOne), Seq(2, 4, 6))
    checkEvaluation(transform(ai1, plusOne), Seq(2, null, 4))
    checkEvaluation(transform(ai1, plusIndex), Seq(1, null, 5))
    checkEvaluation(transform(transform(ai1, plusIndex), plusOne), Seq(2, null, 6))
    checkEvaluation(transform(ain, plusOne), null)

    checkEvaluation(transform(ai0, plusOneFallback), Seq(2, 3, 4))

    val as0 = Literal.create(Seq("a", "b", "c"), ArrayType(StringType, containsNull = false))
    val as1 = Literal.create(Seq("a", null, "c"), ArrayType(StringType, containsNull = true))
    val asn = Literal.create(null, ArrayType(StringType, containsNull = false))

    val repeatTwice: Expression => Expression = x => Concat(Seq(x, x))
    val repeatIndexTimes: (Expression, Expression) => Expression = (x, i) => StringRepeat(x, i)

    checkEvaluation(transform(as0, repeatTwice), Seq("aa", "bb", "cc"))
    checkEvaluation(transform(as0, repeatIndexTimes), Seq("", "b", "cc"))
    checkEvaluation(transform(transform(as0, repeatIndexTimes), repeatTwice),
      Seq("", "bb", "cccc"))
    checkEvaluation(transform(as1, repeatTwice), Seq("aa", null, "cc"))
    checkEvaluation(transform(as1, repeatIndexTimes), Seq("", null, "cc"))
    checkEvaluation(transform(transform(as1, repeatIndexTimes), repeatTwice),
      Seq("", null, "cccc"))
    checkEvaluation(transform(asn, repeatTwice), null)

    val aai = Literal.create(Seq(Seq(1, 2, 3), null, Seq(4, 5)),
      ArrayType(ArrayType(IntegerType, containsNull = false), containsNull = true))
    checkEvaluation(transform(aai, array => Cast(transform(array, plusOne), StringType)),
      Seq("[2, 3, 4]", null, "[5, 6]"))
    checkEvaluation(transform(aai, array => Cast(transform(array, plusIndex), StringType)),
      Seq("[1, 3, 5]", null, "[4, 6]"))
  }

  test("ArrayTransform codegen rebinds fallback lambda variables by expression ID") {
    val input = Literal.create(Seq(1, 2, 3), ArrayType(IntegerType, containsNull = false))
    val arg = NamedLambdaVariable("arg", IntegerType, nullable = false)
    val detachedArg = arg.copy(value = new java.util.concurrent.atomic.AtomicReference[Any]())
    val function = LambdaFunction(CodegenFallbackExpr(detachedArg + 1), Seq(arg))
    val expr = ArrayTransform(input, function).bind(validateBinding)

    checkEvaluation(expr, Seq(2, 3, 4))
  }

  test("SPARK-62959: MapFilter codegen rebinds fallback lambda variables by expression ID") {
    val input = Literal.create(
      create_map(1 -> 2, 3 -> 4), MapType(IntegerType, IntegerType, valueContainsNull = false))
    val keyArg = NamedLambdaVariable("k", IntegerType, nullable = false)
    val valueArg = NamedLambdaVariable("v", IntegerType, nullable = false)
    val detachedKey = keyArg.copy(value = new java.util.concurrent.atomic.AtomicReference[Any]())
    val detachedValue =
      valueArg.copy(value = new java.util.concurrent.atomic.AtomicReference[Any]())
    val function = LambdaFunction(
      CodegenFallbackExpr(detachedKey < detachedValue), Seq(keyArg, valueArg))
    val expr = MapFilter(input, function).bind(validateBinding)

    checkEvaluation(expr, create_map(1 -> 2, 3 -> 4))
  }

  test("ArraySort") {
    val a0 = Literal.create(Seq(2, 1, 3), ArrayType(IntegerType))
    val a1 = Literal.create(Seq[Integer](), ArrayType(IntegerType))
    val a2 = Literal.create(Seq("b", "a"), ArrayType(StringType))
    val a3 = Literal.create(Seq("b", null, "a"), ArrayType(StringType))
    val d1 = new Decimal().set(10)
    val d2 = new Decimal().set(100)
    val a4 = Literal.create(Seq(d2, d1), ArrayType(DecimalType(10, 0)))
    val a5 = Literal.create(Seq(null, null), ArrayType(NullType))

    val typeAS = ArrayType(StructType(StructField("a", IntegerType) :: Nil))
    val arrayStruct = Literal.create(Seq(create_row(2), create_row(1)), typeAS)

    val typeAA = ArrayType(ArrayType(IntegerType))
    val aa1 = Array[java.lang.Integer](1, 2)
    val aa2 = Array[java.lang.Integer](3, null, 4)
    val arrayArray = Literal.create(Seq(aa2, aa1), typeAA)

    val typeAAS = ArrayType(ArrayType(StructType(StructField("a", IntegerType) :: Nil)))
    val aas1 = Array(create_row(1))
    val aas2 = Array(create_row(2))
    val arrayArrayStruct = Literal.create(Seq(aas2, aas1), typeAAS)

    checkEvaluation(arraySort(a0), Seq(1, 2, 3))
    checkEvaluation(arraySort(a1), Seq[Integer]())
    checkEvaluation(arraySort(a2), Seq("a", "b"))
    checkEvaluation(arraySort(a3), Seq("a", "b", null))
    checkEvaluation(arraySort(a4), Seq(d1, d2))
    checkEvaluation(arraySort(a5), Seq(null, null))
    checkEvaluation(arraySort(arrayStruct), Seq(create_row(1), create_row(2)))
    checkEvaluation(arraySort(arrayArray), Seq(aa1, aa2))
    checkEvaluation(arraySort(arrayArrayStruct), Seq(aas1, aas2))

    checkEvaluation(arraySort(a0, (left, right) => UnaryMinus(ArraySort.comparator(left, right))),
      Seq(3, 2, 1))
    checkEvaluation(arraySort(a3, (left, right) => UnaryMinus(ArraySort.comparator(left, right))),
      Seq(null, "b", "a"))
    checkEvaluation(arraySort(a4, (left, right) => UnaryMinus(ArraySort.comparator(left, right))),
      Seq(d2, d1))
  }

  test("MapFilter") {
    val mii0 = Literal.create(Map(1 -> 0, 2 -> 10, 3 -> -1),
      MapType(IntegerType, IntegerType, valueContainsNull = false))
    val mii1 = Literal.create(Map(1 -> null, 2 -> 10, 3 -> null),
      MapType(IntegerType, IntegerType, valueContainsNull = true))
    val miin = Literal.create(null, MapType(IntegerType, IntegerType, valueContainsNull = false))

    val kGreaterThanV: (Expression, Expression) => Expression = (k, v) => k > v

    checkEvaluation(mapFilter(mii0, kGreaterThanV), Map(1 -> 0, 3 -> -1))
    checkEvaluation(mapFilter(mii1, kGreaterThanV), Map())
    checkEvaluation(mapFilter(miin, kGreaterThanV), null)

    val valueIsNull: (Expression, Expression) => Expression = (_, v) => v.isNull

    checkEvaluation(mapFilter(mii0, valueIsNull), Map())
    checkEvaluation(mapFilter(mii1, valueIsNull), Map(1 -> null, 3 -> null))
    checkEvaluation(mapFilter(miin, valueIsNull), null)

    val msi0 = Literal.create(Map("abcdf" -> 5, "abc" -> 10, "" -> 0),
      MapType(StringType, IntegerType, valueContainsNull = false))
    val msi1 = Literal.create(Map("abcdf" -> 5, "abc" -> 10, "" -> null),
      MapType(StringType, IntegerType, valueContainsNull = true))
    val msin = Literal.create(null, MapType(StringType, IntegerType, valueContainsNull = false))

    val isLengthOfKey: (Expression, Expression) => Expression = (k, v) => Length(k) === v

    checkEvaluation(mapFilter(msi0, isLengthOfKey), Map("abcdf" -> 5, "" -> 0))
    checkEvaluation(mapFilter(msi1, isLengthOfKey), Map("abcdf" -> 5))
    checkEvaluation(mapFilter(msin, isLengthOfKey), null)

    val mia0 = Literal.create(Map(1 -> Seq(0, 1, 2), 2 -> Seq(10), -3 -> Seq(-1, 0, -2, 3)),
      MapType(IntegerType, ArrayType(IntegerType), valueContainsNull = false))
    val mia1 = Literal.create(Map(1 -> Seq(0, 1, 2), 2 -> null, -3 -> Seq(-1, 0, -2, 3)),
      MapType(IntegerType, ArrayType(IntegerType), valueContainsNull = true))
    val mian = Literal.create(
      null, MapType(IntegerType, ArrayType(IntegerType), valueContainsNull = false))

    val customFunc: (Expression, Expression) => Expression = (k, v) => Size(v) + k > 3

    checkEvaluation(mapFilter(mia0, customFunc), Map(1 -> Seq(0, 1, 2)))
    checkEvaluation(mapFilter(mia1, customFunc), Map(1 -> Seq(0, 1, 2)))
    checkEvaluation(mapFilter(mian, customFunc), null)
  }

  test("SPARK-62959: MapFilter codegen") {
    val isTrue: (Expression, Expression) => Expression = (_, _) => Literal.TrueLiteral

    // NULL map returns NULL; an empty map returns an empty (non-NULL) map.
    val nullMap = Literal.create(null, MapType(IntegerType, IntegerType, valueContainsNull = false))
    val emptyMap = Literal.create(
      create_map(), MapType(IntegerType, IntegerType, valueContainsNull = false))
    checkEvaluation(mapFilter(nullMap, isTrue), null)
    checkEvaluation(mapFilter(emptyMap, isTrue), Map.empty[Int, Int])

    // A NULL predicate result drops the entry.
    val intMap = Literal.create(
      create_map(1 -> 10, 2 -> 20, 3 -> 30),
      MapType(IntegerType, IntegerType, valueContainsNull = false))
    checkEvaluation(
      mapFilter(intMap, (k, _) => If(k === 2, Literal(null, BooleanType), Literal.TrueLiteral)),
      Map(1 -> 10, 3 -> 30))

    // NULL values are passed to the lambda and kept or dropped by its result.
    val nullableBoolMap = Literal.create(
      create_map(Seq(1, 2, 3, 4), Seq(null, true, false, null)),
      MapType(IntegerType, BooleanType, valueContainsNull = true))
    checkEvaluation(mapFilter(nullableBoolMap, (_, v) => v), Map(2 -> true))

    val nullableValueMap = Literal.create(
      create_map(1 -> null, 2 -> 10, 3 -> null),
      MapType(IntegerType, IntegerType, valueContainsNull = true))
    checkEvaluation(mapFilter(nullableValueMap, (_, v) => v.isNull),
      create_map(1 -> null, 3 -> null))

    // Complex values and keys.
    val structType = StructType(Seq(
      StructField("id", IntegerType),
      StructField("name", StringType)))
    val structMap = Literal.create(
      create_map(Seq(1, 2), Seq(create_row(10, "a"), null)),
      MapType(IntegerType, structType, valueContainsNull = true))
    checkEvaluation(
      mapFilter(structMap, isTrue),
      create_map(Seq(1, 2), Seq(create_row(10, "a"), null)))
    checkEvaluation(
      mapFilter(structMap, (_, v) => v.isNull),
      create_map(Seq(2), Seq(null)))

    val mapValueMap = Literal.create(
      create_map(Seq(1, 2), Seq(create_map("x" -> 1), create_map("y" -> 2))),
      MapType(
        IntegerType,
        MapType(StringType, IntegerType, valueContainsNull = false),
        valueContainsNull = false))
    checkEvaluation(mapFilter(mapValueMap, (k, _) => k === 2),
      create_map(Seq(2), Seq(create_map("y" -> 2))))

    val keyStructType = StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", IntegerType)))
    val structKeyMap = Literal.create(
      create_map(Seq(create_row(1, 2), create_row(3, 4)), Seq(10, 20)),
      MapType(keyStructType, IntegerType, valueContainsNull = false))
    checkEvaluation(mapFilter(structKeyMap, (_, v) => v === 20),
      create_map(Seq(create_row(3, 4)), Seq(20)))

    // UTF-8 keys, including an empty key.
    // scalastyle:off nonascii
    val stringMap = Literal.create(
      create_map(
        Seq("中文", "🙂", "", "abc"),
        Seq(1, 2, 3, 4)),
      MapType(StringType, IntegerType, valueContainsNull = false))
    checkEvaluation(mapFilter(stringMap, (_, v) => v =!= Literal(2)),
      create_map(Seq("中文", "", "abc"), Seq(1, 3, 4)))
    // scalastyle:on nonascii

    // Floating-point keys are copied as-is: -0.0 and NaN keep their bits and are not normalized.
    def doubleKeyBits(map: MapData): Seq[Long] = {
      val keys = map.keyArray()
      (0 until keys.numElements()).map(i => java.lang.Double.doubleToRawLongBits(keys.getDouble(i)))
    }
    def floatKeyBits(map: MapData): Seq[Int] = {
      val keys = map.keyArray()
      (0 until keys.numElements()).map(i => java.lang.Float.floatToRawIntBits(keys.getFloat(i)))
    }

    val doubleKeyMap = Literal.create(
      create_map(Seq(0.0, -0.0, Double.NaN, 1.0), Seq(1, 2, 3, 4)),
      MapType(DoubleType, IntegerType, valueContainsNull = false))
    def doubleExpr: Expression = mapFilter(doubleKeyMap, (_, v) => v =!= Literal(4))
    checkEvaluation(doubleExpr, create_map(Seq(0.0, -0.0, Double.NaN), Seq(1, 2, 3)))
    val expectedDoubleBits = Seq(0.0, -0.0, Double.NaN)
      .map(d => java.lang.Double.doubleToRawLongBits(d))
    Seq(
      evaluateWithoutCodegen(doubleExpr, EmptyRow),
      evaluateWithUnsafeProjection(doubleExpr, EmptyRow).get(0, doubleKeyMap.dataType)
    ).foreach { result =>
      assert(doubleKeyBits(result.asInstanceOf[MapData]) === expectedDoubleBits)
    }

    val floatKeyMap = Literal.create(
      create_map(Seq(0.0f, -0.0f, Float.NaN, 1.0f), Seq(1, 2, 3, 4)),
      MapType(FloatType, IntegerType, valueContainsNull = false))
    def floatExpr: Expression = mapFilter(floatKeyMap, (_, v) => v =!= Literal(4))
    checkEvaluation(floatExpr, create_map(Seq(0.0f, -0.0f, Float.NaN), Seq(1, 2, 3)))
    val expectedFloatBits = Seq(0.0f, -0.0f, Float.NaN)
      .map(f => java.lang.Float.floatToRawIntBits(f))
    Seq(
      evaluateWithoutCodegen(floatExpr, EmptyRow),
      evaluateWithUnsafeProjection(floatExpr, EmptyRow).get(0, floatKeyMap.dataType)
    ).foreach { result =>
      assert(floatKeyBits(result.asInstanceOf[MapData]) === expectedFloatBits)
    }

    // Duplicate keys are preserved: no deduplication is applied.
    val duplicateKeyMap = Literal.create(
      create_map(Seq(1, 1, 2), Seq(10, 20, 30)),
      MapType(IntegerType, IntegerType, valueContainsNull = false))
    checkEvaluation(mapFilter(duplicateKeyMap, isTrue),
      create_map(Seq(1, 1, 2), Seq(10, 20, 30)))

    // The lambda can reference an outer column from the input row.
    val outer = BoundReference(0, IntegerType, nullable = false)
    val outerExpr = mapFilter(intMap, (k, _) => k > outer)
    checkEvaluation(outerExpr, Map(2 -> 20, 3 -> 30), create_row(1))
    checkEvaluation(outerExpr, Map.empty[Int, Int], create_row(3))

    // Nested higher-order functions.
    val m1 = Literal.create(
      create_map(1 -> 1, 2 -> 2), MapType(IntegerType, IntegerType, valueContainsNull = false))
    val m2 = Literal.create(
      create_map(3 -> 30, 4 -> 4), MapType(IntegerType, IntegerType, valueContainsNull = false))
    checkEvaluation(mapFilter(MapConcat(Seq(m1, m2)), (k, _) => k > 1),
      create_map(2 -> 2, 3 -> 30, 4 -> 4))
    checkEvaluation(mapFilter(mapFilter(m1, (k, _) => k > 1), (_, v) => v < 10),
      create_map(2 -> 2))

    val arrayOfMaps = Literal.create(
      Seq(Map(1 -> 1, 2 -> 2), Map(2 -> 20)),
      ArrayType(MapType(IntegerType, IntegerType, valueContainsNull = false), containsNull = true))
    checkEvaluation(
      transform(arrayOfMaps, m => mapFilter(m, (k, _) => k === 2)),
      Seq(Map(2 -> 2), Map(2 -> 20)))
    checkEvaluation(
      transform(arrayOfMaps, m => mapFilter(m, (k, _) => k >= Size(m))),
      Seq(Map(2 -> 2), Map(2 -> 20)))

    // A CodegenFallback subexpression inside the lambda is evaluated through eval.
    val smallMap = Literal.create(
      create_map(1 -> 0, 2 -> 10, 3 -> -1),
      MapType(IntegerType, IntegerType, valueContainsNull = false))
    checkEvaluation(
      mapFilter(smallMap, (k, v) => CodegenFallbackExpr(k > v)),
      Map(1 -> 0, 3 -> -1))

    val expr = mapFilter(intMap, (k, v) => k > v)
    val ctx = new CodegenContext
    ctx.INPUT_ROW = null
    val code = expr.genCode(ctx).code.toString
    assert(code.contains("ArrayBasedMapData"))
    assert(code.contains(".keyArray()") && code.contains(".valueArray()"))
  }

  test("SPARK-62959: MapFilter codegen evaluates the predicate once per entry") {
    val mapType = MapType(IntegerType, IntegerType, valueContainsNull = false)
    val inputMap = create_map(1 -> 10, 2 -> 20, 3 -> 30)
    val map = BoundReference(0, mapType, nullable = false)
    val expr = mapFilter(map, (k, v) => CountingBooleanExpr(k < v))

    withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY") {
      val projection = UnsafeProjection.create(Seq(expr))
      try {
        CountingBooleanExpr.reset()
        val result = projection(new GenericInternalRow(Array[Any](inputMap))).getMap(0)
        assert(result.numElements === 3)
        assert(CountingBooleanExpr.value === 3)
      } finally {
        CountingBooleanExpr.reset()
      }
    }
  }

  test("ArrayFilter") {
    val ai0 = Literal.create(Seq(1, 2, 3), ArrayType(IntegerType, containsNull = false))
    val ai1 = Literal.create(Seq[Integer](1, null, 3), ArrayType(IntegerType, containsNull = true))
    val ain = Literal.create(null, ArrayType(IntegerType, containsNull = false))

    val isEven: Expression => Expression = x => x % 2 === 0
    val isNullOrOdd: Expression => Expression = x => x.isNull || x % 2 === 1
    val indexIsEven: (Expression, Expression) => Expression = { case (_, idx) => idx % 2 === 0 }
    val isEvenFallback: Expression => Expression = x => CodegenFallbackExpr(x % 2 === 0)

    checkEvaluation(filter(ai0, isEven), Seq(2))
    checkEvaluation(filter(ai0, isNullOrOdd), Seq(1, 3))
    checkEvaluation(filter(ai0, indexIsEven), Seq(1, 3))
    checkEvaluation(filter(ai1, isEven), Seq.empty)
    checkEvaluation(filter(ai1, isNullOrOdd), Seq(1, null, 3))
    checkEvaluation(filter(ain, isEven), null)
    checkEvaluation(filter(ain, isNullOrOdd), null)

    checkEvaluation(filter(ai0, isEvenFallback), Seq(2))

    val as0 =
      Literal.create(Seq("a0", "b1", "a2", "c3"), ArrayType(StringType, containsNull = false))
    val as1 = Literal.create(Seq("a", null, "c"), ArrayType(StringType, containsNull = true))
    val asn = Literal.create(null, ArrayType(StringType, containsNull = false))

    val startsWithA: Expression => Expression = x => x.startsWith("a")

    checkEvaluation(filter(as0, startsWithA), Seq("a0", "a2"))
    checkEvaluation(filter(as0, indexIsEven), Seq("a0", "a2"))
    checkEvaluation(filter(as1, startsWithA), Seq("a"))
    checkEvaluation(filter(as1, indexIsEven), Seq("a", "c"))
    checkEvaluation(filter(asn, startsWithA), null)

    val aai = Literal.create(Seq(Seq(1, 2, 3), null, Seq(4, 5)),
      ArrayType(ArrayType(IntegerType, containsNull = false), containsNull = true))
    checkEvaluation(transform(aai, ix => filter(ix, isNullOrOdd)),
      Seq(Seq(1, 3), null, Seq(5)))
    checkEvaluation(transform(aai, ix => filter(ix, indexIsEven)),
      Seq(Seq(1, 3), null, Seq(4)))
  }

  test("ArrayFilter treats null predicate results as false in generated code") {
    val input = new GenericArrayData(Array[Any](null)) {
      override def isNullAt(ordinal: Int): Boolean = true
      override def getBoolean(ordinal: Int): Boolean = true
    }
    val expr = filter(Literal(input, ArrayType(BooleanType, containsNull = true)), x => x)

    checkEvaluation(expr, Seq.empty)
  }

  test("array higher order functions preserve null complex elements in generated code") {
    val nestedType = ArrayType(IntegerType, containsNull = false)
    val inputType = ArrayType(nestedType, containsNull = true)
    val input = new GenericArrayData(Array[Any](
      new GenericArrayData(Array[Any](9)),
      new GenericArrayData(Array[Any](1)))) {
      override def isNullAt(ordinal: Int): Boolean = ordinal == 0 || super.isNullAt(ordinal)
      override def get(ordinal: Int, dataType: DataType): AnyRef = {
        if (ordinal == 0) null else super.get(ordinal, dataType)
      }
    }
    val literal = Literal(input, inputType)

    checkEvaluation(transform(literal, x => x), Seq(null, Seq(1)))
    checkEvaluation(filter(literal, x => x.isNull), Seq(null))
  }

  test("ArrayExists") {
    def exists(expr: Expression, f: Expression => Expression): Expression = {
      val ArrayType(et, cn) = expr.dataType
      ArrayExists(expr, createLambda(et, cn, f)).bind(validateBinding)
    }

    val ai0 = Literal.create(Seq(1, 2, 3), ArrayType(IntegerType, containsNull = false))
    val ai1 = Literal.create(Seq[Integer](1, null, 3), ArrayType(IntegerType, containsNull = true))
    val ain = Literal.create(null, ArrayType(IntegerType, containsNull = false))

    val isEven: Expression => Expression = x => x % 2 === 0
    val isNullOrOdd: Expression => Expression = x => x.isNull || x % 2 === 1
    val alwaysFalse: Expression => Expression = _ => Literal.FalseLiteral
    val alwaysNull: Expression => Expression = _ => Literal(null, BooleanType)
    val isEvenFallback: Expression => Expression = x => CodegenFallbackExpr(x % 2 === 0)

    for (followThreeValuedLogic <- Seq(false, true)) {
      withSQLConf(SQLConf.LEGACY_ARRAY_EXISTS_FOLLOWS_THREE_VALUED_LOGIC.key
          -> followThreeValuedLogic.toString) {
        checkEvaluation(exists(ai0, isEven), true)
        checkEvaluation(exists(ai0, isNullOrOdd), true)
        checkEvaluation(exists(ai0, alwaysFalse), false)
        checkEvaluation(exists(ai0, alwaysNull), if (followThreeValuedLogic) null else false)
        checkEvaluation(exists(ai1, isEven), if (followThreeValuedLogic) null else false)
        checkEvaluation(exists(ai1, isNullOrOdd), true)
        checkEvaluation(exists(ai1, alwaysFalse), false)
        checkEvaluation(exists(ai1, alwaysNull), if (followThreeValuedLogic) null else false)
        checkEvaluation(exists(ain, isEven), null)
        checkEvaluation(exists(ain, isNullOrOdd), null)
        checkEvaluation(exists(ain, alwaysFalse), null)
        checkEvaluation(exists(ain, alwaysNull), null)
        checkEvaluation(exists(ai0, isEvenFallback), true)
      }
    }

    val as0 =
      Literal.create(Seq("a0", "b1", "a2", "c3"), ArrayType(StringType, containsNull = false))
    val as1 = Literal.create(Seq(null, "b", "c"), ArrayType(StringType, containsNull = true))
    val asn = Literal.create(null, ArrayType(StringType, containsNull = false))

    val startsWithA: Expression => Expression = x => x.startsWith("a")

    for (followThreeValuedLogic <- Seq(false, true)) {
      withSQLConf(SQLConf.LEGACY_ARRAY_EXISTS_FOLLOWS_THREE_VALUED_LOGIC.key
          -> followThreeValuedLogic.toString) {
        checkEvaluation(exists(as0, startsWithA), true)
        checkEvaluation(exists(as0, alwaysFalse), false)
        checkEvaluation(exists(as0, alwaysNull), if (followThreeValuedLogic) null else false)
        checkEvaluation(exists(as1, startsWithA), if (followThreeValuedLogic) null else false)
        checkEvaluation(exists(as1, alwaysFalse), false)
        checkEvaluation(exists(as1, alwaysNull), if (followThreeValuedLogic) null else false)
        checkEvaluation(exists(asn, startsWithA), null)
        checkEvaluation(exists(asn, alwaysFalse), null)
        checkEvaluation(exists(asn, alwaysNull), null)
      }
    }

    val aai = Literal.create(Seq(Seq(1, 2, 3), null, Seq(4, 5)),
      ArrayType(ArrayType(IntegerType, containsNull = false), containsNull = true))
    checkEvaluation(transform(aai, ix => exists(ix, isNullOrOdd)),
      Seq(true, null, true))
  }

  test("ArrayForAll") {
    def forall(expr: Expression, f: Expression => Expression): Expression = {
      val ArrayType(et, cn) = expr.dataType
      ArrayForAll(expr, createLambda(et, cn, f)).bind(validateBinding)
    }

    val ai0 = Literal.create(Seq(2, 4, 8), ArrayType(IntegerType, containsNull = false))
    val ai1 = Literal.create(Seq[Integer](1, null, 3), ArrayType(IntegerType, containsNull = true))
    val ai2 = Literal.create(Seq[Integer](2, null, 8), ArrayType(IntegerType, containsNull = true))
    val ain = Literal.create(null, ArrayType(IntegerType, containsNull = false))

    val isEven: Expression => Expression = x => x % 2 === 0
    val isNullOrOdd: Expression => Expression = x => x.isNull || x % 2 === 1
    val alwaysFalse: Expression => Expression = _ => Literal.FalseLiteral
    val alwaysNull: Expression => Expression = _ => Literal(null, BooleanType)
    val isEvenFallback: Expression => Expression = x => CodegenFallbackExpr(x % 2 === 0)

    checkEvaluation(forall(ai0, isEven), true)
    checkEvaluation(forall(ai0, isNullOrOdd), false)
    checkEvaluation(forall(ai0, alwaysFalse), false)
    checkEvaluation(forall(ai0, alwaysNull), null)
    checkEvaluation(forall(ai1, isEven), false)
    checkEvaluation(forall(ai1, isNullOrOdd), true)
    checkEvaluation(forall(ai1, alwaysFalse), false)
    checkEvaluation(forall(ai1, alwaysNull), null)
    checkEvaluation(forall(ai2, isEven), null)
    checkEvaluation(forall(ai2, isNullOrOdd), false)
    checkEvaluation(forall(ai2, alwaysFalse), false)
    checkEvaluation(forall(ai2, alwaysNull), null)
    checkEvaluation(forall(ain, isEven), null)
    checkEvaluation(forall(ain, isNullOrOdd), null)
    checkEvaluation(forall(ain, alwaysFalse), null)
    checkEvaluation(forall(ain, alwaysNull), null)

    checkEvaluation(forall(ai0, isEvenFallback), true)

    val as0 =
      Literal.create(Seq("a0", "a1", "a2", "a3"), ArrayType(StringType, containsNull = false))
    val as1 = Literal.create(Seq(null, "b", "c"), ArrayType(StringType, containsNull = true))
    val asn = Literal.create(null, ArrayType(StringType, containsNull = false))

    val startsWithA: Expression => Expression = x => x.startsWith("a")

    checkEvaluation(forall(as0, startsWithA), true)
    checkEvaluation(forall(as1, startsWithA), false)
    checkEvaluation(forall(asn, startsWithA), null)

    val aai = Literal.create(Seq(Seq(1, 3, null), null, Seq(4, 5)),
      ArrayType(ArrayType(IntegerType, containsNull = true), containsNull = true))
    checkEvaluation(transform(aai, ix => forall(ix, isNullOrOdd)),
      Seq(true, null, false))
  }

  test("ArrayAggregate") {
    val ai0 = Literal.create(Seq(1, 2, 3), ArrayType(IntegerType, containsNull = false))
    val ai1 = Literal.create(Seq[Integer](1, null, 3), ArrayType(IntegerType, containsNull = true))
    val ai2 = Literal.create(Seq.empty[Int], ArrayType(IntegerType, containsNull = false))
    val ain = Literal.create(null, ArrayType(IntegerType, containsNull = false))

    checkEvaluation(aggregate(ai0, 0, (acc, elem) => acc + elem, acc => acc * 10), 60)
    checkEvaluation(aggregate(ai1, 0, (acc, elem) => acc + coalesce(elem, 0), acc => acc * 10), 40)
    checkEvaluation(aggregate(ai2, 0, (acc, elem) => acc + elem, acc => acc * 10), 0)
    checkEvaluation(
      aggregate(ai2, Literal.create(null, IntegerType),
        (acc, elem) => coalesce(acc, 0) + elem, acc => acc.isNull),
      true)
    checkEvaluation(aggregate(ain, 0, (acc, elem) => acc + elem, acc => acc * 10), null)

    val as0 = Literal.create(Seq("a", "b", "c"), ArrayType(StringType, containsNull = false))
    val as1 = Literal.create(Seq("a", null, "c"), ArrayType(StringType, containsNull = true))
    val as2 = Literal.create(Seq.empty[String], ArrayType(StringType, containsNull = false))
    val asn = Literal.create(null, ArrayType(StringType, containsNull = false))

    checkEvaluation(aggregate(as0, "", (acc, elem) => Concat(Seq(acc, elem))), "abc")
    checkEvaluation(aggregate(as1, "", (acc, elem) => Concat(Seq(acc, coalesce(elem, "x")))), "axc")
    checkEvaluation(aggregate(as2, "", (acc, elem) => Concat(Seq(acc, elem))), "")
    checkEvaluation(aggregate(asn, "", (acc, elem) => Concat(Seq(acc, elem))), null)

    val aai = Literal.create(Seq[Seq[Integer]](Seq(1, 2, 3), null, Seq(4, 5)),
      ArrayType(ArrayType(IntegerType, containsNull = false), containsNull = true))
    checkEvaluation(
      aggregate(aai, 0,
        (acc, array) => coalesce(aggregate(array, acc, (acc, elem) => acc + elem), acc)),
      15)
  }

  test("TransformKeys") {
    val ai0 = Literal.create(
      create_map(1 -> 1, 2 -> 2, 3 -> 3, 4 -> 4),
      MapType(IntegerType, IntegerType, valueContainsNull = false))
    val ai1 = Literal.create(
      Map.empty[Int, Int],
      MapType(IntegerType, IntegerType, valueContainsNull = true))
    val ai2 = Literal.create(
      create_map(1 -> 1, 2 -> null, 3 -> 3),
      MapType(IntegerType, IntegerType, valueContainsNull = true))
    val ai3 = Literal.create(null, MapType(IntegerType, IntegerType, valueContainsNull = false))

    val plusOne: (Expression, Expression) => Expression = (k, v) => k + 1
    val plusValue: (Expression, Expression) => Expression = (k, v) => k + v
    val modKey: (Expression, Expression) => Expression = (k, v) => k % 3

    checkEvaluation(transformKeys(ai0, plusOne), create_map(2 -> 1, 3 -> 2, 4 -> 3, 5 -> 4))
    checkEvaluation(transformKeys(ai0, plusValue), create_map(2 -> 1, 4 -> 2, 6 -> 3, 8 -> 4))
    checkEvaluation(
      transformKeys(transformKeys(ai0, plusOne), plusValue),
      create_map(3 -> 1, 5 -> 2, 7 -> 3, 9 -> 4))

    checkErrorInExpression[SparkRuntimeException](
      transformKeys(ai0, modKey),
      condition = "DUPLICATED_MAP_KEY",
      parameters = Map(
        "key" -> "1",
        "mapKeyDedupPolicy" -> "\"spark.sql.mapKeyDedupPolicy\"")
    )
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
      // Duplicated map keys will be removed w.r.t. the last wins policy.
      checkEvaluation(transformKeys(ai0, modKey), create_map(1 -> 4, 2 -> 2, 0 -> 3))
    }
    checkEvaluation(transformKeys(ai1, plusOne), Map.empty[Int, Int])
    checkEvaluation(transformKeys(ai1, plusOne), Map.empty[Int, Int])
    checkEvaluation(
      transformKeys(transformKeys(ai1, plusOne), plusValue), Map.empty[Int, Int])
    checkEvaluation(transformKeys(ai2, plusOne), create_map(2 -> 1, 3 -> null, 4 -> 3))
    checkEvaluation(
      transformKeys(transformKeys(ai2, plusOne), plusOne), create_map(3 -> 1, 4 -> null, 5 -> 3))
    checkEvaluation(transformKeys(ai3, plusOne), null)

    val as0 = Literal.create(
      create_map("a" -> "xy", "bb" -> "yz", "ccc" -> "zx"),
      MapType(StringType, StringType, valueContainsNull = false))
    val as1 = Literal.create(
      create_map("a" -> "xy", "bb" -> "yz", "ccc" -> null),
      MapType(StringType, StringType, valueContainsNull = true))
    val as2 = Literal.create(null,
      MapType(StringType, StringType, valueContainsNull = false))
    val as3 = Literal.create(Map.empty[StringType, StringType],
      MapType(StringType, StringType, valueContainsNull = true))

    val concatValue: (Expression, Expression) => Expression = (k, v) => Concat(Seq(k, v))
    val convertKeyToKeyLength: (Expression, Expression) => Expression =
      (k, v) => Length(k) + 1

    checkEvaluation(
      transformKeys(as0, concatValue), create_map("axy" -> "xy", "bbyz" -> "yz", "ccczx" -> "zx"))
    checkEvaluation(
      transformKeys(transformKeys(as0, concatValue), concatValue),
      create_map("axyxy" -> "xy", "bbyzyz" -> "yz", "ccczxzx" -> "zx"))
    checkEvaluation(transformKeys(as3, concatValue), Map.empty[String, String])
    checkEvaluation(
      transformKeys(transformKeys(as3, concatValue), convertKeyToKeyLength),
      Map.empty[Int, String])
    checkEvaluation(transformKeys(as0, convertKeyToKeyLength),
      create_map(2 -> "xy", 3 -> "yz", 4 -> "zx"))
    checkEvaluation(transformKeys(as1, convertKeyToKeyLength),
      create_map(2 -> "xy", 3 -> "yz", 4 -> null))
    checkEvaluation(transformKeys(as2, convertKeyToKeyLength), null)
    checkEvaluation(transformKeys(as3, convertKeyToKeyLength), Map.empty[Int, String])

    val ax0 = Literal.create(
      create_map(1 -> "x", 2 -> "y", 3 -> "z"),
      MapType(IntegerType, StringType, valueContainsNull = false))

    checkEvaluation(transformKeys(ax0, plusOne), create_map(2 -> "x", 3 -> "y", 4 -> "z"))

    // map key can't be map
    val makeMap: (Expression, Expression) => Expression = (k, v) => CreateMap(Seq(k, v))
    val map = transformKeys(ai0, makeMap)
    map.checkInputDataTypes() match {
      case TypeCheckResult.TypeCheckSuccess => fail("should not allow map as map key")
      case TypeCheckResult.DataTypeMismatch(errorSubClass, messageParameters) =>
        assert(errorSubClass == "INVALID_MAP_KEY_TYPE")
        assert(messageParameters === Map("keyType" -> "\"MAP<INT, INT>\""))
    }
  }

  test("TransformValues") {
    val ai0 = Literal.create(
      Map(1 -> 1, 2 -> 2, 3 -> 3),
      MapType(IntegerType, IntegerType, valueContainsNull = false))
    val ai1 = Literal.create(
      Map(1 -> 1, 2 -> null, 3 -> 3),
      MapType(IntegerType, IntegerType, valueContainsNull = true))
    val ai2 = Literal.create(
      Map.empty[Int, Int],
      MapType(IntegerType, IntegerType, valueContainsNull = true))
    val ai3 = Literal.create(null, MapType(IntegerType, IntegerType, valueContainsNull = false))

    val plusOne: (Expression, Expression) => Expression = (k, v) => v + 1
    val valueUpdate: (Expression, Expression) => Expression = (k, v) => k * k

    checkEvaluation(transformValues(ai0, plusOne), Map(1 -> 2, 2 -> 3, 3 -> 4))
    checkEvaluation(transformValues(ai0, valueUpdate), Map(1 -> 1, 2 -> 4, 3 -> 9))
    checkEvaluation(
      transformValues(transformValues(ai0, plusOne), valueUpdate), Map(1 -> 1, 2 -> 4, 3 -> 9))
    checkEvaluation(transformValues(ai1, plusOne), Map(1 -> 2, 2 -> null, 3 -> 4))
    checkEvaluation(transformValues(ai1, valueUpdate), Map(1 -> 1, 2 -> 4, 3 -> 9))
    checkEvaluation(
      transformValues(transformValues(ai1, plusOne), valueUpdate), Map(1 -> 1, 2 -> 4, 3 -> 9))
    checkEvaluation(transformValues(ai2, plusOne), Map.empty[Int, Int])
    checkEvaluation(transformValues(ai3, plusOne), null)

    val as0 = Literal.create(
      Map("a" -> "xy", "bb" -> "yz", "ccc" -> "zx"),
      MapType(StringType, StringType, valueContainsNull = false))
    val as1 = Literal.create(
      Map("a" -> "xy", "bb" -> null, "ccc" -> "zx"),
      MapType(StringType, StringType, valueContainsNull = true))
    val as2 = Literal.create(Map.empty[StringType, StringType],
      MapType(StringType, StringType, valueContainsNull = true))
    val as3 = Literal.create(null, MapType(StringType, StringType, valueContainsNull = true))

    val concatValue: (Expression, Expression) => Expression = (k, v) => Concat(Seq(k, v))
    val valueTypeUpdate: (Expression, Expression) => Expression =
      (k, v) => Length(v) + 1

    checkEvaluation(
      transformValues(as0, concatValue), Map("a" -> "axy", "bb" -> "bbyz", "ccc" -> "ccczx"))
    checkEvaluation(transformValues(as0, valueTypeUpdate),
      Map("a" -> 3, "bb" -> 3, "ccc" -> 3))
    checkEvaluation(
      transformValues(transformValues(as0, concatValue), concatValue),
      Map("a" -> "aaxy", "bb" -> "bbbbyz", "ccc" -> "cccccczx"))
    checkEvaluation(transformValues(as1, concatValue),
      Map("a" -> "axy", "bb" -> null, "ccc" -> "ccczx"))
    checkEvaluation(transformValues(as1, valueTypeUpdate),
      Map("a" -> 3, "bb" -> null, "ccc" -> 3))
    checkEvaluation(
      transformValues(transformValues(as1, concatValue), concatValue),
      Map("a" -> "aaxy", "bb" -> null, "ccc" -> "cccccczx"))
    checkEvaluation(transformValues(as2, concatValue), Map.empty[String, String])
    checkEvaluation(transformValues(as2, valueTypeUpdate), Map.empty[String, Int])
    checkEvaluation(
      transformValues(transformValues(as2, concatValue), valueTypeUpdate),
      Map.empty[String, Int])
    checkEvaluation(transformValues(as3, concatValue), null)

    val ax0 = Literal.create(
      Map(1 -> "x", 2 -> "y", 3 -> "z"),
      MapType(IntegerType, StringType, valueContainsNull = false))

    checkEvaluation(transformValues(ax0, valueUpdate), Map(1 -> 1, 2 -> 4, 3 -> 9))
  }

  test("MapZipWith") {
    def map_zip_with(
        left: Expression,
        right: Expression,
        f: (Expression, Expression, Expression) => Expression): Expression = {
      val MapType(kt, vt1, _) = left.dataType
      val MapType(_, vt2, _) = right.dataType
      MapZipWith(left, right, createLambda(kt, false, vt1, true, vt2, true, f))
        .bind(validateBinding)
    }

    val mii0 = Literal.create(create_map(1 -> 10, 2 -> 20, 3 -> 30),
      MapType(IntegerType, IntegerType, valueContainsNull = false))
    val mii1 = Literal.create(create_map(1 -> -1, 2 -> -2, 4 -> -4),
      MapType(IntegerType, IntegerType, valueContainsNull = false))
    val mii2 = Literal.create(create_map(1 -> null, 2 -> -2, 3 -> null),
      MapType(IntegerType, IntegerType, valueContainsNull = true))
    val mii3 = Literal.create(Map(), MapType(IntegerType, IntegerType, valueContainsNull = false))
    val miin = Literal.create(null, MapType(IntegerType, IntegerType, valueContainsNull = false))

    val multiplyKeyWithValues: (Expression, Expression, Expression) => Expression = {
      (k, v1, v2) => k * v1 * v2
    }

    checkEvaluation(
      map_zip_with(mii0, mii1, multiplyKeyWithValues),
      Map(1 -> -10, 2 -> -80, 3 -> null, 4 -> null))
    checkEvaluation(
      map_zip_with(mii0, mii2, multiplyKeyWithValues),
      Map(1 -> null, 2 -> -80, 3 -> null))
    checkEvaluation(
      map_zip_with(mii0, mii3, multiplyKeyWithValues),
      Map(1 -> null, 2 -> null, 3 -> null))
    checkEvaluation(
      map_zip_with(mii0, miin, multiplyKeyWithValues),
      null)
    assert(map_zip_with(mii0, mii1, multiplyKeyWithValues).dataType ===
      MapType(IntegerType, IntegerType, valueContainsNull = true))

    val mss0 = Literal.create(Map("a" -> "x", "b" -> "y", "d" -> "z"),
      MapType(StringType, StringType, valueContainsNull = false))
    val mss1 = Literal.create(Map("d" -> "b", "b" -> "d"),
      MapType(StringType, StringType, valueContainsNull = false))
    val mss2 = Literal.create(Map("c" -> null, "b" -> "t", "a" -> null),
      MapType(StringType, StringType, valueContainsNull = true))
    val mss3 = Literal.create(Map(), MapType(StringType, StringType, valueContainsNull = false))
    val mssn = Literal.create(null, MapType(StringType, StringType, valueContainsNull = false))

    val concat: (Expression, Expression, Expression) => Expression = {
      (k, v1, v2) => Concat(Seq(k, v1, v2))
    }

    checkEvaluation(
      map_zip_with(mss0, mss1, concat),
      Map("a" -> null, "b" -> "byd", "d" -> "dzb"))
    checkEvaluation(
      map_zip_with(mss1, mss2, concat),
      Map("d" -> null, "b" -> "bdt", "c" -> null, "a" -> null))
    checkEvaluation(
      map_zip_with(mss0, mss3, concat),
      Map("a" -> null, "b" -> null, "d" -> null))
    checkEvaluation(
      map_zip_with(mss0, mssn, concat),
      null)
    assert(map_zip_with(mss0, mss1, concat).dataType ===
      MapType(StringType, StringType, valueContainsNull = true))

    def b(data: Byte*): Array[Byte] = Array[Byte](data: _*)

    val mbb0 = Literal.create(Map(b(1, 2) -> b(4), b(2, 1) -> b(5), b(1, 3) -> b(8)),
      MapType(BinaryType, BinaryType, valueContainsNull = false))
    val mbb1 = Literal.create(Map(b(2, 1) -> b(7), b(1, 2) -> b(3), b(1, 1) -> b(6)),
      MapType(BinaryType, BinaryType, valueContainsNull = false))
    val mbb2 = Literal.create(Map(b(1, 3) -> null, b(1, 2) -> b(2), b(2, 1) -> null),
      MapType(BinaryType, BinaryType, valueContainsNull = true))
    val mbb3 = Literal.create(Map(), MapType(BinaryType, BinaryType, valueContainsNull = false))
    val mbbn = Literal.create(null, MapType(BinaryType, BinaryType, valueContainsNull = false))

    checkEvaluation(
      map_zip_with(mbb0, mbb1, concat),
      Map(b(1, 2) -> b(1, 2, 4, 3), b(2, 1) -> b(2, 1, 5, 7), b(1, 3) -> null, b(1, 1) -> null))
    checkEvaluation(
      map_zip_with(mbb1, mbb2, concat),
      Map(b(2, 1) -> null, b(1, 2) -> b(1, 2, 3, 2), b(1, 1) -> null, b(1, 3) -> null))
    checkEvaluation(
      map_zip_with(mbb0, mbb3, concat),
      Map(b(1, 2) -> null, b(2, 1) -> null, b(1, 3) -> null))
    checkEvaluation(
      map_zip_with(mbb0, mbbn, concat),
      null)
  }

  test("ZipWith") {
    val ai0 = Literal.create(Seq(1, 2, 3), ArrayType(IntegerType, containsNull = false))
    val ai1 = Literal.create(Seq(1, 2, 3, 4), ArrayType(IntegerType, containsNull = false))
    val ai2 = Literal.create(Seq[Integer](1, null, 3), ArrayType(IntegerType, containsNull = true))
    val ai3 = Literal.create(Seq[Integer](1, null), ArrayType(IntegerType, containsNull = true))
    val ain = Literal.create(null, ArrayType(IntegerType, containsNull = false))

    val add: (Expression, Expression) => Expression = (x, y) => x + y
    val plusOne: Expression => Expression = x => x + 1

    checkEvaluation(zipWith(ai0, ai1, add), Seq(2, 4, 6, null))
    checkEvaluation(zipWith(ai3, ai2, add), Seq(2, null, null))
    checkEvaluation(zipWith(ai2, ai3, add), Seq(2, null, null))
    checkEvaluation(zipWith(ain, ain, add), null)
    checkEvaluation(zipWith(ai1, ain, add), null)
    checkEvaluation(zipWith(ain, ai1, add), null)

    val as0 = Literal.create(Seq("a", "b", "c"), ArrayType(StringType, containsNull = false))
    val as1 = Literal.create(Seq("a", null, "c"), ArrayType(StringType, containsNull = true))
    val as2 = Literal.create(Seq("a"), ArrayType(StringType, containsNull = true))
    val asn = Literal.create(null, ArrayType(StringType, containsNull = false))

    val concat: (Expression, Expression) => Expression = (x, y) => Concat(Seq(x, y))

    checkEvaluation(zipWith(as0, as1, concat), Seq("aa", null, "cc"))
    checkEvaluation(zipWith(as0, as2, concat), Seq("aa", null, null))

    val aai1 = Literal.create(Seq(Seq(1, 2, 3), null, Seq(4, 5)),
      ArrayType(ArrayType(IntegerType, containsNull = false), containsNull = true))
    val aai2 = Literal.create(Seq(Seq(1, 2, 3)),
      ArrayType(ArrayType(IntegerType, containsNull = false), containsNull = true))
    checkEvaluation(
      zipWith(aai1, aai2, (a1, a2) =>
        Cast(zipWith(transform(a1, plusOne), transform(a2, plusOne), add), StringType)),
      Seq("[4, 6, 8]", null, null))
    checkEvaluation(zipWith(aai1, aai1, (a1, a2) => Cast(transform(a1, plusOne), StringType)),
      Seq("[2, 3, 4]", null, "[5, 6]"))
  }

  test("semanticEquals between ArrayAggregate") {
    val ai0 = Literal.create(Seq(1, 2, 3), ArrayType(IntegerType, containsNull = false))
    val ai1 = Literal.create(Seq[Integer](1, null, 3), ArrayType(IntegerType, containsNull = true))
    val ai2 = Literal.create(Seq.empty[Int], ArrayType(IntegerType, containsNull = false))
    val ain = Literal.create(null, ArrayType(IntegerType, containsNull = false))

    val agg1_1 = aggregate(ai0, 0, (acc, elem) => acc + elem, acc => acc * 10)
    val agg1_2 = aggregate(ai0, 0, (acc, elem) => acc + elem, acc => Literal(10) * acc)
    assert(agg1_1.semanticEquals(agg1_2))

    val agg2_1 = aggregate(ai1, 0, (acc, elem) => acc + coalesce(elem, 0), acc => acc * 10)
    val agg2_2 = aggregate(ai1, 0, (acc, elem) => acc + coalesce(elem, 0), acc => Literal(10) * acc)
    assert(agg2_1.semanticEquals(agg2_2))

    val agg3_1 = aggregate(ai2, 0, (acc, elem) => acc + elem, acc => acc * 10)
    val agg3_2 = aggregate(ai2, 0, (acc, elem) => acc + elem, acc => Literal(10) * acc)
    assert(agg3_1.semanticEquals(agg3_2))

    val agg4_1 = aggregate(ain, 0, (acc, elem) => acc + elem, acc => acc * 10)
    val agg4_2 = aggregate(ain, 0, (acc, elem) => acc + elem, acc => Literal(10) * acc)
    assert(agg4_1.semanticEquals(agg4_2))

    assert(!agg1_1.semanticEquals(agg2_1))
    assert(!agg1_1.semanticEquals(agg3_1))
    assert(!agg1_1.semanticEquals(agg4_1))
  }

  test("semanticEquals between ArrayTransform") {
    val ai0 = Literal.create(Seq(1, 2, 3), ArrayType(IntegerType, containsNull = false))
    val ai1 = Literal.create(Seq[Integer](1, null, 3), ArrayType(IntegerType, containsNull = true))

    val plusOne_1: Expression => Expression = x => x + 1
    val plusOne_2: Expression => Expression = x => Literal(1) + x
    val plusIndex_1: (Expression, Expression) => Expression = (x, i) => x + i
    val plusIndex_2: (Expression, Expression) => Expression = (x, i) => i + x

    val trans1_1 = transform(ai0, plusOne_1)
    val trans1_2 = transform(ai0, plusOne_2)
    val trans1_3 = transform(ai1, plusOne_1)
    assert(trans1_1.semanticEquals(trans1_2))
    assert(!trans1_1.semanticEquals(trans1_3))

    val trans2_1 = transform(ai0, plusIndex_1)
    val trans2_2 = transform(ai0, plusIndex_2)
    val trans2_3 = transform(ai1, plusIndex_1)
    assert(trans2_1.semanticEquals(trans2_2))
    assert(!trans2_1.semanticEquals(trans2_3))

    val trans3_1 = transform(transform(ai0, plusIndex_1), plusOne_1)
    val trans3_2 = transform(transform(ai0, plusIndex_2), plusOne_2)
    val trans3_3 = transform(transform(ai1, plusIndex_1), plusOne_1)
    assert(trans3_1.semanticEquals(trans3_2))
    assert(!trans3_1.semanticEquals(trans3_3))
  }

  test("semanticEquals between ArraySort") {
    val a0 = Literal.create(Seq(2, 1, 3), ArrayType(IntegerType))

    val typeAS = ArrayType(StructType(StructField("a", IntegerType) :: Nil))
    val arrayStruct = Literal.create(Seq(create_row(2), create_row(1)), typeAS)

    assert(arraySort(a0).semanticEquals(arraySort(a0)))
    assert(arraySort(arrayStruct).semanticEquals(arraySort(arrayStruct)))

    val sort1_1 = arraySort(a0, (left, right) => UnaryMinus(ArraySort.comparator(left, right)))
    val sort1_2 = arraySort(a0, (right, left) => UnaryMinus(ArraySort.comparator(right, left)))
    val sort1_3 = arraySort(a0, (right, left) => UnaryMinus(ArraySort.comparator(left, right)))
    assert(sort1_1.semanticEquals(sort1_2))
    assert(!sort1_1.semanticEquals(sort1_3))
  }

  test("semanticEquals between MapFilter") {
    val mii0 = Literal.create(Map(1 -> 0, 2 -> 10, 3 -> -1),
      MapType(IntegerType, IntegerType, valueContainsNull = false))
    val mii1 = Literal.create(Map(1 -> null, 2 -> 10, 3 -> null),
      MapType(IntegerType, IntegerType, valueContainsNull = true))

    val kGreaterThanV1: (Expression, Expression) => Expression = (k, v) => k > v
    val kGreaterThanV2: (Expression, Expression) => Expression = (v, k) => k < v
    val kGreaterThanV3: (Expression, Expression) => Expression = (k, v) => k < v

    val mapFilter1_1 = mapFilter(mii0, kGreaterThanV1)
    val mapFilter1_2 = mapFilter(mii0, kGreaterThanV2)
    val mapFilter1_3 = mapFilter(mii0, kGreaterThanV3)
    assert(mapFilter1_1.semanticEquals(mapFilter1_2))
    assert(!mapFilter1_1.semanticEquals(mapFilter1_3))

    val valueIsNull: (Expression, Expression) => Expression = (_, v) => v.isNull

    val mapFilter2_1 = mapFilter(mii0, valueIsNull)
    val mapFilter2_2 = mapFilter(mii0, valueIsNull)
    val mapFilter2_3 = mapFilter(mii1, valueIsNull)
    assert(mapFilter2_1.semanticEquals(mapFilter2_2))
    assert(!mapFilter2_1.semanticEquals(mapFilter2_3))
  }

  test("SPARK-60508: semanticEquals between higher-order functions capturing lambda variables") {
    val ys = Literal.create(Seq(1, 2, 3, 4, 5), ArrayType(IntegerType, containsNull = true))
    // Variables of an enclosing lambda function with the same data type and nullability, like
    // `x1` and `x2` of `zip_with(xs1, xs2, (x1, x2) -> ...)`.
    val x1 = NamedLambdaVariable("x1", IntegerType, nullable = true)
    val x2 = NamedLambdaVariable("x2", IntegerType, nullable = true)

    // Every call binds fresh lambda variables, so the functions below differ in the exprIds of
    // their own variables, which `semanticEquals` ignores, unlike the variables they capture.
    val filter1 = filter(ys, y => y > x1)
    assert(filter1.semanticEquals(filter(ys, y => y > x1)))
    assert(!filter1.semanticEquals(filter(ys, y => y > x2)))

    val nested1 = transform(ys, y => filter(ys, z => z > y + x1))
    assert(nested1.semanticEquals(transform(ys, y => filter(ys, z => z > y + x1))))
    assert(!nested1.semanticEquals(transform(ys, y => filter(ys, z => z > y + x2))))
    assert(!nested1.semanticEquals(transform(ys, y => filter(ys, z => z > z + x1))))

    // The optimizer works on a fresh copy of the plan, where every occurrence of a lambda variable
    // has its own value.
    Seq(filter1, nested1).foreach { e =>
      val copied = e.freshCopyIfContainsStatefulExpression()
      assert(copied.semanticEquals(e))
      assert(copied.semanticHash() == e.semanticHash())
    }

    // Canonicalizing the enclosing function numbers its own variables too, without colliding with
    // the variables of the nested functions.
    def zipWith(f: (Expression, Expression) => Expression): Expression =
      ZipWith(ys, ys, createLambda(IntegerType, true, IntegerType, true, f)).bind(validateBinding)
    val zip1 = zipWith((a, b) => If(a > b, filter(ys, y => y > a), filter(ys, y => y > b)))
    assert(zip1.semanticEquals(
      zipWith((a, b) => If(a > b, filter(ys, y => y > a), filter(ys, y => y > b)))))
    assert(!zip1.semanticEquals(
      zipWith((a, b) => If(a > b, filter(ys, y => y > b), filter(ys, y => y > a)))))
    assert(!zipWith((a, _) => transform(ys, y => y + a)).semanticEquals(
      zipWith((_, _) => transform(ys, y => y + y))))
    assert(zip1.canonicalized.references.isEmpty)

    // The canonical exprIds of the variables bound by each lambda function, outermost first.
    def canonicalIds(e: Expression): Seq[Seq[ExprId]] = e.canonicalized.collect {
      case f: LambdaFunction => f.arguments.map(_.exprId)
    }

    // A free variable never equals a renamed bound variable, even with the same name and exprId.
    val Seq(abIds) = canonicalIds(zipWith((a, _) => a + x1))
    assert(canonicalIds(zipWith((_, b) => x1 + b)) == Seq(abIds))
    val Seq(noneA, noneB) =
      abIds.map(id => NamedLambdaVariable("none", IntegerType, nullable = true, exprId = id))
    assert(!zipWith((a, _) => a + noneB).semanticEquals(zipWith((_, b) => noneA + b)))

    // A free variable keeps its exprId, even when it is the canonical exprId of a variable bound
    // by a nested function, like `y` below.
    val Seq(_, Seq(yId)) = canonicalIds(zipWith((_, _) => filter(ys, y => y > x1)))
    val x = NamedLambdaVariable("x", IntegerType, nullable = true, exprId = yId)
    val zip2 = zipWith((_, _) => filter(ys, y => y > x))
    assert(canonicalIds(zip2).last == Seq(yId))
    assert(zip2.canonicalized.collect {
      case l: NamedLambdaVariable if l.name == "x" => l.exprId
    } == Seq(yId))
  }

  test("SPARK-36740: ArraySort should handle NaN greater than non-NaN value") {
    checkEvaluation(arraySort(
      Literal.create(Seq(Double.NaN, 1d, 2d, null), ArrayType(DoubleType))),
      Seq(1d, 2d, Double.NaN, null))
  }

  test("SPARK-39419: ArraySort should throw an exception when the comparator returns null") {
    val comparator = {
      val comp = ArraySort.comparator _
      (left: Expression, right: Expression) =>
        If(comp(left, right) === 0, Literal.create(null, IntegerType), comp(left, right))
    }

    withSQLConf(
        SQLConf.LEGACY_ALLOW_NULL_COMPARISON_RESULT_IN_ARRAY_SORT.key -> "false") {
      checkErrorInExpression[SparkException](
        expression = arraySort(Literal.create(Seq(3, 1, 1, 2)), comparator),
        condition = "COMPARATOR_RETURNS_NULL",
        parameters = Map("firstValue" -> "1", "secondValue" -> "1")
      )
    }

    withSQLConf(
        SQLConf.LEGACY_ALLOW_NULL_COMPARISON_RESULT_IN_ARRAY_SORT.key -> "true") {
      checkEvaluation(arraySort(Literal.create(Seq(3, 1, 1, 2)), comparator),
        Seq(1, 1, 2, 3))
    }
  }

  test("Return type of the given function has to be IntegerType") {
    val comparator = {
      val comp = ArraySort.comparator _
      (left: Expression, right: Expression) => Literal.create("hello", StringType)
    }

    val result = arraySort(Literal.create(Seq(3, 1, 1, 2)), comparator).checkInputDataTypes()
    assert(result == DataTypeMismatch(
      errorSubClass = "UNEXPECTED_RETURN_TYPE",
      messageParameters = Map(
        "functionName" -> toSQLId("lambdafunction"),
        "expectedType" -> toSQLType(IntegerType),
        "actualType" -> toSQLType(StringType)
      )))
  }

  test("ZipWith codegen") {
    def ints(containsNull: Boolean, values: Integer*): Literal =
      Literal.create(values, ArrayType(IntegerType, containsNull))
    val add: (Expression, Expression) => Expression = (x, y) => x + y
    val pair: (Expression, Expression) => Expression = (x, y) => CreateStruct(Seq(x, y))

    val expr = zipWith(ints(false, 1, 2), ints(false, 10, 20), add)
    assert(!expr.isInstanceOf[CodegenFallback])
    checkEvaluation(expr, Seq(11, 22))

    // Elements past the end of the shorter array are null, on either side.
    val (short, long) = (ints(false, 1), ints(false, 10, 20, 30))
    val empty = ints(false)
    checkEvaluation(zipWith(empty, empty, add), Seq.empty)
    checkEvaluation(zipWith(empty, short, pair), Seq(create_row(null, 1)))
    checkEvaluation(zipWith(short, long, pair),
      Seq(create_row(1, 10), create_row(null, 20), create_row(null, 30)))
    checkEvaluation(zipWith(long, short, pair),
      Seq(create_row(10, 1), create_row(20, null), create_row(30, null)))
    checkEvaluation(zipWith(short, long, (x, y) => Coalesce(Seq(x, y))), Seq(1, 20, 30))

    // A null element does not leak into the next one.
    checkEvaluation(zipWith(ints(true, null, 2, null), ints(true, 10, null, null), pair),
      Seq(create_row(null, 10), create_row(2, null), create_row(null, null)))

    // The arrays may have different element types.
    Seq[(DataType, Any)](
      BooleanType -> true, ByteType -> 1.toByte, ShortType -> 1.toShort, LongType -> 1L,
      FloatType -> -0.0f, DoubleType -> Double.NaN, StringType -> "a",
      DecimalType(38, 18) -> Decimal("1.5"), BinaryType -> Array[Byte](1, 2),
      MapType(IntegerType, IntegerType, valueContainsNull = false) -> create_map(1 -> 2)
    ).foreach { case (dt, value) =>
      val array = Literal.create(Seq(value, null), ArrayType(dt, containsNull = true))
      checkEvaluation(zipWith(array, long, (x, _) => x), Seq(value, null, null))
      checkEvaluation(zipWith(long, array, (_, y) => y), Seq(value, null, null))
    }

    // The lambda function can read the input row and the variables of an enclosing one.
    val outer = BoundReference(0, IntegerType, nullable = true)
    checkEvaluation(zipWith(short, long, (_, y) => y + outer), Seq(11, 21, 31), create_row(1))
    checkEvaluation(zipWith(short, long, (_, y) => y + outer), Seq(null, null, null),
      create_row(null))
    val nested = Literal.create(Seq(Seq(1, 2), null, Seq(3)),
      ArrayType(ArrayType(IntegerType, containsNull = false), containsNull = true))
    checkEvaluation(
      zipWith(nested, long, (xs, y) => zipWith(xs, xs, (a, b) => a + b + y)),
      Seq(Seq(12, 14), null, Seq(36)))

    // An expression without codegen reads the lambda variables through their references.
    checkEvaluation(zipWith(short, long, (x, y) => CodegenFallbackExpr(Coalesce(Seq(x, y)))),
      Seq(1, 20, 30))
  }

  test("ZipWith codegen with every nullability of its arguments") {
    val arrayType = ArrayType(IntegerType, containsNull = false)
    for (leftNullable <- Seq(true, false); rightNullable <- Seq(true, false)) {
      val expr = zipWith(
        BoundReference(0, arrayType, leftNullable),
        BoundReference(1, arrayType, rightNullable),
        (x, y) => x + y)
      assert(expr.nullable === (leftNullable || rightNullable))
      checkEvaluation(expr, Seq(11, null), create_row(Seq(1, 2), Seq(10)))
      if (leftNullable) checkEvaluation(expr, null, create_row(null, Seq(10)))
      if (rightNullable) checkEvaluation(expr, null, create_row(Seq(1), null))
      if (leftNullable && rightNullable) checkEvaluation(expr, null, create_row(null, null))
    }
  }

  test("ZipWith codegen does not read the values of null elements") {
    val input = new GenericArrayData(Array[Any](null, 1)) {
      override def getInt(ordinal: Int): Int = {
        assert(!isNullAt(ordinal))
        super.getInt(ordinal)
      }
    }
    val array = Literal(input, ArrayType(IntegerType, containsNull = true))
    checkEvaluation(zipWith(array, array, (x, y) => x + y), Seq(null, 2))
  }

  test("ZipWith codegen copies a result that the lambda function reuses") {
    val array = Literal.create(Seq(1, 2, 3), ArrayType(IntegerType, containsNull = false))
    checkEvaluation(zipWith(array, array, (x, y) => ReusedRowExpr(x + y)),
      Seq(create_row(2), create_row(4), create_row(6)))
  }

  test("ZipWith does not evaluate the right array when the left one is null") {
    val arrayType = ArrayType(IntegerType, containsNull = false)
    val left = BoundReference(0, arrayType, nullable = true)
    val int = BoundReference(1, IntegerType, nullable = false)
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true") {
      // `right` overflows. It is common to both expressions, so subexpression elimination must
      // not evaluate it up front.
      val right = CreateArray(Seq(Literal(Int.MaxValue) + int))
      val exprs = Seq(zipWith(left, right, (x, y) => x + y), zipWith(left, right, (x, y) => x - y))
      Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { mode =>
        withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
          val result = UnsafeProjection.create(exprs).apply(create_row(null, 1))
          assert(result.isNullAt(0) && result.isNullAt(1))
        }
      }
    }
  }

  test("NamedLambdaVariable is stateful and produces a fresh copy") {
    val lv = NamedLambdaVariable("x", IntegerType, nullable = false)
    assert(lv.stateful, "NamedLambdaVariable.stateful should be true")
    val copy = lv.freshCopyIfContainsStatefulExpression()
    assert(copy ne lv,
      "freshCopyIfContainsStatefulExpression should return a new instance for NamedLambdaVariable")
    assert(copy.asInstanceOf[NamedLambdaVariable].value ne lv.value,
      "fresh copy should have an independent AtomicReference value")
  }

  test("SPARK-60760: The generated code does not hold the names of lambda variables") {
    val name = "lambdaName*/b"
    def v(nullable: Boolean = false): NamedLambdaVariable =
      NamedLambdaVariable(name, IntegerType, nullable)
    val array = Literal.create(Seq(1, 2), ArrayType(IntegerType, containsNull = false))
    val map = Literal.create(
      create_map(1 -> 2, 3 -> 4), MapType(IntegerType, IntegerType, valueContainsNull = false))
    val (e1, i1, e2, i2, e3, e4, e5, acc1, acc2, mk, mv) =
      (v(), v(), v(), v(), v(), v(), v(), v(), v(), v(), v())
    val (z1, z2) = (v(nullable = true), v(nullable = true))
    Seq[(Expression, Any)](
      ArrayTransform(array, LambdaFunction(e1 + i1, Seq(e1, i1))) -> Seq(1, 3),
      ArrayFilter(array, LambdaFunction(e2 > i2, Seq(e2, i2))) -> Seq(1, 2),
      ArrayExists(array, LambdaFunction(e3 > 1, Seq(e3))) -> true,
      ArrayForAll(array, LambdaFunction(e4 > 0, Seq(e4))) -> true,
      ArrayAggregate(array, Literal(0), LambdaFunction(acc1 + e5, Seq(acc1, e5)),
        LambdaFunction(acc2, Seq(acc2))) -> 3,
      MapFilter(map, LambdaFunction(mk < mv, Seq(mk, mv))) -> create_map(1 -> 2, 3 -> 4),
      ZipWith(array, array, LambdaFunction(z1 + z2, Seq(z1, z2))) -> Seq(2, 4)
    ).foreach { case (expr, expected) =>
      checkEvaluation(expr, expected)
      val code = expr.genCode(new CodegenContext).code.toString
      assert(!code.contains("lambdaName"))
    }
  }
}

case class CodegenFallbackExpr(child: Expression) extends UnaryExpression with CodegenFallback {
  override def nullable: Boolean = child.nullable
  override def dataType: DataType = child.dataType
  override lazy val resolved = child.resolved
  override def eval(input: InternalRow): Any = child.eval(input)
  override protected def withNewChildInternal(newChild: Expression): CodegenFallbackExpr =
    copy(child = newChild)
}

/** Returns the value of `child` in a row that every evaluation reuses. */
case class ReusedRowExpr(child: Expression) extends UnaryExpression with CodegenFallback {
  private lazy val row = new GenericInternalRow(1)
  override def nullable: Boolean = false
  override def dataType: DataType = new StructType().add("value", child.dataType, child.nullable)
  override def eval(input: InternalRow): Any = {
    row.update(0, child.eval(input))
    row
  }
  override protected def withNewChildInternal(newChild: Expression): ReusedRowExpr =
    copy(child = newChild)
}

case class CountingBooleanExpr(child: Expression) extends UnaryExpression with CodegenFallback {
  override def nullable: Boolean = false
  override def dataType: DataType = BooleanType
  override def eval(input: InternalRow): Any = {
    CountingBooleanExpr.recordEval()
    child.eval(input).asInstanceOf[Boolean]
  }
  override protected def withNewChildInternal(newChild: Expression): CountingBooleanExpr =
    copy(child = newChild)
}

object CountingBooleanExpr {
  private val counter = new java.util.concurrent.atomic.AtomicInteger(0)

  def recordEval(): Unit = counter.incrementAndGet()
  def reset(): Unit = counter.set(0)
  def value: Int = counter.get()
}
