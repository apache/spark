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

import org.apache.spark.{SparkArrayIndexOutOfBoundsException, SparkFunSuite, SparkRuntimeException}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.AssignPaths.{FieldStep, IndexStep, KeyStep, Step}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.array.ByteArrayMethods

class AssignPathsSuite extends SparkFunSuite with ExpressionEvalHelper {

  private val mapType = MapType(StringType, IntegerType)
  private val arrayType = ArrayType(IntegerType)
  private val structType = new StructType().add("a", IntegerType).add("b", IntegerType)

  private def key(k: String): Step = KeyStep(Literal(k))
  private def index(i: Long): Step = IndexStep(Literal(i), "arr")

  private def assign(
      container: Expression, targets: (Seq[Step], Option[Expression])*): AssignPaths =
    AssignPaths(container, targets, Seq("c"))

  private def value(v: Any): Option[Expression] = Some(Literal(v))

  test("assign struct fields") {
    val struct = Literal.create(InternalRow(1, 2), structType)
    checkEvaluation(assign(struct, Seq(FieldStep(1)) -> value(5)), InternalRow(1, 5))
    checkEvaluation(
      assign(Literal.create(null, structType), Seq(FieldStep(1)) -> value(5)),
      InternalRow(null, 5))
  }

  test("assign map values") {
    val map = Literal.create(Map("x" -> 1, "y" -> 2), mapType)
    checkEvaluation(
      assign(map, Seq(key("y")) -> value(5), Seq(key("z")) -> value(6)),
      Map("x" -> 1, "y" -> 5, "z" -> 6))
    checkEvaluation(
      assign(Literal.create(null, mapType), Seq(key("x")) -> value(1)), Map("x" -> 1))
  }

  test("an existing map key keeps its spelling") {
    val keyType = StringType("UTF8_LCASE")
    val map = Literal.create(Map("x" -> 1), MapType(keyType, IntegerType))
    checkEvaluation(
      assign(map, Seq(KeyStep(Literal.create("X", keyType))) -> value(5)), Map("x" -> 5))
  }

  test("floating point map keys") {
    val doubleMapType = MapType(DoubleType, IntegerType)
    val map = Literal.create(Map(0.0d -> 1, Double.NaN -> 2), doubleMapType)
    checkEvaluation(
      MapValues(assign(map,
        Seq(KeyStep(Literal(-0.0d))) -> value(5),
        Seq(KeyStep(Literal(Double.NaN))) -> value(6))),
      Seq(5, 6))
    // A new key is normalized.
    val added = assign(
      Literal.create(null, doubleMapType), Seq(KeyStep(Literal(-0.0d))) -> value(1))
    checkEvaluation(Cast(MapKeys(added), ArrayType(StringType)), Seq("0.0"))
  }

  test("remove map keys") {
    val map = Literal.create(Map("x" -> 1, "y" -> 2), mapType)
    checkEvaluation(assign(map, Seq(key("x")) -> None), Map("y" -> 2))
    checkEvaluation(assign(map, Seq(key("z")) -> None), Map("x" -> 1, "y" -> 2))
    checkEvaluation(assign(Literal.create(null, mapType), Seq(key("x")) -> None), null)
  }

  test("removing a map key does not create its containers") {
    val arrayOfMaps = ArrayType(mapType)
    val array = Literal.create(Seq(Map("x" -> 1)), arrayOfMaps)
    checkEvaluation(assign(array, Seq(index(0), key("x")) -> None), Seq(Map.empty[String, Int]))
    checkEvaluation(assign(array, Seq(index(3), key("x")) -> None), Seq(Map("x" -> 1)))

    val mapOfMaps = Literal.create(Map("m" -> Map("x" -> 1)), MapType(StringType, mapType))
    checkEvaluation(
      assign(mapOfMaps, Seq(key("n"), key("x")) -> None), Map("m" -> Map("x" -> 1)))
  }

  test("assign array elements") {
    val array = Literal.create(Seq(1, 2), arrayType)
    checkEvaluation(assign(array, Seq(index(1)) -> value(5)), Seq(1, 5))
    checkEvaluation(assign(array, Seq(index(4)) -> value(5)), Seq(1, 2, null, null, 5))
    checkEvaluation(assign(Literal.create(null, arrayType), Seq(index(1)) -> value(5)),
      Seq(null, 5))
  }

  test("assign NULL and negative values") {
    val array = Literal.create(Seq(1, 2), arrayType)
    checkEvaluation(
      assign(array,
        Seq(index(0)) -> value(-1),
        Seq(index(1)) -> Some(Literal.create(null, IntegerType))),
      Seq(-1, null))
    checkEvaluation(
      assign(Literal.create(Map(-1L -> -1.5d), MapType(LongType, DoubleType)),
        Seq(KeyStep(Literal(-1L))) -> value(-2.5d)),
      Map(-1L -> -2.5d))
  }

  test("assign several parts below one container") {
    val dataType = new StructType()
      .add("m", MapType(StringType, structType))
      .add("arr", arrayType)
    checkEvaluation(
      assign(Literal.create(null, dataType),
        Seq(FieldStep(0), key("k"), FieldStep(0)) -> value(1),
        Seq(FieldStep(1), index(1)) -> value(3),
        Seq(FieldStep(0), key("k"), FieldStep(1)) -> value(2)),
      Row(Map("k" -> Row(1, 2)), Seq(null, 3)))
  }

  test("subscripts and containers that are not constant") {
    val row = InternalRow.fromSeq(Seq(
      Literal.create(Map("x" -> 1), mapType).value,
      Literal("x").value,
      Literal.create(Seq(1, 2), arrayType).value,
      1L,
      7))
    val newValue = BoundReference(4, IntegerType, nullable = true)
    checkEvaluation(
      assign(BoundReference(0, mapType, nullable = true),
        Seq(KeyStep(BoundReference(1, StringType, nullable = true))) -> Some(newValue)),
      Map("x" -> 7), row)
    checkEvaluation(
      assign(BoundReference(2, arrayType, nullable = true),
        Seq(IndexStep(BoundReference(3, LongType, nullable = true), "arr")) -> Some(newValue)),
      Seq(1, 7), row)
  }

  test("many operands are split into functions") {
    val targets = (0 until 2000).map { i =>
      Seq(index(i)) -> Option[Expression](BoundReference(0, IntegerType, nullable = true))
    }
    checkEvaluation(
      assign(Literal.create(null, arrayType), targets: _*), Seq.fill(2000)(3), InternalRow(3))
  }

  test("invalid subscripts") {
    val array = Literal.create(Seq(1, 2, 3), arrayType)
    val map = Literal.create(Map("x" -> 1), mapType)
    checkErrorInExpression[SparkRuntimeException](
      assign(array, Seq(IndexStep(Literal.create(null, LongType), "s.arr")) -> value(1)),
      "NULL_ARRAY_INDEX",
      Map("arrayTarget" -> "s.arr"))
    checkErrorInExpression[SparkArrayIndexOutOfBoundsException](
      assign(array, Seq(index(-1)) -> value(1)),
      "INVALID_ARRAY_INDEX",
      Map("indexValue" -> "-1", "arraySize" -> "3"))
    checkErrorInExpression[SparkRuntimeException](
      assign(array, Seq(index(Long.MaxValue)) -> value(1)),
      "COLLECTION_SIZE_LIMIT_EXCEEDED.ASSIGNMENT",
      Map(
        "numberOfElements" -> "9223372036854775808",
        "maxRoundedArrayLength" -> ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH.toString))
    Seq(map, Literal.create(null, mapType)).foreach { container =>
      Seq(value(1), None).foreach { newValue =>
        checkErrorInExpression[SparkRuntimeException](
          assign(container, Seq(KeyStep(Literal.create(null, StringType))) -> newValue),
          "NULL_MAP_KEY")
      }
    }
  }

  test("NULL in a position that is NOT NULL") {
    def checkNotNull(e: Expression, path: String*): Unit =
      checkErrorInExpression[SparkRuntimeException](
        e, "NOT_NULL_ASSERT_VIOLATION", Map("walkedTypePath" -> path.mkString("\n", "\n", "\n")))

    val noNulls = ArrayType(IntegerType, containsNull = false)
    val array = Literal.create(Seq(1), noNulls)
    checkEvaluation(assign(array, Seq(index(1)) -> value(2)), Seq(1, 2))
    checkNotNull(assign(array, Seq(index(2)) -> value(2)), "c", "element")

    val struct = new StructType().add("a", IntegerType, nullable = false).add("b", IntegerType)
    checkNotNull(
      assign(Literal.create(null, struct), Seq(FieldStep(1)) -> value(2)), "c", "a")
    checkNotNull(
      assign(
        Literal.create(Map("x" -> 1), MapType(StringType, IntegerType, valueContainsNull = false)),
        Seq(key("x")) -> Some(Literal.create(null, IntegerType))),
      "c", "value")
  }

  test("nullability, foldability and SQL text") {
    val map = BoundReference(0, mapType, nullable = true)
    assert(!assign(map, Seq(key("x")) -> value(1)).nullable)
    assert(assign(map, Seq(key("x")) -> None).nullable)
    assert(!assign(map, Seq(key("x")) -> value(1)).foldable)

    val constant = assign(
      Literal.create(null, mapType), Seq(key("x")) -> value(1), Seq(key("y")) -> None)
    assert(constant.foldable)
    assert(constant.sql ==
      "assign_paths(NULL, ['x'] := 1, ['y'] := UNSET)")
  }
}
