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

package org.apache.spark.sql.execution

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, ExpressionEvalHelper}
import org.apache.spark.sql.types.{DataType, DoubleType, IntegerType, LongType, StringType, StructType}

class CoGroupedIteratorSuite extends SparkFunSuite with ExpressionEvalHelper {

  /**
   * Cogroups rows of one column, `leftKey` on the left side and `rightKey` on the right, each
   * given sorted, and returns each group's key, rendered by `render`, and the number of rows of
   * each side.
   */
  private def cogroup(
      leftKey: AttributeReference,
      leftValues: Seq[Any],
      rightKey: AttributeReference,
      rightValues: Seq[Any],
      render: InternalRow => String): Seq[(String, Int, Int)] = {
    def grouped(key: AttributeReference, values: Seq[Any]) =
      GroupedIterator(values.map(create_row(_)).iterator, Seq(key), Seq(key))
    new CoGroupedIterator(
      grouped(leftKey, leftValues), grouped(rightKey, rightValues), Seq(leftKey), Seq(rightKey))
      .map { case (key, l, r) => (render(key), l.size, r.size) }
      .toSeq
  }

  private def renderKey(dataType: DataType)(key: InternalRow): String =
    String.valueOf(key.get(0, dataType))

  test("basic") {
    val leftInput = Seq(create_row(1, "a"), create_row(1, "b"), create_row(2, "c")).iterator
    val rightInput = Seq(create_row(1, 2L), create_row(2, 3L), create_row(3, 4L)).iterator
    val leftGrouped = GroupedIterator(leftInput, Seq($"i".int.at(0)),
      Seq($"i".int, $"s".string))
    val rightGrouped = GroupedIterator(rightInput, Seq($"i".int.at(0)),
      Seq($"i".int, $"l".long))
    val cogrouped = new CoGroupedIterator(leftGrouped, rightGrouped, Seq($"i".int), Seq($"i".int))

    val result = cogrouped.map {
      case (key, leftData, rightData) =>
        assert(key.numFields == 1)
        (key.getInt(0), leftData.toSeq, rightData.toSeq)
    }.toSeq
    assert(result ==
      (1,
        Seq(create_row(1, "a"), create_row(1, "b")),
        Seq(create_row(1, 2L))) ::
      (2,
        Seq(create_row(2, "c")),
        Seq(create_row(2, 3L))) ::
      (3,
        Seq.empty,
        Seq(create_row(3, 4L))) ::
      Nil
    )
  }

  test("SPARK-11393: respect the fact that GroupedIterator.hasNext is not idempotent") {
    val leftInput = Seq(create_row(2, "a")).iterator
    val rightInput = Seq(create_row(1, 2L)).iterator
    val leftGrouped = GroupedIterator(leftInput, Seq($"i".int.at(0)),
      Seq($"i".int, $"s".string))
    val rightGrouped = GroupedIterator(rightInput, Seq($"i".int.at(0)), Seq($"i".int, $"l".long))
    val cogrouped = new CoGroupedIterator(leftGrouped, rightGrouped, Seq($"i".int), Seq($"i".int))

    val result = cogrouped.map {
      case (key, leftData, rightData) =>
        assert(key.numFields == 1)
        (key.getInt(0), leftData.toSeq, rightData.toSeq)
    }.toSeq

    assert(result ==
      (1,
        Seq.empty,
        Seq(create_row(1, 2L))) ::
      (2,
        Seq(create_row(2, "a")),
        Seq.empty) ::
      Nil
    )
  }

  test("SPARK-63078: pair keys that are equal although their bytes differ") {
    val double = AttributeReference("k", DoubleType)()
    assert(cogroup(double, Seq(0.0, 1.0), double.newInstance(), Seq(-0.0, 1.0),
      renderKey(DoubleType)) == Seq(("0.0", 1, 1), ("1.0", 1, 1)))

    val lcase = StringType("UTF8_LCASE")
    val string = AttributeReference("k", lcase)()
    assert(cogroup(string, Seq("A", "b"), string.newInstance(), Seq("a", "b"),
      renderKey(lcase)) == Seq(("A", 1, 1), ("b", 1, 1)))
  }

  test("SPARK-63078: a NULL key of the right side under a non-nullable key of the left side") {
    val left = AttributeReference("k", LongType, nullable = false)()
    val right = AttributeReference("k", LongType, nullable = true)()
    // Without the nullability of the right side, the NULL key would compare equal to 0.
    assert(cogroup(left, Seq(0L, 1L, 2L), right, Seq(null, 0L, 1L, 2L), renderKey(LongType)) ==
      Seq(("null", 0, 1), ("0", 1, 1), ("1", 1, 1), ("2", 1, 1)))
    assert(cogroup(right, Seq(null, 0L, 1L, 2L), left, Seq(0L, 1L, 2L), renderKey(LongType)) ==
      Seq(("null", 1, 0), ("0", 1, 1), ("1", 1, 1), ("2", 1, 1)))
    // Read as 0, the NULL key would sort after the negative keys of the left side, and split
    // their groups in two.
    assert(cogroup(left, Seq(-2L, -1L), right, Seq(null, -2L, -1L), renderKey(LongType)) ==
      Seq(("null", 0, 1), ("-2", 1, 1), ("-1", 1, 1)))
  }

  test("SPARK-63078: a NULL string key of the right side under a non-nullable key of the left") {
    val left = AttributeReference("k", StringType, nullable = false)()
    val right = AttributeReference("k", StringType)()
    // Without the nullability of the right side, the ordering would fail on the NULL key.
    assert(cogroup(left, Seq("a", "b"), right, Seq(null, "a"), renderKey(StringType)) ==
      Seq(("null", 0, 1), ("a", 1, 1), ("b", 1, 0)))
  }

  test("SPARK-63078: pair struct keys that are equal although their bytes differ") {
    // The struct field names differ, which does not change how the keys are stored.
    val left = AttributeReference("k", new StructType().add("a", DoubleType))()
    val right = AttributeReference("k", new StructType().add("b", DoubleType))()
    def render(key: InternalRow): String = s"{${key.getStruct(0, 1).getDouble(0)}}"
    assert(cogroup(left, Seq(Row(0.0), Row(1.0)), right, Seq(Row(-0.0), Row(1.0)), render) ==
      Seq(("{0.0}", 1, 1), ("{1.0}", 1, 1)))
  }

  test("SPARK-63078: pair struct keys whose field nullability differs") {
    val left = AttributeReference("k", new StructType().add("a", DoubleType, nullable = false))()
    val right = AttributeReference("k", new StructType().add("a", DoubleType))()
    def render(key: InternalRow): String = s"{${key.getStruct(0, 1).getDouble(0)}}"
    assert(cogroup(left, Seq(Row(0.0), Row(1.0)), right, Seq(Row(-0.0), Row(1.0)), render) ==
      Seq(("{0.0}", 1, 1), ("{1.0}", 1, 1)))
  }

  test("SPARK-63078: a NULL struct key of the right side under a non-nullable key of the left") {
    val struct = new StructType().add("a", LongType)
    val left = AttributeReference("k", struct, nullable = false)()
    val right = AttributeReference("k", struct)()
    def render(key: InternalRow): String =
      if (key.isNullAt(0)) "null" else s"{${key.getStruct(0, 1).getLong(0)}}"
    assert(cogroup(left, Seq(Row(0L)), right, Seq(null, Row(0L)), render) ==
      Seq(("null", 0, 1), ("{0}", 1, 1)))
  }

  test("SPARK-63078: keys of different numbers of columns are not alike") {
    val a = AttributeReference("a", LongType)()
    val b = AttributeReference("b", LongType)()
    assert(!CoGroupedIterator.keysAlike(Seq(a), Seq(a, b)))
    assert(CoGroupedIterator.keyAttributes(Seq(a, b), Seq(a)) == Seq(a, b))
  }

  test("SPARK-63078: do not pair keys of other types that the ordering misreads as equal") {
    // The ordering over the left side's INT reads the lower 32 bits of the right side's BIGINT,
    // which are 0 for 2^32. SPARK-60782 is about such keys; they must not be paired.
    val left = AttributeReference("k", IntegerType, nullable = false)()
    val right = AttributeReference("k", LongType, nullable = false)()
    intercept[AssertionError] {
      cogroup(left, Seq(0), right, Seq(1L << 32), renderKey(IntegerType))
    }
  }
}
