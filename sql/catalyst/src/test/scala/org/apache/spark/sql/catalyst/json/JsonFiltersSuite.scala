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

package org.apache.spark.sql.catalyst.json

import org.apache.spark.sql.catalyst.{StructFilters, StructFiltersSuite}
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.sources
import org.apache.spark.sql.types.StructType

class JsonFiltersSuite extends StructFiltersSuite {
  override def createFilters(filters: Seq[sources.Filter], schema: StructType): StructFilters = {
    new JsonFilters(filters, schema)
  }

  test("skipRow counts a repeated field only once per row") {
    val jsonFilters = new JsonFilters(Seq(sources.EqualTo("i", 1)), StructType.fromDDL("i INT"))
    val row = new GenericInternalRow(1)
    // {"i": 1, "i": 1, "i": 0}
    jsonFilters.reset()
    row.update(0, 1)
    assert(!jsonFilters.skipRow(row, 0))
    assert(!jsonFilters.skipRow(row, 0))
    // The predicate is not evaluated again for a repeated field.
    row.update(0, 0)
    assert(!jsonFilters.skipRow(row, 0))
    // The next row counts the field again, and applies the predicate to it.
    jsonFilters.reset()
    assert(jsonFilters.skipRow(row, 0))
  }

  test("a repeated field does not complete a predicate over several fields") {
    val jsonFilters = new JsonFilters(
      Seq(sources.Or(sources.EqualTo("a", 5), sources.EqualTo("b", 2))),
      StructType.fromDDL("a INT, b INT"))
    val row = new GenericInternalRow(2)
    // {"a": 1, "a": 1, "b": 2}: the predicate must not be applied before `b` is set,
    // otherwise it rejects the row because of `b` = null.
    jsonFilters.reset()
    row.update(0, 1)
    assert(!jsonFilters.skipRow(row, 0))
    assert(!jsonFilters.skipRow(row, 0))
    row.update(1, 2)
    assert(!jsonFilters.skipRow(row, 1))
    // {"a": 1, "a": 1, "b": 3, "a": 5}: the predicate is not applied once `b` is set because
    // `a` has been repeated, and a later `a` satisfies the predicate.
    jsonFilters.reset()
    row.setNullAt(1)
    row.update(0, 1)
    assert(!jsonFilters.skipRow(row, 0))
    assert(!jsonFilters.skipRow(row, 0))
    row.update(1, 3)
    assert(!jsonFilters.skipRow(row, 1))
    row.update(0, 5)
    assert(!jsonFilters.skipRow(row, 0))
    // {"a": 1, "b": 3}: without a repeated field, the predicate is applied once `b` is set.
    jsonFilters.reset()
    row.setNullAt(1)
    row.update(0, 1)
    assert(!jsonFilters.skipRow(row, 0))
    row.update(1, 3)
    assert(jsonFilters.skipRow(row, 1))
  }

  test("only a repeated field that a predicate refers to stops applying predicates") {
    val jsonFilters = new JsonFilters(
      Seq(sources.IsNotNull("a"), sources.EqualTo("id", 1)),
      StructType.fromDDL("a INT, c INT, id INT"))
    val row = new GenericInternalRow(3)
    // {"c": 1, "c": 2, "id": 0}: no predicate refers to `c`, so `id` = 1 is applied.
    jsonFilters.reset()
    row.update(1, 1)
    assert(!jsonFilters.skipRow(row, 1))
    row.update(1, 2)
    assert(!jsonFilters.skipRow(row, 1))
    row.update(2, 0)
    assert(jsonFilters.skipRow(row, 2))
    // {"a": 1, "a": 2, "id": 0, "id": 1}: the repeat of `a` stops applying all predicates,
    // including `id` = 1.
    jsonFilters.reset()
    row.setNullAt(1)
    row.setNullAt(2)
    row.update(0, 1)
    assert(!jsonFilters.skipRow(row, 0))
    row.update(0, 2)
    assert(!jsonFilters.skipRow(row, 0))
    row.update(2, 0)
    assert(!jsonFilters.skipRow(row, 2))
    row.update(2, 1)
    assert(!jsonFilters.skipRow(row, 2))
    // {"a": 1, "id": 0}: the next row applies the predicates again.
    jsonFilters.reset()
    row.setNullAt(2)
    row.update(0, 1)
    assert(!jsonFilters.skipRow(row, 0))
    row.update(2, 0)
    assert(jsonFilters.skipRow(row, 2))
  }

  test("a repeated field does not count a filter without references again") {
    val jsonFilters = new JsonFilters(Seq(sources.AlwaysTrue), StructType.fromDDL("a INT, b INT"))
    val row = new GenericInternalRow(2)
    // {"a": 1, "a": 1, "b": 2}: a filter that refers to no column is in the group of every field,
    // so the repeat of `a` does not count it again, and stops applying predicates for the rest of
    // the row.
    jsonFilters.reset()
    row.update(0, 1)
    assert(!jsonFilters.skipRow(row, 0))
    assert(!jsonFilters.skipRow(row, 0))
    row.update(1, 2)
    assert(!jsonFilters.skipRow(row, 1))
    // {"a": 3}: the next row counts the field again.
    jsonFilters.reset()
    row.setNullAt(1)
    row.update(0, 3)
    assert(!jsonFilters.skipRow(row, 0))
  }
}
