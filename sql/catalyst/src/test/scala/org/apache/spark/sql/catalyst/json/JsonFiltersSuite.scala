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
    // The next row counts the field again.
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
    // {"a": 1, "a": 1, "b": 3}: the predicate is applied once `b` is set.
    jsonFilters.reset()
    row.setNullAt(1)
    assert(!jsonFilters.skipRow(row, 0))
    assert(!jsonFilters.skipRow(row, 0))
    row.update(1, 3)
    assert(jsonFilters.skipRow(row, 1))
  }
}
