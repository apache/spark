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
import org.apache.spark.unsafe.types.UTF8String

class JsonFiltersSuite extends StructFiltersSuite {
  override def createFilters(filters: Seq[sources.Filter], schema: StructType): StructFilters = {
    new JsonFilters(filters, schema)
  }

  test("SPARK-63431: a field set again is checked again") {
    val schema = StructType.fromDDL("i INTEGER, s STRING")
    val jsonFilters = new JsonFilters(
      Seq(sources.Or(sources.EqualTo("i", 2), sources.EqualTo("s", "b"))), schema)
    jsonFilters.reset()
    val row = new GenericInternalRow(Array[Any](1, null))
    assert(!jsonFilters.skipRow(row, 0))
    // A duplicate key does not make the predicate applicable before `s` is set.
    assert(!jsonFilters.skipRow(row, 0))
    assert(!jsonFilters.skipRow(row))
    row.update(1, UTF8String.fromString("a"))
    assert(jsonFilters.skipRow(row, 1))
    row.update(1, UTF8String.fromString("b"))
    assert(!jsonFilters.skipRow(row, 1))
    assert(!jsonFilters.skipRow(row))
    row.update(1, UTF8String.fromString("a"))
    assert(jsonFilters.skipRow(row))
    assert(jsonFilters.isReferenced(0) && jsonFilters.isReferenced(1))
    jsonFilters.reset()
    assert(!jsonFilters.skipRow(row))
  }
}
