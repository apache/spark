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

import org.apache.spark.sql.catalyst.{InternalRow, StructFilters}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.sources
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.ArrayImplicits._

/**
 * The class provides API for applying pushed down source filters to rows with
 * a struct schema parsed from JSON records. The class should be used in this way:
 * 1. Before processing of the next row, `JacksonParser` (parser for short) resets the internal
 *    state of `JsonFilters` by calling the `reset()` method.
 * 2. The parser reads JSON fields one-by-one in streaming fashion. It converts an incoming
 *    field value to the desired type from the schema. After that, it sets the value to an instance
 *    of `InternalRow` at the position according to the schema. Order of parsed JSON fields can
 *    be different from the order in the schema.
 * 3. Per every JSON field of the top-level JSON object, the parser calls `skipRow` by passing
 *    an `InternalRow` in which some of fields can be already set, and the position of the JSON
 *    field according to the schema. A JSON object can repeat a key, so `skipRow` can be called
 *    more than once for the same position. Only the first call per position and row counts:
 *    a later call returns `false` without the steps below. If a predicate refers to the field of
 *    such a later call, the row does not satisfy the assumption that each field is set once, so
 *    `skipRow` returns `false` without the steps below for the rest of the row, and the pushed
 *    down filters that are applied again after the scan decide on the last values. A repeated
 *    field that no predicate refers to changes nothing. A pushed down filter that refers to no
 *    column, such as `AlwaysTrue`, is in the group of every field, so with such a filter every
 *    field counts as a field that a predicate refers to.
 *    3.1 `skipRow` finds a group of predicates that refers to this JSON field.
 *    3.2 Per each predicate from the group, `skipRow` decrements its reference counter.
 *    3.2.1 If predicate reference counter becomes 0, it means that all predicate attributes have
 *          been already set in the internal row, and the predicate can be applied to it. `skipRow`
 *          invokes the predicate for the row.
 *    3.3 `skipRow` applies predicates until one of them returns `false`. In that case, the method
 *        returns `true` to the parser.
 *    3.4 If all predicates with zero reference counter return `true`, the final result of
 *        the method is `false` which tells the parser to not skip the row.
 * 4. If the parser gets `true` from `JsonFilters.skipRow`, it must not call the method anymore
 *    for this internal row, and should go the step 1.
 *
 * Known limitation: when a predicate is applied and returns `false`, the parser skips the rest of
 * the row, so a later occurrence of one of the predicate's keys cannot change the outcome,
 * although without the filter pushdown the last value wins and could satisfy the predicate.
 * For example, the pushed down filter `id = 1` skips the record `{"id": 0, "id": 1}`.
 *
 * Besides of `StructFilters` assumptions, `JsonFilters` assumes that:
 *   - `skipRow()` can be called for any valid index of the struct fields,
 *      and in any order.
 *   - `skipRow()` can be called more than once for the same index (a repeated JSON key).
 *     Only the first call per index and row updates the reference counters. After a later call
 *     for a field that a predicate refers to, every call returns `false` without updating
 *     the reference counters or applying predicates, until `reset()`.
 *   - After `skipRow()` returns `true`, the internal state of `JsonFilters` can be inconsistent,
 *     so, `skipRow()` must not be called for the current row anymore without `reset()`.
 *
 * @param pushedFilters The pushed down source filters. The filters should refer to
 *                      the fields of the provided schema.
 * @param schema The required schema of records from datasource files.
 */
class JsonFilters(pushedFilters: Seq[sources.Filter], schema: StructType)
  extends StructFilters(pushedFilters, schema) {

  /**
   * Stateful JSON predicate that keeps track of its dependent references in the
   * current row via `refCount`.
   *
   * @param predicate The predicate compiled from pushed down source filters.
   * @param totalRefs The total amount of all filters references which the predicate
   *                  compiled from.
   */
  case class JsonPredicate(predicate: BasePredicate, totalRefs: Int) {
    // The current number of predicate references in the row that have been not set yet.
    // When `refCount` reaches zero, the predicate has all dependencies are set, and can
    // be applied to the row.
    var refCount: Int = totalRefs

    def reset(): Unit = {
      refCount = totalRefs
    }
  }

  // Predicates compiled from the pushed down filters. The predicates are grouped by their
  // attributes. The i-th group contains predicates that refer to the i-th field of the given
  // schema. A predicates can be placed to many groups if it has many attributes. For example:
  //   schema: i INTEGER, s STRING
  //   filters: IsNotNull("i"), AlwaysTrue, Or(EqualTo("i", 0), StringStartsWith("s", "abc"))
  //   predicates:
  //     0: Array(IsNotNull("i"), AlwaysTrue, Or(EqualTo("i", 0), StringStartsWith("s", "abc")))
  //     1: Array(AlwaysTrue, Or(EqualTo("i", 0), StringStartsWith("s", "abc")))
  private val predicates: Array[Array[JsonPredicate]] = {
    val groupedPredicates = Array.fill(schema.length)(Array.empty[JsonPredicate])
    val groupedByRefSet: Map[Set[String], JsonPredicate] = filters
      // Group filters that have the same set of references. For example:
      //   IsNotNull("i") -> Set("i"), AlwaysTrue -> Set(),
      //   Or(EqualTo("i", 0), StringStartsWith("s", "abc")) -> Set("i", "s")
      // By grouping filters we could avoid tracking their state of references in the
      // current row separately.
      .groupBy(_.references.toSet)
      // Combine all filters from the same group by `And` because all filters should
      // return `true` to do not skip a row. The result is compiled to a predicate.
      .map { case (refSet, refsFilters) =>
        (refSet, JsonPredicate(toPredicate(refsFilters.toImmutableArraySeq), refSet.size))
      }
    // Apply predicates w/o references like `AlwaysTrue` and `AlwaysFalse` to all fields.
    // We cannot set such predicates to a particular position because skipRow() can
    // be invoked for any index due to unpredictable order of JSON fields in JSON records.
    // TODO: The handling of repeated JSON keys in skipRow() covers only pushed down filters that
    // refer to columns. A pushed down filter that refers to no column, such as the `AlwaysTrue`
    // that a boolean scalar subquery can become on the V1 JSON scan, is put in the group of every
    // field with one reference, so a true one can still drive its reference counter below zero
    // at the second field of a row that skipRow() counts, and fail the assertion in skipRow().
    val withLiterals: Map[Set[String], JsonPredicate] = groupedByRefSet.map {
      case (refSet, pred) if refSet.isEmpty =>
        (schema.fields.map(_.name).toSet, pred.copy(totalRefs = 1))
      case others => others
    }
    // Build a map where key is only one field and value is seq of predicates refer to the field
    //   "i" -> Seq(AlwaysTrue, IsNotNull("i"), Or(EqualTo("i", 0), StringStartsWith("s", "abc")))
    //   "s" -> Seq(AlwaysTrue, Or(EqualTo("i", 0), StringStartsWith("s", "abc")))
    val groupedByFields: Map[String, Seq[(String, JsonPredicate)]] = withLiterals.toSeq
      .flatMap { case (refSet, pred) => refSet.map((_, pred)) }
      .groupBy(_._1)
    // Build the final array by converting keys of `groupedByFields` to their
    // indexes in the provided schema.
    groupedByFields.foreach { case (fieldName, fieldPredicates) =>
      val fieldIndex = schema.fieldIndex(fieldName)
      groupedPredicates(fieldIndex) = fieldPredicates.map(_._2).toArray
    }
    groupedPredicates
  }

  // The id of the current record (row), incremented by `reset()`.
  private var currentRecordId: Long = 1L
  // The i-th element is the id of the last record in which `skipRow()` has counted the i-th
  // field, or 0 if it has never done so. It is maintained only for fields that a predicate refers
  // to. Only the first call per field and record counts and updates the reference counters, and
  // `reset()` does not need to clear the array.
  private val lastRecordIdOfField = new Array[Long](schema.length)
  // Becomes `true` when `skipRow()` is called again in the current record for a field that
  // a predicate refers to. From then on, `skipRow()` returns `false` without updating
  // the reference counters or applying predicates, until `reset()`.
  private var filteredFieldRepeated: Boolean = false

  /**
   * Applies predicates (compiled filters) associated with the row field value
   * at the position `index` only if other predicates dependencies are already
   * set in the given row. A call for a field that no predicate refers to returns `false`
   * at once. With a pushed down filter that refers to no column, such as `AlwaysTrue`, every
   * field counts as a field that a predicate refers to. For a field that a predicate refers to,
   * if `skipRow()` has already been called for `index` in the current row (a repeated JSON key),
   * it returns `false` without updating the reference counters, and from then on every call
   * returns `false` without updating the reference counters or applying predicates, until
   * `reset()`.
   *
   * Note: If the function returns `true`, `refCount` of some predicates can be not decremented.
   *
   * @param row The row with fully or partially set values.
   * @param index The index of already set value.
   * @return `true` if at least one of applicable predicates (all dependent row values are set)
   *         return `false`. It returns `false` if all predicates return `true`, if `skipRow()`
   *         has already been called for `index` in the current row, and after such a call for
   *         a field that a predicate refers to.
   */
  def skipRow(row: InternalRow, index: Int): Boolean = {
    assert(0 <= index && index < schema.fields.length,
      s"The index $index is out of the valid range [0, ${schema.fields.length}). " +
      s"It must point out to a field of the schema: ${schema.catalogString}.")
    var skip = false
    if (!filteredFieldRepeated && predicates(index).nonEmpty) {
      if (lastRecordIdOfField(index) != currentRecordId) {
        lastRecordIdOfField(index) = currentRecordId
        for (pred <- predicates(index) if !skip) {
          pred.refCount -= 1
          assert(pred.refCount >= 0,
            s"Predicate reference counter cannot be negative but got ${pred.refCount}.")
          skip = pred.refCount == 0 && !pred.predicate.eval(row)
        }
      } else {
        filteredFieldRepeated = true
      }
    }
    skip
  }

  /**
   * Reset states of all predicates by re-initializing reference counters, and forget
   * the fields that `skipRow()` has counted for the previous row and whether one of them
   * has been passed to `skipRow()` again.
   */
  override def reset(): Unit = {
    predicates.foreach(_.foreach(_.reset()))
    currentRecordId += 1
    filteredFieldRepeated = false
  }
}
