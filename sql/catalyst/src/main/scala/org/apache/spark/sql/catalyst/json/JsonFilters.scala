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
 *    field according to the schema.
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
 * Besides of `StructFilters` assumptions, `JsonFilters` assumes that:
 *   - `skipRow()` can be called for any valid index of the struct fields,
 *      and in any order.
 *   - `skipRow()` can be called more than once for the same index in a row, because a JSON object
 *     can repeat a key. The reference counters assume that each field is counted once per row,
 *     so only the first call per index and row follows the steps 3.1-3.4, and a later call
 *     returns `false`. If a predicate refers to the field of such a later call, every call
 *     returns `false` without the steps 3.1-3.4 for the rest of the row (until `reset()`), and
 *     the pushed down filters that are applied again after the scan decide on the last values.
 *     A repeated field that no predicate refers to changes nothing. With a pushed down filter that
 *     refers to no column, such as `AlwaysTrue`, every field counts as a field that a predicate
 *     refers to. Such a filter is put in the group of every field, unless another pushed down
 *     filter refers to every field of the schema: then only one of the two is kept, in the group
 *     of every field (see the TODO in `predicates`).
 *   - After `skipRow()` returns `true`, the internal state of `JsonFilters` can be inconsistent,
 *     so, `skipRow()` must not be called for the current row anymore without `reset()`.
 *
 * Known limitation: when a predicate is applied and returns `false`, the parser skips the rest of
 * the row, so a later occurrence of one of the predicate's keys cannot change the outcome,
 * although without the filter pushdown the last value wins and could satisfy the predicate.
 * For example, the pushed down filter `id = 1` skips the record `{"id": 0, "id": 1}`.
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
    // TODO: A pushed down filter that refers to no column, such as the `AlwaysTrue` that a boolean
    // scalar subquery can become on the V1 JSON scan, is put in the group of every field below as
    // one predicate with one reference. So a true one drives its reference counter below zero at
    // the second distinct field that skipRow() counts in a row, which needs no repeated key, and
    // fails the assertion in skipRow(). The parser then treats the row as malformed, and on the
    // partial-result path the AssertionError fails the task. If another pushed down filter refers
    // to every field of the schema, `withLiterals`, which is keyed by the set of references, keeps
    // only one of the two predicates, depending on the iteration order of the map, and skipRow()
    // does not apply the other one (Spark still applies both after the scan); the assertion then
    // fails only if the filter without references is the one kept.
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

  // The state below tracks the repeated fields of a row for `skipRow()`, see the class comment.
  // The id of the current row, incremented by `reset()`.
  private var currentRowId: Long = 1L
  // The i-th element is the id of the last row in which `skipRow()` has counted the i-th field,
  // or 0 if it has never done so. `skipRow()` counts only fields that a predicate refers to.
  // As `reset()` increments the id of the current row, it does not need to clear the array.
  private val lastRowIdOfField = new Array[Long](schema.length)
  // Whether `skipRow()` has been called again in the current row for a field that a predicate
  // refers to. `reset()` clears it.
  private var filteredFieldRepeated: Boolean = false

  /**
   * Applies predicates (compiled filters) associated with the row field value
   * at the position `index` only if other predicates dependencies are already
   * set in the given row. A call for a field that no predicate refers to returns `false` at once,
   * and so do the calls that the class comment describes for a repeated JSON key.
   *
   * Note: If the function returns `true`, `refCount` of some predicates can be not decremented.
   *
   * @param row The row with fully or partially set values.
   * @param index The index of already set value.
   * @return `true` if at least one of applicable predicates (all dependent row values are set)
   *         return `false`. It returns `false` if all predicates return `true`.
   */
  def skipRow(row: InternalRow, index: Int): Boolean = {
    assert(0 <= index && index < schema.fields.length,
      s"The index $index is out of the valid range [0, ${schema.fields.length}). " +
      s"It must point out to a field of the schema: ${schema.catalogString}.")
    var skip = false
    if (!filteredFieldRepeated && predicates(index).nonEmpty) {
      if (lastRowIdOfField(index) != currentRowId) {
        lastRowIdOfField(index) = currentRowId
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
   * Reset states of all predicates by re-initializing reference counters, and start a new row
   * for the tracking of repeated fields in `skipRow()`.
   */
  override def reset(): Unit = {
    predicates.foreach(_.foreach(_.reset()))
    currentRowId += 1
    filteredFieldRepeated = false
  }
}
