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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, SortOrder}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateOrdering
import org.apache.spark.sql.types.DataType

/**
 * Iterates over [[GroupedIterator]]s and returns the cogrouped data, i.e. each record is a
 * grouping key with its associated values from all [[GroupedIterator]]s.
 * Note: we assume the output of each [[GroupedIterator]] is ordered by the grouping key.
 *
 * @param leftGroup the grouping attributes of the left side
 * @param rightGroup the grouping attributes of the right side
 */
class CoGroupedIterator(
    left: Iterator[(InternalRow, Iterator[InternalRow])],
    right: Iterator[(InternalRow, Iterator[InternalRow])],
    leftGroup: Seq[Attribute],
    rightGroup: Seq[Attribute])
  extends Iterator[(InternalRow, Iterator[InternalRow], Iterator[InternalRow])] {

  private val keysAlike = CoGroupedIterator.keysAlike(leftGroup, rightGroup)

  private val keyOrdering = {
    val keyAttributes = CoGroupedIterator.keyAttributes(leftGroup, rightGroup)
    GenerateOrdering.generate(keyAttributes.map(SortOrder(_, Ascending)), keyAttributes)
  }

  private var currentLeftData: (InternalRow, Iterator[InternalRow]) = _
  private var currentRightData: (InternalRow, Iterator[InternalRow]) = _

  override def hasNext: Boolean = {
    if (currentLeftData == null && left.hasNext) {
      currentLeftData = left.next()
    }
    if (currentRightData == null && right.hasNext) {
      currentRightData = right.next()
    }

    currentLeftData != null || currentRightData != null
  }

  override def next(): (InternalRow, Iterator[InternalRow], Iterator[InternalRow]) = {
    assert(hasNext)

    if (currentLeftData.eq(null)) {
      // left is null, right is not null, consume the right data.
      rightOnly()
    } else if (currentRightData.eq(null)) {
      // left is not null, right is null, consume the left data.
      leftOnly()
    } else if (currentLeftData._1 == currentRightData._1) {
      // left and right have the same grouping key, consume both of them.
      both()
    } else {
      val compare = keyOrdering.compare(currentLeftData._1, currentRightData._1)
      if (compare == 0) {
        // The grouping keys are equal although their bytes differ, e.g. 0.0 and -0.0, or two
        // strings that are equal under their collation. Such keys are in one group on each side,
        // and the shuffle puts them into one partition, as does a storage-partitioned layout, which
        // compares partition keys by an ordering, so consume both of them. This only holds if the
        // keys are alike: otherwise, the ordering misreads the right side's key.
        assert(keysAlike)
        both()
      } else if (compare < 0) {
        // the grouping key of left is smaller, consume the left data.
        leftOnly()
      } else {
        // the grouping key of right is smaller, consume the right data.
        rightOnly()
      }
    }
  }

  private def both(): (InternalRow, Iterator[InternalRow], Iterator[InternalRow]) = {
    val result = (currentLeftData._1, currentLeftData._2, currentRightData._2)
    currentLeftData = null
    currentRightData = null
    result
  }

  private def leftOnly(): (InternalRow, Iterator[InternalRow], Iterator[InternalRow]) = {
    val result = (currentLeftData._1, currentLeftData._2, Iterator.empty)
    currentLeftData = null
    result
  }

  private def rightOnly(): (InternalRow, Iterator[InternalRow], Iterator[InternalRow]) = {
    val result = (currentRightData._1, Iterator.empty, currentRightData._2)
    currentRightData = null
    result
  }
}

object CoGroupedIterator {

  /**
   * Returns whether the grouping keys of the two sides of a cogroup are alike, i.e. their types
   * differ in nothing but nullability and struct field names. Such keys are stored alike, so an
   * ordering generated over either side's attributes can read the keys of both sides, as long as
   * it checks for nulls wherever either side's keys may hold one.
   */
  def keysAlike(leftGroup: Seq[Attribute], rightGroup: Seq[Attribute]): Boolean = {
    leftGroup.length == rightGroup.length && leftGroup.zip(rightGroup).forall { case (l, r) =>
      DataType.equalsStructurally(l.dataType, r.dataType, ignoreNullability = true)
    }
  }

  /**
   * Returns the attributes to compare and read the grouping keys of both sides of a cogroup with:
   * the left side's grouping attributes, made nullable wherever either side's are. The left
   * side's attributes on their own do not suffice: an ordering generated over a non-nullable
   * attribute does not check for nulls. It reads a NULL key of the right side as 0, or, for a key
   * that it reads as an object, such as a string, fails on it. To compare the keys, only the
   * nullability of the attributes themselves matters, as an ordering checks for nulls in struct
   * fields and array elements whatever their types say. A key deserializer still takes the
   * nullability of array elements and map values from the left side's types, which it was
   * resolved against. The nullability has to be merged here rather than in the logical plan,
   * since [[org.apache.spark.sql.catalyst.analysis.UpdateAttributeNullability]] resets the
   * nullability of each side's attributes to that of its child.
   *
   * If the keys are not alike ([[keysAlike]]), returns the left side's grouping attributes.
   */
  def keyAttributes(leftGroup: Seq[Attribute], rightGroup: Seq[Attribute]): Seq[Attribute] = {
    if (keysAlike(leftGroup, rightGroup)) {
      leftGroup.zip(rightGroup).map { case (l, r) => l.withNullability(l.nullable || r.nullable) }
    } else {
      leftGroup
    }
  }
}
