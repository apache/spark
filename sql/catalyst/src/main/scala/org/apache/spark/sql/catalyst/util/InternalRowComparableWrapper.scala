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

package org.apache.spark.sql.catalyst.util

import scala.collection.mutable

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BaseOrdering, Expression, Murmur3HashFunction, RowOrdering}
import org.apache.spark.sql.connector.read.{HasPartitionKey, InputPartition}
import org.apache.spark.sql.types.{DataType, StructField, StructType}
import org.apache.spark.util.NonFateSharingCache

/**
 * Wraps the [[InternalRow]] with the corresponding [[DataType]] to make it comparable with
 * the values in [[InternalRow]].
 * It uses Spark's internal murmur hash to compute hash code from an row, and uses [[RowOrdering]]
 * to perform equality checks.
 *
 * @param dataTypes the data types for the row
 */
class InternalRowComparableWrapper(val row: InternalRow, val dataTypes: Seq[DataType])
  extends Serializable {

  // `structType` and `ordering` cannot cross the wire (the ordering may be generated code), so
  // they are transient and re-derived from the shared caches on first use after deserialization.
  @transient private var _structType: StructType = _
  @transient private var _ordering: BaseOrdering = _

  def structType: StructType = {
    if (_structType == null) {
      _structType = InternalRowComparableWrapper.structTypeCache.get(dataTypes)
    }
    _structType
  }

  def ordering: BaseOrdering = {
    if (_ordering == null) {
      _ordering = InternalRowComparableWrapper.orderingCache.get(dataTypes)
    }
    _ordering
  }

  override def hashCode(): Int = Murmur3HashFunction.hash(
    row,
    structType,
    42L,
    isCollationAware = true,
    // legacyCollationAwareHashing only matters when isCollationAware is false.
    legacyCollationAwareHashing = false).toInt

  override def equals(other: Any): Boolean = {
    if (!other.isInstanceOf[InternalRowComparableWrapper]) {
      return false
    }
    val otherWrapper = other.asInstanceOf[InternalRowComparableWrapper]
    if (!otherWrapper.dataTypes.equals(this.dataTypes)) {
      return false
    }
    ordering.compare(row, otherWrapper.row) == 0
  }
}

object InternalRowComparableWrapper {
  private final val MAX_CACHE_ENTRIES = 1024

  private val orderingCache = {
    val loadFunc = (dataTypes: Seq[DataType]) => {
      RowOrdering.createNaturalAscendingOrdering(dataTypes)
    }
    NonFateSharingCache(loadFunc, MAX_CACHE_ENTRIES)
  }

  private val structTypeCache = {
    val loadFunc = (dataTypes: Seq[DataType]) => {
      StructType(dataTypes.map(t => StructField("f", t)))
    }
    NonFateSharingCache(loadFunc, MAX_CACHE_ENTRIES)
  }

  def apply(
      partition: InputPartition with HasPartitionKey,
      partitionExpression: Seq[Expression]): InternalRowComparableWrapper = {
    new InternalRowComparableWrapper(
      partition.asInstanceOf[HasPartitionKey].partitionKey(), partitionExpression.map(_.dataType))
  }

  def apply(
      partitionRow: InternalRow,
      partitionExpression: Seq[Expression]): InternalRowComparableWrapper = {
    new InternalRowComparableWrapper(partitionRow, partitionExpression.map(_.dataType))
  }

  /**
   * The types a row is compared at, which is the given types with their naming erased: struct field
   * names and every nullability go, and nothing else does.
   */
  private[catalyst] def comparableTypes(dataTypes: Seq[DataType]): Seq[DataType] = {
    val erased = dataTypes.map(t => erasePositionalNames(t.asNullable))
    if (erased == dataTypes) dataTypes else erased
  }

  /**
   * `asNullable` above is the nullability half. This is the naming half: positional field names, so
   * two structs that agree field by field agree here. A field's metadata goes with its name, since
   * nothing that compares or hashes a row reads either. `transformRecursively` stops at the first
   * match, so a nested struct is reached by the recursive call rather than by the walk.
   */
  private def erasePositionalNames(dataType: DataType): DataType =
    dataType.transformRecursively {
      case s: StructType => StructType(s.fields.zipWithIndex.map { case (field, i) =>
        StructField(i.toString, erasePositionalNames(field.dataType))
      })
    }

  def mergePartitions(
      leftPartitioning: Seq[InternalRow],
      rightPartitioning: Seq[InternalRow],
      partitionExpression: Seq[Expression],
      intersect: Boolean = false): Seq[InternalRowComparableWrapper] = {
    val partitionDataTypes = partitionExpression.map(_.dataType)
    val leftPartitionSet = new mutable.HashSet[InternalRowComparableWrapper]
    leftPartitioning
      .map(new InternalRowComparableWrapper(_, partitionDataTypes))
      .foreach(partition => leftPartitionSet.add(partition))
    val rightPartitionSet = new mutable.HashSet[InternalRowComparableWrapper]
    rightPartitioning
      .map(new InternalRowComparableWrapper(_, partitionDataTypes))
      .foreach(partition => rightPartitionSet.add(partition))

    val result = if (intersect) {
      leftPartitionSet.intersect(rightPartitionSet)
    } else {
      leftPartitionSet.union(rightPartitionSet)
    }
    result.toSeq
  }
}
