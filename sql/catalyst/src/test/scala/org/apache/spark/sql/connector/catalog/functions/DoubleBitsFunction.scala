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

package org.apache.spark.sql.connector.catalog.functions

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.encoders.ExamplePointUDT
import org.apache.spark.sql.types.{DataType, DoubleType, IntegerType, LongType}

/**
 * `double_bits(col, n)`: the raw bits of a `DOUBLE`, a partition transform with a literal
 * parameter that tells `0.0` from `-0.0`, which Spark finds equal. `n` is ignored.
 *
 * In catalyst's test sources, like [[FlipLowBitFunction]], so that `InMemoryBaseTable` computes its
 * partition keys by calling `produceResult` here.
 */
object DoubleBitsFunction extends SimpleFunction with ScalarFunction[Long] {
  override def inputTypes(): Array[DataType] = Array(DoubleType, IntegerType)
  override def resultType(): DataType = LongType
  override def name(): String = "double_bits"
  override def canonicalName(): String = name()
  override def description(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): Long =
    java.lang.Double.doubleToRawLongBits(input.getDouble(0))
}

/**
 * `point_bits(col, n)`: [[DoubleBitsFunction]] over the x of an [[ExamplePointUDT]] point, whose
 * values are stored as an array of two `DOUBLE`s. `n` is ignored.
 */
object PointBitsFunction extends SimpleFunction with ScalarFunction[Long] {
  override def inputTypes(): Array[DataType] = Array(new ExamplePointUDT, IntegerType)
  override def resultType(): DataType = LongType
  override def name(): String = "point_bits"
  override def canonicalName(): String = name()
  override def description(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): Long =
    java.lang.Double.doubleToRawLongBits(input.getArray(0).getDouble(0))
}
