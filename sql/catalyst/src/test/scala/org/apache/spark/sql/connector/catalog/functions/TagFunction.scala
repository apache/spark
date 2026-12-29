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
import org.apache.spark.sql.types.{DataType, IntegerType, VariantType}
import org.apache.spark.types.variant.VariantBuilder
import org.apache.spark.unsafe.types.VariantVal

/**
 * `tag(col, n)`: `col` as a `VARIANT` JSON number, a partition transform with a literal parameter
 * whose result type Spark cannot sort. `n` is ignored. [[PlainTagFunction]] is the same without
 * the parameter.
 *
 * In catalyst's test sources, like [[FlipLowBitFunction]], so that `InMemoryBaseTable` computes its
 * partition keys by calling `produceResult` here.
 */
object TagFunction extends SimpleFunction with ScalarFunction[VariantVal] {
  override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
  override def resultType(): DataType = VariantType
  override def name(): String = "tag"
  override def canonicalName(): String = name()
  override def description(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): VariantVal = TagFunction.of(input.getInt(0))

  /** `value` as a `VARIANT` JSON number. */
  def of(value: Int): VariantVal = {
    val variant = VariantBuilder.parseJson(value.toString, false)
    new VariantVal(variant.getValue, variant.getMetadata)
  }
}

/** `plain_tag(col)`: [[TagFunction]] without its literal parameter. */
object PlainTagFunction extends SimpleFunction with ScalarFunction[VariantVal] {
  override def inputTypes(): Array[DataType] = Array(IntegerType)
  override def resultType(): DataType = VariantType
  override def name(): String = "plain_tag"
  override def canonicalName(): String = name()
  override def description(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): VariantVal = TagFunction.of(input.getInt(0))
}
