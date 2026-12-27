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
 * `plain_tag(col)`: `col` as a `VARIANT` JSON number, a partition transform whose result type the
 * ordering of the reported partition keys cannot compare.
 *
 * In catalyst's test sources, like [[FlipLowBitFunction]], so that `InMemoryBaseTable` computes its
 * partition keys by calling `produceResult` here.
 */
object PlainTagFunction extends SimpleFunction with ScalarFunction[VariantVal] {
  override def inputTypes(): Array[DataType] = Array(IntegerType)
  override def resultType(): DataType = VariantType
  override def name(): String = "plain_tag"
  override def canonicalName(): String = name()
  override def description(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): VariantVal = {
    val variant = VariantBuilder.parseJson(input.getInt(0).toString, false)
    new VariantVal(variant.getValue, variant.getMetadata)
  }
}
