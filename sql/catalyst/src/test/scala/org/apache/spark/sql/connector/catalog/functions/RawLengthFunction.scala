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
import org.apache.spark.sql.types.{DataType, IntegerType, StringType}

/**
 * A partition transform that keys a `UTF8_LCASE` string on the number of bytes it is stored in,
 * and NULL for NULL. So it can map two values that are equal under the collation to different
 * keys, as a transform of the stored bytes can, while Spark can evaluate it over such a column,
 * since it declares that collation as its input type.
 *
 * A [[SimpleFunction]] in catalyst's test sources, like [[SignBitFunction]], so that
 * `InMemoryBaseTable` can compute its partition keys by calling `produceResult` here.
 */
object RawLengthFunction extends SimpleFunction with ScalarFunction[Integer] {
  override def inputTypes(): Array[DataType] = Array(StringType("UTF8_LCASE"))
  override def resultType(): DataType = IntegerType
  override def name(): String = "raw_length"
  override def canonicalName(): String = name()
  override def description(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): Integer =
    if (input.isNullAt(0)) null else input.getUTF8String(0).numBytes()
}
