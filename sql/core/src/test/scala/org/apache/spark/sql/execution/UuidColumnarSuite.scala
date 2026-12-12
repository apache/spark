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

import java.util.UUID

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.util.UuidUtils
import org.apache.spark.sql.execution.vectorized.{OffHeapColumnVector, OnHeapColumnVector, WritableColumnVector}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StructType, UuidType}

class UuidColumnarSuite extends SparkFunSuite with SQLHelper {
  test("UUID row-to-columnar conversion preserves bytes, nulls and growth") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val constructors: Seq[() => WritableColumnVector] = Seq(
        () => new OnHeapColumnVector(1, UuidType),
        () => new OffHeapColumnVector(1, UuidType))
      val value = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
      val bytes = UuidUtils.toBytes(value)
      val schema = new StructType().add("id", UuidType)
      constructors.foreach { create =>
        val vector = create()
        try {
          val converter = new RowToColumnConverter(schema)
          converter.convert(InternalRow(bytes), Array(vector))
          converter.convert(InternalRow(null), Array(vector))
          converter.convert(InternalRow(UuidUtils.toBytes(new UUID(-1L, -1L))), Array(vector))
          assert(vector.getBinary(0).toSeq == bytes.toSeq)
          assert(vector.isNullAt(1))
          assert(UuidUtils.fromBytes(vector.getBinary(2)) == new UUID(-1L, -1L))
          assert(vector.dataType() == UuidType)
        } finally {
          vector.close()
        }
      }
    }
  }
}
