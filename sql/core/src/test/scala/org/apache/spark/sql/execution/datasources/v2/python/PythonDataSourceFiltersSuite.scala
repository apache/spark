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

package org.apache.spark.sql.execution.datasources.v2.python

import java.util.UUID

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.expressions.UuidAsStringTestUDT
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.EqualTo
import org.apache.spark.sql.types.StructType

class PythonDataSourceFiltersSuite extends SparkFunSuite with SQLHelper {
  test("SPARK-62609: skip UUID UDT filters regardless of the UUID preview setting") {
    val schema = new StructType().add("id", new UuidAsStringTestUDT)
    val filters = Seq(EqualTo("id", new UUID(1L, 2L)))
    for (enabled <- Seq("false", "true")) {
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> enabled) {
        assert(!new PythonDataSourceFilters(schema, filters).nonEmpty)
      }
    }
  }
}
