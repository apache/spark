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

package org.apache.spark.sql

import org.apache.spark.sql.connect.test.{QueryTest, RemoteSparkSession}
import org.apache.spark.unsafe.types.VariantVal

class SQLExpressionsSuite extends QueryTest with RemoteSparkSession {

  test("SPARK-62609: generate and inspect UUIDs through Connect") {
    withSQLConf("spark.sql.uuidType.enabled" -> "true") {
      val seed = functions.lit(42L)
      val v4 = functions.uuidv4()
      val v7 = functions.uuidv7()
      checkAnswer(
        spark
          .range(1)
          .select(
            functions.uuidv4(seed).cast("string") === functions.uuid(seed),
            functions.uuid_extract_version(v4),
            functions.uuid_extract_version(v7),
            functions.uuid_extract_timestamp(v4),
            functions.uuid_extract_timestamp(v7).isNotNull),
        Row(true, 4.toShort, 7.toShort, null, true))
    }
  }

  test("SPARK-62609: extract a UUID from VARIANT through Connect") {
    withSQLConf("spark.sql.uuidType.enabled" -> "true") {
      val id = "00112233-4455-6677-8899-aabbccddeeff"
      val df = spark.sql(s"SELECT to_variant_object(named_struct('id', UUID '$id')) AS v")
      val extracted = functions.variant_get(df("v"), "$.id", "UUID")
      val missing = functions.try_variant_get(df("v"), "$.absent", "UUID")
      checkAnswer(
        df.select(functions.typeof(extracted), extracted.cast("string"), missing.isNull),
        Seq(Row("uuid", id, true)))
    }
  }

  test("variants") {
    val topLevelVariants = spark.sql("select parse_json(id::string) from range(10)")
    checkAnswer(
      topLevelVariants,
      (0 until 10)
        .map(i => Row(new VariantVal(Array[Byte](12, i.toByte), Array[Byte](1, 0, 0)))))
    val structsOfVariants = spark.sql("select struct(parse_json(id::string)) from range(10)")
    checkAnswer(
      structsOfVariants,
      (0 until 10)
        .map(i => Row(Row(new VariantVal(Array[Byte](12, i.toByte), Array[Byte](1, 0, 0))))))
    val arraysOfVariants = spark.sql("select array(parse_json(id::string)) from range(10)")
    checkAnswer(
      arraysOfVariants,
      (0 until 10)
        .map(i => Row(Seq(new VariantVal(Array[Byte](12, i.toByte), Array[Byte](1, 0, 0))))))
    val mapsOfVariants = spark.sql("select map(id, parse_json(id::string)) from range(10)")
    checkAnswer(
      mapsOfVariants,
      (0 until 10)
        .map(i => Row(Map((i, new VariantVal(Array[Byte](12, i.toByte), Array[Byte](1, 0, 0)))))))
  }
}
