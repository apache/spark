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

package org.apache.spark.graph

import org.apache.spark.sql.{AnalysisException, Column, QueryTest}
import org.apache.spark.sql.functions.{col, expr, lit, struct, sum, to_json, transform}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, IntegerType, LongType, StringType, StructType}

class GraphUtilsSuite extends QueryTest with SharedSparkSession {

  private val vertexType = new StructType()
    .add("id", LongType)
    .add("age", IntegerType)
    .add("name", StringType)
    .add("address", new StructType().add("city", StringType).add("zip", StringType))

  private val schema = new StructType()
    .add("src", vertexType)
    .add("edge", new StructType().add("weight", IntegerType).add("tags", ArrayType(StringType)))
    .add("dst", vertexType)
    .add("flag", IntegerType)

  private def refs(exprs: Column*): Map[String, Set[String]] =
    GraphUtils.referencedFields(spark, schema, exprs)

  test("struct fields referenced by Column and SQL string expressions") {
    val expected = Map("src" -> Set("age"), "edge" -> Set("weight"), "dst" -> Set("id"))
    assert(refs(col("src.age") + col("edge")("weight"), col("dst.id")) == expected)
    assert(refs(expr("src['age'] + edge.weight"), expr("dst.id")) == expected)
  }

  test("unreferenced columns are absent") {
    assert(refs(lit(1)) == Map.empty)
    assert(refs(col("dst.age")) == Map("dst" -> Set("age")))
  }

  test("a struct used as a whole or through a star maps to all its fields") {
    val all = Set("id", "age", "name", "address")
    assert(refs(to_json(col("src"))) == Map("src" -> all))
    assert(refs(struct(col("src.*"))) == Map("src" -> all))
    assert(refs(col("src"), col("src.age")) == Map("src" -> all))
  }

  test("nested fields map to the top-level field") {
    assert(refs(col("dst.address.city")) == Map("dst" -> Set("address")))
  }

  test("a column that is not a struct maps to an empty set") {
    assert(refs(col("flag") + 1) == Map("flag" -> Set.empty))
  }

  test("names follow the case sensitivity of the session") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      assert(
        refs(col("DST.Age"), expr("Src.NAME")) ==
          Map("dst" -> Set("age"), "src" -> Set("name")))
      assert(refs(to_json(col("SRC"))) == Map("src" -> Set("id", "age", "name", "address")))
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      intercept[AnalysisException](refs(col("DST.age")))
    }
  }

  test("references inside lambdas and aggregates") {
    assert(refs(transform(col("edge.tags"), t => t)) == Map("edge" -> Set("tags")))
    assert(refs(sum(col("src.age"))) == Map("src" -> Set("age")))
  }

  test("unresolved references fail") {
    // The order of the proposed columns is not stable, so the proposal is not checked.
    val e = intercept[AnalysisException](refs(col("vertex.age")))
    assert(e.getCondition == "UNRESOLVED_COLUMN.WITH_SUGGESTION")
    assert(e.getMessageParameters.get("objectName") == "`vertex`.`age`")
  }
}
