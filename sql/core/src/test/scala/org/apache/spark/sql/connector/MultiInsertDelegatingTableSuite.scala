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

package org.apache.spark.sql.connector

import org.apache.spark.SparkConf
import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.internal.StaticSQLConf.FILESOURCE_TABLE_RELATION_CACHE_SIZE
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.tags.DataSourceV2Test

/**
 * Multi-insert statements on tables that a V2 catalog describes with a
 * [[org.apache.spark.sql.connector.catalog.DelegatingTable]], which Spark reads and writes through
 * the V1 path. The V1 identifier of such a table keeps only the last part of its namespace.
 */
@DataSourceV2Test
class MultiInsertDelegatingTableSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.table_catalog", classOf[TestingDataSourceTableCatalog].getName)
    // The session catalog caches the V1 relation of a table under a name that keeps only the last
    // part of its namespace, so in a statement that reads or writes two tables whose namespaces
    // end alike, the second table would get the cached relation of the first one. Without the
    // cache, each table has a relation of its own.
    .set(FILESOURCE_TABLE_RELATION_CACHE_SIZE.key, "0")

  // Writes the JSON directories of the tables `table(base, "a")`, which holds "a", and
  // `table(base, "x")`, which holds "x". Their namespaces end with the same part, `b`.
  private def withNestedNamespaceTables(f: String => Unit): Unit = {
    withTempPath { path =>
      val base = path.getCanonicalPath
      Seq("a", "x").foreach(ns => Seq(ns).toDF("s").write.json(s"$base/$ns/b"))
      withTempView("src") {
        Seq("new").toDF("s").createOrReplaceTempView("src")
        f(base)
      }
    }
  }

  // A table of TestingDataSourceTableCatalog in the namespace `base`.`ns`.`b`, whose data is in
  // the directory base/ns/b.
  private def table(base: String, ns: String): String = s"table_catalog.`$base`.$ns.b.test_ns_json"

  test("multi-insert does not relate tables of a V2 catalog whose namespaces end alike") {
    withNestedNamespaceTables { base =>
      val (first, second) = (table(base, "a"), table(base, "x"))
      // The second clause reads the second table after the first clause wrote the first one.
      sql(s"FROM src INSERT INTO $first SELECT s " +
        s"INSERT INTO $second SELECT s WHERE EXISTS (SELECT 1 FROM $second)")
      checkAnswer(spark.table(first), Seq(Row("a"), Row("new")))
      checkAnswer(spark.table(second), Seq(Row("x"), Row("new")))
    }
  }

  test("multi-insert names a table of a V2 catalog by its full name") {
    withNestedNamespaceTables { base =>
      val (first, second) = (table(base, "a"), table(base, "x"))
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"FROM src INSERT INTO $first SELECT s " +
            s"INSERT INTO $second SELECT s WHERE EXISTS (SELECT 1 FROM $first)")
        },
        condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
        sqlState = Some("42809"),
        parameters = Map(
          "relation" -> s"`table_catalog`.`$base`.`a`.`b`.`test_ns_json`",
          "readingClause" -> "2",
          "writingClause" -> "1"))
      checkAnswer(spark.table(first), Row("a"))
      checkAnswer(spark.table(second), Row("x"))
    }
  }
}
