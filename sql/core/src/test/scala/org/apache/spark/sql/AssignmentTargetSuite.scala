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

import org.apache.spark.SparkConf
import org.apache.spark.sql.connector.catalog.InMemoryRowLevelOperationTableCatalog
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/** Tests assignments to parts of columns and variables in `SET VAR`, `UPDATE` and `MERGE`. */
class AssignmentTargetSuite extends QueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.cat", classOf[InMemoryRowLevelOperationTableCatalog].getName)
    .set(SQLConf.ASSIGNMENT_TARGETS_ENABLED.key, "true")

  private def checkUnsupportedTarget(
      statement: String,
      target: String,
      args: Map[String, Any] = Map.empty): Unit = {
    withClue(s"$statement: ") {
      val e = intercept[AnalysisException](spark.sql(statement, args))
      assert(e.getCondition === "UNSUPPORTED_FEATURE.ASSIGNMENT_TARGET")
      assert(e.getMessageParameters.get("target") === target)
    }
  }

  test("parts of variables are not supported as targets yet") {
    withSessionVariable("arr", "m") {
      sql("DECLARE VARIABLE arr ARRAY<INT> DEFAULT array(1, 2)")
      sql("DECLARE VARIABLE m MAP<STRING, INT> DEFAULT map('a', 1)")
      Seq("false", "true").foreach { singlePass =>
        withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> singlePass) {
          checkUnsupportedTarget("SET VAR arr[0] = 5", "`arr`[0]")
          checkUnsupportedTarget("SET VAR (m['a']) = (SELECT 5)", "`m`['a']")
          checkUnsupportedTarget("SET VAR m.a = UNSET", "`m`.`a`")
          checkUnsupportedTarget("SET VAR m = UNSET", "`m`")
          // Parameter markers are replaced before the statement is parsed.
          checkUnsupportedTarget("SET VAR arr[:i] = 5", "`arr`[0]", Map("i" -> 0))
          checkUnsupportedTarget("BEGIN SET m['a'] = UNSET; END", "`m`['a']")
        }
      }
      checkAnswer(sql("SELECT arr, m"), Row(Seq(1, 2), Map("a" -> 1)))
    }
  }

  test("SET without VAR outside a script does not assign to a part of a variable") {
    withSessionVariable("s", "arr") {
      sql("DECLARE VARIABLE s STRUCT<a: INT> DEFAULT named_struct('a', 1)")
      sql("DECLARE VARIABLE arr ARRAY<INT> DEFAULT array(1, 2)")
      try {
        sql("SET s.a = 5")
        assert(spark.conf.get("s.a") === "5")
      } finally {
        spark.conf.unset("s.a")
      }
      val e = intercept[AnalysisException](sql("SET arr[0] = 5"))
      assert(e.getCondition === "INVALID_SET_SYNTAX")
      checkAnswer(sql("SELECT s, arr"), Row(Row(1), Seq(1, 2)))
    }
  }

  test("parts of columns are not supported as targets yet, except for struct fields") {
    withTable("cat.t") {
      sql("CREATE TABLE cat.t " +
        "(id INT, n INT, arr ARRAY<INT>, m MAP<STRING, INT>, s STRUCT<a: INT>)")
      sql("INSERT INTO cat.t VALUES (1, 0, array(1, 2), map('a', 1), named_struct('a', 1))")
      def merge(assignment: String): String =
        s"MERGE INTO cat.t AS t USING (SELECT 1 AS id, 5 AS v) AS u ON t.id = u.id " +
          s"WHEN MATCHED THEN UPDATE SET $assignment"
      checkUnsupportedTarget("UPDATE cat.t AS x SET x.arr[n] = 5", "`x`.`arr`[n]")
      checkUnsupportedTarget("UPDATE cat.t SET arr[0].f = 5", "`arr`[0].`f`")
      checkUnsupportedTarget("UPDATE cat.t SET m.a = UNSET", "`m`.`a`")
      checkUnsupportedTarget(merge("t.arr[u.v] = u.v"), "`t`.`arr`[u.v]")
      checkUnsupportedTarget(merge("m['a'] = UNSET"), "`m`['a']")
      checkUnsupportedTarget(
        merge("t.arr[0] = u.v").replace("MERGE INTO", "MERGE WITH SCHEMA EVOLUTION INTO"),
        "`t`.`arr`[0]")

      sql("UPDATE cat.t SET s.a = 2")
      checkAnswer(sql("SELECT * FROM cat.t"), Row(1, 0, Seq(1, 2), Map("a" -> 1), Row(2)))
      sql(merge("t.s.a = u.v"))
      checkAnswer(sql("SELECT * FROM cat.t"), Row(1, 0, Seq(1, 2), Map("a" -> 1), Row(5)))
    }
  }

  test("without the feature, unset is an ordinary name") {
    withSQLConf(SQLConf.ASSIGNMENT_TARGETS_ENABLED.key -> "false") {
      withSessionVariable("unset", "x") {
        sql("DECLARE VARIABLE unset INT DEFAULT 5")
        sql("DECLARE VARIABLE x INT")
        sql("SET VAR x = unset")
        checkAnswer(sql("SELECT x"), Row(5))
      }
    }
  }
}
