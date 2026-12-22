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

import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.InSubquery
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class DeltaBasedDeleteFromTableSuite extends DeleteFromTableSuiteBase {

  import testImplicits._

  override protected def deltaBasedDelete: Boolean = true

  override protected lazy val extraTableProps: java.util.Map[String, String] = {
    val props = new java.util.HashMap[String, String]()
    props.put("supports-deltas", "true")
    props
  }

  override def enforceCheckConstraintOnDelete: Boolean = false

  gridTest("SPARK-62532: delta DELETE skips the VARCHAR check in a short-circuited OR")(
      Seq(false, true)) { inScan =>
    createTable("pk INT NOT NULL, v VARCHAR(3), dep STRING")
    withCharReadPadding(inScan) {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"""INSERT INTO $tableNameAsString VALUES
               |(1, 'toolong', 'hr'), (2, 'ab', 'hr'), (3, 'abc  ', 'hr')""".stripMargin)
      }
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        sql(s"DELETE FROM $tableNameAsString WHERE pk = 1 OR length(v) = 2")
      }
      // Outside standard semantics VARCHAR reads return the stored value.
      checkAnswer(sql(s"SELECT pk, v FROM $tableNameAsString"), Row(3, "abc  "))
    }
  }

  test("delete handles metadata columns correctly") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |{ "pk": 4, "id": 4, "dep": "hr" }
        |""".stripMargin)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE id IN (1, 100)"),
      numDeletedRows = 1,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 2, "software") :: Row(3, 3, "hr") :: Row(4, 4, "hr") :: Nil)

    checkLastWriteInfo(
      expectedRowIdSchema = Some(StructType(Array(PK_FIELD))),
      expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD_NULLABLE))))

    checkLastWriteLog(deleteWriteLogEntry(id = 1, metadata = Row("hr", null)))
  }

  test("delete with subquery handles metadata columns correctly") {
    withTempView("updated_dep") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "software" }
          |{ "pk": 3, "id": 3, "dep": "hr" }
          |{ "pk": 4, "id": 4, "dep": "hr" }
          |""".stripMargin)

      val updatedDepDF = Seq(Some("hr"), Some("it")).toDF()
      updatedDepDF.createOrReplaceTempView("updated_dep")

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString
           |WHERE
           | id IN (1, 100)
           | AND
           | dep IN (SELECT * FROM updated_dep)
           |""".stripMargin),
        numDeletedRows = 1,
        numCopiedRows = 0)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 2, "software") :: Row(3, 3, "hr") :: Row(4, 4, "hr") :: Nil)

      checkLastWriteInfo(
        expectedRowIdSchema = Some(StructType(Array(PK_FIELD))),
        expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD_NULLABLE))))

      checkLastWriteLog(deleteWriteLogEntry(id = 1, metadata = Row("hr", null)))
    }
  }

  test("delete with nondeterministic conditions") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |""".stripMargin)

    checkError(
      exception = intercept[AnalysisException](
        sql(s"DELETE FROM $tableNameAsString WHERE id <= 1 AND rand() > 0.5")),
      condition = "INVALID_NON_DETERMINISTIC_EXPRESSIONS",
      parameters = Map(
        "sqlExprs" ->
          "\"((id <= 1) AND (rand() > 0.5))\", \"num_affected_rows\""),
      context = ExpectedContext(
        fragment = "DELETE FROM cat.ns1.test_table WHERE id <= 1 AND rand() > 0.5",
        start = 0,
        stop = 60)
    )
  }

  test("nullable row ID attrs") {
    createAndInitTable("pk INT, salary INT, dep STRING",
      """{ "pk": 1, "salary": 300, "dep": 'hr' }
        |{ "pk": 2, "salary": 150, "dep": 'software' }
        |{ "pk": 3, "salary": 120, "dep": 'hr' }
        |""".stripMargin)

    val exception = intercept[AnalysisException] {
      sql(s"DELETE FROM $tableNameAsString WHERE pk = 1")
    }
    assert(exception.message.contains("Row ID attributes cannot be nullable"))
  }

  test("delete with schema pruning") {
    createAndInitTable("pk INT NOT NULL, id INT, country STRING, dep STRING",
      """{ "pk": 1, "id": 1, "country": "uk", "dep": "hr" }
        |{ "pk": 2, "id": 2, "country": "us", "dep": "software" }
        |{ "pk": 3, "id": 3, "country": "canada", "dep": "hr" }
        |""".stripMargin)

    val result = executeAndCheckScan(
      s"DELETE FROM $tableNameAsString WHERE id <= 1",
      // `pk` is used to encode deletes
      // `id` is used in the condition
      // `_partition` is used in the requested write distribution
      expectedScanSchema = "pk INT, id INT, _partition STRING")
    validateDelete(result, numDeletedRows = 1, numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 2, "us", "software") :: Row(3, 3, "canada", "hr") :: Nil)
  }

  test("delete does not double plan table") {
    createAndInitTable("pk INT NOT NULL, id INT, salary INT, dep STRING",
      """{ "pk": 1, "id": 1, "salary": 300, "dep": 'hr' }
        |{ "pk": 2, "id": 2, "salary": 150, "dep": 'software' }
        |{ "pk": 3, "id": 3, "salary": 120, "dep": 'hr' }
        |""".stripMargin)

    var result: DataFrame = null
    val (cond, groupFilterCond) = executeAndKeepConditions {
      result = sql(
        s"""DELETE FROM $tableNameAsString
           |WHERE id IN (SELECT id FROM $tableNameAsString WHERE salary > 200)
           |""".stripMargin)
    }
    validateDelete(result, numDeletedRows = 1, numCopiedRows = 0)

    cond match {
      case InSubquery(_, query) => assertNoScanPlanning(query.plan)
      case _ => fail(s"unexpected condition: $cond")
    }

    assert(groupFilterCond.isEmpty, "delta operations must not have group filter")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 2, 150, "software") :: Row(3, 3, 120, "hr") :: Nil)
  }
}
