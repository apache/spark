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

import org.apache.spark.internal.config
import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils.{registerTestUDF, shouldTestPythonUDFs, TestPythonUDF}
import org.apache.spark.sql.QueryTest.withQueryExecutionsCaptured
import org.apache.spark.sql.catalyst.expressions.CheckInvariant
import org.apache.spark.sql.catalyst.plans.logical.{BatchEvalPython, Filter}
import org.apache.spark.sql.catalyst.trees.TreePattern.WITH_EXPRESSION
import org.apache.spark.sql.catalyst.util.CharVarcharReadMode
import org.apache.spark.sql.connector.catalog.{Aborted, Committed, InMemoryRowLevelOperationTable, InMemoryTable, InMemoryTruncatableOnlyTable, InMemoryTruncatableOnlyTableCatalog, TableWritePrivilege}
import org.apache.spark.sql.connector.write.DeleteSummary
import org.apache.spark.sql.execution.datasources.v2.{DeleteFromTableExec, ReplaceDataExec, TruncateTableExec, WriteDeltaExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources
import org.apache.spark.sql.types.{LongType, StructField, StructType}

abstract class DeleteFromTableSuiteBase extends RowLevelOperationSuiteBase {

  import testImplicits._

  protected def enforceCheckConstraintOnDelete: Boolean = true

  protected def deltaBasedDelete: Boolean = false

  protected def getDeleteSummary(): DeleteSummary = {
    val t = catalog.loadTable(ident).asInstanceOf[InMemoryTable]
    t.commits.last.writeSummary.get.asInstanceOf[DeleteSummary]
  }

  private def checkDeleteMetrics(
      numDeletedRows: Long,
      numCopiedRows: Long): Unit = {
    val summary = getDeleteSummary()
    assert(summary.numDeletedRows() === numDeletedRows,
      s"Expected numDeletedRows=$numDeletedRows, got ${summary.numDeletedRows()}")
    val expectedCopied = if (deltaBasedDelete) 0L else numCopiedRows
    assert(summary.numCopiedRows() === expectedCopied,
      s"Expected numCopiedRows=$expectedCopied, got ${summary.numCopiedRows()}")
  }

  protected def validateDelete(
      result: DataFrame,
      numDeletedRows: Long,
      numCopiedRows: Long): DataFrame = {
    assert(result.schema === StructType(Seq(
      StructField("num_affected_rows", LongType, nullable = false))))
    val outputRows = result.collect().toSeq
    assert(outputRows === Seq(Row(getDeleteSummary().numDeletedRows())))
    checkDeleteMetrics(numDeletedRows, numCopiedRows)
    result
  }

  test("delete from table containing added column with default value") {
    createAndInitTable("pk INT NOT NULL, dep STRING", """{ "pk": 1, "dep": "hr" }""")

    sql(s"ALTER TABLE $tableNameAsString ADD COLUMN txt STRING DEFAULT 'initial-text'")

    append("pk INT, dep STRING",
      """{ "pk": 2, "dep": "hr" }
        |{ "pk": 3, "dep": "software" }
        |{ "pk": 4, "dep": "hr" }
        |""".stripMargin)

    sql(s"ALTER TABLE $tableNameAsString ALTER COLUMN txt SET DEFAULT 'new-text'")

    append("pk INT, dep STRING",
      """{ "pk": 5, "dep": "hr" }
        |{ "pk": 6, "dep": "hr" }
        |""".stripMargin)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, "hr", "initial-text"),
        Row(2, "hr", "initial-text"),
        Row(3, "software", "initial-text"),
        Row(4, "hr", "initial-text"),
        Row(5, "hr", "new-text"),
        Row(6, "hr", "new-text")))

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE pk IN (2, 5)"),
      numDeletedRows = 2,
      numCopiedRows = 3)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, "hr", "initial-text"),
        Row(3, "software", "initial-text"),
        Row(4, "hr", "initial-text"),
        Row(6, "hr", "new-text")))
  }

  test("delete from table with table constraints") {
    createAndInitTable(
      "pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 2, "dep": "hr" }
        |{ "pk": 2, "id": 4, "dep": "eng" }
        |{ "pk": 3, "id": 6, "dep": "eng" }
        |""".stripMargin)
    sql(s"ALTER TABLE $tableNameAsString ADD CONSTRAINT positive_pk CHECK (pk > 0)")
    val df = validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE pk < 2"),
      numDeletedRows = 1,
      numCopiedRows = 0)
    val checkInvariant = df.queryExecution.analyzed.collectFirst {
      case f: Filter =>
        f.condition.collectFirst {
          case c: CheckInvariant => c
        }
    }.flatten
    if (enforceCheckConstraintOnDelete) {
      assert(checkInvariant.isDefined, "Check invariant should be present in the delete plan")
    } else {
      assert(checkInvariant.isEmpty, "Check invariant should not be present in the delete plan")
    }
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(Row(2, 4, "eng"), Row(3, 6, "eng")))

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE pk >=3"),
      numDeletedRows = 1,
      numCopiedRows = 1)
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(Row(2, 4, "eng")))
  }

  test("delete from table containing struct column with default value") {
    sql(
      s"""CREATE TABLE $tableNameAsString (
         | pk INT NOT NULL,
         | complex STRUCT<c1:INT,c2:STRING> DEFAULT struct(-1, 'unknown'),
         | dep STRING)
         |PARTITIONED BY (dep)
         |""".stripMargin)

    append("pk INT NOT NULL, dep STRING",
      """{ "pk": 1, "dep": "hr" }
        |{ "pk": 2, "dep": "hr" }
        |{ "pk": 3, "dep": "hr" }
        |""".stripMargin)

    append("pk INT NOT NULL, complex STRUCT<c1:INT,c2:STRING>, dep STRING",
      """{ "pk": 4, "dep": "hr" }
        |{ "pk": 5, "complex": { "c1": 5, "c2": "v5" }, "dep": "hr" }
        |""".stripMargin)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, Row(-1, "unknown"), "hr"),
        Row(2, Row(-1, "unknown"), "hr"),
        Row(3, Row(-1, "unknown"), "hr"),
        Row(4, null, "hr"),
        Row(5, Row(5, "v5"), "hr")))

    sql(s"DELETE FROM $tableNameAsString WHERE pk < 3")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(3, Row(-1, "unknown"), "hr"),
        Row(4, null, "hr"),
        Row(5, Row(5, "v5"), "hr")))
  }

  test("EXPLAIN only delete") {
    createAndInitTable("id INT, dep STRING", """{ "id": 1, "dep": "hr" }""")

    sql(s"EXPLAIN DELETE FROM $tableNameAsString WHERE id <= 10")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, "hr") :: Nil)
  }

  test("delete from empty tables") {
    createTable("pk INT NOT NULL, id INT, dep STRING")

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE id <= 1"),
      numDeletedRows = 0,
      numCopiedRows = 0)

    checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Nil)
  }

  test("delete with literal false condition") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |""".stripMargin)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE false"),
      numDeletedRows = 0,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 1, "hr") :: Row(2, 2, "software") :: Row(3, 3, "hr") :: Nil)
  }

  test("delete with literal true condition") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |""".stripMargin)

    sql(s"DELETE FROM $tableNameAsString WHERE true")

    checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Nil)
  }

  test("delete with NULL equality on VOID column") {
    createAndInitTable("pk INT NOT NULL, v VOID, dep STRING",
      """{ "pk": 1, "v": null, "dep": "hr" }
        |{ "pk": 2, "v": null, "dep": "software" }
        |{ "pk": 3, "v": null, "dep": "hr" }
        |""".stripMargin)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE v = NULL"),
      numDeletedRows = 0,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT pk, dep FROM $tableNameAsString"),
      Row(1, "hr") :: Row(2, "software") :: Row(3, "hr") :: Nil)
  }

  test("delete with NULL condition on non-null column") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |""".stripMargin)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE pk = NULL"),
      numDeletedRows = 0,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 1, "hr") :: Row(2, 2, "software") :: Row(3, 3, "hr") :: Nil)
  }

  test("delete with basic filters") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |""".stripMargin)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE id <= 1"),
      numDeletedRows = 1,
      numCopiedRows = 1)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 2, "software") :: Row(3, 3, "hr") :: Nil)
  }

  test("SPARK-59962: delete with a condition reading a computed value twice") {
    // BETWEEN reads `id + pk` twice. A group-based delete pushes the condition down to the scan
    // and reuses it for runtime group filtering, where a column pre-evaluated under the write is
    // not found. The untouched `finance` group is copied only if that filter is missing.
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |{ "pk": 4, "id": 10, "dep": "finance" }
        |""".stripMargin)

    var result: DataFrame = null
    val (cond, groupFilterCond) = executeAndKeepConditions {
      result = sql(s"DELETE FROM $tableNameAsString WHERE (id + pk) BETWEEN 2 AND 4")
    }
    validateDelete(result, numDeletedRows = 2, numCopiedRows = 1)
    // The condition reaches the source inlined. A group-based write also has a group filter
    // condition, only evaluated in the runtime group filter, which keeps the `With` for that
    // filter to memoize.
    assert(!cond.containsPattern(WITH_EXPRESSION), s"condition: $cond")
    assert(groupFilterCond.isDefined == !deltaBasedDelete,
      s"group filter condition: $groupFilterCond")
    assert(groupFilterCond.forall(_.containsPattern(WITH_EXPRESSION)),
      s"group filter condition: $groupFilterCond")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(3, 3, "hr") :: Row(4, 10, "finance") :: Nil)
  }

  test("delete with aliases") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |""".stripMargin)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString AS t WHERE t.id <= 1 OR t.dep = 'hr'"),
      numDeletedRows = 2,
      numCopiedRows = 0)

    checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Row(2, 2, "software") :: Nil)
  }

  test("SPARK-60978: delete keeps columns whose names differ only by case") {
    // such a table can only be created and read in a case-sensitive session
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      createAndInitTable("pk INT NOT NULL, salary INT, SALARY INT, dep STRING",
        """{ "pk": 1, "salary": 100, "SALARY": 200, "dep": "hr" }
          |{ "pk": 2, "salary": 300, "SALARY": 400, "dep": "hr" }
          |""".stripMargin)
    }

    // the statement does not name the colliding columns so it is not ambiguous
    sql(s"DELETE FROM $tableNameAsString WHERE pk <= 1")

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Row(2, 300, 400, "hr") :: Nil)
    }
  }

  test("delete with IN predicates") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": null, "dep": "hr" }
        |""".stripMargin)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE id IN (1, null)"),
      numDeletedRows = 1,
      numCopiedRows = 1)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 2, "software") :: Row(3, null, "hr") :: Nil)
  }

  test("delete with NOT IN predicates") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": null, "dep": "hr" }
        |""".stripMargin)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE id NOT IN (null, 1)"),
      numDeletedRows = 0,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 1, "hr") :: Row(2, 2, "software") :: Row(3, null, "hr") :: Nil)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE id NOT IN (1, 10)"),
      numDeletedRows = 1,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 1, "hr") :: Row(3, null, "hr") :: Nil)
  }

  test("delete with conditions on nested columns") {
    createAndInitTable("pk INT NOT NULL, id INT, complex STRUCT<c1:INT,c2:STRING>, dep STRING",
      """{ "pk": 1, "id": 1, "complex": { "c1": 3, "c2": "v1" }, "dep": "hr" }
        |{ "pk": 2, "id": 2, "complex": { "c1": 2, "c2": "v2" }, "dep": "software" }
        |""".stripMargin)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE complex.c1 = id + 2"),
      numDeletedRows = 1,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 2, Row(2, "v2"), "software") :: Nil)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString t WHERE t.complex.c1 = id"),
      numDeletedRows = 1,
      numCopiedRows = 0)

    checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Nil)
  }

  gridTest("SPARK-61462, SPARK-62532: delete from a CHAR partition with and without padding")(
      Seq(false, true)) { inScan =>
    createTable("pk INT NOT NULL, id INT, dep CHAR(8)")
    withCharReadPadding(inScan) {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        append("pk INT NOT NULL, id INT, dep STRING",
          """{ "pk": 1, "id": 1, "dep": "hr" }
            |{ "pk": 2, "id": 2, "dep": "software" }
            |""".stripMargin)
      }
      append("pk INT NOT NULL, id INT, dep STRING", """{ "pk": 3, "id": 3, "dep": "hr" }""")

      // A filter comparing the padded literal with the stored partition value would miss pk 1.
      val result = executeAndCheckTargetReadMode(
        s"DELETE FROM $tableNameAsString WHERE dep = 'hr'",
        Option.when(inScan)(CharVarcharReadMode.Padding))
      validateDelete(result, numDeletedRows = 2, numCopiedRows = 0)
      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Row(2, 2, "software") :: Nil)
    }
  }

  test("SPARK-61462: delete with a CHAR condition in an OR with a partition condition") {
    createTable("pk INT NOT NULL, c CHAR(3), dep STRING")
    append("pk INT NOT NULL, c STRING, dep STRING",
      """{ "pk": 1, "c": "a", "dep": "hr" }
        |{ "pk": 2, "c": "b", "dep": "software" }
        |{ "pk": 3, "c": "x", "dep": "hr" }
        |{ "pk": 4, "c": "a", "dep": "finance" }
        |{ "pk": 5, "c": "y", "dep": "finance" }
        |""".stripMargin)

    // the source does not accept an OR of V1 filters, so this runs as a row-level delete
    sql(s"DELETE FROM $tableNameAsString WHERE c = 'a' OR dep = 'software'")

    checkAnswer(
      sql(s"SELECT pk FROM $tableNameAsString"),
      Row(3) :: Row(5) :: Nil)
  }

  gridTest("delete checks a nested CHAR with a quoted field name after padding")(
      Seq(false, true)) { inScan =>
    withCharReadPadding(inScan) {
      withSQLConf(SQLConf.CHAR_AS_VARCHAR.key -> "false") {
        createTable("pk INT NOT NULL, s STRUCT<`a.b`: CHAR(5)>, dep STRING")
        withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
          append("pk INT NOT NULL, s STRUCT<`a.b`: STRING>, dep STRING",
            """{ "pk": 1, "s": {"a.b": "ab"}, "dep": "hr" }
              |{ "pk": 2, "s": {"a.b": "xy"}, "dep": "hr" }""".stripMargin)
        }
        sql(s"DELETE FROM $tableNameAsString WHERE s.`a.b` = 'ab   '")
        checkAnswer(sql(s"SELECT pk FROM $tableNameAsString"), Row(2))
      }
    }
  }

  test("SPARK-61462: delete with a correlated subquery on a CHAR column") {
    withTempView("deleted") {
      createTable("pk INT NOT NULL, c CHAR(3), dep STRING")
      append("pk INT NOT NULL, c STRING, dep STRING",
        """{ "pk": 1, "c": "a", "dep": "hr" }
          |{ "pk": 2, "c": "b", "dep": "software" }
          |{ "pk": 3, "c": "x", "dep": "hr" }
          |""".stripMargin)

      Seq("a  ", "z  ").toDF("v").createOrReplaceTempView("deleted")

      validateDelete(
        sql(s"DELETE FROM $tableNameAsString t WHERE EXISTS (SELECT 1 FROM deleted WHERE v = t.c)"),
        numDeletedRows = 1,
        numCopiedRows = 1)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, "b  ", "software") :: Row(3, "x  ", "hr") :: Nil)
    }
  }

  Seq("true", "false").foreach { groupFilterEnabled =>
    test("SPARK-62939: delete with an IN subquery returning a CHAR column of another length " +
      s"(group filter enabled: $groupFilterEnabled)") {
      withSQLConf(
          SQLConf.RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED.key -> groupFilterEnabled) {
        sql(s"CREATE TABLE $sourceNameAsString (v CHAR(5))")
        sql(s"INSERT INTO $sourceNameAsString VALUES ('hr'), ('zz')")

        // the target column is compared with the source column, both padded to the longer
        // length, whether it is the longer or the shorter one and whether its values are padded
        // in the storage
        def checkDelete(targetType: String, condition: String, expected: Seq[Row]): Unit = {
          createTable(s"pk INT NOT NULL, c $targetType, dep STRING")
          withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
            append("pk INT NOT NULL, c STRING, dep STRING",
              """{ "pk": 1, "c": "hr", "dep": "hr" }
                |{ "pk": 2, "c": "sw", "dep": "software" }
                |""".stripMargin)
          }
          append("pk INT NOT NULL, c STRING, dep STRING", """{ "pk": 3, "c": "hr", "dep": "hr" }""")

          sql(s"DELETE FROM $tableNameAsString WHERE $condition")

          checkAnswer(sql(s"SELECT pk FROM $tableNameAsString"), expected)
          catalog.dropTable(ident)
        }

        Seq("CHAR(8)", "CHAR(3)").foreach { targetType =>
          checkDelete(targetType, s"c IN (SELECT v FROM $sourceNameAsString)", Row(2) :: Nil)
          checkDelete(
            targetType, s"c NOT IN (SELECT v FROM $sourceNameAsString)", Row(1) :: Row(3) :: Nil)
        }
      }
    }
  }

  test("SPARK-60673: delete with metadata columns in the condition") {
    // the metadata columns must be read even if the operation does not require them
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "hr" }
        |{ "pk": 3, "id": 1, "dep": "software" }
        |""".stripMargin)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString WHERE _partition = 'hr' AND id < 2"),
      numDeletedRows = 1,
      numCopiedRows = 1)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 2, "hr") :: Row(3, 1, "software") :: Nil)

    validateDelete(
      sql(s"DELETE FROM $tableNameAsString t WHERE t.index = 0 AND t.id > 1"),
      numDeletedRows = 1,
      numCopiedRows = 0)

    checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Row(3, 1, "software") :: Nil)
  }

  test("delete with IN subqueries") {
    withTempView("deleted_id", "deleted_dep") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hardware" }
          |{ "pk": 3, "id": null, "dep": "hr" }
          |""".stripMargin)

      val deletedIdDF = Seq(Some(0), Some(1), None).toDF()
      deletedIdDF.createOrReplaceTempView("deleted_id")

      val deletedDepDF = Seq("software", "hr").toDF()
      deletedDepDF.createOrReplaceTempView("deleted_dep")

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString
           |WHERE
           | id IN (SELECT * FROM deleted_id)
           | AND
           | dep IN (SELECT * FROM deleted_dep)
           |""".stripMargin),
        numDeletedRows = 1,
        numCopiedRows = 1)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)

      append("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 4, "id": 1, "dep": "hr" }
          |{ "pk": 5, "id": -1, "dep": "hr" }
          |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(5, -1, "hr") :: Row(4, 1, "hr") :: Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString
           |WHERE
           | id IS NULL
           | OR
           | id IN (SELECT value + 2 FROM deleted_id)
           |""".stripMargin),
        numDeletedRows = 2,
        numCopiedRows = 2)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(5, -1, "hr") :: Row(4, 1, "hr") :: Nil)

      append("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 6, "id": null, "dep": "hr" }
          |{ "pk": 7, "id": 2, "dep": "hr" }
          |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(5, -1, "hr") :: Row(4, 1, "hr") :: Row(7, 2, "hr") :: Row(6, null, "hr") :: Nil)

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString
           |WHERE
           | id IN (SELECT value + 2 FROM deleted_id)
           | AND
           | dep = 'hr'
           |""".stripMargin),
        numDeletedRows = 1,
        numCopiedRows = 3)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(5, -1, "hr") :: Row(4, 1, "hr") :: Row(6, null, "hr") :: Nil)
    }
  }

  test("delete with multi-column IN subqueries") {
    withTempView("deleted_employee") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hardware" }
          |{ "pk": 3, "id": null, "dep": "hr" }
          |""".stripMargin)

      val deletedEmployeeDF = Seq((None, "hr"), (Some(1), "hr")).toDF()
      deletedEmployeeDF.createOrReplaceTempView("deleted_employee")

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString
           |WHERE
           | (id, dep) IN (SELECT * FROM deleted_employee)
           |""".stripMargin),
        numDeletedRows = 1,
        numCopiedRows = 1)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)
    }
  }

  test("metric values are stable across stage retries") {
    // Force a shuffle in the DELETE plan via an IN-subquery (with broadcast disabled), then
    // have the DAGScheduler corrupt the first attempt of every upstream shuffle map stage.
    // The scan-side numOutputRows doubles up across attempts, and the driver-side derivation
    // numDeletedRows = numScannedRows - numCopiedRows in `ReplaceDataExec.getWriteSummary`
    // propagates that doubling into `DeleteSummary`. With SQLLastAttemptMetric on the scan,
    // the surfaced numDeletedRows stays correct. (The current fetch-failure injection does
    // not retry the writer stage, so writer-side numCopiedRows isn't actually exercised
    // here; follow-up #55738 will fill that gap.)
    withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      withTempView("source") {
        createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
          """{ "pk": 1, "salary": 100, "dep": "hr" }
            |{ "pk": 2, "salary": 200, "dep": "software" }
            |{ "pk": 3, "salary": 300, "dep": "hr" }
            |{ "pk": 4, "salary": 400, "dep": "software" }
            |""".stripMargin)

        val sourceDF = Seq(1, 2).toDF("pk")
        sourceDF.createOrReplaceTempView("source")

        withSparkContextConf(
            config.Tests.INJECT_SHUFFLE_FETCH_FAILURES.key -> "true") {
          validateDelete(
            sql(s"""DELETE FROM $tableNameAsString
               |WHERE pk IN (SELECT pk FROM source)
               |""".stripMargin),
            numDeletedRows = 2,
            numCopiedRows = 2)
        }

        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Seq(
            Row(3, 300, "hr"),
            Row(4, 400, "software")))
      }
    }
  }

  test("delete with NOT IN subqueries") {
    withTempView("deleted_id", "deleted_dep") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hardware" }
          |{ "pk": 3, "id": null, "dep": "hr" }
          |""".stripMargin)

      val deletedIdDF = Seq(Some(-1), Some(-2), None).toDF()
      deletedIdDF.createOrReplaceTempView("deleted_id")

      val deletedDepDF = Seq("software", "hr").toDF()
      deletedDepDF.createOrReplaceTempView("deleted_dep")

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString
           |WHERE
           | id NOT IN (SELECT * FROM deleted_id)
           |""".stripMargin),
        numDeletedRows = 0,
        numCopiedRows = 0)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "hr") :: Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString
           |WHERE
           | id NOT IN (SELECT * FROM deleted_id WHERE value IS NOT NULL)
           |""".stripMargin),
        numDeletedRows = 2,
        numCopiedRows = 1)

      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Row(3, null, "hr") :: Nil)

      append("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 4, "id": 1, "dep": "hr" }
          |{ "pk": 5, "id": 2, "dep": "hardware" }
          |{ "pk": 6, "id": null, "dep": "hr" }
          |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(4, 1, "hr") :: Row(5, 2, "hardware") :: Row(3, null, "hr") :: Row(6, null, "hr") :: Nil)

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString
           |WHERE
           | id NOT IN (SELECT * FROM deleted_id)
           | OR
           | dep IN ('software', 'hr')
           |""".stripMargin),
        numDeletedRows = 3,
        numCopiedRows = 0)

      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Row(5, 2, "hardware") :: Nil)

      sql(
        s"""DELETE FROM $tableNameAsString
           |WHERE
           | id NOT IN (SELECT * FROM deleted_id WHERE value IS NOT NULL)
           | AND
           | EXISTS (SELECT 1 FROM FROM deleted_dep WHERE dep = deleted_dep.value)
           |""".stripMargin)

      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Row(5, 2, "hardware") :: Nil)

      sql(
        s"""DELETE FROM $tableNameAsString t
           |WHERE
           | t.id NOT IN (SELECT * FROM deleted_id WHERE value IS NOT NULL)
           | OR
           | EXISTS (SELECT 1 FROM FROM deleted_dep WHERE t.dep = deleted_dep.value)
           |""".stripMargin)

      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Nil)
    }
  }

  test("delete with EXISTS subquery") {
    withTempView("deleted_id", "deleted_dep") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hardware" }
          |{ "pk": 3, "id": null, "dep": "hr" }
          |""".stripMargin)

      val deletedIdDF = Seq(Some(-1), Some(-2), None).toDF()
      deletedIdDF.createOrReplaceTempView("deleted_id")

      val deletedDepDF = Seq("software", "hr").toDF()
      deletedDepDF.createOrReplaceTempView("deleted_dep")

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString t
           |WHERE
           | EXISTS (SELECT 1 FROM deleted_id d WHERE t.id = d.value)
           |""".stripMargin),
        numDeletedRows = 0,
        numCopiedRows = 0)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "hr") :: Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString t
           |WHERE
           | EXISTS (SELECT 1 FROM deleted_id d WHERE t.id = d.value + 2)
           |""".stripMargin),
        numDeletedRows = 1,
        numCopiedRows = 1)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString t
           |WHERE
           | EXISTS (SELECT 1 FROM deleted_id d WHERE t.id = d.value) OR t.id IS NULL
           |""".stripMargin),
        numDeletedRows = 1,
        numCopiedRows = 0)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 2, "hardware") :: Nil)

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString t
           |WHERE
           | EXISTS (SELECT 1 FROM deleted_id di WHERE t.id = di.value)
           | AND
           | EXISTS (SELECT 1 FROM deleted_dep dd WHERE t.dep = dd.value)
           |""".stripMargin),
        numDeletedRows = 0,
        numCopiedRows = 0)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 2, "hardware") :: Nil)
    }
  }

  test("delete with NOT EXISTS subquery") {
    withTempView("deleted_id", "deleted_dep") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hardware" }
          |{ "pk": 3, "id": null, "dep": "hr" }
          |""".stripMargin)

      val deletedIdDF = Seq(Some(-1), Some(-2), None).toDF()
      deletedIdDF.createOrReplaceTempView("deleted_id")

      val deletedDepDF = Seq("software", "hr").toDF()
      deletedDepDF.createOrReplaceTempView("deleted_dep")

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString t
           |WHERE
           | NOT EXISTS (SELECT 1 FROM deleted_id di WHERE t.id = di.value + 2)
           | AND
           | NOT EXISTS (SELECT 1 FROM deleted_dep dd WHERE t.dep = dd.value)
           |""".stripMargin),
        numDeletedRows = 1,
        numCopiedRows = 0)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "hr") :: Row(3, null, "hr") :: Nil)

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString t
           |WHERE
           | NOT EXISTS (SELECT 1 FROM deleted_id d WHERE t.id = d.value + 2)
           |""".stripMargin),
        numDeletedRows = 1,
        numCopiedRows = 1)

      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Row(1, 1, "hr") :: Nil)

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString t
           |WHERE
           | NOT EXISTS (SELECT 1 FROM deleted_id d WHERE t.id = d.value + 2)
           | OR
           | t.id = 1
           |""".stripMargin),
        numDeletedRows = 1,
        numCopiedRows = 0)

      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Nil)
    }
  }

  test("delete with a scalar subquery") {
    withTempView("deleted_id") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hardware" }
          |{ "pk": 3, "id": null, "dep": "hr" }
          |""".stripMargin)

      val deletedIdDF = Seq(Some(1), Some(100), None).toDF()
      deletedIdDF.createOrReplaceTempView("deleted_id")

      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString t
           |WHERE
           | id <= (SELECT min(value) FROM deleted_id)
           |""".stripMargin),
        numDeletedRows = 1,
        numCopiedRows = 1)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)
    }
  }

  test("delete refreshes relation cache") {
    withTempView("temp") {
      withCache("temp") {
        createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
          """{ "pk": 1, "id": 1, "dep": "hr" }
            |{ "pk": 2, "id": 1, "dep": "hardware" }
            |{ "pk": 3, "id": 2, "dep": "hardware" }
            |{ "pk": 4, "id": 3, "dep": "hr" }
            |""".stripMargin)

        // define a view on top of the table
        val query = sql(s"SELECT * FROM $tableNameAsString WHERE id = 1")
        query.createOrReplaceTempView("temp")

        // cache the view
        sql("CACHE TABLE temp")

        // verify the view returns expected results
        checkAnswer(
          sql("SELECT * FROM temp"),
          Row(1, 1, "hr") :: Row(2, 1, "hardware") :: Nil)

        // delete some records from the table
        validateDelete(
          sql(s"DELETE FROM $tableNameAsString WHERE id <= 1"),
          numDeletedRows = 2,
          numCopiedRows = 2)

        // verify the delete was successful
        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Row(3, 2, "hardware") :: Row(4, 3, "hr") :: Nil)

        // verify the view reflects the changes in the table
        checkAnswer(sql("SELECT * FROM temp"), Nil)
      }
    }
  }

  test("delete without condition executed as delete with filters") {
    createAndInitTable("pk INT NOT NULL, id INT, dep INT",
      """{ "pk": 1, "id": 1, "dep": 100 }
        |{ "pk": 2, "id": 2, "dep": 200 }
        |{ "pk": 3, "id": 3, "dep": 100 }
        |""".stripMargin)

    executeDeleteWithFilters(s"DELETE FROM $tableNameAsString")

    checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Nil)
  }

  test("delete with supported predicates gets converted into delete with filters") {
    createAndInitTable("pk INT NOT NULL, id INT, dep INT",
      """{ "pk": 1, "id": 1, "dep": 100 }
        |{ "pk": 2, "id": 2, "dep": 200 }
        |{ "pk": 3, "id": 3, "dep": 100 }
        |""".stripMargin)

    executeDeleteWithFilters(s"DELETE FROM $tableNameAsString WHERE dep = 100")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 2, 200) :: Nil)
  }

  test("delete with unsupported predicates cannot be converted into delete with filters") {
    createAndInitTable("pk INT NOT NULL, id INT, dep INT",
      """{ "pk": 1, "id": 1, "dep": 100 }
        |{ "pk": 2, "id": 2, "dep": 200 }
        |{ "pk": 3, "id": 3, "dep": 100 }
        |""".stripMargin)

    executeDeleteWithRewrite(
      s"DELETE FROM $tableNameAsString WHERE dep = 100 OR dep < 200",
      numDeletedRows = 2,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 2, 200) :: Nil)
  }

  test("delete with subquery cannot be converted into delete with filters") {
    withTempView("deleted_id") {
      createAndInitTable("pk INT NOT NULL, id INT, dep INT",
        """{ "pk": 1, "id": 1, "dep": 100 }
          |{ "pk": 2, "id": 2, "dep": 200 }
          |{ "pk": 3, "id": 3, "dep": 100 }
          |""".stripMargin)

      val deletedIdDF = Seq(Some(1), Some(100), None).toDF()
      deletedIdDF.createOrReplaceTempView("deleted_id")

      val q = s"DELETE FROM $tableNameAsString WHERE dep = 100 AND id IN (SELECT * FROM deleted_id)"
      executeDeleteWithRewrite(q, numDeletedRows = 1, numCopiedRows = 1)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 2, 200) :: Row(3, 3, 100) :: Nil)
    }
  }


  test("delete from table with recursive CTE") {
    withTempView("source") {
      sql(
        s"""CREATE TABLE $tableNameAsString (
           | val INT)
           |""".stripMargin)

      append("val INT",
        """{ "val": 1 }
          |{ "val": 9 }
          |{ "val": 8 }
          |{ "val": 4 }
          |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1),
          Row(9),
          Row(8),
          Row(4)))

      sql(
        s"""WITH RECURSIVE s(val) AS (
           |  SELECT 1
           |  UNION ALL
           |  SELECT val + 1 FROM s WHERE val < 5
           |) DELETE FROM $tableNameAsString WHERE val IN (SELECT val FROM s)
           |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(9),
          Row(8)))
    }
  }

  test("delete with analysis failure and transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    val exception = intercept[AnalysisException] {
      sql(s"DELETE FROM $tableNameAsString WHERE invalid_column = 1")
    }

    assert(exception.getMessage.contains("invalid_column"))
    assert(catalog.lastTransaction.currentState == Aborted)
    assert(catalog.lastTransaction.isClosed)
  }

  test("delete with transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    // simple predicate delete: goes through SupportsDelete.deleteWhere (no Spark-side scan)
    val (txn, _) = executeTransaction {
      sql(s"DELETE FROM $tableNameAsString WHERE dep = 'hr'")
    }

    assert(txn.currentState == Committed)
    assert(txn.isClosed)
    assert(table.version() == "2")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(Row(2, 200, "software")))
  }

  test("delete with subquery on source table and transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 150, 'hr'), (4, 400, 'finance')")

    val (txn, txnTables) = executeTransaction {
      sql(
        s"""DELETE FROM $tableNameAsString
           |WHERE pk IN (SELECT pk FROM $sourceNameAsString WHERE dep = 'hr')
           |""".stripMargin)
    }

    assert(txn.currentState == Committed)
    assert(txn.isClosed)
    assert(txnTables.size == 2)
    assert(table.version() == "2")

    val sourceTxnTable = txnTables(sourceNameAsString)
    val expectedNumSourceScans = if (deltaBasedDelete) 1 else 2
    assert(sourceTxnTable.scanEvents.size == expectedNumSourceScans)

    val numSubquerySourceScans = sourceTxnTable.scanEvents.flatten.count {
      case sources.EqualTo("dep", "hr") => true
      case _ => false
    }
    assert(numSubquerySourceScans == expectedNumSourceScans)

    val targetTxnTable = txnTables(tableNameAsString)
    val expectedNumTargetScans = if (deltaBasedDelete) 1 else 2
    assert(targetTxnTable.scanEvents.size == expectedNumTargetScans)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(2, 200, "software"), // unchanged
        Row(3, 300, "hr")))      // unchanged (pk 3 not in subquery result)
  }

  test("delete with CTE and transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 150, 'hr'), (4, 400, 'finance')")

    val (txn, txnTables) = executeTransaction {
      sql(
        s"""WITH cte AS (
           |  SELECT pk FROM $sourceNameAsString WHERE dep = 'hr'
           |)
           |DELETE FROM $tableNameAsString
           |WHERE pk IN (SELECT pk FROM cte)
           |""".stripMargin)
    }

    assert(txn.currentState == Committed)
    assert(txn.isClosed)
    assert(txnTables.size == 2)
    assert(table.version() == "2")

    val targetTxnTable = txnTables(tableNameAsString)
    val expectedNumTargetScans = if (deltaBasedDelete) 1 else 2
    assert(targetTxnTable.scanEvents.size == expectedNumTargetScans)

    val sourceTxnTable = txnTables(sourceNameAsString)
    val expectedNumSourceScans = if (deltaBasedDelete) 1 else 2
    assert(sourceTxnTable.scanEvents.size == expectedNumSourceScans)

    val numCteSourceScans = sourceTxnTable.scanEvents.flatten.count {
      case sources.EqualTo("dep", "hr") => true
      case _ => false
    }
    assert(numCteSourceScans == expectedNumSourceScans)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(2, 200, "software"), // unchanged
        Row(3, 300, "hr")))      // unchanged (pk 3 not in source)
  }

  test("delete target is not replaced by a same-named CTE") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |{ "pk": 4, "salary": 400, "dep": "software" }
        |{ "pk": 5, "salary": 500, "dep": "hr" }
        |""".stripMargin)
    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 10, 'hr'), (2, 20, 'software'), " +
      "(3, 30, 'hr')")
    // Make the unqualified table name resolve to the target table.
    sql(s"USE cat.${namespace.mkString(".")}")
    val target = ident.name

    // The CTE shadows the target table name only inside the subquery. The statement must delete
    // from the table it names, not from the table that the CTE reads.
    Seq("CORRECTED", "LEGACY", "EXCEPTION").zipWithIndex.foreach { case (policy, i) =>
      val pk = i + 1
      withSQLConf(SQLConf.LEGACY_CTE_PRECEDENCE_POLICY.key -> policy) {
        sql(
          s"""WITH $target AS (TABLE $sourceNameAsString)
             |DELETE FROM $target WHERE pk IN (SELECT pk FROM $target WHERE salary = ${pk * 10})
             |""".stripMargin)
      }
      // The named table is loaded with the write privileges of the statement.
      assertLastTransactionWriteLoadOptions()
      checkAnswer(
        sql(s"SELECT pk FROM $tableNameAsString"),
        (pk + 1 to 5).map(Row(_)))
    }
    checkAnswer(
      sql(s"SELECT * FROM $sourceNameAsString"),
      Seq(Row(1, 10, "hr"), Row(2, 20, "software"), Row(3, 30, "hr")))

    // A CTE body that is not a bare table reference, and a target with a table alias.
    sql(
      s"""WITH $target AS (SELECT * FROM $tableNameAsString WHERE salary > 450)
         |DELETE FROM $target AS t WHERE t.pk IN (SELECT pk FROM $target)
         |""".stripMargin)
    assertLastTransactionWriteLoadOptions()
    checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Row(4, 400, "software") :: Nil)
  }

  test("delete target is not replaced by a same-named recursive CTE") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)
    // Make the unqualified table name resolve to the target table.
    sql(s"USE cat.${namespace.mkString(".")}")
    val target = ident.name

    // The recursive CTE shadows the target table name only inside its own body and the
    // subquery, where it returns 1 and 2. The statement must delete these rows from the table it
    // names.
    sql(
      s"""WITH RECURSIVE $target(pk) AS (
         |  SELECT 1 UNION ALL SELECT pk + 1 FROM $target WHERE pk < 2
         |) DELETE FROM $target WHERE pk IN (SELECT pk FROM $target)
         |""".stripMargin)
    assertLastTransactionWriteLoadOptions()
    checkAnswer(sql(s"SELECT pk FROM $tableNameAsString"), Row(3) :: Nil)
  }

  test("delete target that matches only a CTE is not found") {
    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 10, 'hr'), (2, 20, 'software')")
    // Look up the unqualified target in the namespace of the table that the CTE reads.
    sql(s"USE cat.${namespace.mkString(".")}")

    // No table or view has the name of the CTE, so the target is not found, whatever the CTE
    // body is. The statement must not delete from the table that the CTE reads.
    Seq(
      s"TABLE $sourceNameAsString",
      s"SELECT * FROM $sourceNameAsString WHERE salary > 10").foreach { cteBody =>
      val query = s"WITH cte_only AS ($cteBody) " +
        "DELETE FROM cte_only WHERE pk IN (SELECT pk FROM cte_only)"
      val start = query.indexOf("DELETE FROM cte_only") + "DELETE FROM ".length
      checkError(
        exception = intercept[AnalysisException](sql(query)),
        condition = "TABLE_OR_VIEW_NOT_FOUND",
        parameters = Map("relationName" -> "`cte_only`"),
        context = ExpectedContext(fragment = "cte_only", start = start, stop = start + 7))
    }
    checkAnswer(
      sql(s"SELECT * FROM $sourceNameAsString"),
      Seq(Row(1, 10, "hr"), Row(2, 20, "software")))
  }

  test("delete target is replaced by a same-named CTE with the legacy config") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)
    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 10, 'hr'), (2, 20, 'software')")
    // Make the unqualified table name resolve to the target table.
    sql(s"USE cat.${namespace.mkString(".")}")
    val target = ident.name

    // With the legacy config, the statement deletes from the table that the CTE reads, not from
    // the table it names.
    withSQLConf(SQLConf.LEGACY_CTE_SUBSTITUTE_DML_TARGET.key -> "true") {
      sql(
        s"""WITH $target AS (TABLE $sourceNameAsString)
           |DELETE FROM $target WHERE pk IN (SELECT pk FROM $target WHERE salary = 10)
           |""".stripMargin)
    }
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(Row(1, 100, "hr"), Row(2, 200, "software")))
    checkAnswer(sql(s"SELECT * FROM $sourceNameAsString"), Row(2, 20, "software") :: Nil)
  }

  test("delete using view with transactional checks") {
    withView("temp_view") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |""".stripMargin)

      sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
      sql(s"INSERT INTO $sourceNameAsString VALUES (1, 150, 'hr'), (4, 400, 'finance')")

      sql(
        s"""CREATE VIEW temp_view AS
           |SELECT pk FROM $sourceNameAsString WHERE dep = 'hr'
           |""".stripMargin)

      val (txn, txnTables) = executeTransaction {
        sql(s"DELETE FROM $tableNameAsString WHERE pk IN (SELECT pk FROM temp_view)")
      }

      assert(txn.currentState == Committed)
      assert(txn.isClosed)
      assert(txnTables.size == 2)
      assert(table.version() == "2")

      val targetTxnTable = txnTables(tableNameAsString)
      val expectedNumTargetScans = if (deltaBasedDelete) 1 else 2
      assert(targetTxnTable.scanEvents.size == expectedNumTargetScans)

      val sourceTxnTable = txnTables(sourceNameAsString)
      val expectedNumSourceScans = if (deltaBasedDelete) 1 else 2
      assert(sourceTxnTable.scanEvents.size == expectedNumSourceScans)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(2, 200, "software"), // unchanged
          Row(3, 300, "hr")))      // unchanged (pk 3 not in source)
    }
  }

  test("EXPLAIN DELETE SQL with transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    sql(s"EXPLAIN DELETE FROM $tableNameAsString WHERE dep = 'hr'")

    // EXPLAIN should not start a new transaction
    assert(catalog.transaction === null)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr"),
        Row(2, 200, "software")))
  }

  test("delete with NOT IN over empty subquery") {
    withTempView("empty_subq") {
      createAndInitTable("pk INT NOT NULL, id INT NOT NULL, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hr" }
          |{ "pk": 3, "id": 3, "dep": "hr" }
          |""".stripMargin)

      Seq.empty[Int].toDF("v").createOrReplaceTempView("empty_subq")

      // The filter gets replaced by an EmptyRelation in the ReplaceData executed plan, which hides
      // the executed BatchScan and prevents computing numDeletedRows using numOutputRows of the
      // scan node.
      validateDelete(
        sql(s"""DELETE FROM $tableNameAsString
           |WHERE id NOT IN (SELECT v FROM empty_subq)
           |""".stripMargin),
        numDeletedRows = if (deltaBasedDelete) 3 else -1,
        numCopiedRows = 0)

      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Nil)
    }
  }

  private def executeDeleteWithFilters(query: String): Unit = {
    val executedPlan = executeAndKeepPlan {
      sql(query)
    }

    executedPlan match {
      case _: DeleteFromTableExec =>
        // OK
      case other =>
        fail("unexpected executed plan: " + other)
    }
  }

  test("SPARK-58008: delete with dynamic options") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    // Use salary < 200 (LessThan) rather than pk = 1 (EqualTo) so the optimizer does not
    // replace the row-level plan with a filter-only deleteWhere call via
    // OptimizeMetadataOnlyDeleteFromTable (canDeleteWhere returns false for LessThan).
    checkRowLevelOperationOptions(
      sql(s"DELETE FROM $tableNameAsString WITH " +
        s"(`load-option` = 'load-value', `write-option` = 'write-value') WHERE salary < 200"),
      "load-option" -> "load-value",
      "write-option" -> "write-value")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 200, "software") :: Nil)
  }

  test("SPARK-58008: delete with dynamic options and a subquery on the same table") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    checkRowLevelOperationOptions(
      sql(s"DELETE FROM $tableNameAsString WITH (`write.split-size` = 10) " +
        s"WHERE pk IN (SELECT pk FROM $tableNameAsString WHERE dep = 'hr')"),
      "write.split-size" -> "10")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 200, "software") :: Nil)
  }

  test("SPARK-58008: delete with dynamic options and a CTE") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    checkRowLevelOperationOptions(
      sql(s"""WITH cte AS (
             |  SELECT pk FROM $tableNameAsString WHERE dep = 'hr'
             |)
             |DELETE FROM $tableNameAsString WITH (`write.split-size` = 10)
             |WHERE pk IN (SELECT pk FROM cte)""".stripMargin),
      "write.split-size" -> "10")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 200, "software") :: Nil)
  }

  test("SPARK-58008: delete with dynamic options on the deleteWhere path") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    // dep = 'hr' is an EqualTo on the partition column. OptimizeMetadataOnlyDeleteFromTable
    // converts the row-level plan to a deleteWhere call. Verify options flow into the exec.
    val Seq(qe) = withQueryExecutionsCaptured(spark) {
      sql(s"DELETE FROM $tableNameAsString WITH " +
        s"(`load-option` = 'load-value', `write-option` = 'write-value') WHERE dep = 'hr'")
    }
    val exec = qe.executedPlan.collectFirst {
      case e: DeleteFromTableExec => e
    }.getOrElse(fail("expected DeleteFromTableExec for the metadata-only deleteWhere path"))
    assert(exec.options.get("load-option") === "load-value")
    assert(exec.options.get("write-option") === "write-value")
    val v2Table = exec.table.asInstanceOf[InMemoryRowLevelOperationTable]
    assert(v2Table.lastDeleteOptions.get("load-option") === "load-value")
    assert(v2Table.lastDeleteOptions.get("write-option") === "write-value")
    assertLastTransactionWriteLoadOptions(
      "load-option" -> "load-value",
      "write-option" -> "write-value")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 200, "software") :: Nil)
  }

  test("SPARK-58008: delete all rows with dynamic options") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    // DELETE with no WHERE: RewriteDeleteFromTable leaves the plan unrewritten (TruncatableTable
    // short-circuit). DataSourceV2Strategy then matches SupportsDeleteV2.canDeleteWhere(AlwaysTrue)
    // and produces DeleteFromTableExec, carrying the WITH-clause options through r.options.
    val Seq(qe) = withQueryExecutionsCaptured(spark) {
      sql(s"DELETE FROM $tableNameAsString WITH (`write.split-size` = 10)")
    }
    val exec = qe.executedPlan.collectFirst {
      case e: DeleteFromTableExec => e
    }.getOrElse(fail("expected DeleteFromTableExec for the delete-all path"))
    assert(exec.options.get("write.split-size") === "10",
      "options must reach DeleteFromTableExec on the delete-all path")
    assert(exec.table.asInstanceOf[InMemoryRowLevelOperationTable].lastDeleteOptions
      .get("write.split-size") === "10",
      "options must be forwarded to SupportsDeleteV2.deleteWhere(predicates, options)")

    checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Nil)
  }

  test("SPARK-58008: delete all rows with dynamic options on the truncate path") {
    // Use a TruncatableTable-only fixture (no SupportsDeleteV2) so that DELETE with no WHERE
    // is planned as TruncateTableExec (not DeleteFromTableExec).
    withSQLConf(
        "spark.sql.catalog.trunccat" ->
          classOf[InMemoryTruncatableOnlyTableCatalog].getName,
        "spark.sql.catalog.trunccat.tableStateOptionKeys" -> "load-option") {
      withTable("trunccat.ns.tbl") {
        sql("CREATE TABLE trunccat.ns.tbl (pk INT NOT NULL, dep STRING) USING foo")
        sql("INSERT INTO trunccat.ns.tbl VALUES (1, 'hr'), (2, 'software')")
        val truncCatalog = spark.sessionState.catalogManager
          .catalog("trunccat").asInstanceOf[InMemoryTruncatableOnlyTableCatalog]
        truncCatalog.resetLoadTableCalls()

        var result: DataFrame = null
        val Seq(qe) = withQueryExecutionsCaptured(spark) {
          result = sql("DELETE FROM trunccat.ns.tbl WITH " +
            "(`load-option` = 'load-value', `write-option` = 'write-value')")
        }
        assert(result.schema === StructType(Seq(
          StructField("num_affected_rows", LongType, nullable = false))))
        checkAnswer(result.select("num_affected_rows"), Row(-1L))

        val exec = qe.executedPlan.collectFirst {
          case e: TruncateTableExec => e
        }.getOrElse(fail("expected TruncateTableExec for the truncate path"))
        assert(exec.options.get("load-option") === "load-value")
        assert(exec.options.get("write-option") === "write-value")

        val targetLoads = truncCatalog.loadTableCalls.filter {
          case (context, options) =>
            context.writePrivileges() === java.util.Set.of(TableWritePrivilege.DELETE) &&
              options.get("load-option") == "load-value" &&
              options.get("write-option") == null &&
              options.size() == 1
        }
        assert(targetLoads.nonEmpty, "target loadTable did not receive truncate state options")

        val truncTable = truncCatalog
          .loadTable(org.apache.spark.sql.connector.catalog.Identifier.of(
            Array("ns"), "tbl"))
          .asInstanceOf[InMemoryTruncatableOnlyTable]
        assert(truncTable.lastTruncateOptions.get("load-option") === "load-value")
        assert(truncTable.lastTruncateOptions.get("write-option") === "write-value")

        checkAnswer(spark.table("trunccat.ns.tbl"), Nil)
      }
    }
  }

  test("SPARK-62908: delete evaluates a Python UDF in the condition once") {
    assume(shouldTestPythonUDFs)
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "hr" }
        |{ "pk": 3, "id": 3, "dep": "software" }
        |""".stripMargin)

    withUserDefinedFunction("pyudf" -> true) {
      registerTestUDF(TestPythonUDF(name = "pyudf"), spark)
      val Seq(qe) = withQueryExecutionsCaptured(spark) {
        sql(s"DELETE FROM $tableNameAsString WHERE pyudf(pk) = 2")
      }
      val evals = qe.optimizedPlan.collect { case e: BatchEvalPython => e }
      assert(evals.size === 1, qe.optimizedPlan)
    }

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 1, "hr") :: Row(3, 3, "software") :: Nil)
  }

  private def executeDeleteWithRewrite(
      query: String,
      numDeletedRows: Long,
      numCopiedRows: Long): Unit = {
    var result: DataFrame = null
    val executedPlan = executeAndKeepPlan {
      result = sql(query)
    }

    executedPlan match {
      case _: ReplaceDataExec =>
        // OK
      case _: WriteDeltaExec =>
        // OK
      case other =>
        fail("unexpected executed plan: " + other)
    }

    validateDelete(result, numDeletedRows, numCopiedRows)
  }
}
