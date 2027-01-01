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

import org.apache.spark.SparkRuntimeException
import org.apache.spark.internal.config
import org.apache.spark.sql.{sources, AnalysisException, DataFrame, Row}
import org.apache.spark.sql.QueryTest.withQueryExecutionsCaptured
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.plans.logical.{ReplaceData, WriteDelta}
import org.apache.spark.sql.catalyst.trees.TreePattern.WITH_EXPRESSION
import org.apache.spark.sql.catalyst.util.CharVarcharReadMode
import org.apache.spark.sql.connector.catalog.{Aborted, Column, ColumnDefaultValue, Committed, InMemoryTable, TableChange}
import org.apache.spark.sql.connector.expressions.{GeneralScalarExpression, LiteralValue, Transform}
import org.apache.spark.sql.connector.write.UpdateSummary
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, LongType, StringType, StructField, StructType}

abstract class UpdateTableSuiteBase extends RowLevelOperationSuiteBase {

  import testImplicits._

  protected def deltaBasedUpdate: Boolean = false

  protected def getUpdateSummary(): UpdateSummary = {
    val t = catalog.loadTable(ident).asInstanceOf[InMemoryTable]
    t.commits.last.writeSummary.get.asInstanceOf[UpdateSummary]
  }

  private def checkUpdateMetrics(
      numUpdatedRows: Long,
      numCopiedRows: Long): Unit = {
    val summary = getUpdateSummary()
    assert(summary.numUpdatedRows() === numUpdatedRows,
      s"Expected numUpdatedRows=$numUpdatedRows, got ${summary.numUpdatedRows()}")
    val expectedCopied = if (deltaBasedUpdate) 0L else numCopiedRows
    assert(summary.numCopiedRows() === expectedCopied,
      s"Expected numCopiedRows=$expectedCopied, got ${summary.numCopiedRows()}")
  }

  protected def validateUpdate(
      result: DataFrame,
      numUpdatedRows: Long,
      numCopiedRows: Long): DataFrame = {
    assert(result.schema === StructType(Seq(
      StructField("num_affected_rows", LongType, nullable = false))))
    checkAnswer(result, Row(numUpdatedRows))
    checkUpdateMetrics(numUpdatedRows, numCopiedRows)
    result
  }

  test("update table containing added column with default value") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    sql(s"ALTER TABLE $tableNameAsString ADD COLUMN txt STRING DEFAULT 'initial-text'")

    append("pk INT, salary INT, dep STRING, txt STRING",
      """{ "pk": 3, "salary": 300, "dep": "hr", "txt": "explicit-text" }
        |{ "pk": 4, "salary": 400, "dep": "software", "txt": "explicit-text" }
        |{ "pk": 5, "salary": 500, "dep": "hr" }
        |""".stripMargin)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr", "initial-text"),
        Row(2, 200, "software", "initial-text"),
        Row(3, 300, "hr", "explicit-text"),
        Row(4, 400, "software", "explicit-text"),
        Row(5, 500, "hr", null)))

    sql(s"ALTER TABLE $tableNameAsString ALTER COLUMN txt SET DEFAULT 'new-text'")

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET txt = DEFAULT WHERE pk IN (2, 8, 11)"),
      numUpdatedRows = 1,
      numCopiedRows = 1)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr", "initial-text"),
        Row(2, 200, "software", "new-text"),
        Row(3, 300, "hr", "explicit-text"),
        Row(4, 400, "software", "explicit-text"),
        Row(5, 500, "hr", null)))
  }

  test("update table with expression-based default values") {
    val columns = Array(
      Column.create("pk", IntegerType, false),
      Column.create("salary", IntegerType),
      Column.create("dep", StringType))
    createTable(columns, Array.empty[Transform])

    append("pk INT, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    val addColumn = TableChange.addColumn(
      Array("value"),
      IntegerType,
      false, /* not nullable */
      null, /* no comment */
      null, /* no position */
      new ColumnDefaultValue(
        new GeneralScalarExpression(
          "+",
          Array(LiteralValue(100, IntegerType), LiteralValue(23, IntegerType))),
        LiteralValue(123, IntegerType)))
    catalog.alterTable(ident, addColumn)

    append("pk INT, salary INT, dep STRING, value INT",
      """{ "pk": 4, "salary": 400, "dep": "hr", "value": -4 }
        |{ "pk": 5, "salary": 500, "dep": "hr", "value": -5 }
        |""".stripMargin)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr", 123),
        Row(2, 200, "software", 123),
        Row(3, 300, "hr", 123),
        Row(4, 400, "hr", -4),
        Row(5, 500, "hr", -5)))

    sql(s"UPDATE $tableNameAsString SET value = DEFAULT WHERE pk >= 5")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr", 123),
        Row(2, 200, "software", 123),
        Row(3, 300, "hr", 123),
        Row(4, 400, "hr", -4),
        Row(5, 500, "hr", 123)))
  }

  test("EXPLAIN only update") {
    createAndInitTable("pk INT NOT NULL, dep STRING", """{ "pk": 1, "dep": "hr" }""")

    sql(s"EXPLAIN UPDATE $tableNameAsString SET dep = 'invalid' WHERE pk = 1")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, "hr") :: Nil)
  }

  test("update empty tables") {
    createTable("pk INT NOT NULL, salary INT, dep STRING")

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET dep = 'invalid' WHERE salary <= 1"),
      numUpdatedRows = 0,
      numCopiedRows = 0)

    checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Nil)
  }

  test("update with basic filters") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET dep = 'invalid' WHERE salary <= 100"),
      numUpdatedRows = 1,
      numCopiedRows = 1)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 100, "invalid") :: Row(2, 200, "software") :: Row(3, 300, "hr") :: Nil)
  }

  test("SPARK-59962: update with a condition reading a computed value twice") {
    // BETWEEN reads `salary + pk` twice. The condition keeps no `With`, and the group filter
    // condition, only evaluated in the runtime group filter, keeps it for that filter to
    // memoize; with the filter, a group-based update copies none of the `hr` rows. One that
    // gains nothing from memoizing is still inlined there, so a condition that folds to true
    // leaves a true group filter condition.
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    var result: DataFrame = null
    val (cond, groupFilterCond) = executeAndKeepConditions {
      result = sql(
        s"UPDATE $tableNameAsString SET dep = 'x' WHERE (salary + pk) BETWEEN 150 AND 250")
    }
    validateUpdate(result, numUpdatedRows = 1, numCopiedRows = 0)
    assert(!cond.containsPattern(WITH_EXPRESSION), s"condition: $cond")
    assert(groupFilterCond.exists(_.containsPattern(WITH_EXPRESSION)),
      s"group filter condition: $groupFilterCond")
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 100, "hr") :: Row(2, 200, "x") :: Row(3, 300, "hr") :: Nil)

    val (_, constantGroupFilterCond) = executeAndKeepConditions {
      sql(s"UPDATE $tableNameAsString SET dep = 'y' WHERE 1 BETWEEN 0 AND 2")
    }
    assert(constantGroupFilterCond.contains(TrueLiteral),
      s"group filter condition: $constantGroupFilterCond")
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 100, "y") :: Row(2, 200, "y") :: Row(3, 300, "y") :: Nil)
  }

  test("update with aliases") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString AS t SET t.salary = -1 " +
        "WHERE t.salary <= 100 OR t.dep = 'hr'"),
      numUpdatedRows = 2,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 200, "software") :: Row(3, -1, "hr") :: Nil)
  }

  test("update aligns assignments") {
    createAndInitTable("pk INT NOT NULL, c1 INT, c2 INT, dep STRING",
      """{ "pk": 1, "c1": 11, "c2": 111, "dep": "hr" }
        |{ "pk": 2, "c1": 22, "c2": 222, "dep": "hr" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET `c2` = c2 - 2, c1 = `c1` - 1 WHERE pk <=> 1"),
      numUpdatedRows = 1,
      numCopiedRows = 1)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 10, 109, "hr") :: Row(2, 22, 222, "hr") :: Nil)
  }

  test("SPARK-60978: update keeps columns whose names differ only by case") {
    // such a table can only be created and read in a case-sensitive session
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      createAndInitTable("pk INT NOT NULL, salary INT, SALARY INT, dep STRING",
        """{ "pk": 1, "salary": 100, "SALARY": 200, "dep": "hr" }
          |{ "pk": 2, "salary": 300, "SALARY": 400, "dep": "hr" }
          |""".stripMargin)
    }

    // the statement does not name the colliding columns so it is not ambiguous
    sql(s"UPDATE $tableNameAsString SET pk = 3 WHERE pk = 1")

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(3, 100, 200, "hr") :: Row(2, 300, 400, "hr") :: Nil)
    }
  }

  test("SPARK-60979: update keeps columns whose names differ only by case and type") {
    // such a table can only be created and read in a case-sensitive session
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      createAndInitTable("pk INT NOT NULL, salary INT NOT NULL, SALARY STRING, dep STRING",
        """{ "pk": 1, "salary": 100, "SALARY": null, "dep": "hr" }
          |{ "pk": 2, "salary": 300, "SALARY": "x", "dep": "hr" }
          |""".stripMargin)
    }

    // the statement does not name the colliding columns so it is not ambiguous
    sql(s"UPDATE $tableNameAsString SET pk = 3 WHERE pk = 1")

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(3, 100, null, "hr") :: Row(2, 300, "x", "hr") :: Nil)
    }
  }

  test("update non-existing records") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "hardware" }
        |{ "pk": 3, "salary": null, "dep": "hr" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE salary > 1000"),
      numUpdatedRows = 0,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 100, "hr") :: Row(2, 200, "hardware") :: Row(3, null, "hr") :: Nil)
  }

  test("update with literal false condition") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "hardware" }
        |{ "pk": 3, "salary": null, "dep": "hr" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE false"),
      numUpdatedRows = 0,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 100, "hr") :: Row(2, 200, "hardware") :: Row(3, null, "hr") :: Nil)
  }

  test("update with literal true condition") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "hardware" }
        |{ "pk": 3, "salary": null, "dep": "hr" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE true"),
      numUpdatedRows = 3,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, -1, "hardware") :: Row(3, -1, "hr") :: Nil)
  }

  test("update without condition") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "hardware" }
        |{ "pk": 3, "salary": null, "dep": "hr" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET salary = -1"),
      numUpdatedRows = 3,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, -1, "hardware") :: Row(3, -1, "hr") :: Nil)
  }

  test("update with NULL conditions on partition columns") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": null }
        |{ "pk": 2, "salary": 200, "dep": "hr" }
        |{ "pk": 3, "salary": 300, "dep": "hardware" }
        |""".stripMargin)

    // should not update any rows as NULL is never equal to NULL
    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE dep = NULL"),
      numUpdatedRows = 0,
      numCopiedRows = 0)
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 100, null) :: Row(2, 200, "hr") :: Row(3, 300, "hardware") :: Nil)

    // should update one matching row with a null-safe condition
    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE dep <=> NULL"),
      numUpdatedRows = 1,
      numCopiedRows = 0)
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, null) :: Row(2, 200, "hr") :: Row(3, 300, "hardware") :: Nil)
  }

  test("update with NULL conditions on data columns") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": null, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "hr" }
        |{ "pk": 3, "salary": 300, "dep": "hardware" }
        |""".stripMargin)

    // should not update any rows as NULL is never equal to NULL
    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET dep = 'invalid' WHERE salary = NULL"),
      numUpdatedRows = 0,
      numCopiedRows = 0)
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, null, "hr") :: Row(2, 200, "hr") :: Row(3, 300, "hardware") :: Nil)

    // should update one matching row with a null-safe condition
    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET dep = 'invalid' WHERE salary <=> NULL"),
      numUpdatedRows = 1,
      numCopiedRows = 1)
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, null, "invalid") :: Row(2, 200, "hr") :: Row(3, 300, "hardware") :: Nil)
  }

  test("update with IN and NOT IN predicates") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "hardware" }
        |{ "pk": 3, "salary": null, "dep": "hr" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE salary IN (100, null)"),
      numUpdatedRows = 1,
      numCopiedRows = 1)
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 200, "hardware") :: Row(3, null, "hr") :: Nil)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE salary NOT IN (null, 1)"),
      numUpdatedRows = 0,
      numCopiedRows = 0)
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 200, "hardware") :: Row(3, null, "hr") :: Nil)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET salary = 100 WHERE salary NOT IN (1, 10)"),
      numUpdatedRows = 2,
      numCopiedRows = 1)
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 100, "hr") :: Row(2, 100, "hardware") :: Row(3, null, "hr") :: Nil)
  }

  test("metric values are stable across stage retries") {
    // INJECT_SHUFFLE_FETCH_FAILURES corrupts the partition-0 task of the first successful
    // attempt of every shuffle map stage, so a downstream stage FetchFails and the producer
    // re-runs. UPDATE writer-side metrics live on the result stage (`metric.add(N)` at
    // end-of-task in WritingSparkTask), and ResultStage.findMissingPartitions only re-runs
    // partitions that haven't successfully completed, so the writer accumulator single-counts;
    // this test is regression coverage that retries don't break the SLAM-aware `UpdateSummary`.
    // It does not independently assert that a retry fired (there is no overcounting metric to
    // observe on the result stage).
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
          validateUpdate(
            sql(s"""UPDATE $tableNameAsString
               |SET salary = salary + 100
               |WHERE pk IN (SELECT pk FROM source)
               |""".stripMargin),
            numUpdatedRows = 2,
            numCopiedRows = 2)
        }

        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Seq(
            Row(1, 200, "hr"),
            Row(2, 300, "software"),
            Row(3, 300, "hr"),
            Row(4, 400, "software")))
      }
    }
  }

  test("update nested struct fields") {
    createAndInitTable(
      s"""pk INT NOT NULL,
         |s STRUCT<c1: INT, c2: STRUCT<a: ARRAY<INT>, m: MAP<STRING, STRING>>>,
         |dep STRING""".stripMargin,
      """{ "pk": 1, "s": { "c1": 2, "c2": { "a": [1,2], "m": { "a": "b" } } }, "dep": "hr" }""")

    // update primitive, array, map columns inside a struct
    validateUpdate(
      sql(s"UPDATE $tableNameAsString " +
        "SET s.c1 = -1, s.c2.m = map('k', 'v'), s.c2.a = array(-1)"),
      numUpdatedRows = 1,
      numCopiedRows = 0)
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, Row(-1, Row(Seq(-1), Map("k" -> "v"))), "hr") :: Nil)

    // set primitive, array, map columns to NULL (proper casts should be in inserted)
    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET s.c1 = NULL, s.c2 = NULL WHERE pk = 1"),
      numUpdatedRows = 1,
      numCopiedRows = 0)
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, Row(null, null), "hr") :: Nil)

    // assign an entire struct
    validateUpdate(
      sql(s"""UPDATE $tableNameAsString
         |SET s = named_struct('c1', 1, 'c2', named_struct('a', array(1), 'm', null))
         |""".stripMargin),
      numUpdatedRows = 1,
      numCopiedRows = 0)
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, Row(1, Row(Seq(1), null)), "hr") :: Nil)
  }

  test("update fields inside NULL structs") {
    createAndInitTable("pk INT NOT NULL, s STRUCT<n1: INT, n2: INT>, dep STRING",
      """{ "pk": 1, "s": null, "dep": "hr" }""")

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET s.n1 = -1 WHERE pk = 1"),
      numUpdatedRows = 1,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, Row(-1, null), "hr") :: Nil)
  }

  test("update refreshes relation cache") {
    withTempView("temp") {
      withCache("temp") {
        createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
          """{ "pk": 1, "salary": 100, "dep": "hr" }
            |{ "pk": 2, "salary": 100, "dep": "hr" }
            |{ "pk": 3, "salary": 200, "dep": "hardware" }
            |{ "pk": 4, "salary": 300, "dep": "hr" }
            |""".stripMargin)

        // define a view on top of the table
        val query = sql(s"SELECT * FROM $tableNameAsString WHERE salary = 100")
        query.createOrReplaceTempView("temp")

        // cache the view
        sql("CACHE TABLE temp")

        // verify the view returns expected results
        checkAnswer(
          sql("SELECT * FROM temp"),
          Row(1, 100, "hr") :: Row(2, 100, "hr") :: Nil)

        // update some records in the table
        validateUpdate(
          sql(s"UPDATE $tableNameAsString SET salary = salary + 10 WHERE salary <= 100"),
          numUpdatedRows = 2,
          numCopiedRows = 1)

        // verify the update was successful
        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Row(1, 110, "hr") ::
            Row(2, 110, "hr") ::
            Row(3, 200, "hardware") ::
            Row(4, 300, "hr") :: Nil)

        // verify the view reflects the changes in the table
        checkAnswer(sql("SELECT * FROM temp"), Nil)
      }
    }
  }

  test("update with conditions on nested columns") {
    createAndInitTable("pk INT NOT NULL, salary INT, complex STRUCT<c1:INT,c2:STRING>, dep STRING",
      """{ "pk": 1, "salary": 100, "complex": { "c1": 300, "c2": "v1" }, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "complex": { "c1": 200, "c2": "v2" }, "dep": "software" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE complex.c1 = salary + 200"),
      numUpdatedRows = 1,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, Row(300, "v1"), "hr") :: Row(2, 200, Row(200, "v2"), "software") :: Nil)
  }

  test("SPARK-60673: update with metadata columns in the condition and assignments") {
    // the metadata columns must be read even if the operation does not require them
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "hr" }
        |{ "pk": 3, "id": 1, "dep": "software" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET id = -1 WHERE _partition = 'hr' AND id < 2"),
      numUpdatedRows = 1,
      numCopiedRows = 1)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 2, "hr") :: Row(3, 1, "software") :: Nil)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString t SET t.id = t.index + 10 WHERE t.pk = 3"),
      numUpdatedRows = 1,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 2, "hr") :: Row(3, 10, "software") :: Nil)
  }

  test("SPARK-60721: update with assignments to metadata columns") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |""".stripMargin)

    Seq(
      s"UPDATE $tableNameAsString SET index = 5 WHERE pk = 1" -> "index",
      s"UPDATE $tableNameAsString t SET t.id = -1, t._partition = 'x' WHERE t.pk = 1" ->
        "_partition",
      // the implicit cast in the condition resolves the command in a later analyzer iteration
      s"UPDATE $tableNameAsString SET index = 5 WHERE id < 1.5" -> "index"
    ).foreach { case (updateStmt, metadataCol) =>
      val e = intercept[AnalysisException](sql(updateStmt))
      assert(e.getCondition == "DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS")
      assert(e.getMessage.contains(s"Cannot assign to metadata column '$metadataCol'"))
    }

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 1, "hr") :: Row(2, 2, "software") :: Nil)
  }

  test("SPARK-60721: update ignores assignments to metadata columns in legacy mode") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |""".stripMargin)

    withSQLConf(SQLConf.LEGACY_IGNORE_METADATA_COLUMN_ASSIGNMENTS.key -> "true") {
      sql(s"UPDATE $tableNameAsString SET id = -1, index = 5 WHERE pk = 1")
    }

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 2, "software") :: Nil)
  }

  test("SPARK-61683: update of a table accepting any schema rejects metadata column assignments") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |""".stripMargin)
    sql(s"ALTER TABLE $tableNameAsString SET TBLPROPERTIES ('accept-any-schema' = 'true')")

    // Spark does not align the assignments for such a table, so this SET clause lists every column
    // of the target table, including the metadata columns that AddMetadataColumns adds to it
    val updateStmt = s"UPDATE $tableNameAsString " +
      "SET pk = pk, id = -1, dep = dep, index = 5, _partition = _partition WHERE pk = 1"
    val e = intercept[AnalysisException](sql(updateStmt))
    assert(e.getCondition == "DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS")
    assert(e.getMessage.contains("Cannot assign to metadata column 'index'"))

    withSQLConf(SQLConf.LEGACY_IGNORE_METADATA_COLUMN_ASSIGNMENTS.key -> "true") {
      sql(updateStmt)
    }

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 2, "software") :: Nil)
  }

  test("update with IN subqueries") {
    withTempView("updated_id", "updated_dep") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hardware" }
          |{ "pk": 3, "id": null, "dep": "hr" }
          |""".stripMargin)

      val updatedIdDF = Seq(Some(0), Some(1), None).toDF()
      updatedIdDF.createOrReplaceTempView("updated_id")

      val updatedDepDF = Seq("software", "hr").toDF()
      updatedDepDF.createOrReplaceTempView("updated_dep")

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString
           |SET dep = 'invalid'
           |WHERE
           | id IN (SELECT * FROM updated_id)
           | AND
           | dep IN (SELECT * FROM updated_dep)
           |""".stripMargin),
        numUpdatedRows = 1,
        numCopiedRows = 1)
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "invalid") :: Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString
           |SET dep = 'invalid'
           |WHERE
           | id IS NULL
           | OR
           | id IN (SELECT value + 2 FROM updated_id)
           |""".stripMargin),
        numUpdatedRows = 2,
        numCopiedRows = 0)
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "invalid") :: Row(2, 2, "invalid") :: Row(3, null, "invalid") :: Nil)
    }
  }

  test("update with multi-column IN subqueries") {
    withTempView("updated_employee") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hardware" }
          |{ "pk": 3, "id": null, "dep": "hr" }
          |""".stripMargin)

      val updatedEmployeeDF = Seq((None, "hr"), (Some(1), "hr")).toDF()
      updatedEmployeeDF.createOrReplaceTempView("updated_employee")

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString
           |SET dep = 'invalid'
           |WHERE
           | (id, dep) IN (SELECT * FROM updated_employee)
           |""".stripMargin),
        numUpdatedRows = 1,
        numCopiedRows = 1)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "invalid") :: Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)
    }
  }

  test("update with NOT IN subqueries") {
    withTempView("updated_id", "updated_dep") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hardware" }
          |{ "pk": 3, "id": null, "dep": "hr" }
          |""".stripMargin)

      val updatedIdDF = Seq(Some(-1), Some(-2), None).toDF()
      updatedIdDF.createOrReplaceTempView("updated_id")

      val updatedDepDF = Seq("software", "hr").toDF()
      updatedDepDF.createOrReplaceTempView("updated_dep")

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString
           |SET dep = 'invalid'
           |WHERE
           | id NOT IN (SELECT * FROM updated_id)
           |""".stripMargin),
        numUpdatedRows = 0,
        numCopiedRows = 0)
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "hr") :: Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString
           |SET dep = 'invalid'
           |WHERE
           | id NOT IN (SELECT * FROM updated_id WHERE value IS NOT NULL)
           |""".stripMargin),
        numUpdatedRows = 2,
        numCopiedRows = 1)
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "invalid") :: Row(2, 2, "invalid") :: Row(3, null, "hr") :: Nil)

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString
           |SET dep = 'hr'
           |WHERE
           | id NOT IN (SELECT * FROM updated_id)
           | OR
           | dep IN ('software', 'invalid')
           |""".stripMargin),
        numUpdatedRows = 2,
        numCopiedRows = 0)
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "hr") :: Row(2, 2, "hr") :: Row(3, null, "hr") :: Nil)
    }
  }

  test("update with EXISTS subquery") {
    withTempView("updated_id", "updated_dep") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hardware" }
          |{ "pk": 3, "id": null, "dep": "hr" }
          |""".stripMargin)

      val updatedIdDF = Seq(Some(-1), Some(-2), None).toDF()
      updatedIdDF.createOrReplaceTempView("updated_id")

      val updatedDepDF = Seq("software", "hr").toDF()
      updatedDepDF.createOrReplaceTempView("updated_dep")

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString t
           |SET dep = 'invalid'
           |WHERE
           | EXISTS (SELECT 1 FROM updated_id d WHERE t.id = d.value)
           |""".stripMargin),
        numUpdatedRows = 0,
        numCopiedRows = 0)
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "hr") :: Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString t
           |SET dep = 'invalid'
           |WHERE
           | EXISTS (SELECT 1 FROM updated_id d WHERE t.id = d.value + 2)
           |""".stripMargin),
        numUpdatedRows = 1,
        numCopiedRows = 1)
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "invalid") :: Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString t
           |SET dep = 'invalid'
           |WHERE
           | EXISTS (SELECT 1 FROM updated_id d WHERE t.id = d.value) OR t.id IS NULL
           |""".stripMargin),
        numUpdatedRows = 1,
        numCopiedRows = 0)
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "invalid") :: Row(2, 2, "hardware") :: Row(3, null, "invalid") :: Nil)

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString t
           |SET dep = 'invalid'
           |WHERE
           | EXISTS (SELECT 1 FROM updated_id di WHERE t.id = di.value)
           | AND
           | EXISTS (SELECT 1 FROM updated_dep dd WHERE t.dep = dd.value)
           |""".stripMargin),
        numUpdatedRows = 0,
        numCopiedRows = 0)
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "invalid") :: Row(2, 2, "hardware") :: Row(3, null, "invalid") :: Nil)
    }
  }

  test("update with NOT EXISTS subquery") {
    withTempView("updated_id", "updated_dep") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hardware" }
          |{ "pk": 3, "id": null, "dep": "hr" }
          |""".stripMargin)

      val updatedIdDF = Seq(Some(-1), Some(-2), None).toDF()
      updatedIdDF.createOrReplaceTempView("updated_id")

      val updatedDepDF = Seq("software", "hr").toDF()
      updatedDepDF.createOrReplaceTempView("updated_dep")

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString t
           |SET dep = 'invalid'
           |WHERE
           | NOT EXISTS (SELECT 1 FROM updated_id di WHERE t.id = di.value + 2)
           | AND
           | NOT EXISTS (SELECT 1 FROM updated_dep dd WHERE t.dep = dd.value)
           |""".stripMargin),
        numUpdatedRows = 1,
        numCopiedRows = 0)
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "hr") :: Row(2, 2, "invalid") :: Row(3, null, "hr") :: Nil)

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString t
           |SET dep = 'invalid'
           |WHERE
           | NOT EXISTS (SELECT 1 FROM updated_id d WHERE t.id = d.value + 2)
           |""".stripMargin),
        numUpdatedRows = 2,
        numCopiedRows = 1)
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "hr") :: Row(2, 2, "invalid") :: Row(3, null, "invalid") :: Nil)

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString t
           |SET dep = 'invalid'
           |WHERE
           | NOT EXISTS (SELECT 1 FROM updated_id d WHERE t.id = d.value + 2)
           | OR
           | t.id = 1
           |""".stripMargin),
        numUpdatedRows = 3,
        numCopiedRows = 0)
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "invalid") :: Row(2, 2, "invalid") :: Row(3, null, "invalid") :: Nil)
    }
  }

  test("update with a scalar subquery") {
    withTempView("updated_id") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "hardware" }
          |{ "pk": 3, "id": null, "dep": "hr" }
          |""".stripMargin)

      val updatedIdDF = Seq(Some(1), Some(100), None).toDF()
      updatedIdDF.createOrReplaceTempView("updated_id")

      validateUpdate(
        sql(s"""UPDATE $tableNameAsString t
           |SET dep = 'invalid'
           |WHERE
           | id <= (SELECT min(value) FROM updated_id)
           |""".stripMargin),
        numUpdatedRows = 1,
        numCopiedRows = 1)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, "invalid") :: Row(2, 2, "hardware") :: Row(3, null, "hr") :: Nil)
    }
  }

  test("update with nondeterministic assignments") {
    createAndInitTable("pk INT NOT NULL, id INT, value DOUBLE, dep STRING",
      """{ "pk": 1, "id": 1, "value": 2.0, "dep": "hr" }
        |{ "pk": 2, "id": 2, "value": 2.0,  "dep": "software" }
        |{ "pk": 3, "id": 3, "value": 2.0, "dep": "hr" }
        |""".stripMargin)

    // rand() always generates values in [0, 1) range
    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET value = rand() WHERE id <= 2"),
      numUpdatedRows = 2,
      numCopiedRows = 1)

    checkAnswer(
      sql(s"SELECT count(*) FROM $tableNameAsString WHERE value < 2.0"),
      Row(2) :: Nil)
  }

  test("SPARK-53538: update with nondeterministic assignments and no wholestage codegen") {
    val extraColCount = SQLConf.get.wholeStageMaxNumFields - 4
    val schema = "pk INT NOT NULL, id INT, value DOUBLE, dep STRING, " +
      ((1 to extraColCount).map(i => s"col$i INT").mkString(", "))
    val data = (1 to 3).map { i =>
      s"""{ "pk": $i, "id": $i, "value": 2.0, "dep": "hr", """ +
        ((1 to extraColCount).map(j => s""""col$j": $i""").mkString(", ")) +
      "}"
    }.mkString("\n")
    createAndInitTable(schema, data)

    // rand() always generates values in [0, 1) range
    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET value = rand() WHERE id <= 2"),
      numUpdatedRows = 2,
      numCopiedRows = 1)

    checkAnswer(
      sql(s"SELECT count(*) FROM $tableNameAsString WHERE value < 2.0"),
      Row(2) :: Nil)
  }

  test("update with default values") {
    val idDefault = new ColumnDefaultValue("42", LiteralValue(42, IntegerType))
    val columns = Array(
      Column.create("pk", IntegerType, false, null, null),
      Column.create("id", IntegerType, true, null, idDefault, null),
      Column.create("dep", StringType, true, null, null))

    createTable(columns)

    append("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET id = DEFAULT WHERE dep = 'hr'"),
      numUpdatedRows = 2,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 42, "hr") :: Row(2, 2, "software") :: Row(3, 42, "hr") :: Nil)
  }

  test("update with current_timestamp default value using DEFAULT keyword") {
    sql(s"""CREATE TABLE $tableNameAsString
      | (pk INT NOT NULL, current_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP)
      |$extraTablePropertiesClause""".stripMargin)
    append("pk INT NOT NULL, current_timestamp TIMESTAMP",
      """{ "pk": 1, "i": false, "current_timestamp": "2023-01-01 10:00:00" }
        |{ "pk": 2, "i": true, "current_timestamp": "2023-01-01 11:00:00" }
        |""".stripMargin)

    val initialResult = sql(s"SELECT * FROM $tableNameAsString").collect()
    assert(initialResult.length == 2)
    val initialTimestamp1 = initialResult(0).getTimestamp(1)
    val initialTimestamp2 = initialResult(1).getTimestamp(1)

    sql(s"UPDATE $tableNameAsString SET current_timestamp = DEFAULT WHERE pk = 1")

    val updatedResult = sql(s"SELECT * FROM $tableNameAsString").collect()
    assert(updatedResult.length == 2)

    val updatedRow = updatedResult.find(_.getInt(0) == 1).get
    val unchangedRow = updatedResult.find(_.getInt(0) == 2).get

    // The timestamp should be different (newer) after the update for pk=1
    assert(updatedRow.getTimestamp(1).getTime > initialTimestamp1.getTime)
    // The timestamp should remain unchanged for pk=2
    assert(unchangedRow.getTimestamp(1).getTime == initialTimestamp2.getTime)
  }

  test("update char/varchar columns") {
    createTable("pk INT NOT NULL, s STRUCT<n_c: CHAR(3), n_vc: VARCHAR(5)>, dep STRING")

    append("pk INT NOT NULL, s STRUCT<n_c: STRING, n_vc: STRING>, dep STRING",
      """{ "pk": 1, "s": { "n_c": "aaa", "n_vc": "aaa" }, "dep": "hr" }
        |{ "pk": 2, "s": { "n_c": "bbb", "n_vc": "bbb" }, "dep": "software" }
        |{ "pk": 3, "s": { "n_c": "ccc", "n_vc": "ccc" }, "dep": "hr" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET s.n_c = 'x', s.n_vc = 'y' WHERE dep = 'hr'"),
      numUpdatedRows = 2,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, Row("x  ", "y"), "hr") ::
        Row(2, Row("bbb", "bbb"), "software") ::
        Row(3, Row("x  ", "y"), "hr") :: Nil)
  }

  test("SPARK-61970: update with a condition on a CHAR field of a struct") {
    createTable("pk INT NOT NULL, s STRUCT<c: CHAR(3)>, id INT, dep STRING")

    append("pk INT NOT NULL, s STRUCT<c: STRING>, id INT, dep STRING",
      """{ "pk": 1, "s": { "c": "a" }, "id": 1, "dep": "hr" }
        |{ "pk": 2, "s": { "c": "x" }, "id": 2, "dep": "software" }
        |{ "pk": 3, "s": { "c": "b" }, "id": 3, "dep": "hr" }
        |""".stripMargin)

    sql(s"UPDATE $tableNameAsString SET id = -1 WHERE s.c = 'a' OR s.c IN ('b', 'c')")

    checkAnswer(
      sql(s"SELECT pk, id FROM $tableNameAsString"),
      Row(1, -1) :: Row(2, 2) :: Row(3, -1) :: Nil)
  }

  test("SPARK-61462: update with a condition on a CHAR column") {
    createTable("pk INT NOT NULL, c CHAR(3), id INT, dep STRING")

    append("pk INT NOT NULL, c STRING, id INT, dep STRING",
      """{ "pk": 1, "c": "a", "id": 1, "dep": "hr" }
        |{ "pk": 2, "c": "x", "id": 2, "dep": "software" }
        |{ "pk": 3, "c": "b", "id": 3, "dep": "hr" }
        |""".stripMargin)

    // the new values that an UPDATE projects on top of the read relation are not paddings
    sql(s"UPDATE $tableNameAsString SET id = -1 WHERE c IN ('a', 'b', 'c')")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, "a  ", -1, "hr") :: Row(2, "x  ", 2, "software") :: Row(3, "b  ", -1, "hr") :: Nil)
  }

  test("SPARK-62675: update with a CHAR condition on a constant from a WITH RECURSIVE clause") {
    def createAndAppend(): Unit = {
      createTable("pk INT NOT NULL, c CHAR(5), dep STRING")
      append("pk INT NOT NULL, c STRING, dep STRING",
        """{ "pk": 1, "c": "US", "dep": "hr" }
          |{ "pk": 2, "c": "DE", "dep": "hr" }
          |{ "pk": 3, "c": "US", "dep": "software" }
          |""".stripMargin)
    }
    def update(cond: String): Unit = sql(
      s"""WITH RECURSIVE r(n) AS (
         |  SELECT 1
         |  UNION ALL
         |  SELECT n + 1 FROM r WHERE n < 3
         |), k AS (SELECT 'US' AS v)
         |UPDATE $tableNameAsString SET dep = 'x' WHERE pk IN (SELECT n FROM r) AND $cond
         |""".stripMargin)

    Seq("c = (SELECT v FROM k)", "c IN ('XX', (SELECT v FROM k))", "c IN (SELECT v FROM k)")
      .foreach { cond =>
        withClue(cond) {
          createAndAppend()
          update(cond)
          checkAnswer(
            sql(s"SELECT * FROM $tableNameAsString"),
            Row(1, "US   ", "x") :: Row(2, "DE   ", "hr") :: Row(3, "US   ", "x") :: Nil)
          sql(s"DROP TABLE $tableNameAsString")
        }
      }
  }

  test("SPARK-60708: update char/varchar table with metadata columns") {
    createTable("pk INT NOT NULL, id INT, dep STRING, name VARCHAR(10)")

    append("pk INT NOT NULL, id INT, dep STRING, name STRING",
      """{ "pk": 1, "id": 1, "dep": "hr", "name": "a" }
        |{ "pk": 2, "id": 2, "dep": "software", "name": "b" }
        |{ "pk": 3, "id": 3, "dep": "hr", "name": "c" }
        |""".stripMargin)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString SET id = -1 WHERE id IN (1, 2) AND _partition = 'hr'"),
      numUpdatedRows = 1,
      numCopiedRows = 1)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr", "a") :: Row(2, 2, "software", "b") :: Row(3, 3, "hr", "c") :: Nil)

    validateUpdate(
      sql(s"UPDATE $tableNameAsString t SET t.id = t.index + 10 WHERE t.pk = 2"),
      numUpdatedRows = 1,
      numCopiedRows = 0)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr", "a") :: Row(2, 10, "software", "b") :: Row(3, 3, "hr", "c") :: Nil)
  }

  test("SPARK-60708: update char/varchar table with an outer metadata reference") {
    createTable("pk INT NOT NULL, id INT, dep STRING, name VARCHAR(10)")

    append("pk INT NOT NULL, id INT, dep STRING, name STRING",
      """{ "pk": 1, "id": 1, "dep": "hr", "name": "a" }
        |{ "pk": 2, "id": 2, "dep": "software", "name": "b" }
        |{ "pk": 3, "id": 3, "dep": "hr", "name": "c" }
        |""".stripMargin)

    withTempView("deps") {
      Seq("hr").toDF("d").createOrReplaceTempView("deps")
      sql(s"UPDATE $tableNameAsString t SET id = -1 " +
        "WHERE id IN (1, 2) AND EXISTS (SELECT 1 FROM deps WHERE deps.d = t._partition)")
    }

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr", "a") :: Row(2, 2, "software", "b") :: Row(3, 3, "hr", "c") :: Nil)
  }

  test("SPARK-61479: update with conditions on CHAR columns stored without padding") {
    withTempView("updated") {
      createTable("pk INT NOT NULL, c CHAR(3), id INT, dep STRING")
      // read-side padding also covers values that are not padded in the storage, so the rows to
      // update must be found by comparing the padded values
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        append("pk INT NOT NULL, c STRING, id INT, dep STRING",
          """{ "pk": 1, "c": "a", "id": 1, "dep": "hr" }
            |{ "pk": 2, "c": "b", "id": 2, "dep": "software" }
            |{ "pk": 3, "c": "x", "id": 3, "dep": "hr" }
            |{ "pk": 4, "c": "y", "id": 4, "dep": "finance" }
            |""".stripMargin)
      }

      sql(s"UPDATE $tableNameAsString SET id = -1 WHERE c IN ('a', 'b', 'c')")

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, "a  ", -1, "hr") :: Row(2, "b  ", -1, "software") ::
          Row(3, "x  ", 3, "hr") :: Row(4, "y  ", 4, "finance") :: Nil)

      Seq("x  ").toDF("v").createOrReplaceTempView("updated")

      sql(s"UPDATE $tableNameAsString SET id = -2 WHERE c IN (SELECT v FROM updated)")

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, "a  ", -1, "hr") :: Row(2, "b  ", -1, "software") ::
          Row(3, "x  ", -2, "hr") :: Row(4, "y  ", 4, "finance") :: Nil)

      Seq("y  ").toDF("v").createOrReplaceTempView("updated")

      sql(
        s"""UPDATE $tableNameAsString t
           |SET id = -3
           |WHERE EXISTS (SELECT 1 FROM updated WHERE updated.v = t.c)
           |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, "a  ", -1, "hr") :: Row(2, "b  ", -1, "software") ::
          Row(3, "x  ", -2, "hr") :: Row(4, "y  ", -3, "finance") :: Nil)

      // only the conditions read the padded values, the rows keep what is stored
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        checkAnswer(
          sql(s"SELECT c FROM $tableNameAsString"),
          Row("a") :: Row("b") :: Row("x") :: Row("y") :: Nil)
      }
    }
  }

  test("SPARK-62939: update with an IN subquery returning a CHAR column of another length") {
    sql(s"CREATE TABLE $sourceNameAsString (v CHAR(5))")
    sql(s"INSERT INTO $sourceNameAsString VALUES ('hr'), ('zz')")

    // the target column is compared with the source column, both padded to the longer length,
    // whether it is the longer or the shorter one and whether its values are padded in the storage
    def checkUpdate(targetType: String, condition: String, updatedPks: Set[Int]): Unit = {
      createTable(s"pk INT NOT NULL, c $targetType, id INT, dep STRING")
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        append("pk INT NOT NULL, c STRING, id INT, dep STRING",
          """{ "pk": 1, "c": "hr", "id": 1, "dep": "hr" }
            |{ "pk": 2, "c": "sw", "id": 2, "dep": "software" }
            |""".stripMargin)
      }
      append("pk INT NOT NULL, c STRING, id INT, dep STRING",
        """{ "pk": 3, "c": "hr", "id": 3, "dep": "hr" }""")

      sql(s"UPDATE $tableNameAsString SET id = -1 WHERE $condition")

      checkAnswer(
        sql(s"SELECT pk, id FROM $tableNameAsString"),
        Seq(1, 2, 3).map(pk => Row(pk, if (updatedPks(pk)) -1 else pk)))
      // only the condition reads the padded values, the rows keep what is stored
      val padded = "hr".padTo(targetType.stripPrefix("CHAR(").stripSuffix(")").toInt, ' ')
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        checkAnswer(
          sql(s"SELECT pk, c FROM $tableNameAsString"),
          Row(1, "hr") :: Row(2, "sw") :: Row(3, padded) :: Nil)
      }
      catalog.dropTable(ident)
    }

    Seq("CHAR(8)", "CHAR(3)").foreach { targetType =>
      checkUpdate(targetType, s"c IN (SELECT v FROM $sourceNameAsString)", Set(1, 3))
      checkUpdate(targetType, s"c NOT IN (SELECT v FROM $sourceNameAsString)", Set(2))
    }
  }

  test("SPARK-61479: update with a condition on a CHAR partition column stored without padding") {
    createTable("pk INT NOT NULL, id INT, dep CHAR(8)")
    withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
      append("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "software" }
          |""".stripMargin)
    }

    sql(s"UPDATE $tableNameAsString SET id = -1 WHERE dep = 'hr'")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr      ") :: Row(2, 2, "software") :: Nil)
  }

  gridTest("SPARK-62532: update with a correlated subquery on the CHAR group key")(
      for {
        inScan <- Seq(false, true)
        groupFilter <- Seq(false, true)
      } yield (inScan, groupFilter)) { case (inScan, groupFilter) =>
    createTable("pk INT NOT NULL, id INT, dep CHAR(3)")
    withCharReadPadding(inScan) {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"INSERT INTO $tableNameAsString VALUES (1, 0, 'hr'), (2, 0, 'it')")
      }
      withSQLConf(
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
          SQLConf.RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED.key -> groupFilter.toString) {
        // Aligned assignments leave the padding on the target read. Inside EXISTS, the suffix
        // makes the pad space significant: a raw outer reference would match 'it!', not 'hr !'.
        val result = executeAndCheckTargetReadMode(
          s"""UPDATE $tableNameAsString t SET pk = pk, id = 1, dep = dep
             |WHERE EXISTS (SELECT 1 FROM VALUES ('hr !'), ('it!') AS d(v)
             |              WHERE concat(t.dep, '!') = d.v)""".stripMargin,
          Option.when(inScan)(CharVarcharReadMode.Padding))
        validateUpdate(result, numUpdatedRows = 1, numCopiedRows = if (groupFilter) 0 else 1)
      }
      checkAnswer(sql(s"SELECT pk, id FROM $tableNameAsString"), Seq(Row(1, 1), Row(2, 0)))
    }
  }

  gridTest("SPARK-61479, SPARK-62532: update with values read from CHAR and VARCHAR columns")(
      Seq(false, true)) { inScan =>
    createTable("pk INT NOT NULL, c CHAR(3), vc VARCHAR(3), id INT, v STRING, dep STRING")
    withCharReadPadding(inScan) {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        append("pk INT NOT NULL, c STRING, vc STRING, id INT, v STRING, dep STRING",
          """{ "pk": 1, "c": "a", "vc": "abc  ", "id": 1, "dep": "hr" }
            |{ "pk": 2, "c": "b", "vc": "x ", "id": 2, "dep": "software" }
            |""".stripMargin)
      }

      sql(s"UPDATE $tableNameAsString SET v = c, id = IF(c = 'a', 10, 20)")

      // The assignment reads a padded c. The unassigned columns retain their stored bytes.
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        checkAnswer(sql(s"SELECT pk, id, v, c, vc FROM $tableNameAsString"),
          Seq(Row(1, 10, "a  ", "a", "abc  "), Row(2, 20, "b  ", "b", "x ")))
      }

      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        // All assignments are already aligned: the target read supplies the old c and vc.
        // Execute with standard semantics off so a lookup at execution time would read vc raw.
        executeAndCheckTargetReadMode(
          s"""UPDATE $tableNameAsString SET pk = pk, c = CAST('k' AS CHAR(3)),
             |vc = CAST('z' AS VARCHAR(3)), id = length(c), v = concat('[', vc, ']'), dep = dep
             |""".stripMargin,
          Option.when(inScan)(CharVarcharReadMode.Check),
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> (!inScan).toString)
      }
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        checkAnswer(sql(s"SELECT pk, c, vc, id, v FROM $tableNameAsString"),
          Seq(Row(1, "k  ", "z", 3, "[abc]"), Row(2, "k  ", "z", 3, "[x ]")))
      }
    }
  }

  test("SPARK-61479: update reads CHAR columns as the read-side configs define") {
    createTable("pk INT NOT NULL, c CHAR(3), id INT, dep STRING")
    withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
      append("pk INT NOT NULL, c STRING, id INT, dep STRING",
        """{ "pk": 1, "c": "a", "id": 1, "dep": "hr" }
          |""".stripMargin)
    }

    Seq(
      Seq(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") -> 1,
      Seq(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") -> 1,
      Seq(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") -> 3,
      Seq(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") -> 3
    ).foreach { case (confs, expectedLength) =>
      withSQLConf(confs: _*) {
        sql(s"UPDATE $tableNameAsString SET id = length(c)")
      }
      checkAnswer(sql(s"SELECT id FROM $tableNameAsString"), Row(expectedLength))
    }
  }

  test("SPARK-61935: update checks NOT NULL for a Scala UDF with a primitive input") {
    withUserDefinedFunction("plus1" -> true) {
      spark.udf.register("plus1", (x: Int) => x + 1)
      createAndInitTable("pk INT NOT NULL, salary INT NOT NULL, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)
      val e = intercept[SparkRuntimeException] {
        sql(s"UPDATE $tableNameAsString SET salary = plus1(IF(pk = 1, NULL, salary)) WHERE pk = 1")
      }
      assert(e.getCondition == "NOT_NULL_ASSERT_VIOLATION")
    }
  }

  test("update with NOT NULL checks") {
    createAndInitTable("pk INT NOT NULL, s STRUCT<n_i: INT NOT NULL, n_l: LONG>, dep STRING",
      """{ "pk": 1, "s": { "n_i": 1, "n_l": 11 }, "dep": "hr" }
        |{ "pk": 2, "s": { "n_i": 2, "n_l": 22 }, "dep": "software" }
        |{ "pk": 3, "s": { "n_i": 3, "n_l": 33 }, "dep": "hr" }
        |""".stripMargin)

    checkError(
      exception = intercept[SparkRuntimeException] {
        sql(s"UPDATE $tableNameAsString SET s = named_struct('n_i', null, 'n_l', -1L) WHERE pk = 1")
      },
      condition = "NOT_NULL_ASSERT_VIOLATION",
      sqlState = "42000",
      parameters = Map("walkedTypePath" -> "\ns\nn_i\n"))
  }



  test("update table with recursive CTE") {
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
           |) UPDATE $tableNameAsString SET val = val + 1 WHERE val IN (SELECT val FROM s)
           |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(2),
          Row(9),
          Row(8),
          Row(5)))
    }
  }

  test("update with analysis failure and transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    val exception = intercept[AnalysisException] {
      sql(s"UPDATE $tableNameAsString SET invalid_column = -1")
    }

    assert(exception.getMessage.contains("invalid_column"))
    assert(catalog.lastTransaction.currentState == Aborted)
    assert(catalog.lastTransaction.isClosed)
  }

  test("update with CTE and transactional checks") {
    // create table
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    // create source table
    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 150, 'hr'), (4, 400, 'finance')")

    // update using CTE
    val (txn, txnTables) = executeTransaction {
      sql(
        s"""WITH cte AS (
           |  SELECT pk, salary + 50 AS adjusted_salary, dep
           |  FROM $sourceNameAsString
           |  WHERE salary > 100
           |)
           |UPDATE $tableNameAsString t
           |SET salary = -1
           |WHERE t.dep = 'hr' AND EXISTS (SELECT 1 FROM cte WHERE cte.pk = t.pk)
           |""".stripMargin)
    }

    // check txn was properly committed and closed
    assert(txn.currentState == Committed)
    assert(txn.isClosed)
    assert(txnTables.size == 2)
    assert(table.version() == "2")

    // check target table was scanned correctly
    val targetTxnTable = txnTables(tableNameAsString)
    val expectedNumTargetScans = if (deltaBasedUpdate) 2 else 3
    assert(targetTxnTable.scanEvents.size == expectedNumTargetScans)

    // check target table scans for UPDATE condition (dep = 'hr')
    val numUpdateTargetScans = targetTxnTable.scanEvents.flatten.count {
      case sources.EqualTo("dep", "hr") => true
      case _ => false
    }
    assert(numUpdateTargetScans == expectedNumTargetScans)

    // check source table was scanned correctly
    val sourceTxnTable = txnTables(sourceNameAsString)
    val expectedNumSourceScans = if (deltaBasedUpdate) 2 else 4
    assert(sourceTxnTable.scanEvents.size == expectedNumSourceScans)

    // check source table scans in CTE (salary > 100)
    val numCteSourceScans = sourceTxnTable.scanEvents.flatten.count {
      case sources.GreaterThan("salary", 100) => true
      case _ => false
    }
    assert(numCteSourceScans == expectedNumSourceScans)

    // check txn state was propagated correctly
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, -1, "hr"), // updated
        Row(2, 200, "software"), // unchanged
        Row(3, 300, "hr"))) // unchanged (no matching pk in source)
  }

  test("update target is not replaced by a same-named CTE") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)
    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 10, 'hr'), (2, 20, 'software')")
    // Make the unqualified table name resolve to the target table.
    sql(s"USE cat.${namespace.mkString(".")}")
    val target = ident.name

    // The CTE shadows the target table name only inside the subquery. The statement must update
    // the table it names, not the table that the CTE reads.
    sql(
      s"""WITH $target AS (TABLE $sourceNameAsString)
         |UPDATE $target SET salary = -1 WHERE pk IN (SELECT pk FROM $target WHERE salary = 10)
         |""".stripMargin)
    // The named table is loaded with the write privileges of the statement. A target named by a
    // non-literal IDENTIFIER clause, as below, is not known before the analysis, so the statement
    // does not run in a transaction to check.
    assertLastTransactionWriteLoadOptions()
    // The same holds for a target named by a non-literal IDENTIFIER clause.
    sql(
      s"""WITH $target AS (TABLE $sourceNameAsString)
         |UPDATE IDENTIFIER(concat('$target', '')) SET salary = -2
         |WHERE pk IN (SELECT pk FROM $target WHERE salary = 20)
         |""".stripMargin)
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(Row(1, -1, "hr"), Row(2, -2, "software"), Row(3, 300, "hr")))
    checkAnswer(
      sql(s"SELECT * FROM $sourceNameAsString"),
      Seq(Row(1, 10, "hr"), Row(2, 20, "software")))

    // A CTE body that is not a bare table reference, and a target with a table alias.
    sql(
      s"""WITH $target AS (SELECT * FROM $tableNameAsString WHERE dep = 'hr')
         |UPDATE $target AS t SET t.salary = t.salary + 1 WHERE t.pk IN (SELECT pk FROM $target)
         |""".stripMargin)
    assertLastTransactionWriteLoadOptions()
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(Row(1, 0, "hr"), Row(2, -2, "software"), Row(3, 301, "hr")))
  }

  test("update target that matches only a CTE is not found") {
    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 10, 'hr'), (2, 20, 'software')")
    // Look up the unqualified target in the namespace of the table that the CTE reads.
    sql(s"USE cat.${namespace.mkString(".")}")

    // No table or view has the name of the CTE, so the target is not found, whatever the CTE
    // body is. The statement must not update the table that the CTE reads.
    Seq(
      s"TABLE $sourceNameAsString",
      s"SELECT * FROM $sourceNameAsString WHERE salary > 10").foreach { cteBody =>
      val query = s"WITH cte_only AS ($cteBody) " +
        "UPDATE cte_only SET salary = -1 WHERE pk IN (SELECT pk FROM cte_only)"
      val start = query.indexOf("UPDATE cte_only") + "UPDATE ".length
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

  test("update target is replaced by a same-named CTE with the legacy config") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)
    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 10, 'hr'), (2, 20, 'software')")
    // Make the unqualified table name resolve to the target table.
    sql(s"USE cat.${namespace.mkString(".")}")
    val target = ident.name

    // With the legacy config, the statement updates the table that the CTE reads, not the table
    // it names.
    withSQLConf(SQLConf.LEGACY_CTE_SUBSTITUTE_DML_TARGET.key -> "true") {
      sql(
        s"""WITH $target AS (TABLE $sourceNameAsString)
           |UPDATE $target SET salary = -1 WHERE pk IN (SELECT pk FROM $target WHERE salary = 10)
           |""".stripMargin)
    }
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(Row(1, 100, "hr"), Row(2, 200, "software")))
    checkAnswer(
      sql(s"SELECT * FROM $sourceNameAsString"),
      Seq(Row(1, -1, "hr"), Row(2, 20, "software")))
  }

  test("update with subquery on source table and transactional checks") {
    // create target table
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    // create source table
    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 150, 'hr'), (4, 400, 'finance')")

    // update using an uncorrelated IN subquery that reads from a transactional catalog table
    val (txn, txnTables) = executeTransaction {
      sql(
        s"""UPDATE $tableNameAsString
           |SET salary = -1
           |WHERE pk IN (SELECT pk FROM $sourceNameAsString WHERE dep = 'hr')
           |""".stripMargin)
    }

    // check txn was properly committed and closed
    assert(txn.currentState == Committed)
    assert(txn.isClosed)
    assert(txnTables.size == 2)
    assert(table.version() == "2")

    // check source table was scanned correctly (dep = 'hr' filter in the subquery)
    val sourceTxnTable = txnTables(sourceNameAsString)
    val expectedNumSourceScans = if (deltaBasedUpdate) 2 else 4
    assert(sourceTxnTable.scanEvents.size == expectedNumSourceScans)

    val numSubquerySourceScans = sourceTxnTable.scanEvents.flatten.count {
      case sources.EqualTo("dep", "hr") => true
      case _ => false
    }
    assert(numSubquerySourceScans == expectedNumSourceScans)

    // check target table was scanned correctly
    val targetTxnTable = txnTables(tableNameAsString)
    val expectedNumTargetScans = if (deltaBasedUpdate) 2 else 3
    assert(targetTxnTable.scanEvents.size == expectedNumTargetScans)

    // check txn state was propagated correctly
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, -1, "hr"), // updated (pk 1 is in subquery result)
        Row(2, 200, "software"), // unchanged
        Row(3, 300, "hr"))) // unchanged (pk 3 not in subquery result)
  }

  test("update with uncorrelated scalar subquery on source table and transactional checks") {
    // create target table
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    // create source table
    sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 150, 'hr'), (4, 400, 'finance')")

    // update using an uncorrelated scalar subquery in the SET clause that reads from a
    // transactional catalog table; scalar subqueries are executed as SubqueryExec at runtime
    // and cannot be rewritten as joins
    val (txn, txnTables) = executeTransaction {
      sql(
        s"""UPDATE $tableNameAsString
           |SET salary = (SELECT max(salary) FROM $sourceNameAsString WHERE dep = 'hr')
           |WHERE dep = 'hr'
           |""".stripMargin)
    }

    // check txn was properly committed and closed
    assert(txn.currentState == Committed)
    assert(txn.isClosed)
    assert(txnTables.size == 2)
    assert(table.version() == "2")

    // check source table was scanned via the transaction catalog
    val sourceTxnTable = txnTables(sourceNameAsString)
    assert(sourceTxnTable.scanEvents.nonEmpty)
    assert(sourceTxnTable.scanEvents.flatten.exists {
      case sources.EqualTo("dep", "hr") => true
      case _ => false
    })

    // check target table was scanned via the transaction catalog
    val targetTxnTable = txnTables(tableNameAsString)
    assert(targetTxnTable.scanEvents.nonEmpty)

    // check txn state was propagated correctly
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 150, "hr"), // updated (max salary in source for 'hr' is 150)
        Row(2, 200, "software"), // unchanged
        Row(3, 150, "hr"))) // updated
  }

  test("update with constraint violation and transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    val exception = intercept[SparkRuntimeException] {
      executeTransaction {
        sql(
          s"""UPDATE $tableNameAsString
             |SET pk = NULL
             |WHERE dep = 'hr'
             |""".stripMargin) // NULL violates NOT NULL constraint
      }
    }

    assert(exception.getMessage.contains("NOT_NULL_ASSERT_VIOLATION"))
    assert(catalog.lastTransaction.currentState == Aborted)
    assert(catalog.lastTransaction.isClosed)
  }

  test("update using view with transactional checks") {
    withView("temp_view") {
      // create target table
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |""".stripMargin)

      // create source table
      sql(s"CREATE TABLE $sourceNameAsString (pk INT NOT NULL, salary INT)")
      sql(s"INSERT INTO $sourceNameAsString (pk, salary) VALUES (1, 150), (4, 400)")

      // create view on top of source and target tables
      sql(
        s"""CREATE VIEW temp_view AS
           |SELECT s.pk, s.salary, t.dep
           |FROM $sourceNameAsString s
           |LEFT JOIN (
           | SELECT * FROM $tableNameAsString WHERE pk < 10
           |) t ON s.pk = t.pk
           |""".stripMargin)

      // update target table using view
      val (txn, txnTables) = executeTransaction {
        sql(
          s"""UPDATE $tableNameAsString t
             |SET salary = -1
             |WHERE t.dep = 'hr' AND EXISTS (SELECT 1 FROM temp_view v WHERE v.pk = t.pk)
             |""".stripMargin)
      }

      // check txn covers both tables and was properly committed and closed
      assert(txn.currentState == Committed)
      assert(txn.isClosed)
      assert(txnTables.size == 2)
      assert(table.version() == "2")

      // check target table was scanned correctly
      val targetTxnTable = txnTables(tableNameAsString)
      val expectedNumTargetScans = if (deltaBasedUpdate) 4 else 7
      assert(targetTxnTable.scanEvents.size == expectedNumTargetScans)

      // check target table scans as UPDATE target (dep = 'hr')
      val numUpdateTargetScans = targetTxnTable.scanEvents.flatten.count {
        case sources.EqualTo("dep", "hr") => true
        case _ => false
      }
      val expectedNumUpdateTargetScans = if (deltaBasedUpdate) 2 else 3
      assert(numUpdateTargetScans == expectedNumUpdateTargetScans)

      // check target table scans in view as source (pk < 10)
      val numViewTargetScans = targetTxnTable.scanEvents.flatten.count {
        case sources.LessThan("pk", 10L) => true
        case _ => false
      }
      val expectedNumViewTargetScans = if (deltaBasedUpdate) 2 else 4
      assert(numViewTargetScans == expectedNumViewTargetScans)

      // check source table scans in view
      val sourceTxnTable = txnTables(sourceNameAsString)
      val expectedNumSourceScans = if (deltaBasedUpdate) 2 else 4
      assert(sourceTxnTable.scanEvents.size == expectedNumSourceScans)

      // check txn state was propagated correctly
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, -1, "hr"), // updated from view
          Row(2, 200, "software"), // unchanged
          Row(3, 300, "hr"))) // unchanged (no matching pk in source)
    }
  }

  test("df.explain() on update with transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    // sql() is lazy, but explain() forces executedPlan.
    sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE dep = 'hr'").explain()

    assert(catalog.lastTransaction != null)
    assert(catalog.lastTransaction.currentState == Committed)
    assert(catalog.lastTransaction.isClosed)
    assert(table.version() == "2")

    // The UPDATE was actually executed, not just planned.
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, -1, "hr"), // updated
        Row(2, 200, "software"))) // unchanged
  }

  test("EXPLAIN UPDATE SQL with transactional checks") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    // EXPLAIN UPDATE only plans the command, it does not execute the write.
    sql(s"EXPLAIN UPDATE $tableNameAsString SET salary = -1 WHERE dep = 'hr'")

    // A transaction should not have started at all.
    assert(catalog.transaction === null)

    // The UPDATE was not executed. Data is unchanged.
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 100, "hr"),
        Row(2, 200, "software")))
  }

  test("SPARK-57681: update with dynamic options") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    checkRowLevelOperationOptions(
      sql(s"UPDATE $tableNameAsString WITH " +
        s"(`load-option` = 'load-value', `write-option` = 'write-value') " +
        s"SET salary = -1 WHERE pk = 1"),
      "load-option" -> "load-value",
      "write-option" -> "write-value")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 200, "software") :: Nil)
  }

  test("SPARK-57681: update with dynamic options and a subquery on the same table") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    checkRowLevelOperationOptions(
      sql(s"UPDATE $tableNameAsString WITH (`write.split-size` = 10) SET salary = -1 " +
        s"WHERE pk IN (SELECT pk FROM $tableNameAsString WHERE dep = 'hr')"),
      "write.split-size" -> "10")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 200, "software") :: Row(3, -1, "hr") :: Nil)
  }

  test("SPARK-58330: update keeps its own options when a subquery references the same table " +
    "with different options") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    // The target and the WHERE subquery reference the same table with different options; they
    // share one per-query relation-cache entry. Each reference must keep its own options.
    val Seq(qe) = withQueryExecutionsCaptured(spark) {
      sql(s"UPDATE $tableNameAsString WITH (`write.split-size` = 10) SET salary = -1 " +
        s"WHERE pk IN (SELECT pk FROM $tableNameAsString WITH (`split-size` = 5) WHERE dep = 'hr')")
    }

    // target write relation carries only its own option
    val writeRelation = qe.optimizedPlan.collectFirst {
      case rd: ReplaceData => rd.table
      case wd: WriteDelta => wd.table
    }.getOrElse(fail("couldn't find row-level operation in optimized plan"))
      .asInstanceOf[DataSourceV2Relation]
    assert(writeRelation.options.get("write.split-size") === "10", "target relation option")
    assert(!writeRelation.options.containsKey("split-size"), "target must not see subquery option")

    // the subquery scan carries only its own option
    val subqueryOptions = qe.optimizedPlan.collect {
      case r: DataSourceV2Relation => r.options
      case s: DataSourceV2ScanRelation => s.relation.options
    }.filter(_.containsKey("split-size"))
    assert(subqueryOptions.nonEmpty, "subquery relation carrying the option was not found")
    subqueryOptions.foreach { opts =>
      assert(opts.get("split-size") === "5", "subquery relation option")
      assert(!opts.containsKey("write.split-size"), "subquery must not see target option")
    }

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 200, "software") :: Row(3, -1, "hr") :: Nil)
  }

  test("SPARK-57681: update with dynamic options and a CTE on the same table") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    checkRowLevelOperationOptions(
      sql(s"WITH hr_rows AS (SELECT pk FROM $tableNameAsString WHERE dep = 'hr') " +
        s"UPDATE $tableNameAsString WITH (`write.split-size` = 10) SET salary = -1 " +
        s"WHERE pk IN (SELECT pk FROM hr_rows)"),
      "write.split-size" -> "10")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 200, "software") :: Row(3, -1, "hr") :: Nil)
  }

  test("SPARK-58330: update keeps its own options when a CTE references the same table " +
    "with different options") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    // The target and the CTE reference the same table with different options; they share one
    // per-query relation-cache entry. Each reference must keep its own options.
    val Seq(qe) = withQueryExecutionsCaptured(spark) {
      sql(s"WITH hr_rows AS (SELECT pk FROM $tableNameAsString WITH (`split-size` = 5) " +
        s"WHERE dep = 'hr') " +
        s"UPDATE $tableNameAsString WITH (`write.split-size` = 10) SET salary = -1 " +
        s"WHERE pk IN (SELECT pk FROM hr_rows)")
    }

    // target write relation carries only its own option
    val writeRelation = qe.optimizedPlan.collectFirst {
      case rd: ReplaceData => rd.table
      case wd: WriteDelta => wd.table
    }.getOrElse(fail("couldn't find row-level operation in optimized plan"))
      .asInstanceOf[DataSourceV2Relation]
    assert(writeRelation.options.get("write.split-size") === "10", "target relation option")
    assert(!writeRelation.options.containsKey("split-size"), "target must not see CTE option")

    // the CTE scan carries only its own option
    val cteOptions = qe.optimizedPlan.collect {
      case r: DataSourceV2Relation => r.options
      case s: DataSourceV2ScanRelation => s.relation.options
    }.filter(_.containsKey("split-size"))
    assert(cteOptions.nonEmpty, "CTE relation carrying the option was not found")
    cteOptions.foreach { opts =>
      assert(opts.get("split-size") === "5", "CTE relation option")
      assert(!opts.containsKey("write.split-size"), "CTE must not see target option")
    }

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 200, "software") :: Row(3, -1, "hr") :: Nil)
  }

  test("update with a SQL variable in the condition") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    withSessionVariable("target_dep") {
      sql("DECLARE VARIABLE target_dep STRING DEFAULT 'hr'")
      sql(s"UPDATE $tableNameAsString SET salary = 999 WHERE dep = target_dep")

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 999, "hr") :: Row(2, 200, "software") :: Nil)
    }
  }

  test("update with a SQL scripting local variable in the condition") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    sql(
      s"""BEGIN
         |  DECLARE local_dep STRING DEFAULT 'hr';
         |  UPDATE $tableNameAsString SET salary = 999 WHERE dep = local_dep;
         |END
         |""".stripMargin)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, 999, "hr") :: Row(2, 200, "software") :: Nil)
  }

}
