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

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.expressions.{DynamicPruning, InSubquery}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType

class GroupBasedDeleteFromTableSuite extends DeleteFromTableSuiteBase {

  import testImplicits._

  test("delete preserves metadata columns for carried-over records") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |{ "pk": 4, "id": 4, "dep": "hr" }
        |""".stripMargin)

    sql(s"DELETE FROM $tableNameAsString WHERE id IN (1, 100)")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 2, "software") :: Row(3, 3, "hr") :: Row(4, 4, "hr") :: Nil)

    checkLastWriteInfo(
      expectedRowSchema = table.schema,
      expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD))))

    checkLastWriteLog(
      writeWithMetadataLogEntry(metadata = Row("hr", 1), data = Row(3, 3, "hr")),
      writeWithMetadataLogEntry(metadata = Row("hr", 2), data = Row(4, 4, "hr")))
    checkDeleteMetrics(numDeletedRows = 1, numCopiedRows = 2)
  }

  test("SPARK-60667: delete with type coercion preserves metadata columns for " +
    "carried-over records") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |{ "pk": 4, "id": 4, "dep": "hr" }
        |""".stripMargin)

    // the condition references a metadata column and needs type coercion (`id < 1.5`),
    // so the DELETE is resolved only in a later iteration of the analyzer
    sql(s"DELETE FROM $tableNameAsString WHERE _partition = 'hr' AND id < 1.5")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 2, "software") :: Row(3, 3, "hr") :: Row(4, 4, "hr") :: Nil)

    checkLastWriteInfo(
      expectedRowSchema = table.schema,
      expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD))))

    checkLastWriteLog(
      writeWithMetadataLogEntry(metadata = Row("hr", 1), data = Row(3, 3, "hr")),
      writeWithMetadataLogEntry(metadata = Row("hr", 2), data = Row(4, 4, "hr")))
    checkDeleteMetrics(numDeletedRows = 1, numCopiedRows = 2)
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
        "sqlExprs" -> "\"((id <= 1) AND (rand() > 0.5))\", \"((id <= 1) AND (rand() > 0.5))\""),
      context = ExpectedContext(
        fragment = "DELETE FROM cat.ns1.test_table WHERE id <= 1 AND rand() > 0.5",
        start = 0,
        stop = 60)
    )
  }

  test("delete with IN predicate and runtime group filtering") {
    createAndInitTable("id INT, salary INT, dep STRING",
      """{ "id": 1, "salary": 300, "dep": 'hr' }
        |{ "id": 2, "salary": 150, "dep": 'software' }
        |{ "id": 3, "salary": 120, "dep": 'hr' }
        |""".stripMargin)

    executeAndCheckScans(
      s"DELETE FROM $tableNameAsString WHERE salary IN (300, 400, 500)",
      primaryScanSchema = "id INT, salary INT, dep STRING, _partition STRING, index INT",
      groupFilterScanSchema = Some("salary INT, dep STRING"))

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 150, "software") :: Row(3, 120, "hr") :: Nil)

    checkReplacedPartitions(Seq("hr"))
    checkDeleteMetrics(numDeletedRows = 1, numCopiedRows = 1)
  }

  test("SPARK-61480: delete with a CHAR column stored without padding") {
    createTable("pk INT NOT NULL, c CHAR(3), dep STRING")
    // read-side padding also covers values that are not padded in the storage
    withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
      append("pk INT NOT NULL, c STRING, dep STRING",
        """{ "pk": 1, "c": "a", "dep": "hr" }
          |{ "pk": 2, "c": "b", "dep": "software" }
          |{ "pk": 3, "c": "x", "dep": "hr" }
          |{ "pk": 4, "c": "y", "dep": "finance" }
          |""".stripMargin)
    }

    // the runtime group filter must compare the padded values as the condition does
    sql(s"DELETE FROM $tableNameAsString WHERE c IN ('a', 'b', 'c')")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(3, "x  ", "hr") :: Row(4, "y  ", "finance") :: Nil)
    checkReplacedPartitions(Seq("hr", "software"))
  }

  test("SPARK-61480: delete with a CHAR partition column stored without padding") {
    createTable("pk INT NOT NULL, dep CHAR(8)")
    withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
      append("pk INT NOT NULL, dep STRING",
        """{ "pk": 1, "dep": "hr" }
          |{ "pk": 2, "dep": "software" }
          |{ "pk": 3, "dep": "hr" }
          |{ "pk": 4, "dep": "finance" }
          |""".stripMargin)
    }

    // a filter on the partition column that compares the stored values with the padded literals,
    // in the group filter or in the scan, would skip the group of the rows to delete
    sql(s"DELETE FROM $tableNameAsString WHERE dep IN ('hr', 'it')")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, "software") :: Row(4, "finance ") :: Nil)
    checkReplacedPartitions(Seq("hr"))
  }

  test("delete with subqueries and runtime group filtering") {
    withTempView("deleted_id", "deleted_dep") {
      createAndInitTable("id INT, salary INT, dep STRING",
        """{ "id": 1, "salary": 300, "dep": 'hr' }
          |{ "id": 2, "salary": 150, "dep": 'software' }
          |{ "id": 3, "salary": 120, "dep": 'hr' }
          |{ "id": 4, "salary": 150, "dep": 'software' }
          |""".stripMargin)

      val deletedIdDF = Seq(Some(2), None).toDF()
      deletedIdDF.createOrReplaceTempView("deleted_id")

      val deletedDepDF = Seq(Some("software"), None).toDF()
      deletedDepDF.createOrReplaceTempView("deleted_dep")

      executeAndCheckScans(
        s"""DELETE FROM $tableNameAsString
           |WHERE
           | id IN (SELECT * FROM deleted_id)
           | AND
           | dep IN (SELECT * FROM deleted_dep)
           |""".stripMargin,
        primaryScanSchema = "id INT, salary INT, dep STRING, _partition STRING, index INT",
        groupFilterScanSchema = Some("id INT, dep STRING"))

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 300, "hr") :: Row(3, 120, "hr") :: Row(4, 150, "software") :: Nil)

      checkReplacedPartitions(Seq("software"))
      checkDeleteMetrics(numDeletedRows = 1, numCopiedRows = 1)
    }
  }

  test("SPARK-60878: delete with a NOT EXISTS subquery on the group key") {
    withTempView("kept_dep") {
      createAndInitTable("id INT, salary INT, dep STRING",
        """{ "id": 1, "salary": 300, "dep": 'hr' }
          |{ "id": 2, "salary": 150, "dep": 'software' }
          |{ "id": 3, "salary": 120, "dep": 'hr' }
          |""".stripMargin)

      Seq("hr").toDF("d").createOrReplaceTempView("kept_dep")

      // `d <> 'x'` is a selective predicate, so dynamic partition pruning applies to the join
      sql(s"DELETE FROM $tableNameAsString t " +
        "WHERE NOT EXISTS (SELECT 1 FROM kept_dep WHERE d = t.dep AND d <> 'x')")

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 300, "hr") :: Row(3, 120, "hr") :: Nil)

      checkReplacedPartitions(Seq("software"))
    }
  }

  test("delete runtime group filtering (DPP enabled)") {
    withSQLConf(SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true") {
      checkDeleteRuntimeGroupFiltering()
    }
  }

  test("delete runtime group filtering (DPP disabled)") {
    withSQLConf(SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "false") {
      checkDeleteRuntimeGroupFiltering()
    }
  }

  test("delete runtime group filtering (AQE enabled)") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      checkDeleteRuntimeGroupFiltering()
    }
  }

  test("delete runtime group filtering (AQE disabled)") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      checkDeleteRuntimeGroupFiltering()
    }
  }

  private def checkDeleteRuntimeGroupFiltering(): Unit = {
    withTempView("deleted_id") {
      createAndInitTable("id INT, salary INT, dep STRING",
        """{ "id": 1, "salary": 300, "dep": 'hr' }
          |{ "id": 2, "salary": 150, "dep": 'software' }
          |{ "id": 3, "salary": 120, "dep": 'hr' }
          |""".stripMargin)

      val deletedIdDF = Seq(Some(1), None).toDF()
      deletedIdDF.createOrReplaceTempView("deleted_id")

      executeAndCheckScans(
        s"DELETE FROM $tableNameAsString WHERE id IN (SELECT * FROM deleted_id)",
        primaryScanSchema = "id INT, salary INT, dep STRING, _partition STRING, index INT",
        groupFilterScanSchema = Some("id INT, dep STRING"))

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 150, "software") :: Row(3, 120, "hr") :: Nil)

      checkReplacedPartitions(Seq("hr"))
      checkDeleteMetrics(numDeletedRows = 1, numCopiedRows = 1)
    }
  }

  test("delete does not double plan table (group filter enabled)") {
    withSQLConf(SQLConf.RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED.key -> "true") {
      createAndInitTable("id INT, salary INT, dep STRING",
        """{ "id": 1, "salary": 300, "dep": 'hr' }
          |{ "id": 2, "salary": 150, "dep": 'software' }
          |{ "id": 3, "salary": 120, "dep": 'hr' }
          |""".stripMargin)

      val (cond, groupFilterCond) = executeAndKeepConditions {
        sql(
          s"""DELETE FROM $tableNameAsString
             |WHERE id IN (SELECT id FROM $tableNameAsString WHERE salary > 200)
             |""".stripMargin)
      }

      cond match {
        case InSubquery(_, query) => assertNoScanPlanning(query.plan)
        case _ => fail(s"unexpected condition: $cond")
      }

      groupFilterCond match {
        case Some(InSubquery(_, query)) => assertNoScanPlanning(query.plan)
        case _ => fail(s"unexpected group filter: $groupFilterCond")
      }

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 150, "software") :: Row(3, 120, "hr") :: Nil)

      checkReplacedPartitions(Seq("hr"))
      checkDeleteMetrics(numDeletedRows = 1, numCopiedRows = 1)
    }
  }

  test("delete does not double plan table (group filter disabled)") {
    withSQLConf(SQLConf.RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED.key -> "false") {
      createAndInitTable("id INT, salary INT, dep STRING",
        """{ "id": 1, "salary": 300, "dep": 'hr' }
          |{ "id": 2, "salary": 150, "dep": 'software' }
          |{ "id": 3, "salary": 120, "dep": 'hr' }
          |""".stripMargin)

      val (cond, groupFilterCond) = executeAndKeepConditions {
        sql(
          s"""DELETE FROM $tableNameAsString
             |WHERE id IN (SELECT id FROM $tableNameAsString WHERE salary > 200)
             |""".stripMargin)
      }

      cond match {
        case InSubquery(_, query) => assertNoScanPlanning(query.plan)
        case _ => fail(s"unexpected condition: $cond")
      }

      assert(groupFilterCond.isEmpty, "group filter must be empty")

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 150, "software") :: Row(3, 120, "hr") :: Nil)

      checkReplacedPartitions(Seq("software", "hr"))
      checkDeleteMetrics(numDeletedRows = 1, numCopiedRows = 2)
    }
  }

  test("SPARK-60863: delete with a scalar subquery condition on the group key") {
    withTempView("src") {
      createAndInitTable("pk INT NOT NULL, id INT, salary INT, dep STRING",
        """{ "pk": 1, "id": 1, "salary": 300, "dep": "hr" }
          |{ "pk": 2, "id": 2, "salary": 150, "dep": "software" }
          |{ "pk": 3, "id": 3, "salary": 120, "dep": "hr" }
          |""".stripMargin)
      Seq("hr").toDF("d").createOrReplaceTempView("src")

      // every hr row matches, so the negated condition that selects the rows to copy over drops
      // hr, and pruning the scan with it would leave hr out of the groups to replace
      val executedPlan = executeAndKeepPlan {
        sql(s"DELETE FROM $tableNameAsString WHERE dep = (SELECT max(d) FROM src)")
      }
      val batchScans = collect(executedPlan) { case s: BatchScanExec => s }
      assert(batchScans.nonEmpty)
      batchScans.foreach { batchScan =>
        assert(batchScan.runtimeFilters.forall(_.isInstanceOf[DynamicPruning]),
          s"expected only the group filter as a runtime filter, got ${batchScan.runtimeFilters}")
      }

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 2, 150, "software") :: Nil)
      checkReplacedPartitions(Seq("hr"))
    }
  }
}
