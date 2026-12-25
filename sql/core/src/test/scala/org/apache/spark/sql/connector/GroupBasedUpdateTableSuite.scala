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
import org.apache.spark.sql.QueryTest.withQueryExecutionsCaptured
import org.apache.spark.sql.catalyst.expressions.{DynamicPruningExpression, InSubquery}
import org.apache.spark.sql.execution.{InSubqueryExec, ReusedSubqueryExec}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2ScanRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class GroupBasedUpdateTableSuite extends UpdateTableSuiteBase {

  import testImplicits._

  test("SPARK-61870: the target read of a copy-on-write update reads the same rows again") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |""".stripMargin)

    val qes = withQueryExecutionsCaptured(spark) {
      sql(s"UPDATE $tableNameAsString SET id = -1 WHERE dep = 'hr'")
    }
    val scans = qes.flatMap(_.optimizedPlan.collect { case r: DataSourceV2ScanRelation => r })
    assert(scans.nonEmpty && scans.forall(r => r.repeatableRead && !r.onlyRowWisePushdowns),
      s"expected repeatable, not row-wise target reads: $scans")
  }

  gridTest("SPARK-62532: group UPDATE checks the old VARCHAR only for copied rows")(
      Seq(false, true)) { inScan =>
    createTable("pk INT NOT NULL, v VARCHAR(3), dep STRING")
    withCharReadPadding(inScan) {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"INSERT INTO $tableNameAsString VALUES (1, 'toolong', 'hr'), (2, 'abc  ', 'hr')")
      }
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        // Already aligned: the rewrite puts the old v in the ELSE branch for copied rows.
        sql(s"""UPDATE $tableNameAsString
               |SET pk = pk, v = CAST('ok' AS VARCHAR(3)), dep = dep WHERE pk = 1""".stripMargin)
      }
      checkAnswer(sql(s"SELECT pk, v FROM $tableNameAsString"), Seq(Row(1, "ok"), Row(2, "abc")))
    }
  }

  test("update handles metadata columns correctly") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |""".stripMargin)

    sql(s"UPDATE $tableNameAsString SET id = -1 WHERE id IN (1, 100)")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 2, "software") :: Row(3, 3, "hr") :: Nil)

    checkLastWriteInfo(
      expectedRowSchema = table.schema,
      expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD_NULLABLE))))

    checkLastWriteLog(
      writeWithMetadataLogEntry(metadata = Row("hr", null), data = Row(1, -1, "hr")),
      writeWithMetadataLogEntry(metadata = Row("hr", 1), data = Row(3, 3, "hr")))
  }

  test("update with subquery handles metadata columns correctly") {
    withTempView("updated_dep") {
      createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
        """{ "pk": 1, "id": 1, "dep": "hr" }
          |{ "pk": 2, "id": 2, "dep": "software" }
          |{ "pk": 3, "id": 3, "dep": "hr" }
          |""".stripMargin)

      val updatedIdDF = Seq(Some("hr"), Some("it")).toDF()
      updatedIdDF.createOrReplaceTempView("updated_dep")

      sql(
        s"""UPDATE $tableNameAsString
           |SET id = -1
           |WHERE
           | id IN (1, 20)
           | AND
           | dep IN (SELECT * FROM updated_dep)
           |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, -1, "hr") :: Row(2, 2, "software") :: Row(3, 3, "hr") :: Nil)

      checkLastWriteInfo(
        expectedRowSchema = table.schema,
        expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD_NULLABLE))))

      checkLastWriteLog(
        writeWithMetadataLogEntry(metadata = Row("hr", null), data = Row(1, -1, "hr")),
        writeWithMetadataLogEntry(metadata = Row("hr", 1), data = Row(3, 3, "hr")))
    }
  }

  test("SPARK-60667: update with type coercion handles metadata columns correctly") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |""".stripMargin)

    // the condition references a metadata column and needs type coercion (`id > 0.5`),
    // so the UPDATE is resolved only in a later iteration of the analyzer
    sql(
      s"""UPDATE $tableNameAsString
         |SET id = -1
         |WHERE id IN (1, 100) AND _partition = 'hr' AND id > 0.5
         |""".stripMargin)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 2, "software") :: Row(3, 3, "hr") :: Nil)

    checkLastWriteInfo(
      expectedRowSchema = table.schema,
      expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD_NULLABLE))))

    checkLastWriteLog(
      writeWithMetadataLogEntry(metadata = Row("hr", null), data = Row(1, -1, "hr")),
      writeWithMetadataLogEntry(metadata = Row("hr", 1), data = Row(3, 3, "hr")))
  }

  test("SPARK-61683: update of a table accepting any schema handles metadata columns correctly") {
    withTempView("updated_id") {
      Seq(1, 100).toDF().createOrReplaceTempView("updated_id")

      // a condition with a subquery is rewritten into a plan with a union
      Seq("id IN (1, 100)", "id IN (SELECT * FROM updated_id)").foreach { cond =>
        withTable(tableNameAsString) {
          createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
            """{ "pk": 1, "id": 1, "dep": "hr" }
              |{ "pk": 2, "id": 2, "dep": "software" }
              |{ "pk": 3, "id": 3, "dep": "hr" }
              |""".stripMargin)
          sql(s"ALTER TABLE $tableNameAsString SET TBLPROPERTIES ('accept-any-schema' = 'true')")

          // Spark does not align the assignments for such a table, so this SET clause lists every
          // column of the target table, including the metadata columns that AddMetadataColumns
          // adds to it
          sql(
            s"""UPDATE $tableNameAsString
               |SET pk = pk, id = -1, dep = dep, index = index, _partition = _partition
               |WHERE $cond
               |""".stripMargin)

          checkAnswer(
            sql(s"SELECT * FROM $tableNameAsString"),
            Row(1, -1, "hr") :: Row(2, 2, "software") :: Row(3, 3, "hr") :: Nil)

          checkLastWriteInfo(
            expectedRowSchema = table.schema,
            expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD_NULLABLE))))

          checkLastWriteLog(
            writeWithMetadataLogEntry(metadata = Row("hr", null), data = Row(1, -1, "hr")),
            writeWithMetadataLogEntry(metadata = Row("hr", 1), data = Row(3, 3, "hr")))
        }
      }
    }
  }

  test("update runtime group filtering") {
    Seq(true, false).foreach { ddpEnabled =>
      Seq(true, false).foreach { aqeEnabled =>
        withSQLConf(
            SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> ddpEnabled.toString,
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString) {
          checkUpdateRuntimeGroupFiltering()
        }
      }
    }
  }

  private def checkUpdateRuntimeGroupFiltering(): Unit = {
    withTable(tableNameAsString) {
      withTempView("deleted_id") {
        createAndInitTable("id INT, salary INT, dep STRING",
          """{ "id": 1, "salary": 300, "dep": 'hr' }
            |{ "id": 2, "salary": 150, "dep": 'software' }
            |{ "id": 3, "salary": 120, "dep": 'hr' }
            |""".stripMargin)

        val deletedIdDF = Seq(Some(1), None).toDF()
        deletedIdDF.createOrReplaceTempView("deleted_id")

        executeAndCheckScans(
          s"UPDATE $tableNameAsString SET salary = -1 WHERE id IN (SELECT * FROM deleted_id)",
          primaryScanSchema = "id INT, salary INT, dep STRING, _partition STRING, index INT",
          groupFilterScanSchema = Some("id INT, dep STRING"))

        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Row(1, -1, "hr") :: Row(2, 150, "software") :: Row(3, 120, "hr") :: Nil)

        checkReplacedPartitions(Seq("hr"))
      }
    }
  }

  test("update runtime filter subquery reuse") {
    Seq(true, false).foreach { aqeEnabled =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString) {
        checkUpdateRuntimeFilterSubqueryReuse()
      }
    }
  }

  private def checkUpdateRuntimeFilterSubqueryReuse(): Unit = {
    withTable(tableNameAsString) {
      withTempView("deleted_id") {
        createAndInitTable("id INT, salary INT, dep STRING",
          """{ "id": 1, "salary": 300, "dep": 'hr' }
            |{ "id": 2, "salary": 150, "dep": 'software' }
            |{ "id": 3, "salary": 120, "dep": 'hr' }
            |""".stripMargin)

        val deletedIdDF = Seq(Some(1), None).toDF()
        deletedIdDF.createOrReplaceTempView("deleted_id")

        val plan = executeAndKeepPlan {
          sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE id IN (SELECT * FROM deleted_id)")
        }

        val runtimePredicates = flatMap(plan) {
          case s: BatchScanExec =>
            val dynamicPruningExprs = s.runtimeFilters.asInstanceOf[Seq[DynamicPruningExpression]]
            dynamicPruningExprs.map(_.child)
          case _ =>
            Nil
        }
        val isSubqueryReused = runtimePredicates.exists {
          case InSubqueryExec(_, _: ReusedSubqueryExec, _, _, _, _) => true
          case _ => false
        }
        assert(isSubqueryReused, "runtime filter subquery must be reused")

        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Row(1, -1, "hr") :: Row(2, 150, "software") :: Row(3, 120, "hr") :: Nil)

        checkReplacedPartitions(Seq("hr"))
      }
    }
  }

  test("SPARK-60664: update runtime group filtering with metadata column and subquery") {
    withTempView("updated_pk") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 300, "dep": "hr" }
          |{ "pk": 2, "salary": 150, "dep": "software" }
          |{ "pk": 3, "salary": 120, "dep": "hr" }
          |""".stripMargin)

      Seq(1, 2).toDF("pk").createOrReplaceTempView("updated_pk")

      // the subquery makes the UPDATE read the table twice (UNION), so the group filter
      // of each read must refer to the metadata attributes of that read
      sql(
        s"""UPDATE $tableNameAsString
           |SET salary = -1
           |WHERE _partition = 'hr' AND pk IN (SELECT pk FROM updated_pk)
           |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, -1, "hr") :: Row(2, 150, "software") :: Row(3, 120, "hr") :: Nil)

      checkReplacedPartitions(Seq("hr"))
    }
  }

  test("SPARK-60878: update with a subquery on the group key and the group filter disabled") {
    withSQLConf(SQLConf.RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED.key -> "false") {
      withTempView("updated_dep") {
        createAndInitTable("id INT, salary INT, dep STRING",
          """{ "id": 1, "salary": 300, "dep": 'hr' }
            |{ "id": 2, "salary": 150, "dep": 'software' }
            |{ "id": 3, "salary": 120, "dep": 'hr' }
            |""".stripMargin)

        Seq("hr").toDF().createOrReplaceTempView("updated_dep")

        // dynamic partition pruning applies to the read of the updated rows only, so it must not
        // prune the scan that the read of the copied rows shares
        sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE dep IN (SELECT * FROM updated_dep)")

        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Row(1, -1, "hr") :: Row(2, 150, "software") :: Row(3, -1, "hr") :: Nil)

        checkReplacedPartitions(Seq("hr", "software"))
      }
    }
  }

  test("SPARK-60878: update with a NOT EXISTS subquery on the group key") {
    withTempView("kept_dep") {
      createAndInitTable("id INT, salary INT, dep STRING",
        """{ "id": 1, "salary": 300, "dep": 'hr' }
          |{ "id": 2, "salary": 150, "dep": 'software' }
          |{ "id": 3, "salary": 120, "dep": 'hr' }
          |""".stripMargin)

      Seq("hr").toDF("d").createOrReplaceTempView("kept_dep")

      sql(s"UPDATE $tableNameAsString t SET salary = -1 " +
        "WHERE NOT EXISTS (SELECT 1 FROM kept_dep WHERE d = t.dep)")

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 300, "hr") :: Row(2, -1, "software") :: Row(3, 120, "hr") :: Nil)

      checkReplacedPartitions(Seq("software"))
    }
  }

  test("update with nondeterministic conditions") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |""".stripMargin)

    checkError(
      exception = intercept[AnalysisException] {
        sql(s"UPDATE $tableNameAsString SET dep = 'invalid' WHERE id <= 1 AND rand() > 0.5")
      },
      condition = "INVALID_NON_DETERMINISTIC_EXPRESSIONS",
      parameters = Map(
        "sqlExprs" -> (
          "\"((id <= 1) AND (rand() > 0.5))\", \"num_affected_rows\", " +
            "\"((id <= 1) AND (rand() > 0.5))\"")),
      context = ExpectedContext(
        fragment = "UPDATE cat.ns1.test_table SET dep = 'invalid' WHERE id <= 1 AND rand() > 0.5",
        start = 0,
        stop = 75)
    )
  }

  test("update does not double plan table (group filter enabled)") {
    withSQLConf(SQLConf.RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED.key -> "true") {
      createAndInitTable("id INT, salary INT, dep STRING",
        """{ "id": 1, "salary": 300, "dep": 'hr' }
          |{ "id": 2, "salary": 150, "dep": 'software' }
          |{ "id": 3, "salary": 120, "dep": 'hr' }
          |""".stripMargin)

      val (cond, groupFilterCond) = executeAndKeepConditions {
        sql(
          s"""UPDATE $tableNameAsString SET salary = -1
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
        Row(1, -1, "hr") :: Row(2, 150, "software") :: Row(3, 120, "hr") :: Nil)

      checkReplacedPartitions(Seq("hr"))
    }
  }

  test("update does not double plan table (group filter disabled)") {
    withSQLConf(SQLConf.RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED.key -> "false") {
      createAndInitTable("id INT, salary INT, dep STRING",
        """{ "id": 1, "salary": 300, "dep": 'hr' }
          |{ "id": 2, "salary": 150, "dep": 'software' }
          |{ "id": 3, "salary": 120, "dep": 'hr' }
          |""".stripMargin)

      val (cond, groupFilterCond) = executeAndKeepConditions {
        sql(
          s"""UPDATE $tableNameAsString SET salary = -1
             |WHERE id IN (SELECT id FROM $tableNameAsString WHERE salary > 200)
             |""".stripMargin)
      }

      cond match {
        case InSubquery(_, query) => assertNoScanPlanning(query.plan)
        case _ => fail(s"unexpected condition: $cond")
      }

      assert(groupFilterCond.isEmpty, "group filter must be disabled")

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, -1, "hr") :: Row(2, 150, "software") :: Row(3, 120, "hr") :: Nil)

      checkReplacedPartitions(Seq("hr", "software"))
    }
  }
}
