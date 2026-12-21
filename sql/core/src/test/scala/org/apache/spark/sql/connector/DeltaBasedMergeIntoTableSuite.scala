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
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.Exists
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class DeltaBasedMergeIntoTableNoCodegenSuite extends DeltaBasedMergeIntoTableSuite {
  override protected def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, "false")
}

@DataSourceV2Test
class DeltaBasedMergeIntoTableSuite extends DeltaBasedMergeIntoTableSuiteBase {

  import testImplicits._

  override protected lazy val extraTableProps: java.util.Map[String, String] = {
    val props = new java.util.HashMap[String, String]()
    props.put("supports-deltas", "true")
    props
  }

  test("merge runtime filtering is disabled with NOT MATCHED BY SOURCE clauses") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "hr" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |{ "pk": 4, "salary": 400, "dep": "software" }
          |{ "pk": 5, "salary": 500, "dep": "software" }
          |""".stripMargin)

      val sourceDF = Seq(1, 2, 3, 6).toDF("pk")
      sourceDF.createOrReplaceTempView("source")

      executeAndCheckScans(
        s"""MERGE INTO $tableNameAsString t
           |USING source s
           |ON t.pk = s.pk
           |WHEN MATCHED THEN
           | UPDATE SET t.salary = t.salary + 1
           |WHEN NOT MATCHED THEN
           | INSERT (pk, salary, dep) VALUES (s.pk, 0, 'hr')
           |WHEN NOT MATCHED BY SOURCE THEN
           | DELETE
           |""".stripMargin,
        primaryScanSchema = "pk INT, salary INT, dep STRING, _partition STRING",
        groupFilterScanSchema = None)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 101, "hr"), // update
          Row(2, 201, "hr"), // update
          Row(3, 301, "hr"), // update
          Row(6, 0, "hr"))) // insert
    }
  }

  test("SPARK-60710: merge runtime group filtering with source metadata column in ON condition") {
    sql(s"CREATE TABLE $sourceNameAsString (pk INT, dep STRING) PARTITIONED BY (dep)")
    sql(s"INSERT INTO $sourceNameAsString VALUES (1, 'hr'), (3, 'software'), (5, 'hr')")

    Seq(sourceNameAsString, s"(SELECT pk, dep FROM $sourceNameAsString)").foreach { source =>
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "hr" }
          |{ "pk": 3, "salary": 300, "dep": "software" }
          |{ "pk": 4, "salary": 400, "dep": "software" }
          |""".stripMargin)

      executeAndCheckScans(
        s"""MERGE INTO $tableNameAsString t
           |USING $source s
           |ON t.pk = s.pk AND s._partition = 'hr'
           |WHEN MATCHED THEN
           | UPDATE SET t.salary = -1
           |""".stripMargin,
        primaryScanSchema = "pk INT, dep STRING, _partition STRING",
        groupFilterScanSchema = Some("pk INT, dep STRING"))

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, -1, "hr"), // update
          Row(2, 200, "hr"), // unchanged
          Row(3, 300, "software"), // unchanged
          Row(4, 400, "software"))) // unchanged

      checkLastWriteLog(
        updateWriteLogEntry(id = 1, metadata = Row("hr", null), data = Row(1, -1, "hr")))

      sql(s"DROP TABLE $tableNameAsString")
    }
  }

  test("merge runtime group filtering (DPP enabled)") {
    withSQLConf(SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true") {
      checkMergeRuntimeGroupFiltering()
    }
  }

  test("merge runtime group filtering (DPP disabled)") {
    withSQLConf(SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "false") {
      checkMergeRuntimeGroupFiltering()
    }
  }

  test("merge runtime group filtering (AQE enabled)") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      checkMergeRuntimeGroupFiltering()
    }
  }

  test("merge runtime group filtering (AQE disabled)") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      checkMergeRuntimeGroupFiltering()
    }
  }

  private def checkMergeRuntimeGroupFiltering(): Unit = {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "hr" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |{ "pk": 4, "salary": 400, "dep": "software" }
          |{ "pk": 5, "salary": 500, "dep": "software" }
          |""".stripMargin)

      val sourceDF = Seq(1, 2, 3, 6).toDF("pk")
      sourceDF.createOrReplaceTempView("source")

      executeAndCheckScans(
        s"""MERGE INTO $tableNameAsString t
           |USING source s
           |ON t.pk = s.pk
           |WHEN MATCHED THEN
           | UPDATE SET t.salary = t.salary + 1
           |WHEN NOT MATCHED THEN
           | INSERT (pk, salary, dep) VALUES (s.pk, 0, 'hr')
           |""".stripMargin,
        primaryScanSchema = "pk INT, salary INT, dep STRING, _partition STRING",
        groupFilterScanSchema = Some("pk INT, dep STRING"))

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 101, "hr"), // update
          Row(2, 201, "hr"), // update
          Row(3, 301, "hr"), // update
          Row(4, 400, "software"), // unchanged
          Row(5, 500, "software"), // unchanged
          Row(6, 0, "hr"))) // insert
    }
  }

  test("SPARK-60668: merge runtime group filtering with metadata column in ON condition") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "hr" }
          |{ "pk": 3, "salary": 300, "dep": "software" }
          |{ "pk": 4, "salary": 400, "dep": "software" }
          |""".stripMargin)

      val sourceDF = Seq(1, 3).toDF("pk")
      sourceDF.createOrReplaceTempView("source")

      executeAndCheckScans(
        s"""MERGE INTO $tableNameAsString t
           |USING source s
           |ON t.pk = s.pk AND t._partition = 'hr'
           |WHEN MATCHED THEN
           | UPDATE SET t.salary = -1
           |""".stripMargin,
        primaryScanSchema = "pk INT, dep STRING, _partition STRING",
        groupFilterScanSchema = Some("pk INT, dep STRING, _partition STRING"))

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, -1, "hr"), // update
          Row(2, 200, "hr"), // unchanged
          Row(3, 300, "software"), // unchanged
          Row(4, 400, "software"))) // unchanged

      checkLastWriteLog(
        updateWriteLogEntry(id = 1, metadata = Row("hr", null), data = Row(1, -1, "hr")))
    }
  }

  test("merge does not double plan table (group filter enabled)") {
    withSQLConf(SQLConf.RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED.key -> "true") {
      withTempView("source") {
        createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
          """{ "pk": 1, "salary": 100, "dep": "hr" }
            |{ "pk": 2, "salary": 200, "dep": "software" }
            |{ "pk": 3, "salary": 300, "dep": "hr" }
            |""".stripMargin)

        sql(
          s"""CREATE TEMP VIEW source AS
             |SELECT pk, salary FROM $tableNameAsString WHERE salary > 150
             |""".stripMargin)

        val (_, groupFilterCond) = executeAndKeepConditions {
          sql(
            s"""MERGE INTO $tableNameAsString t
               |USING source s
               |ON t.pk = s.pk
               |WHEN MATCHED THEN
               | UPDATE SET t.salary = s.salary + 1
               |WHEN NOT MATCHED THEN
               | INSERT (pk, salary, dep) VALUES (s.pk, s.salary, 'new')
               |""".stripMargin)
        }

        groupFilterCond match {
          case Some(p: Exists) => assertNoScanPlanning(p.plan)
          case _ => fail(s"unexpected group filter: $groupFilterCond")
        }

        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Seq(Row(1, 100, "hr"), Row(2, 201, "software"), Row(3, 301, "hr")))
      }
    }
  }

  test("merge does not double plan table (group filter disabled)") {
    withSQLConf(SQLConf.RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED.key -> "false") {
      withTempView("source") {
        createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
          """{ "pk": 1, "salary": 100, "dep": "hr" }
            |{ "pk": 2, "salary": 200, "dep": "software" }
            |{ "pk": 3, "salary": 300, "dep": "hr" }
            |""".stripMargin)

        sql(
          s"""CREATE TEMP VIEW source AS
             |SELECT pk, salary FROM $tableNameAsString WHERE salary > 150
             |""".stripMargin)

        val (_, groupFilterCond) = executeAndKeepConditions {
          sql(
            s"""MERGE INTO $tableNameAsString t
               |USING source s
               |ON t.pk = s.pk
               |WHEN MATCHED THEN
               | UPDATE SET t.salary = s.salary + 1
               |WHEN NOT MATCHED THEN
               | INSERT (pk, salary, dep) VALUES (s.pk, s.salary, 'new')
               |""".stripMargin)
        }

        assert(groupFilterCond.isEmpty, "group filter must be disabled")

        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Seq(Row(1, 100, "hr"), Row(2, 201, "software"), Row(3, 301, "hr")))
      }
    }
  }

  test("merge handles metadata columns correctly") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |{ "pk": 4, "salary": 400, "dep": "hr" }
          |{ "pk": 5, "salary": 500, "dep": "hr" }
          |""".stripMargin)

      val sourceDF = Seq(3, 4, 5, 6).toDF("pk")
      sourceDF.createOrReplaceTempView("source")

      sql(
        s"""MERGE INTO $tableNameAsString t
           |USING source s
           |ON t.pk = s.pk
           |WHEN MATCHED THEN
           | UPDATE SET t.salary = t.salary + 1
           |WHEN NOT MATCHED THEN
           | INSERT (pk, salary, dep) VALUES (s.pk, 0, 'new')
           |WHEN NOT MATCHED BY SOURCE AND pk = 1 THEN
           | DELETE
           |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(2, 200, "software"), // unchanged
          Row(3, 301, "hr"), // update
          Row(4, 401, "hr"), // update
          Row(5, 501, "hr"), // update
          Row(6, 0, "new"))) // insert

      checkLastWriteInfo(
        expectedRowSchema = table.schema,
        expectedRowIdSchema = Some(StructType(Array(PK_FIELD))),
        expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD_NULLABLE))))

      checkLastWriteLog(
        deleteWriteLogEntry(id = 1, metadata = Row("hr", null)),
        updateWriteLogEntry(id = 3, metadata = Row("hr", null), data = Row(3, 301, "hr")),
        updateWriteLogEntry(id = 4, metadata = Row("hr", null), data = Row(4, 401, "hr")),
        updateWriteLogEntry(id = 5, metadata = Row("hr", null), data = Row(5, 501, "hr")),
        insertWriteLogEntry(data = Row(6, 0, "new")))
    }
  }

  test("SPARK-60667: merge with type coercion handles metadata columns correctly") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |{ "pk": 4, "salary": 400, "dep": "hr" }
          |{ "pk": 5, "salary": 500, "dep": "hr" }
          |""".stripMargin)

      val sourceDF = Seq(3, 4, 5, 6).toDF("pk")
      sourceDF.createOrReplaceTempView("source")

      // the MATCHED condition references a metadata column and needs type coercion
      // (`t.salary < 600.5`), so the MERGE is resolved only in a later iteration of the analyzer
      sql(
        s"""MERGE INTO $tableNameAsString t
           |USING source s
           |ON t.pk = s.pk
           |WHEN MATCHED AND t._partition = 'hr' AND t.salary < 600.5 THEN
           | UPDATE SET t.salary = t.salary + 1
           |WHEN NOT MATCHED THEN
           | INSERT (pk, salary, dep) VALUES (s.pk, 0, 'new')
           |WHEN NOT MATCHED BY SOURCE AND pk = 1 THEN
           | DELETE
           |""".stripMargin)

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(2, 200, "software"), // unchanged
          Row(3, 301, "hr"), // update
          Row(4, 401, "hr"), // update
          Row(5, 501, "hr"), // update
          Row(6, 0, "new"))) // insert

      checkLastWriteInfo(
        expectedRowSchema = table.schema,
        expectedRowIdSchema = Some(StructType(Array(PK_FIELD))),
        expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD_NULLABLE))))

      checkLastWriteLog(
        deleteWriteLogEntry(id = 1, metadata = Row("hr", null)),
        updateWriteLogEntry(id = 3, metadata = Row("hr", null), data = Row(3, 301, "hr")),
        updateWriteLogEntry(id = 4, metadata = Row("hr", null), data = Row(4, 401, "hr")),
        updateWriteLogEntry(id = 5, metadata = Row("hr", null), data = Row(5, 501, "hr")),
        insertWriteLogEntry(data = Row(6, 0, "new")))
    }
  }

  test("SPARK-63564: merge runtime group filtering with correlated subquery in source") {
    withSQLConf(SQLConf.RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED.key -> "true") {
      withTempView("excluded") {
        createAndInitTable("pk INT NOT NULL, salary INT, dep STRING NOT NULL",
          """{ "pk": 1, "salary": 100, "dep": "hr" }
            |{ "pk": 2, "salary": 200, "dep": "software" }
            |""".stripMargin)

        sql(s"CREATE TABLE $sourceNameAsString (pk INT, salary INT)")
        sql(s"INSERT INTO $sourceNameAsString VALUES (1, 150), (2, 250)")
        Seq(2).toDF("pk").createOrReplaceTempView("excluded")

        executeAndCheckScans(
          s"""MERGE INTO $tableNameAsString t
             |USING (
             |  SELECT s.pk, s.salary FROM $sourceNameAsString s
             |  WHERE NOT EXISTS (SELECT 1 FROM excluded e WHERE e.pk = s.pk)
             |) src
             |ON t.pk = src.pk
             |WHEN MATCHED THEN UPDATE SET t.salary = src.salary
             |""".stripMargin,
          primaryScanSchema = "pk INT, dep STRING, _partition STRING",
          groupFilterScanSchema = Some("pk INT, dep STRING"))

        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Seq(Row(1, 150, "hr"), Row(2, 200, "software")))

        checkLastWriteLog(
          updateWriteLogEntry(id = 1, metadata = Row("hr", null), data = Row(1, 150, "hr")))
      }
    }
  }
}
