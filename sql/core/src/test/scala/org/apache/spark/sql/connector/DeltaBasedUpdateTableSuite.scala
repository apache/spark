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

import org.apache.spark.sql.QueryTest.withQueryExecutionsCaptured
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.InSubquery
import org.apache.spark.sql.catalyst.planning.DeltaBasedRowLevelOperation
import org.apache.spark.sql.catalyst.trees.TreePattern.DYNAMIC_PRUNING_EXPRESSION
import org.apache.spark.sql.catalyst.util.CharVarcharReadMode
import org.apache.spark.sql.connector.read.LocalScan
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class DeltaBasedUpdateTableSuite extends DeltaBasedUpdateTableSuiteBase {

  import testImplicits._

  override protected lazy val extraTableProps: java.util.Map[String, String] = {
    val props = new java.util.HashMap[String, String]()
    props.put("supports-deltas", "true")
    props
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
      expectedRowSchema = StructType(table.schema.map {
        case attr if attr.name == "id" => attr.copy(nullable = false) // input is a constant
        case attr => attr
      }),
      expectedRowIdSchema = Some(StructType(Array(PK_FIELD))),
      expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD_NULLABLE))))

    checkLastWriteLog(
      updateWriteLogEntry(id = 1, metadata = Row("hr", null), data = Row(1, -1, "hr")))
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
        expectedRowSchema = StructType(table.schema.map {
          case attr if attr.name == "id" => attr.copy(nullable = false) // input is a constant
          case attr => attr
        }),
        expectedRowIdSchema = Some(StructType(Array(PK_FIELD))),
        expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD_NULLABLE))))

      checkLastWriteLog(
        updateWriteLogEntry(id = 1, metadata = Row("hr", null), data = Row(1, -1, "hr")))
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
      expectedRowSchema = StructType(table.schema.map {
        case attr if attr.name == "id" => attr.copy(nullable = false) // input is a constant
        case attr => attr
      }),
      expectedRowIdSchema = Some(StructType(Array(PK_FIELD))),
      expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD_NULLABLE))))

    checkLastWriteLog(
      updateWriteLogEntry(id = 1, metadata = Row("hr", null), data = Row(1, -1, "hr")))
  }

  test("SPARK-61683: update of a table accepting any schema handles metadata columns correctly") {
    createAndInitTable("pk INT NOT NULL, id INT, dep STRING",
      """{ "pk": 1, "id": 1, "dep": "hr" }
        |{ "pk": 2, "id": 2, "dep": "software" }
        |{ "pk": 3, "id": 3, "dep": "hr" }
        |""".stripMargin)
    sql(s"ALTER TABLE $tableNameAsString SET TBLPROPERTIES ('accept-any-schema' = 'true')")

    // Spark does not align the assignments for such a table, so this SET clause lists every column
    // of the target table, including the metadata columns that AddMetadataColumns adds to it
    sql(
      s"""UPDATE $tableNameAsString
         |SET pk = pk, id = -1, dep = dep, index = index, _partition = _partition
         |WHERE id IN (1, 100)
         |""".stripMargin)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(1, -1, "hr") :: Row(2, 2, "software") :: Row(3, 3, "hr") :: Nil)

    checkLastWriteInfo(
      expectedRowSchema = StructType(table.schema.map {
        case attr if attr.name == "id" => attr.copy(nullable = false) // input is a constant
        case attr => attr
      }),
      expectedRowIdSchema = Some(StructType(Array(PK_FIELD))),
      expectedMetadataSchema = Some(StructType(Array(PARTITION_FIELD, INDEX_FIELD_NULLABLE))))

    checkLastWriteLog(
      updateWriteLogEntry(id = 1, metadata = Row("hr", null), data = Row(1, -1, "hr")))
  }

  test("update runtime group filtering (DPP enabled)") {
    withSQLConf(SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true") {
      checkUpdateRuntimeGroupFiltering()
    }
  }

  test("update runtime group filtering (DPP disabled)") {
    withSQLConf(SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "false") {
      checkUpdateRuntimeGroupFiltering()
    }
  }

  test("update runtime group filtering (AQE enabled)") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      checkUpdateRuntimeGroupFiltering()
    }
  }

  test("update runtime group filtering (AQE disabled)") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      checkUpdateRuntimeGroupFiltering()
    }
  }

  gridTest("SPARK-62532: an unconditional whole-row delta UPDATE can pad in its scan")(
      Seq((false, true), (true, true), (true, false))) { case (inScan, noMetadata) =>
    withCharReadPadding(inScan) {
      sql(s"""CREATE TABLE $tableNameAsString (pk INT NOT NULL, dep CHAR(3))
             |PARTITIONED BY (dep)
             |TBLPROPERTIES ('supports-deltas'='true', 'no-metadata'='$noMetadata')
             |""".stripMargin)
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"INSERT INTO $tableNameAsString VALUES (1, 'hr')")
      }
      withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
        val Seq(qe) = withQueryExecutionsCaptured(spark) {
          sql(s"UPDATE $tableNameAsString SET pk = pk, dep = dep")
        }
        val targetModes = qe.analyzed.collect {
          case DeltaBasedRowLevelOperation(_, _, _, r: DataSourceV2Relation) =>
            r.charVarcharReadMode
        }
        assert(targetModes == Seq(Option.when(inScan)(CharVarcharReadMode.Padding)), qe.analyzed)

        // The metadata layout preserves _partition but projects NULL for index on UPDATE,
        // so the read projection must pad dep even though all data assignments are identities.
        val modes = collect(qe.executedPlan) {
          case s: BatchScanExec => s.charVarcharReadNormalization.map(_.mode)
        }
        assert(modes == Seq(Option.when(inScan && noMetadata)(CharVarcharReadMode.Padding)),
          qe.executedPlan)
      }
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Row(1, "hr "))
      }
    }
  }

  gridTest("SPARK-62532: a local row-level read filters on the stored CHAR group key")(
      Seq(false, true)) { inScan =>
    withCharReadPadding(inScan) {
      sql(s"""CREATE TABLE $tableNameAsString (pk INT NOT NULL, id INT, dep CHAR(3) NOT NULL)
             |PARTITIONED BY (dep)
             |TBLPROPERTIES ('supports-deltas'='true', 'use-local-row-level-scan'='true')
             |""".stripMargin)
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"INSERT INTO $tableNameAsString VALUES (1, 0, 'hr'), (2, 0, 'it')")
      }

      withSQLConf(
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
          SQLConf.RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED.key -> "true") {
        val Seq(qe) = withQueryExecutionsCaptured(spark) {
          sql(s"UPDATE $tableNameAsString SET pk = pk, id = length(dep), dep = dep WHERE pk = 1")
        }
        val target = qe.analyzed.collectFirst {
          case DeltaBasedRowLevelOperation(_, _, Some(_), r: DataSourceV2Relation) => r
        }.getOrElse(fail(s"expected an analyzed delta target: ${qe.analyzed}"))
        assert(target.charVarcharReadMode == Option.when(inScan)(CharVarcharReadMode.Padding))
        val plan = qe.optimizedPlan
        val read = plan.collectFirst {
          case DeltaBasedRowLevelOperation(_, _, Some(_), r: DataSourceV2ScanRelation)
              if r.scan.isInstanceOf[LocalScan] => r
        }.getOrElse(fail(s"expected a delta group condition and local scan: $plan"))
        // The UPDATE is not a direct read: its projection, not the local scan, pads the key.
        assert(read.relation.charVarcharReadMode.isEmpty)
        assert(read.runtimeFilterAttrs.map(_.name).toSet == Set("dep"))
        assert(plan.containsPattern(DYNAMIC_PRUNING_EXPRESSION), plan)
      }

      // The matching stored key is 'hr', but the UPDATE reads 'hr '.
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        checkAnswer(sql(s"SELECT * FROM $tableNameAsString"),
          Seq(Row(1, 3, "hr "), Row(2, 0, "it")))
      }
    }
  }

  private def checkUpdateRuntimeGroupFiltering(): Unit = {
    withTable(tableNameAsString) {
      withTempView("deleted_id") {
        createAndInitTable("pk INT NOT NULL, id INT, salary INT, dep STRING NOT NULL",
          """{ "pk": 1, "id": 1, "salary": 300, "dep": "hr" }
            |{ "pk": 2, "id": 2, "salary": 150, "dep": "software" }
            |{ "pk": 3, "id": 3, "salary": 120, "dep": "hr" }
            |""".stripMargin)

        val deletedIdDF = Seq(Some(1), None).toDF()
        deletedIdDF.createOrReplaceTempView("deleted_id")

        executeAndCheckScans(
          s"UPDATE $tableNameAsString SET salary = -1 WHERE id IN (SELECT * FROM deleted_id)",
          primaryScanSchema = "pk INT, id INT, dep STRING, _partition STRING",
          groupFilterScanSchema = Some("id INT, dep STRING"))

        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Row(1, 1, -1, "hr") :: Row(2, 2, 150, "software") :: Row(3, 3, 120, "hr") :: Nil)
      }
    }
  }

  test("update does not double plan table") {
    createAndInitTable("pk INT NOT NULL, id INT, salary INT, dep STRING",
      """{ "pk": 1, "id": 1, "salary": 300, "dep": 'hr' }
        |{ "pk": 2, "id": 2, "salary": 150, "dep": 'software' }
        |{ "pk": 3, "id": 3, "salary": 120, "dep": 'hr' }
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
      Row(1, 1, -1, "hr") :: Row(2, 2, 150, "software") :: Row(3, 3, 120, "hr") :: Nil)
  }
}
