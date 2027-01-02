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

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.{DynamicPruning, DynamicPruningExpression}
import org.apache.spark.sql.connector.catalog.BufferedRows
import org.apache.spark.sql.connector.expressions.LogicalExpressions.{identity, reference}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.execution.{InSubqueryExec, SparkPlan}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class DeltaBasedRowLevelOperationCatalystRuntimeFilterSuite
  extends RowLevelOperationCatalystRuntimeFilterSuiteBase {

  import testImplicits._

  override protected def extraTableProps: java.util.Map[String, String] = {
    val props = super.extraTableProps
    props.put("supports-deltas", "true")
    props
  }

  test("delete does not use group filtering when the group key is not scanned") {
    // the table is partitioned by dep, so hr and software are the two groups
    createAndInitTable("pk INT NOT NULL, id INT, salary INT, dep STRING",
      """{ "pk": 1, "id": 1, "salary": 300, "dep": "hr" }
        |{ "pk": 2, "id": 2, "salary": 150, "dep": "software" }
        |{ "pk": 3, "id": 3, "salary": 120, "dep": "hr" }
        |""".stripMargin)

    val executedPlan = executeAndKeepPlan {
      sql(s"DELETE FROM $tableNameAsString WHERE salary IN (300, 400, 500)")
    }
    // a delta-based delete scans the row ID, the condition columns and the metadata columns, so
    // `dep` is not read and the scan cannot declare it as a filter attribute
    assertNoCatalystGroupFilter(executedPlan)

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Row(2, 2, 150, "software") :: Row(3, 3, 120, "hr") :: Nil)
  }

  test("SPARK-60863: delete prunes by a scalar subquery condition on the group key") {
    withTempView("src") {
      createAndInitTable("pk INT NOT NULL, id INT, salary INT, dep STRING",
        """{ "pk": 1, "id": 1, "salary": 300, "dep": "hr" }
          |{ "pk": 2, "id": 2, "salary": 150, "dep": "software" }
          |{ "pk": 3, "id": 3, "salary": 120, "dep": "hr" }
          |""".stripMargin)
      Seq("hr").toDF("d").createOrReplaceTempView("src")

      // a delta-based delete writes only the rows it reads, so its condition can prune the scan
      val executedPlan = executeAndKeepPlan {
        sql(s"DELETE FROM $tableNameAsString WHERE dep = (SELECT max(d) FROM src)")
      }
      val Seq(batchScan) = collect(executedPlan) { case s: BatchScanExec => s }
      assert(batchScan.runtimeFilters.exists(!_.isInstanceOf[DynamicPruning]),
        s"expected the condition among the runtime filters, got ${batchScan.runtimeFilters}")

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(2, 2, 150, "software") :: Nil)
    }
  }

  test("SPARK-62140: update does not prune by a nullable group key") {
    withTempView("updated_id") {
      // dep is nullable, so pk 3 lives in the null group
      createAndInitTable("pk INT NOT NULL, id INT, salary INT, dep STRING",
        """{ "pk": 1, "id": 1, "salary": 300, "dep": "hr" }
          |{ "pk": 2, "id": 2, "salary": 150, "dep": "software" }
          |{ "pk": 3, "id": 3, "salary": 120, "dep": null }
          |""".stripMargin)
      Seq(1, 3).toDF().createOrReplaceTempView("updated_id")

      val executedPlan = executeAndKeepPlan {
        sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE id IN (SELECT * FROM updated_id)")
      }
      // pruning by dep would never read the null group, leaving pk 3 unchanged
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, -1, "hr") :: Row(2, 2, 150, "software") :: Row(3, 3, -1, null) :: Nil)
      assertNoRuntimeGroupFilter(executedPlan)
    }
  }

  test("SPARK-62140: merge does not prune by a nullable group key") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, id INT, salary INT, dep STRING",
        """{ "pk": 1, "id": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "id": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "id": 3, "salary": 300, "dep": null }
          |""".stripMargin)
      Seq(1, 3, 4).toDF("pk").createOrReplaceTempView("source")

      val executedPlan = executeAndKeepPlan {
        sql(
          s"""MERGE INTO $tableNameAsString t
             |USING source s
             |ON t.pk = s.pk
             |WHEN MATCHED THEN
             | UPDATE SET t.salary = t.salary + 1
             |WHEN NOT MATCHED THEN
             | INSERT (pk, id, salary, dep) VALUES (s.pk, 0, 0, null)
             |""".stripMargin)
      }
      // pruning by dep would never read the null group, so pk 3 would not match and would be
      // inserted again instead of updated
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 1, 101, "hr"),
          Row(2, 2, 200, "software"),
          Row(3, 3, 301, null),
          Row(4, 0, 0, null)))
      assertNoRuntimeGroupFilter(executedPlan)
    }
  }

  test("SPARK-62140: prune only by the group keys that cannot be null") {
    withTempView("updated_id") {
      val schema = "pk INT NOT NULL, id INT, salary INT, region STRING NOT NULL, dep STRING"
      createTable(schema, Array[Transform](identity(reference(Seq("region"))),
        identity(reference(Seq("dep")))))
      append(schema,
        """{ "pk": 1, "id": 1, "salary": 300, "region": "west", "dep": "hr" }
          |{ "pk": 2, "id": 2, "salary": 150, "region": "west", "dep": null }
          |{ "pk": 3, "id": 3, "salary": 120, "region": "east", "dep": "hr" }
          |""".stripMargin)
      Seq(2).toDF().createOrReplaceTempView("updated_id")

      val executedPlan = executeAndKeepPlan {
        sql(s"UPDATE $tableNameAsString SET salary = -1 WHERE id IN (SELECT * FROM updated_id)")
      }
      val batchScans = collect(executedPlan) { case s: BatchScanExec => s }
      assert(batchScans.nonEmpty, "expected a batch scan for the row-level operation")
      batchScans.foreach { batchScan =>
        batchScan.runtimeFilters match {
          case Seq(DynamicPruningExpression(in: InSubqueryExec)) =>
            assert(in.child.references.map(_.name).toSeq === Seq("region"),
              s"expected the group filter keyed on region only, got ${in.child}")
          case other => fail(s"expected a single dynamic pruning group filter, got $other")
        }
        // east holds no matching row, so only the west groups, including its null dep, are read
        val readGroups = batchScan.filteredPartitions.flatten
          .map(_.asInstanceOf[BufferedRows].keyString()).distinct
        assert(readGroups.sorted === Seq("west/hr", "west/null"),
          s"unexpected groups read: ${readGroups.mkString(", ")}")
      }

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 1, 300, "west", "hr"),
          Row(2, 2, -1, "west", null),
          Row(3, 3, 120, "east", "hr")))
    }
  }

  test("SPARK-62140: do not prune by a required field of a nullable struct") {
    withTempView("source") {
      // dep.name is required, but dep is nullable, so dep.name is null wherever dep is null
      val schema = "pk INT NOT NULL, id INT, salary INT, " +
        "dep STRUCT<name: STRING NOT NULL, region: STRING>"
      createTable(schema, Array[Transform](identity(reference(Seq("dep", "name")))))
      append(schema,
        """{"pk":1,"id":1,"salary":100,"dep":{"name":"hr","region":"west"}}
          |{"pk":2,"id":2,"salary":200,"dep":{"name":"software","region":"west"}}
          |{"pk":3,"id":3,"salary":300,"dep":null}
          |""".stripMargin)
      Seq(1, 3).toDF("pk").createOrReplaceTempView("source")

      val executedPlan = executeAndKeepPlan {
        sql(
          s"""MERGE INTO $tableNameAsString t
             |USING source s
             |ON t.pk = s.pk
             |WHEN MATCHED THEN
             | UPDATE SET t.salary = t.salary + 1
             |""".stripMargin)
      }
      // pruning by dep.name would never read the group of the null dep, leaving pk 3 unchanged
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, 1, 101, Row("hr", "west")) ::
          Row(2, 2, 200, Row("software", "west")) ::
          Row(3, 3, 301, null) :: Nil)
      assertNoRuntimeGroupFilter(executedPlan)
    }
  }

  private def assertNoRuntimeGroupFilter(executedPlan: SparkPlan): Unit = {
    val batchScans = collect(executedPlan) { case s: BatchScanExec => s }
    assert(batchScans.nonEmpty, "expected a batch scan for the row-level operation")
    assert(batchScans.forall(_.runtimeFilters.isEmpty),
      s"expected no runtime group filters, got ${batchScans.flatMap(_.runtimeFilters)}")
  }
}
