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

import java.util

import scala.jdk.CollectionConverters._

import org.apache.logging.log4j.Level

import org.apache.spark.SparkConf
import org.apache.spark.sql.{sources, Column, DataFrame, Row}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.ResolveSchemaEvolution
import org.apache.spark.sql.classic.{Dataset, MergeIntoWriter}
import org.apache.spark.sql.connector.catalog.{Aborted, Column => V2Column, Committed, InMemoryBaseTable, InMemoryRowLevelOperationTable, InMemoryRowLevelOperationTableCatalog, InMemoryTableCatalog, TableCapability, Txn}
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.catalog.TableCapability.{ACCEPT_ANY_SCHEMA, AUTOMATIC_SCHEMA_EVOLUTION}
import org.apache.spark.sql.connector.catalog.TableInfo
import org.apache.spark.sql.connector.catalog.constraints.Constraint
import org.apache.spark.sql.connector.catalog.transactions.TransactionInfoImpl
import org.apache.spark.sql.connector.distributions.Distribution
import org.apache.spark.sql.connector.expressions.{SortOrder, Transform}
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.columnar.{InMemoryRelation, InMemoryTableScanExec}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.SchemaAlignmentConfig
import org.apache.spark.sql.types.{BooleanType, IntegerType, LongType, StringType, StructType}
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class MergeIntoDataFrameSuite extends RowLevelOperationSuiteBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(InMemoryBaseTable.ASSIGN_COLUMN_IDS, "true")
    .set("spark.sql.catalog.non_txn", classOf[NonTransactionalRowLevelOperationCatalog].getName)

  import testImplicits._

  private def targetTableCol(colName: String): Column = {
    col(tableNameAsString + "." + colName)
  }

  test("self merge with transactional checks") {
    // create table
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    // create a source on top of itself that will be fully resolved and analyzed
    val sourceDF = spark.table(tableNameAsString)
      .where("salary == 100")
      .as("source")
    sourceDF.queryExecution.assertAnalyzed()

    // merge into table using the source on top of itself
    val (txn, txnTables) = executeTransaction {
      sourceDF
        .mergeInto(
          tableNameAsString,
          $"source.pk" === targetTableCol("pk") && targetTableCol("dep") === "hr")
        .whenMatched()
        .update(Map("salary" -> targetTableCol("salary").plus(1)))
        .whenNotMatched()
        .insertAll()
        .merge()
    }

    // check txn was properly committed and closed
    assert(txn.currentState == Committed)
    assert(txn.isClosed)
    assert(txnTables.size == 1)
    assert(table.version() == "2")

    // check all table scans
    val targetTxnTable = txnTables(tableNameAsString)
    assert(targetTxnTable.scanEvents.size == 4)

    // check table scans as MERGE target
    val numTargetScans = targetTxnTable.scanEvents.flatten.count {
      case sources.EqualTo("dep", "hr") => true
      case _ => false
    }
    assert(numTargetScans == 2)

    // check table scans as MERGE source
    val numSourceScans = targetTxnTable.scanEvents.flatten.count {
      case sources.EqualTo("salary", 100) => true
      case _ => false
    }
    assert(numSourceScans == 2)

    // check txn state was propagated correctly
    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 101, "hr"), // update
        Row(2, 200, "software"), // unchanged
        Row(3, 300, "hr"))) // unchanged
  }

  for (alterClause <- Seq(
         "ADD COLUMN new_col INT",
         "DROP COLUMN salary",
         "ALTER COLUMN salary TYPE BIGINT",
         "ALTER COLUMN pk DROP NOT NULL"))
  test(s"self merge fails when source schema changes after analysis - DDL: $alterClause" ) {
    withTable(tableNameAsString) {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      val sourceDF = spark.table(tableNameAsString).where("salary == 100").as("source")
      sourceDF.queryExecution.assertAnalyzed()

      sql(s"ALTER TABLE $tableNameAsString $alterClause")

      val e = intercept[AnalysisException] {
        sourceDF
          .mergeInto(tableNameAsString, $"source.pk" === targetTableCol("pk"))
          .whenMatched()
          .update(Map("salary" -> targetTableCol("salary").plus(1)))
          .merge()
      }

      assert(
        e.getCondition == "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        alterClause)
      assert(catalog.lastTransaction.currentState == Aborted, alterClause)
      assert(catalog.lastTransaction.isClosed, alterClause)
    }
  }

  test("self merge fails when source table is dropped and recreated after analysis") {
    withTable(tableNameAsString) {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      val sourceDF = spark.table(tableNameAsString).where("salary == 100").as("source")
      sourceDF.queryExecution.assertAnalyzed()

      val originalId = catalog.loadTable(ident).id

      sql(s"DROP TABLE $tableNameAsString")
      sql(s"CREATE TABLE $tableNameAsString (pk INT NOT NULL, salary INT, dep STRING)")
      val newId = catalog.loadTable(ident).id
      assert(originalId != newId)

      val e = intercept[AnalysisException] {
        sourceDF
          .mergeInto(tableNameAsString, $"source.pk" === targetTableCol("pk"))
          .whenMatched()
          .update(Map("salary" -> targetTableCol("salary").plus(1)))
          .merge()
      }

      assert(e.getCondition == "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.TABLE_ID_MISMATCH")
      assert(catalog.lastTransaction.currentState == Aborted)
      assert(catalog.lastTransaction.isClosed)
    }
  }

  test("self merge fails when column is dropped and re-added after analysis") {
    withTable(tableNameAsString) {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      val sourceDF = spark.table(tableNameAsString).where("salary == 100").as("source")
      sourceDF.queryExecution.assertAnalyzed()

      sql(s"ALTER TABLE $tableNameAsString DROP COLUMN salary")
      sql(s"ALTER TABLE $tableNameAsString ADD COLUMN salary INT")

      checkError(
        exception = intercept[AnalysisException] {
          sourceDF
            .mergeInto(tableNameAsString, $"source.pk" === targetTableCol("pk"))
            .whenMatched()
            .update(Map("salary" -> targetTableCol("salary").plus(1)))
            .merge()
        },
        condition = "INCOMPATIBLE_TABLE_CHANGE_AFTER_ANALYSIS.COLUMNS_MISMATCH",
        matchPVals = true,
        parameters = Map("tableName" -> ".*", "errors" -> ".*"))

      assert(catalog.lastTransaction.currentState == Aborted)
      assert(catalog.lastTransaction.isClosed)
    }
  }

  test("merge into empty table with NOT MATCHED clause") {
    withTempView("source") {
      createTable("pk INT NOT NULL, salary INT, dep STRING")

      val sourceRows = Seq(
        (1, 100, "hr"),
        (2, 200, "finance"),
        (3, 300, "hr"))
      sourceRows.toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenNotMatched()
        .insertAll()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 100, "hr"), // insert
          Row(2, 200, "finance"), // insert
          Row(3, 300, "hr"))) // insert
    }
  }

  test("merge into empty table with conditional NOT MATCHED clause") {
    withTempView("source") {
      createTable("pk INT NOT NULL, salary INT, dep STRING")

      val sourceRows = Seq(
        (1, 100, "hr"),
        (2, 200, "finance"),
        (3, 300, "hr"))
      sourceRows.toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenNotMatched($"source.pk" >= 2)
        .insertAll()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(2, 200, "finance"), // insert
          Row(3, 300, "hr"))) // insert
    }
  }

  test("merge into with conditional WHEN MATCHED clause (update)") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "corrupted" }
          |""".stripMargin)

      val sourceRows = Seq(
        (1, 100, "software"),
        (2, 200, "finance"),
        (3, 300, "software"))
      sourceRows.toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched($"source.pk" === 2)
        .updateAll()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 100, "hr"), // unchanged
          Row(2, 200, "finance"))) // update
    }
  }

  test("merge into fails if a condition has an optional reference") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |""".stripMargin)
      Seq((1, 100, "software")).toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      // A column that the source does not have must not turn the condition into NULL IS NULL.
      withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
        checkError(
          exception = intercept[AnalysisException] {
            spark.table("source")
              .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
              .whenMatched(expr("source.archived? IS NULL"))
              .delete()
              .merge()
          },
          condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
          sqlState = "0A000",
          parameters = Map("context" -> "MERGE"),
          context = ExpectedContext(fragment = "source.archived?", start = 0, stop = 15))

        // Also in the plan of a subquery of an assignment.
        checkError(
          exception = intercept[AnalysisException] {
            spark.table("source")
              .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
              .whenMatched()
              .update(Map("salary" -> expr("(SELECT max(bonus?) FROM source)")))
              .merge()
          },
          condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
          sqlState = "0A000",
          parameters = Map("context" -> "MERGE"),
          context = ExpectedContext(fragment = "bonus?", start = 12, stop = 17))
        // Also in a subquery built from a Dataset, whose plan is analyzed when it is built.
        val maxBonus = "coalesce(max(bonus?[0]), 0)"
        checkError(
          exception = intercept[AnalysisException] {
            spark.table("source")
              .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
              .whenMatched()
              .update(Map("salary" -> spark.table("source").selectExpr(maxBonus).scalar()))
              .merge()
          },
          condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
          sqlState = "0A000",
          parameters = Map("context" -> "MERGE"),
          context = ExpectedContext(
            fragment = "bonus?",
            start = maxBonus.indexOf("bonus?"),
            stop = maxBonus.indexOf("bonus?") + 5))
      }

      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Seq(Row(1, 100, "hr")))
    }
  }

  test("merge into fails if the source has an optional reference") {
    withTempView("source", "source_v") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |""".stripMargin)
      Seq((1, 100, "software")).toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
        // The unanalyzed plan of the source is analyzed as part of the MERGE, so a column that the
        // source does not have must not make `is_deleted = true` false for every row, like in the
        // source query of the SQL statement.
        val sourceSql = "SELECT pk, is_deleted? AS is_deleted FROM source"
        checkError(
          exception = intercept[AnalysisException] {
            spark.sql(sourceSql)
              .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
              .whenMatched(expr("is_deleted = true"))
              .delete()
              .merge()
          },
          condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
          sqlState = "0A000",
          parameters = Map("context" -> "MERGE"),
          context = ExpectedContext(fragment = "is_deleted?", start = 11, stop = 21))
        checkError(
          exception = intercept[AnalysisException] {
            spark.table("source").selectExpr("pk", "archived? AS archived")
              .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
              .whenMatched(expr("archived IS NULL"))
              .delete()
              .merge()
          },
          condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
          sqlState = "0A000",
          parameters = Map("context" -> "MERGE"),
          context = ExpectedContext(fragment = "archived?", start = 0, stop = 8))

        // A view resolves its own optional references, so a source that reads it is fine.
        sql(s"CREATE TEMPORARY VIEW source_v AS $sourceSql")
        spark.table("source_v")
          .mergeInto(tableNameAsString, $"source_v.pk" === col(tableNameAsString + ".pk"))
          .whenMatched(expr("source_v.is_deleted = true"))
          .delete()
          .merge()
      }

      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Seq(Row(1, 100, "hr")))
    }
  }

  test("merge into fails if an analyzed operation of the source has an optional reference") {
    withTempView("source", "source_v") {
      withUserDefinedFunction(
          "archived_flag" -> true, "source_rows" -> true, "flag_rows" -> true) {
        createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
          """{ "pk": 1, "salary": 100, "dep": "hr" }
            |""".stripMargin)
        Seq((1, 100, "software")).toDF("pk", "salary", "dep").createOrReplaceTempView("source")
        val target = tableNameAsString

        def merge(source: DataFrame): Unit = {
          source
            .mergeInto(target, $"s.pk" === col(target + ".pk"))
            .whenMatched(expr("s.archived = true"))
            .delete()
            .merge()
        }

        def checkMergeFails(source: => DataFrame, sqlText: String, reference: String): Unit = {
          checkError(
            exception = intercept[AnalysisException](merge(source)),
            condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
            sqlState = "0A000",
            parameters = Map("context" -> "MERGE"),
            context = ExpectedContext(
              fragment = reference,
              start = sqlText.indexOf(reference),
              stop = sqlText.indexOf(reference) + reference.length - 1))
        }

        withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
          // A Dataset operation builds on the analyzed plan of the one before it, so the optional
          // reference of the `selectExpr` is already the NULL that it resolved to.
          val selected = spark.table("source").selectExpr("pk", "archived? AS archived")
          Seq(selected.as("s"), selected.filter("pk > 0").as("s")).foreach { source =>
            checkError(
              exception = intercept[AnalysisException](merge(source)),
              condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
              sqlState = "0A000",
              parameters = Map("context" -> "MERGE"),
              context = ExpectedContext(fragment = "archived?", start = 0, stop = 8))
          }
          // Also a path of a missing VARIANT column.
          checkError(
            exception = intercept[AnalysisException] {
              merge(spark.table("source")
                .selectExpr("pk", "CAST(missing?:a AS BOOLEAN) AS archived").as("s"))
            },
            condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
            sqlState = "0A000",
            parameters = Map("context" -> "MERGE"),
            context = ExpectedContext(fragment = "missing?:a", start = 5, stop = 14))
          // The rest of the analysis of the operation can replace the NULL that the reference
          // resolved to: an extraction from it, an IF over it, and a row of an inline table are
          // folded, and an argument of a SQL table function is a part of the plan of the function.
          Seq(
            "attrs?['active']" -> "attrs?",
            "tags?[0]" -> "tags?",
            "items?[0].sku" -> "items?",
            "IF(is_active?, true, false)" -> "is_active?"
          ).foreach { case (expression, reference) =>
            val selectItem = s"$expression AS archived"
            checkMergeFails(
              spark.table("source").selectExpr("pk", selectItem).as("s"), selectItem, reference)
          }
          val inlineTable = "SELECT * FROM VALUES (1, flag?) AS t(pk, archived)"
          checkMergeFails(spark.sql(inlineTable).as("s"), inlineTable, "flag?")
          // The single-pass resolver records the NULL on the plan that it returns as well.
          val ifItem = "IF(is_active?, true, false) AS archived"
          val singlePassSource =
            withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
              spark.table("source").selectExpr("pk", ifItem)
            }
          checkMergeFails(singlePassSource.as("s"), ifItem, "is_active?")
          sql("CREATE TEMPORARY FUNCTION flag_rows(flag BOOLEAN) " +
            "RETURNS TABLE (archived BOOLEAN) RETURN SELECT flag")
          val lateralCall = "SELECT pk, f.archived FROM source, LATERAL flag_rows(archived?) f"
          checkMergeFails(spark.sql(lateralCall).as("s"), lateralCall, "archived?")

          // The common table expressions of an unanalyzed source are not children of its plan.
          val withCte = "WITH s AS (SELECT pk, archived? AS archived FROM source) SELECT * FROM s"
          checkError(
            exception = intercept[AnalysisException](merge(spark.sql(withCte))),
            condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
            sqlState = "0A000",
            parameters = Map("context" -> "MERGE"),
            context = ExpectedContext(
              fragment = "archived?",
              start = withCte.indexOf("archived?"),
              stop = withCte.indexOf("archived?") + 8))

          // Views and SQL functions resolve their own optional references, also when an
          // operation follows the one that reads them.
          sql("CREATE TEMPORARY VIEW source_v AS SELECT pk, archived? AS archived FROM source")
          sql("CREATE TEMPORARY FUNCTION archived_flag() RETURNS BOOLEAN " +
            "RETURN coalesce(archived?, false)")
          sql("CREATE TEMPORARY FUNCTION source_rows() RETURNS TABLE (pk INT, archived BOOLEAN) " +
            "RETURN SELECT pk, archived? FROM source")
          merge(spark.table("source_v").as("s"))
          merge(spark.table("source").selectExpr("pk", "archived_flag() AS archived").as("s"))
          merge(spark.sql("SELECT * FROM source_rows()").as("s"))
        }

        // The analyzed operations of a source DataFrame keep their NULLs when optional references
        // are disabled before the MERGE.
        val builtWhileEnabled = withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
          spark.table("source").selectExpr("pk", "attrs?['active'] AS archived")
        }
        checkMergeFails(builtWhileEnabled.as("s"), "attrs?['active'] AS archived", "attrs?")

        checkAnswer(sql(s"SELECT * FROM $target"), Seq(Row(1, 100, "hr")))
      }
    }
  }

  test("merge into fails if a Dataset operation rebuilt an analyzed operation of the source " +
      "that has an optional reference") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |""".stripMargin)
      Seq((1, 100, "software")).toDF("pk", "salary", "dep").createOrReplaceTempView("source")
      val target = tableNameAsString

      def checkMergeFails(source: => DataFrame, sqlText: String): Unit = {
        checkError(
          exception = intercept[AnalysisException] {
            source.as("s")
              .mergeInto(target, $"s.pk" === col(target + ".pk"))
              .whenMatched(expr("s.archived IS NULL"))
              .delete()
              .merge()
          },
          condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
          sqlState = "0A000",
          parameters = Map("context" -> "MERGE"),
          context = ExpectedContext(
            fragment = "attrs?",
            start = sqlText.indexOf("attrs?"),
            stop = sqlText.indexOf("attrs?") + 5))
      }

      withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
        // The union of Datasets flattens the analyzed Union of the query into a new one.
        val unionAll = "SELECT pk, attrs?['active'] AS archived FROM source " +
          "UNION ALL SELECT pk + 1 AS pk, attrs?['active'] AS archived FROM source"
        val other = spark.table("source").selectExpr("pk + 2 AS pk", "true AS archived")
        checkMergeFails(spark.sql(unionAll).union(other), unionAll)
        checkMergeFails(spark.sql(unionAll).unionAll(other), unionAll)
        checkMergeFails(spark.sql(unionAll).unionByName(other), unionAll)
        // So does the union of a distinct union of Datasets: it flattens the analyzed Distinct of
        // a SQL UNION, and the Deduplicate of `distinct` over the Union of a UNION ALL. The other
        // operands have the VOID type of `archived` in the query, as the cast that widens a type
        // would come between the unions.
        val union = unionAll.replace("UNION ALL", "UNION")
        val voidOther = spark.table("source").selectExpr("pk + 2 AS pk", "NULL AS archived")
        val voidLast = spark.table("source").selectExpr("pk + 3 AS pk", "NULL AS archived")
        checkMergeFails(spark.sql(union).union(voidOther).distinct().union(voidLast), union)
        checkMergeFails(
          spark.sql(unionAll).distinct().union(voidOther).distinct().union(voidLast), unionAll)

        // A join of Datasets with a condition, `joinWith`, and `joinAsOf` rebuild the analyzed
        // Join whose condition has the reference.
        val left = spark.table("source").as("l")
        val right = spark.table("source").as("r")
        val condition = "l.pk = r.pk AND attrs?['active'] IS NULL"
        checkMergeFails(
          left.join(right, expr(condition)).selectExpr("l.pk", "true AS archived"), condition)
        Seq("inner", "left_outer").foreach { joinType =>
          checkMergeFails(
            left.joinWith(right, expr(condition), joinType)
              .selectExpr("_1.pk AS pk", "true AS archived"),
            condition)
        }
        checkMergeFails(
          left
            .joinAsOf(right, left("pk"), right("pk"), expr(condition), "inner",
              tolerance = null, allowExactMatches = true, direction = "backward")
            .selectExpr("l.pk", "true AS archived"),
          condition)

        // A filter on a grouping column that the Aggregate doesn't output rebuilds the Aggregate.
        // The inline table is evaluated, so only the mark of the Aggregate keeps the reference.
        val aggregate = "SELECT pk, max(archived) AS archived " +
          "FROM VALUES (1, 100, attrs?) AS t(pk, salary, archived) GROUP BY pk, salary"
        checkMergeFails(
          spark.sql(aggregate).select("pk", "archived").filter("salary > 0"), aggregate)
      }

      checkAnswer(sql(s"SELECT * FROM $target"), Seq(Row(1, 100, "hr")))
    }
  }

  test("merge into fails if type coercion replaced the NULL of an optional reference in an " +
      "analyzed operation of the source") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |""".stripMargin)
      Seq((1, 100, "software")).toDF("pk", "salary", "dep").createOrReplaceTempView("source")
      val target = tableNameAsString

      def checkMergeFails(source: DataFrame, selectItem: String, reference: String): Unit = {
        checkError(
          exception = intercept[AnalysisException] {
            source.as("s")
              .mergeInto(target, $"s.pk" === col(target + ".pk"))
              .whenMatched(expr("s.archived IS NULL"))
              .delete()
              .merge()
          },
          condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
          sqlState = "0A000",
          parameters = Map("context" -> "MERGE"),
          context = ExpectedContext(
            fragment = reference,
            start = selectItem.indexOf(reference),
            stop = selectItem.indexOf(reference) + reference.length - 1))
      }

      withSQLConf(
          SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true",
          SQLConf.ANSI_ENABLED.key -> "true") {
        val other = spark.table("source").selectExpr("pk + 1 AS pk", "NULL AS archived")
        // Type coercion replaces the NULL of the reference with a NULL of the type that the
        // comparison or `size` takes, so only the mark records the reference.
        Seq(
          "status? = 'deleted' AS archived" -> "status?",
          "size(tags?) AS archived" -> "tags?"
        ).foreach { case (selectItem, reference) =>
          Seq("false", "true").foreach { singlePass =>
            withClue(s"$selectItem with the single-pass resolver $singlePass: ") {
              val selected =
                withSQLConf(
                  SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
                  SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
                  SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
                  spark.table("source").selectExpr("pk", selectItem)
                }
              checkMergeFails(selected, selectItem, reference)
              checkMergeFails(selected.union(other), selectItem, reference)
              checkMergeFails(
                selected.as("l").join(selected.as("r"), expr("l.pk = r.pk"))
                  .selectExpr("l.pk", "l.archived"),
                selectItem,
                reference)
            }
          }
        }
      }

      checkAnswer(sql(s"SELECT * FROM $target"), Seq(Row(1, 100, "hr")))
    }
  }

  test("merge into fails if the source has an unbound optional named parameter marker") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |""".stripMargin)
      Seq((1, 100, "software")).toDF("pk", "salary", "dep").createOrReplaceTempView("source")
      val sqlText = "SELECT pk, :p? AS archived FROM source WHERE pk = :q"
      Seq(false, true).foreach { constantsOnly =>
        withSQLConf(
            SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true",
            SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> constantsOnly.toString) {
          // The marker without a value is the NULL of a missing reference, also when another
          // marker of the source has a value.
          val source = spark.sql(sqlText, Map("q" -> 1))
          checkError(
            exception = intercept[AnalysisException] {
              source.as("s")
                .mergeInto(tableNameAsString, $"s.pk" === col(tableNameAsString + ".pk"))
                .whenMatched(expr("s.archived IS NULL"))
                .delete()
                .merge()
            },
            condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
            sqlState = "0A000",
            parameters = Map("context" -> "MERGE"),
            context = ExpectedContext(
              fragment = ":p?",
              start = sqlText.indexOf(":p?"),
              stop = sqlText.indexOf(":p?") + 2))
        }
      }
      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Seq(Row(1, 100, "hr")))
    }
  }

  test("merge into uses a source that a drop of a missing optional field left unchanged") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |""".stripMargin)
      Seq((1, 200, "software")).toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
        val source = spark.table("source")
          .selectExpr("pk", "salary", "named_struct('name', dep) AS info")
        // The drop drops nothing, so its analysis returns the analyzed plan of `source`, which
        // the NULL of `info.missing?` is not a part of.
        val dropped = source.drop(expr("info.missing?"))
        assert(dropped.columns === source.columns)
        source.as("s")
          .mergeInto(tableNameAsString, $"s.pk" === col(tableNameAsString + ".pk"))
          .whenMatched()
          .update(Map("salary" -> col("s.salary")))
          .merge()
      }

      checkAnswer(sql(s"SELECT * FROM $tableNameAsString"), Seq(Row(1, 200, "hr")))
    }
  }

  test("merge into with conditional WHEN MATCHED clause (delete)") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "corrupted" }
          |""".stripMargin)

      Seq(1, 2, 3).toDF("pk").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched(col(tableNameAsString + ".salary") === 200)
        .delete()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(Row(1, 100, "hr"))) // unchanged
    }
  }

  test("merge into with assignments to primary key in NOT MATCHED BY SOURCE") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "finance" }
          |""".stripMargin)

      val sourceRows = Seq(
        (1, 100, "software"),
        (5, 500, "finance"))
      sourceRows.toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .update(Map(
           tableNameAsString + ".salary" -> lit(-1)
        ))
        .whenNotMatchedBySource()
        .update(Map(
          tableNameAsString + ".pk" -> lit(-1)
         ))
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, -1, "hr"), // update (matched)
          Row(-1, 200, "finance"))) // update (not matched by source)
    }
  }

  test("merge into with assignments to primary key in MATCHED") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "finance" }
          |""".stripMargin)

      val sourceRows = Seq(
        (1, 100, "software"),
        (5, 500, "finance"))
      sourceRows.toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .update(Map(
          tableNameAsString + ".pk" -> lit(-1)
        ))
        .whenNotMatchedBySource()
        .update(Map(
          tableNameAsString + ".salary" -> lit(-1)
        ))
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(-1, 100, "hr"), // update (matched)
          Row(2, -1, "finance"))) // update (not matched by source)
    }
  }

  test("merge with all types of clauses") {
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

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .update(Map(
          tableNameAsString + ".salary" -> col("cat.ns1.test_table.salary").plus(lit(1))
        ))
        .whenNotMatched()
        .insert(Map(
          "pk" -> col("source.pk"),
          "salary" -> lit(0),
          "dep" -> lit("new")
        ))
        .whenNotMatchedBySource()
        .delete()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(3, 301, "hr"), // update
          Row(4, 401, "hr"), // update
          Row(5, 501, "hr"), // update
          Row(6, 0, "new"))) // insert
    }
  }

  test("merge with all types of clauses (update and insert star)") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "salary": 300, "dep": "software" }
          |""".stripMargin)

      val sourceRows = Seq(
        (1, 101, "support"),
        (2, 201, "support"),
        (4, 401, "support"),
        (5, 501, "support"))
      sourceRows.toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched(col(tableNameAsString + ".pk") === 1)
        .updateAll()
        .whenNotMatched($"source.pk" === 4)
        .insertAll()
        .whenNotMatchedBySource(
          col(tableNameAsString + ".pk") === col(tableNameAsString + ".salary") / 100)
        .delete()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 101, "support"), // update
          Row(2, 200, "software"), // unchanged
          Row(4, 401, "support"))) // insert
    }
  }

  test("merge with all types of conditional clauses") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |{ "pk": 4, "salary": 400, "dep": "hr" }
          |{ "pk": 5, "salary": 500, "dep": "hr" }
          |""".stripMargin)

      val sourceDF = Seq(3, 4, 5, 6, 7).toDF("pk")
      sourceDF.createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched(col(tableNameAsString + ".pk") === 4)
        .update(Map(
          tableNameAsString + ".salary" -> col(tableNameAsString + ".salary").plus(lit(1))
        ))
        .whenNotMatched($"pk" === 6)
        .insert(Map(
          "pk" -> col("source.pk"),
          "salary" -> lit(0),
          "dep" -> lit("new")
        ))
        .whenNotMatchedBySource($"salary" === 100)
        .delete()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(2, 200, "software"), // unchanged
          Row(3, 300, "hr"), // unchanged
          Row(4, 401, "hr"), // update
          Row(5, 500, "hr"), // unchanged
          Row(6, 0, "new"))) // insert
    }
  }

  test("merge with one NOT MATCHED BY SOURCE clause") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |""".stripMargin)

      val sourceDF = Seq(1, 2).toDF("pk")
      sourceDF.createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenNotMatchedBySource()
        .delete()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 100, "hr"), // unchanged
          Row(2, 200, "software"))) // unchanged
    }
  }

  test("merge with one conditional NOT MATCHED BY SOURCE clause") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |""".stripMargin)

      val sourceDF = Seq(2).toDF("pk")
      sourceDF.createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenNotMatchedBySource($"salary" === 100)
        .update(Map(
          "salary" -> lit(-1)
        ))
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, -1, "hr"), // updated
          Row(2, 200, "software"), // unchanged
          Row(3, 300, "hr"))) // unchanged
    }
  }

  test("merge with MATCHED and NOT MATCHED BY SOURCE clauses") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |""".stripMargin)

      val sourceDF = Seq(2).toDF("pk")
      sourceDF.createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .delete()
        .whenNotMatchedBySource($"salary" === 100)
        .update(Map(
          "salary" -> lit(-1)
        ))
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, -1, "hr"), // updated
          Row(3, 300, "hr"))) // unchanged
    }
  }

  test("merge with NOT MATCHED and NOT MATCHED BY SOURCE clauses") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |""".stripMargin)

      val sourceDF = Seq(2, 3, 4).toDF("pk")
      sourceDF.createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenNotMatched()
        .insert(Map(
          "pk" -> col("pk"),
          "salary" -> lit(-1),
          "dep" -> lit("new")
        ))
        .whenNotMatchedBySource()
        .delete()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(2, 200, "software"), // unchanged
          Row(3, 300, "hr"), // unchanged
          Row(4, -1, "new"))) // insert
    }
  }

  test("merge with multiple NOT MATCHED BY SOURCE clauses") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |""".stripMargin)

      val sourceDF = Seq(5, 6, 7).toDF("pk")
      sourceDF.createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenNotMatchedBySource($"salary" === 100)
        .update(Map(
          "salary" -> col("salary").plus(lit(1))
        ))
        .whenNotMatchedBySource($"salary" === 300)
        .delete()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 101, "hr"), // update
          Row(2, 200, "software"))) // unchanged
    }
  }

  test("merge with MATCHED BY SOURCE clause and NULL values") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, id INT, salary INT, dep STRING",
        """{ "pk": 1, "id": null, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "id": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "id": 3, "salary": 300, "dep": "hr" }
          |""".stripMargin)

      val sourceRows = Seq(
        (2, 2, 201, "support"),
        (1, 1, 101, "support"),
        (3, 3, 301, "support"))
      sourceRows.toDF("pk", "id", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString,
          $"source.id" === col(tableNameAsString + ".id") && (col(tableNameAsString + ".id") < 3))
        .whenMatched()
        .updateAll()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, null, 100, "hr"), // unchanged
          Row(2, 2, 201, "support"), // update
          Row(3, 3, 300, "hr"))) // unchanged
    }
  }

  test("merge cardinality check with unconditional MATCHED clause (delete)") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 6, "salary": 600, "dep": "software" }
          |""".stripMargin)

      val sourceRows = Seq(
        (1, 101, "support"),
        (1, 102, "support"),
        (2, 201, "support"))
      sourceRows.toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .delete()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(Row(6, 600, "software"))) // unchanged
    }
  }

  test("merge cardinality check with only NOT MATCHED clauses") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 6, "salary": 600, "dep": "software" }
          |""".stripMargin)

      val sourceRows = Seq(
        (1, 101, "support"),
        (1, 102, "support"),
        (2, 201, "support"))
      sourceRows.toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenNotMatched()
        .insertAll()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 100, "hr"), // unchanged
          Row(2, 201, "support"), // insert
          Row(6, 600, "software"))) // unchanged
    }
  }

  test("merge with extra columns in source") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |{ "pk": 3, "salary": 300, "dep": "hr" }
          |""".stripMargin)

      val sourceRows = Seq(
        (1, "smth", 101, "support"),
        (2, "smth", 201, "support"),
        (4, "smth", 401, "support"))
      sourceRows.toDF("pk", "extra", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .update(Map(
          "salary" -> col("source.salary").plus(lit(1))
        ))
        .whenNotMatched()
        .insert(Map(
          "pk" -> col("source.pk"),
          "salary" -> col("source.salary"),
          "dep" -> col("source.dep")
        ))
        .whenNotMatchedBySource()
        .delete()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 102, "hr"), // update
          Row(2, 202, "software"), // update
          Row(4, 401, "support"))) // insert
    }
  }

  test("merge with NULL values in target and source") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, id INT, salary INT, dep STRING",
        """{ "pk": 1, "id": null, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "id": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      val sourceRows = Seq(
        (5, None, 501, "support"),
        (6, Some(6), 601, "support"))
      sourceRows.toDF("pk", "id", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, null, 100, "hr"), // unchanged
          Row(2, 2, 200, "software"), // unchanged
          Row(5, null, 501, "support"), // insert
          Row(6, 6, 601, "support"))) // insert
    }
  }

  test("merge with <=>") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, id INT, salary INT, dep STRING",
        """{ "pk": 1, "id": null, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "id": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      val sourceRows = Seq(
        (5, None, 501, "support"),
        (6, Some(6), 601, "support"))
      sourceRows.toDF("pk", "id", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.id" <=> col(tableNameAsString + ".id"))
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(2, 2, 200, "software"), // unchanged
          Row(5, null, 501, "support"), // updated
          Row(6, 6, 601, "support"))) // insert
    }
  }

  test("merge with NULL ON condition") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, id INT, salary INT, dep STRING",
        """{ "pk": 1, "id": null, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "id": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      val sourceRows = Seq(
        (5, None, 501, "support"),
        (6, Some(2), 201, "support"))
      sourceRows.toDF("pk", "id", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk") && lit(null))
        .whenMatched()
        .update(Map(
          "salary" -> col("source.salary")
        ))
        .whenNotMatched()
        .insertAll()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, null, 100, "hr"), // unchanged
          Row(2, 2, 200, "software"), // unchanged
          Row(5, null, 501, "support"), // new
          Row(6, 2, 201, "support"))) // new
    }
  }

  test("merge with NULL clause conditions") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      val sourceRows = Seq(
        (1, 101, "support"),
        (3, 301, "support"))
      sourceRows.toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched(lit(null))
        .update(Map(
          "salary" -> col("source.salary")
        ))
        .whenNotMatched(lit(null))
        .insertAll()
        .whenNotMatchedBySource(lit(null))
        .delete()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 100, "hr"), // unchanged
          Row(2, 200, "software"))) // unchanged
    }
  }

  test("merge with multiple matching clauses") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      val sourceRows = Seq(
        (1, 101, "support"),
        (3, 301, "support"))
      sourceRows.toDF("pk", "salary", "dep").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched(col(tableNameAsString + ".pk") === 1)
        .update(Map(
          "salary" -> col(tableNameAsString + ".salary").plus(lit(5))
        ))
        .whenMatched(col(tableNameAsString + ".salary") === 100)
        .update(Map(
          "salary" -> col(tableNameAsString + ".salary").plus(lit(2))
        ))
        .whenNotMatchedBySource(col(tableNameAsString + ".pk") === 2)
        .update(Map(
          "salary" -> col("salary").minus(lit(1))
        ))
        .whenNotMatchedBySource(col(tableNameAsString + ".salary") === 200)
        .delete()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 105, "hr"), // updated (matched)
          Row(2, 199, "software"))) // updated (not matched by source)
    }
  }

  test("merge resolves and aligns columns by name") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      val sourceRows = Seq(
        ("support", 1, 101),
        ("support", 3, 301))
      sourceRows.toDF("dep", "pk", "salary").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 101, "support"), // update
          Row(2, 200, "software"), // unchanged
          Row(3, 301, "support"))) // insert
    }
  }

  test("SPARK-60721: merge with assignments to metadata columns") {
    withTempView("source") {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      Seq((1, "hr"), (3, "hr")).toDF("pk", "dep").createOrReplaceTempView("source")

      def mergeBuilder: MergeIntoWriter[Row] = spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))

      Seq(
        mergeBuilder.whenMatched().update(Map("index" -> lit(5))) -> "index",
        mergeBuilder.whenNotMatched().insert(Map(
          "pk" -> col("source.pk"),
          "salary" -> lit(0),
          "dep" -> col("source.dep"),
          "_partition" -> lit("x"))) -> "_partition"
      ).foreach { case (writer, metadataCol) =>
        val e = intercept[AnalysisException](writer.merge())
        assert(e.getCondition == "DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS")
        assert(e.getMessage.contains(s"Cannot assign to metadata column '$metadataCol'"))
      }

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 100, "hr"), // unchanged
          Row(2, 200, "software"))) // unchanged
    }
  }

  test("merge refreshed relation cache") {
    withTempView("temp", "source") {
      withCache("temp") {
        createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
          """{ "pk": 1, "salary": 100, "dep": "hr" }
            |{ "pk": 2, "salary": 100, "dep": "software" }
            |{ "pk": 3, "salary": 300, "dep": "hr" }
            |""".stripMargin)

        // define a view on top of the table
        val query = sql(s"SELECT * FROM $tableNameAsString WHERE salary = 100")
        query.createOrReplaceTempView("temp")

        // cache the view
        sql("CACHE TABLE temp")

        // verify the view returns expected results
        checkAnswer(
          sql("SELECT * FROM temp"),
          Row(1, 100, "hr") :: Row(2, 100, "software") :: Nil)

        val sourceRows = Seq(
          ("support", 1, 101),
          ("support", 3, 301))
        sourceRows.toDF("dep", "pk", "salary").createOrReplaceTempView("source")

        // merge changes into the table
        spark.table("source")
          .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
          .whenMatched()
          .updateAll()
          .whenNotMatched()
          .insertAll()
          .merge()

        // verify the merge was successful
        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Seq(
            Row(1, 101, "support"), // update
            Row(2, 100, "software"), // unchanged
            Row(3, 301, "support"))) // insert

        // verify the view reflects the changes in the table
        checkAnswer(sql("SELECT * FROM temp"), Row(2, 100, "software") :: Nil)
      }
    }
  }

  test("merge with updates to nested struct fields in MATCHED clauses") {
    withTempView("source") {
      createAndInitTable(
        s"""pk INT NOT NULL,
           |s STRUCT<c1: INT, c2: STRUCT<a: ARRAY<INT>, m: MAP<STRING, STRING>>>,
           |dep STRING""".stripMargin,
        """{ "pk": 1, "s": { "c1": 2, "c2": { "a": [1,2], "m": { "a": "b" } } }, "dep": "hr" }""")

      Seq(1, 3).toDF("pk").createOrReplaceTempView("source")

      // update primitive, array, map columns inside a struct
      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .update(Map(
          "s.c1" -> lit(-1),
          "s.c2.m" -> map(lit('k'), lit('v')),
          "s.c2.a" -> array(lit(-1))
        ))
        .merge()
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(Row(1, Row(-1, Row(Seq(-1), Map("k" -> "v"))), "hr")))

      // set primitive, array, map columns to NULL (proper casts should be in inserted)
      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .update(Map(
          "s.c1" -> lit(null),
          "s.c2" -> lit(null)
        ))
        .merge()
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, Row(null, null), "hr") :: Nil)

      // assign an entire struct
      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .update(Map(
          "s" -> struct(
            lit(1).as("c1"),
            struct(array(lit(1)).as("a"), lit(null).as("m")).as("c2"))
        ))
        .merge()
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, Row(1, Row(Seq(1), null)), "hr") :: Nil)
    }
  }

  test("merge with updates to nested struct fields in NOT MATCHED BY SOURCE clauses") {
    withTempView("source") {
      createAndInitTable(
        s"""pk INT NOT NULL,
           |s STRUCT<c1: INT, c2: STRUCT<a: ARRAY<INT>, m: MAP<STRING, STRING>>>,
           |dep STRING""".stripMargin,
        """{ "pk": 1, "s": { "c1": 2, "c2": { "a": [1,2], "m": { "a": "b" } } }, "dep": "hr" }""")

      Seq(2, 4).toDF("pk").createOrReplaceTempView("source")

      // update primitive, array, map columns inside a struct
      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenNotMatchedBySource()
        .update(Map(
          "s.c1" -> lit(-1),
          "s.c2.m" -> map(lit('k'), lit('v')),
          "s.c2.a" -> array(lit(-1))
        ))
        .merge()
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(Row(1, Row(-1, Row(Seq(-1), Map("k" -> "v"))), "hr")))

      // set primitive, array, map columns to NULL (proper casts should be in inserted)
      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenNotMatchedBySource()
        .update(Map(
          "s.c1" -> lit(null),
          "s.c2" -> lit(null)
        ))
        .merge()
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, Row(null, null), "hr") :: Nil)

      // assign an entire struct
      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenNotMatchedBySource()
        .update(Map(
          "s" -> struct(
            lit(1).as("c1"),
            struct(array(lit(1)).as("a"), lit(null).as("m")).as("c2"))
        ))
        .merge()
      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Row(1, Row(1, Row(Seq(1), null)), "hr") :: Nil)
    }
  }

  test("merge with char/varchar columns") {
    withTempView("source") {
      createTable("pk INT NOT NULL, s STRUCT<n_c: CHAR(3), n_vc: VARCHAR(5)>, dep STRING")

      append("pk INT NOT NULL, s STRUCT<n_c: STRING, n_vc: STRING>, dep STRING",
        """{ "pk": 1, "s": { "n_c": "aaa", "n_vc": "aaa" }, "dep": "hr" }
          |{ "pk": 2, "s": { "n_c": "bbb", "n_vc": "bbb" }, "dep": "software" }
          |{ "pk": 3, "s": { "n_c": "ccc", "n_vc": "ccc" }, "dep": "hr" }
          |""".stripMargin)

      Seq(1, 2, 4).toDF("pk").createOrReplaceTempView("source")

      spark.table("source")
        .mergeInto(tableNameAsString, $"source.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .update(Map(
          "s.n_c" -> lit("x1"),
          "s.n_vc" -> lit("x2")
        ))
        .whenNotMatchedBySource()
        .update(Map(
          "s.n_c" -> lit("y1"),
          "s.n_vc" -> lit("y2")
        ))
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, Row("x1 ", "x2"), "hr"), // update (matched)
          Row(2, Row("x1 ", "x2"), "software"), // update (matched)
          Row(3, Row("y1 ", "y2"), "hr"))) // update (not matched by source)
    }
  }

  test("withSchemaEvolution carries over existing when clauses") {
    withTempView("source") {
      Seq(1, 2, 4).toDF("pk").createOrReplaceTempView("source")

      // an arbitrary merge
      val writer1 = spark.table("source")
        .mergeInto("dummy", $"colA" === $"colB")
        .whenMatched(col("col") === 1)
        .updateAll()
        .whenMatched()
        .delete()
        .whenNotMatched(col("col") === 1)
        .insertAll()
        .whenNotMatchedBySource(col("col") === 1)
        .delete()
        .asInstanceOf[MergeIntoWriter[Row]]
      val writer2 = writer1.withSchemaEvolution()
        .asInstanceOf[MergeIntoWriter[Row]]

      assert(writer1 eq writer2)
      assert(writer1.matchedActions.length === 2)
      assert(writer1.notMatchedActions.length === 1)
      assert(writer1.notMatchedBySourceActions.length === 1)
      assert(writer1.schemaEvolutionEnabled)
    }
  }

  test("SPARK-54157: version is refreshed when source is V2 table") {
    import org.apache.spark.sql.connector.catalog.Column
    val sourceTable = "cat.ns1.source_table"
    withTable(sourceTable) {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      // create source table
      val sourceIdent = Identifier.of(Array("ns1"), "source_table")
      val columns = Array(
        Column.create("pk", IntegerType, false),
        Column.create("salary", IntegerType),
        Column.create("dep", StringType))
      val tableInfo = new TableInfo.Builder()
        .withColumns(columns)
        .withProperties(extraTableProps)
        .build()
      catalog.createTable(sourceIdent, tableInfo)

      sql(s"INSERT INTO $sourceTable VALUES (1, 101, 'support'), (3, 301, 'support')")

      // create source DataFrame without executing it
      val sourceDF = spark.table(sourceTable)

      // insert more data into source table
      sql(s"INSERT INTO $sourceTable VALUES (4, 401, 'finance')")

      // use source in merge - should refresh and see all data including new insert
      sourceDF
        .mergeInto(tableNameAsString, $"source_table.pk" === col(tableNameAsString + ".pk"))
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .merge()

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 101, "support"), // update
          Row(2, 200, "software"), // unchanged
          Row(3, 301, "support"), // insert
          Row(4, 401, "finance"))) // insert
    }
  }

  test("schema evolution warns once per write only when both capabilities are present") {
    val tableName = "non_txn.ns1.test_table"
    for {
      command <- Seq("INSERT", "MERGE")
      (description, capabilities) <- Seq(
        "neither capability" -> Set.empty[TableCapability],
        "only ACCEPT_ANY_SCHEMA" -> Set(ACCEPT_ANY_SCHEMA),
        "only AUTOMATIC_SCHEMA_EVOLUTION" -> Set(AUTOMATIC_SCHEMA_EVOLUTION),
        "both capabilities" -> Set(AUTOMATIC_SCHEMA_EVOLUTION, ACCEPT_ANY_SCHEMA))
      evolutionEnabled <- Seq(false, true)
    } {
      withClue(s"$command with $description, schema evolution=$evolutionEnabled: ") {
        withTable(tableName) {
          val acceptAnySchema = capabilities.contains(ACCEPT_ANY_SCHEMA)
          val autoSchemaEvolution = capabilities.contains(AUTOMATIC_SCHEMA_EVOLUTION)
          val warnOnEvolution = evolutionEnabled && acceptAnySchema && autoSchemaEvolution
          sql(
            s"""CREATE TABLE $tableName (pk INT) USING foo
               |TBLPROPERTIES (
               |  'accept-any-schema' = '$acceptAnySchema',
               |  'auto-schema-evolution' = '$autoSchemaEvolution')
               |""".stripMargin)
          val initial = spark.createDataFrame(
            Seq(Row(0)).asJava,
            new StructType().add("pk", IntegerType))
          val first = spark.createDataFrame(
            Seq(Row(1, "a", true)).asJava,
            initial.schema.add("data", StringType).add("active", BooleanType))
          val next = spark.createDataFrame(
            Seq(Row(2, "b", false, 2L)).asJava,
            first.schema.add("score", LongType))

          // A write matching the table schema does not warn.
          checkSchemaEvolutionWriteWithWarning(
            tableName, command, initial, evolutionEnabled, capabilities,
            expectWarning = false)

          // Adding multiple columns emits at most one warning for the entire write.
          checkSchemaEvolutionWriteWithWarning(
            tableName, command, first, evolutionEnabled, capabilities,
            expectWarning = warnOnEvolution)

          // A later request adding another column gets its own warning when applicable.
          checkSchemaEvolutionWriteWithWarning(
            tableName, command, next, evolutionEnabled, capabilities,
            expectWarning = warnOnEvolution)

          // Repeating the write does not warn.
          checkSchemaEvolutionWriteWithWarning(
            tableName, command, next, evolutionEnabled, capabilities, expectWarning = false)

          val acceptsWrite = command == "INSERT" && acceptAnySchema
          val evolvesAndWrites = evolutionEnabled && autoSchemaEvolution && !acceptAnySchema
          val expectedRows = if (acceptsWrite || evolvesAndWrites) {
            Seq(
              Row(0, null, null, null),
              Row(1, "a", true, null),
              Row(2, "b", false, 2L),
              Row(2, "b", false, 2L))
          } else if (command == "MERGE" && acceptAnySchema) {
            Nil
          } else {
            Seq(Row(0))
          }
          checkAnswer(spark.table(tableName), expectedRows)
        }
      }
    }
  }

  test("SPARK-54444: any schema changes after analysis are prohibited") {
    import org.apache.spark.sql.connector.catalog.Column
    val sourceTable = "cat.ns1.source_table"
    withTable(sourceTable) {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      // create source table
      val sourceIdent = Identifier.of(Array("ns1"), "source_table")
      val columns = Array(
        Column.create("pk", IntegerType, false),
        Column.create("salary", IntegerType),
        Column.create("dep", StringType))
      val tableInfo = new TableInfo.Builder()
        .withColumns(columns)
        .withProperties(extraTableProps)
        .build()
      catalog.createTable(sourceIdent, tableInfo)

      sql(s"INSERT INTO $sourceTable VALUES (1, 101, 'support'), (3, 301, 'support')")

      // create source DataFrame without executing it
      val sourceDF = spark.table(sourceTable)

      // derive another DataFrame from pre-analyzed source
      val filteredSourceDF = sourceDF.filter("pk < 10")

      // add column
      sql(s"ALTER TABLE $sourceTable ADD COLUMN new_col INT")

      // insert more data into source table
      sql(s"INSERT INTO $sourceTable VALUES (4, 401, 'finance', 4)")

      // merge should fail as commands must operate on current schema
      val e = intercept[AnalysisException] {
        filteredSourceDF
          .mergeInto(tableNameAsString, $"source_table.pk" === col(tableNameAsString + ".pk"))
          .withSchemaEvolution()
          .whenMatched()
          .updateAll()
          .whenNotMatched()
          .insertAll()
          .merge()
      }
      assert(e.message.contains("incompatible changes to table `cat`.`ns1`.`source_table`"))
    }
  }

  // Cache-substitution tests for the txn path: connector approves stale-free cached scans via
  // Transaction.registerScans.
  test("cached merge source is reused when the table is unchanged since caching") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    val tableVersionBeforeCache = table.version()

    val sourceDF = spark.table(tableNameAsString).where("salary < 250").as("source")
    sourceDF.cache()
    sourceDF.count()

    assert(table.version() == tableVersionBeforeCache, "sanity: caching does not bump version")

    val (txn, txnTables) = executeTransaction {
      sourceDF
        .mergeInto(tableNameAsString, $"source.pk" === targetTableCol("pk"))
        .whenMatched()
        .update(Map("salary" -> targetTableCol("salary").plus(1)))
        .merge()
    }

    assert(txn.currentState == Committed)
    assert(txn.isClosed)
    assert(txnTables.size == 1)
    assert(table.version() == "2")
    assert(txn.registeredScans.nonEmpty, "registerScans should have accepted the cached scan")

    val targetTxnTable = txnTables(tableNameAsString)
    assert(targetTxnTable.scanEvents.size == 4)
    val sourceFilterScans = targetTxnTable.scanEvents.flatten.count {
      case sources.LessThan("salary", 250) => true
      case _ => false
    }
    assert(sourceFilterScans == 2,
      s"expected two salary < 250 scan events, got " +
        s"${targetTxnTable.scanEvents.map(_.toSeq).mkString("[", ", ", "]")}")
    val targetScans = targetTxnTable.scanEvents.count(_.isEmpty)
    assert(targetScans == 2,
      s"expected two target-side scans with no pushed filters, got " +
        s"${targetTxnTable.scanEvents.map(_.toSeq).mkString("[", ", ", "]")}")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 101, "hr"),
        Row(2, 201, "software"),
        Row(3, 300, "hr")))
  }

  test("cached merge source is dropped when the table version moves on between caching and MERGE") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    val sourceDF = spark.table(tableNameAsString).where("salary < 250").as("source")
    sourceDF.cache()
    sourceDF.count()
    val versionAtCache = table.version()

    // Bump the version directly to simulate an out-of-band committer. A Spark-side write would
    // also bump the version but would trigger CacheManager.refreshCache and defeat the test.
    table.increaseVersion()
    assert(table.version() != versionAtCache, "sanity: bump should change the version")

    val (txn, txnTables) = executeTransaction {
      sourceDF
        .mergeInto(tableNameAsString, $"source.pk" === targetTableCol("pk"))
        .whenMatched()
        .update(Map("salary" -> targetTableCol("salary").plus(1)))
        .merge()
    }

    assert(txn.currentState == Committed)
    assert(txn.isClosed)
    assert(txnTables.size == 1)
    assert(table.version() == "3")
    assert(txn.registeredScans.isEmpty, "registerScans should refuse the stale cached scan")

    val targetTxnTable = txnTables(tableNameAsString)
    assert(targetTxnTable.scanEvents.size == 4)
    val sourceFilterScans = targetTxnTable.scanEvents.flatten.count {
      case sources.LessThan("salary", 250) => true
      case _ => false
    }
    assert(sourceFilterScans == 2,
      s"expected two salary<250 scan events (fresh, since cache was bypassed), got " +
        s"${targetTxnTable.scanEvents.map(_.toSeq).mkString("[", ", ", "]")}")
    val targetScans = targetTxnTable.scanEvents.count(_.isEmpty)
    assert(targetScans == 2,
      s"expected two target-side scans with no pushed filters, got " +
        s"${targetTxnTable.scanEvents.map(_.toSeq).mkString("[", ", ", "]")}")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 101, "hr"),
        Row(2, 201, "software"),
        Row(3, 300, "hr")))
  }

  test("cached source from outside the txn catalog is reused without consulting registerScans") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |""".stripMargin)

    // Source has no DataSourceV2Relation, so validateCachedEntryForTransaction's txnTables set
    // is empty and the cache is accepted without consulting registerScans.
    val sourceDF = spark.range(2)
      .select(
        (col("id") + 1).cast(IntegerType).as("pk"),
        lit(999).cast(IntegerType).as("salary"),
        lit("hr").cast(StringType).as("dep"))
      .as("source")
    sourceDF.cache()
    sourceDF.count()

    val (txn, txnTables) = executeTransaction {
      sourceDF
        .mergeInto(tableNameAsString, $"source.pk" === targetTableCol("pk"))
        .whenMatched()
        .update(Map("salary" -> $"source.salary"))
        .merge()
    }

    assert(txn.currentState == Committed)
    assert(txn.isClosed)
    assert(txnTables.size == 1)
    assert(table.version() == "2")
    assert(txn.registeredScans.isEmpty,
      "registerScans should not be consulted when the cached subtree has no txn-catalog reads")

    val targetTxnTable = txnTables(tableNameAsString)
    val targetScans = targetTxnTable.scanEvents.count(_.isEmpty)
    assert(targetScans == 2,
      s"expected two target-side scans, got " +
        s"${targetTxnTable.scanEvents.map(_.toSeq).mkString("[", ", ", "]")}")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 999, "hr"),
        Row(2, 999, "software")))
  }

  test("cached relation inside an IN-subquery is substituted via useCachedData recursion") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    // The cached entry sits inside an IN-subquery, so substitution requires useCachedData's
    // recursion into SubqueryExpression - transformDown alone wouldn't reach it.
    val lookupName = "cat.ns1.cache_lookup"
    withTable(lookupName) {
      sql(s"CREATE TABLE $lookupName (pk INT) USING foo")
      sql(s"INSERT INTO $lookupName VALUES (1), (2)")

      val lookupDF = spark.table(lookupName)
      lookupDF.cache()
      lookupDF.count()
      lookupDF.createOrReplaceTempView("cache_lookup_view")

      val sourceDF = spark.table(tableNameAsString)
        .where("pk IN (SELECT pk FROM cache_lookup_view)")
        .as("source")

      val (txn, txnTables) = executeTransaction {
        sourceDF
          .mergeInto(tableNameAsString, $"source.pk" === targetTableCol("pk"))
          .whenMatched()
          .update(Map("salary" -> targetTableCol("salary").plus(1)))
          .merge()
      }

      assert(txn.currentState == Committed)
      assert(txn.isClosed)
      // The helper `txnTables` is built from physical BatchScanExec nodes in the executed plan;
      // since cache_lookup is cache-served, it has no BatchScanExec and doesn't appear here.
      assert(txnTables.size == 1)
      // Both the target (test_table) and the IN-subquery's lookup (cache_lookup) must be
      // tracked through the txn catalog via TxnTableCatalog.loadTable. This is the diagnostic
      // that surfaces UnresolveRelationsInTransaction subquery-walking gaps.
      assert(txn.catalog.txnTables.size == 2)
      assert(table.version() == "2")
      // Every registered scan must point at the lookup (the only cached subtree in this plan).
      val lookupIdent = Identifier.of(Array("ns1"), "cache_lookup")
      val lookupTable = catalog.loadTable(lookupIdent)
      assert(txn.registeredScans.flatten.collect {
        case s: InMemoryBaseTable#InMemoryBatchScan => s.table
      }.distinct == Seq(lookupTable))
      val lookupTxnTable = txn.catalog.txnTables(lookupIdent)
      assert(lookupTxnTable.scanEvents.nonEmpty,
        "lookup scan events should be recorded via registerScans")

      checkAnswer(
        sql(s"SELECT * FROM $tableNameAsString"),
        Seq(
          Row(1, 101, "hr"),
          Row(2, 201, "software"),
          Row(3, 300, "hr")))
    }
  }

  test("connector rejecting registerScans causes cache bypass") {
    createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
      """{ "pk": 1, "salary": 100, "dep": "hr" }
        |{ "pk": 2, "salary": 200, "dep": "software" }
        |{ "pk": 3, "salary": 300, "dep": "hr" }
        |""".stripMargin)

    val sourceDF = spark.table(tableNameAsString).where("salary < 250").as("source")
    sourceDF.cache()
    sourceDF.count()

    // Force the connector to reject `registerScans` (return false) so Spark must bypass
    // the cache.
    catalog.nextTxnRejectRegisteredScansAttempt = true

    val (txn, txnTables) = executeTransaction {
      sourceDF
        .mergeInto(tableNameAsString, $"source.pk" === targetTableCol("pk"))
        .whenMatched()
        .update(Map("salary" -> targetTableCol("salary").plus(1)))
        .merge()
    }

    assert(txn.currentState == Committed)
    assert(txn.isClosed)
    assert(txnTables.size == 1)
    assert(table.version() == "2")
    assert(txn.registeredScans.isEmpty, "rejected registerScans attempt")

    val targetTxnTable = txnTables(tableNameAsString)
    assert(targetTxnTable.scanEvents.size == 4)
    val sourceFilterScans = targetTxnTable.scanEvents.flatten.count {
      case sources.LessThan("salary", 250) => true
      case _ => false
    }
    assert(sourceFilterScans == 2,
      s"expected two salary < 250 scan events (fresh, since cache was bypassed), got " +
        s"${targetTxnTable.scanEvents.map(_.toSeq).mkString("[", ", ", "]")}")
    val targetScans = targetTxnTable.scanEvents.count(_.isEmpty)
    assert(targetScans == 2,
      s"expected two target-side scans, got " +
        s"${targetTxnTable.scanEvents.map(_.toSeq).mkString("[", ", ", "]")}")

    checkAnswer(
      sql(s"SELECT * FROM $tableNameAsString"),
      Seq(
        Row(1, 101, "hr"),
        Row(2, 201, "software"),
        Row(3, 300, "hr")))
  }

  for {
    adaptiveEnabled <- Seq(false, true)
    cachedLogicalPlan <- Seq(false, true)
  } {
    test(s"nested cached scans are registered once: adaptive=$adaptiveEnabled, " +
        s"cachedLogicalPlan=$cachedLogicalPlan") {
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptiveEnabled.toString) {
        createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
          """{ "pk": 1, "salary": 100, "dep": "hr" }
            |{ "pk": 2, "salary": 200, "dep": "software" }
            |""".stripMargin)

        val cacheManager = spark.sharedState.cacheManager
        val base = spark.table(tableNameAsString).where("salary < 250").cache()
        try {
          base.count()
          val baseEntry = cacheManager.lookupCachedData(base).get
          val expectedScans = collectWithSubqueries(baseEntry.cachedRepresentation.cachedPlan) {
            case scan: BatchScanExec => scan.scan
          }
          assert(expectedScans.size == 1)

          val middle = cacheMiddlePlan(base, cachedLogicalPlan, adaptiveEnabled)
          val source = middle.where("pk = 1").union(middle.where("pk = 2")).cache()
          source.count()
          val sourceEntry = cacheManager.lookupCachedData(source).get
          val sourceRelation = sourceEntry.cachedRepresentation
          assert(sourceRelation.cacheBuilder.logicalPlan.exists {
            case _: InMemoryRelation => true
            case _ => false
          } == cachedLogicalPlan)
          val nestedScans = collectWithSubqueries(sourceRelation.cachedPlan) {
            case scan: InMemoryTableScanExec => scan
          }
          assert(nestedScans.size == 2)
          assert(nestedScans.head.relation.cachedPlan eq nestedScans.last.relation.cachedPlan)

          assertCachedScansRegistered(source, expectedScans,
            s"nested-cache-$adaptiveEnabled-$cachedLogicalPlan", ident)
        } finally {
          spark.catalog.clearCache()
        }
      }
    }
  }

  for {
    adaptiveEnabled <- Seq(false, true)
    cachedLogicalPlan <- Seq(false, true)
    useSubquery <- Seq(false, true)
  } {
    val sourceShape = if (useSubquery) "subquery" else "union"
    test(s"all nested cache branches register scans: source=$sourceShape, " +
        s"adaptive=$adaptiveEnabled, " +
        s"cachedLogicalPlan=$cachedLogicalPlan") {
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptiveEnabled.toString) {
        val otherTable = "cat.ns.other"
        withTable(otherTable) {
          createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
            """{ "pk": 1, "salary": 100, "dep": "hr" }
              |{ "pk": 2, "salary": 200, "dep": "software" }
              |""".stripMargin)
          sql(s"CREATE TABLE $otherTable (pk INT, salary INT, dep STRING) USING foo")
          sql(s"INSERT INTO $otherTable VALUES (3, 300, 'hr'), (4, 400, 'software')")

          val cacheManager = spark.sharedState.cacheManager
          val bases = Seq(
            spark.table(tableNameAsString).where("salary < 250").cache(),
            spark.table(otherTable).where("salary < 450").cache())
          try {
            bases.foreach(_.count())
            val expectedScans = bases.flatMap { base =>
              val entry = cacheManager.lookupCachedData(base).get
              collectWithSubqueries(entry.cachedRepresentation.cachedPlan) {
                case scan: BatchScanExec => scan.scan
              }
            }
            assert(expectedScans.size == 2)
            assert(!(expectedScans.head eq expectedScans.last))

            val source = if (useSubquery) {
              val input = bases.head.where($"salary" < bases.last.select(max($"salary")).scalar())
              cacheMiddlePlan(input, cachedLogicalPlan, adaptiveEnabled).where("pk = 1").cache()
            } else {
              val branches = bases.map(cacheMiddlePlan(_, cachedLogicalPlan, adaptiveEnabled))
              branches.head.where("pk = 1").union(branches.last.where("pk = 3")).cache()
            }
            val expectedRows = if (useSubquery) {
              Seq(Row(1, 110, "hr"))
            } else {
              Seq(Row(1, 110, "hr"), Row(3, 310, "hr"))
            }
            checkAnswer(source, expectedRows)
            val sourceEntry = cacheManager.lookupCachedData(source).get
            val nestedScans = collectWithSubqueries(sourceEntry.cachedRepresentation.cachedPlan) {
              case scan: InMemoryTableScanExec => scan
            }
            if (useSubquery) {
              assert(nestedScans.size == 1)
              val middlePlan = nestedScans.head.relation.cachedPlan
              assert(collect(middlePlan) { case scan: InMemoryTableScanExec => scan }.size == 1)
              assert(collectWithSubqueries(middlePlan) {
                case scan: InMemoryTableScanExec => scan
              }.size == 2)
            } else {
              assert(nestedScans.size == 2)
              assert(!(nestedScans.head.relation.cachedPlan eq
                nestedScans.last.relation.cachedPlan))
            }

            assertCachedScansRegistered(source, expectedScans,
              s"cache-branches-$sourceShape-$adaptiveEnabled-$cachedLogicalPlan",
              ident, Identifier.of(Array("ns"), "other"))
          } finally {
            spark.catalog.clearCache()
          }
        }
      }
    }
  }

  test("registerScans receives only scans for the transaction's catalog") {
    withSQLConf("spark.sql.catalog.cat2" ->
        classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      createAndInitTable("pk INT NOT NULL, salary INT, dep STRING",
        """{ "pk": 1, "salary": 100, "dep": "hr" }
          |{ "pk": 2, "salary": 200, "dep": "software" }
          |""".stripMargin)

      withTable("cat2.ns.lookup") {
        sql("CREATE TABLE cat2.ns.lookup (pk INT) USING foo")
        sql("INSERT INTO cat2.ns.lookup VALUES (1), (2)")

        // Cache a subtree that joins a `cat` table (the txn catalog) with a `cat2` table.
        val sourceDF = spark.table(tableNameAsString)
          .join(spark.table("cat2.ns.lookup"), "pk")
          .as("source")
        sourceDF.cache()
        sourceDF.count()

        val (txn, txnTables) = executeTransaction {
          sourceDF
            .mergeInto(tableNameAsString, $"source.pk" === targetTableCol("pk"))
            .whenMatched()
            .update(Map("salary" -> targetTableCol("salary").plus(1)))
            .merge()
        }

        assert(txn.currentState == Committed)
        assert(txn.isClosed)
        // Only the cat-side target is tracked in the txn's catalog; cat2.lookup goes through
        // a different (non-transactional) catalog and must not appear here.
        assert(txnTables.size == 1)
        assert(txn.catalog.txnTables.size == 1)
        assert(table.version() == "2")
        val passed = txn.registeredScans.flatten.collect {
          case s: InMemoryBaseTable#InMemoryBatchScan => s
        }
        assert(passed.nonEmpty, "registerScans should have been consulted")
        // The filter should pass only the cat-side scan; the cat2 scan must be filtered out.
        val catTable = catalog.loadTable(ident)
        assert(passed.forall(_.table.id() == catTable.id()),
          "only the txn-catalog's scan should reach registerScans")

        checkAnswer(
          sql(s"SELECT * FROM $tableNameAsString"),
          Seq(
            Row(1, 101, "hr"),
            Row(2, 201, "software")))
      }
    }
  }

  // Test helpers.

  private def cacheMiddlePlan(
      base: DataFrame,
      cachedLogicalPlan: Boolean,
      adaptiveEnabled: Boolean): DataFrame = {
    val input = if (cachedLogicalPlan) {
      Dataset.ofRows(spark, base.queryExecution.withCachedData)
    } else {
      base
    }
    val middle = input.selectExpr("pk", "salary + 10 AS salary", "dep")
      .repartition(2).cache()
    middle.count()
    val middlePlan = spark.sharedState.cacheManager.lookupCachedData(middle).get
      .cachedRepresentation.cachedPlan
    assert(middlePlan.isInstanceOf[AdaptiveSparkPlanExec] == adaptiveEnabled)
    middle
  }

  private def assertCachedScansRegistered(
      source: DataFrame,
      expectedScans: Seq[Scan],
      transactionName: String,
      tableIdentifiers: Identifier*): Unit = {
    val cacheManager = spark.sharedState.cacheManager
    val sourceEntry = cacheManager.lookupCachedData(source).get
    val txn = catalog.beginTransaction(TransactionInfoImpl(transactionName)).asInstanceOf[Txn]
    try {
      tableIdentifiers.foreach(txn.catalog.loadTable)
      val substituted = cacheManager.useCachedData(sourceEntry.plan, txn)
      val cached = substituted.collectFirst { case relation: InMemoryRelation => relation }
      assert(cached.exists(_.cacheBuilder eq sourceEntry.cachedRepresentation.cacheBuilder))
      assert(txn.registeredScans.toSeq == Seq(expectedScans))
    } finally {
      txn.abort()
      txn.close()
    }
  }

  private def checkSchemaEvolutionWriteWithWarning(
      tableName: String,
      command: String,
      source: DataFrame,
      evolutionEnabled: Boolean,
      capabilities: Set[TableCapability],
      expectWarning: Boolean): Unit = {
    val originalSchema = spark.table(tableName).schema
    val sourceSchema = source.schema.asNullable.toDDL
    val schemaMatches = originalSchema.asNullable.toDDL == sourceSchema
    val acceptAnySchema = capabilities.contains(ACCEPT_ANY_SCHEMA)
    val evolvesSchema = evolutionEnabled &&
      capabilities.contains(AUTOMATIC_SCHEMA_EVOLUTION) && !schemaMatches
    val writeSucceeds = if (command == "MERGE" && acceptAnySchema) {
      false
    } else {
      schemaMatches || evolvesSchema || acceptAnySchema
    }
    val expectedWarnings = if (expectWarning) {
      Seq(schemaEvolutionWarning(tableName))
    } else {
      Nil
    }
    val appender = new LogAppender("schema evolution warning")
    withLogAppender(
        appender,
        loggerNames = Seq(ResolveSchemaEvolution.getClass.getName.stripSuffix("$")),
        level = Some(Level.WARN)) {
      if (writeSucceeds) {
        writeWithSchemaEvolution(tableName, command, source, evolutionEnabled)
        assert(spark.table(tableName).schema.asNullable.toDDL == sourceSchema)
      } else {
        val error = intercept[AnalysisException] {
          writeWithSchemaEvolution(tableName, command, source, evolutionEnabled)
        }
        val expectedError = if (command == "INSERT") {
          "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS"
        } else {
          "UNRESOLVED_COLUMN.WITH_SUGGESTION"
        }
        assert(error.getCondition == expectedError)
        val expectedSchema = if (evolvesSchema) sourceSchema else originalSchema.toDDL
        assert(spark.table(tableName).schema.toDDL == expectedSchema)
      }
    }
    val warnings = appender.loggingEvents.filter(_.getLevel == Level.WARN)
      .map(_.getMessage.getFormattedMessage).toSeq
    assert(warnings == expectedWarnings)
  }

  private def writeWithSchemaEvolution(
      tableName: String,
      command: String,
      source: DataFrame,
      evolutionEnabled: Boolean): Unit = {
    if (command == "INSERT") {
      val writer = source.write.mode("append")
      if (evolutionEnabled) {
        writer.withSchemaEvolution()
      }
      writer.insertInto(tableName)
    } else {
      // DataFrame columns supply resolved source values; Spark must still resolve target keys.
      val assignments = source.columns.map(name => name -> source(name)).toMap
      val writer = source.mergeInto(tableName, lit(false))
        .whenNotMatched().insert(assignments)
      if (evolutionEnabled) {
        writer.withSchemaEvolution()
      }
      writer.merge()
    }
  }

  private def schemaEvolutionWarning(tableName: String): String = {
    s"Applying schema evolution to foo table $tableName, which reports both " +
      "AUTOMATIC_SCHEMA_EVOLUTION and ACCEPT_ANY_SCHEMA capabilities. While " +
      "AUTOMATIC_SCHEMA_EVOLUTION natively resolves and evolves the schema on a write " +
      "schema evolution request, ACCEPT_ANY_SCHEMA skips native write schema " +
      "resolution and alignment. This may cause the write to fail after the table " +
      "schema has been updated. Consider disabling ACCEPT_ANY_SCHEMA."
  }
}

class NonTransactionalRowLevelOperationCatalog extends InMemoryTableCatalog {

  // scalastyle:off argcount
  override protected def newInMemoryTable(
      name: String,
      columns: Array[V2Column],
      partitioning: Array[Transform],
      properties: util.Map[String, String],
      constraints: Array[Constraint],
      distribution: Distribution,
      ordering: Array[SortOrder],
      requiredNumPartitions: Option[Int],
      advisoryPartitionSize: Option[Long],
      distributionStrictlyRequired: Boolean,
      numRowsPerSplit: Int,
      id: String,
      schemaAlignmentConfig: SchemaAlignmentConfig): InMemoryBaseTable = {
    // scalastyle:on argcount
    InMemoryRowLevelOperationTable.withColumns(
      name, columns, partitioning, properties, constraints, id, schemaAlignmentConfig)
  }
}
