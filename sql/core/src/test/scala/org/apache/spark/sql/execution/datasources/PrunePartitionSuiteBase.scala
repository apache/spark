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

package org.apache.spark.sql.execution.datasources

import org.apache.spark.SparkUnsupportedOperationException
import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.{Row, StatisticsCollectionTestBase}
import org.apache.spark.sql.IntegratedUDFTestUtils.{registerTestUDF, shouldTestPythonUDFs, TestPythonUDF}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, BinaryOperator, Expression, IsNotNull, Literal, PythonUDF}
import org.apache.spark.sql.catalyst.plans.logical.{BatchEvalPython, Filter, LocalRelation}
import org.apache.spark.sql.classic.ClassicConversions.castToImpl
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, FileScan}
import org.apache.spark.sql.execution.externalUDF.ExternalUDFTestUtils
import org.apache.spark.sql.execution.python.DummyUDF
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.internal.SQLConf.ADAPTIVE_EXECUTION_ENABLED
import org.apache.spark.sql.types.StringType

abstract class PrunePartitionSuiteBase extends StatisticsCollectionTestBase
  with ExternalUDFTestUtils {

  protected def format: String

  test("SPARK-28169: Convert scan predicate condition to CNF") {
    withSQLConf(ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      withTempView("temp") {
        withTable("t") {
          sql(
            s"""
               |CREATE TABLE t(i INT, p STRING)
               |USING $format
               |PARTITIONED BY (p)""".stripMargin)

          spark.range(0, 1000, 1).selectExpr("id as col")
            .createOrReplaceTempView("temp")

          for (part <- Seq(1, 2, 3, 4)) {
            sql(
              s"""
                 |INSERT OVERWRITE TABLE t PARTITION (p='$part')
                 |SELECT col FROM temp""".stripMargin)
          }

          assertPrunedPartitions(
            "SELECT * FROM t WHERE p = '1' OR (p = '2' AND i = 1)", 2,
            "((p = '1') || (p = '2'))")
          assertPrunedPartitions(
            "SELECT * FROM t WHERE (p = '1' AND i = 2) OR (i = 1 OR p = '2')", 4,
            "")
          assertPrunedPartitions(
            "SELECT * FROM t WHERE (p = '1' AND i = 2) OR (p = '3' AND i = 3 )", 2,
            "((p = '1') || (p = '3'))")
          assertPrunedPartitions(
            "SELECT * FROM t WHERE (p = '1' AND i = 2) OR (p = '2' OR p = '3')", 3,
            "((p = '1') || ((p = '2') || (p = '3')))")
          assertPrunedPartitions(
            "SELECT * FROM t", 4,
            "")
          assertPrunedPartitions(
            "SELECT * FROM t WHERE p = '1' AND i = 2", 1,
            "(p = '1')")
          assertPrunedPartitions(
            """
              |SELECT i, COUNT(1) FROM (
              |SELECT * FROM t WHERE  p = '1' OR (p = '2' AND i = 1)
              |) tmp GROUP BY i
            """.stripMargin, 2, "((p = '1') || (p = '2'))")
        }
      }
    }
  }

  test("SPARK-63104: extracted partition filters with an external UDF do not prune partitions") {
    withExternalUDF("ext") {
      withTable("t") {
        createPartitionedTable(3)

        val udfOnPartition = "SELECT * FROM t WHERE ext(p) = 1"
        val udfAndPartition = "SELECT * FROM t WHERE p = '1' AND ext(p) = 1"
        // Only the part of the filter without the UDF prunes partitions: p = '1' OR p = '2'.
        val udfOnDataInOr = "SELECT * FROM t WHERE (p = '1' AND ext(i) = 1) OR p = '2'"
        // The UDF is over partition columns only, so nothing prunes partitions.
        val udfOnPartitionInOr = "SELECT * FROM t WHERE (p = '1' AND ext(p) = 1) OR p = '2'"
        Seq(udfOnPartition, udfAndPartition, udfOnDataInOr, udfOnPartitionInOr).foreach { query =>
          assertFiltersByExternalUDF(sql(query).queryExecution.optimizedPlan)
        }
        // The conf has no effect with the in-memory catalog of PruneFileSourcePartitionsSuite.
        Seq(true, false).foreach { metastorePruning =>
          withSQLConf(SQLConf.HIVE_METASTORE_PARTITION_PRUNING.key -> metastorePruning.toString) {
            assertPrunedPartitions(udfOnPartition, 3, "")
            assertPrunedPartitions(udfAndPartition, 1, "(p = '1')")
            // The scan shows no partition filter for the OR filters: they read the result of the
            // UDF, so they stay above the operator that evaluates it.
            assertPrunedPartitions(udfOnDataInOr, 2, "")
            assertPrunedPartitions(udfOnPartitionInOr, 3, "")
          }
        }

        // A metadata-only query lists the partitions on the driver too.
        withSQLConf(SQLConf.OPTIMIZER_METADATA_ONLY.key -> "true") {
          val plan = sql("SELECT max(p) FROM t WHERE ext(p) = 1").queryExecution.optimizedPlan
          assert(plan.exists(_.isInstanceOf[LocalRelation]), plan)
          assertFiltersByExternalUDF(plan)
        }
      }
    }
  }

  test("SPARK-63104: a filter with an external UDF needs the external UDF conf") {
    withExternalUDF("ext", enabled = false) {
      withTable("t") {
        createPartitionedTable(2)
        Seq(false, true).foreach { metadataOnly =>
          withSQLConf(SQLConf.OPTIMIZER_METADATA_ONLY.key -> metadataOnly.toString) {
            checkError(
              exception = intercept[SparkUnsupportedOperationException] {
                sql("SELECT max(p) FROM t WHERE ext(p) = 1").queryExecution.optimizedPlan
              },
              condition = "UNSUPPORTED_FEATURE.EXTERNAL_UDF",
              parameters = Map(
                "config" -> s"\"${StaticSQLConf.UNIFIED_UDF_EXECUTION_ENABLED.key}\""))
          }
        }
      }
    }
  }

  test("SPARK-63104: a filter with a Python UDF is not used to prune or list partitions") {
    // Only planned, so a Python UDF that cannot run is enough.
    spark.sessionState.functionRegistry.createOrReplaceTempFunction("pyudf",
      children => PythonUDF("pyudf", new DummyUDF, StringType, children,
        PythonEvalType.SQL_BATCHED_UDF, udfDeterministic = true),
      "python_udf")
    withUserDefinedFunction("pyudf" -> true) {
      withTable("t") {
        createPartitionedTable(3)
        sql("ALTER TABLE t ADD PARTITION (p = 'b')")

        Seq(true, false).foreach { metastorePruning =>
          withSQLConf(SQLConf.HIVE_METASTORE_PARTITION_PRUNING.key -> metastorePruning.toString) {
            assertPrunedPartitions(
              "SELECT * FROM t WHERE (p = '1' AND pyudf(i) = '1') OR p = '2'", 4, "")
            // Using `p = '1' OR CAST(p AS INT) = 2` would cast 'b' on the driver and fail, though
            // no row reaches the cast.
            withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
              assertPrunedPartitions(
                "SELECT * FROM t WHERE (p = '1' AND pyudf(i) = '1') OR CAST(p AS INT) = 2", 4, "")
            }
          }
        }

        // A metadata-only query lists the partitions on the driver.
        withSQLConf(SQLConf.OPTIMIZER_METADATA_ONLY.key -> "true") {
          val plan = sql("SELECT max(p) FROM t WHERE pyudf(p) = '1'").queryExecution.optimizedPlan
          assert(plan.exists(_.isInstanceOf[LocalRelation]), plan)
          // The filter stays, over the result of the Python UDF.
          val results = plan.collect { case e: BatchEvalPython => e.resultAttrs }.flatten
          assert(results.nonEmpty && plan.exists {
            case Filter(condition, _) => condition.references.exists(results.contains)
            case _ => false
          }, plan)
        }
      }
    }
  }

  test("SPARK-63104: a metadata-only query with a Python UDF filter") {
    assume(shouldTestPythonUDFs)
    registerTestUDF(TestPythonUDF(name = "pyudf"), spark)
    withUserDefinedFunction("pyudf" -> true) {
      withTable("t") {
        createPartitionedTable(2)
        withSQLConf(SQLConf.OPTIMIZER_METADATA_ONLY.key -> "true") {
          checkAnswer(sql("SELECT max(p) FROM t WHERE pyudf(p) = '1'"), Row("1"))
        }
      }
    }
  }

  /** Creates table `t` with partitions p = '1' to p = 'n'; partition p = 'k' holds row i = k. */
  private def createPartitionedTable(n: Int): Unit = {
    sql(
      s"""
         |CREATE TABLE t(i INT, p STRING)
         |USING $format
         |PARTITIONED BY (p)""".stripMargin)
    for (part <- 1 to n) {
      sql(s"INSERT OVERWRITE TABLE t PARTITION (p='$part') SELECT $part")
    }
  }

  private def getCleanStringRepresentation(exp: Expression): String = exp match {
    case attr: AttributeReference =>
      attr.sql.replaceAll("spark_catalog.default.t.", "")
    case l: Literal =>
      l.sql
    case e: BinaryOperator =>
      s"(${getCleanStringRepresentation(e.left)} ${e.symbol} " +
        s"${getCleanStringRepresentation(e.right)})"
  }

  protected def assertPrunedPartitions(
      query: String,
      expectedPartitionCount: Long,
      expectedPushedDownFilters: String): Unit = {
    val qe = sql(query).queryExecution
    val plan = qe.sparkPlan
    assert(getScanExecPartitionSize(plan) == expectedPartitionCount)

    val collectFn: PartialFunction[SparkPlan, Seq[Expression]] =
      collectPartitionFiltersFn() orElse {
        case BatchScanExec(_, scan: FileScan, _, _, _, _, _, _, _, _, _) => scan.partitionFilters
      }
    val pushedDownPartitionFilters = plan.collectFirst(collectFn)
      .map(exps => exps.filterNot(e => e.isInstanceOf[IsNotNull]))
    val pushedFilters = pushedDownPartitionFilters.map(filters => {
      filters.foldLeft("")((currentStr, exp) => {
        if (currentStr == "") {
          s"${getCleanStringRepresentation(exp)}"
        } else {
          s"$currentStr AND ${getCleanStringRepresentation(exp)}"
        }
      })
    })

    assert(pushedFilters == Some(expectedPushedDownFilters))
  }

  protected def collectPartitionFiltersFn(): PartialFunction[SparkPlan, Seq[Expression]]

  protected def getScanExecPartitionSize(plan: SparkPlan): Long
}
