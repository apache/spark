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

package org.apache.spark.sql.execution.command.v2

import java.util.Collections

import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.connector.catalog.{Column, Identifier, InMemoryTableCatalog}
import org.apache.spark.sql.connector.catalog.constraints.Constraint
import org.apache.spark.sql.connector.catalog.constraints.Constraint.ValidationStatus
import org.apache.spark.sql.connector.distributions.Distributions
import org.apache.spark.sql.connector.expressions.{FieldReference, SortDirection}
import org.apache.spark.sql.execution.{SortExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.{ShuffleExchangeLike, ValidateRequirements}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class FunctionalDependencyConstraintSuite
    extends QueryTest with CommandSuiteBase with AdaptiveSparkPlanHelper {

  import testImplicits._

  private def withFdTable(
      tableName: String,
      columns: Array[Column],
      constraints: Array[Constraint])(f: String => Unit): Unit = {
    val cat = spark.sessionState.catalogManager
      .catalog(nonPartitionCatalog)
      .asInstanceOf[InMemoryTableCatalog]
    val ident = Identifier.of(Array("ns"), tableName)
    cat.createTable(
      ident,
      columns,
      Array.empty,
      Collections.emptyMap(),
      Distributions.unspecified(),
      Array.empty,
      None,
      None,
      constraints = constraints)
    val fullName = s"$nonPartitionCatalog.ns.$tableName"
    try {
      f(fullName)
    } finally {
      cat.dropTable(ident)
    }
  }

  private def collectShuffles(plan: SparkPlan): Seq[ShuffleExchangeLike] = {
    collect(plan) { case s: ShuffleExchangeLike => s }
  }

  private def collectSorts(plan: SparkPlan): Seq[SortExec] = {
    collect(plan) { case s: SortExec => s }
  }

  private def assertValidPlan(df: DataFrame): SparkPlan = {
    val plan = df.queryExecution.executedPlan
    assert(ValidateRequirements.validate(stripAQEPlan(plan)), s"Plan failed validation:\n$plan")
    plan
  }

  test("unvalidated RELY FD removes extra shuffle for groupBy and repartition") {
    val fdPostUser = Constraint.functionalDependency(
        "fd_post_user",
        FieldReference(Seq("post_id")),
        FieldReference(Seq("user_id")))
      .validationStatus(ValidationStatus.UNVALIDATED)
      .rely(true)
      .build()

    val cols = Array(
      Column.create("post_id", IntegerType),
      Column.create("user_id", IntegerType),
      Column.create("likes", IntegerType))

    withFdTable("posts", cols, Array(fdPostUser)) { t =>
      sql(s"INSERT INTO $t VALUES (1, 10, 5), (1, 10, 7), (2, 10, 3), (3, 20, 9), (4, 20, 1)")

      // Pin AQE off so executedPlan directly reflects EnsureRequirements' static plan.
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "4") {

        // 1. repartition(user_id) -> groupBy(post_id):
        //    post_id -> user_id implies HashPartitioning(user_id) satisfies Clustered(post_id).
        val expectedAgg = Seq(Row(1, 12L), Row(2, 3L), Row(3, 9L), Row(4, 1L))

        withSQLConf(SQLConf.FUNCTIONAL_DEPENDENCY_OPTIMIZATION_ENABLED.key -> "false") {
          val df = spark.table(t).repartition($"user_id").groupBy($"post_id").agg(sum($"likes"))
          val plan = assertValidPlan(df)
          assert(collectShuffles(plan).size == 2)
          checkAnswer(df, expectedAgg)
        }

        withSQLConf(SQLConf.FUNCTIONAL_DEPENDENCY_OPTIMIZATION_ENABLED.key -> "true") {
          val df = spark.table(t).repartition($"user_id").groupBy($"post_id").agg(sum($"likes"))
          val plan = assertValidPlan(df)
          assert(collectShuffles(plan).size == 1,
            s"Expected extra shuffle to be eliminated:\n$plan")
          checkAnswer(df, expectedAgg)
        }

        // 2. repartition(user_id) -> repartition(post_id):
        //    redundant repartition shuffle is removed before distribution/ordering rules.
        withSQLConf(SQLConf.FUNCTIONAL_DEPENDENCY_OPTIMIZATION_ENABLED.key -> "true") {
          val df = spark.table(t).repartition(4, $"user_id").repartition(4, $"post_id")
          val plan = assertValidPlan(df)
          assert(collectShuffles(plan).size == 1,
            s"Expected redundant repartition shuffle to be eliminated:\n$plan")
          assert(df.count() == 5)
        }

        // 3. repartition(user_id) -> Window.partitionBy(post_id):
        withSQLConf(SQLConf.FUNCTIONAL_DEPENDENCY_OPTIMIZATION_ENABLED.key -> "true") {
          val w = Window.partitionBy($"post_id")
          val df = spark.table(t).repartition($"user_id").withColumn("total", sum($"likes").over(w))
          val plan = assertValidPlan(df)
          assert(collectShuffles(plan).size == 1,
            s"Expected window shuffle to be eliminated:\n$plan")
          checkAnswer(
            df.select($"post_id", $"total").distinct(),
            expectedAgg)
        }

        // 4. Reverse direction: repartition(post_id) -> groupBy(user_id) must NOT remove shuffle
        //    because post_id -> user_id does NOT imply user_id -> post_id.
        withSQLConf(SQLConf.FUNCTIONAL_DEPENDENCY_OPTIMIZATION_ENABLED.key -> "true") {
          val df = spark.table(t).repartition($"post_id").groupBy($"user_id").agg(sum($"likes"))
          val plan = assertValidPlan(df)
          assert(collectShuffles(plan).size == 2)
          checkAnswer(df, Seq(Row(10, 15L), Row(20, 10L)))
        }
      }
    }
  }

  test("bidirectional FD (injective) removes extra shuffle in both directions") {
    val fdAB = Constraint.functionalDependency(
        "fd_a_b", FieldReference(Seq("a")), FieldReference(Seq("b")))
      .validationStatus(ValidationStatus.UNVALIDATED)
      .rely(true)
      .build()
    val fdBA = Constraint.functionalDependency(
        "fd_b_a", FieldReference(Seq("b")), FieldReference(Seq("a")))
      .validationStatus(ValidationStatus.UNVALIDATED)
      .rely(true)
      .build()

    val cols = Array(
      Column.create("a", IntegerType),
      Column.create("b", IntegerType),
      Column.create("v", IntegerType))

    withFdTable("bijective_tbl", cols, Array(fdAB, fdBA)) { t =>
      sql(s"INSERT INTO $t VALUES (1, 100, 10), (1, 100, 20), (2, 200, 30)")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "4",
          SQLConf.FUNCTIONAL_DEPENDENCY_OPTIMIZATION_ENABLED.key -> "true") {
        val df1 = spark.table(t).repartition($"a").groupBy($"b").agg(sum($"v"))
        assert(collectShuffles(assertValidPlan(df1)).size == 1)
        checkAnswer(df1, Seq(Row(100, 30L), Row(200, 30L)))

        val df2 = spark.table(t).repartition($"b").groupBy($"a").agg(sum($"v"))
        assert(collectShuffles(assertValidPlan(df2)).size == 1)
        checkAnswer(df2, Seq(Row(1, 30L), Row(2, 30L)))
      }
    }
  }

  test("ordered FD removes extra range shuffle and sort for ASC and DESC") {
    val fdTsDtAsc = Constraint.functionalDependency(
        "fd_ts_dt_asc", FieldReference(Seq("ts")), FieldReference(Seq("dt")))
      .direction(SortDirection.ASCENDING)
      .validationStatus(ValidationStatus.UNVALIDATED)
      .rely(true)
      .build()
    val fdTsRevDesc = Constraint.functionalDependency(
        "fd_ts_rev_desc", FieldReference(Seq("ts")), FieldReference(Seq("rev_dt")))
      .direction(SortDirection.DESCENDING)
      .validationStatus(ValidationStatus.UNVALIDATED)
      .rely(true)
      .build()

    val cols = Array(
      Column.create("ts", IntegerType),
      Column.create("dt", IntegerType),
      Column.create("rev_dt", IntegerType))

    withFdTable("events", cols, Array(fdTsDtAsc, fdTsRevDesc)) { t =>
      sql(s"INSERT INTO $t VALUES (10, 1, -1), (20, 1, -1), (30, 2, -2), (40, 3, -3)")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "4",
          SQLConf.FUNCTIONAL_DEPENDENCY_OPTIMIZATION_ENABLED.key -> "true") {
        // Range-partitioned by ts ASC satisfies OrderedDistribution(dt ASC) via ts -> dt ASC.
        val dfAsc = spark.table(t)
          .repartitionByRange(4, $"ts".asc)
          .repartitionByRange(4, $"dt".asc)
        val planAsc = assertValidPlan(dfAsc)
        assert(collectShuffles(planAsc).size == 1,
          s"Expected redundant range shuffle to be eliminated:\n$planAsc")

        // Range-partitioned by ts ASC satisfies OrderedDistribution(rev_dt DESC)
        // via ts -> rev_dt DESC.
        val dfDesc = spark.table(t)
          .repartitionByRange(4, $"ts".asc)
          .repartitionByRange(4, $"rev_dt".desc)
        val planDesc = assertValidPlan(dfDesc)
        assert(collectShuffles(planDesc).size == 1,
          s"Expected redundant range shuffle to be eliminated:\n$planDesc")

        // Global orderBy(ts ASC) followed by orderBy(dt ASC) avoids a second range shuffle.
        val dfOrder = spark.table(t).orderBy($"ts".asc).orderBy($"dt".asc)
        val planOrder = assertValidPlan(dfOrder)
        assert(collectShuffles(planOrder).size == 1,
          s"Expected second global sort shuffle to be eliminated:\n$planOrder")
        assert(collectSorts(planOrder).size >= 1)
        checkAnswer(dfOrder.select($"dt"), Seq(Row(1), Row(1), Row(2), Row(3)))
      }
    }
  }

  test("untrusted (NORELY or INVALID) and non-explicit transitive FDs do not remove shuffles") {
    val fdNoRely = Constraint.functionalDependency(
        "fd_norely", FieldReference(Seq("a")), FieldReference(Seq("b")))
      .validationStatus(ValidationStatus.UNVALIDATED)
      .rely(false)
      .build()
    val fdInvalid = Constraint.functionalDependency(
        "fd_invalid", FieldReference(Seq("b")), FieldReference(Seq("c")))
      .validationStatus(ValidationStatus.INVALID)
      .rely(true)
      .build()
    val fdXY = Constraint.functionalDependency(
        "fd_x_y", FieldReference(Seq("x")), FieldReference(Seq("y")))
      .validationStatus(ValidationStatus.UNVALIDATED)
      .rely(true)
      .build()
    val fdYZ = Constraint.functionalDependency(
        "fd_y_z", FieldReference(Seq("y")), FieldReference(Seq("z")))
      .validationStatus(ValidationStatus.UNVALIDATED)
      .rely(true)
      .build()

    val cols = Array(
      Column.create("a", IntegerType),
      Column.create("b", IntegerType),
      Column.create("c", IntegerType),
      Column.create("x", IntegerType),
      Column.create("y", IntegerType),
      Column.create("z", IntegerType))

    withFdTable("untrusted_tbl", cols, Array(fdNoRely, fdInvalid, fdXY, fdYZ)) { t =>
      sql(s"INSERT INTO $t VALUES (1, 10, 100, 1, 2, 3)")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "4",
          SQLConf.FUNCTIONAL_DEPENDENCY_OPTIMIZATION_ENABLED.key -> "true") {
        // NORELY is not trusted
        val dfNoRely = spark.table(t).repartition($"b").groupBy($"a").count()
        assert(collectShuffles(assertValidPlan(dfNoRely)).size == 2)

        // INVALID is never trusted even with RELY
        val dfInvalid = spark.table(t).repartition($"c").groupBy($"b").count()
        assert(collectShuffles(assertValidPlan(dfInvalid)).size == 2)

        // Explicit-only scope: x -> y and y -> z do NOT imply x -> z
        val dfTransitive = spark.table(t).repartition($"z").groupBy($"x").count()
        assert(collectShuffles(assertValidPlan(dfTransitive)).size == 2)
      }
    }
  }
}
