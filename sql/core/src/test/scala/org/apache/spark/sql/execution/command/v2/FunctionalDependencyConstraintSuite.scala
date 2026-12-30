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
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight}
import org.apache.spark.sql.connector.catalog.{Column, Identifier, InMemoryTableCatalog}
import org.apache.spark.sql.connector.catalog.constraints.Constraint
import org.apache.spark.sql.connector.catalog.constraints.Constraint.ValidationStatus
import org.apache.spark.sql.connector.distributions.Distributions
import org.apache.spark.sql.connector.expressions.{FieldReference, NamedReference, SortDirection}
import org.apache.spark.sql.execution.{SortExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.{ShuffleExchangeLike, ValidateRequirements}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, SortMergeJoinExec}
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

  /**
   * Checks the shuffles of `second` applied on top of `first`, with functional dependencies off
   * and on. The optimizer merges two repartitions or sorts that follow each other, whatever the
   * dependencies, so a column it cannot move goes in between.
   */
  private def checkRedundantShuffle(first: DataFrame)(second: DataFrame => DataFrame): Unit = {
    Seq("false" -> 2, "true" -> 1).foreach { case (fd, shuffles) =>
      withSQLConf(SQLConf.FUNCTIONAL_DEPENDENCY_OPTIMIZATION_ENABLED.key -> fd) {
        val df = second(first.withColumn("row", monotonically_increasing_id()))
        val plan = assertValidPlan(df)
        assert(collectShuffles(plan).size == shuffles, s"FD=$fd:\n$plan")
        checkAnswer(df.drop("row"), second(first).collect().toSeq)
      }
    }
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
        checkRedundantShuffle(spark.table(t).repartition(4, $"user_id"))(
          _.repartition(4, $"post_id"))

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
        checkRedundantShuffle(spark.table(t).repartitionByRange(4, $"ts".asc))(
          _.repartitionByRange(4, $"dt".asc))

        // Range-partitioned by ts ASC satisfies OrderedDistribution(rev_dt DESC)
        // via ts -> rev_dt DESC.
        checkRedundantShuffle(spark.table(t).repartitionByRange(4, $"ts".asc))(
          _.repartitionByRange(4, $"rev_dt".desc))

        // Global orderBy(ts ASC) followed by orderBy(dt ASC) avoids a second range shuffle.
        checkRedundantShuffle(spark.table(t).orderBy($"ts".asc))(_.orderBy($"dt".asc))
        val dfOrder = spark.table(t).orderBy($"ts".asc).orderBy($"dt".asc)
        val planOrder = assertValidPlan(dfOrder)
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

  private def withCustomerTables(f: (String, String, String) => Unit): Unit = {
    val fdIdSk = Constraint.functionalDependency(
        "fd_id_sk", FieldReference(Seq("id")), FieldReference(Seq("sk")))
      .validationStatus(ValidationStatus.UNVALIDATED)
      .rely(true)
      .build()
    val customerCols = Array(Column.create("sk", IntegerType), Column.create("id", IntegerType))
    val salesCols = Array(
      Column.create("customer_sk", IntegerType),
      Column.create("date_sk", IntegerType),
      Column.create("amount", IntegerType))
    val dateCols = Array(Column.create("date_sk", IntegerType), Column.create("year", IntegerType))

    withFdTable("customers", customerCols, Array(fdIdSk)) { customers =>
      withFdTable("sales", salesCols, Array.empty) { sales =>
        withFdTable("dates", dateCols, Array.empty) { dates =>
          sql(s"INSERT INTO $customers SELECT id, id + 100 FROM range(20)")
          // Date 3 is not in `dates`, so an outer join has rows without a match.
          sql(s"INSERT INTO $sales SELECT id % 20, id % 4, id FROM range(200)")
          sql(s"INSERT INTO $dates VALUES (0, 2000), (1, 2000), (2, 2001)")
          f(customers, sales, dates)
        }
      }
    }
  }

  /**
   * Checks the shuffles of `query` with functional dependencies off and on, with and without AQE,
   * and that the answers agree.
   */
  private def checkShuffles(query: String, fdOff: Int, fdOn: Int)(
      checkPlan: SparkPlan => Unit): Unit = {
    Seq("false", "true").foreach { aqe =>
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
          SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
        val Seq(expected, actual) = Seq("false" -> fdOff, "true" -> fdOn).map {
          case (fd, shuffles) =>
            withSQLConf(SQLConf.FUNCTIONAL_DEPENDENCY_OPTIMIZATION_ENABLED.key -> fd) {
              val df = sql(query)
              val rows = df.collect().toSeq
              val plan = assertValidPlan(df)
              assert(collectShuffles(plan).size == shuffles, s"AQE=$aqe, FD=$fd:\n$plan")
              checkPlan(plan)
              rows
            }
        }
        assert(expected.nonEmpty)
        QueryTest.sameRows(expected, actual).foreach(diff => fail(s"$query, AQE=$aqe\n$diff"))
      }
    }
  }

  test("FD removes the shuffle above a broadcast join when the partition key was dropped") {
    withCustomerTables { (customers, sales, dates) =>
      // The shuffled join is laid out on `sk`, which is dropped before the broadcast join.
      val joined = s"(SELECT c.id, s.date_sk, s.amount FROM $customers c " +
        s"JOIN $sales s ON c.sk = s.customer_sk) j"
      Seq(
        s"$joined JOIN $dates d ON j.date_sk = d.date_sk" -> BuildRight,
        s"$dates d JOIN $joined ON j.date_sk = d.date_sk" -> BuildLeft,
        s"$joined LEFT JOIN $dates d ON j.date_sk = d.date_sk" -> BuildRight,
        s"$dates d RIGHT JOIN $joined ON j.date_sk = d.date_sk" -> BuildLeft
      ).foreach { case (from, buildSide) =>
        checkShuffles(
          "SELECT /*+ BROADCAST(d) */ j.id, d.year, SUM(j.amount) " +
            s"FROM $from GROUP BY j.id, d.year",
          fdOff = 3, fdOn = 2) { plan =>
          assert(collect(plan) { case j: SortMergeJoinExec => j }.size == 1, plan)
          val broadcastJoins = collect(plan) { case j: BroadcastHashJoinExec => j }
          assert(broadcastJoins.map(_.buildSide) == Seq(buildSide), plan)
          assert(!broadcastJoins.head.children.exists(_.output.exists(_.name == "sk")), plan)
        }
      }
    }
  }

  test("FD holds under the new names when a projection renames its columns") {
    withCustomerTables { (customers, sales, _) =>
      // The join is laid out on the new name of `sk`, and the rows are grouped by one of `id`.
      Seq("id AS i, sk AS s", "id AS i, sk AS s, sk AS s2", "id AS i, sk AS s2, sk AS s",
          "id, id AS i, sk, sk AS s").foreach { columns =>
        checkShuffles(
          s"SELECT c.i, SUM(f.amount) FROM (SELECT $columns FROM $customers) c " +
            s"JOIN $sales f ON c.s = f.customer_sk GROUP BY c.i",
          fdOff = 3, fdOn = 2)(_ => ())
      }
      // `sk` does not determine `id`, whatever the two are called.
      checkShuffles(
        s"SELECT c.s, SUM(f.amount) FROM (SELECT id AS i, sk AS s FROM $customers) c " +
          s"JOIN $sales f ON c.i = f.customer_sk + 100 GROUP BY c.s",
        fdOff = 3, fdOn = 3)(_ => ())
    }
  }

  test("FD with several source columns needs all of them") {
    // `a` and `b` determine `c` together, neither does alone, and each of them can be NULL.
    val fd = Constraint.functionalDependency(
        "fd_ab_c",
        Array[NamedReference](FieldReference(Seq("a")), FieldReference(Seq("b"))),
        FieldReference(Seq("c")))
      .validationStatus(ValidationStatus.UNVALIDATED)
      .rely(true)
      .build()
    val factCols = Array("a", "b", "c", "v").map(Column.create(_, IntegerType))
    withFdTable("facts", factCols, Array(fd)) { facts =>
      withFdTable("dims", Array(Column.create("k", IntegerType)), Array.empty) { dims =>
        sql(s"INSERT INTO $facts SELECT if(a = 3, NULL, a), if(b = 4, NULL, b), a * 5 + b, v " +
          "FROM (SELECT id % 4 AS a, (id DIV 4) % 5 AS b, id AS v FROM range(200))")
        sql(s"INSERT INTO $dims SELECT id FROM range(18)")

        def query(columns: String, joinKey: String, keys: String): String =
          s"SELECT $keys, SUM(f.v) FROM (SELECT v, $columns FROM $facts) f " +
            s"JOIN $dims d ON f.$joinKey = d.k GROUP BY $keys"

        Seq(
          query("a, b, c", "c", "f.a, f.b"),
          query("a, b, c", "c", "f.b, f.a"),
          // All three are renamed below the shuffle on the new name of `c`.
          query("a AS x, b AS y, c AS z", "z", "f.x, f.y"),
          // One source is known by its old name and one by its new name.
          query("a, a AS x, b AS y, c AS z", "z", "f.a, f.y")
        ).foreach(checkShuffles(_, fdOff = 3, fdOn = 2)(_ => ()))

        Seq(
          query("a, b, c", "c", "f.a"),
          query("a, b, c", "c", "f.b"),
          // Two names of `a` do not make up for `b`.
          query("a, a AS x, b, c", "c", "f.a, f.x")
        ).foreach(checkShuffles(_, fdOff = 3, fdOn = 3)(_ => ()))
      }
    }
  }

  test("FD does not use the layout of the broadcast side of a join") {
    withCustomerTables { (customers, sales, _) =>
      // Only the broadcast side is laid out on `sk`. The rows come out where `sales` has them.
      checkShuffles(
        "SELECT /*+ BROADCAST(c) */ c.id, SUM(s.amount) FROM " +
          s"(SELECT sk, id, COUNT(*) FROM $customers GROUP BY sk, id) c " +
          s"JOIN $sales s ON c.sk = s.customer_sk GROUP BY c.id",
        fdOff = 2, fdOn = 2) { plan =>
        assert(collect(plan) { case j: BroadcastHashJoinExec => j }.size == 1, plan)
      }
    }
  }
}
