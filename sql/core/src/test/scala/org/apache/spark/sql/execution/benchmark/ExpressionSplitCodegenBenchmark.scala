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

package org.apache.spark.sql.execution.benchmark

import scala.util.control.NonFatal

import org.apache.spark.benchmark.Benchmark
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.codegen.CodeGenerator
import org.apache.spark.sql.execution.WholeStageCodegenExec
import org.apache.spark.sql.internal.SQLConf

/**
 * Wide expressions other than `CASE WHEN` under whole stage codegen - a struct, the hashes, a
 * `coalesce` and the null filter of `na.drop` over many columns - split as needed, the default
 * (`spark.sql.codegen.wholeStage.splitExpressions`, with a stage split only when its unsplit code
 * has a method past HotSpot's JIT limit or does not compile), without the split, with every
 * splittable expression split (`spark.sql.codegen.wholeStage.splitExpressions.methodLimit` 0),
 * and without whole stage codegen, as `CaseWhenCodegenBenchmark` runs a `CASE WHEN`.
 *
 * Each rung runs one DataFrame, built once, so parsing and analysis are out of the timings;
 * planning and code generation still run per action, and compilation is cached. A rung runs the
 * default, then twice without the split, then the default again: the two runs without it are the
 * same code, so their difference is the noise a difference between the default and the code
 * without the split is to be read against, and the order alternates. Then the split made always,
 * which is what the default declines under the limit. Each rung prints the largest method of its
 * stages under the default, split always, and not split.
 *
 * The shapes: each expression over columns computed from `id`, which the stage evaluates before
 * the expression, at a width whose unsplit stage stays under the 8000 bytes HotSpot compiles and
 * at one past it, and a `coalesce` whose unsplit stage is past the JVM's 64KB and falls back; and a
 * hash of `upper` of Parquet string columns, each read only by the hash, so that the projection
 * leaves its reading to the hash's code, which no split method can take: it stays whole, past the
 * limit, which hoisting such inputs ahead of the split methods would change.
 *
 * To run this benchmark:
 * {{{
 *   1. without sbt:
 *      bin/spark-submit --class <this class> --jars <spark core test jar> <spark sql test jar>
 *   2. build/sbt "sql/Test/runMain <this class>"
 *   3. generate result:
 *      SPARK_GENERATE_BENCHMARK_FILES=1 build/sbt "sql/Test/runMain <this class>"
 *      Results will be written to "benchmarks/ExpressionSplitCodegenBenchmark-results.txt".
 * }}}
 */
object ExpressionSplitCodegenBenchmark extends SqlBasedBenchmark {

  private val rows = 1000L * 1000

  /**
   * The largest method of the whole stage codegen stages of the DataFrame `query` builds,
   * compiled; None where a stage does not compile, which is where it falls back to running
   * without whole stage codegen. Planned without adaptive execution, which otherwise creates the
   * stages of a plan with an exchange only when it runs.
   */
  private def largestStageMethod(query: => DataFrame): Option[Int] =
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val stages = query.queryExecution.executedPlan.collect { case w: WholeStageCodegenExec => w }
      try {
        Some(stages.map(s => CodeGenerator.compile(s.doCodeGen()._2)._2.maxMethodCodeSize).max)
      } catch {
        case NonFatal(_) => None
      }
    }

  private def rung(title: String, query: => DataFrame, numRows: Long = rows): Unit = {
    val benchmark = new Benchmark(title, numRows, output = output)
    val always = SQLConf.WHOLESTAGE_SPLIT_EXPRESSIONS_METHOD_LIMIT.key -> "0"
    val defaultSize = largestStageMethod(query)
    val alwaysSize = withSQLConf(always) { largestStageMethod(query) }
    val unsplitSize = withSQLConf(SQLConf.WHOLESTAGE_SPLIT_EXPRESSIONS.key -> "false") {
      largestStageMethod(query)
    }
    def describe(size: Option[Int]): String =
      size.map(bytes => s"$bytes bytes").getOrElse("a stage past 64KB, which falls back,")
    // scalastyle:off println
    benchmark.out.println(
      s"largest method of the stages: ${describe(defaultSize)} split as needed, " +
        s"${describe(alwaysSize)} split always, ${describe(unsplitSize)} not split")
    // scalastyle:on println
    val df = query
    def run(conf: (String, String)): Unit = withSQLConf(conf) { df.noop() }
    val asNeeded = SQLConf.WHOLESTAGE_SPLIT_EXPRESSIONS.key -> "true"
    val off = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
    // A stage that does not compile falls back to running without whole stage codegen; the
    // benchmark harness runs as a test, where it throws instead, so that is what is timed here.
    val notSplit =
      if (unsplitSize.isDefined) SQLConf.WHOLESTAGE_SPLIT_EXPRESSIONS.key -> "false" else off
    benchmark.addCase("split as needed", numIters = 5) { _ => run(asNeeded) }
    benchmark.addCase("not split", numIters = 5) { _ => run(notSplit) }
    benchmark.addCase("not split again", numIters = 5) { _ => run(notSplit) }
    benchmark.addCase("split as needed again", numIters = 5) { _ => run(asNeeded) }
    benchmark.addCase("split always", numIters = 5) { _ => run(always) }
    benchmark.addCase("whole stage codegen off", numIters = 5) { _ => run(off) }
    benchmark.run()
  }

  /** `id + 0, id + 1, ..., id + (n - 1)`. */
  private def computed(n: Int): Seq[String] = (0 until n).map(i => s"id + $i")

  override def runBenchmarkSuite(mainArgs: Array[String]): Unit = {
    // Written as JSON: a stage whose output has more than `spark.sql.codegen.maxFields` fields,
    // nested ones included, is not compiled whole.
    Seq(64, 300).foreach { n =>
      runBenchmark(s"to_json of a named_struct of $n fields") {
        rung(s"to_json of a named_struct of $n fields", spark.range(rows).selectExpr(
          computed(n).zipWithIndex.map { case (c, i) => s"'f$i', $c" }
            .mkString("to_json(named_struct(", ", ", ")) AS s")))
      }
    }
    Seq("hash", "xxhash64").foreach { hash =>
      Seq(64, 300).foreach { n =>
        runBenchmark(s"$hash of $n columns") {
          rung(s"$hash of $n columns",
            spark.range(rows).selectExpr(computed(n).mkString(s"$hash(", ", ", ") AS h")))
        }
      }
    }
    Seq(32, 128, 512).foreach { n =>
      runBenchmark(s"coalesce of $n columns") {
        // Exactly one argument is not NULL on each row, so a row reads n / 2 of them on average.
        val args = (0 until n).map(i => s"IF(v = $i, v + $i, NULL)")
        rung(s"coalesce of $n columns", spark.sql(args.mkString("SELECT coalesce(", ", ",
          s") AS c FROM (SELECT id % $n AS v FROM range($rows))")))
      }
    }
    Seq(32, 128).foreach { n =>
      runBenchmark(s"na.drop over $n columns") {
        // One column is NULL on each row, so every row is kept, after n - 1 columns are read.
        rung(s"na.drop over $n columns", spark.range(rows)
          .selectExpr((0 until n).map(i => s"IF(id % $n = $i, NULL, id + $i) AS v$i"): _*)
          .na.drop(minNonNulls = n - 1))
      }
    }
    // A stage reads at most `spark.sql.codegen.maxFields` (100) columns, so the hash goes past the
    // JIT limit only with an expression on each. A quarter of the rows, since every case but the
    // last runs the stage unsplit.
    withTempPath { path =>
      val n = 100
      val parquetRows = rows / 4
      spark.range(parquetRows)
        .selectExpr((0 until n).map(i => s"concat('s', CAST(id + $i AS STRING)) AS c$i"): _*)
        .write.parquet(path.getCanonicalPath)
      val hash = (0 until n).map(i => s"upper(c$i)").mkString("hash(", ", ", ") AS h")
      runBenchmark(s"hash of upper() of $n Parquet columns, each read once") {
        rung(s"hash of upper() of $n Parquet columns, each read once",
          spark.read.parquet(path.getCanonicalPath).selectExpr(hash), parquetRows)
      }
    }
  }
}
