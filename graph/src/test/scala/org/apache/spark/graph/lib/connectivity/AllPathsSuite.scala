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

package org.apache.spark.graph.lib.connectivity

import java.io.File

import org.apache.hadoop.fs.Path

import org.apache.spark.SparkIllegalArgumentException
import org.apache.spark.graph.{GraphFrame, GraphFrameTestBase}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf}
import org.apache.spark.sql.types.{ArrayType, IntegerType, LongType, StringType}

class AllPathsSuite extends QueryTest with GraphFrameTestBase {

  // 1 -> 2 -> 4 and 1 -> 3 -> 4.
  private def diamond: GraphFrame = GraphFrame(
    spark.createDataFrame(Seq((1L, "A"), (2L, "B"), (3L, "C"), (4L, "D"))).toDF(ID, "name"),
    spark
      .createDataFrame(Seq((1L, 2L, "x"), (2L, 4L, "x"), (1L, 3L, "x"), (3L, 4L, "x")))
      .toDF(SRC, DST, "label"))

  // Runs `paths`, passes the result to `f` and releases the result.
  private def withPaths[T](paths: AllPaths)(f: DataFrame => T): T =
    assertNoPersistedDataLeak {
      val result = paths.run()
      try f(result)
      finally GraphCheckpointer.releaseResult(result)
    }

  private def checkPaths(paths: AllPaths, expected: Seq[Row]): Unit =
    withPaths(paths)(checkAnswer(_, expected))

  test("directed: enumerate all simple paths") {
    checkPaths(
      diamond.allPaths.fromExpr(col(ID) === 1L).toExpr(col(ID) === 4L),
      Seq(Row(Seq(1L, 2L, 4L), 2), Row(Seq(1L, 3L, 4L), 2)))
  }

  test("undirected: traverse both edge directions") {
    val paths = diamond.allPaths.fromExpr(col(ID) === 4L).toExpr(col(ID) === 1L)
    checkPaths(paths, Nil)
    checkPaths(paths.setIsDirected(false), Seq(Row(Seq(4L, 2L, 1L), 2), Row(Seq(4L, 3L, 1L), 2)))
  }

  test("edge filter excludes blocked edges") {
    val g = GraphFrame(
      diamond.vertices,
      spark
        .createDataFrame(
          Seq((1L, 2L, "allowed"), (2L, 4L, "allowed"), (1L, 3L, "blocked"), (3L, 4L, "allowed")))
        .toDF(SRC, DST, "label"))
    checkPaths(
      g.allPaths.fromExpr("id = 1").toExpr("id = 4").edgeFilter(col("label") =!= "blocked"),
      Seq(Row(Seq(1L, 2L, 4L), 2)))
    checkPaths(
      g.allPaths.fromExpr("id = 1").toExpr("id = 4").edgeFilter("label = 'blocked'"),
      Nil)
  }

  test("cycles keep paths simple") {
    val g = GraphFrame(
      spark.createDataFrame(Seq((1L, "A"), (2L, "B"), (3L, "C"))).toDF(ID, "name"),
      spark.createDataFrame(Seq((1L, 2L), (2L, 1L), (2L, 3L), (1L, 3L), (2L, 2L))).toDF(SRC, DST))
    checkPaths(
      g.allPaths.fromExpr("id = 1").toExpr("id = 3").maxPathLength(4),
      Seq(Row(Seq(1L, 3L), 1), Row(Seq(1L, 2L, 3L), 2)))
  }

  test("a start that is also a target gives no cycle") {
    val g = GraphFrame(
      spark.createDataFrame(Seq(1L, 2L, 3L).map(Tuple1(_))).toDF(ID),
      spark.createDataFrame(Seq((1L, 2L), (2L, 1L), (2L, 3L))).toDF(SRC, DST))
    checkPaths(g.allPaths.fromExpr("id = 1").toExpr("id IN (1, 3)"), Seq(Row(Seq(1L, 2L, 3L), 2)))
  }

  test("a path ends at the first target") {
    checkPaths(
      diamond.allPaths.fromExpr("id = 1").toExpr("id IN (2, 4)"),
      Seq(Row(Seq(1L, 2L), 1), Row(Seq(1L, 3L, 4L), 2)))
  }

  test("maxPathLength limits the number of edges") {
    // 1 -> 2 -> 3 -> 4 and 1 -> 4.
    val g = GraphFrame(
      spark.createDataFrame(Seq(1L, 2L, 3L, 4L).map(Tuple1(_))).toDF(ID),
      spark.createDataFrame(Seq((1L, 2L), (2L, 3L), (3L, 4L), (1L, 4L))).toDF(SRC, DST))
    val paths = g.allPaths.fromExpr("id = 1").toExpr("id = 4")
    checkPaths(paths.maxPathLength(2), Seq(Row(Seq(1L, 4L), 1)))
    checkPaths(paths.maxPathLength(3), Seq(Row(Seq(1L, 4L), 1), Row(Seq(1L, 2L, 3L, 4L), 3)))
  }

  test("parallel and reversed edges do not duplicate paths") {
    val g = GraphFrame(
      spark.createDataFrame(Seq(1L, 2L, 3L).map(Tuple1(_))).toDF(ID),
      spark
        .createDataFrame(Seq((1L, 2L, "a"), (1L, 2L, "b"), (2L, 1L, "c"), (2L, 3L, "d")))
        .toDF(SRC, DST, "label"))
    val paths = g.allPaths.fromExpr("id = 1").toExpr("id = 3")
    checkPaths(paths, Seq(Row(Seq(1L, 2L, 3L), 2)))
    checkPaths(paths.setIsDirected(false), Seq(Row(Seq(1L, 2L, 3L), 2)))
  }

  test("vertex and edge columns do not conflict with the internal columns") {
    val g = GraphFrame(
      spark
        .createDataFrame(Seq((1L, "p", 0, true), (2L, "q", 1, false)))
        .toDF(ID, "path", "len", "is_target"),
      spark.createDataFrame(Seq((1L, 2L, 5))).toDF(SRC, DST, "hop"))
    checkPaths(
      g.allPaths.fromExpr("path = 'p'").toExpr("len = 1").edgeFilter("hop = 5"),
      Seq(Row(Seq(1L, 2L), 1)))
  }

  test("no matching path returns an empty result") {
    val g = GraphFrame(
      spark.createDataFrame(Seq(1L, 2L, 3L).map(Tuple1(_))).toDF(ID),
      spark.createDataFrame(Seq((1L, 2L))).toDF(SRC, DST))
    checkPaths(g.allPaths.fromExpr("id = 1").toExpr("id = 3"), Nil)
    checkPaths(g.allPaths.fromExpr("id = 5").toExpr("id = 3"), Nil)
  }

  test("schema, ID types and both static data modes") {
    Seq(GraphConf.StaticDataMode.MEMORY, GraphConf.StaticDataMode.DISK).foreach { mode =>
      withSQLConf(GraphConf.STATIC_DATA_MODE.key -> mode.toString) {
        val g = GraphFrame(
          spark.createDataFrame(Seq("a", "b").map(Tuple1(_))).toDF(ID),
          spark.createDataFrame(Seq(("a", "b"))).toDF(SRC, DST))
        withPaths(g.allPaths.fromExpr("id = 'a'").toExpr("id = 'b'")) { result =>
          assert(result.columns.toSeq == Seq("path", "len"))
          assert(result.schema("path").dataType.asInstanceOf[ArrayType].elementType == StringType)
          assert(result.schema("len").dataType == IntegerType)
          checkAnswer(result, Seq(Row(Seq("a", "b"), 1)))
        }
        withPaths(diamond.allPaths.fromExpr("id = 1").toExpr("id = 4")) { result =>
          assert(result.schema("path").dataType.asInstanceOf[ArrayType].elementType == LongType)
        }
      }
    }
  }

  test("required parameters") {
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        diamond.allPaths.toExpr("id = 4").run()
      },
      condition = "GRAPH_MISSING_PARAMETER",
      parameters = Map(
        "operation" -> "allPaths",
        "parameter" -> "a start condition",
        "methods" -> "`fromExpr`"))
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        diamond.allPaths.fromExpr("id = 1").run()
      },
      condition = "GRAPH_MISSING_PARAMETER",
      parameters = Map(
        "operation" -> "allPaths",
        "parameter" -> "a target condition",
        "methods" -> "`toExpr`"))
    intercept[IllegalArgumentException](diamond.allPaths.maxPathLength(0))
  }

  private def numFiles(dir: File): Int = Option(dir.list()).map(_.length).getOrElse(0)

  for {
    staticDataMode <- GraphConf.StaticDataMode.values.toSeq
    checkpointMode <- GraphConf.CheckpointMode.values.toSeq
  } {
    test(s"no leaks with $staticDataMode static data and $checkpointMode checkpoints") {
      withTempDir { workDir =>
        withSQLConf(
          GraphConf.STATIC_DATA_MODE.key -> staticDataMode.toString,
          GraphConf.CHECKPOINT_MODE.key -> checkpointMode.toString,
          GraphConf.CHECKPOINT_INTERVAL.key -> "1",
          GraphConf.WORK_DIR.key -> workDir.getCanonicalPath) {
          val checkpointDir = new File(new Path(spark.sparkContext.getCheckpointDir.get).toUri)
          val checkpointFilesBefore = numFiles(checkpointDir)
          withPaths(diamond.allPaths.fromExpr("id = 1").toExpr("id = 4")) { result =>
            // The result does not read the released checkpoint of the walks.
            checkAnswer(result, Seq(Row(Seq(1L, 2L, 4L), 2), Row(Seq(1L, 3L, 4L), 2)))
            assert(numFiles(checkpointDir) - checkpointFilesBefore <= 1)
          }
          assert(numFiles(workDir) == 0)
          assert(numFiles(checkpointDir) == checkpointFilesBefore)
        }
      }
    }
  }
}
