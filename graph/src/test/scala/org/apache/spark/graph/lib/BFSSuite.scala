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

package org.apache.spark.graph.lib

import java.io.File

import org.apache.hadoop.fs.Path

import org.apache.spark.SparkIllegalArgumentException
import org.apache.spark.graph.{GraphFrame, GraphFrameTestBase}
import org.apache.spark.graph.GraphFrame.{DST, ID, SRC}
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row}
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.functions.{array, col}
import org.apache.spark.sql.graph.{GraphCheckpointer, GraphConf}
import org.apache.spark.sql.types.{StringType, StructField, StructType}

class BFSSuite extends QueryTest with GraphFrameTestBase {

  import testImplicits._

  /*
    a -> b <-> c
    ^          ^
    |          |
    d <- e --> f  Also, self-edge for f
   */
  private lazy val g = GraphFrame(
    Seq(("a", "f"), ("b", "f"), ("c", "m"), ("d", "f"), ("e", "m"), ("f", "m"))
      .toDF("id", "gender"),
    Seq(
      ("a", "b", "friend"),
      ("b", "c", "follow"),
      ("c", "b", "follow"),
      ("f", "c", "follow"),
      ("e", "f", "follow"),
      ("e", "d", "friend"),
      ("d", "a", "friend"),
      ("f", "f", "self")).toDF("src", "dst", "relationship"))

  // 0 -> 1 -> 2 -> 3 and 2 -> 0.
  private lazy val g2 = GraphFrame(
    Seq((0L, "f"), (1L, "m"), (2L, "m"), (3L, "f")).toDF("id", "gender"),
    Seq((0L, 1L), (1L, 2L), (2L, 3L), (2L, 0L)).toDF("src", "dst"))

  // A 3 x 3 grid, vertex r * 3 + c at row r and column c, with edges in both directions between
  // the neighbors. Its corners are connected by 6 shortest paths and many longer ones.
  private lazy val grid = {
    val cells = for (r <- 0 until 3; c <- 0 until 3) yield (r, c)
    val id = (r: Int, c: Int) => (r * 3 + c).toLong
    val links = cells.flatMap { case (r, c) =>
      Seq((r, c + 1), (r + 1, c)).collect {
        case (r2, c2) if r2 < 3 && c2 < 3 => Seq((id(r, c), id(r2, c2)), (id(r2, c2), id(r, c)))
      }.flatten
    }
    GraphFrame(cells.map { case (r, c) => id(r, c) }.toDF("id"), links.toDF("src", "dst"))
  }

  // The schema of an empty result for `g`.
  private val pathSchema = {
    val vertex = StructType(Seq(StructField("id", StringType), StructField("gender", StringType)))
    StructType(
      Seq(
        StructField("from", vertex, nullable = false),
        StructField("to", vertex, nullable = false)))
  }

  /**
   * Runs `bfs` and `check` on its result, checks that the result is checkpointed, and that
   * nothing else stays persisted after it is released.
   */
  private def withPaths(bfs: => BFS)(check: DataFrame => Unit): Unit = {
    assertNoPersistedDataLeak {
      val paths = bfs.run()
      try {
        check(paths)
      } finally {
        release(paths)
      }
    }
  }

  private def release(df: DataFrame): Unit = {
    assert(
      df.queryExecution.analyzed.isInstanceOf[LogicalRDD],
      s"The result is not checkpointed:\n${df.queryExecution.analyzed}")
    GraphCheckpointer.releaseResult(df)
  }

  private def vertexIds(paths: DataFrame, length: Int): DataFrame = {
    val inner = (1 until length).map(i => col(s"v$i.id"))
    paths.select(array(Seq(col("from.id")) ++ inner ++ Seq(col("to.id")): _*))
  }

  test("unmatched queries should return nothing") {
    withPaths(g.bfs.fromExpr(col("id") === "howdy").toExpr(col("id") === "a")) { badStart =>
      assert(badStart.count() === 0)
      assert(badStart.schema === pathSchema)
    }
    withPaths(g.bfs.fromExpr(col("id") === "a").toExpr(col("id") === "howdy")) { badEnd =>
      assert(badEnd.count() === 0)
      assert(badEnd.schema === pathSchema)
    }
  }

  test("0 hops, aka from=to") {
    withPaths(g.bfs.fromExpr(col("id") === "a").toExpr(col("id") === "a")) { paths =>
      assert(paths.count() === 1)
      assert(paths.columns === Seq("from", "to"))
      assert(paths.select("from.id").head().getString(0) === "a")
      assert(paths.select("to.id").head().getString(0) === "a")
    }
  }

  test("1 hop, aka single edge paths") {
    withPaths(g.bfs.fromExpr(col("id") === "a").toExpr(col("id") === "b")) { paths =>
      assert(paths.count() === 1)
      assert(paths.columns === Seq("from", "e0", "to"))
      assert(paths.select("from.id", "to.id").head() === Row("a", "b"))
      // The structs have all the vertex and edge columns.
      checkAnswer(paths, Row(Row("a", "f"), Row("a", "b", "friend"), Row("b", "f")))
    }
  }

  test("ties") {
    withPaths(g.bfs.fromExpr(col("id") === "e").toExpr(col("id") === "b")) { paths =>
      assert(paths.count() === 2)
      assert(paths.columns === Seq("from", "e0", "v1", "e1", "v2", "e2", "to"))
      paths.select("to.id").collect().foreach {
        case Row(id: String) =>
          assert(id === "b")
        case row => fail(s"Unexpected row: $row")
      }
      checkAnswer(
        vertexIds(paths, 3),
        Seq(Row(Seq("e", "d", "a", "b")), Row(Seq("e", "f", "c", "b"))))
    }
  }

  test("maxPathLength: length 1") {
    withPaths(g.bfs.fromExpr(col("id") === "e").toExpr(col("id") === "f").maxPathLength(1)) {
      paths => assert(paths.count() === 1)
    }
    withPaths(g.bfs.fromExpr(col("id") === "e").toExpr(col("id") === "f").maxPathLength(0)) {
      paths0 => assert(paths0.count() === 0)
    }
  }

  test("maxPathLength: length > 1") {
    withPaths(g.bfs.fromExpr(col("id") === "e").toExpr(col("id") === "b").maxPathLength(3)) {
      paths => assert(paths.count() === 2)
    }
    withPaths(g.bfs.fromExpr(col("id") === "e").toExpr(col("id") === "b").maxPathLength(2)) {
      paths0 =>
        assert(paths0.count() === 0)
        assert(paths0.schema === pathSchema)
    }
  }

  test("maxPathLength must not be negative") {
    intercept[IllegalArgumentException] {
      g.bfs.maxPathLength(-1)
    }
  }

  test("edge filter") {
    withPaths(
      g.bfs
        .fromExpr(col("id") === "e")
        .toExpr(col("id") === "b")
        .edgeFilter(col("src") =!= "d")) { paths1 =>
      assert(paths1.count() === 1)
      paths1.select("e0.dst").collect().foreach {
        case Row(id: String) =>
          assert(id === "f")
        case row => fail(s"Unexpected row: $row")
      }
    }
    withPaths(
      g.bfs
        .fromExpr(col("id") === "e")
        .toExpr(col("id") === "b")
        .edgeFilter(col("relationship") === "friend")) { paths2 =>
      assert(paths2.count() === 1)
      paths2.select("e0.dst").collect().foreach {
        case Row(id: String) =>
          assert(id === "d")
        case row => fail(s"Unexpected row: $row")
      }
    }
  }

  test("string expressions") {
    withPaths(g.bfs.fromExpr("id = 'e'").toExpr("id = 'b'").edgeFilter("src != 'd'")) { paths1 =>
      assert(paths1.count() === 1)
      paths1.select("e0.dst").collect().foreach {
        case Row(id: String) =>
          assert(id === "f")
        case row => fail(s"Unexpected row: $row")
      }
    }
  }

  test("fromExpr and toExpr are required") {
    intercept[IllegalArgumentException] {
      g.bfs.run()
    }
    intercept[IllegalArgumentException] {
      g.bfs.fromExpr("id = 'e'").run()
    }
    intercept[IllegalArgumentException] {
      g.bfs.toExpr("id = 'b'").run()
    }
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        g.bfs.toExpr("id = 'b'").run()
      },
      condition = "GRAPH_MISSING_PARAMETER",
      parameters =
        Map("operation" -> "bfs", "parameter" -> "a start condition", "methods" -> "`fromExpr`"))
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        g.bfs.fromExpr("id = 'e'").run()
      },
      condition = "GRAPH_MISSING_PARAMETER",
      parameters =
        Map("operation" -> "bfs", "parameter" -> "a target condition", "methods" -> "`toExpr`"))
  }

  test("long IDs") {
    withPaths(g2.bfs.fromExpr(col("id") === 0L).toExpr(col("id") === 3L)) { paths =>
      checkAnswer(vertexIds(paths, 3), Row(Seq(0L, 1L, 2L, 3L)))
    }
    // The search ends before maxPathLength: vertex 3 has no outgoing edges.
    withPaths(g2.bfs.fromExpr(col("id") === 3L).toExpr(col("id") === 0L)) { paths =>
      assert(paths.isEmpty)
    }
  }

  test("all the shortest paths on a graph with cycles") {
    withPaths(grid.bfs.fromExpr(col(ID) === 0L).toExpr(col(ID) === 8L)) { paths =>
      checkAnswer(
        vertexIds(paths, 4),
        Seq(
          Row(Seq(0L, 1L, 2L, 5L, 8L)),
          Row(Seq(0L, 1L, 4L, 5L, 8L)),
          Row(Seq(0L, 1L, 4L, 7L, 8L)),
          Row(Seq(0L, 3L, 4L, 5L, 8L)),
          Row(Seq(0L, 3L, 4L, 7L, 8L)),
          Row(Seq(0L, 3L, 6L, 7L, 8L))))
    }
  }

  test("several start and target vertices") {
    // The shortest paths over all the pairs: 1 -> 2 and 3 -> 2 (length 1), not 0 -> 2.
    withPaths(grid.bfs.fromExpr(col(ID).isin(0L, 1L, 3L)).toExpr(col(ID).isin(2L, 8L))) { paths =>
      checkAnswer(vertexIds(paths, 1), Seq(Row(Seq(1L, 2L))))
    }
  }

  test("parallel edges give one path for each edge") {
    val multi = GraphFrame(
      Seq("a", "b", "c").toDF("id"),
      Seq(("a", "b", "x"), ("a", "b", "y"), ("b", "c", "z")).toDF("src", "dst", "label"))
    withPaths(multi.bfs.fromExpr(col("id") === "a").toExpr(col("id") === "c")) { paths =>
      checkAnswer(paths.select("e0.label", "e1.label"), Seq(Row("x", "z"), Row("y", "z")))
    }
    // The edge filter removes one of the parallel edges.
    withPaths(
      multi.bfs
        .fromExpr(col("id") === "a")
        .toExpr(col("id") === "c")
        .edgeFilter(col("label") =!= "x")) { paths =>
      checkAnswer(paths.select("e0.label", "e1.label"), Row("y", "z"))
    }
  }

  test("edges to missing vertices are ignored") {
    // "z" is not a vertex, so a -> z -> c is not a path.
    val dangling = GraphFrame(
      Seq("a", "b", "c").toDF("id"),
      Seq(("a", "z"), ("z", "c"), ("a", "b"), ("b", "c")).toDF("src", "dst"))
    withPaths(dangling.bfs.fromExpr(col("id") === "a").toExpr(col("id") === "c")) { paths =>
      checkAnswer(vertexIds(paths, 2), Row(Seq("a", "b", "c")))
    }
  }

  test("NULL in the conditions and in the edge filter is false") {
    // "b" has no kind, and the edge a -> c has no weight.
    val nulls = GraphFrame(
      Seq[(String, String)](("a", "start"), ("b", null), ("c", "end"), ("d", "end"))
        .toDF("id", "kind"),
      Seq[(String, String, Integer)](("a", "c", null), ("a", "b", 1), ("b", "d", 1))
        .toDF("src", "dst", "weight"))
    withPaths(nulls.bfs.fromExpr(col("kind") === "start").toExpr(col("kind") === "end")) {
      paths => checkAnswer(vertexIds(paths, 1), Row(Seq("a", "c")))
    }
    // a -> c is not used, and "b", with a NULL target condition, is not a target.
    withPaths(
      nulls.bfs
        .fromExpr(col("kind") === "start")
        .toExpr(col("kind") === "end")
        .edgeFilter(col("weight") > 0)) { paths =>
      checkAnswer(vertexIds(paths, 2), Row(Seq("a", "b", "d")))
    }
    // "b", with a NULL start condition, is not a start: b -> d would be shorter.
    withPaths(
      nulls.bfs
        .fromExpr(col("kind") =!= "end")
        .toExpr(col("kind") === "end")
        .edgeFilter(col("weight") > 0)) { paths =>
      checkAnswer(vertexIds(paths, 2), Row(Seq("a", "b", "d")))
    }
  }

  test("unresolved columns fail also when there is nothing to search") {
    Seq(
      g.bfs.fromExpr(col("unknown") === 1).toExpr(col("id") === "b"),
      g.bfs.fromExpr(col("id") === "a").toExpr(col("unknown") === 1),
      // No start vertex: the search would stop before it reads the edges.
      g.bfs
        .fromExpr(col("id") === "none")
        .toExpr(col("id") === "b")
        .edgeFilter(col("unknown") === 1)).foreach { bfs =>
      val e = intercept[AnalysisException](bfs.run())
      assert(e.getCondition.startsWith("UNRESOLVED_COLUMN"), e.getMessage)
    }
  }

  for {
    staticDataMode <- GraphConf.StaticDataMode.values.toSeq
    checkpointMode <- GraphConf.CheckpointMode.values.toSeq
  } {
    test(s"no leaks with $staticDataMode static data and $checkpointMode checkpoints") {
      val checkpointDir = new File(new Path(spark.sparkContext.getCheckpointDir.get).toUri)
      def workDirs: Seq[String] =
        Option(checkpointDir.list()).toSeq.flatten.filter(_.startsWith("bfs-"))
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> staticDataMode.toString,
        GraphConf.CHECKPOINT_MODE.key -> checkpointMode.toString) {
        // Reads the result after all the intermediate data is released.
        withPaths(grid.bfs.fromExpr(col(ID) === 0L).toExpr(col(ID) === 8L)) { paths =>
          assert(paths.count() === 6)
          assert(paths.columns === Seq("from", "e0", "v1", "e1", "v2", "e2", "v3", "e3", "to"))
          assert(workDirs.isEmpty)
        }
        withPaths(g.bfs.fromExpr(col("id") === "a").toExpr(col("id") === "a")) { paths =>
          assert(paths.count() === 1)
        }
        withPaths(g.bfs.fromExpr(col("id") === "e").toExpr(col("id") === "b").maxPathLength(2)) {
          paths => assert(paths.isEmpty)
        }
      }
      assert(workDirs.isEmpty)
    }
  }

  for (interval <- Seq(0, 100)) {
    test(s"long paths with MEMORY static data and checkpoint interval $interval") {
      // 0 <-> 1 <-> ... <-> 8: a path of 8 hops, and every hop can go back.
      val line = GraphFrame(
        (0L to 8L).toDF(ID),
        (0L until 8L).flatMap(i => Seq((i, i + 1), (i + 1, i))).toDF(SRC, DST))
      withSQLConf(
        GraphConf.STATIC_DATA_MODE.key -> GraphConf.StaticDataMode.MEMORY.toString,
        GraphConf.CHECKPOINT_INTERVAL.key -> interval.toString) {
        withPaths(line.bfs.fromExpr(col(ID) === 0L).toExpr(col(ID) === 8L)) { paths =>
          checkAnswer(vertexIds(paths, 8), Row((0L to 8L).toSeq))
        }
      }
    }
  }

  test("vertex and edge columns are kept with their names") {
    // Columns with the names of the result, and an "id" edge column.
    val named = GraphFrame(
      Seq((1L, "x", "y"), (2L, "z", "w")).toDF(ID, "from", "to"),
      Seq((1L, 2L, 7L)).toDF(SRC, DST, ID))
    withPaths(named.bfs.fromExpr(col("from") === "x").toExpr(col("to") === "w")) { paths =>
      checkAnswer(paths, Row(Row(1L, "x", "y"), Row(1L, 2L, 7L), Row(2L, "z", "w")))
    }
  }
}
