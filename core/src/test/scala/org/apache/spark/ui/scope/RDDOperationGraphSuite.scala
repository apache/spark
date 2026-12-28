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

package org.apache.spark.ui.scope

import org.apache.logging.log4j.Level
import org.scalatest.PrivateMethodTester

import org.apache.spark.SparkFunSuite
import org.apache.spark.rdd.{DeterministicLevel, RDDOperationScope}
import org.apache.spark.scheduler.StageInfo
import org.apache.spark.storage.{RDDInfo, StorageLevel}
import org.apache.spark.ui.UIUtils

class RDDOperationGraphSuite extends SparkFunSuite with PrivateMethodTester {
  test("Test simple cluster equals") {
    // create a 2-cluster chain with a child
    val c1 = new RDDOperationCluster("1", false, "Bender")
    val c2 = new RDDOperationCluster("2", false, "Hal")
    c1.attachChildCluster(c2)
    c1.attachChildNode(new RDDOperationNode(3, "Marvin", false, false, "collect!",
      DeterministicLevel.DETERMINATE))

    // create an equal cluster, but without the child node
    val c1copy = new RDDOperationCluster("1", false, "Bender")
    val c2copy = new RDDOperationCluster("2", false, "Hal")
    c1copy.attachChildCluster(c2copy)

    assert(c1 == c1copy)
  }

  test("SPARK-43441: makeDotNode should not fail when DeterministicLevel is absent") {
    val node = new RDDOperationNode(0, "", false, false, "", null)
    val _makeDotNode = PrivateMethod[String](Symbol("makeDotNode"))
    RDDOperationGraph.invokePrivate(_makeDotNode(node))
  }

  test("RDD names are HTML-escaped in html-type dagre labels") {
    // RDD names come from application code and these labels are rendered as HTML.
    val name = "RDD <b>name</b> & more"
    val node = new RDDOperationNode(1, name, false, false, "callsite",
      DeterministicLevel.DETERMINATE)
    val _makeDotNode = PrivateMethod[String](Symbol("makeDotNode"))
    val dotNode = RDDOperationGraph.invokePrivate(_makeDotNode(node))
    assert(dotNode.contains("&lt;b&gt;name&lt;/b&gt; &amp; more"))
    // The intentional <br> separator between name and callsite must be preserved.
    assert(dotNode.contains("<br>callsite"))
  }

  test("Cluster ids are sanitized and quoted in DOT subgraphs") {
    val root = new RDDOperationCluster("stage_0", false, "Stage 0")
    val rawId = "a\"; }\n1 [label=\"extra\"]"
    root.attachChildCluster(new RDDOperationCluster(rawId, false, "map"))
    val dot = RDDOperationGraph.makeDotFile(
      RDDOperationGraph(Seq.empty, Seq.empty, Seq.empty, root))
    val expectedId = "cluster_a_____1__label__extra__"
    assert(dot.contains(s"""subgraph "$expectedId" {"""))
    assert(dot.contains(s"""id="$expectedId";"""))
  }

  test("Barrier cluster metadata in UIUtils matches the sanitized DOT cluster id") {
    val rawId = "barrier:\"id\" a.b\\"
    val root = new RDDOperationCluster("stage_0", false, "Stage 0")
    root.attachChildCluster(new RDDOperationCluster(rawId, true, "barrierOp"))
    val html = UIUtils.showDagVizForStage(
      0, Some(RDDOperationGraph(Seq.empty, Seq.empty, Seq.empty, root)))
    val metadata = (html \ "div").filter(n => (n \ "@id").text == "dag-viz-metadata")
    val barrierOpId = (metadata \\ "div")
      .filter(n => (n \ "@class").text == "barrier-rdd").head.text.trim
    val dot = (metadata \\ "div").filter(n => (n \ "@class").text == "dot-file").head.text
    assert(barrierOpId === "barrier__id__a_b_")
    assert(dot.contains(s"""id="cluster_$barrierOpId";"""))
  }

  private def makeStage(
      rddScopes: Seq[Option[RDDOperationScope]],
      stageId: Int = 0): StageInfo = {
    val rdds = rddScopes.zipWithIndex.map { case (rddScope, i) =>
      new RDDInfo(i, s"rdd$i", 1, StorageLevel.NONE, false, Seq.empty, "", rddScope)
    }
    new StageInfo(stageId, 0, "stage", 1, rdds, Seq.empty, "", resourceProfileId = 0)
  }

  /** Render the cluster tree as nested ids, failing if a cluster is its own descendant. */
  private def shape(cluster: RDDOperationCluster, path: Seq[String] = Seq.empty): String = {
    assert(!path.contains(cluster.id), s"cluster ${cluster.id} is its own descendant: $path")
    val children = cluster.childClusters.map(shape(_, path :+ cluster.id))
    val nodes = cluster.childNodes.map(_.id.toString)
    s"${cluster.id}[${(children ++ nodes).mkString(",")}]"
  }

  /** A scope nested as the given ids, outermost first: chain("a", "b") is b inside a. */
  private def chain(ids: String*): RDDOperationScope = {
    ids.foldLeft(Option.empty[RDDOperationScope]) { (parent, id) =>
      Some(new RDDOperationScope(s"op$id", parent, id))
    }.get
  }

  test("Nested and shared scopes build the expected cluster tree") {
    val a = chain("a")
    val b = chain("a", "b")
    val graph = RDDOperationGraph.makeOperationGraph(
      makeStage(Seq(Some(b), Some(a), None)), 100)
    assert(shape(graph.rootCluster) === "stage_0[a[b[0],1],2]")
  }

  test("A scope whose id repeats in its own parent chain does not make a cluster cycle") {
    val graph = RDDOperationGraph.makeOperationGraph(makeStage(Seq(Some(chain("x", "x")))), 100)
    assert(shape(graph.rootCluster) === "stage_0[x[0]]")
    val dot = RDDOperationGraph.makeDotFile(graph)
    assert(dot.split("subgraph \"cluster_x\"").length === 2)
  }

  test("Scopes that nest in opposite order in different RDDs do not make a cluster cycle") {
    val graph = RDDOperationGraph.makeOperationGraph(
      makeStage(Seq(Some(chain("a", "b")), Some(chain("b", "a")))), 100)
    assert(shape(graph.rootCluster) === "stage_0[a[b[0],1]]")
    assert(RDDOperationGraph.makeDotFile(graph).contains("subgraph \"cluster_a\""))
  }

  test("A scope id that comes back after other scopes does not make a cluster cycle") {
    val graph = RDDOperationGraph.makeOperationGraph(
      makeStage(Seq(Some(chain("a", "b", "c", "a")))), 100)
    assert(shape(graph.rootCluster) === "stage_0[a[b[c[]],0]]")
    assert(RDDOperationGraph.makeDotFile(graph).contains("subgraph \"cluster_a\""))
  }

  test("A scope keeps its first parent when later RDDs nest it somewhere else") {
    // (a, b) is allowed, but (b, b) and (a, a) are refused.
    val graph = RDDOperationGraph.makeOperationGraph(
      makeStage(Seq(Some(chain("a", "b")), Some(chain("b", "b")), Some(chain("a", "a")))), 100)
    assert(shape(graph.rootCluster) === "stage_0[a[b[0,1],2]]")
  }

  test("The ignored scope nesting is logged once per scope id in each graph") {
    def warnings(stageId: Int, rddScopes: Seq[Option[RDDOperationScope]]): Seq[String] = {
      val appender = new LogAppender("ignored scope nesting")
      withLogAppender(appender) {
        RDDOperationGraph.makeOperationGraph(makeStage(rddScopes, stageId), 100)
      }
      appender.loggingEvents.filter(_.getLevel == Level.WARN)
        .map(_.getMessage.getFormattedMessage)
        .filter(_.contains("Ignoring the nesting of RDD operation scope")).toSeq
    }
    def expected(id: String, stageId: Int): String =
      s"Ignoring the nesting of RDD operation scope $id in stage $stageId because the scope " +
        "already has another parent. Make sure that each scope id set through the " +
        "spark.rdd.scope local property always has the same parent and does not collide with " +
        "the ids Spark generates."

    // Two RDDs with the same repeated id, and a second repeated id in another RDD.
    val twoIds = Seq(Some(chain("x", "x")), Some(chain("x", "x")), Some(chain("y", "y")))
    assert(warnings(7, twoIds) === Seq(expected("x", 7), expected("y", 7)))
    // The same graph built again (e.g. by the next job) warns again.
    assert(warnings(7, twoIds) === Seq(expected("x", 7), expected("y", 7)))
    // In opposite orders, b is already in a and so is not in the stage as well, and a is already
    // directly in the stage and so is not nested in b.
    val opposite = Seq(Some(chain("a", "b")), Some(chain("b", "a")))
    assert(warnings(3, opposite) === Seq(expected("b", 3), expected("a", 3)))
    // A scope that is nested in one RDD and outermost in another, in both orders.
    val nestedFirst = Seq(Some(chain("a", "b")), Some(chain("b")))
    assert(warnings(8, nestedFirst) === Seq(expected("b", 8)))
    val outermostFirst = Seq(Some(chain("b")), Some(chain("a", "b")))
    assert(warnings(9, outermostFirst) === Seq(expected("b", 9)))
    // A scope under two different parents, or under a parent and directly in the stage.
    val twoParents = Seq(Some(chain("a", "x")), Some(chain("b", "x")))
    assert(warnings(5, twoParents) === Seq(expected("x", 5)))
    // In stage 0, stage_0 is the id of the stage cluster, so x is directly in the stage and not
    // in a scope that has the same id.
    val stageIdAsParent = Seq(Some(chain("x")), Some(chain("stage_0", "x")))
    assert(warnings(0, stageIdAsParent) === Seq(expected("x", 0)))
    // An id that comes back after other scopes.
    assert(warnings(4, Seq(Some(chain("a", "b", "c", "a")))) === Seq(expected("a", 4)))
    // Scopes that nest consistently do not warn.
    val consistent = Seq(Some(chain("a", "b")), Some(chain("a", "b")), Some(chain("a")))
    assert(warnings(10, consistent).isEmpty)
  }

  test("The same nesting from several RDDs is attached once") {
    // Every RDD nests the same 31 scopes. A cluster attached once for each RDD would double the
    // subtree below it at every level, so walk down level by level instead of printing a shape.
    val ids = (0 to 30).map(i => s"c$i")
    val graph = RDDOperationGraph.makeOperationGraph(
      makeStage(Seq.fill(5)(Some(chain(ids: _*)))), 100)
    var cluster = graph.rootCluster
    ids.foreach { id =>
      assert(cluster.childClusters.map(_.id) === Seq(id))
      cluster = cluster.childClusters.head
    }
    assert(cluster.childClusters.isEmpty)
    assert(cluster.childNodes.map(_.id) === (0 until 5))
  }

  test("A scope that already has another parent is not nested again") {
    val graph = RDDOperationGraph.makeOperationGraph(
      makeStage(Seq(Some(chain("a", "x")), Some(chain("b", "x")))), 100)
    assert(shape(graph.rootCluster) === "stage_0[a[x[0,1]],b[]]")
  }

  test("The outermost scope of an RDD is in the stage before its own chain nests it") {
    // b is already in c, so a > b > a must not nest the outermost a in b.
    val graph = RDDOperationGraph.makeOperationGraph(
      makeStage(Seq(Some(chain("c", "b")), Some(chain("a", "b", "a")))), 100)
    assert(shape(graph.rootCluster) === "stage_0[c[b[0]],a[1]]")
  }

  test("A scope directly in the stage is not nested again by a later RDD") {
    val graph = RDDOperationGraph.makeOperationGraph(
      makeStage(Seq(Some(chain("x")), Some(chain("a", "x")))), 100)
    assert(shape(graph.rootCluster) === "stage_0[x[0,1],a[]]")
  }

  test("A scope id that equals the id of the stage cluster is nested normally") {
    // The stage cluster of stage 0 has the id stage_0.
    val graph = RDDOperationGraph.makeOperationGraph(
      makeStage(Seq(Some(chain("stage_0")), Some(chain("stage_0", "q")))), 100)
    assert(graph.rootCluster.childClusters.map(_.id) === Seq("stage_0"))
    assert(graph.rootCluster.childClusters.head.childClusters.map(_.id) === Seq("q"))
  }
}
