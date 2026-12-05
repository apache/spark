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
    assert(shape(graph.rootCluster) === "stage_0[a[b[0],1],b[0]]")
    assert(RDDOperationGraph.makeDotFile(graph).contains("subgraph \"cluster_a\""))
  }

  test("A scope id that comes back after other scopes does not make a cluster cycle") {
    val graph = RDDOperationGraph.makeOperationGraph(
      makeStage(Seq(Some(chain("a", "b", "c", "a")))), 100)
    assert(shape(graph.rootCluster) === "stage_0[a[b[c[]],0]]")
    assert(RDDOperationGraph.makeDotFile(graph).contains("subgraph \"cluster_a\""))
  }

  test("A nesting that is refused does not depend on other nestings of the same ids") {
    // (a, b) is allowed, but (b, b) and (a, a) are refused.
    val graph = RDDOperationGraph.makeOperationGraph(
      makeStage(Seq(Some(chain("a", "b")), Some(chain("b", "b")), Some(chain("a", "a")))), 100)
    assert(shape(graph.rootCluster) === "stage_0[a[b[0,1],2],b[0,1]]")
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
      s"Ignoring the nesting of RDD operation scope $id in stage $stageId because it would " +
        "become its own ancestor. Make sure the scope ids set through the spark.rdd.scope " +
        "local property are unique and avoid the numeric ids Spark generates."

    // Two RDDs with the same repeated id, and a second repeated id in another RDD.
    val twoIds = Seq(Some(chain("x", "x")), Some(chain("x", "x")), Some(chain("y", "y")))
    assert(warnings(7, twoIds) === Seq(expected("x", 7), expected("y", 7)))
    // The same graph built again (e.g. by the next job) warns again.
    assert(warnings(7, twoIds) === Seq(expected("x", 7), expected("y", 7)))
    // In opposite orders it is the nested scope that would become its own ancestor.
    val opposite = Seq(Some(chain("a", "b")), Some(chain("b", "a")))
    assert(warnings(3, opposite) === Seq(expected("a", 3)))
    // An id that comes back after other scopes.
    assert(warnings(4, Seq(Some(chain("a", "b", "c", "a")))) === Seq(expected("a", 4)))
    // Scopes that nest consistently do not warn.
    assert(warnings(0, Seq(Some(chain("a", "b")), Some(chain("a")))).isEmpty)
  }

  test("hasDescendant visits each cluster once when a child is attached several times") {
    // Every level holds its child twice, so a walk that does not remember the clusters it has
    // seen takes 2^depth steps.
    val depth = 40
    val clusters = (0 to depth).map(i => new RDDOperationCluster(s"c$i", false, s"c$i"))
    clusters.sliding(2).foreach { case Seq(parent, child) =>
      parent.attachChildCluster(child)
      parent.attachChildCluster(child)
    }
    val unrelated = new RDDOperationCluster("other", false, "other")
    assert(clusters.head.hasDescendant(clusters.last))
    assert(!clusters.head.hasDescendant(unrelated))
    assert(!clusters.last.hasDescendant(clusters.head))
  }
}
