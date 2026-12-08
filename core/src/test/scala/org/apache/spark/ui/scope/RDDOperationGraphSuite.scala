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

import org.scalatest.PrivateMethodTester

import org.apache.spark.SparkFunSuite
import org.apache.spark.rdd.DeterministicLevel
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
}
