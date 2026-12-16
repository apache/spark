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

package org.apache.spark.sql.catalyst.analysis

import scala.collection.immutable.LazyList

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.HIDDEN_FROM_NAME_LOOKUP
import org.apache.spark.sql.types._

/**
 * Note: this test supports Scala 2.13. A parallel source tree has a 2.12 implementation.
 */
class ExtractGeneratorSuite extends AnalysisTest {

  test("SPARK-34141: ExtractGenerator with lazy project list") {
    val b = AttributeReference("b", ArrayType(StringType))()

    val columns = AttributeReference("a", StringType)() #:: b #:: LazyList.empty
    val explode = Alias(Explode(b), "c")()

    val rel = LocalRelation(output = columns)
    val plan = Project(rel.output ++ (explode :: Nil), rel)

    assertAnalysisSuccess(plan)
  }

  test("RemoveHiddenFromNameLookupMarks does not walk analyzed plans") {
    val marked = new MetadataBuilder().putBoolean(HIDDEN_FROM_NAME_LOOKUP, true).build()
    val arr = AttributeReference("arr", ArrayType(IntegerType))()
    // An analyzed plan with a generator. Only the analysis of a plan marks columns in it, so an
    // analyzed plan holds no mark; the mark here only shows whether the rule walks the plan.
    def analyzedPlan(): LogicalPlan = {
      val plan = Project(
        Seq(Alias(arr, "a")(explicitMetadata = Some(marked))),
        Generate(Explode(arr), Nil, outer = false, None,
          Seq(AttributeReference("x", IntegerType)()), LocalRelation(arr)))
      plan.setAnalyzed()
      plan
    }
    val child = analyzedPlan()
    val subquery = analyzedPlan()
    val plan = Filter(
      Exists(subquery),
      Project(Seq(Alias(child.output.head, "b")(explicitMetadata = Some(marked))), child))
    RemoveHiddenFromNameLookupMarks(plan) match {
      case Filter(exists: Exists, Project(Seq(b: Alias), newChild)) =>
        assert(!b.metadata.contains(HIDDEN_FROM_NAME_LOOKUP))
        assert(newChild eq child)
        assert(exists.plan eq subquery)
      case other => fail(s"Unexpected plan:\n$other")
    }
  }
}
