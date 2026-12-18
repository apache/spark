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

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.analysis.resolver.{LogicalPlanResolver, ResolverExtension}
import org.apache.spark.sql.catalyst.catalog.{InMemoryCatalog, SessionCatalog}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.connector.catalog.{CatalogManager, DefaultCatalogManager}

/**
 * Verifies that [[Analyzer.withCatalogManager]] propagates all extension points.
 *
 * If this suite fails with an unexpected method count, a new extension point was added to
 * [[Analyzer.withCatalogManager]] without being verified here. Add the corresponding assertion
 * and update the expected count.
 *
 * If [[Analyzer]] gains a new extension point that is NOT yet in [[Analyzer.withCatalogManager]],
 * add it there first, then update this suite.
 */
class AnalyzerExtensionPropagationSuite extends SparkFunSuite {

  private val dummyRule: Rule[LogicalPlan] = new Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = plan
  }

  // Kept in a val so that the override below returns the same instance on every call and
  // reference equality stays a meaningful check.
  private val otherDummyRules: Seq[Rule[LogicalPlan]] = Seq(new Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = plan
  })

  private val dummyCheck: LogicalPlan => Unit = (_: LogicalPlan) => ()

  private val dummyExtension: ResolverExtension = new ResolverExtension {
    override def resolveOperator(
        operator: LogicalPlan,
        resolver: LogicalPlanResolver): Option[LogicalPlan] = None
  }

  private def newCatalogManager(): CatalogManager =
    new DefaultCatalogManager(
      FakeV2SessionCatalog,
      new SessionCatalog(new InMemoryCatalog, EmptyFunctionRegistry))

  test("running analyzer is restored after nested analysis succeeds or fails") {
    var failNested = false
    val nested = new Analyzer(newCatalogManager()) { analyzer =>
      override val extendedResolutionRules: Seq[Rule[LogicalPlan]] = Seq(new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = {
          assert(RunningAnalyzerRegistry.get().contains(analyzer))
          if (failNested) {
            throw new IllegalStateException("nested analysis failed")
          }
          plan
        }
      })
    }
    val outer = new Analyzer(newCatalogManager()) { analyzer =>
      override val extendedResolutionRules: Seq[Rule[LogicalPlan]] = Seq(new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = {
          assert(RunningAnalyzerRegistry.get().contains(analyzer))
          nested.execute(LocalRelation())
          assert(RunningAnalyzerRegistry.get().contains(analyzer))
          failNested = true
          try {
            intercept[IllegalStateException] {
              nested.execute(LocalRelation())
            }
            assert(RunningAnalyzerRegistry.get().contains(analyzer))
          } finally {
            failNested = false
          }
          plan
        }
      })
    }

    assert(RunningAnalyzerRegistry.get().isEmpty)
    outer.execute(LocalRelation())
    assert(RunningAnalyzerRegistry.get().isEmpty)
    failNested = true
    intercept[IllegalStateException] {
      nested.execute(LocalRelation())
    }
    assert(RunningAnalyzerRegistry.get().isEmpty)
  }

  test("withCatalogManager propagates all extension points") {
    // Counts every declared field on Analyzer (backing fields for vals,
    // constructor params, and fields inherited from mixed-in traits). When this assertion fails,
    // a field was added to or removed from Analyzer. If the change is a new extension point,
    // add it to Analyzer.withCatalogManager, add an assertion in the clone checks below,
    // and update EXPECTED_FIELD_COUNT.
    val EXPECTED_FIELD_COUNT = 12
    val analyzerFields = classOf[Analyzer].getDeclaredFields
      .filterNot(f => f.isSynthetic || f.getName.contains("$"))
    assert(analyzerFields.length == EXPECTED_FIELD_COUNT,
      s"Analyzer has ${analyzerFields.length} declared fields " +
      s"(${analyzerFields.map(_.getName).sorted.mkString(", ")}), " +
      s"but expected $EXPECTED_FIELD_COUNT. " +
      s"If a new extension point was added, register it in Analyzer.withCatalogManager, " +
      s"add an assertion in this test, and update EXPECTED_FIELD_COUNT.")

    val analyzer = new Analyzer(newCatalogManager()) {
      override val hintResolutionRules: Seq[Rule[LogicalPlan]] = Seq(dummyRule)
      override val extendedResolutionRules: Seq[Rule[LogicalPlan]] = Seq(dummyRule)
      override val postHocResolutionRules: Seq[Rule[LogicalPlan]] = Seq(dummyRule)
      override val extendedCheckRules: Seq[LogicalPlan => Unit] = Seq(dummyCheck)
      override val singlePassResolverExtensions: Seq[ResolverExtension] = Seq(dummyExtension)
      override val singlePassMetadataResolverExtensions: Seq[ResolverExtension] =
        Seq(dummyExtension)
      // Deliberately different from hintResolutionRules: singlePassHintResolutionRules defaults
      // to it, so propagation can only be observed when the two differ.
      override def singlePassHintResolutionRules: Seq[Rule[LogicalPlan]] = otherDummyRules
      override val singlePassPostHocResolutionRules: Seq[Rule[LogicalPlan]] = Seq(dummyRule)
      override val singlePassExtendedResolutionChecks: Seq[LogicalPlan => Unit] = Seq(dummyCheck)
    }

    val clone = analyzer.withCatalogManager(newCatalogManager())

    assert(clone.hintResolutionRules eq analyzer.hintResolutionRules)
    assert(clone.extendedResolutionRules eq analyzer.extendedResolutionRules)
    assert(clone.postHocResolutionRules eq analyzer.postHocResolutionRules)
    assert(clone.extendedCheckRules eq analyzer.extendedCheckRules)
    assert(clone.singlePassResolverExtensions eq analyzer.singlePassResolverExtensions)
    assert(clone.singlePassMetadataResolverExtensions eq
      analyzer.singlePassMetadataResolverExtensions)
    assert(clone.singlePassPostHocResolutionRules eq analyzer.singlePassPostHocResolutionRules)
    assert(clone.singlePassExtendedResolutionChecks eq analyzer.singlePassExtendedResolutionChecks)

    assert(clone.singlePassHintResolutionRules eq analyzer.singlePassHintResolutionRules)
    assert(clone.singlePassHintResolutionRules ne clone.hintResolutionRules)

    // Verify the clone's anonymous class overrides exactly the expected extension points.
    // If this assertion fails, withCatalogManager was updated but this test was not.
    // Add the corresponding assert above and update the expected set.
    val overriddenMethods = clone.getClass.getDeclaredMethods
      .filterNot(m => m.isSynthetic || m.isBridge || m.getName.contains("$"))
      .map(_.getName)
      .toSet

    val expectedExtensions = Set(
      "hintResolutionRules",
      "extendedResolutionRules",
      "postHocResolutionRules",
      "extendedCheckRules",
      "singlePassResolverExtensions",
      "singlePassMetadataResolverExtensions",
      "singlePassHintResolutionRules",
      "singlePassPostHocResolutionRules",
      "singlePassExtendedResolutionChecks"
    )

    assert(overriddenMethods == expectedExtensions,
      s"withCatalogManager does not copy the expected set of extension points. " +
      s"Missing from withCatalogManager: ${expectedExtensions -- overriddenMethods}. " +
      s"Unexpected overrides: ${overriddenMethods -- expectedExtensions}.")
  }
}
