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

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, Project, SubqueryAlias, Union}
import org.apache.spark.sql.catalyst.streaming.{FlowAssigned, StreamingRelationV2, StreamingSourceIdentifyingName, Unassigned, UserProvided}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Unit tests for the NameStreamingSources analyzer rule.
 */
class NameStreamingSourcesSuite extends AnalysisTest {

  private def createStreamingRelation(name: String = "source"): LocalRelation = {
    LocalRelation(
      Seq(AttributeReference("id", IntegerType)()),
      Nil,
      isStreaming = true
    )
  }

  private def createBatchRelation(): LocalRelation = {
    LocalRelation(
      Seq(AttributeReference("id", IntegerType)()),
      Nil,
      isStreaming = false
    )
  }

  private def createStreamingRelationV2(
      sourceName: StreamingSourceIdentifyingName = Unassigned): StreamingRelationV2 = {
    val output = Seq(AttributeReference("id", IntegerType)())
    StreamingRelationV2(
      None, "test", null,
      new CaseInsensitiveStringMap(java.util.Collections.emptyMap()),
      output, None, None, None, sourceName)
  }

  test("skips non-streaming plans") {
    val batchPlan = createBatchRelation()
    val result = NameStreamingSources.apply(batchPlan)

    // Non-streaming plans should be returned unchanged
    assert(result eq batchPlan)
  }

  test("unwraps NamedStreamingRelation with resolved child") {
    val streamingPlan = createStreamingRelation()
    val wrapped = NamedStreamingRelation(streamingPlan, Unassigned)

    val result = NameStreamingSources.apply(wrapped)

    // With Unassigned name and resolved child, wrapper should be removed
    assert(result eq streamingPlan)
  }

  test("preserves user-provided names in enforcement check") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val source1 = NamedStreamingRelation(createStreamingRelationV2(), Unassigned)
        .withUserProvidedName(Some("my_source"))
      val source2 = NamedStreamingRelation(createStreamingRelationV2(), Unassigned)
        .withUserProvidedName(Some("other_source"))
      val streamingPlan = Union(Seq(source1, source2))

      // Should not throw when all sources are user-named
      val result = NameStreamingSources.apply(streamingPlan)

      // Verify both sources were processed
      val namedSources = streamingPlan.collect {
        case n: NamedStreamingRelation => n
      }
      assert(namedSources.size == 2)
      assert(namedSources.forall(_.sourceIdentifyingName.isInstanceOf[UserProvided]))
    }
  }

  test("throws error when enforcement enabled and sources unnamed") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val source = NamedStreamingRelation(createStreamingRelation(), Unassigned)
      val streamingPlan = Project(source.output, source)

      checkError(
        exception = intercept[AnalysisException] {
          NameStreamingSources.apply(streamingPlan)
        },
        condition =
          "STREAMING_QUERY_EVOLUTION_ERROR.UNNAMED_STREAMING_SOURCES_WITH_ENFORCEMENT",
        parameters = Map("sourceInfo" -> "(?s).*"),
        matchPVals = true
      )
    }
  }

  test("throws error for mixed named and unnamed sources with enforcement") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val namedSource = NamedStreamingRelation(createStreamingRelation(), Unassigned)
        .withUserProvidedName(Some("named_source"))
      val unnamedSource = NamedStreamingRelation(createStreamingRelation(), Unassigned)
      val streamingPlan = Union(Seq(namedSource, unnamedSource))

      // Should error because there's an unnamed source when enforcement is on
      checkError(
        exception = intercept[AnalysisException] {
          NameStreamingSources.apply(streamingPlan)
        },
        condition =
          "STREAMING_QUERY_EVOLUTION_ERROR.UNNAMED_STREAMING_SOURCES_WITH_ENFORCEMENT",
        parameters = Map("sourceInfo" -> "(?s).*"),
        matchPVals = true
      )
    }
  }

  test("no error when enforcement disabled and sources unnamed") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "false") {
      val source = NamedStreamingRelation(createStreamingRelation(), Unassigned)

      // Should not throw - enforcement is off
      val result = NameStreamingSources.apply(source)

      // The resolved child should be unwrapped
      assert(!result.isInstanceOf[NamedStreamingRelation])
    }
  }

  test("propagates name to StreamingRelationV2") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val streamingV2 = createStreamingRelationV2()
      val wrapped = NamedStreamingRelation(streamingV2, UserProvided("my_source"))

      val result = NameStreamingSources.apply(wrapped)

      result match {
        case s: StreamingRelationV2 =>
          assert(s.sourceIdentifyingName == UserProvided("my_source"))
        case other =>
          fail(s"Expected StreamingRelationV2 but got ${other.getClass.getSimpleName}")
      }
    }
  }

  // ===================================
  // Additional test cases
  // ===================================

  test("preserves FlowAssigned names in enforcement check") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val source1 = NamedStreamingRelation(
        createStreamingRelationV2(), FlowAssigned("flow_source_1"))
      val source2 = NamedStreamingRelation(
        createStreamingRelationV2(), FlowAssigned("flow_source_2"))
      val streamingPlan = Union(Seq(source1, source2))

      // Should not throw when all sources are flow-assigned
      val result = NameStreamingSources.apply(streamingPlan)

      // Plan should be transformed without error
      assert(result != null)
    }
  }

  test("propagates FlowAssigned name to StreamingRelationV2") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val streamingV2 = createStreamingRelationV2()
      val wrapped = NamedStreamingRelation(streamingV2, FlowAssigned("flow_source"))

      val result = NameStreamingSources.apply(wrapped)

      result match {
        case s: StreamingRelationV2 =>
          assert(s.sourceIdentifyingName == FlowAssigned("flow_source"))
        case other =>
          fail(s"Expected StreamingRelationV2 but got ${other.getClass.getSimpleName}")
      }
    }
  }

  test("propagates name through SubqueryAlias") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val streamingV2 = createStreamingRelationV2()
      val aliased = SubqueryAlias("my_alias", streamingV2)
      val wrapped = NamedStreamingRelation(aliased, UserProvided("aliased_source"))

      val result = NameStreamingSources.apply(wrapped)

      result match {
        case SubqueryAlias(_, inner: StreamingRelationV2) =>
          assert(inner.sourceIdentifyingName == UserProvided("aliased_source"))
        case other =>
          fail(s"Expected SubqueryAlias wrapping StreamingRelationV2 but got $other")
      }
    }
  }

  test("propagates names through the changelog output boundary") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      Seq(UserProvided("cdc"), FlowAssigned("cdc")).foreach { name =>
        val source = createStreamingRelationV2()
        val alias = SubqueryAlias("source_alias", source)
        assert(NameStreamingSources(NamedStreamingRelation(alias, name)) ==
          alias.copy(child = source.withSourceIdentifyingName(name)))
        val project = Project(source.output, source)
        project.setTagValue(Project.hiddenOutputTag, Seq.empty[Attribute])
        val boundary = SubqueryAlias("table", SubqueryAlias("changelog", project))
        val result = NameStreamingSources(NamedStreamingRelation(boundary, name))

        assert(result.resolved)
        assert(result.collect {
          case source: StreamingRelationV2 => source.sourceIdentifyingName
        } == Seq(name))
        val resultProject = result.collectFirst { case p: Project => p }.get
        assert(resultProject.getTagValue(Project.hiddenOutputTag).contains(Seq.empty))
        assert(result.metadataOutput.isEmpty)
      }
    }
  }

  test("does not propagate one name to multiple sources below the output boundary") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val sources = Union(Seq(createStreamingRelationV2(), createStreamingRelationV2()))
      val boundary = SubqueryAlias("changelog", Project(sources.output, sources))
      val result = NameStreamingSources(
        NamedStreamingRelation(boundary, UserProvided("cdc")))

      assert(!result.resolved)
      assert(result.collect {
        case source: StreamingRelationV2 => source.sourceIdentifyingName
      } == Seq(Unassigned, Unassigned))
      assert(result.collect { case n: NamedStreamingRelation => n }.size == 1)
    }
  }

  test("source naming keeps nested wrappers stable at unsupported branches") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val innerName = UserProvided("inner")
      val outerName = UserProvided("outer")
      val sources = Union(Seq(createStreamingRelationV2(), createStreamingRelationV2()))
      val plan = NamedStreamingRelation(NamedStreamingRelation(sources, innerName), outerName)
      val result = NameStreamingSources(plan)

      assert(result.fastEquals(plan))
      assert(NameStreamingSources(result).fastEquals(result))

      val source = createStreamingRelationV2()
      val namedSource = NamedStreamingRelation(NamedStreamingRelation(source, innerName), outerName)
      // The analyzer revisits the outer wrapper after the inner wrapper resolves.
      val namedResult = NameStreamingSources(NameStreamingSources(namedSource))
      assert(namedResult.resolved)
      assert(namedResult.collect {
        case source: StreamingRelationV2 => source.sourceIdentifyingName
      } == Seq(outerName))
    }
  }

  test("source naming retains explicit names when the leaf does not support naming") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      Seq(UserProvided("cdc"), FlowAssigned("cdc")).foreach { name =>
        val source = createStreamingRelation()
        val boundary = SubqueryAlias("changelog", Project(source.output, source))
        val result = NameStreamingSources(NamedStreamingRelation(boundary, name))

        assert(!result.resolved)
        assert(result.collect {
          case n: NamedStreamingRelation => n.sourceIdentifyingName
        } == Seq(name))
        assert(NameStreamingSources(result).fastEquals(result))
      }
    }
  }

  test("source naming preserves enforcement through the output boundary") {
    val source = createStreamingRelationV2()
    val boundary = SubqueryAlias("changelog", Project(source.output, source))
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "false") {
      // A user-provided name opts the query in without the config, so it reaches the source.
      val named = NameStreamingSources(NamedStreamingRelation(boundary, UserProvided("cdc")))
      assert(named.resolved)
      assert(named.collect {
        case source: StreamingRelationV2 => source.sourceIdentifyingName
      } == Seq(UserProvided("cdc")))
      checkError(
        intercept[AnalysisException] {
          NameStreamingSources(NamedStreamingRelation(boundary, FlowAssigned("cdc")))
        },
        condition = "STREAMING_QUERY_EVOLUTION_ERROR.SOURCE_NAMING_NOT_SUPPORTED",
        parameters = Map("name" -> "cdc"))
      assert(NameStreamingSources(NamedStreamingRelation(boundary, Unassigned))
        .fastEquals(boundary))
    }
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      checkError(
        intercept[AnalysisException] {
          NameStreamingSources(NamedStreamingRelation(boundary, Unassigned))
        },
        condition = "STREAMING_QUERY_EVOLUTION_ERROR.UNNAMED_STREAMING_SOURCES_WITH_ENFORCEMENT",
        parameters = Map("sourceInfo" -> "(?s).*"),
        matchPVals = true)
    }
  }

  test("error message contains source position for unnamed sources") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val unnamedSource = NamedStreamingRelation(createStreamingRelation(), Unassigned)
      val streamingPlan = Project(unnamedSource.output, unnamedSource)

      // Error should contain position information
      checkError(
        exception = intercept[AnalysisException] {
          NameStreamingSources.apply(streamingPlan)
        },
        condition =
          "STREAMING_QUERY_EVOLUTION_ERROR.UNNAMED_STREAMING_SOURCES_WITH_ENFORCEMENT",
        parameters = Map("sourceInfo" -> "(?s).*Leaf position 0.*"),
        matchPVals = true
      )
    }
  }

  test("error message lists all unnamed sources with their positions") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val unnamed1 = NamedStreamingRelation(createStreamingRelation(), Unassigned)
      val unnamed2 = NamedStreamingRelation(createStreamingRelation(), Unassigned)
      val unnamed3 = NamedStreamingRelation(createStreamingRelation(), Unassigned)
      val streamingPlan = Union(Seq(unnamed1, unnamed2, unnamed3))

      // Error should contain positions for all unnamed sources
      checkError(
        exception = intercept[AnalysisException] {
          NameStreamingSources.apply(streamingPlan)
        },
        condition =
          "STREAMING_QUERY_EVOLUTION_ERROR.UNNAMED_STREAMING_SOURCES_WITH_ENFORCEMENT",
        parameters = Map(
          "sourceInfo" -> "(?s).*Leaf position 0.*Leaf position 1.*Leaf position 2.*"),
        matchPVals = true
      )
    }
  }

  test("mixed UserProvided and FlowAssigned names pass enforcement") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val userNamed = NamedStreamingRelation(createStreamingRelationV2(), UserProvided("user_src"))
      val flowNamed = NamedStreamingRelation(createStreamingRelationV2(), FlowAssigned("flow_src"))
      val streamingPlan = Union(Seq(userNamed, flowNamed))

      // Should not throw - both are explicitly named
      val result = NameStreamingSources.apply(streamingPlan)
      assert(result != null)
    }
  }

  test("nested unions with all named sources pass enforcement") {
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "true") {
      val source1 = NamedStreamingRelation(createStreamingRelationV2(), UserProvided("source1"))
      val source2 = NamedStreamingRelation(createStreamingRelationV2(), UserProvided("source2"))
      val source3 = NamedStreamingRelation(createStreamingRelationV2(), UserProvided("source3"))

      val innerUnion = Union(Seq(source1, source2))
      val outerUnion = Union(Seq(innerUnion, source3))

      // Should not throw
      val result = NameStreamingSources.apply(outerUnion)
      assert(result != null)
    }
  }

  test("deeply nested streaming relation with Unassigned is unwrapped") {
    val streamingPlan = createStreamingRelation()
    val wrapped = NamedStreamingRelation(streamingPlan, Unassigned)
    val projected = Project(wrapped.output, wrapped)

    val result = NameStreamingSources.apply(projected)

    // The NamedStreamingRelation should be unwrapped
    val hasNamedRelation = result.collect {
      case _: NamedStreamingRelation => true
    }.nonEmpty
    assert(!hasNamedRelation, "NamedStreamingRelation should be unwrapped")
  }

  test("batch plan with streaming subquery is processed") {
    // A batch plan containing a streaming relation should still be processed
    val streamingSource = NamedStreamingRelation(createStreamingRelation(), Unassigned)
    val batchOuter = Project(streamingSource.output, streamingSource)

    // The plan is streaming because it contains a streaming relation
    assert(batchOuter.isStreaming)

    val result = NameStreamingSources.apply(batchOuter)

    // Should unwrap the NamedStreamingRelation
    val hasNamedRelation = result.collect {
      case _: NamedStreamingRelation => true
    }.nonEmpty
    assert(!hasNamedRelation)
  }

  // ===================================
  // Tests for config disabled behavior
  // ===================================

  test("config disabled - unwraps Unassigned NamedStreamingRelation") {
    withSQLConf(
      SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "false"
    ) {
      val streamingV2 = createStreamingRelationV2()
      val wrapped = NamedStreamingRelation(streamingV2, Unassigned)

      val result = NameStreamingSources.apply(wrapped)

      // Should unwrap without error when name is Unassigned
      result match {
        case s: StreamingRelationV2 =>
          assert(s.sourceIdentifyingName == Unassigned)
        case other =>
          fail(s"Expected StreamingRelationV2 but got ${other.getClass.getSimpleName}")
      }
    }
  }

  test("config disabled - UserProvided name enables source naming") {
    withSQLConf(
      SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "false"
    ) {
      val streamingV2 = createStreamingRelationV2()
      val wrapped = NamedStreamingRelation(streamingV2, UserProvided("my_source"))

      NameStreamingSources.apply(wrapped) match {
        case s: StreamingRelationV2 =>
          assert(s.sourceIdentifyingName == UserProvided("my_source"))
        case other =>
          fail(s"Expected StreamingRelationV2 but got ${other.getClass.getSimpleName}")
      }
    }
  }

  test("config disabled - mixed wrapper names defer enforcement to query startup") {
    withSQLConf(
      SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "false"
    ) {
      val namedSource = NamedStreamingRelation(createStreamingRelationV2(), UserProvided("named"))
      val unnamedSource = NamedStreamingRelation(createStreamingRelationV2(), Unassigned)
      val streamingPlan = Union(Seq(namedSource, unnamedSource))

      val result = NameStreamingSources(streamingPlan)
      assert(StreamingSourceIdentifyingName.collectSources(result).map(_._2) ===
        Seq(UserProvided("named"), Unassigned))
      assert(!result.containsPattern(
        org.apache.spark.sql.catalyst.trees.TreePattern.NAMED_STREAMING_RELATION))
    }
  }

  test("config disabled - already attached names defer enforcement to query startup") {
    withSQLConf(
      SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "false"
    ) {
      // The named source was analyzed on its own, so it carries its name without a wrapper.
      val namedSource = createStreamingRelationV2(UserProvided("named"))
      val unnamedSource = NamedStreamingRelation(createStreamingRelation(), Unassigned)
      val streamingPlan = Union(Seq(namedSource, unnamedSource))

      val result = NameStreamingSources.apply(streamingPlan)
      assert(result.children.head == namedSource)
      assert(result.children(1) == unnamedSource.child)
    }
  }

  gridTest("a name left on a child that cannot carry it fails analysis with a user error")(
      Seq(false, true)) { enabled =>
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> enabled.toString) {
      Seq(
        createStreamingRelation() -> "LocalRelation",
        Union(Seq(createStreamingRelationV2(), createStreamingRelationV2())) -> "Union")
        .foreach { case (child, sourceType) =>
          val plan = NamedStreamingRelation(child, UserProvided("events"))
          // The rule keeps the wrapper, since a later iteration could still resolve below it.
          val result = NameStreamingSources(plan)
          assert(result.fastEquals(plan))
          checkError(
            exception = intercept[AnalysisException] {
              SimpleAnalyzer.checkAnalysis(result)
            },
            condition = "STREAMING_QUERY_EVOLUTION_ERROR.UNSUPPORTED_SOURCE_NAMING",
            parameters = Map("sourceName" -> "events", "sourceType" -> sourceType))
        }
    }
  }

  gridTest("plans without naming wrappers are returned unchanged")(Seq(false, true)) { enabled =>
    withSQLConf(SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> enabled.toString) {
      val source = createStreamingRelationV2(UserProvided("events"))
      val plan = Project(source.output, source)
      assert(NameStreamingSources(plan) eq plan)
    }
  }

  test("config disabled - throws error for FlowAssigned name") {
    withSQLConf(
      SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "false"
    ) {
      val streamingV2 = createStreamingRelationV2()
      val wrapped = NamedStreamingRelation(streamingV2, FlowAssigned("flow_source"))

      checkError(
        exception = intercept[AnalysisException] {
          NameStreamingSources.apply(wrapped)
        },
        condition = "STREAMING_QUERY_EVOLUTION_ERROR.SOURCE_NAMING_NOT_SUPPORTED",
        parameters = Map("name" -> "flow_source"))
    }
  }

  test("config disabled - no enforcement error even with unnamed sources") {
    withSQLConf(
      SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "false"
    ) {
      val source = NamedStreamingRelation(createStreamingRelation(), Unassigned)
      val streamingPlan = Project(source.output, source)

      // Should NOT throw - feature is disabled so enforcement is skipped
      val result = NameStreamingSources.apply(streamingPlan)
      assert(!result.isInstanceOf[NamedStreamingRelation])
    }
  }

  test("config disabled - unwraps all Unassigned NamedStreamingRelation nodes") {
    withSQLConf(
      SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "false"
    ) {
      val source1 = NamedStreamingRelation(createStreamingRelation(), Unassigned)
      val source2 = NamedStreamingRelation(createStreamingRelation(), Unassigned)
      val streamingPlan = Union(Seq(source1, source2))

      val result = NameStreamingSources.apply(streamingPlan)

      // All NamedStreamingRelation nodes should be unwrapped
      val hasNamedRelation = result.collect {
        case _: NamedStreamingRelation => true
      }.nonEmpty
      assert(!hasNamedRelation, "All NamedStreamingRelation nodes should be unwrapped")
    }
  }

  // ===================================
  // Tests for collecting source names
  // ===================================

  test("collectSources returns wrapped and already named sources in plan order") {
    val wrapped = createStreamingRelationV2()
    val named = createStreamingRelationV2(UserProvided("named"))
    val unnamed = createStreamingRelationV2()
    // A wrapper's own name wins; its child is not collected again.
    val plan = Union(Seq(
      NamedStreamingRelation(wrapped, UserProvided("wrapped")),
      Project(named.output, named),
      unnamed))

    assert(StreamingSourceIdentifyingName.collectSources(plan) === Seq(
      wrapped -> UserProvided("wrapped"),
      named -> UserProvided("named"),
      unnamed -> Unassigned))
  }

  test("collectSources ignores leaves that cannot carry a source name") {
    val plan = Union(Seq(createStreamingRelation(), createBatchRelation()))

    assert(StreamingSourceIdentifyingName.collectSources(plan).isEmpty)
  }
}
