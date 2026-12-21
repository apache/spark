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
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, Cast, EvalMode, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/**
 * Tests for [[FileCastCoercion]] in the fixed-point analyzer. The queries that run on both
 * analyzers are in `FileTypeContentSuite`.
 */
class FileCastCoercionSuite extends AnalysisTest {

  private val external = AttributeReference("f", FileType.external)()
  private val unknown = AttributeReference("u", FileType())()

  private def userCast(
      child: Expression,
      to: DataType,
      evalMode: EvalMode.Value = EvalMode.ANSI): Cast = {
    val cast = Cast(child, to, evalMode = evalMode)
    cast.setTagValue(Cast.USER_SPECIFIED_CAST, ())
    cast
  }

  private def project(e: Expression, attr: AttributeReference = external): LogicalPlan =
    Project(Seq(Alias(e, "c")()), LocalRelation(attr))

  private def rewritten(
      attr: AttributeReference,
      to: DataType,
      evalMode: EvalMode.Value,
      failOnError: Boolean): LogicalPlan = {
    project(Cast(LoadFileContent(attr, failOnError), to, Some(conf.sessionLocalTimeZone),
      evalMode), attr)
  }

  test("a cast of a FILE to STRING or BINARY reads the file") {
    Seq(external, unknown).foreach { attr =>
      Seq(StringType, BinaryType).foreach { to =>
        Seq(EvalMode.ANSI, EvalMode.LEGACY, EvalMode.TRY).foreach { mode =>
          checkAnalysis(
            project(userCast(attr, to, mode), attr),
            rewritten(attr, to, mode, failOnError = mode != EvalMode.TRY))
        }
      }
    }
  }

  test("the rewritten cast is still a user specified cast") {
    val analyzed = getAnalyzer.execute(project(userCast(external, StringType)))
    val casts = analyzed.expressions.flatMap(_.collect { case c: Cast => c })
    assert(casts.size === 1)
    assert(casts.head.containsTag(Cast.USER_SPECIFIED_CAST))
    assert(casts.head.child.isInstanceOf[LoadFileContent])
  }

  test("the column of the rewritten cast is named after the FILE column") {
    val analyzed = getAnalyzer.execute(
      Project(Seq(UnresolvedAlias(userCast(external, StringType))), LocalRelation(external)))
    assert(analyzed.output.map(_.name) === Seq("f"))
    val analyzedBinary = getAnalyzer.execute(
      Project(Seq(UnresolvedAlias(userCast(external, BinaryType))), LocalRelation(external)))
    assert(analyzedBinary.output.map(_.name) === Seq("f"))
  }

  test("the type and nullability of the result") {
    val analyzed = getAnalyzer.execute(project(userCast(external, StringType)))
    assert(analyzed.output.map(_.dataType) === Seq(StringType))
    assert(analyzed.output.map(_.nullable) === Seq(true))
  }

  test("a cast that the analyzer inserts does not read the file") {
    val plan = project(Cast(external, StringType, evalMode = EvalMode.ANSI))
    assertAnalysisErrorCondition(
      plan,
      "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
      Map(
        "sqlExpr" -> "\"f\"",
        "srcType" -> "\"FILE EXTERNAL\"",
        "targetType" -> "\"STRING\""))
  }

  test("a FILE does not cast to the other types") {
    Seq[DataType](IntegerType, LongType, BooleanType, DoubleType).foreach { to =>
      val e = intercept[AnalysisException] {
        val analyzer = getAnalyzer
        analyzer.checkAnalysis(analyzer.execute(project(userCast(external, to))))
      }
      assert(e.getCondition.startsWith("DATATYPE_MISMATCH"))
    }
  }

  test("a FILE that is nested in another type keeps failing to cast") {
    val array = AttributeReference("a", ArrayType(FileType.external))()
    val struct = AttributeReference("s", new StructType().add("x", FileType.external))()
    val map = AttributeReference("m", MapType(StringType, FileType.external))()
    Seq(array, struct, map).foreach { attr =>
      val e = intercept[AnalysisException] {
        val analyzer = getAnalyzer
        analyzer.checkAnalysis(analyzer.execute(project(userCast(attr, StringType), attr)))
      }
      assert(e.getCondition === "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
    }
  }

  test("casts of other types are unchanged") {
    val s = AttributeReference("s", StringType)()
    checkAnalysis(
      project(userCast(s, BinaryType), s),
      project(Cast(s, BinaryType, Some(conf.sessionLocalTimeZone), EvalMode.ANSI), s))
  }

  test("the rule does nothing when the FILE type is disabled") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
      val analyzer = getAnalyzer
      val analyzed = analyzer.execute(project(userCast(external, StringType)))
      assert(analyzed.expressions.forall(_.collectFirst {
        case _: LoadFileContent => true
      }.isEmpty))
    }
  }

  test("the rule is defined for the cast of a resolved FILE only") {
    val transform = FileCastCoercionRule.transform
    // Other expressions, a cast of another type and a cast whose child is not resolved yet cost
    // a failed type test, and are left to the other rules.
    assert(!transform.isDefinedAt(Literal(1)))
    assert(!transform.isDefinedAt(AttributeReference("s", StringType)()))
    assert(!transform.isDefinedAt(userCast(AttributeReference("s", StringType)(), BinaryType)))
    assert(!transform.isDefinedAt(userCast(UnresolvedAttribute("f"), StringType)))
    Seq(external, unknown).foreach { attr =>
      Seq(EvalMode.ANSI, EvalMode.LEGACY, EvalMode.TRY).foreach { mode =>
        val cast = userCast(attr, StringType, mode)
        assert(transform.isDefinedAt(cast))
        assert(transform(cast).asInstanceOf[Cast].child.isInstanceOf[LoadFileContent])
      }
    }
  }

  test("type-name functions read a FILE only for STRING and BINARY") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true", SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      Seq("string" -> StringType, "binary" -> BinaryType).foreach { case (name, to) =>
        val cast = FunctionRegistry.builtin.lookupFunction(FunctionIdentifier(name), Seq(external))
          .asInstanceOf[Cast]
        assert(cast.containsTag(Cast.FUNCTION_CAST))
        assert(!cast.containsTag(Cast.USER_SPECIFIED_CAST))
        checkAnalysis(project(cast), rewritten(external, to, EvalMode.ANSI, failOnError = true))
      }
      Seq("boolean", "int", "date").foreach { name =>
        val cast = FunctionRegistry.builtin.lookupFunction(FunctionIdentifier(name), Seq(external))
          .asInstanceOf[Cast]
        assert(cast.containsTag(Cast.FUNCTION_CAST))
        assert(FileCastCoercion(cast) eq cast)
      }
      val s = AttributeReference("s", StringType)()
      val cast = FunctionRegistry.builtin.lookupFunction(FunctionIdentifier("binary"), Seq(s))
      assert(FileCastCoercion(cast) eq cast)
    }
  }

  test("a literal is not touched") {
    val cast = userCast(Literal("a"), BinaryType)
    assert(FileCastCoercion(cast) eq cast)
  }
}
