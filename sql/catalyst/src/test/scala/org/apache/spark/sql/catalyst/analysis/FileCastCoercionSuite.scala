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
import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow}
import org.apache.spark.sql.catalyst.expressions.{Alias, ArrayTransform, AttributeReference, Cast, CreateNamedStruct, EvalMode, Expression, FileTypeCastUtils, GenericInternalRow, GreaterThan, If, KeepWithInPlace, LambdaFunction, LeafExpression, Literal, NamedLambdaVariable, Rand, TransformValues, With}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent
import org.apache.spark.sql.catalyst.optimizer.RewriteWithExpression
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, OneRowRelation, Project}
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

  test("nested FILE casts rewrite arrays, structs and map values") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      val array = AttributeReference("a", ArrayType(FileType.external))()
      val struct = AttributeReference("s", new StructType().add("x", FileType.external))()
      val map = AttributeReference("m", MapType(StringType, FileType.external))()
      Seq(array -> classOf[ArrayTransform], struct -> classOf[KeepWithInPlace],
        map -> classOf[TransformValues]).foreach { case (attr, expected) =>
        Seq(EvalMode.ANSI, EvalMode.LEGACY, EvalMode.TRY).foreach { mode =>
          val cast = FileCastCoercion(userCast(attr, StringType, mode)).asInstanceOf[Cast]
          assert(expected.isInstance(cast.child))
          val loads = cast.collect { case l: LoadFileContent => l }
          assert(loads.size === 1)
          assert(loads.head.failOnError === (mode != EvalMode.TRY))
          val analyzed = getAnalyzer.execute(
            Project(Seq(UnresolvedAlias(userCast(attr, StringType, mode))), LocalRelation(attr)))
          assert(analyzed.output.map(_.name) === Seq(attr.name))
        }
      }
      val nonNullArray = AttributeReference("nn", ArrayType(FileType.external, false))()
      val arrayCast = FileCastCoercion(userCast(nonNullArray, ArrayType(BinaryType)))
        .asInstanceOf[Cast]
      assert(arrayCast.child.dataType === ArrayType(BinaryType, containsNull = true))
      val nonNullMap = AttributeReference("nm", MapType(StringType, FileType.external, false))()
      val mapCast = FileCastCoercion(userCast(nonNullMap, MapType(StringType, BinaryType)))
        .asInstanceOf[Cast]
      assert(mapCast.child.dataType === MapType(StringType, BinaryType, valueContainsNull = true))
      val unsupported = userCast(array, ArrayType(IntegerType))
      assert(FileCastCoercion(unsupported) eq unsupported)
      val implicitCast = Cast(array, ArrayType(StringType))
      assert(FileCastCoercion(implicitCast) eq implicitCast)
      Seq(unsupported, implicitCast).foreach { cast =>
        val analyzer = getAnalyzer
        val error = intercept[AnalysisException] {
          analyzer.checkAnalysis(analyzer.execute(project(cast, array)))
        }
        assert(error.getCondition === "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
      }
      Seq(Cast.RECOLORED_USER_CAST, Cast.FUNCTION_CAST).foreach { tag =>
        val cast = Cast(array, StringType)
        cast.setTagValue(tag, ())
        assert(FileCastCoercion(cast).asInstanceOf[Cast].child.isInstanceOf[ArrayTransform])
      }
      val mismatched = userCast(struct, new StructType().add("x", StringType).add("y", LongType))
      assert(FileCastCoercion(mismatched) eq mismatched)
    }
  }

  test("a nondeterministic struct child is evaluated once") {
    case class CountingStruct() extends LeafExpression with CodegenFallback {
      var count = 0
      override lazy val deterministic: Boolean = false
      override def nullable: Boolean = false
      override def dataType: DataType = new StructType()
        .add("f", FileType.external).add("i", IntegerType)
      override def eval(input: InternalRow): Any = {
        count += 1
        new GenericInternalRow(Array[Any](null, count))
      }
    }
    val source = CountingStruct()
    val target = new StructType().add("f", StringType).add("i", IntegerType)
    val rewritten = FileTypeCastUtils.rewriteFiles(source, target, failOnError = true).get
    val result = rewritten.eval(InternalRow.empty).asInstanceOf[InternalRow]
    assert(result.isNullAt(0))
    assert(result.getInt(1) === 1)
    assert(source.count === 1)
    val plan = Project(Seq(Alias(rewritten, "s")()), OneRowRelation())
    val optimized = RewriteWithExpression(plan).asInstanceOf[Project]
    val second = optimized.projectList.head.eval(InternalRow.empty).asInstanceOf[InternalRow]
    assert(second.getInt(1) === 2)
    assert(source.count === 2)
    assert(FileTypeCastUtils.rewriteFiles(source, source.dataType, failOnError = true).isEmpty)
  }

  test("the struct rewrite keeps the nullability that the source declares") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      val fileAndInt = new StructType().add("f", FileType.external).add("n", IntegerType, false)
      val stringAndInt = new StructType().add("f", StringType).add("n", IntegerType, false)
      // A nullable source keeps its NOT NULL field NOT NULL, under the null check.
      val nullable = AttributeReference("s", fileAndInt, nullable = true)()
      val nullableCast = FileCastCoercion(userCast(nullable, stringAndInt)).asInstanceOf[Cast]
      assert(nullableCast.child.dataType === new StructType()
        .add("f", BinaryType).add("n", IntegerType, false))
      assert(nullableCast.child.nullable)
      assert(nullableCast.checkInputDataTypes().isSuccess)
      // A source that cannot be NULL gets no null check, so the struct cannot be NULL either.
      val nonNull = AttributeReference("s", fileAndInt, nullable = false)()
      val nonNullCast = FileCastCoercion(userCast(nonNull, stringAndInt)).asInstanceOf[Cast]
      assert(!nonNullCast.child.nullable)
      assert(nonNullCast.collectFirst { case i: If => i }.isEmpty)
      // So a non-null element and a NOT NULL nested struct stay so.
      val array = AttributeReference("a", ArrayType(fileAndInt, containsNull = false))()
      val arrayCast = FileCastCoercion(userCast(array, ArrayType(stringAndInt, false)))
        .asInstanceOf[Cast]
      assert(arrayCast.child.dataType === ArrayType(new StructType()
        .add("f", BinaryType).add("n", IntegerType, false), containsNull = false))
      assert(arrayCast.checkInputDataTypes().isSuccess)
      val nested = AttributeReference("s",
        new StructType().add("a", fileAndInt, nullable = false), nullable = true)()
      val nestedCast = FileCastCoercion(
        userCast(nested, new StructType().add("a", stringAndInt, nullable = false)))
        .asInstanceOf[Cast]
      assert(nestedCast.checkInputDataTypes().isSuccess)
      // The read itself is always nullable, so a NOT NULL target for it stays rejected.
      val notNullRead = userCast(nonNull,
        new StructType().add("f", StringType, false).add("n", IntegerType, false))
      assert(FileCastCoercion(notNullRead) eq notNullRead)
    }
  }

  test("a rewritten cast that still fails its type check is left as written") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      val twoFiles = new StructType().add("a", FileType.external).add("b", FileType.external)
      val struct = AttributeReference("s", twoFiles)()
      val target = new StructType().add("a", StringType).add("b", IntegerType)
      Seq[(AttributeReference, DataType)](
        struct -> target,
        AttributeReference("as", ArrayType(twoFiles))() -> ArrayType(target),
        AttributeReference("ms", MapType(StringType, twoFiles))() -> MapType(StringType, target)
      ).foreach { case (attr, to) =>
        val cast = userCast(attr, to)
        assert(FileCastCoercion(cast) eq cast)
        assertAnalysisErrorCondition(
          project(cast, attr),
          "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
          Map(
            "sqlExpr" -> s"\"${attr.name}\"",
            "srcType" -> s"\"${attr.dataType.sql}\"",
            "targetType" -> s"\"${to.sql}\""))
      }
    }
  }

  test("the struct rewrite keeps its With in place when a rule rebuilds the With") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      val files = AttributeReference("fs", ArrayType(FileType.external))()
      val x = NamedLambdaVariable("x", FileType.external, nullable = true)
      // A nondeterministic source that reads the lambda variable, so that the main path of the
      // With rewrite could only inline it, once at the null check and once at the field read.
      val struct = CreateNamedStruct(Seq(Literal("f"), x))
      val source = If(GreaterThan(Rand(Literal(0L)), Literal(0.5)),
        struct, Literal(null, struct.dataType))
      val rewritten = FileTypeCastUtils.rewriteFiles(
        source, new StructType().add("f", StringType), failOnError = true).get
      // Build a fresh With outside a tree transform, which does not copy the old node's tags.
      val withExpr = rewritten.asInstanceOf[KeepWithInPlace].child.asInstanceOf[With]
      val rebuilt = KeepWithInPlace(With(withExpr.child, withExpr.defs))
      val plan = Project(
        Seq(Alias(ArrayTransform(files, LambdaFunction(rebuilt, Seq(x))), "c")()),
        LocalRelation(files))
      val optimized = RewriteWithExpression(plan)
      val withs = optimized.expressions.flatMap(_.collect { case w: With => w })
      assert(withs.size === 1)
      assert(withs.head.defs.map(_.child) === Seq(source))
      assert(optimized.expressions.exists(_.exists(_.isInstanceOf[KeepWithInPlace])))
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
