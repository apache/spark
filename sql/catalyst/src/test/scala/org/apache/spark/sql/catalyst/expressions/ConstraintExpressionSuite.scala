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
package org.apache.spark.sql.catalyst.expressions

import org.apache.spark.{SparkFunSuite, SparkRuntimeException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{StoredExpressionFunctions, UnresolvedFunction}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenContext
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.IntegerType

class ConstraintExpressionSuite extends SparkFunSuite with ExpressionEvalHelper {
  private val boundRef = BoundReference(0, IntegerType, nullable = true)
  private val expr =
    CheckInvariant(GreaterThan(boundRef, Literal(0)), Seq(("a", boundRef)), "c1", "a > 0")

  def expectedMessage(value: String): String =
    s"""|[CHECK_CONSTRAINT_VIOLATION] CHECK constraint c1 a > 0 violated by row with values:
        | - a : $value
        | SQLSTATE: 23001""".stripMargin

  test("CheckInvariant: returns true if column 'a' > 0") {
    checkEvaluation(expr, true, InternalRow(1))
  }

  test("CheckInvariant: return true if column 'a' is null") {
    checkEvaluation(expr, true, InternalRow(null))
  }

  test("CheckInvariant: throws exception if column 'a' <= 0") {
    checkExceptionInExpression[SparkRuntimeException](
      expr, InternalRow(-1), expectedMessage("-1"))
  }

  test("SPARK-60764: CheckInvariant: the texts are not embedded in the generated code") {
    val ctx = new CodegenContext
    val code = CheckInvariant(
      GreaterThan(boundRef, Literal(0)),
      Seq(("column_text", boundRef)),
      "name_text",
      "predicate_text").genCode(ctx).code.toString
    Seq("column_text", "name_text", "predicate_text").foreach { text =>
      assert(!code.contains(text))
      assert(ctx.references.contains(text))
    }
  }

  test("SPARK-60764: CheckInvariant: double quote, newline and backslash in the texts") {
    Seq("a\"b", "a\nb", "a\\b", "a\\qb").foreach { text =>
      val invariant =
        CheckInvariant(GreaterThan(boundRef, Literal(0)), Seq((text, boundRef)), text, text)
      checkEvaluation(invariant, true, InternalRow(1))
      checkExceptionInExpression[SparkRuntimeException](
        invariant,
        InternalRow(-1),
        s"[CHECK_CONSTRAINT_VIOLATION] CHECK constraint $text $text violated by row with values:" +
          s"\n - $text : -1\n SQLSTATE: 23001")
    }
  }

  test("SPARK-63165: qualification of FILE functions in stored expressions") {
    Seq("to_file", "try_to_file", "create_file", "copy_file", "try_copy_file").foreach { name =>
      Seq("true", "false").foreach { enabled =>
        withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> enabled) {
          val expr = CatalystSqlParser.parseExpression(s"$name(path)")
          val names = StoredExpressionFunctions.qualifyBuiltinFunctions(expr)
            .collect { case f: UnresolvedFunction => f.nameParts }
          val expected = if (enabled == "true") Seq("system", "builtin", name) else Seq(name)
          assert(names == Seq(expected))
        }
      }
    }
  }

  test("SPARK-62157: qualification of OBJECT constructors in stored expressions") {
    def functionNames(text: String): Seq[Seq[String]] =
      StoredExpressionFunctions.qualifyBuiltinFunctions(CatalystSqlParser.parseExpression(text))
        .collect { case f: UnresolvedFunction => f.nameParts }

    val builtin = Seq("system", "builtin")
    Seq("true" -> builtin, "false" -> Nil).foreach { case (enabled, qualifier) =>
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> enabled) {
        assert(functionNames("object('a', c)") == Seq(qualifier :+ "object"))
        assert(functionNames("object(c AS a)") == Seq(builtin :+ "object"))
        assert(functionNames("object_append(o, 'k', c)") == Seq(qualifier :+ "object_append"))
        assert(functionNames("object_delete(o, 'k')") == Seq(qualifier :+ "object_delete"))
      }
    }
  }
}
