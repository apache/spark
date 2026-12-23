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

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.catalyst.optimizer.ReplaceExpressions
import org.apache.spark.sql.catalyst.plans.NormalizePlan
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, Project}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Validates [[DelegateExpression]] transparency (eval + codegen, via `checkEvaluation` which runs
 * both paths), how `ReplaceExpressions` builds one from a [[DelegateReplaceable]], and the
 * `spark.sql.optimizer.delegateExpression.enabled` flag that turns delegates off.
 */
class DelegateExpressionSuite extends SparkFunSuite with ExpressionEvalHelper {

  // ---- transparency: the forwarded behaviors delegate to `definition` ----

  test("delegates eval and codegen to its definition (foldable)") {
    val expr = DelegateExpression("inc", Seq(Literal(10)), Add(Literal(10), Literal(1)))
    checkEvaluation(expr, 11)
  }

  test("delegates eval and codegen with a non-foldable input") {
    val ref = BoundReference(0, IntegerType, nullable = true)
    val expr = DelegateExpression("inc", Seq(ref), Add(ref, Literal(1)))
    checkEvaluation(expr, 11, InternalRow(10))
    checkEvaluation(expr, null, InternalRow(null))
  }

  test("delegates type/nullability/foldability/determinism and canonicalizes to its definition") {
    val ref = BoundReference(0, IntegerType, nullable = true)
    val expr = DelegateExpression("inc", Seq(ref), Add(ref, Literal(1)))
    assert(expr.dataType == IntegerType)
    assert(expr.nullable)
    assert(!expr.foldable)
    assert(expr.deterministic)
    assert(expr.canonicalized == Add(ref, Literal(1)).canonicalized)
    assert(DelegateExpression("inc", Seq(Literal(10)), Add(Literal(10), Literal(1))).foldable)
  }

  test("nullIntolerant is delegated to the definition") {
    // An Invoke with the default propagateNull = true is null-intolerant; a bare Literal is not.
    val invoke = Invoke(Literal("x"), "toString", StringType)
    assert(invoke.nullIntolerant)
    assert(DelegateExpression("f", Seq(Literal("x")), invoke).nullIntolerant,
      "the wrapper should report its null-intolerant definition's null-intolerance")
    assert(!DelegateExpression("g", Seq(Literal(1)), Literal(1)).nullIntolerant)
  }

  test("a delegate can be evaluated unconditionally exactly when its definition can") {
    // The wrapper declares itself total, so the check, which walks the tree node by node, judges
    // the definition under it, as it judges the bare definition.
    val nonNullable = AttributeReference("s", StringType, nullable = false)()
    val nullable = AttributeReference("t", StringType)()
    val total = Substring(nonNullable, Literal(-2), Literal(Int.MaxValue))
    val conditional = If(IsNull(nullable), Literal(null, StringType),
      Substring(nullable, Literal(-2), Literal(Int.MaxValue)))
    val invoke = Invoke(Literal("x"), "toString", StringType)
    Seq(total -> true, conditional -> false, invoke -> false).foreach {
      case (definition, expected) =>
        assert(ExprUtils.canEvaluateUnconditionally(definition) == expected, definition)
        val delegate = DelegateExpression("f", Seq(nonNullable, Literal(2)), definition)
        assert(ExprUtils.canEvaluateUnconditionally(delegate) == expected, delegate)
        assert(ExprUtils.canEvaluateUnconditionally(EqualTo(delegate, Literal("01"))) == expected)
    }
  }

  // ---- definition is a real child (the safety property the whole design rests on) ----

  test("transform reaches into the definition and withNewChildren replaces it") {
    val ref = BoundReference(0, IntegerType, nullable = true)
    val expr = DelegateExpression("inc", Seq(ref), Add(ref, Literal(1)))
    // tree traversal descends into `definition`
    val bumped = expr.transform { case Literal(1, IntegerType) => Literal(2) }
    assert(bumped == DelegateExpression("inc", Seq(ref), Add(ref, Literal(2))))
    // withNewChildren swaps the single child, which is the definition
    val replaced = expr.withNewChildren(Seq(Literal(99))).asInstanceOf[DelegateExpression]
    assert(replaced.definition == Literal(99))
    assert(replaced.inputs == Seq(ref)) // inputs are metadata, untouched
  }

  test("references come from the definition, not from inputs") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    // `b` appears only as display metadata; the real child references `a`
    val expr = DelegateExpression("f", Seq(b), Add(a, Literal(1)))
    assert(expr.references == AttributeSet(a))
  }

  test("sql and prettyName reflect the high-level call") {
    val expr = DelegateExpression("myfunc", Seq(Literal(1), Literal("x")), Literal(0))
    assert(expr.prettyName == "myfunc")
    assert(expr.sql == "myfunc(1, 'x')")
  }

  // ---- DelegateReplaceable: built by ReplaceExpressions ----

  private val str = AttributeReference("s", StringType)()

  test("ReplaceExpressions replaces a DelegateReplaceable with a delegate over its definition") {
    withSQLConf(SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> "true") {
      val right = Right(str, Literal(2))
      right.replacement match {
        case DelegateExpression("right", inputs, definition) =>
          assert(inputs == right.children)
          assert(definition == right.definition)
        case other => fail(s"expected a right() delegate, got $other")
      }
      // The definition is a child, so a function in an argument is replaced inside it. The inputs
      // are display-only and keep the call as written.
      val inner = Right(str, Literal(3))
      val replaced = ReplaceExpressions.replace(Right(inner, Literal(1)))
      val outer = replaced.asInstanceOf[DelegateExpression]
      assert(outer.inputs == Seq(inner, Literal(1)))
      assert(!outer.definition.exists(_.isInstanceOf[RuntimeReplaceable]), outer.definition)
      assert(outer.definition.exists {
        case d: DelegateExpression => d.name == "right" && d.inputs == inner.children
        case _ => false
      }, outer.definition)
      assert(outer.sql == "right(right(s, 3), 1)")
    }
  }

  test("with delegates disabled, a DelegateReplaceable is replaced by its bare definition") {
    withSQLConf(SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> "false") {
      val right = Right(Right(str, Literal(3)), Literal(1))
      assert(right.replacement == right.definition)
      assert(!ReplaceExpressions.replace(right).exists(_.isInstanceOf[DelegateExpression]))
    }
  }

  test("a DelegateReplaceable has its definition's type, nullability and canonical form") {
    Seq("true", "false").foreach { enabled =>
      withSQLConf(SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> enabled) {
        val right = Right(str, Literal(2))
        assert(right.dataType == right.definition.dataType)
        assert(right.nullable == right.definition.nullable)
        assert(right.canonicalized == right.definition.canonicalized)
        assert(right.replacement.canonicalized == right.definition.canonicalized)
      }
    }
  }

  test("a constant DelegateReplaceable evaluates and folds like its definition either way") {
    Seq("true", "false").foreach { enabled =>
      withSQLConf(SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> enabled) {
        val right = Right(Literal("abcd"), Literal(2))
        // As any RuntimeReplaceable, it evaluates through its replacement during analysis ...
        assert(right.eval() == UTF8String.fromString("cd"))
        // ... and its replacement folds, wrapped or not.
        val replaced = ReplaceExpressions.replace(right)
        assert(replaced.foldable)
        checkEvaluation(replaced, "cd")
      }
    }
  }

  // ---- MultiGetJsonObject: the optimizer-constructed delegate ----

  test("MultiGetJsonObject builds a typed delegate over an Invoke and round-trips paths") {
    withSQLConf(SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> "true") {
      val e = MultiGetJsonObject(Literal("{}"), Seq("$.a", "$.b")).asInstanceOf[DelegateExpression]
      assert(e.name == "multi_get_json_object")
      assert(e.definition.isInstanceOf[Invoke])
      assert(e.dataType == StructType(Seq(
        StructField("_0", StringType), StructField("_1", StringType))))
      assert(MultiGetJsonObject.unapply(e).map(_._2).contains(Seq("$.a", "$.b")))
      assert(MultiGetJsonObject.isInstance(e))
      assert(MultiGetJsonObject.pathsOf(e) == Seq("$.a", "$.b"))
    }
  }

  test("MultiGetJsonObject recovers the json its evaluator call reads, not its display input") {
    withSQLConf(SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> "true") {
      val json = AttributeReference("json", StringType)()
      val replacement = AttributeReference("other", StringType)()
      val e = MultiGetJsonObject(json, Seq("$.b", "$.a"))
      // A rule that remaps the attribute rewrites the definition, a child, but not the inputs.
      val rewritten = e.transform { case a: AttributeReference if a == json => replacement }
      assert(rewritten.asInstanceOf[DelegateExpression].inputs.head == json, rewritten)
      assert(MultiGetJsonObject.unapply(rewritten) == Some((replacement, Seq("$.b", "$.a"))))
      assert(MultiGetJsonObject.pathsOf(rewritten) == Seq("$.b", "$.a"))
    }
  }

  test("MultiGetJsonObject matches a delegate whose display inputs were cleared") {
    withSQLConf(SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> "true") {
      val json = AttributeReference("json", StringType)()
      val plan = Project(
        Seq(Alias(MultiGetJsonObject(json, Seq("$.a", "$.b")), "s")()), LocalRelation(json))
      // NormalizePlan clears a delegate's display-only inputs before it compares plans.
      val delegates = NormalizePlan.normalizeExpressions(plan).expressions.flatMap(_.collect {
        case d: DelegateExpression => d
      })
      assert(delegates.map(_.inputs) == Seq(Nil), delegates)
      assert(delegates.map(MultiGetJsonObject.unapply(_)) ==
        Seq(Some((json, Seq("$.a", "$.b")))))
      // A delegate of that name over another definition does not match.
      val other = DelegateExpression(MultiGetJsonObject.name, Seq(json, Literal("$.a")), json)
      assert(MultiGetJsonObject.unapply(other).isEmpty)
      assert(!MultiGetJsonObject.isInstance(other))
    }
  }

  test("with delegates disabled, MultiGetJsonObject is its bare Invoke") {
    withSQLConf(SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> "false") {
      val e = MultiGetJsonObject(Literal("""{"a":1,"b":2}"""), Seq("$.a", "$.b"))
      assert(e.isInstanceOf[Invoke], e)
      assert(MultiGetJsonObject.unapply(e).isEmpty)
      assert(!MultiGetJsonObject.isInstance(e))
      val row = e.eval(null).asInstanceOf[InternalRow]
      assert(row.getUTF8String(0) == UTF8String.fromString("1"))
      assert(row.getUTF8String(1) == UTF8String.fromString("2"))
    }
  }

  test("MultiGetJsonObject evaluates by delegating through the Invoke") {
    val e = MultiGetJsonObject(Literal("""{"a":1,"b":2}"""), Seq("$.a", "$.b"))
    val row = e.eval(null).asInstanceOf[InternalRow]
    assert(row.getUTF8String(0) == UTF8String.fromString("1"))
    assert(row.getUTF8String(1) == UTF8String.fromString("2"))
  }
}
