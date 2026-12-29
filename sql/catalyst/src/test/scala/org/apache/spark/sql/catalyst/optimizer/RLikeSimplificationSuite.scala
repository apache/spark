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

package org.apache.spark.sql.catalyst.optimizer

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, CharType, StringType, VarcharType}
import org.apache.spark.unsafe.types.UTF8String

class RLikeSimplificationSuite extends PlanTest with ExpressionEvalHelper {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches = Batch("RLike Simplification", Once, RLikeSimplification) :: Nil
  }

  private val testRelation = LocalRelation($"a".string)
  private val input = testRelation.output.head

  private def withRuleEnabled[T](f: => T): T = {
    withSQLConf(SQLConf.RLIKE_SIMPLIFICATION_ENABLED.key -> "true")(f)
  }

  private def checkSimplified(pattern: String, expected: Expression): Unit = withRuleEnabled {
    val original = testRelation.where(RLike(input, Literal(pattern))).analyze
    val correctAnswer = testRelation.where(expected).analyze
    comparePlans(Optimize.execute(original), correctAnswer)
  }

  private def checkNotSimplified(pattern: String): Unit = withRuleEnabled {
    val original = testRelation.where(RLike(input, Literal(pattern))).analyze
    comparePlans(Optimize.execute(original), original)
  }

  private def checkConstrainedInputSimplification(
      dataType: StringType,
      pattern: String,
      expected: Boolean): Unit = {
    val relation = LocalRelation(AttributeReference("a", dataType)())
    val rlike = RLike(relation.output.head, Literal(pattern))
    val optimized = Optimize.execute(relation.where(rlike).analyze)
    val contains = optimized.asInstanceOf[Filter].condition.asInstanceOf[Contains]
    val row = InternalRow(UTF8String.fromString("a1 "))
    val expectedResult = BindReferences.bindReference(rlike, relation.output).eval(row)
    val actualResult = BindReferences.bindReference(contains, relation.output).eval(row)

    assert(expectedResult === expected)
    assert(actualResult === expectedResult)
    assert(contains.right.dataType === StringType)
  }

  test("RLike simplification is disabled by default") {
    assert(!conf.getConf(SQLConf.RLIKE_SIMPLIFICATION_ENABLED))

    def checkDisabled(): Unit = {
      val alternation = testRelation.where(RLike(input, Literal("foo|bar"))).analyze
      comparePlans(Optimize.execute(alternation), alternation)

      val nullPattern = testRelation.where(RLike(input, Literal(null, StringType))).analyze
      comparePlans(Optimize.execute(nullPattern), nullPattern)
    }

    checkDisabled()
    withSQLConf(SQLConf.RLIKE_SIMPLIFICATION_ENABLED.key -> "false") {
      checkDisabled()
    }
  }

  test("regex cost estimate versions below 2 keep RLike") {
    val expected = Or(Contains(input, Literal("foo")), Contains(input, Literal("bar")))
    Seq("0", "1").foreach { version =>
      withSQLConf(SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> version) {
        checkNotSimplified("foo|bar")
      }
    }
    withSQLConf(SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> "2") {
      checkSimplified("foo|bar", expected)
    }
  }

  test("simplify a literal and redundant dot-star wrappers") {
    Seq("foo", ".*foo", "foo.*", ".*foo.*", "(.*foo.*)", "((foo))").foreach { pattern =>
      checkSimplified(pattern, Contains(input, Literal("foo")))
    }
  }

  test("simplify literal alternatives into balanced Contains predicates") {
    checkSimplified(
      ".*(foo|bar).*",
      Or(Contains(input, Literal("foo")), Contains(input, Literal("bar"))))
    checkSimplified(
      "(foo|bar|baz)",
      Or(
        Or(Contains(input, Literal("foo")), Contains(input, Literal("bar"))),
        Contains(input, Literal("baz"))))
    checkSimplified(
      "(foo|bar|baz|qux)",
      Or(
        Or(Contains(input, Literal("foo")), Contains(input, Literal("bar"))),
        Or(Contains(input, Literal("baz")), Contains(input, Literal("qux")))))
  }

  test("simplify a leading or trailing dot-star on one alternative") {
    val expected = Or(Contains(input, Literal("foo")), Contains(input, Literal("bar")))
    Seq("foo|bar.*", ".*foo|bar", "foo.*|bar", "foo.*|bar.*").foreach { pattern =>
      checkSimplified(pattern, expected)
    }
  }

  // scalastyle:off nonascii
  test("simplify multibyte literal alternatives") {
    checkSimplified(
      "\u03b1|\u03b2",
      Or(Contains(input, Literal("\u03b1")), Contains(input, Literal("\u03b2"))))
  }
  // scalastyle:on nonascii

  // scalastyle:off nonascii
  test("simplify Chinese literal alternatives") {
    // BMP Han characters are single UTF-16 literals. The replacement must agree
    // with RLIKE find() on both the pattern and the input text.
    val simplified = Or(
      Contains(input, Literal("北京")),
      Contains(input, Literal("上海")))
    checkSimplified("北京|上海", simplified)
    checkSimplified(".*(北京|上海).*", simplified)

    val bound = BoundReference(0, StringType, nullable = true)
    val original = RLike(bound, Literal("北京|上海"))
    val rewritten = Or(
      Contains(bound, Literal("北京")),
      Contains(bound, Literal("上海")))
    Seq(
      "北京市",
      "去上海",
      "广州",
      "北京上海",
      "",
      "foo",
      null).foreach { value =>
      val row = create_row(value)
      checkEvaluation(rewritten, original.eval(row), row)
    }
  }
  // scalastyle:on nonascii

  // scalastyle:off nonascii
  test("preserve malformed UTF-8 input and pattern results") {
    // Exercise both an explicit replacement character and a malformed pattern that decodes
    // to it, since the guard must reject either form before raw-byte containment is used.
    val malformed = UTF8String.fromBytes(Array(0xFF.toByte))
    val row = InternalRow(malformed)
    withRuleEnabled {
      Seq(Literal("\uFFFD"), Literal.create(malformed, StringType)).foreach { pattern =>
        val rlike = RLike(input, pattern)
        val original = testRelation.where(rlike).analyze
        val optimized = Optimize.execute(original)
        val rewritten = optimized.asInstanceOf[Filter].condition
        assert(rewritten.isInstanceOf[RLike])
        val expected = BindReferences.bindReference(rlike, testRelation.output).eval(row)
        val actual = BindReferences.bindReference(rewritten, testRelation.output).eval(row)

        assert(expected === true)
        assert(actual === expected)
      }
    }
  }
  // scalastyle:on nonascii

  test("simplify CHAR and VARCHAR with unconstrained pattern literals") {
    withSQLConf(
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      withRuleEnabled {
        Seq[StringType](CharType(3), VarcharType(3)).foreach { dataType =>
          checkConstrainedInputSimplification(dataType, "a", expected = true)
        }
      }
    }
  }

  test("simplify over-length patterns for CHAR and VARCHAR") {
    withSQLConf(
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      withRuleEnabled {
        Seq[StringType](CharType(3), VarcharType(3)).foreach { dataType =>
          checkConstrainedInputSimplification(dataType, "abcd", expected = false)
        }
      }
    }
  }

  test("do not simplify regex metacharacters or anchors") {
    // `a*` and `a?` match every string under find(); `*foo` is invalid.
    // `foo.*bar` still contains `.`, so it does not pin `*` or `?`.
    Seq("[a-z]", "a.b", "a+", "foo.*bar", "a{b,c}", "^foo", "foo$", "^foo$",
      "a*", "a?", "*foo").foreach(checkNotSimplified)
  }

  test("do not simplify escapes, empty alternatives, or inner groups") {
    Seq("\\d", "a\\.b", "\\1", "foo|", "|foo", "", ".*", ".*|foo", "foo|.*|bar",
      "(foo|(bar))", "(foo)(bar)").foreach(checkNotSimplified)
  }

  test("do not simplify one unpaired grouping character") {
    // A paired pattern still fails when only its opener is rejected.
    Seq("a{b", "a}b", "[a", "a]", "(foo", "foo)").foreach(checkNotSimplified)
  }

  test("limit the pattern length") {
    val atLimit = "a" * 4096
    checkSimplified(atLimit, Contains(input, Literal(atLimit)))
    checkNotSimplified("a" * 4097)
  }

  test("limit the number of alternatives") {
    def original(count: Int): LogicalPlan = {
      val pattern = (0 until count).map(i => s"a$i").mkString("|")
      testRelation.where(RLike(input, Literal(pattern))).analyze
    }

    withRuleEnabled {
      val atLimit = Optimize.execute(original(64)).asInstanceOf[Filter].condition
      assert(atLimit.collect { case _: Contains => () }.length == 64)
      assert(atLimit.collect { case _: RLike => () }.isEmpty)

      val aboveLimit = original(65)
      comparePlans(Optimize.execute(aboveLimit), aboveLimit)
    }
  }

  test("do not simplify a non-literal pattern") {
    val relation = LocalRelation($"a".string, $"b".string)
    val original = relation.where(RLike(relation.output.head, relation.output(1))).analyze
    withRuleEnabled {
      comparePlans(Optimize.execute(original), original)
    }
  }

  test("keep a null pattern so a throwing input is still evaluated") {
    val throwingInput = Cast(new RaiseError(Literal("boom")), StringType)
    val original = testRelation.where(RLike(throwingInput, Literal(null, StringType))).analyze
    withRuleEnabled {
      comparePlans(Optimize.execute(original), original)
    }
  }

  test("do not duplicate a nondeterministic input across alternatives") {
    val nondeterministicInput = Cast(Rand(0), StringType)
    val original = testRelation.where(RLike(nondeterministicInput, Literal("foo|bar"))).analyze
    withRuleEnabled {
      comparePlans(Optimize.execute(original), original)
      comparePlans(
        Optimize.execute(testRelation.where(RLike(nondeterministicInput, Literal("foo"))).analyze),
        testRelation.where(Contains(nondeterministicInput, Literal("foo"))).analyze)
    }
  }

  test("do not duplicate a computed input across alternatives in a filter") {
    val computed = GetJsonObject(input, Literal("$.tag"))
    val original = testRelation.where(RLike(computed, Literal("a1|b2"))).analyze
    withRuleEnabled {
      comparePlans(Optimize.execute(original), original)

      val single = testRelation.where(RLike(computed, Literal("a1"))).analyze
      val expected = testRelation.where(Contains(computed, Literal("a1"))).analyze
      comparePlans(Optimize.execute(single), expected)
    }
  }

  test("check the cost of repeated inputs in a lambda body") {
    val relation = LocalRelation(AttributeReference("events", ArrayType(StringType))())
    val element = NamedLambdaVariable("event", StringType, nullable = true)
    val computed = GetJsonObject(element, Literal("$.tag"))
    val predicate = LambdaFunction(RLike(computed, Literal("a1|b2")), Seq(element))
    val original = relation.select(
      ArrayFilter(relation.output.head, predicate).as("events")).analyze
    withRuleEnabled {
      comparePlans(Optimize.execute(original), original)

      val direct = LambdaFunction(RLike(element, Literal("a1|b2")), Seq(element))
      val rewritten = LambdaFunction(
        Or(Contains(element, Literal("a1")), Contains(element, Literal("b2"))),
        Seq(element))
      val expected = relation.select(
        ArrayFilter(relation.output.head, rewritten).as("events")).analyze
      comparePlans(Optimize.execute(relation.select(
        ArrayFilter(relation.output.head, direct).as("events")).analyze), expected)
    }
  }

  test("do not simplify a non-binary collation") {
    val lcase = StringType("UTF8_LCASE")
    val relation = LocalRelation(AttributeReference("a", lcase)())
    val original = relation.where(
      RLike(relation.output.head, Literal.create("i", lcase))).analyze
    withRuleEnabled {
      comparePlans(Optimize.execute(original), original)
    }
  }

  test("keep a null literal pattern for a non-binary collation") {
    val lcase = StringType("UTF8_LCASE")
    val relation = LocalRelation(AttributeReference("a", lcase)())
    val original = relation.where(
      RLike(relation.output.head, Literal.create(null, lcase))).analyze
    withRuleEnabled {
      comparePlans(Optimize.execute(original), original)
    }
  }
}
