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

package org.apache.spark.sql

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.SimpleAnalyzer
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.RLikeSimplification
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, LogicalPlan}
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.DataSourceStrategy
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetScan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.{Or => SourcesOr, StringContains}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{CharType, StringType, VarcharType}
import org.apache.spark.unsafe.types.UTF8String

class RLikeSimplificationSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("RLike Simplification", Once, RLikeSimplification) :: Nil
  }

  private val testAttr = AttributeReference("a", StringType)()
  private val testRelation = LocalRelation(testAttr)

  private def analyzed(plan: LogicalPlan): LogicalPlan = {
    val result = SimpleAnalyzer.execute(plan)
    SimpleAnalyzer.checkAnalysis(result)
    result
  }

  private def contains(term: String): Expression =
    Contains(testAttr, Literal.create(term, testAttr.dataType))

  private def isRewritten(expr: Expression): Boolean =
    expr.find(_.isInstanceOf[Contains]).isDefined

  private def filterPlan(condition: Expression): LogicalPlan =
    analyzed(Filter(condition, testRelation))

  private def rlikeFilterPlan(pattern: String): LogicalPlan =
    filterPlan(RLike(testAttr, Literal.create(pattern, StringType)))

  private def evalExpr(expr: Expression, relation: LocalRelation, value: String): Any = {
    val row = InternalRow.fromSeq(Seq(
      if (value == null) null else UTF8String.fromString(value)))
    BindReferences.bindReference(expr, relation.output).eval(row)
  }

  private def evalExprOnUtf8(
      expr: Expression, relation: LocalRelation, value: UTF8String): Any = {
    val row = InternalRow.fromSeq(Seq(value))
    BindReferences.bindReference(expr, relation.output).eval(row)
  }

  private val rewriteConf = Seq(SQLConf.RLIKE_SIMPLIFICATION_MAX_TERMS.key -> "8")

  private def withRewriteEnabled[T](f: => T): T = withSQLConf(rewriteConf: _*)(f)

  private def optimize(plan: LogicalPlan): LogicalPlan =
    withRewriteEnabled { Optimize.execute(plan) }

  private def optimizeRLike(pattern: String, relation: LocalRelation = testRelation):
      (Expression, Expression) = {
    val attr = relation.output.head
    val original = RLike(attr, Literal.create(pattern, StringType))
    val optimized = optimize(analyzed(Filter(original, relation)))
    val condition = optimized.asInstanceOf[Filter].condition
    (original, condition)
  }

  private def literalTerms(pattern: String): Option[Seq[String]] =
    RLikeSimplification.rlikeLiteralTerms(pattern, 8, 128)

  private def withNativeRLike[T](f: => T): T = {
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> RLikeSimplification.ruleName)(f)
  }

  private def optimizedPlan(df: DataFrame): String = {
    df.queryExecution.optimizedPlan.toString
  }

  test("rlikeLiteralTerms accepts literal terms and rejects regex syntax") {
    assert(literalTerms("target_literal_value") ===
      Some(Seq("target_literal_value")))
    assert(literalTerms("term_alpha|term_beta") ===
      Some(Seq("term_alpha", "term_beta")))
    assert(literalTerms("a|b|c") === Some(Seq("a", "b", "c")))
    assert(literalTerms("a|b|a") === Some(Seq("a", "b")))
    assert(literalTerms("a-b:c/d@e,f=g") ===
      Some(Seq("a-b:c/d@e,f=g")))
    assert(literalTerms("a-b:c|d/e@f,g=h") ===
      Some(Seq("a-b:c", "d/e@f,g=h")))
    // scalastyle:off nonascii
    assert(literalTerms("事件|动态") ===
      Some(Seq("事件", "动态")))
    assert(literalTerms("😀|🥑") ===
      Some(Seq("😀", "🥑")))
    // scalastyle:on nonascii
    assert(literalTerms("abc\n").isDefined)

    val terms8 = (1 to 8).map(i => s"t$i").mkString("|")
    assert(literalTerms(terms8).exists(_.length == 8))
    assert(literalTerms("a" * 128).isDefined)
    assert(RLikeSimplification.rlikeLiteralTerms("a|b|c", 2, 128) === None)
    assert(RLikeSimplification.rlikeLiteralTerms("a|b", 2, 128).isDefined)
    assert(RLikeSimplification.rlikeLiteralTerms("abcdef", 8, 5) === None)
    assert(RLikeSimplification.rlikeLiteralTerms("abcde", 8, 5).isDefined)
  }

  test("rlikeLiteralTerms rejects unsupported patterns and over-limit patterns") {
    val rejected = Seq(
      "",
      "^abc",
      "abc$",
      "a.c",
      "a*",
      "a+",
      "a?",
      "a{2}",
      "a{1,2}",
      "(a|b)c",
      "(?:a)",
      "[abc]",
      "[^a]",
      "\\d+",
      "a\\.b",
      "\\Qabc\\E",
      "\\\\",
      "(?i)abc",
      "a|",
      "|a",
      "a||b",
      "|",
      "a^b",
      "a$b",
      "a(b)",
      "a)b",
      "a[b",
      "a]b",
      "a{b",
      "a}b",
      "a?b",
      "a*b",
      "a+b",
      // scalastyle:off nonascii
      "�",
      "a�b"
      // scalastyle:on nonascii
    )
    rejected.foreach { pattern =>
      assert(literalTerms(pattern) === None,
        s"pattern '$pattern' should be rejected")
    }
    val terms9 = (1 to 9).map(i => s"t$i").mkString("|")
    assert(literalTerms(terms9) === None)
    assert(literalTerms("a" * 129) === None)
  }

  test("single literal RLIKE simplifies to Contains") {
    comparePlans(
      optimize(rlikeFilterPlan("target_literal_value")),
      filterPlan(Contains(testAttr, Literal.create("target_literal_value", StringType))))
  }

  test("literal alternation RLIKE simplifies to a balanced Or of Contains") {
    comparePlans(
      optimize(rlikeFilterPlan("term_alpha|term_beta")),
      filterPlan(Or(contains("term_alpha"), contains("term_beta"))))

    comparePlans(
      optimize(rlikeFilterPlan("a|b|c|d")),
      filterPlan(Or(Or(contains("a"), contains("b")), Or(contains("c"), contains("d")))))
  }

  test("duplicate terms are removed preserving first occurrence order") {
    comparePlans(
      optimize(rlikeFilterPlan("b|a|b")),
      filterPlan(Or(contains("b"), contains("a"))))
  }

  test("RLike nested in Not, And and Or is simplified") {
    comparePlans(
      optimize(filterPlan(Not(RLike(testAttr, Literal.create("a|b", StringType))))),
      filterPlan(Not(Or(contains("a"), contains("b")))))

    val condition = Or(
      RLike(testAttr, Literal.create("a", StringType)),
      And(
        RLike(testAttr, Literal.create("b|c", StringType)),
        RLike(testAttr, Literal.create("d", StringType))))
    comparePlans(
      optimize(filterPlan(condition)),
      filterPlan(Or(contains("a"), And(Or(contains("b"), contains("c")), contains("d")))))
  }

  test("unsupported patterns stay RLike") {
    val patterns = Seq(
      "", "a|", "|a", "a||b", "^a", "a$", "a.c", "a*", "a+", "a?", "a{2}",
      "(a|b)c", "[abc]", "\\d+", "(?i)abc", "\\Qabc\\E")
    patterns.foreach { pattern =>
      val original = rlikeFilterPlan(pattern)
      comparePlans(optimize(original), original)
    }
  }

  test("dynamic pattern stays RLike") {
    val attrA = AttributeReference("a", StringType)()
    val attrB = AttributeReference("b", StringType)()
    val relation = LocalRelation(attrA, attrB)
    val original = analyzed(Filter(RLike(attrA, attrB), relation))
    comparePlans(optimize(original), original)
  }

  test("null pattern stays RLike") {
    val original = filterPlan(RLike(testAttr, Literal.create(null, StringType)))
    comparePlans(optimize(original), original)
  }

  test("nondeterministic input stays RLike") {
    Seq("a", "a|b").foreach { pattern =>
      val input = Uuid(Some(0L))
      val original = filterPlan(RLike(input, Literal.create(pattern, StringType)))
      comparePlans(optimize(original), original)
    }
  }

  test("alternation over a computed input stays RLike") {
    val computed = Lower(testAttr)
    val alternation =
      analyzed(Filter(RLike(computed, Literal.create("a|b", StringType)), testRelation))
    withRewriteEnabled {
      comparePlans(Optimize.execute(alternation), alternation)
      val single =
        analyzed(Filter(RLike(computed, Literal.create("a", StringType)), testRelation))
      val optimized = Optimize.execute(single).asInstanceOf[Filter].condition
      assert(isRewritten(optimized), optimized)
    }
  }

  test("non-binary and trimming collations stay RLike") {
    val lcaseAttr = AttributeReference("a", StringType("UTF8_LCASE"))()
    val lcaseRelation = LocalRelation(lcaseAttr)
    val lcaseOriginal =
      analyzed(Filter(RLike(lcaseAttr, Literal.create("a|b", StringType)), lcaseRelation))
    comparePlans(optimize(lcaseOriginal), lcaseOriginal)

    // Analysis rejects a trimming collation as the left input of RLIKE, but guard the rule itself.
    Seq("UTF8_BINARY_RTRIM", "UTF8_LCASE_RTRIM").foreach { collation =>
      val attr = AttributeReference("a", StringType(collation))()
      val relation = LocalRelation(attr)
      val original = Filter(RLike(attr, Literal.create("a|b", StringType)), relation)
      withRewriteEnabled {
        comparePlans(RLikeSimplification(original), original, checkAnalysis = false)
      }
    }
  }

  test("regex cost estimate versions below 2 keep RLike") {
    val original = rlikeFilterPlan("a|b")
    Seq("0", "1").foreach { version =>
      withSQLConf(
          SQLConf.RLIKE_SIMPLIFICATION_MAX_TERMS.key -> "8",
          SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> version) {
        comparePlans(Optimize.execute(original), original)
      }
    }
    withSQLConf(
        SQLConf.RLIKE_SIMPLIFICATION_MAX_TERMS.key -> "8",
        SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> "2") {
      val optimized = Optimize.execute(original).asInstanceOf[Filter].condition
      assert(isRewritten(optimized), optimized)
    }
  }

  test("maxTerms and maxPatternLength configs tune the rewrite") {
    assert(SQLConf.RLIKE_SIMPLIFICATION_MAX_TERMS.defaultValue.contains(0))
    val single = rlikeFilterPlan("target_literal_value")
    val alternation = rlikeFilterPlan("a|b")
    comparePlans(Optimize.execute(single), single)
    comparePlans(Optimize.execute(alternation), alternation)

    withSQLConf(SQLConf.RLIKE_SIMPLIFICATION_MAX_TERMS.key -> "1") {
      val optimizedSingle = Optimize.execute(single).asInstanceOf[Filter].condition
      assert(isRewritten(optimizedSingle), optimizedSingle)
      comparePlans(Optimize.execute(alternation), alternation)
    }

    val threeTerm = rlikeFilterPlan("a|b|c")
    withSQLConf(SQLConf.RLIKE_SIMPLIFICATION_MAX_TERMS.key -> "2") {
      comparePlans(Optimize.execute(threeTerm), threeTerm)
      val optimized =
        Optimize.execute(alternation).asInstanceOf[Filter].condition
      assert(isRewritten(optimized), optimized)
    }
    withSQLConf(SQLConf.RLIKE_SIMPLIFICATION_MAX_TERMS.key -> "3") {
      val optimized = Optimize.execute(threeTerm).asInstanceOf[Filter].condition
      assert(isRewritten(optimized), optimized)
    }

    val pattern = "a" * 6
    val plan = rlikeFilterPlan(pattern)
    withSQLConf(
        SQLConf.RLIKE_SIMPLIFICATION_MAX_TERMS.key -> "8",
        SQLConf.RLIKE_SIMPLIFICATION_MAX_PATTERN_LENGTH.key -> "5") {
      comparePlans(Optimize.execute(plan), plan)
    }
    withSQLConf(
        SQLConf.RLIKE_SIMPLIFICATION_MAX_TERMS.key -> "8",
        SQLConf.RLIKE_SIMPLIFICATION_MAX_PATTERN_LENGTH.key -> "6") {
      val optimized = Optimize.execute(plan).asInstanceOf[Filter].condition
      assert(optimized.find(_.isInstanceOf[Contains]).isDefined, optimized)
    }
  }

  test("CHAR and VARCHAR inputs stay RLike") {
    withSQLConf(
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      Seq(CharType(3), VarcharType(3)).foreach { dataType =>
        val attr = AttributeReference("a", dataType)()
        val relation = LocalRelation(attr)
        val original =
          analyzed(Filter(RLike(attr, Literal.create("a|b", StringType)), relation))
        comparePlans(optimize(original), original)
      }
    }
  }

  // scalastyle:off nonascii
  test("invalid UTF-8 inputs match RLike and U+FFFD patterns stay RLike") {
    assert(literalTerms("�") === None)
    assert(literalTerms("a�b") === None)

    val (repOriginal, repOptimized) = optimizeRLike("�")
    assert(repOptimized == repOriginal)
    val invalidInputs = Seq(
      UTF8String.fromBytes(Array[Byte](0xFF.toByte)),
      UTF8String.fromBytes(Array[Byte](0xC3.toByte, 0x28)),
      UTF8String.fromBytes(Array[Byte](0xC3.toByte, 0xA9.toByte)),
      UTF8String.fromBytes(Array[Byte](0x61, 0xC3.toByte, 0x28, 0x62)),
      UTF8String.fromBytes(Array[Byte](0xE2.toByte, 0x82.toByte, 0x41)),
      UTF8String.fromBytes(Array[Byte](0xF0.toByte, 0x9F.toByte, 0x98.toByte, 0x80.toByte)),
      UTF8String.fromBytes(Array[Byte](0xC2.toByte, 0x41)),
      UTF8String.fromBytes(Array[Byte](0xC3.toByte, 0xE2.toByte, 0x82.toByte, 0xAC.toByte)),
      UTF8String.fromBytes(Array[Byte](0xF0.toByte, 0x9F.toByte, 0x98.toByte, 0x41)),
      UTF8String.fromBytes(Array[Byte](0xED.toByte, 0xA0.toByte, 0x80.toByte)),
      UTF8String.fromBytes(Array[Byte](0xC0.toByte, 0xAF.toByte))
    )
    assert(evalExprOnUtf8(repOriginal, testRelation, invalidInputs.head) === true)
    assert(evalExprOnUtf8(repOptimized, testRelation, invalidInputs.head) === true)

    val patterns = Seq(
      "term_alpha", "a", "b", "é", "事件", "😀", "a|b")
    patterns.foreach { pattern =>
      val (original, optimized) = optimizeRLike(pattern)
      assert(isRewritten(optimized), pattern)
      invalidInputs.foreach { input =>
        val expected = evalExprOnUtf8(original, testRelation, input)
        val actual = evalExprOnUtf8(optimized, testRelation, input)
        assert(actual === expected,
          s"pattern '$pattern', input bytes '${input.toString}': expected $expected, " +
            s"actual $actual")
      }
    }
  }

  test("invalid UTF-8 pattern literal stays RLike") {
    Seq(
      Array[Byte](0xFF.toByte),
      Array[Byte](0xC3.toByte, 0x28),
      Array[Byte](0xE2.toByte, 0x82.toByte, 0x41)
    ).foreach { bytes =>
      withRewriteEnabled {
        val pattern = Literal.create(UTF8String.fromBytes(bytes), StringType)
        val original = filterPlan(RLike(testAttr, pattern))
        comparePlans(Optimize.execute(original), original)
      }
    }
  }
  // scalastyle:on nonascii

  test("rewritten expression matches RLike on an input matrix") {
    // scalastyle:off nonascii
    val inputs = Seq(
      "term_alpha", "xterm_alphax", "term_beta", "target_literal_value", "", "a|b",
      "abc\n", "abc\r\n", "a", "b", "ab", "c", "aaa",
      "事件", "动态", "😀", "back\\slash", "x\\.y", null)
    val patterns = Seq(
      "target_literal_value",
      "term_alpha|term_beta",
      "a|b|c",
      "a-b:c/d@e,f=g",
      "事件|动态",
      "😀|🥑",
      "b|a|b",
      "^term_alpha",
      "mod_.*",
      "(term_alpha|foo)",
      "[a-z]+",
      "a|"
    )
    // scalastyle:on nonascii
    patterns.foreach { pattern =>
      val (original, optimized) = optimizeRLike(pattern)
      val accepted = literalTerms(pattern).isDefined
      if (accepted) {
        assert(isRewritten(optimized), pattern)
        assert(optimized.find(_.isInstanceOf[RLike]).isEmpty, pattern)
      } else {
        assert(optimized == original, pattern)
      }
      inputs.foreach { input =>
        val expected = evalExpr(original, testRelation, input)
        val actual = evalExpr(optimized, testRelation, input)
        assert(actual === expected,
          s"pattern '$pattern', input '$input': expected $expected, actual $actual")
      }
    }
  }

  test("NULL and empty pattern semantics are preserved") {
    val (original, optimized) = optimizeRLike("target_literal_value")
    assert(optimized.find(_.isInstanceOf[Contains]).isDefined)
    assert(evalExpr(optimized, testRelation, null) === null)
    assert(evalExpr(original, testRelation, null) === null)
    assert(evalExpr(optimized, testRelation, "") === false)

    val (altOriginal, altOptimized) = optimizeRLike("a|b")
    assert(evalExpr(altOptimized, testRelation, null) === null)
    assert(evalExpr(altOriginal, testRelation, null) === null)

    val (emptyOriginal, emptyOptimized) = optimizeRLike("")
    assert(emptyOptimized == emptyOriginal)
    assert(evalExpr(emptyOptimized, testRelation, "anything") === true)

    val nullPattern = RLike(testAttr, Literal.create(null, StringType))
    val nullPatternPlan = filterPlan(nullPattern)
    val optimizedNullPattern =
      optimize(nullPatternPlan).asInstanceOf[Filter].condition
    assert(optimizedNullPattern == nullPattern)
    assert(evalExpr(optimizedNullPattern, testRelation, "a") === null)
  }

  // scalastyle:off nonascii
  private val inputs: Seq[String] = Seq(
    "term_alpha", "xterm_alphax", "term_beta", "target_literal_value", "", "a|b", "abc\n",
    "abc\r\n", "a", "b", "ab", "c", "事件", "😀", "back\\slash", null)
  // scalastyle:on nonascii

  test("RLIKE with literal pattern and alternation is rewritten in the optimized plan") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      Seq("term_alpha", "term_beta", "other").toDF("s").write.parquet(path)
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
        withRewriteEnabled {
          val df = spark.read.parquet(path)
          val single = optimizedPlan(df.where($"s".rlike("target_literal_value")))
          assert(single.contains("Contains("), single)
          assert(!single.contains("RLIKE("), single)

          val alternation = optimizedPlan(df.where($"s".rlike("term_alpha|term_beta")))
          assert(alternation.contains("Contains("), alternation)
          assert(alternation.contains(" OR "), alternation)
          assert(!alternation.contains("RLIKE("), alternation)

          val negated = optimizedPlan(df.where(!$"s".rlike("a|b")))
          assert(negated.contains("NOT "), negated)
          assert(negated.contains("Contains("), negated)
          assert(!negated.contains("RLIKE("), negated)
        }
      }
    }
  }

  test("unsupported patterns and dynamic patterns stay RLike") {
    withRewriteEnabled {
      val df = spark.range(10).select($"id".cast("string").as("s"))
      Seq("^term_alpha", "mod_.*", "(term_alpha|foo)", "term_alpha{1,2}", "[a-z]+",
        "(?i)term_alpha", "a|", "").foreach { pattern =>
        val plan = optimizedPlan(df.where($"s".rlike(pattern)))
        assert(plan.contains("RLIKE("), s"pattern '$pattern': $plan")
        assert(!plan.contains("Contains("), s"pattern '$pattern': $plan")
      }

      val dynamic = optimizedPlan(df.where("s RLIKE s"))
      assert(dynamic.contains("RLIKE("), dynamic)
      assert(!dynamic.contains("Contains("), dynamic)
    }
  }

  test("nondeterministic input stays RLike in SQL") {
    withRewriteEnabled {
      val plan = optimizedPlan(spark.sql("SELECT uuid() RLIKE 'a|b'"))
      assert(plan.contains("RLIKE("), plan)
      assert(!plan.contains("Contains("), plan)
    }
  }

  test("optimizer.excludedRules disables the rewrite") {
    val df = spark.range(10).select($"id".cast("string").as("s"))
    withRewriteEnabled {
      withNativeRLike {
        val plan = optimizedPlan(df.where($"s".rlike("target_literal_value")))
        assert(plan.contains("RLIKE("), plan)
        assert(!plan.contains("Contains("), plan)
      }
    }
  }

  test("regex cost estimate versions below 2 skip the rewrite") {
    val df = spark.range(10).select($"id".cast("string").as("s"))
    Seq("0", "1").foreach { version =>
      withSQLConf(
          SQLConf.RLIKE_SIMPLIFICATION_MAX_TERMS.key -> "8",
          SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> version) {
        val plan = optimizedPlan(df.where($"s".rlike("target_literal_value")))
        assert(plan.contains("RLIKE("), plan)
        assert(!plan.contains("Contains("), plan)
      }
    }
    withSQLConf(
        SQLConf.RLIKE_SIMPLIFICATION_MAX_TERMS.key -> "8",
        SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> "2") {
      val plan = optimizedPlan(df.where($"s".rlike("target_literal_value")))
      assert(plan.contains("Contains("), plan)
      assert(!plan.contains("RLIKE("), plan)
    }
  }

  test("CHAR and VARCHAR inputs match native RLIKE") {
    withRewriteEnabled {
      withSQLConf(
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
        Seq("CHAR(3)", "VARCHAR(3)").foreach { typeSql =>
          val df = spark.range(1).selectExpr(
            s"CAST(concat('a', CAST(id AS STRING)) AS $typeSql) AS c")
          val plan = optimizedPlan(df.where($"c".rlike("a|b")))
          assert(plan.contains("RLIKE("), plan)
          assert(!plan.contains("Contains("), plan)
          Seq("a", "abcd", "a0 ").foreach { pattern =>
            val expr = s"c RLIKE '$pattern'"
            val fast = df.selectExpr("c", s"$expr AS r").collect().toSeq
            val native = withNativeRLike {
              df.selectExpr("c", s"$expr AS r").collect().toSeq
            }
            assert(fast === native, s"$typeSql pattern '$pattern': fast=$fast native=$native")
          }
        }
      }
    }
  }

  // scalastyle:off nonascii
  test("invalid UTF-8 input matches native RLIKE") {
    withRewriteEnabled {
      val df = spark.range(1).selectExpr(
        "CAST(CASE WHEN id = 0 THEN x'ff' ELSE x'00' END AS STRING) AS s")
      val rewritten = df.selectExpr("s", "s RLIKE '�' AS r")
      val plan = rewritten.queryExecution.optimizedPlan.toString
      assert(plan.contains("RLIKE("), plan)
      assert(!plan.contains("Contains("), plan)
      val fast = rewritten.collect().toSeq
      val native = withNativeRLike {
        df.selectExpr("s", "s RLIKE '�' AS r").collect().toSeq
      }
      assert(fast === native)
      assert(fast.map(_.get(1)) === Seq(true))
    }
  }
  // scalastyle:on nonascii

  test("RLIKE on a nested field and inside MapFilter is rewritten") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark.range(2).selectExpr(
        "named_struct('field_one', cast(id as string)) AS nested_field").write.parquet(path)
      withRewriteEnabled {
        val df = spark.read.parquet(path)
        val projected = optimizedPlan(
          df.selectExpr("nested_field['field_one'] RLIKE 'term_alpha|term_beta' AS flag"))
        assert(projected.contains("Contains("), projected)
        assert(!projected.contains("RLIKE("), projected)

        val filtered = optimizedPlan(
          df.where("nested_field['field_one'] RLIKE 'target_literal_value'"))
        assert(filtered.contains("Contains("), filtered)
        assert(!filtered.contains("RLIKE("), filtered)

        val mappedDf = spark.sql(
          "SELECT map_filter(map('k', 'term_alpha'), " +
            "(k, v) -> v RLIKE 'term_alpha|term_beta')")
        val mapped = mappedDf.queryExecution.optimizedPlan
        val mappedExprs = mapped.collect { case p: LogicalPlan => p.expressions }.flatten
          .flatMap(_.collect { case e: Expression => e })
        assert(mappedExprs.exists(_.isInstanceOf[Contains]), mapped)
        assert(!mappedExprs.exists(_.isInstanceOf[RLike]), mapped)
      }
    }
  }

  test("optimized RLIKE filter is pushed down to scans") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      Seq("term_alpha", "other").toDF("s").write.parquet(path)
      val pushdownConf = Seq(
        SQLConf.RLIKE_SIMPLIFICATION_MAX_TERMS.key -> "8",
        SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.PARQUET_FILTER_PUSHDOWN_STRING_PREDICATE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")

      withSQLConf((Seq(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") ++ pushdownConf): _*) {
        val df = spark.read.parquet(path).where($"s".rlike("term_alpha|term_beta"))
        val scan = df.queryExecution.executedPlan.collectFirst {
          case s: FileSourceScanExec => s
        }.get
        assert(scan.dataFilters.flatMap(_.collect { case e: Expression => e })
          .exists(_.isInstanceOf[Contains]), scan.dataFilters)
        assert(!scan.dataFilters.flatMap(_.collect { case e: Expression => e })
          .exists(_.isInstanceOf[RLike]), scan.dataFilters)
        val translated = scan.dataFilters.flatMap(DataSourceStrategy.translateFilter(_, true))
        assert(translated.exists {
          case StringContains("s", "term_alpha") => true
          case SourcesOr(StringContains("s", "term_alpha"), StringContains("s", "term_beta")) =>
            true
          case _ => false
        }, translated)
        checkAnswer(df, Row("term_alpha"))
      }

      withSQLConf((Seq(SQLConf.USE_V1_SOURCE_LIST.key -> "") ++ pushdownConf): _*) {
        val df = spark.read.parquet(path).where($"s".rlike("term_alpha|term_beta"))
        val scan = df.queryExecution.executedPlan.collectFirst {
          case b: BatchScanExec => b
        }.get
        val pushed = scan.scan.asInstanceOf[ParquetScan].pushedFilters
        assert(pushed.exists {
          case StringContains("s", "term_alpha") => true
          case SourcesOr(StringContains("s", "term_alpha"), StringContains("s", "term_beta")) =>
            true
          case _ => false
        }, pushed.mkString(", "))
        checkAnswer(df, Row("term_alpha"))
      }
    }
  }

  test("invalid pattern keeps the native RLIKE error") {
    def run(): Throwable = intercept[Throwable] {
      spark.range(1).selectExpr("cast(id as string) RLIKE '('").collect()
    }
    def rootCause(t: Throwable): Throwable = {
      if (t.getCause == null || t.getCause == t) t else rootCause(t.getCause)
    }
    val on = rootCause(run())
    val off = withNativeRLike { rootCause(run()) }
    assert(on.getClass === off.getClass)
    assert(on.getMessage === off.getMessage)
  }

  // scalastyle:off nonascii
  test("SQL results match native RLIKE with the rule enabled and disabled") {
    withRewriteEnabled {
      withTempView("rlike_fast_path_input") {
        inputs.toDF("s").createOrReplaceTempView("rlike_fast_path_input")
        val queries = Seq(
      "SELECT s, s RLIKE 'target_literal_value' AS r FROM rlike_fast_path_input",
      "SELECT s, s RLIKE 'term_alpha|term_beta' AS r FROM rlike_fast_path_input",
      "SELECT s, s RLIKE 'a|b|c' AS r FROM rlike_fast_path_input",
      "SELECT s, s RLIKE '事件|动态' AS r FROM rlike_fast_path_input",
      "SELECT s, NOT (s RLIKE 'term_alpha|term_beta') AS r FROM rlike_fast_path_input",
      "SELECT s, (s RLIKE 'term_alpha|term_beta') AND " +
        "NOT (s RLIKE 'target_literal_value') AS r FROM rlike_fast_path_input",
      "SELECT s FROM rlike_fast_path_input WHERE s RLIKE 'term_alpha|term_beta'",
      "SELECT s FROM rlike_fast_path_input WHERE s RLIKE 'target_literal_value' OR s = 'a'",
      "SELECT s, s RLIKE '^term_alpha' AS r FROM rlike_fast_path_input",
      "SELECT s, s RLIKE 'a|' AS r FROM rlike_fast_path_input",
      "SELECT s, s RLIKE '' AS r FROM rlike_fast_path_input",
      "SELECT s, s RLIKE CAST(NULL AS STRING) AS r FROM rlike_fast_path_input"
    )
        queries.foreach { query =>
          val fast = spark.sql(query).collect().toSeq
          val native = withNativeRLike { spark.sql(query).collect().toSeq }
          assert(fast === native, s"query: $query\nfast: $fast\nnative: $native")
        }
      }
    }
  }
  // scalastyle:on nonascii
}
