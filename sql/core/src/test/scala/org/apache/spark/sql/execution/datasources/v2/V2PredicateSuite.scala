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

package org.apache.spark.sql.execution.datasources.v2

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.{Literal => CatalystLiteral}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.expressions.{Expression, FieldReference, GeneralScalarExpression, Literal, LiteralValue}
import org.apache.spark.sql.connector.expressions.filter._
import org.apache.spark.sql.execution.datasources.v2.V2PredicateSuite.ref
import org.apache.spark.sql.internal.connector.PredicateUtils
import org.apache.spark.sql.sources.{AlwaysFalse => V1AlwaysFalse, AlwaysTrue => V1AlwaysTrue, And => V1And, EqualNullSafe, EqualTo, Filter, GreaterThan, GreaterThanOrEqual, In, IsNotNull, IsNull, LessThan, LessThanOrEqual, Not => V1Not, Or => V1Or, StringContains, StringEndsWith, StringStartsWith}
import org.apache.spark.sql.types.{ArrayType, BooleanType, CharType, IntegerType, StringType, VarcharType}
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

@DataSourceV2Test
class V2PredicateSuite extends SparkFunSuite {

  test("nested columns") {
    val predicate1 =
      new Predicate("=", Array[Expression](ref("a", "B"), LiteralValue(1, IntegerType)))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a.B"))
    assert(predicate1.describe.equals("a.B = 1"))
    val v1Filter1 = EqualTo(ref("a", "B").describe(), 1)
    assert(v1Filter1.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter1)
    assert(PredicateUtils.toV1(v1Filter1.toV2).get == v1Filter1)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)

    val predicate2 =
      new Predicate("=", Array[Expression](ref("a", "b.c"), LiteralValue(1, IntegerType)))
    assert(predicate2.references.map(_.describe()).toSeq == Seq("a.`b.c`"))
    assert(predicate2.describe.equals("a.`b.c` = 1"))
    val v1Filter2 = EqualTo(ref("a", "b.c").describe(), 1)
    assert(v1Filter2.toV2 == predicate2)
    assert(PredicateUtils.toV1(predicate2).get == v1Filter2)
    assert(PredicateUtils.toV1(v1Filter2.toV2).get == v1Filter2)
    assert(PredicateUtils.toV1(predicate2).get.toV2 == predicate2)

    val predicate3 =
      new Predicate("=", Array[Expression](ref("`a`.b", "c"), LiteralValue(1, IntegerType)))
    assert(predicate3.references.map(_.describe()).toSeq == Seq("```a``.b`.c"))
    assert(predicate3.describe.equals("```a``.b`.c = 1"))
    val v1Filter3 = EqualTo(ref("`a`.b", "c").describe(), 1)
    assert(v1Filter3.toV2 == predicate3)
    assert(PredicateUtils.toV1(predicate3).get == v1Filter3)
    assert(PredicateUtils.toV1(v1Filter3.toV2).get == v1Filter3)
    assert(PredicateUtils.toV1(predicate3).get.toV2 == predicate3)
  }

  test("AlwaysTrue") {
    val predicate1 = new AlwaysTrue
    val predicate2 = new AlwaysTrue
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).length == 0)
    assert(predicate1.describe.equals("TRUE"))

    val v1Filter = V1AlwaysTrue
    assert(v1Filter.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }

  test("AlwaysFalse") {
    val predicate1 = new AlwaysFalse
    val predicate2 = new AlwaysFalse
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).length == 0)
    assert(predicate1.describe.equals("FALSE"))

    val v1Filter = V1AlwaysFalse
    assert(v1Filter.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }

  test("EqualTo") {
    val predicate1 = new Predicate("=", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    val predicate2 = new Predicate("=", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals("a = 1"))

    val v1Filter = EqualTo("a", 1)
    assert(v1Filter.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }

  for ((left, right, leftSql, rightSql) <- Seq(
      (new Not(new Predicate("BOOLEAN_EXPRESSION", Array[Expression](ref("a")))),
        ref("b"), "(NOT (a))", "b"),
      (ref("a"), new Not(new Predicate("BOOLEAN_EXPRESSION", Array[Expression](ref("b")))),
        "a", "(NOT (b))"),
      (new Not(new Predicate("BOOLEAN_EXPRESSION", Array[Expression](ref("a")))),
        new Not(new Predicate("BOOLEAN_EXPRESSION", Array[Expression](ref("b")))),
        "(NOT (a))", "(NOT (b))"))) {
    test(s"comparisons preserve NOT operand precedence: $leftSql, $rightSql") {
      val comparison = new Predicate("<=>", Array[Expression](left, right))
      assert(comparison.describe() ==
        s"(($leftSql IS NOT NULL AND $rightSql IS NOT NULL AND $leftSql = $rightSql) " +
          s"OR ($leftSql IS NULL AND $rightSql IS NULL))")
      assert(new Predicate("=", Array[Expression](left, right)).describe() ==
        s"$leftSql = $rightSql")
    }
  }

  test("comparisons with NOT preserve three-valued logic") {
    def evaluate(sql: String, a: java.lang.Boolean, b: java.lang.Boolean): Any = {
      CatalystSqlParser.parseExpression(sql).transform {
        case attr: UnresolvedAttribute =>
          CatalystLiteral.create(if (attr.name == "a") a else b, BooleanType)
      }.eval()
    }

    val values = Seq[java.lang.Boolean](true, false, null)
    val notA = new Not(new Predicate("BOOLEAN_EXPRESSION", Array[Expression](ref("a"))))
    val notB = new Not(new Predicate("BOOLEAN_EXPRESSION", Array[Expression](ref("b"))))
    for {
      (left, right, leftSql, rightSql) <- Seq(
        (notA, ref("b"), "(NOT a)", "b"),
        (ref("a"), notB, "a", "(NOT b)"),
        (notA, notB, "(NOT a)", "(NOT b)"))
      operator <- Seq("<=>", "=", "<>", "<", "<=", ">", ">=")
      a <- values
      b <- values
    } {
      val predicate = new Predicate(operator, Array[Expression](left, right))
      val expected = s"$leftSql $operator $rightSql"
      withClue(s"${predicate.describe()}, a=$a, b=$b: ") {
        assert(evaluate(predicate.describe(), a, b) == evaluate(expected, a, b))
      }
    }
  }

  test("EqualNullSafe") {
    val predicate1 = new Predicate("<=>", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    val predicate2 = new Predicate("<=>", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals(
      "((a IS NOT NULL AND 1 IS NOT NULL AND a = 1) OR (a IS NULL AND 1 IS NULL))"))

    val v1Filter = EqualNullSafe("a", 1)
    assert(v1Filter.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }

  test("LessThan") {
    val predicate1 = new Predicate("<", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    val predicate2 = new Predicate("<", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals("a < 1"))

    val v1Filter = LessThan("a", 1)
    assert(v1Filter.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }

  test("LessThanOrEqual") {
    val predicate1 = new Predicate("<=", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    val predicate2 = new Predicate("<=", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals("a <= 1"))

    val v1Filter = LessThanOrEqual("a", 1)
    assert(v1Filter.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }

  test("GreatThan") {
    val predicate1 = new Predicate(">", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    val predicate2 = new Predicate(">", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals("a > 1"))

    val v1Filter = GreaterThan("a", 1)
    assert(v1Filter.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }

  test("GreatThanOrEqual") {
    val predicate1 = new Predicate(">=", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    val predicate2 = new Predicate(">=", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals("a >= 1"))

    val v1Filter = GreaterThanOrEqual("a", 1)
    assert(v1Filter.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }

  for ((operand, expected) <- Seq(
      (new Predicate("OR", Array[Expression](ref("a"), ref("b"))),
        "((a) OR (b)) IN (true, false)"),
      (new Predicate("NOT", Array[Expression](ref("a"))), "(NOT (a)) IN (true, false)"),
      (new Predicate("=", Array[Expression](ref("a"), ref("b"))), "(a = b) IN (true, false)"))) {
    test(s"IN preserves value operand precedence: ${operand.name()}") {
      val predicate = new Predicate("IN", Array[Expression](
        operand, LiteralValue(true, BooleanType), LiteralValue(false, BooleanType)))
      assert(predicate.describe() == expected)
      val empty = new Predicate("IN", Array[Expression](operand))
      val groupedOperand = expected.stripSuffix(" IN (true, false)")
      assert(empty.describe() == s"CASE WHEN $groupedOperand IS NULL THEN NULL ELSE FALSE END")
    }
  }

  test("IN preserves three-valued logic for compound operands") {
    def evaluate(sql: String, a: java.lang.Boolean, b: java.lang.Boolean): Any = {
      CatalystSqlParser.parseExpression(sql).transform {
        case attr: UnresolvedAttribute =>
          CatalystLiteral.create(if (attr.name == "a") a else b, BooleanType)
      }.eval()
    }

    val values = Seq[java.lang.Boolean](true, false, null)
    for {
      (operand, expectedOperand) <- Seq(
        (new Predicate("OR", Array[Expression](ref("a"), ref("b"))), "(a OR b)"),
        (new Predicate("NOT", Array[Expression](ref("a"))), "(NOT a)"),
        (new Predicate("=", Array[Expression](ref("a"), ref("b"))), "(a = b)"))
      a <- values
      b <- values
      list <- Seq(Seq.empty, Seq(true), Seq(false), Seq(true, false))
    } {
      val predicate = new Predicate("IN", Array[Expression](operand) ++
        list.map(value => LiteralValue(value, BooleanType)))
      val expected = if (list.isEmpty) {
        s"CASE WHEN $expectedOperand IS NULL THEN NULL ELSE FALSE END"
      } else {
        s"$expectedOperand IN (${list.mkString(", ")})"
      }
      withClue(s"${predicate.describe()}, a=$a, b=$b: ") {
        assert(evaluate(predicate.describe(), a, b) == evaluate(expected, a, b))
      }
    }
  }

  test("In") {
    val predicate1 = new Predicate("IN",
      Array(ref("a"), LiteralValue(1, IntegerType), LiteralValue(2, IntegerType),
        LiteralValue(3, IntegerType), LiteralValue(4, IntegerType)))
    val predicate2 = new Predicate("IN",
      Array(ref("a"), LiteralValue(4, IntegerType), LiteralValue(2, IntegerType),
        LiteralValue(3, IntegerType), LiteralValue(1, IntegerType)))
    assert(!predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals("a IN (1, 2, 3, 4)"))
    val values: Array[Literal[_]] = new Array[Literal[_]](1000)
    var expected = "a IN ("
    for (i <- 0 until 1000) {
      values(i) = LiteralValue(i, IntegerType)
      expected += s"$i, "
    }
    val predicate3 = new Predicate("IN", (ref("a") +: values).toArray[Expression])
    expected = expected.dropRight(2)  // remove the last ", "
    expected += ")"
    assert(predicate3.describe.equals(expected))

    val v1Filter1 = In("a", Array(1, 2, 3, 4))
    assert(v1Filter1.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter1)
    assert(PredicateUtils.toV1(v1Filter1.toV2).get == v1Filter1)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)

    val v1Filter2 = In("a", values.map(_.value()))
    assert(v1Filter2.toV2 == predicate3)
    assert(PredicateUtils.toV1(predicate3).get == v1Filter2)
    assert(PredicateUtils.toV1(v1Filter2.toV2).get == v1Filter2)
    assert(PredicateUtils.toV1(predicate3).get.toV2 == predicate3)
  }

  test("SPARK-62532: V1 runtime IN filters preserve stored CHAR and VARCHAR keys") {
    def in(dt: StringType, values: String*): Predicate = {
      val literals = values.map(v => LiteralValue(UTF8String.fromString(v), dt))
      new Predicate("IN", (ref("dep") +: literals).toArray[Expression])
    }

    val charKeys = in(CharType(3), "hr", "hr ", null)
    val varcharKeys = in(VarcharType(2), "it ", null)
    assert(PredicateUtils.toV1RuntimeFilters(Array(charKeys, varcharKeys)).toSeq ==
      Seq(In("dep", Array("hr", "hr ", null)), In("dep", Array("it ", null))))
    assert(PredicateUtils.toV1(charKeys).contains(In("dep", Array("hr ", "hr ", null))))

    val rtrim = VarcharType(2, "UTF8_BINARY_RTRIM")
    val nested = new Predicate("IN", Array[Expression](ref("dep"), LiteralValue(null,
      ArrayType(rtrim))))
    assert(PredicateUtils.toV1RuntimeFilters(Array(in(rtrim, "it "), nested)).isEmpty)
  }

  test("SPARK-61684: CHAR_READ_SIDE_PADDING compared with literals") {
    def str(s: String, dt: StringType = StringType): Literal[_] =
      LiteralValue(UTF8String.fromString(s), dt)
    def toV1(name: String, length: Int, literals: Literal[_]*): Option[Filter] = {
      val pad = new GeneralScalarExpression(CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING,
        Array[Expression](ref("c"), LiteralValue(length, IntegerType), str(" ")))
      PredicateUtils.toV1(new Predicate(name, (pad +: literals).toArray[Expression]))
    }

    // the stored values that a read pads to 'a  '
    val in = In("c", Array("a", "a ", "a  "))
    assert(toV1("=", 3, str("a  ")) === Some(in))
    assert(toV1("<>", 3, str("a  ")) === Some(V1Not(in)))
    // NULL <=> 'a  ' is false, so it must stay false under a NOT
    assert(toV1("<=>", 3, str("a  ")) === Some(V1And(IsNotNull("c"), in)))
    assert(toV1("IN", 3, str("a  "), str("bc ")) ===
      Some(In("c", Array("a", "a ", "a  ", "bc", "bc "))))
    // U+1F600 is one character, but 4 bytes in UTF-8 and 2 chars in UTF-16
    val e = new String(Character.toChars(0x1F600))
    assert(toV1("=", 3, str(e + "  ")) === Some(In("c", Array(e, e + " ", e + "  "))))
    // a literal without trailing spaces matches only itself
    assert(toV1("=", 2, str("ab")) === Some(EqualTo("c", "ab")))
    assert(toV1("<=>", 2, str("ab")) === Some(EqualNullSafe("c", "ab")))

    // not converted: a non-binary collation, a literal not padded to the length, too many values
    assert(toV1("=", 3, str("a  ", StringType("UTF8_LCASE"))).isEmpty)
    assert(toV1("=", 3, str("a")).isEmpty)
    assert(toV1("=", 255, str(" " * 255)).get.asInstanceOf[In].values.length === 256)
    assert(toV1("=", 256, str(" " * 256)).isEmpty)
    // the bound applies to the total: each literal needs 200 values, together 400
    assert(toV1("IN", 200, str("a" + " " * 199), str("b" + " " * 199)).isEmpty)
  }

  test("IsNull") {
    val predicate1 = new Predicate("IS_NULL", Array[Expression](ref("a")))
    val predicate2 = new Predicate("IS_NULL", Array[Expression](ref("a")))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals("a IS NULL"))

    val v1Filter = IsNull("a")
    assert(v1Filter.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }

  test("IsNotNull") {
    val predicate1 = new Predicate("IS_NOT_NULL", Array[Expression](ref("a")))
    val predicate2 = new Predicate("IS_NOT_NULL", Array[Expression](ref("a")))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals("a IS NOT NULL"))

    val v1Filter = IsNotNull("a")
    assert(v1Filter.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }

  test("Not") {
    val predicate1 = new Not(
      new Predicate("<", Array[Expression](ref("a"), LiteralValue(1, IntegerType))))
    val predicate2 = new Not(
      new Predicate("<", Array[Expression](ref("a"), LiteralValue(1, IntegerType))))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals("NOT (a < 1)"))

    val v1Filter = V1Not(LessThan("a", 1))
    assert(v1Filter.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)

    val predicate3 = new Not(
      new Predicate("=", Array[Expression](LiteralValue(1, IntegerType),
        LiteralValue(1, IntegerType))))
    assert(PredicateUtils.toV1(predicate3) == None)
  }

  test("And") {
    val predicate1 = new And(
      new Predicate("=", Array[Expression](ref("a"), LiteralValue(1, IntegerType))),
      new Predicate("=", Array[Expression](ref("b"), LiteralValue(1, IntegerType))))
    val predicate2 = new And(
      new Predicate("=", Array[Expression](ref("a"), LiteralValue(1, IntegerType))),
      new Predicate("=", Array[Expression](ref("b"), LiteralValue(1, IntegerType))))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq.sorted == Seq("a", "b"))
    assert(predicate1.describe.equals("(a = 1) AND (b = 1)"))

    val v1Filter = V1And(EqualTo("a", 1), EqualTo("b", 1))
    assert(v1Filter.toV2 == predicate1)
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)

    val predicate3 = new And(
      new Predicate("=", Array[Expression](ref("a"), LiteralValue(1, IntegerType))),
      new Predicate("=", Array[Expression](LiteralValue(1, IntegerType),
        LiteralValue(1, IntegerType))))
    assert(PredicateUtils.toV1(predicate3) == None)
  }

  test("Or") {
    val predicate1 = new Or(
      new Predicate("=", Array[Expression](ref("a"), LiteralValue(1, IntegerType))),
      new Predicate("=", Array[Expression](ref("b"), LiteralValue(1, IntegerType))))
    val predicate2 = new Or(
      new Predicate("=", Array[Expression](ref("a"), LiteralValue(1, IntegerType))),
      new Predicate("=", Array[Expression](ref("b"), LiteralValue(1, IntegerType))))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq.sorted == Seq("a", "b"))
    assert(predicate1.describe.equals("(a = 1) OR (b = 1)"))

    val v1Filter = V1Or(EqualTo("a", 1), EqualTo("b", 1))
    assert(v1Filter.toV2.equals(predicate1))
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)

    val left = new Predicate("=", Array[Expression](ref("a"), LiteralValue(1, IntegerType)))
    val predicate3 = new Or(left,
      new Predicate("=", Array[Expression](LiteralValue(1, IntegerType))))
    assert(PredicateUtils.toV1(predicate3) == None)

    val predicate4 = new Or(
      new Predicate("=", Array[Expression](LiteralValue(1, IntegerType))),
      new Predicate("=", Array[Expression](LiteralValue(1, IntegerType))))
    assert(PredicateUtils.toV1(predicate4) == None)
  }

  Seq("STARTS_WITH", "ENDS_WITH", "CONTAINS").foreach { predicateName =>
    test(s"$predicateName descriptions preserve collated string literals") {
      for {
        collation <- Seq("UTF8_LCASE", "UNICODE_CI")
        value <- Seq("", "a", "abc", "it's", "a%b_c", "a\\b")
      } {
        val string = UTF8String.fromString(value)
        val predicate = new Predicate(predicateName,
          Array[Expression](ref("a"), LiteralValue(string, StringType(collation))))
        val binaryPredicate = new Predicate(predicateName,
          Array[Expression](ref("a"), LiteralValue(string, StringType)))
        assert(predicate.describe() == binaryPredicate.describe())
      }
    }
  }

  test("StringStartsWith") {
    val literal = LiteralValue(UTF8String.fromString("str"), StringType)
    val predicate1 = new Predicate("STARTS_WITH",
      Array[Expression](ref("a"), literal))
    val predicate2 = new Predicate("STARTS_WITH",
      Array[Expression](ref("a"), literal))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals(raw"a LIKE 'str%' ESCAPE '\'"))

    val v1Filter = StringStartsWith("a", "str")
    assert(v1Filter.toV2.equals(predicate1))
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }

  test("StringEndsWith") {
    val literal = LiteralValue(UTF8String.fromString("str"), StringType)
    val predicate1 = new Predicate("ENDS_WITH",
      Array[Expression](ref("a"), literal))
    val predicate2 = new Predicate("ENDS_WITH",
      Array[Expression](ref("a"), literal))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals(raw"a LIKE '%str' ESCAPE '\'"))

    val v1Filter = StringEndsWith("a", "str")
    assert(v1Filter.toV2.equals(predicate1))
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }

  test("StringContains") {
    val literal = LiteralValue(UTF8String.fromString("str"), StringType)
    val predicate1 = new Predicate("CONTAINS",
      Array[Expression](ref("a"), literal))
    val predicate2 = new Predicate("CONTAINS",
      Array[Expression](ref("a"), literal))
    assert(predicate1.equals(predicate2))
    assert(predicate1.references.map(_.describe()).toSeq == Seq("a"))
    assert(predicate1.describe.equals(raw"a LIKE '%str%' ESCAPE '\'"))

    val v1Filter = StringContains("a", "str")
    assert(v1Filter.toV2.equals(predicate1))
    assert(PredicateUtils.toV1(predicate1).get == v1Filter)
    assert(PredicateUtils.toV1(v1Filter.toV2).get == v1Filter)
    assert(PredicateUtils.toV1(predicate1).get.toV2 == predicate1)
  }
}

object V2PredicateSuite {
  private[sql] def ref(parts: String*): FieldReference = {
    new FieldReference(parts)
  }
}
