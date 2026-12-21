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

import org.scalatest.BeforeAndAfter

import org.apache.spark.sql.catalyst.catalog.{InMemoryCatalog, SessionCatalog}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.Literal.{FalseLiteral, TrueLiteral}
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, Project, Union}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._


class DecimalPrecisionSuite extends AnalysisTest with BeforeAndAfter {
  private val catalog = new SessionCatalog(new InMemoryCatalog, EmptyFunctionRegistry)
  private val analyzer = new Analyzer(catalog)

  private val relation = LocalRelation(
    AttributeReference("i", IntegerType)(),
    AttributeReference("d1", DecimalType(2, 1))(),
    AttributeReference("d2", DecimalType(5, 2))(),
    AttributeReference("u", DecimalType.SYSTEM_DEFAULT)(),
    AttributeReference("f", FloatType)(),
    AttributeReference("b", DoubleType)()
  )

  private val i: Expression = UnresolvedAttribute("i")
  private val d1: Expression = UnresolvedAttribute("d1")
  private val d2: Expression = UnresolvedAttribute("d2")
  private val u: Expression = UnresolvedAttribute("u")
  private val f: Expression = UnresolvedAttribute("f")
  private val b: Expression = UnresolvedAttribute("b")

  private def checkType(expression: Expression, expectedType: DataType): Unit = {
    val plan = Project(Seq(Alias(expression, "c")()), relation)
    assert(analyzer.execute(plan).schema.fields(0).dataType === expectedType)
  }

  private def checkComparison(expression: Expression, expectedType: DataType): Unit = {
    val plan = Project(Alias(expression, "c")() :: Nil, relation)
    val comparison = analyzer.execute(plan).collect {
      case Project(Alias(e: BinaryComparison, _) :: Nil, _) => e
    }.head
    // Only add necessary cast.
    assert(comparison.left.children.forall(_.dataType !== expectedType))
    assert(comparison.right.children.forall(_.dataType !== expectedType))
    assert(comparison.left.dataType === expectedType)
    assert(comparison.right.dataType === expectedType)
  }

  private def checkUnion(left: Expression, right: Expression, expectedType: DataType): Unit = {
    val plan =
      Union(Project(Seq(Alias(left, "l")()), relation),
        Project(Seq(Alias(right, "r")()), relation))
    val (l, r) = analyzer.execute(plan).collect {
      case Union(Seq(child1, child2), _, _) => (child1.output.head, child2.output.head)
    }.head
    assert(l.dataType === expectedType)
    assert(r.dataType === expectedType)
  }

  test("basic operations") {
    checkType(Add(d1, d2), DecimalType(6, 2))
    checkType(Subtract(d1, d2), DecimalType(6, 2))
    checkType(Multiply(d1, d2), DecimalType(8, 3))
    checkType(Divide(d1, d2), DecimalType(10, 7))
    checkType(Divide(d2, d1), DecimalType(10, 6))
    checkType(Remainder(d1, d2), DecimalType(3, 2))
    checkType(Remainder(d2, d1), DecimalType(3, 2))
    checkType(Sum(d1), DecimalType(12, 1))
    checkType(Average(d1), DecimalType(6, 5))

    checkType(Add(Add(d1, d2), d1), DecimalType(7, 2))
    checkType(Add(Add(d1, d1), d1), DecimalType(4, 1))
    checkType(Add(d1, Add(d1, d1)), DecimalType(4, 1))
    checkType(Add(Add(Add(d1, d2), d1), d2), DecimalType(8, 2))
    checkType(Add(Add(d1, d2), Add(d1, d2)), DecimalType(7, 2))
    checkType(Subtract(Subtract(d2, d1), d1), DecimalType(7, 2))
    checkType(Multiply(Multiply(d1, d1), d2), DecimalType(11, 4))
    checkType(Divide(d2, Add(d1, d1)), DecimalType(10, 6))
    checkType(Sum(Add(d1, d1)), DecimalType(13, 1))
  }

  test("Comparison operations") {
    checkComparison(EqualTo(i, d1), DecimalType(11, 1))
    checkComparison(EqualNullSafe(d2, d1), DecimalType(5, 2))
    checkComparison(LessThan(i, d1), DecimalType(11, 1))
    checkComparison(LessThanOrEqual(d1, d2), DecimalType(5, 2))
    checkComparison(GreaterThan(d2, u), DecimalType.SYSTEM_DEFAULT)
    checkComparison(GreaterThanOrEqual(d1, f), DoubleType)
    checkComparison(GreaterThan(d2, d2), DecimalType(5, 2))
  }

  test("SPARK-62676: comparison whose common decimal type rounds an operand compares exactly") {
    val a = $"a".decimal(38, 6)
    val c = $"c".decimal(38, 3)
    val d = $"d".decimal(20, 3)
    val q = $"q".long
    val e = $"e".decimal(38, 20)
    val m = AttributeReference("m", MapType(DecimalType(38, 6), IntegerType))()
    val relation = LocalRelation(a, c, d, q, e, m)
    def analyze(expression: Expression): Expression = {
      val plan = withSQLConf(SQLConf.LEGACY_RETAIN_FRACTION_DIGITS_FIRST.key -> "false") {
        analyzer.execute(Project(Alias(expression, "x")() :: Nil, relation))
      }
      plan.asInstanceOf[Project].projectList.head.asInstanceOf[Alias].child
    }
    def withTimeZones(expression: Expression): Expression = expression.transform {
      case cast: Cast => cast.withTimeZone(conf.sessionLocalTimeZone)
    }
    def checkExact(comparison: Expression, expected: Expression): Unit = analyze(comparison) match {
      case ExactDecimalComparison(original, exact) =>
        assert(original.getClass == comparison.getClass)
        assert(exact == withTimeZones(expected))
      case other => fail(s"$comparison was not rewritten to compare exactly: $other")
    }
    // The common type of `a` and `c` is DECIMAL(38, 3), which rounds `a`.
    def floor(e: Expression, scale: Int): Expression = ExactDecimalBound(e, Literal(scale), false)
    def ceil(e: Expression, scale: Int): Expression = ExactDecimalBound(e, Literal(scale), true)
    // The bounds round straight to the common type, so they need no cast to it.
    val floorA = floor(a, 3)
    val ceilA = ceil(a, 3)
    assert(floorA.dataType == DecimalType(38, 3) && ceilA.dataType == DecimalType(38, 3))
    // Each keeps the rounding cast comparison, with < and > relaxed, after the exact bound, which
    // a broadcast range join takes as its range key.
    val castA = Cast(a, DecimalType(38, 3))
    checkExact(LessThan(a, c), And(LessThan(floorA, c), LessThanOrEqual(castA, c)))
    checkExact(GreaterThanOrEqual(a, c),
      And(GreaterThanOrEqual(floorA, c), GreaterThanOrEqual(castA, c)))
    checkExact(GreaterThan(a, c), And(GreaterThan(ceilA, c), GreaterThanOrEqual(castA, c)))
    checkExact(LessThanOrEqual(a, c), And(LessThanOrEqual(ceilA, c), LessThanOrEqual(castA, c)))
    checkExact(LessThan(c, a), And(LessThan(c, ceilA), LessThanOrEqual(c, castA)))
    checkExact(GreaterThanOrEqual(c, a),
      And(GreaterThanOrEqual(c, ceilA), GreaterThanOrEqual(c, castA)))
    checkExact(GreaterThan(c, a), And(GreaterThan(c, floorA), GreaterThanOrEqual(c, castA)))
    checkExact(LessThanOrEqual(c, a), And(LessThanOrEqual(c, floorA), LessThanOrEqual(c, castA)))
    // An inequality whose rounded operand is a constant compares only the bound, a constant.
    val constantOperand = Literal(BigDecimal("1.0005"))
    checkExact(LessThan(c, constantOperand), LessThan(c, ceil(constantOperand, 3)))
    // An equality bounds the rounded operand, and its cast equality is its only equi-join key.
    def equalBounds(floor: Expression, ceil: Expression, other: Expression): Expression =
      And(GreaterThanOrEqual(floor, other), LessThanOrEqual(ceil, other))
    checkExact(EqualTo(a, c), And(EqualTo(castA, c), equalBounds(floorA, ceilA, c)))
    checkExact(EqualNullSafe(c, a), And(EqualNullSafe(c, castA),
      Coalesce(Seq(equalBounds(floorA, ceilA, c), And(IsNull(a), IsNull(c))))))
    // The exact null-safe term is exact on its own, without the cast comparison beside it.
    analyze(EqualNullSafe(a, c)) match {
      case ExactDecimalComparison(_, And(_, exactTerm)) =>
        def evaluate(aValue: Option[String], cValue: Option[String]): Any = {
          def literal(value: Option[String], scale: Int): Literal = Literal.create(
            value.map(v => Decimal(BigDecimal(v), 38, scale)).orNull, DecimalType(38, scale))
          exactTerm.transform {
            case attribute: AttributeReference if attribute.name == "a" => literal(aValue, 6)
            case attribute: AttributeReference if attribute.name == "c" => literal(cValue, 3)
          }.eval()
        }
        assert(evaluate(None, Some("1.001")) == false)
        assert(evaluate(Some("1.000500"), None) == false)
        assert(evaluate(None, None) == true)
        assert(evaluate(Some("1.000500"), Some("1.001")) == false)
        assert(evaluate(Some("1.001000"), Some("1.001")) == true)
      case other => fail(s"<=> was not rewritten to compare exactly: $other")
    }
    // IN keeps an IN when it rounds only the value, of foldable items, or only literal items.
    def decimal(value: String): Literal = Literal(BigDecimal(value))
    val constant = Cast(decimal("1.001"), DecimalType(38, 3))
    val constantItems = Seq(constant, Cast(decimal("1.5"), DecimalType(38, 3)))
    // The value-rounded IN reads the floor once, so it needs no With, whatever
    // spark.sql.alwaysInlineCommonExpr is.
    Seq("true", "false").foreach { alwaysInline =>
      withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> alwaysInline) {
        checkExact(In(a, Seq(constant, decimal("1.5"))), And(In(castA, constantItems),
          Or(EqualNullSafe(floor(a, 3), ceil(a, 3)),
            Or(LessThan(constant, constant), LessThan(decimal("1.5"), decimal("1.5"))))))
      }
    }
    // An integral item is cast once, straight to the common type, and its no-match term compares
    // the item itself.
    val castTwo = Cast(Literal(2), DecimalType(38, 3))
    checkExact(In(a, Seq(constant, Literal(2))), And(In(castA, Seq(constant, castTwo)),
      Or(EqualNullSafe(floor(a, 3), ceil(a, 3)),
        Or(LessThan(constant, constant), LessThan(Literal(2), Literal(2))))))
    // A value-rounded IN with a column item compares the value with each item exactly, so that
    // every exact check refers to the items too.
    checkExact(In(a, Seq(c, d)), And(In(castA, Seq(c, Cast(d, DecimalType(38, 3)))),
      Or(equalBounds(floorA, ceilA, c), EqualTo(a, Cast(d, DecimalType(38, 6))))))
    // The literals that cannot equal the value are dropped, each leaving a no-match term.
    checkExact(In(c, Seq(decimal("1.0005"), decimal("1.5"), decimal("2.0000"))),
      Or(In(c, Seq(Cast(decimal("1.5"), DecimalType(38, 3)),
        Cast(decimal("2.0000"), DecimalType(38, 3)))),
        LessThan(decimal("1.0005"), decimal("1.0005"))))
    checkExact(In(c, Seq(decimal("1.0005"))),
      Or(LessThan(c, c), LessThan(decimal("1.0005"), decimal("1.0005"))))
    // A typed NULL literal item is kept, as a NULL of the common type.
    val typedNull = Literal(null, DecimalType(38, 18))
    checkExact(In(c, Seq(typedNull)), In(c, Seq(Cast(typedNull, DecimalType(38, 3)))))
    // Otherwise it becomes an OR of exact equalities.
    // Its equalities have no cast equality, which in a one-item list would be an equi-join key.
    checkExact(In(c, Seq(a)), And(In(c, Seq(castA)), equalBounds(floorA, ceilA, c)))
    val literal = decimal("1.0000005")
    val castLiteral = Cast(literal, DecimalType(38, 3))
    checkExact(In(a, Seq(c, literal)), And(In(castA, Seq(c, castLiteral)),
      Or(equalBounds(floorA, ceilA, c),
        equalBounds(floor(literal, 6), ceil(literal, 6), a))))
    // BIGINT is DECIMAL(20, 0), and its common type with DECIMAL(38, 20) is DECIMAL(38, 18).
    val decimalQ = Cast(Cast(q, DecimalType(20, 0)), DecimalType(38, 18))
    checkExact(LessThan(q, e), And(LessThan(decimalQ, ceil(e, 18)),
      LessThanOrEqual(decimalQ, Cast(e, DecimalType(38, 18)))))
    // `map_contains_key` casts the key to the map's key type where that is exact, and otherwise
    // finds no match.
    val noMatch = LessThan(Size(m, legacySizeOfNull = false), Literal(0))
    checkExact(MapContainsKey(m, c),
      If(Or(IsNull(c), LessThan(Abs(c), Literal(Decimal(BigDecimal(10).pow(32), 38, 3),
        DecimalType(38, 3)))), ArrayContains(MapKeys(m), Cast(c, DecimalType(38, 6))), noMatch))
    val longMap = AttributeReference("lm", MapType(LongType, IntegerType), nullable = false)()
    def analyzeWithLongMap(expression: Expression): Expression = {
      val plan = withSQLConf(SQLConf.LEGACY_RETAIN_FRACTION_DIGITS_FIRST.key -> "false") {
        analyzer.execute(Project(Alias(expression, "x")() :: Nil, LocalRelation(e, longMap)))
      }
      plan.asInstanceOf[Project].projectList.head.asInstanceOf[Alias].child
    }
    assert(analyzeWithLongMap(MapContainsKey(longMap, e)) ==
      ExactDecimalComparison(MapContainsKey(longMap, e), withTimeZones(
        If(Or(IsNull(e), EqualTo(RoundFloor(e, Literal(0)), RoundCeil(e, Literal(0)))),
          ArrayContains(MapKeys(longMap), Cast(e, LongType)),
          LessThan(Size(longMap, legacySizeOfNull = false), Literal(0))))))

    // The bounds are as nullable as their operand when they round to fewer, non-negative
    // fraction digits that the result type holds, and nullable otherwise.
    assert(!floor(Literal(Decimal(BigDecimal("1.0005"), 38, 6)), 3).nullable)
    assert(!ceil(a.withNullability(false), 3).nullable)
    assert(ceil(a.withNullability(true), 3).nullable)
    assert(ceil(a.withNullability(false), -1).nullable)

    // A common type that fits in the max precision does not round.
    assert(analyze(EqualTo(a, d)) == withTimeZones(EqualTo(a, Cast(d, DecimalType(38, 6)))))
    assert(analyze(In(c, Seq(d))) == withTimeZones(In(c, Seq(Cast(d, DecimalType(38, 3))))))
    // A nondeterministic operand keeps the cast to the common type.
    val random = Cast(Rand(Literal(1L)), DecimalType(38, 6))
    Seq(EqualTo(random, c), LessThan(random, c), In(random, Seq(c))).foreach { comparison =>
      assert(!analyze(comparison).exists(_.isInstanceOf[ExactDecimalComparison]), comparison)
      assert(analyze(comparison).exists {
        case Cast(child, DecimalType.Fixed(38, 3), _, _) => child == withTimeZones(random)
        case _ => false
      }, comparison)
    }
    // The legacy common type keeps fraction digits, so it does not round.
    withSQLConf(SQLConf.LEGACY_RETAIN_FRACTION_DIGITS_FIRST.key -> "true") {
      val plan = analyzer.execute(Project(Alias(EqualTo(a, c), "x")() :: Nil, relation))
      assert(plan.asInstanceOf[Project].projectList.head.asInstanceOf[Alias].child ==
        withTimeZones(EqualTo(a, Cast(c, DecimalType(38, 6)))))
    }
  }

  test("decimal precision for union") {
    checkUnion(d1, i, DecimalType(11, 1))
    checkUnion(i, d2, DecimalType(12, 2))
    checkUnion(d1, d2, DecimalType(5, 2))
    checkUnion(d2, d1, DecimalType(5, 2))
    checkUnion(d1, f, DoubleType)
    checkUnion(f, d2, DoubleType)
    checkUnion(d1, b, DoubleType)
    checkUnion(b, d2, DoubleType)
    checkUnion(d1, u, DecimalType.SYSTEM_DEFAULT)
    checkUnion(u, d2, DecimalType.SYSTEM_DEFAULT)
  }

  test("bringing in primitive types") {
    checkType(Add(d1, i), DecimalType(12, 1))
    checkType(Add(d1, f), DoubleType)
    checkType(Add(i, d1), DecimalType(12, 1))
    checkType(Add(f, d1), DoubleType)
    checkType(Add(d1, Cast(i, LongType)), DecimalType(22, 1))
    checkType(Add(d1, Cast(i, ShortType)), DecimalType(7, 1))
    checkType(Add(d1, Cast(i, ByteType)), DecimalType(5, 1))
    checkType(Add(d1, Cast(i, DoubleType)), DoubleType)
  }

  test("maximum decimals") {
    for (expr <- Seq(d1, d2, i, u)) {
      checkType(Add(expr, u), DecimalType(38, 17))
      checkType(Subtract(expr, u), DecimalType(38, 17))
    }

    checkType(Multiply(d1, u), DecimalType(38, 16))
    checkType(Multiply(d2, u), DecimalType(38, 14))
    checkType(Multiply(i, u), DecimalType(38, 7))
    checkType(Multiply(u, u), DecimalType(38, 6))

    checkType(Divide(u, d1), DecimalType(38, 17))
    checkType(Divide(u, d2), DecimalType(38, 16))
    checkType(Divide(u, i), DecimalType(38, 18))
    checkType(Divide(u, u), DecimalType(38, 6))

    checkType(Remainder(d1, u), DecimalType(19, 18))
    checkType(Remainder(d2, u), DecimalType(21, 18))
    checkType(Remainder(i, u), DecimalType(28, 18))
    checkType(Remainder(u, u), DecimalType.SYSTEM_DEFAULT)

    for (expr <- Seq(f, b)) {
      checkType(Add(expr, u), DoubleType)
      checkType(Subtract(expr, u), DoubleType)
      checkType(Multiply(expr, u), DoubleType)
      checkType(Divide(expr, u), DoubleType)
      checkType(Remainder(expr, u), DoubleType)
    }
  }

  test("DecimalType.isWiderThan") {
    val d0 = DecimalType(2, 0)
    val d1 = DecimalType(2, 1)
    val d2 = DecimalType(5, 2)
    val d3 = DecimalType(15, 3)
    val d4 = DecimalType(25, 4)

    assert(d0.isWiderThan(d1) === false)
    assert(d1.isWiderThan(d0) === false)
    assert(d1.isWiderThan(d2) === false)
    assert(d2.isWiderThan(d1))
    assert(d2.isWiderThan(d3) === false)
    assert(d3.isWiderThan(d2))
    assert(d4.isWiderThan(d3))

    assert(d1.isWiderThan(ByteType) === false)
    assert(d2.isWiderThan(ByteType))
    assert(d2.isWiderThan(ShortType) === false)
    assert(d3.isWiderThan(ShortType))
    assert(d3.isWiderThan(IntegerType))
    assert(d3.isWiderThan(LongType) === false)
    assert(d4.isWiderThan(LongType))
    assert(d4.isWiderThan(FloatType) === false)
    assert(d4.isWiderThan(DoubleType) === false)
  }

  test("strength reduction for integer/decimal comparisons - basic test") {
    Seq(ByteType, ShortType, IntegerType, LongType).foreach { dt =>
      val int = AttributeReference("a", dt)()

      ruleTest(int > Literal(Decimal(4)), int > Literal(4L))
      ruleTest(int > Literal(Decimal(4.7)), int > Literal(4L))

      ruleTest(int >= Literal(Decimal(4)), int >= Literal(4L))
      ruleTest(int >= Literal(Decimal(4.7)), int >= Literal(5L))

      ruleTest(int < Literal(Decimal(4)), int < Literal(4L))
      ruleTest(int < Literal(Decimal(4.7)), int < Literal(5L))

      ruleTest(int <= Literal(Decimal(4)), int <= Literal(4L))
      ruleTest(int <= Literal(Decimal(4.7)), int <= Literal(4L))

      ruleTest(Literal(Decimal(4)) > int, Literal(4L) > int)
      ruleTest(Literal(Decimal(4.7)) > int, Literal(5L) > int)

      ruleTest(Literal(Decimal(4)) >= int, Literal(4L) >= int)
      ruleTest(Literal(Decimal(4.7)) >= int, Literal(4L) >= int)

      ruleTest(Literal(Decimal(4)) < int, Literal(4L) < int)
      ruleTest(Literal(Decimal(4.7)) < int, Literal(4L) < int)

      ruleTest(Literal(Decimal(4)) <= int, Literal(4L) <= int)
      ruleTest(Literal(Decimal(4.7)) <= int, Literal(5L) <= int)

    }
  }

  test("strength reduction for integer/decimal comparisons - overflow test") {
    val maxValue = Literal(Decimal(Long.MaxValue))
    val overflow = Literal(Decimal(Long.MaxValue) + Decimal(0.1))
    val minValue = Literal(Decimal(Long.MinValue))
    val underflow = Literal(Decimal(Long.MinValue) - Decimal(0.1))

    Seq(ByteType, ShortType, IntegerType, LongType).foreach { dt =>
      val int = AttributeReference("a", dt)()

      ruleTest(int > maxValue, int > Literal(Long.MaxValue))
      ruleTest(int > overflow, FalseLiteral)
      ruleTest(int > minValue, int > Literal(Long.MinValue))
      ruleTest(int > underflow, TrueLiteral)

      ruleTest(int >= maxValue, int >= Literal(Long.MaxValue))
      ruleTest(int >= overflow, FalseLiteral)
      ruleTest(int >= minValue, int >= Literal(Long.MinValue))
      ruleTest(int >= underflow, TrueLiteral)

      ruleTest(int < maxValue, int < Literal(Long.MaxValue))
      ruleTest(int < overflow, TrueLiteral)
      ruleTest(int < minValue, int < Literal(Long.MinValue))
      ruleTest(int < underflow, FalseLiteral)

      ruleTest(int <= maxValue, int <= Literal(Long.MaxValue))
      ruleTest(int <= overflow, TrueLiteral)
      ruleTest(int <= minValue, int <= Literal(Long.MinValue))
      ruleTest(int <= underflow, FalseLiteral)

      ruleTest(maxValue > int, Literal(Long.MaxValue) > int)
      ruleTest(overflow > int, TrueLiteral)
      ruleTest(minValue > int, Literal(Long.MinValue) > int)
      ruleTest(underflow > int, FalseLiteral)

      ruleTest(maxValue >= int, Literal(Long.MaxValue) >= int)
      ruleTest(overflow >= int, TrueLiteral)
      ruleTest(minValue >= int, Literal(Long.MinValue) >= int)
      ruleTest(underflow >= int, FalseLiteral)

      ruleTest(maxValue < int, Literal(Long.MaxValue) < int)
      ruleTest(overflow < int, FalseLiteral)
      ruleTest(minValue < int, Literal(Long.MinValue) < int)
      ruleTest(underflow < int, TrueLiteral)

      ruleTest(maxValue <= int, Literal(Long.MaxValue) <= int)
      ruleTest(overflow <= int, FalseLiteral)
      ruleTest(minValue <= int, Literal(Long.MinValue) <= int)
      ruleTest(underflow <= int, TrueLiteral)
    }
  }

  test("SPARK-24468: operations on decimals with negative scale") {
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      val a = AttributeReference("a", DecimalType(3, -10))()
      val b = AttributeReference("b", DecimalType(1, -1))()
      val c = AttributeReference("c", DecimalType(35, 1))()
      checkType(Multiply(a, b), DecimalType(5, -11))
      checkType(Multiply(a, c), DecimalType(38, -9))
      checkType(Multiply(b, c), DecimalType(37, 0))
    }
  }

  /** strength reduction for integer/decimal comparisons */
  def ruleTest(initial: Expression, transformed: Expression): Unit = {
    val testRelation = LocalRelation(AttributeReference("a", IntegerType)())
    comparePlans(
      DecimalPrecision(Project(Seq(Alias(initial, "a")()), testRelation)),
      Project(Seq(Alias(transformed, "a")()), testRelation))
  }
}
