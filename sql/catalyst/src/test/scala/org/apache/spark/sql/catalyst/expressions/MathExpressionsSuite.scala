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

import java.nio.charset.StandardCharsets
import java.time.{Duration, LocalTime, Period}
import java.time.temporal.ChronoUnit

import com.google.common.math.LongMath

import org.apache.spark.{SparkArithmeticException, SparkFunSuite}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCoercion.implicitCast
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, GenerateMutableProjection}
import org.apache.spark.sql.catalyst.optimizer.SimpleTestOptimizer
import org.apache.spark.sql.catalyst.plans.logical.{OneRowRelation, Project}
import org.apache.spark.sql.catalyst.util.{StoredExpressionText, V2ExpressionBuilder}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class MathExpressionsSuite extends SparkFunSuite with ExpressionEvalHelper {

  import IntegralLiteralTestUtils._

  /**
   * Used for testing leaf math expressions.
   *
   * @param e expression
   * @param c The constants in scala.math
   * @tparam T Generic type for primitives
   */
  private def testLeaf[T](
      e: () => Expression,
      c: T): Unit = {
    checkEvaluation(e(), c, EmptyRow)
    checkEvaluation(e(), c, create_row(null))
  }

  /**
   * Used for testing unary math expressions.
   *
   * @param c expression
   * @param f The functions in scala.math or elsewhere used to generate expected results
   * @param domain The set of values to run the function with
   * @param expectNull Whether the given values should return null or not
   * @param expectNaN Whether the given values should eval to NaN or not
   * @tparam T Generic type for primitives
   * @tparam U Generic type for the output of the given function `f`
   */
  private def testUnary[T, U](
      c: Expression => Expression,
      f: T => U,
      domain: Iterable[T] = (-20 to 20).map(_ * 0.1),
      expectNull: Boolean = false,
      expectNaN: Boolean = false,
      evalType: DataType = DoubleType): Unit = {
    if (expectNull) {
      domain.foreach { value =>
        checkEvaluation(c(Literal(value)), null, EmptyRow)
      }
    } else if (expectNaN) {
      domain.foreach { value =>
        checkNaN(c(Literal(value)), EmptyRow)
      }
    } else {
      domain.foreach { value =>
        checkEvaluation(c(Literal(value)), f(value), EmptyRow)
      }
    }
    checkEvaluation(c(Literal.create(null, evalType)), null, create_row(null))
  }

  /**
   * Used for testing binary math expressions.
   *
   * @param c The DataFrame function
   * @param f The functions in scala.math
   * @param domain The set of values to run the function with
   * @param expectNull Whether the given values should return null or not
   * @param expectNaN Whether the given values should eval to NaN or not
   */
  private def testBinary(
      c: (Expression, Expression) => Expression,
      f: (Double, Double) => Double,
      domain: Iterable[(Double, Double)] = (-20 to 20).map(v => (v * 0.1, v * -0.1)),
      expectNull: Boolean = false, expectNaN: Boolean = false): Unit = {
    if (expectNull) {
      domain.foreach { case (v1, v2) =>
        checkEvaluation(c(Literal(v1), Literal(v2)), null, create_row(null))
      }
    } else if (expectNaN) {
      domain.foreach { case (v1, v2) =>
        checkNaN(c(Literal(v1), Literal(v2)), EmptyRow)
      }
    } else {
      domain.foreach { case (v1, v2) =>
        checkEvaluation(c(Literal(v1), Literal(v2)), f(v1 + 0.0, v2 + 0.0), EmptyRow)
        checkEvaluation(c(Literal(v2), Literal(v1)), f(v2 + 0.0, v1 + 0.0), EmptyRow)
      }
    }
    checkEvaluation(c(Literal.create(null, DoubleType), Literal(1.0)), null, create_row(null))
    checkEvaluation(c(Literal(1.0), Literal.create(null, DoubleType)), null, create_row(null))
  }

  private def checkNaN(
    expression: Expression, inputRow: InternalRow = EmptyRow): Unit = {
    checkNaNWithoutCodegen(expression, inputRow)
    checkNaNWithGeneratedProjection(expression, inputRow)
    checkNaNWithOptimization(expression, inputRow)
  }

  private def checkNaNWithoutCodegen(
    expression: Expression,
    inputRow: InternalRow = EmptyRow): Unit = {
    val actual = try evaluateWithoutCodegen(expression, inputRow) catch {
      case e: Exception => fail(s"Exception evaluating $expression", e)
    }
    if (!actual.asInstanceOf[Double].isNaN) {
      fail(s"Incorrect evaluation (codegen off): $expression, " +
        s"actual: $actual, " +
        s"expected: NaN")
    }
  }

  private def checkNaNWithGeneratedProjection(
    expression: Expression,
    inputRow: InternalRow = EmptyRow): Unit = {

    val plan =
      GenerateMutableProjection.generate(Alias(expression, s"Optimized($expression)")() :: Nil)

    val actual = plan(inputRow).get(0, expression.dataType)
    if (!actual.asInstanceOf[Double].isNaN) {
      fail(s"Incorrect Evaluation: $expression, actual: $actual, expected: NaN")
    }
  }

  private def checkNaNWithOptimization(
    expression: Expression,
    inputRow: InternalRow = EmptyRow): Unit = {
    val plan = Project(Alias(expression, s"Optimized($expression)")() :: Nil, OneRowRelation())
    val optimizedPlan = SimpleTestOptimizer.execute(plan)
    checkNaNWithoutCodegen(optimizedPlan.expressions.head, inputRow)
  }

  test("conv") {
    Seq(true, false).foreach { ansiEnabled =>
      checkEvaluation(Conv(Literal("3"), Literal(10), Literal(2), ansiEnabled), "11")
      checkEvaluation(Conv(Literal("-15"), Literal(10), Literal(-16), ansiEnabled), "-F")
      checkEvaluation(
        Conv(Literal("-15"), Literal(10), Literal(16), ansiEnabled), "FFFFFFFFFFFFFFF1")
      checkEvaluation(Conv(Literal("big"), Literal(36), Literal(16), ansiEnabled), "3A48")
      checkEvaluation(Conv(Literal.create(null, StringType), Literal(36), Literal(16), ansiEnabled),
        null)
      checkEvaluation(
        Conv(Literal("3"), Literal.create(null, IntegerType), Literal(16), ansiEnabled), null)
      checkEvaluation(
        Conv(Literal("3"), Literal(16), Literal.create(null, IntegerType), ansiEnabled), null)
      checkEvaluation(
        Conv(Literal("1234"), Literal(10), Literal(37), ansiEnabled), null)
      checkEvaluation(
        Conv(Literal(""), Literal(10), Literal(16), ansiEnabled), null)

      // If there is an invalid digit in the number, the longest valid prefix should be converted.
      checkEvaluation(
        Conv(Literal("11abc"), Literal(10), Literal(16), ansiEnabled), "B")
    }
  }

  test("conv overflow") {
    Seq(
      ("9223372036854775807", 36, 16, "FFFFFFFFFFFFFFFF"),
      ("92233720368547758070", 10, 16, "FFFFFFFFFFFFFFFF"),
      ("-92233720368547758070", 10, 16, "FFFFFFFFFFFFFFFF"),
      ("100000000000000000000000000000000000000000000000000000000000000000", 2, 10,
        "18446744073709551615"),
      ("100000000000000000000000000000000000000000000000000000000000000000", 2, 8,
        "1777777777777777777777")
    ).foreach { case (numExpr, fromBase, toBase, expected) =>
      checkEvaluation(
       Conv(Literal(numExpr), Literal(fromBase), Literal(toBase), ansiEnabled = false), expected)
      checkExceptionInExpression[SparkArithmeticException](
        Conv(Literal(numExpr), Literal(fromBase), Literal(toBase), ansiEnabled = true),
        "Overflow in function conv()")
    }
  }

  test("e") {
    testLeaf(EulerNumber, math.E)
  }

  test("pi") {
    testLeaf(Pi, math.Pi)
  }

  test("sin") {
    withMathImplementations { strict =>
      testUnary(Sin(_),
        (x: Double) => if (strict) StrictMath.sin(x) else Math.sin(x))
      checkConsistencyBetweenInterpretedAndCodegen((e: Expression) => Sin(e), DoubleType)
    }
  }

  test("csc") {
    withMathImplementations { strict =>
      val sin = (x: Double) => if (strict) StrictMath.sin(x) else Math.sin(x)
      def f: (Double) => Double = (x: Double) => 1 / sin(x)
      testUnary(Csc(_), f)
      checkConsistencyBetweenInterpretedAndCodegen((e: Expression) => Csc(e), DoubleType)
      val nullLit = Literal.create(null, NullType)
      val intNullLit = Literal.create(null, IntegerType)
      val intLit = Literal.create(1, IntegerType)
      checkEvaluation(checkDataTypeAndCast(Csc(nullLit)), null, EmptyRow)
      checkEvaluation(checkDataTypeAndCast(Csc(intNullLit)), null, EmptyRow)
      checkEvaluation(checkDataTypeAndCast(Csc(intLit)), 1 / sin(1), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(Csc(-intLit)), 1 / sin(-1), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(Csc(0)), 1 / sin(0), EmptyRow)
    }
  }

  test("asin") {
    testUnary(Asin, math.asin, (-10 to 10).map(_ * 0.1))
    testUnary(Asin, math.asin, (11 to 20).map(_ * 0.1), expectNaN = true)
    checkConsistencyBetweenInterpretedAndCodegen(Asin, DoubleType)
  }

  test("sinh") {
    testUnary(Sinh, math.sinh)
    checkConsistencyBetweenInterpretedAndCodegen(Sinh, DoubleType)
  }

  test("asinh") {
    // fdlibm-aligned reference function
    def asinhRef(x: Double): Double = {
      val ax = Math.abs(x)
      val w = if (ax.isInfinite || ax.isNaN) {
        ax
      } else if (ax < 1.0 / (1 << 28)) {
        ax
      } else if (ax > (1 << 28)) {
        StrictMath.log(ax) + StrictMath.log(2.0)
      } else if (ax > 2.0) {
        StrictMath.log(2.0 * ax + 1.0 / (math.sqrt(x * x + 1.0) + ax))
      } else {
        StrictMath.log1p(ax + x * x / (1.0 + math.sqrt(1.0 + x * x)))
      }
      Math.copySign(w, x)
    }
    testUnary(Asinh, asinhRef)
    checkConsistencyBetweenInterpretedAndCodegen(Asinh, DoubleType)

    checkEvaluation(Asinh(Double.NegativeInfinity), Double.NegativeInfinity)

    val nullLit = Literal.create(null, NullType)
    val doubleNullLit = Literal.create(null, DoubleType)
    checkEvaluation(checkDataTypeAndCast(Asinh(nullLit)), null, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Asinh(doubleNullLit)), null, EmptyRow)
  }

  test("cos") {
    withMathImplementations { strict =>
      testUnary(Cos(_),
        (x: Double) => if (strict) StrictMath.cos(x) else Math.cos(x))
      checkConsistencyBetweenInterpretedAndCodegen((e: Expression) => Cos(e), DoubleType)
    }
  }

  test("sec") {
    withMathImplementations { strict =>
      val cos = (x: Double) => if (strict) StrictMath.cos(x) else Math.cos(x)
      def f: (Double) => Double = (x: Double) => 1 / cos(x)
      testUnary(Sec(_), f)
      checkConsistencyBetweenInterpretedAndCodegen((e: Expression) => Sec(e), DoubleType)
      val nullLit = Literal.create(null, NullType)
      val intNullLit = Literal.create(null, IntegerType)
      val intLit = Literal.create(1, IntegerType)
      checkEvaluation(checkDataTypeAndCast(Sec(nullLit)), null, EmptyRow)
      checkEvaluation(checkDataTypeAndCast(Sec(intNullLit)), null, EmptyRow)
      checkEvaluation(checkDataTypeAndCast(Sec(intLit)), 1 / cos(1), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(Sec(-intLit)), 1 / cos(-1), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(Sec(0)), 1 / cos(0), EmptyRow)
    }
  }

  test("acos") {
    testUnary(Acos, math.acos, (-10 to 10).map(_ * 0.1))
    testUnary(Acos, math.acos, (11 to 20).map(_ * 0.1), expectNaN = true)
    checkConsistencyBetweenInterpretedAndCodegen(Acos, DoubleType)
  }

  test("cosh") {
    testUnary(Cosh, math.cosh)
    checkConsistencyBetweenInterpretedAndCodegen(Cosh, DoubleType)
  }

  test("acosh") {
    // fdlibm-aligned reference function
    def acoshRef(x: Double): Double = {
      if (x < 1.0) {
        Double.NaN
      } else if (x >= (1 << 28)) {
        StrictMath.log(x) + StrictMath.log(2.0)
      } else if (x == 1.0) {
        0.0
      } else if (x > 2.0) {
        val t = x * x
        StrictMath.log(2.0 * x - 1.0 / (x + math.sqrt(t - 1.0)))
      } else {
        val t = x - 1.0
        StrictMath.log1p(t + math.sqrt(2.0 * t + t * t))
      }
    }
    testUnary(Acosh, acoshRef, (10 to 20).map(_ * 0.1))
    testUnary(Acosh, acoshRef, (-20 to 9).map(_ * 0.1), expectNaN = true)
    checkConsistencyBetweenInterpretedAndCodegen(Acosh, DoubleType)

    val nullLit = Literal.create(null, NullType)
    val doubleNullLit = Literal.create(null, DoubleType)
    checkEvaluation(checkDataTypeAndCast(Acosh(nullLit)), null, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Acosh(doubleNullLit)), null, EmptyRow)
  }

  test("tan") {
    withMathImplementations { strict =>
      testUnary(Tan(_),
        (x: Double) => if (strict) StrictMath.tan(x) else Math.tan(x))
      checkConsistencyBetweenInterpretedAndCodegen((e: Expression) => Tan(e), DoubleType)
    }
  }

  test("cot") {
    withMathImplementations { strict =>
      val tan = (x: Double) => if (strict) StrictMath.tan(x) else Math.tan(x)
      def f: (Double) => Double = (x: Double) => 1 / tan(x)
      testUnary(Cot(_), f)
      checkConsistencyBetweenInterpretedAndCodegen((e: Expression) => Cot(e), DoubleType)
      val nullLit = Literal.create(null, NullType)
      val intNullLit = Literal.create(null, IntegerType)
      val intLit = Literal.create(1, IntegerType)
      checkEvaluation(checkDataTypeAndCast(Cot(nullLit)), null, EmptyRow)
      checkEvaluation(checkDataTypeAndCast(Cot(intNullLit)), null, EmptyRow)
      checkEvaluation(checkDataTypeAndCast(Cot(intLit)), 1 / tan(1), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(Cot(-intLit)), 1 / tan(-1), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(Cot(0)), 1 / tan(0), EmptyRow)
    }
  }

  test("atan") {
    testUnary(Atan, math.atan)
    checkConsistencyBetweenInterpretedAndCodegen(Atan, DoubleType)
  }

  test("tanh") {
    withMathImplementations { strict =>
      testUnary(Tanh(_),
        (x: Double) => if (strict) StrictMath.tanh(x) else Math.tanh(x))
      checkConsistencyBetweenInterpretedAndCodegen((e: Expression) => Tanh(e), DoubleType)
    }
  }

  test("atanh") {
    // SPARK-28519: more accurate express for 1/2 * ln((1 + x) / (1 - x))
    testUnary(Atanh, (x: Double) => 0.5 * (StrictMath.log1p(x) - StrictMath.log1p(-x)))
    checkConsistencyBetweenInterpretedAndCodegen(Atanh, DoubleType)

    val nullLit = Literal.create(null, NullType)
    val doubleNullLit = Literal.create(null, DoubleType)
    checkEvaluation(checkDataTypeAndCast(Atanh(nullLit)), null, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Atanh(doubleNullLit)), null, EmptyRow)
  }

  test("toDegrees") {
    testUnary(ToDegrees, math.toDegrees)
    checkConsistencyBetweenInterpretedAndCodegen(ToDegrees, DoubleType)
  }

  test("toRadians") {
    testUnary(ToRadians, math.toRadians)
    checkConsistencyBetweenInterpretedAndCodegen(ToRadians, DoubleType)
  }

  test("cbrt") {
    withMathImplementations { strict =>
      testUnary(Cbrt(_),
        (x: Double) => if (strict) StrictMath.cbrt(x) else Math.cbrt(x))
      checkConsistencyBetweenInterpretedAndCodegen((e: Expression) => Cbrt(e), DoubleType)
    }
  }

  test("SPARK-62895: STRICT returns the java.lang.StrictMath result of sin, cos and others") {
    // The expected values are literals, so that the result is the same on every platform. The
    // java.lang.Math result of sin(0.48) and csc(0.403) differs on aarch64 and on x86-64 with
    // JDK 21 to 27, and that of cos(0.1) on x86-64. tanh(0.7) and cbrt(0.22) differ only on
    // x86-64 with JDK 24 or later, where the JVM has intrinsics for them.
    withMathImplementation("STRICT") {
      checkEvaluation(Sin(Literal(0.48)), 0.46177917554148284)
      checkEvaluation(Csc(Literal(0.403)), 2.5498510623072983)
      checkEvaluation(Cos(Literal(0.1)), 0.9950041652780257)
      checkEvaluation(Tan(Literal(0.08)), 0.08017110470807257)
      checkEvaluation(Tanh(Literal(0.7)), 0.6043677771171636)
      checkEvaluation(Cbrt(Literal(0.22)), 0.6036810736797685)
    }
  }

  test("SPARK-62895: LEGACY calls java.lang.Math for sin, cos and the others") {
    withMathImplementation("LEGACY") {
      checkEvaluation(Sin(Literal(0.48)), Math.sin(0.48))
      checkEvaluation(Csc(Literal(0.403)), 1 / Math.sin(0.403))
      checkEvaluation(Cos(Literal(0.1)), Math.cos(0.1))
      checkEvaluation(Tan(Literal(0.08)), Math.tan(0.08))
      checkEvaluation(Tanh(Literal(0.7)), Math.tanh(0.7))
      checkEvaluation(Cbrt(Literal(0.22)), Math.cbrt(0.22))
    }
  }

  test("SPARK-62895: the generated code of sin, cos and the others names the class") {
    val builders: Seq[(String, Expression => Expression, String)] = Seq(
      ("sin", Sin(_), "sin"), ("cos", Cos(_), "cos"), ("tan", Tan(_), "tan"),
      ("tanh", Tanh(_), "tanh"), ("cbrt", Cbrt(_), "cbrt"), ("sec", Sec(_), "cos"),
      ("csc", Csc(_), "sin"), ("cot", Cot(_), "tan"))
    Seq("LEGACY" -> ("java.lang.Math.", "java.lang.StrictMath."),
      "STRICT" -> ("java.lang.StrictMath.", "java.lang.Math.")).foreach {
      case (impl, (used, unused)) =>
        withMathImplementation(impl) {
          builders.foreach { case (name, build, fn) =>
            val code = build(Literal(0.1)).genCode(new CodegenContext).code.toString
            assert(code.contains(s"$used$fn("), s"$impl $name: $code should call $used$fn")
            assert(!code.contains(unused), s"$impl $name: $code should not call $unused")
          }
        }
    }
  }

  test("SPARK-62895: exp, log, pow and the others call StrictMath with both values") {
    // exp(0.271), ln(3.0), log10(0.131) and pow(0.6233, 0.579) differ between Math and
    // StrictMath on x86-64, and asinh(2.02) does as well. The expected values are those of
    // StrictMath, which these functions called before Spark 4.5 and still call.
    def asinhRef(x: Double): Double =
      Math.copySign(StrictMath.log(2.0 * x + 1.0 / (Math.sqrt(x * x + 1.0) + x)), x)
    Seq("LEGACY", "STRICT").foreach { impl =>
      withMathImplementation(impl) {
        checkEvaluation(Exp(Literal(0.271)), 1.3112750703845881)
        checkEvaluation(Log(Literal(3.0)), 1.0986122886681096)
        checkEvaluation(Log10(Literal(0.131)), StrictMath.log10(0.131))
        checkEvaluation(Pow(Literal(0.6233), Literal(0.579)), 0.7605532674534079)
        checkEvaluation(Logarithm(Literal(0.6233), Literal(0.579)),
          StrictMath.log(0.579) / StrictMath.log(0.6233))
        checkEvaluation(Asinh(Literal(2.02)), asinhRef(2.02))
        Seq[Expression](Exp(Literal(0.1)), Expm1(Literal(0.1)), Log(Literal(0.1)),
          Log2(Literal(0.1)), Log10(Literal(0.1)), Log1p(Literal(0.1)), Atanh(Literal(0.1)),
          Asinh(Literal(0.1)), Acosh(Literal(1.5)), Pow(Literal(2.0), Literal(0.1)),
          Logarithm(Literal(2.0), Literal(0.1))).foreach { e =>
          val code = e.genCode(new CodegenContext).code.toString
          assert(!code.contains("java.lang.Math.log") && !code.contains("java.lang.Math.exp") &&
            !code.contains("java.lang.Math.pow"), s"$impl: $code")
          // The generated code of asinh and acosh calls ExpressionImplUtils instead.
          if (!e.isInstanceOf[Asinh] && !e.isInstanceOf[Acosh]) {
            assert(code.contains("java.lang.StrictMath."), s"$impl: $code")
          }
        }
      }
    }
  }

  test("SPARK-62895: sin, cos and the others fix the config when they are created") {
    val fixed = withMathImplementation("STRICT") {
      Seq[Expression](Sin(Literal(0.1)), Cos(Literal(0.1)), Tan(Literal(0.1)),
        Tanh(Literal(0.1)), Cbrt(Literal(0.1)), Sec(Literal(0.1)), Csc(Literal(0.1)),
        Cot(Literal(0.1)), new Cos(Literal(0.1)))
    }
    withMathImplementation("LEGACY") {
      fixed.foreach { e =>
        assert(e.asInstanceOf[StrictMathFunction].useStrictMath, e.toString)
        // A rebuilt copy takes different children, so that the copy is not the same object.
        val rebuilt = e.withNewChildren(e.children.map(_ => Literal(0.5)))
        assert(!(rebuilt eq e), e.toString)
        assert(rebuilt.asInstanceOf[StrictMathFunction].useStrictMath, e.toString)
        // The flag does not show in the string form or the SQL text.
        assert(!e.toString.contains("true"), e.toString)
      }
      assert(!Cos(Literal(0.1)).useStrictMath)
      assert(Cos(Literal(0.1)).sql == fixed(1).sql)
      assert(Cos(Literal(0.1)).toString == fixed(1).toString)
    }
  }

  test("SPARK-62895: a stored expression is built with the default of the config") {
    withMathImplementation("STRICT") {
      assert(Sin(Literal(0.1)).useStrictMath)
      val session = SQLConf.get
      assert(StoredExpressionText.fixedConf(session).getConf(SQLConf.MATH_IMPLEMENTATION) ==
        SQLConf.MathImplementation.LEGACY)
      val stored = StoredExpressionText.withPinnedMathImplementation {
        Seq[StrictMathFunction](
          Sin(Literal(0.1)), Cos(Literal(0.1)), Tan(Literal(0.1)), Cbrt(Literal(0.1)))
      }
      assert(stored.forall(!_.useStrictMath), stored.toString)
      // The pin is for the conversion only, and the session keeps its value.
      assert(session.getConf(SQLConf.MATH_IMPLEMENTATION) == SQLConf.MathImplementation.STRICT)
    }
  }

  test("SPARK-62895: STRICT keeps sin, cos, tan, cot, tanh and cbrt from a data source") {
    val x = AttributeReference("x", DoubleType)()
    val builders: Seq[Expression => Expression] =
      Seq(Sin(_), Cos(_), Tan(_), Cot(_), Tanh(_), Cbrt(_))
    def pushed(build: Expression => Expression): Boolean =
      new V2ExpressionBuilder(build(x), isPredicate = false).build().isDefined
    withMathImplementation("LEGACY") {
      assert(builders.forall(pushed))
    }
    withMathImplementation("STRICT") {
      assert(!builders.exists(pushed))
      // The functions that are StrictMath with both values are still pushed down.
      assert(pushed(Exp(_)) && pushed(Log(_)))
    }
  }

  test("SPARK-62895: the config accepts LEGACY and STRICT only") {
    val key = SQLConf.MATH_IMPLEMENTATION.key
    assert(SQLConf.get.getConf(SQLConf.MATH_IMPLEMENTATION) == SQLConf.MathImplementation.LEGACY)
    withSQLConf(key -> "strict") {
      assert(SQLConf.get.getConf(SQLConf.MATH_IMPLEMENTATION) ==
        SQLConf.MathImplementation.STRICT)
    }
    intercept[IllegalArgumentException] {
      new SQLConf().setConfString(key, "FAST")
    }
  }

  /** Runs `f` with `spark.sql.math.implementation` set to `impl`. */
  private def withMathImplementation[T](impl: String)(f: => T): T = {
    withSQLConf(SQLConf.MATH_IMPLEMENTATION.key -> impl)(f)
  }

  /**
   * Runs `f` with `spark.sql.math.implementation` set to LEGACY, where sin, cos and the others call
   * java.lang.Math, and then to STRICT, where they call java.lang.StrictMath. The argument tells
   * whether it is STRICT.
   */
  private def withMathImplementations(f: Boolean => Unit): Unit = {
    Seq(false, true).foreach { strict =>
      withMathImplementation(if (strict) "STRICT" else "LEGACY") {
        f(strict)
      }
    }
  }

  def checkDataTypeAndCast(expression: Expression): Expression = expression match {
    case e: UnaryMathExpression => checkDataTypeAndCastUnaryMathExpression(e)
    case e: RoundBase => checkDataTypeAndCastRoundBase(e)
  }

  def checkDataTypeAndCastUnaryMathExpression(expression: UnaryMathExpression): Expression = {
    val expNew = implicitCast(expression.child, expression.inputTypes(0)).getOrElse(expression)
    expression.withNewChildren(Seq(expNew))
  }

  def checkDataTypeAndCastRoundBase(expression: RoundBase): Expression = {
    val expNewLeft = implicitCast(expression.left, expression.inputTypes(0)).getOrElse(expression)
    expression.withNewChildren(Seq(expNewLeft, expression.right))
  }

  test("ceil") {
    testUnary(Ceil(_), (d: Double) => math.ceil(d).toLong)
    checkConsistencyBetweenInterpretedAndCodegenAllowingException(
      (child: Expression) => Ceil(child),
      DoubleType)

    testUnary(Ceil(_), (d: Decimal) => d.ceil, (-20 to 20).map(x => Decimal(x * 0.1)))
    checkConsistencyBetweenInterpretedAndCodegen(
      (child: Expression) => Ceil(child),
      DecimalType(25, 3))
    checkConsistencyBetweenInterpretedAndCodegen(
      (child: Expression) => Ceil(child),
      DecimalType(25, 0))
    checkConsistencyBetweenInterpretedAndCodegen(
      (child: Expression) => Ceil(child),
      DecimalType(5, 0))

    val doublePi: Double = 3.1415
    val floatPi: Float = 3.1415f
    val longLit: Long = 12345678901234567L
    val nullLit = Literal.create(null, NullType)
    val floatNullLit = Literal.create(null, FloatType)
    checkEvaluation(checkDataTypeAndCast(Ceil(doublePi)), 4L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Ceil(floatPi)), 4L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Ceil(longLit)), longLit, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Ceil(-doublePi)), -3L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Ceil(-floatPi)), -3L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Ceil(-longLit)), -longLit, EmptyRow)

    checkEvaluation(checkDataTypeAndCast(Ceil(nullLit)), null, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Ceil(floatNullLit)), null, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Ceil(0)), 0L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Ceil(1)), 1L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Ceil(1234567890123456L)), 1234567890123456L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Ceil(0.01)), 1L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Ceil(-0.10)), 0L, EmptyRow)

    checkExceptionInExpression[SparkArithmeticException](
      Ceil(Literal(1e30), failOnError = true),
      "ARITHMETIC_OVERFLOW")
    checkEvaluation(Ceil(Literal(1e30), failOnError = false), Long.MaxValue)
  }

  test("floor") {
    testUnary(Floor(_), (d: Double) => math.floor(d).toLong)
    checkConsistencyBetweenInterpretedAndCodegenAllowingException(
      (child: Expression) => Floor(child),
      DoubleType)

    testUnary(Floor(_), (d: Decimal) => d.floor, (-20 to 20).map(x => Decimal(x * 0.1)))
    checkConsistencyBetweenInterpretedAndCodegen(
      (child: Expression) => Floor(child),
      DecimalType(25, 3))
    checkConsistencyBetweenInterpretedAndCodegen(
      (child: Expression) => Floor(child),
      DecimalType(25, 0))
    checkConsistencyBetweenInterpretedAndCodegen(
      (child: Expression) => Floor(child),
      DecimalType(5, 0))

    val doublePi: Double = 3.1415
    val floatPi: Float = 3.1415f
    val longLit: Long = 12345678901234567L
    val nullLit = Literal.create(null, NullType)
    val floatNullLit = Literal.create(null, FloatType)
    checkEvaluation(checkDataTypeAndCast(Floor(doublePi)), 3L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Floor(floatPi)), 3L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Floor(longLit)), longLit, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Floor(-doublePi)), -4L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Floor(-floatPi)), -4L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Floor(-longLit)), -longLit, EmptyRow)

    checkEvaluation(checkDataTypeAndCast(Floor(nullLit)), null, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Floor(floatNullLit)), null, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Floor(0)), 0L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Floor(1)), 1L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Floor(1234567890123456L)), 1234567890123456L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Floor(0.01)), 0L, EmptyRow)
    checkEvaluation(checkDataTypeAndCast(Floor(-0.10)), -1L, EmptyRow)

    checkExceptionInExpression[SparkArithmeticException](
      Floor(Literal(-1e30), failOnError = true),
      "ARITHMETIC_OVERFLOW")
    checkEvaluation(Floor(Literal(-1e30), failOnError = false), Long.MinValue)
  }

  test("factorial") {
    (0 to 20).foreach { value =>
      checkEvaluation(Factorial(Literal(value)), LongMath.factorial(value), EmptyRow)
    }
    checkEvaluation(Literal.create(null, IntegerType), null, create_row(null))
    checkEvaluation(Factorial(Literal(20)), 2432902008176640000L, EmptyRow)
    checkEvaluation(Factorial(Literal(21)), null, EmptyRow)
    checkConsistencyBetweenInterpretedAndCodegen(Factorial.apply _, IntegerType)
  }

  test("gcd") {
    checkEvaluation(Gcd(Literal(24L), Literal(36L)), 12L)
    checkEvaluation(Gcd(Literal(36L), Literal(24L)), 12L)
    checkEvaluation(Gcd(Literal(17L), Literal(5L)), 1L)
    // The result is non-negative regardless of the inputs' signs.
    checkEvaluation(Gcd(Literal(-24L), Literal(36L)), 12L)
    checkEvaluation(Gcd(Literal(24L), Literal(-36L)), 12L)
    checkEvaluation(Gcd(Literal(-24L), Literal(-36L)), 12L)
    // Zero is divisible by everything, so it acts as the identity.
    checkEvaluation(Gcd(Literal(0L), Literal(0L)), 0L)
    checkEvaluation(Gcd(Literal(0L), Literal(-7L)), 7L)
    checkEvaluation(Gcd(Literal(7L), Literal(0L)), 7L)
    checkEvaluation(Gcd(Literal(Long.MaxValue), Literal(Long.MaxValue)), Long.MaxValue)
    checkEvaluation(Gcd(Literal.create(null, LongType), Literal(5L)), null)
    checkEvaluation(Gcd(Literal(5L), Literal.create(null, LongType)), null)
    // The only overflowing inputs are those whose result would be -Long.MinValue. As elsewhere in
    // Spark, the overflow raises under ANSI mode and yields null otherwise.
    Seq(
      (Long.MinValue, 0L),
      (0L, Long.MinValue),
      (Long.MinValue, Long.MinValue)).foreach { case (left, right) =>
      checkExceptionInExpression[SparkArithmeticException](
        Gcd(Literal(left), Literal(right), ansiEnabled = true), "ARITHMETIC_OVERFLOW")
      checkEvaluation(Gcd(Literal(left), Literal(right), ansiEnabled = false), null)
    }
    checkEvaluation(Gcd(Literal(Long.MinValue), Literal(2L)), 2L)
    checkConsistencyBetweenInterpretedAndCodegenAllowingException(
      (left, right) => Gcd(left, right), LongType, LongType)
  }

  test("lcm") {
    checkEvaluation(Lcm(Literal(4L), Literal(6L)), 12L)
    checkEvaluation(Lcm(Literal(6L), Literal(4L)), 12L)
    checkEvaluation(Lcm(Literal(17L), Literal(5L)), 85L)
    // The result is non-negative regardless of the inputs' signs.
    checkEvaluation(Lcm(Literal(-4L), Literal(6L)), 12L)
    checkEvaluation(Lcm(Literal(4L), Literal(-6L)), 12L)
    checkEvaluation(Lcm(Literal(-4L), Literal(-6L)), 12L)
    // Zero has no non-zero multiple in common with anything.
    checkEvaluation(Lcm(Literal(0L), Literal(0L)), 0L)
    checkEvaluation(Lcm(Literal(0L), Literal(5L)), 0L)
    checkEvaluation(Lcm(Literal(5L), Literal(0L)), 0L)
    checkEvaluation(Lcm(Literal(Long.MaxValue), Literal(Long.MaxValue)), Long.MaxValue)
    checkEvaluation(Lcm(Literal.create(null, LongType), Literal(5L)), null)
    checkEvaluation(Lcm(Literal(5L), Literal.create(null, LongType)), null)
    // Dividing by the gcd before multiplying keeps a representable result in range: the naive
    // product 2^62 * 2 would overflow, while the least common multiple 2^62 does not.
    checkEvaluation(Lcm(Literal(1L << 62), Literal(2L)), 1L << 62)
    // Genuinely unrepresentable results still overflow. Long.MaxValue and Long.MaxValue - 2 are
    // both odd and differ by 2, so they are coprime and their product is far out of range.
    Seq(
      (Long.MaxValue, Long.MaxValue - 2L),
      (Long.MinValue, Long.MinValue),
      (Long.MinValue, 3L)).foreach { case (left, right) =>
      checkExceptionInExpression[SparkArithmeticException](
        Lcm(Literal(left), Literal(right), ansiEnabled = true), "ARITHMETIC_OVERFLOW")
      checkEvaluation(Lcm(Literal(left), Literal(right), ansiEnabled = false), null)
    }
    checkConsistencyBetweenInterpretedAndCodegenAllowingException(
      (left, right) => Lcm(left, right), LongType, LongType)
  }

  test("gcd and lcm input types") {
    // Narrower integral arguments are widened to BIGINT.
    checkEvaluation(Gcd(Literal(24.toByte), Literal(36.toShort)), 12L)
    checkEvaluation(Lcm(Literal(4), Literal(6L)), 12L)
    checkEvaluation(Gcd(Literal(Int.MinValue), Literal(0)), 2147483648L)
    checkEvaluation(Lcm(Literal(Int.MaxValue), Literal(Int.MaxValue - 2)),
      Int.MaxValue.toLong * (Int.MaxValue - 2))
    Seq(ByteType, ShortType, IntegerType).foreach { dt =>
      checkConsistencyBetweenInterpretedAndCodegenAllowingException(
        (left, right) => Gcd(left, right), dt, dt)
      checkConsistencyBetweenInterpretedAndCodegenAllowingException(
        (left, right) => Lcm(left, right), dt, dt)
    }
    // Fractional arguments fail type checking instead of being truncated.
    Seq(Literal(7.5), Literal(7.5f), Literal(BigDecimal("7.5"))).foreach { fractional =>
      assert(Gcd(fractional, Literal(15L)).checkInputDataTypes().isFailure)
      assert(Gcd(Literal(15L), fractional).checkInputDataTypes().isFailure)
      assert(Lcm(fractional, Literal(3L)).checkInputDataTypes().isFailure)
      assert(Lcm(Literal(3L), fractional).checkInputDataTypes().isFailure)
    }
  }

  test("rint") {
    testUnary(Rint, math.rint)
    checkConsistencyBetweenInterpretedAndCodegen(Rint, DoubleType)
  }

  test("SPARK-61175: rint returns the canonical NaN") {
    val expr = Rint(BoundReference(0, DoubleType, nullable = true))
    val canonical = java.lang.Double.doubleToRawLongBits(Double.NaN)
    // A NaN with a payload, a signalling one, and the two with the sign bit set. Every JIT tier
    // keeps the payload of the first two, so they fail without the fix wherever the test runs.
    // The sign is cleared by the interpreter and C1 but kept by C2, so the last two check the
    // sign only when the code under test has been compiled by C2.
    val nans = Seq(0x7ff8000000000001L, 0x7ff0000000000001L, 0xfff8000000000000L,
      0xfff0000000000001L).map(java.lang.Double.longBitsToDouble)
    for (nan <- nans) {
      val row = InternalRow(nan)
      // checkEvaluation compares the UnsafeRow bytes in both factory modes, which sees the bits.
      checkEvaluation(expr, Double.NaN, row)
      val interpreted = evaluateWithoutCodegen(expr, row).asInstanceOf[Double]
      assert(java.lang.Double.doubleToRawLongBits(interpreted) === canonical)
    }
    // Every other result keeps its bits, the signed zeros and the infinities included.
    for (d <- Seq(-0.0, 0.0, -0.4, 0.5, 1.5, -2.5, 1e300, Double.MinPositiveValue,
        Double.PositiveInfinity, Double.NegativeInfinity)) {
      checkEvaluation(expr, math.rint(d), InternalRow(d))
    }
  }

  test("exp") {
    testUnary(Exp, StrictMath.exp)
    checkConsistencyBetweenInterpretedAndCodegen(Exp, DoubleType)
  }

  test("expm1") {
    testUnary(Expm1, StrictMath.expm1)
    checkConsistencyBetweenInterpretedAndCodegen(Expm1, DoubleType)
  }

  test("signum") {
    testUnary[Double, Double](Signum, math.signum)
    checkConsistencyBetweenInterpretedAndCodegen(Signum, DoubleType)
  }

  test("log") {
    testUnary(Log, StrictMath.log, (1 to 20).map(_ * 0.1))
    testUnary(Log, StrictMath.log, (-5 to 0).map(_ * 0.1), expectNull = true)
    checkConsistencyBetweenInterpretedAndCodegen(Log, DoubleType)
  }

  test("log10") {
    testUnary(Log10, StrictMath.log10, (1 to 20).map(_ * 0.1))
    testUnary(Log10, StrictMath.log10, (-5 to 0).map(_ * 0.1), expectNull = true)
    checkConsistencyBetweenInterpretedAndCodegen(Log10, DoubleType)
  }

  test("log1p") {
    testUnary(Log1p, StrictMath.log1p, (0 to 20).map(_ * 0.1))
    testUnary(Log1p, StrictMath.log1p, (-10 to -1).map(_ * 1.0), expectNull = true)
    checkConsistencyBetweenInterpretedAndCodegen(Log1p, DoubleType)
  }

  test("bin") {
    testUnary(Bin, java.lang.Long.toBinaryString, (-20 to 20).map(_.toLong), evalType = LongType)

    val row = create_row(null, 12L, 123L, 1234L, -123L)
    val l1 = $"a".long.at(0)
    val l2 = $"a".long.at(1)
    val l3 = $"a".long.at(2)
    val l4 = $"a".long.at(3)
    val l5 = $"a".long.at(4)

    checkEvaluation(Bin(l1), null, row)
    checkEvaluation(Bin(l2), java.lang.Long.toBinaryString(12), row)
    checkEvaluation(Bin(l3), java.lang.Long.toBinaryString(123), row)
    checkEvaluation(Bin(l4), java.lang.Long.toBinaryString(1234), row)
    checkEvaluation(Bin(l5), java.lang.Long.toBinaryString(-123), row)

    checkEvaluation(Bin(positiveLongLit), java.lang.Long.toBinaryString(positiveLong))
    checkEvaluation(Bin(negativeLongLit), java.lang.Long.toBinaryString(negativeLong))

    checkConsistencyBetweenInterpretedAndCodegen(Bin, LongType)
  }

  test("log2") {
    def f: (Double) => Double = (x: Double) => StrictMath.log(x) / StrictMath.log(2)
    testUnary(Log2, f, (1 to 20).map(_ * 0.1))
    testUnary(Log2, f, (-5 to 0).map(_ * 1.0), expectNull = true)
    checkConsistencyBetweenInterpretedAndCodegen(Log2, DoubleType)
  }

  test("sqrt") {
    testUnary(Sqrt, math.sqrt, (0 to 20).map(_ * 0.1))
    testUnary(Sqrt, math.sqrt, (-5 to -1).map(_ * 1.0), expectNaN = true)

    checkEvaluation(Sqrt(Literal.create(null, DoubleType)), null, create_row(null))
    checkNaN(Sqrt(Literal(-1.0)), EmptyRow)
    checkNaN(Sqrt(Literal(-1.5)), EmptyRow)
    checkConsistencyBetweenInterpretedAndCodegen(Sqrt, DoubleType)
  }

  test("pow") {
    testBinary(Pow, StrictMath.pow, (-5 to 5).map(v => (v * 1.0, v * 1.0)))
    testBinary(Pow, StrictMath.pow, Seq((-1.0, 0.9), (-2.2, 1.7), (-2.2, -1.7)), expectNaN = true)
    checkConsistencyBetweenInterpretedAndCodegen(Pow, DoubleType, DoubleType)
  }

  test("shift left") {
    checkEvaluation(ShiftLeft(Literal.create(null, IntegerType), Literal(1)), null)
    checkEvaluation(ShiftLeft(Literal(21), Literal.create(null, IntegerType)), null)
    checkEvaluation(
      ShiftLeft(Literal.create(null, IntegerType), Literal.create(null, IntegerType)), null)
    checkEvaluation(ShiftLeft(Literal(21), Literal(1)), 42)

    checkEvaluation(ShiftLeft(Literal(21.toLong), Literal(1)), 42.toLong)
    checkEvaluation(ShiftLeft(Literal(-21.toLong), Literal(1)), -42.toLong)

    checkEvaluation(ShiftLeft(positiveIntLit, positiveIntLit), positiveInt << positiveInt)
    checkEvaluation(ShiftLeft(positiveIntLit, negativeIntLit), positiveInt << negativeInt)
    checkEvaluation(ShiftLeft(negativeIntLit, positiveIntLit), negativeInt << positiveInt)
    checkEvaluation(ShiftLeft(negativeIntLit, negativeIntLit), negativeInt << negativeInt)
    checkEvaluation(ShiftLeft(positiveLongLit, positiveIntLit), positiveLong << positiveInt)
    checkEvaluation(ShiftLeft(positiveLongLit, negativeIntLit), positiveLong << negativeInt)
    checkEvaluation(ShiftLeft(negativeLongLit, positiveIntLit), negativeLong << positiveInt)
    checkEvaluation(ShiftLeft(negativeLongLit, negativeIntLit), negativeLong << negativeInt)

    checkConsistencyBetweenInterpretedAndCodegen(ShiftLeft, IntegerType, IntegerType)
    checkConsistencyBetweenInterpretedAndCodegen(ShiftLeft, LongType, IntegerType)
  }

  test("shift right") {
    checkEvaluation(ShiftRight(Literal.create(null, IntegerType), Literal(1)), null)
    checkEvaluation(ShiftRight(Literal(42), Literal.create(null, IntegerType)), null)
    checkEvaluation(
      ShiftRight(Literal.create(null, IntegerType), Literal.create(null, IntegerType)), null)
    checkEvaluation(ShiftRight(Literal(42), Literal(1)), 21)

    checkEvaluation(ShiftRight(Literal(42.toLong), Literal(1)), 21.toLong)
    checkEvaluation(ShiftRight(Literal(-42.toLong), Literal(1)), -21.toLong)

    checkEvaluation(ShiftRight(positiveIntLit, positiveIntLit), positiveInt >> positiveInt)
    checkEvaluation(ShiftRight(positiveIntLit, negativeIntLit), positiveInt >> negativeInt)
    checkEvaluation(ShiftRight(negativeIntLit, positiveIntLit), negativeInt >> positiveInt)
    checkEvaluation(ShiftRight(negativeIntLit, negativeIntLit), negativeInt >> negativeInt)
    checkEvaluation(ShiftRight(positiveLongLit, positiveIntLit), positiveLong >> positiveInt)
    checkEvaluation(ShiftRight(positiveLongLit, negativeIntLit), positiveLong >> negativeInt)
    checkEvaluation(ShiftRight(negativeLongLit, positiveIntLit), negativeLong >> positiveInt)
    checkEvaluation(ShiftRight(negativeLongLit, negativeIntLit), negativeLong >> negativeInt)

    checkConsistencyBetweenInterpretedAndCodegen(ShiftRight, IntegerType, IntegerType)
    checkConsistencyBetweenInterpretedAndCodegen(ShiftRight, LongType, IntegerType)
  }

  test("shift right unsigned") {
    checkEvaluation(ShiftRightUnsigned(Literal.create(null, IntegerType), Literal(1)), null)
    checkEvaluation(ShiftRightUnsigned(Literal(42), Literal.create(null, IntegerType)), null)
    checkEvaluation(
      ShiftRight(Literal.create(null, IntegerType), Literal.create(null, IntegerType)), null)
    checkEvaluation(ShiftRightUnsigned(Literal(42), Literal(1)), 21)

    checkEvaluation(ShiftRightUnsigned(Literal(42.toLong), Literal(1)), 21.toLong)
    checkEvaluation(ShiftRightUnsigned(Literal(-42.toLong), Literal(1)), 9223372036854775787L)

    checkEvaluation(ShiftRightUnsigned(positiveIntLit, positiveIntLit),
      positiveInt >>> positiveInt)
    checkEvaluation(ShiftRightUnsigned(positiveIntLit, negativeIntLit),
      positiveInt >>> negativeInt)
    checkEvaluation(ShiftRightUnsigned(negativeIntLit, positiveIntLit),
      negativeInt >>> positiveInt)
    checkEvaluation(ShiftRightUnsigned(negativeIntLit, negativeIntLit),
      negativeInt >>> negativeInt)
    checkEvaluation(ShiftRightUnsigned(positiveLongLit, positiveIntLit),
      positiveLong >>> positiveInt)
    checkEvaluation(ShiftRightUnsigned(positiveLongLit, negativeIntLit),
      positiveLong >>> negativeInt)
    checkEvaluation(ShiftRightUnsigned(negativeLongLit, positiveIntLit),
      negativeLong >>> positiveInt)
    checkEvaluation(ShiftRightUnsigned(negativeLongLit, negativeIntLit),
      negativeLong >>> negativeInt)

    checkConsistencyBetweenInterpretedAndCodegen(ShiftRightUnsigned, IntegerType, IntegerType)
    checkConsistencyBetweenInterpretedAndCodegen(ShiftRightUnsigned, LongType, IntegerType)
  }

  test("hex") {
    checkEvaluation(Hex(Literal.create(null, LongType)), null)
    checkEvaluation(Hex(Literal(28L)), "1C")
    checkEvaluation(Hex(Literal(-28L)), "FFFFFFFFFFFFFFE4")
    checkEvaluation(Hex(Literal(100800200404L)), "177828FED4")
    checkEvaluation(Hex(Literal(-100800200404L)), "FFFFFFE887D7012C")
    checkEvaluation(Hex(Literal.create(null, BinaryType)), null)
    checkEvaluation(Hex(Literal("helloHex".getBytes(StandardCharsets.UTF_8))), "68656C6C6F486578")
    // scalastyle:off
    // Turn off scala style for non-ascii chars
    checkEvaluation(Hex(Literal("三重的".getBytes(StandardCharsets.UTF_8))), "E4B889E9878DE79A84")
    // scalastyle:on
    Seq(LongType, BinaryType, StringType).foreach { dt =>
      checkConsistencyBetweenInterpretedAndCodegen(Hex.apply _, dt)
    }
  }

  test("unhex") {
    checkEvaluation(Unhex(Literal.create(null, StringType)), null)
    checkEvaluation(Unhex(Literal("737472696E67")), "string".getBytes(StandardCharsets.UTF_8))
    checkEvaluation(Unhex(Literal("")), new Array[Byte](0))
    checkEvaluation(Unhex(Literal("F")), Array[Byte](15))
    checkEvaluation(Unhex(Literal("ff")), Array[Byte](-1))
    checkEvaluation(Unhex(Literal("GG")), null)
    checkEvaluation(Unhex(Literal("123")), Array[Byte](1, 35))
    checkEvaluation(Unhex(Literal("12345")), Array[Byte](1, 35, 69))

    // failOnError
    checkEvaluation(Unhex(Literal("12345"), true), Array[Byte](1, 35, 69))
    // scalastyle:off
    // Turn off scala style for non-ascii chars
    checkEvaluation(Unhex(Literal("E4B889E9878DE79A84")), "三重的".getBytes(StandardCharsets.UTF_8))
    checkEvaluation(Unhex(Literal("三重的")), null)
    // scalastyle:on
    checkConsistencyBetweenInterpretedAndCodegen((e: Expression) => Unhex(e), StringType)
  }

  test("hypot") {
    testBinary(Hypot, math.hypot)
    checkConsistencyBetweenInterpretedAndCodegen(Hypot, DoubleType, DoubleType)
  }

  test("atan2") {
    testBinary(Atan2, math.atan2)
    checkConsistencyBetweenInterpretedAndCodegen(Atan2, DoubleType, DoubleType)
  }

  test("binary log") {
    val f = (c1: Double, c2: Double) => StrictMath.log(c2) / StrictMath.log(c1)
    val domain = (1 to 20).map(v => (v * 0.1, v * 0.2))

    domain.foreach { case (v1, v2) =>
      checkEvaluation(Logarithm(Literal(v1), Literal(v2)), f(v1 + 0.0, v2 + 0.0), EmptyRow)
      checkEvaluation(Logarithm(Literal(v2), Literal(v1)), f(v2 + 0.0, v1 + 0.0), EmptyRow)
      checkEvaluation(new Logarithm(Literal(v1)), f(math.E, v1 + 0.0), EmptyRow)
    }

    // null input should yield null output
    checkEvaluation(
      Logarithm(Literal.create(null, DoubleType), Literal(1.0)),
      null,
      create_row(null))
    checkEvaluation(
      Logarithm(Literal(1.0), Literal.create(null, DoubleType)),
      null,
      create_row(null))

    // negative input should yield null output
    checkEvaluation(
      Logarithm(Literal(-1.0), Literal(1.0)),
      null,
      create_row(null))
    checkEvaluation(
      Logarithm(Literal(1.0), Literal(-1.0)),
      null,
      create_row(null))
    checkConsistencyBetweenInterpretedAndCodegen(Logarithm, DoubleType, DoubleType)
  }

  test("truncate") {
    // Truncation toward zero, distinct from floor/ceil (toward -inf/+inf) and round (to nearest).
    checkEvaluation(Truncate(Literal(Decimal(BigDecimal("1234.5678"))), Literal(2)),
      Decimal(BigDecimal("1234.56")))
    checkEvaluation(Truncate(Literal(Decimal(BigDecimal("-1234.5678"))), Literal(2)),
      Decimal(BigDecimal("-1234.56")))
    checkEvaluation(Truncate(Literal(Decimal(BigDecimal("1234.5678"))), Literal(-2)),
      Decimal(BigDecimal("1200")))
    checkEvaluation(Truncate(Literal(Decimal(BigDecimal("-3.99"))), Literal(0)),
      Decimal(BigDecimal("-3")))
    // Default scale is 0.
    checkEvaluation(new Truncate(Literal(Decimal(BigDecimal("3.99")))), Decimal(BigDecimal("3")))
    // Integral input with negative scale.
    checkEvaluation(Truncate(Literal(125), Literal(-1)), 120)
    // Double input.
    checkEvaluation(Truncate(Literal(3.1415926), Literal(3)), 3.141)
    // Null propagation.
    checkEvaluation(Truncate(Literal.create(null, DoubleType), Literal(2)), null)
    checkEvaluation(Truncate(Literal(1.23), Literal.create(null, IntegerType)), null)
  }

  test("round/bround/floor/ceil") {
    val scales = -6 to 6
    val doublePi: Double = math.Pi
    val shortPi: Short = 31415
    val intPi: Int = 314159265
    val longPi: Long = 31415926535897932L
    val bdPi: BigDecimal = BigDecimal(31415927L, 7)
    val floatPi: Float = 3.1415f

    val doubleResults: Seq[Double] = Seq(0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 3.0, 3.1, 3.14, 3.142,
      3.1416, 3.14159, 3.141593)

    val floatResults: Seq[Float] = Seq(0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 3.0f, 3.1f, 3.14f,
      3.141f, 3.1415f, 3.1415f, 3.1415f)

    val shortResults: Seq[Short] = Seq[Short](0, 0, 30000, 31000, 31400, 31420) ++
      Seq.fill[Short](7)(31415)

    val intResults: Seq[Int] = Seq(314000000, 314200000, 314160000, 314159000, 314159300,
      314159270) ++ Seq.fill(7)(314159265)

    val longResults: Seq[Long] = Seq(31415926536000000L, 31415926535900000L,
      31415926535900000L, 31415926535898000L, 31415926535897900L, 31415926535897930L) ++
      Seq.fill(7)(31415926535897932L)

    val intResultsB: Seq[Int] = Seq(314000000, 314200000, 314160000, 314159000, 314159300,
      314159260) ++ Seq.fill(7)(314159265)

    def doubleResultsFloor(i: Int): Decimal = {
      val results = Seq(0, 0, 0, 0, 0, 0, 3,
        3.1, 3.14, 3.141, 3.1415, 3.14159, 3.141592)
      Decimal(results(i))
    }

    def doubleResultsCeil(i: Int): Any = {
      val results = Seq(1000000, 100000, 10000, 1000, 100, 10,
        4, 3.2, 3.15, 3.142, 3.1416, 3.1416, 3.141593)
      Decimal(results(i))
    }

    def floatResultsFloor(i: Int): Any = {
      val results = Seq(0, 0, 0, 0, 0, 0, 3,
        3.1, 3.14, 3.141, 3.1415, 3.1415, 3.1415)
      Decimal(results(i))
    }

    def floatResultsCeil(i: Int): Any = {
      val results = Seq(1000000, 100000, 10000, 1000, 100, 10, 4,
        3.2, 3.15, 3.142, 3.1415, 3.1415, 3.1415)
      Decimal(results(i))
    }

    def shortResultsFloor(i: Int): Decimal = {
      val results = Seq(0, 0, 30000, 31000, 31400, 31410) ++ Seq.fill(7)(31415)
      Decimal(results(i))
    }

    def shortResultsCeil(i: Int): Decimal = {
      val results = Seq(1000000, 100000, 40000, 32000, 31500, 31420) ++ Seq.fill(7)(31415)
      Decimal(results(i))
    }

    def longResultsFloor(i: Int): Decimal = {
      val results = Seq(31415926535000000L, 31415926535800000L, 31415926535890000L,
        31415926535897000L, 31415926535897900L, 31415926535897930L, 31415926535897932L) ++
        Seq.fill(6)(31415926535897932L)
      Decimal(results(i))
    }

    def longResultsCeil(i: Int): Decimal = {
      val results = Seq(31415926536000000L, 31415926535900000L, 31415926535900000L,
        31415926535898000L, 31415926535898000L, 31415926535897940L) ++
        Seq.fill(7)(31415926535897932L)
      Decimal(results(i))
    }

    def intResultsFloor(i: Int): Decimal = {
      val results = Seq(314000000, 314100000, 314150000, 314159000,
        314159200, 314159260) ++ Seq.fill(7)(314159265)
      Decimal(results(i))
    }

    def intResultsCeil(i: Int): Decimal = {
      val results = Seq(315000000, 314200000, 314160000, 314160000,
        314159300, 314159270) ++ Seq.fill(7)(314159265)
      Decimal(results(i))
    }

    scales.zipWithIndex.foreach { case (scale, i) =>
      checkEvaluation(Round(doublePi, scale), doubleResults(i), EmptyRow)
      checkEvaluation(Round(shortPi, scale), shortResults(i), EmptyRow)
      checkEvaluation(Round(intPi, scale), intResults(i), EmptyRow)
      checkEvaluation(Round(longPi, scale), longResults(i), EmptyRow)
      checkEvaluation(Round(floatPi, scale), floatResults(i), EmptyRow)
      checkEvaluation(BRound(doublePi, scale), doubleResults(i), EmptyRow)
      checkEvaluation(BRound(shortPi, scale), shortResults(i), EmptyRow)
      checkEvaluation(BRound(intPi, scale), intResultsB(i), EmptyRow)
      checkEvaluation(BRound(longPi, scale), longResults(i), EmptyRow)
      checkEvaluation(BRound(floatPi, scale), floatResults(i), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(
        RoundFloor(Literal(doublePi), Literal(scale))), doubleResultsFloor(i), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(
        RoundFloor(Literal(shortPi), Literal(scale))), shortResultsFloor(i), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(
        RoundFloor(Literal(intPi), Literal(scale))), intResultsFloor(i), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(
        RoundFloor(Literal(longPi), Literal(scale))), longResultsFloor(i), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(
        RoundFloor(Literal(floatPi), Literal(scale))), floatResultsFloor(i), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(
        RoundCeil(Literal(doublePi), Literal(scale))), doubleResultsCeil(i), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(
        RoundCeil(Literal(shortPi), Literal(scale))), shortResultsCeil(i), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(
        RoundCeil(Literal(intPi), Literal(scale))), intResultsCeil(i), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(
        RoundCeil(Literal(longPi), Literal(scale))), longResultsCeil(i), EmptyRow)
      checkEvaluation(checkDataTypeAndCast(
        RoundCeil(Literal(floatPi), Literal(scale))), floatResultsCeil(i), EmptyRow)
    }

    val bdResults: Seq[BigDecimal] = Seq(BigDecimal(3), BigDecimal("3.1"), BigDecimal("3.14"),
      BigDecimal("3.142"), BigDecimal("3.1416"), BigDecimal("3.14159"),
      BigDecimal("3.141593"), BigDecimal("3.1415927"))

    val bdResultsFloor: Seq[BigDecimal] =
        Seq(BigDecimal(3), BigDecimal("3.1"), BigDecimal("3.14"),
      BigDecimal("3.141"), BigDecimal("3.1415"), BigDecimal("3.14159"),
      BigDecimal("3.141592"), BigDecimal("3.1415927"))

    val bdResultsCeil: Seq[BigDecimal] = Seq(BigDecimal(4), BigDecimal("3.2"), BigDecimal("3.15"),
      BigDecimal("3.142"), BigDecimal("3.1416"), BigDecimal("3.14160"),
      BigDecimal("3.141593"), BigDecimal("3.1415927"))

    (0 to 7).foreach { i =>
      checkEvaluation(Round(bdPi, i), bdResults(i), EmptyRow)
      checkEvaluation(BRound(bdPi, i), bdResults(i), EmptyRow)
      checkEvaluation(RoundFloor(bdPi, i), bdResultsFloor(i), EmptyRow)
      checkEvaluation(RoundCeil(bdPi, i), bdResultsCeil(i), EmptyRow)
    }
    (8 to 10).foreach { scale =>
      checkEvaluation(Round(bdPi, scale), bdPi, EmptyRow)
      checkEvaluation(BRound(bdPi, scale), bdPi, EmptyRow)
      checkEvaluation(RoundFloor(bdPi, scale), bdPi, EmptyRow)
      checkEvaluation(RoundCeil(bdPi, scale), bdPi, EmptyRow)
    }

    DataTypeTestUtils.numericTypes.foreach { dataType =>
      checkEvaluation(Round(Literal.create(null, dataType), Literal(2)), null)
      checkEvaluation(Round(Literal.create(null, dataType),
        Literal.create(null, IntegerType)), null)
      checkEvaluation(BRound(Literal.create(null, dataType), Literal(2)), null)
      checkEvaluation(BRound(Literal.create(null, dataType),
        Literal.create(null, IntegerType)), null)
      checkEvaluation(checkDataTypeAndCast(
        RoundFloor(Literal.create(null, dataType), Literal(2))), null)
      checkEvaluation(checkDataTypeAndCast(
        RoundCeil(Literal.create(null, dataType), Literal(2))), null)
    }

    checkEvaluation(Round(2.5, 0), 3.0)
    checkEvaluation(Round(3.5, 0), 4.0)
    checkEvaluation(Round(-2.5, 0), -3.0)
    checkEvaluation(Round(-3.5, 0), -4.0)
    checkEvaluation(Round(-0.35, 1), -0.4)
    checkEvaluation(Round(-35, -1), -40)
    checkEvaluation(Round(BigDecimal("45.00"), -1), BigDecimal(50))
    checkEvaluation(BRound(2.5, 0), 2.0)
    checkEvaluation(BRound(3.5, 0), 4.0)
    checkEvaluation(BRound(-2.5, 0), -2.0)
    checkEvaluation(BRound(-3.5, 0), -4.0)
    checkEvaluation(BRound(-0.35, 1), -0.4)
    checkEvaluation(BRound(-35, -1), -40)
    checkEvaluation(BRound(BigDecimal("45.00"), -1), BigDecimal(40))
    checkEvaluation(checkDataTypeAndCast(RoundFloor(Literal(2.5), Literal(0))), Decimal(2))
    checkEvaluation(checkDataTypeAndCast(RoundFloor(Literal(3.5), Literal(0))), Decimal(3))
    checkEvaluation(checkDataTypeAndCast(RoundFloor(Literal(-2.5), Literal(0))), Decimal(-3L))
    checkEvaluation(checkDataTypeAndCast(RoundFloor(Literal(-3.5), Literal(0))), Decimal(-4L))
    checkEvaluation(checkDataTypeAndCast(RoundFloor(Literal(-0.35), Literal(1))), Decimal(-0.4))
    checkEvaluation(checkDataTypeAndCast(RoundFloor(Literal(-35), Literal(-1))), Decimal(-40))
    checkEvaluation(checkDataTypeAndCast(RoundFloor(Literal(-0.1), Literal(0))), Decimal(-1))
    checkEvaluation(checkDataTypeAndCast(RoundFloor(Literal(5), Literal(0))), Decimal(5))
    checkEvaluation(checkDataTypeAndCast(RoundFloor(Literal(3.1411), Literal(-3))), Decimal(0))
    checkEvaluation(checkDataTypeAndCast(RoundFloor(Literal(135.135), Literal(-2))), Decimal(100))
    checkEvaluation(checkDataTypeAndCast(RoundCeil(Literal(2.5), Literal(0))), Decimal(3))
    checkEvaluation(checkDataTypeAndCast(RoundCeil(Literal(3.5), Literal(0))), Decimal(4L))
    checkEvaluation(checkDataTypeAndCast(RoundCeil(Literal(-2.5), Literal(0))), Decimal(-2L))
    checkEvaluation(checkDataTypeAndCast(RoundCeil(Literal(-3.5), Literal(0))), Decimal(-3L))
    checkEvaluation(checkDataTypeAndCast(RoundCeil(Literal(-0.35), Literal(1))), Decimal(-0.3))
    checkEvaluation(checkDataTypeAndCast(RoundCeil(Literal(-35), Literal(-1))), Decimal(-30))
    checkEvaluation(checkDataTypeAndCast(RoundCeil(Literal(-0.1), Literal(0))), Decimal(0))
    checkEvaluation(checkDataTypeAndCast(RoundCeil(Literal(5), Literal(0))), Decimal(5))
    checkEvaluation(checkDataTypeAndCast(RoundCeil(Literal(3.1411), Literal(-3))), Decimal(1000))
    checkEvaluation(checkDataTypeAndCast(RoundCeil(Literal(135.135), Literal(-2))), Decimal(200))
  }

  test("SPARK-42045: integer overflow in round/bround") {
    Seq(
      (Byte.MaxValue, ByteType, -1, -126.toByte),
      (Short.MaxValue, ShortType, -1, -32766.toShort),
      (Int.MaxValue, IntegerType, -1, -2147483646),
      (Long.MaxValue, LongType, -1, -9223372036854775806L)
    ).foreach { case (input, dt, scale, expected) =>
      Seq(Round(Literal(input, dt), scale, ansiEnabled = true),
        BRound(Literal(input, dt), scale, ansiEnabled = true)).foreach { expr =>
        checkExceptionInExpression[SparkArithmeticException](expr, "Overflow")
      }
      Seq(Round(Literal(input, dt), scale, ansiEnabled = false),
        BRound(Literal(input, dt), scale, ansiEnabled = false)).foreach { expr =>
        checkEvaluation(expr, expected)
      }
    }
  }

  test("SPARK-36922: Support ANSI intervals for SIGN/SIGNUM") {
    checkEvaluation(Signum(Literal(Period.ZERO)), 0.0)
    checkEvaluation(Signum(Literal(Period.ofYears(10))), 1.0)
    checkEvaluation(Signum(Literal(Period.ofMonths(10))), 1.0)
    checkEvaluation(Signum(Literal(Period.ofYears(-10))), -1.0)
    checkEvaluation(Signum(Literal(Period.ofMonths(-10))), -1.0)
    checkEvaluation(Signum(Literal.create(null, YearMonthIntervalType())), null)
    checkEvaluation(Signum(Literal(Period.ofMonths(Int.MaxValue))), 1.0)
    checkEvaluation(Signum(Literal(Period.ofMonths(Int.MinValue))), -1.0)

    checkEvaluation(Signum(Literal(Duration.ZERO)), 0.0)
    checkEvaluation(Signum(Literal(Duration.ofDays(10))), 1.0)
    checkEvaluation(Signum(Literal(Duration.ofDays(-10))), -1.0)
    checkEvaluation(Signum(Literal(Duration.ofDays(-12345))), -1.0)
    checkEvaluation(Signum(Literal.create(null, DayTimeIntervalType())), null)
    checkEvaluation(Signum(Literal(Duration.of(Long.MaxValue, ChronoUnit.MICROS))), 1.0)
    checkEvaluation(Signum(Literal(Duration.of(Long.MinValue, ChronoUnit.MICROS))), -1.0)
  }

  test("SPARK-35926: Support YearMonthIntervalType in width-bucket function") {
    Seq(
      (Period.ofMonths(-1), Period.ofYears(0), Period.ofYears(10), 10L) -> 0L,
      (Period.ofMonths(0), Period.ofYears(0), Period.ofYears(10), 10L) -> 1L,
      (Period.ofMonths(13), Period.ofYears(0), Period.ofYears(10), 10L) -> 2L,
      (Period.ofYears(1), Period.ofYears(0), Period.ofYears(10), 10L) -> 2L,
      (Period.ofYears(1), Period.ofYears(0), Period.ofYears(1), 10L) -> 11L,
      (Period.ofMonths(Int.MaxValue), Period.ofYears(0), Period.ofYears(1), 10L) -> 11L,
      (Period.ofMonths(0), Period.ofMonths(Int.MinValue), Period.ofMonths(Int.MaxValue), 10L) -> 6L,
      (Period.ofMonths(-1), Period.ofMonths(Int.MinValue), Period.ofMonths(Int.MaxValue), 10L) -> 5L
    ).foreach { case ((v, s, e, n), expected) =>
      checkEvaluation(WidthBucket(Literal(v), Literal(s), Literal(e), Literal(n)), expected)
    }
  }

  test("SPARK-35925: Support DayTimeIntervalType in width-bucket function") {
    Seq(
      (Duration.ofDays(-1), Duration.ofDays(0), Duration.ofDays(10), 10L) -> 0L,
      (Duration.ofHours(0), Duration.ofDays(0), Duration.ofDays(10), 10L) -> 1L,
      (Duration.ofHours(11), Duration.ofHours(0), Duration.ofHours(10), 10L) -> 11L,
      (Duration.ofMinutes(1), Duration.ofMinutes(0), Duration.ofMinutes(60), 10L) -> 1L,
      (Duration.ofSeconds(-30), Duration.ofSeconds(-59), Duration.ofSeconds(60), 10L) -> 3L,
      (Duration.ofDays(0), Duration.of(Long.MinValue, ChronoUnit.MICROS),
        Duration.of(Long.MaxValue, ChronoUnit.MICROS), 10L) -> 6L,
      (Duration.ofDays(0), Duration.of(Long.MinValue, ChronoUnit.MICROS),
        Duration.ofDays(0), 10L) -> 11L,
      (Duration.of(Long.MinValue, ChronoUnit.MICROS), Duration.of(Long.MinValue, ChronoUnit.MICROS),
        Duration.ofDays(0), 10L) -> 1L,
      (Duration.ofDays(-1), Duration.ofDays(0),
        Duration.of(Long.MaxValue, ChronoUnit.MICROS), 10L) -> 0L
    ).foreach { case ((v, s, e, n), expected) =>
      checkEvaluation(WidthBucket(Literal(v), Literal(s), Literal(e), Literal(n)), expected)
    }
  }

  test("SPARK-37388: width_bucket") {
    val nullDouble = Literal.create(null, DoubleType)
    val nullLong = Literal.create(null, LongType)

    checkEvaluation(WidthBucket(5.35, 0.024, 10.06, 5L), 3L)
    checkEvaluation(WidthBucket(-2.1, 1.3, 3.4, 3L), 0L)
    checkEvaluation(WidthBucket(8.1, 0.0, 5.7, 4L), 5L)
    checkEvaluation(WidthBucket(-0.9, 5.2, 0.5, 2L), 3L)
    checkEvaluation(WidthBucket(nullDouble, 0.024, 10.06, 5L), null)
    checkEvaluation(WidthBucket(5.35, nullDouble, 10.06, 5L), null)
    checkEvaluation(WidthBucket(5.35, 0.024, nullDouble, 5L), null)
    checkEvaluation(WidthBucket(5.35, nullDouble, nullDouble, 5L), null)
    checkEvaluation(WidthBucket(5.35, 0.024, 10.06, nullLong), null)
    checkEvaluation(WidthBucket(nullDouble, nullDouble, nullDouble, nullLong), null)
    checkEvaluation(WidthBucket(5.35, 0.024, 10.06, -5L), null)
    checkEvaluation(WidthBucket(5.35, 0.024, 10.06, Long.MaxValue), null)
    checkEvaluation(WidthBucket(Double.NaN, 0.024, 10.06, 5L), null)
    checkEvaluation(WidthBucket(Double.NegativeInfinity, 0.024, 10.06, 5L), 0L)
    checkEvaluation(WidthBucket(Double.PositiveInfinity, 0.024, 10.06, 5L), 6L)
    checkEvaluation(WidthBucket(5.35, 0.024, 0.024, 5L), null)
    checkEvaluation(WidthBucket(5.35, Double.NaN, 10.06, 5L), null)
    checkEvaluation(WidthBucket(5.35, Double.NegativeInfinity, 10.06, 5L), null)
    checkEvaluation(WidthBucket(5.35, Double.PositiveInfinity, 10.06, 5L), null)
    checkEvaluation(WidthBucket(5.35, 0.024, Double.NaN, 5L), null)
    checkEvaluation(WidthBucket(5.35, 0.024, Double.NegativeInfinity, 5L), null)
    checkEvaluation(WidthBucket(5.35, 0.024, Double.PositiveInfinity, 5L), null)
  }

  test("width_bucket with the TIME type") {
    def time(t: LocalTime, precision: Int = TimeType.MICROS_PRECISION): Literal =
      Literal.create(t.toNanoOfDay, TimeType(precision))
    val t08 = time(LocalTime.of(8, 0, 0))
    val t09 = time(LocalTime.of(9, 0, 0))
    val t12 = time(LocalTime.of(12, 0, 0))
    val t17 = time(LocalTime.of(17, 0, 0))
    val n8 = Literal(8L)

    // 09:00:00..17:00:00 split into 8 one-hour buckets.
    checkEvaluation(WidthBucket(t12, t09, t17, n8), 4L)
    checkEvaluation(WidthBucket(t09, t09, t17, n8), 1L)   // lower edge
    checkEvaluation(WidthBucket(t17, t09, t17, n8), 9L)   // >= max -> numBucket + 1
    checkEvaluation(WidthBucket(t08, t09, t17, n8), 0L)   // < min -> 0
    // Reversed range (min > max).
    checkEvaluation(WidthBucket(t12, t17, t09, n8), 6L)

    // Mixed precisions are allowed; comparison uses the shared nanos-of-day value.
    checkEvaluation(
      WidthBucket(
        time(LocalTime.of(12, 0, 0), 0),
        time(LocalTime.of(9, 0, 0), 3),
        time(LocalTime.of(17, 0, 0), 9),
        n8),
      4L)

    // Null and degenerate inputs.
    checkEvaluation(WidthBucket(Literal.create(null, TimeType()), t09, t17, n8), null)
    checkEvaluation(WidthBucket(t12, t09, t17, Literal.create(null, LongType)), null)
    checkEvaluation(WidthBucket(t12, t09, t09, n8), null) // min == max
  }

  test("context independent foldable math expressions") {
    // Create some base literals
    val intLit = Literal(5)
    val doubleLit = Literal(10.5)
    val decimalLit = Literal(Decimal(7.5))

    // Create math expressions using these literals
    val expressions = Seq(
      // Basic arithmetic
      Add(intLit, Literal(10)),
      Subtract(doubleLit, Literal(2.5)),
      Multiply(intLit, Literal(2)),
      Divide(decimalLit, Literal(Decimal(2.5))),
      Remainder(intLit, Literal(2)),

      // Unary operations
      UnaryMinus(intLit),
      Abs(Literal(-10)),

      // Math functions
      Log(doubleLit),
      Log10(doubleLit),
      Log2(doubleLit),
      Exp(doubleLit),
      Sqrt(doubleLit),
      Floor(doubleLit),
      Ceil(doubleLit),

      // Trig functions
      Sin(doubleLit),
      Cos(doubleLit),
      Tan(doubleLit),
      Asin(Literal(0.5)),
      Acos(Literal(0.5)),
      Atan(doubleLit),

      // Nested expressions
      Add(Multiply(intLit, Literal(2)), Divide(doubleLit, Literal(2.0)))
    )

    expressions.foreach { expr =>
      assert(expr.foldable, s"Expression $expr should be foldable")
      assert(expr.contextIndependentFoldable,
        s"Expression $expr should be context independent foldable")
    }
  }

  test("SPARK-55557: hyperbolic functions should not overflow with large inputs") {
    checkEvaluation(Asinh(Double.MaxValue), 710.4758600739439)
    checkEvaluation(Asinh(Math.sqrt(Double.MaxValue)), 355.58450362725193)
    checkEvaluation(Acosh(Double.MaxValue), 710.4758600739439)
    checkEvaluation(Acosh(Math.sqrt(Double.MaxValue)), 355.58450362725193)
    checkEvaluation(Asinh(Double.MinValue), -710.4758600739439)
    checkEvaluation(Asinh(-Math.sqrt(Double.MaxValue)), -355.58450362725193)
    // Large negative values below the overflow threshold
    checkEvaluation(Asinh(-1E100), -230.95165647996453)
    checkEvaluation(Asinh(-1E50), -115.82240183026224)
    checkNaN(Acosh(Double.MinValue))
    checkNaN(Acosh(-Math.sqrt(Double.MaxValue) + 1))
    checkNaN(Acosh(-Math.sqrt(Double.MaxValue) + 2))
  }

  test("SPARK-56089: multiple Asinh/Acosh in same codegen scope should not collide") {
    // When multiple Asinh/Acosh expressions are codegen'd in the same scope with
    // non-nullable children, nullSafeCodeGen emits code without an if-block wrapper.
    // Without ctx.freshName(), hardcoded variable names (ax, w, t) cause
    // "Redefinition of local variable" compilation errors.
    checkEvaluation(
      Add(Asinh(Literal(1.0)), Asinh(Literal(2.0))),
      0.881373587019543 + 1.4436354751788103)
    checkEvaluation(
      Add(Acosh(Literal(1.5)), Acosh(Literal(2.0))),
      0.9624236501192069 + 1.3169578969248166)
  }

  test("SPARK-56089: asinh/acosh fdlibm algorithm coverage") {
    // asinh: hardcoded reference values cross-verified against C libm (glibc/musl fdlibm)
    checkEvaluation(Asinh(Literal(0.5)), 0.48121182505960347, EmptyRow)
    checkEvaluation(Asinh(Literal(1.0)), 0.881373587019543, EmptyRow)
    checkEvaluation(Asinh(Literal(2.0)), 1.4436354751788103, EmptyRow)
    checkEvaluation(Asinh(Literal(10.0)), 2.99822295029797, EmptyRow)
    checkEvaluation(Asinh(Literal(1e8)), 19.11382792451231, EmptyRow)
    // |x| < 2^-28 (identity branch)
    checkEvaluation(Asinh(Literal(1.0e-10)), 1.0e-10, EmptyRow)
    // |x| > 2^28 branch
    val asinhExpected = Math.log(Double.MaxValue) + StrictMath.log(2.0)
    checkEvaluation(Asinh(Literal(Double.MaxValue)), asinhExpected, EmptyRow)
    checkEvaluation(Asinh(Literal(-Double.MaxValue)), -asinhExpected, EmptyRow)
    // infinity
    checkEvaluation(Asinh(Literal(Double.PositiveInfinity)), Double.PositiveInfinity, EmptyRow)
    checkEvaluation(Asinh(Literal(Double.NegativeInfinity)), Double.NegativeInfinity, EmptyRow)

    // acosh: hardcoded reference values cross-verified against C libm (glibc/musl fdlibm)
    checkEvaluation(Acosh(Literal(1.0)), 0.0, EmptyRow)
    checkEvaluation(Acosh(Literal(1.5)), 0.9624236501192069, EmptyRow)
    checkEvaluation(Acosh(Literal(2.0)), 1.3169578969248166, EmptyRow)
    checkEvaluation(Acosh(Literal(10.0)), 2.993222846126381, EmptyRow)
    checkEvaluation(Acosh(Literal(1e8)), 19.11382792451231, EmptyRow)
    // x >= 2^28 branch
    val acoshExpected = Math.log(Double.MaxValue) + StrictMath.log(2.0)
    checkEvaluation(Acosh(Literal(Double.MaxValue)), acoshExpected, EmptyRow)
    checkEvaluation(Acosh(Literal(Double.PositiveInfinity)), Double.PositiveInfinity)
    // x < 1 => NaN
    checkEvaluation(Acosh(Literal(0.5)), Double.NaN, EmptyRow)
  }

}
