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

import java.util.TimeZone

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.aggregate.Sum
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, Project, Range}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.MULTI_COMMUTATIVE_OP_OPT_THRESHOLD
import org.apache.spark.sql.types.{BooleanType, DataType, Decimal, DecimalType, DoubleType, FloatType, IntegerType, LongType, StringType, StructField, StructType, TimestampNTZType, TimestampType}

class CanonicalizeSuite extends SparkFunSuite {

  test("SPARK-24276: IN expression with different order are semantically equal") {
    val range = Range(1, 1, 1, 1)
    val idAttr = range.output.head

    val in1 = In(idAttr, Seq(Literal(1), Literal(2)))
    val in2 = In(idAttr, Seq(Literal(2), Literal(1)))
    val in3 = In(idAttr, Seq(Literal(1), Literal(2), Literal(3)))

    assert(in1.canonicalized.semanticHash() == in2.canonicalized.semanticHash())
    assert(in1.canonicalized.semanticHash() != in3.canonicalized.semanticHash())

    assert(range.where(in1).sameResult(range.where(in2)))
    assert(!range.where(in1).sameResult(range.where(in3)))

    val arrays1 = In(idAttr, Seq(CreateArray(Seq(Literal(1), Literal(2))),
      CreateArray(Seq(Literal(2), Literal(1)))))
    val arrays2 = In(idAttr, Seq(CreateArray(Seq(Literal(2), Literal(1))),
      CreateArray(Seq(Literal(1), Literal(2)))))
    val arrays3 = In(idAttr, Seq(CreateArray(Seq(Literal(1), Literal(2))),
      CreateArray(Seq(Literal(3), Literal(1)))))

    assert(arrays1.canonicalized.semanticHash() == arrays2.canonicalized.semanticHash())
    assert(arrays1.canonicalized.semanticHash() != arrays3.canonicalized.semanticHash())

    assert(range.where(arrays1).sameResult(range.where(arrays2)))
    assert(!range.where(arrays1).sameResult(range.where(arrays3)))
  }

  test("SPARK-26402: accessing nested fields with different cases in case insensitive mode") {
    val expId = NamedExpression.newExprId
    val qualifier = Seq.empty[String]
    val structType = StructType(
      StructField("a", StructType(StructField("b", IntegerType, false) :: Nil), false) :: Nil)

    // GetStructField with different names are semantically equal
    val fieldA1 = GetStructField(
      AttributeReference("data1", structType, false)(expId, qualifier),
      0, Some("a1"))
    val fieldA2 = GetStructField(
      AttributeReference("data2", structType, false)(expId, qualifier),
      0, Some("a2"))
    assert(fieldA1.semanticEquals(fieldA2))

    val fieldB1 = GetStructField(
      GetStructField(
        AttributeReference("data1", structType, false)(expId, qualifier),
        0, Some("a1")),
      0, Some("b1"))
    val fieldB2 = GetStructField(
      GetStructField(
        AttributeReference("data2", structType, false)(expId, qualifier),
        0, Some("a2")),
      0, Some("b2"))
    assert(fieldB1.semanticEquals(fieldB2))
  }

  test("SPARK-30847: Take productPrefix into account in MurmurHash3.productHash") {
    val range = Range(1, 1, 1, 1)
    val addExpr = Add(range.output.head, Literal(1))
    val subExpr = Subtract(range.output.head, Literal(1))
    assert(addExpr.canonicalized.hashCode() != subExpr.canonicalized.hashCode())
  }

  test("SPARK-31515: Canonicalize Cast should consider the value of needTimeZone") {
    val literal = Literal(1)
    val cast = Cast(literal, LongType)
    val castWithTimeZoneId = Cast(literal, LongType, Some(TimeZone.getDefault.getID))
    assert(castWithTimeZoneId.semanticEquals(cast))
  }

  test("SPARK-43336: Canonicalize Cast between Timestamp and TimestampNTZ should consider " +
    "timezone") {
    val timestampLiteral = Literal.create(1L, TimestampType)
    val timestampNTZLiteral = Literal.create(1L, TimestampNTZType)
    Seq(
      Cast(timestampLiteral, TimestampNTZType),
      Cast(timestampNTZLiteral, TimestampType)
    ).foreach { cast =>
      assert(!cast.semanticEquals(cast.withTimeZone(SQLConf.get.sessionLocalTimeZone)))
    }
  }

  test("SPARK-32927: Bitwise operations are commutative") {
    Seq(BitwiseOr(_, _), BitwiseAnd(_, _), BitwiseXor(_, _)).foreach { f =>
      val e1 = f($"a", f($"b", $"c"))
      val e2 = f(f($"a", $"b"), $"c")
      val e3 = f($"a", f($"b", $"a"))

      assert(e1.canonicalized == e2.canonicalized)
      assert(e1.canonicalized != e3.canonicalized)
    }
  }

  test("SPARK-32927: Bitwise operations are commutative for non-deterministic expressions") {
    Seq(BitwiseOr(_, _), BitwiseAnd(_, _), BitwiseXor(_, _)).foreach { f =>
      val e1 = f($"a", f(rand(42), $"c"))
      val e2 = f(f($"a", rand(42)), $"c")
      val e3 = f($"a", f(rand(42), $"a"))

      assert(e1.canonicalized == e2.canonicalized)
      assert(e1.canonicalized != e3.canonicalized)
    }
  }

  test("SPARK-32927: Bitwise operations are commutative for literal expressions") {
    Seq(BitwiseOr(_, _), BitwiseAnd(_, _), BitwiseXor(_, _)).foreach { f =>
      val e1 = f($"a", f(42, $"c"))
      val e2 = f(f($"a", 42), $"c")
      val e3 = f($"a", f(42, $"a"))

      assert(e1.canonicalized == e2.canonicalized)
      assert(e1.canonicalized != e3.canonicalized)
    }
  }

  test("SPARK-32927: Bitwise operations are commutative in a complex case") {
    Seq(BitwiseOr(_, _), BitwiseAnd(_, _), BitwiseXor(_, _)).foreach { f1 =>
      Seq(BitwiseOr(_, _), BitwiseAnd(_, _), BitwiseXor(_, _)).foreach { f2 =>
        val e1 = f2(f1($"a", f1($"b", $"c")), $"a")
        val e2 = f2(f1(f1($"a", $"b"), $"c"), $"a")
        val e3 = f2(f1($"a", f1($"b", $"a")), $"a")

        assert(e1.canonicalized == e2.canonicalized)
        assert(e1.canonicalized != e3.canonicalized)
      }
    }
  }

  test("SPARK-33421: Support Greatest and Least in Expression Canonicalize") {
    Seq(Least(_), Greatest(_)).foreach { f =>
      // test deterministic expr
      val expr1 = f(Seq(Literal(1), Literal(2), Literal(3)))
      val expr2 = f(Seq(Literal(3), Literal(1), Literal(2)))
      val expr3 = f(Seq(Literal(1), Literal(1), Literal(1)))
      assert(expr1.canonicalized == expr2.canonicalized)
      assert(expr1.canonicalized != expr3.canonicalized)
      assert(expr2.canonicalized != expr3.canonicalized)

      // test non-deterministic expr
      val randExpr1 = f(Seq(Literal(1), rand(1)))
      val randExpr2 = f(Seq(rand(1), Literal(1)))
      val randExpr3 = f(Seq(Literal(1), rand(2)))
      assert(randExpr1.canonicalized == randExpr2.canonicalized)
      assert(randExpr1.canonicalized != randExpr3.canonicalized)
      assert(randExpr2.canonicalized != randExpr3.canonicalized)

      // test nested expr
      val nestedExpr1 = f(Seq(Literal(1), f(Seq(Literal(2), Literal(3)))))
      val nestedExpr2 = f(Seq(f(Seq(Literal(2), Literal(3))), Literal(1)))
      val nestedExpr3 = f(Seq(f(Seq(Literal(1), Literal(1))), Literal(1)))
      assert(nestedExpr1.canonicalized == nestedExpr2.canonicalized)
      assert(nestedExpr1.canonicalized != nestedExpr3.canonicalized)
      assert(nestedExpr2.canonicalized != nestedExpr3.canonicalized)
    }
  }

  test("SPARK-38030: Canonicalization should not remove nullability of AttributeReference" +
    " dataType") {
    val structType = StructType(Seq(StructField("name", StringType, nullable = false)))
    val attr = AttributeReference("col", structType)()
    // AttributeReference dataType should not be converted to nullable
    assert(attr.canonicalized.dataType === structType)

    val cast = Cast(attr, structType)
    assert(cast.resolved)
    // canonicalization should not converted resolved cast to unresolved
    assert(cast.canonicalized.resolved)
  }

  test("SPARK-40362: Commutative operator under BinaryComparison") {
    Seq(EqualTo, EqualNullSafe, GreaterThan, LessThan, GreaterThanOrEqual, LessThanOrEqual)
      .foreach { bc =>
        assert(bc(Multiply($"a", $"b"), Literal(10)).semanticEquals(
          bc(Multiply($"b", $"a"), Literal(10))))
      }
  }

  test("SPARK-40903: Only reorder decimal Add when the result data type is not changed") {
    val d = Decimal(1.2)
    val literal1 = Literal.create(d, DecimalType(2, 1))
    val literal2 = Literal.create(d, DecimalType(2, 1))
    val literal3 = Literal.create(d, DecimalType(3, 2))
    assert(Add(literal1, literal2).semanticEquals(Add(literal2, literal1)))
    assert(Add(Add(literal1, literal2), literal3).semanticEquals(
      Add(Add(literal3, literal2), literal1)))

    val literal4 = Literal.create(d, DecimalType(12, 5))
    val literal5 = Literal.create(d, DecimalType(12, 6))
    assert(!Add(Add(literal4, literal5), literal1).semanticEquals(
      Add(Add(literal1, literal5), literal4)))
  }

  test("SPARK-42162: Commutative expression canonicalization should work" +
    " with the MultiCommutativeOp memory optimization") {
    val default = SQLConf.get.getConf(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD)
    SQLConf.get.setConfString(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD.key, "3")

    // Add
    val d = Decimal(1.2)
    val literal1 = Literal.create(d, DecimalType(2, 1))
    val literal2 = Literal.create(d, DecimalType(2, 1))
    val literal3 = Literal.create(d, DecimalType(3, 2))
    assert(Add(literal1, Add(literal2, literal3))
      .semanticEquals(Add(Add(literal1, literal2), literal3)))
    assert(Add(literal1, Add(literal2, literal3)).canonicalized.isInstanceOf[MultiCommutativeOp])

    // Multiply
    assert(Multiply(literal1, Multiply(literal2, literal3))
      .semanticEquals(Multiply(Multiply(literal1, literal2), literal3)))
    assert(Multiply(literal1, Multiply(literal2, literal3))
      .canonicalized.isInstanceOf[MultiCommutativeOp])

    // And
    val literalBool1 = Literal.create(true, BooleanType)
    val literalBool2 = Literal.create(true, BooleanType)
    val literalBool3 = Literal.create(true, BooleanType)
    assert(And(literalBool1, And(literalBool2, literalBool3))
      .semanticEquals(And(And(literalBool1, literalBool2), literalBool3)))
    assert(And(literalBool1, And(literalBool2, literalBool3))
      .canonicalized.isInstanceOf[MultiCommutativeOp])

    // Or
    assert(Or(literalBool1, Or(literalBool2, literalBool3))
      .semanticEquals(Or(Or(literalBool1, literalBool2), literalBool3)))
    assert(Or(literalBool1, Or(literalBool2, literalBool3))
      .canonicalized.isInstanceOf[MultiCommutativeOp])

    // BitwiseAnd
    val literalBit1 = Literal(1)
    val literalBit2 = Literal(2)
    val literalBit3 = Literal(3)
    assert(BitwiseAnd(literalBit1, BitwiseAnd(literalBit2, literalBit3))
      .semanticEquals(BitwiseAnd(BitwiseAnd(literalBit1, literalBit2), literalBit3)))
    assert(BitwiseAnd(literalBit1, BitwiseAnd(literalBit2, literalBit3))
      .canonicalized.isInstanceOf[MultiCommutativeOp])

    // BitwiseOr
    assert(BitwiseOr(literalBit1, BitwiseOr(literalBit2, literalBit3))
      .semanticEquals(BitwiseOr(BitwiseOr(literalBit1, literalBit2), literalBit3)))
    assert(BitwiseOr(literalBit1, BitwiseOr(literalBit2, literalBit3))
      .canonicalized.isInstanceOf[MultiCommutativeOp])

    // BitwiseXor
    assert(BitwiseXor(literalBit1, BitwiseXor(literalBit2, literalBit3))
      .semanticEquals(BitwiseXor(BitwiseXor(literalBit1, literalBit2), literalBit3)))
    assert(BitwiseXor(literalBit1, BitwiseXor(literalBit2, literalBit3))
      .canonicalized.isInstanceOf[MultiCommutativeOp])

    SQLConf.get.setConfString(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD.key, default.toString)
  }

  test("SPARK-42162: Commutative expression canonicalization should not use" +
    " MultiCommutativeOp memory optimization when threshold is not met") {
    val default = SQLConf.get.getConf(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD)
    SQLConf.get.setConfString(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD.key, "100")

    // Add
    val d = Decimal(1.2)
    val literal1 = Literal.create(d, DecimalType(2, 1))
    val literal2 = Literal.create(d, DecimalType(2, 1))
    val literal3 = Literal.create(d, DecimalType(3, 2))
    assert(Add(literal1, Add(literal2, literal3))
      .semanticEquals(Add(Add(literal1, literal2), literal3)))
    assert(!Add(literal1, Add(literal2, literal3)).canonicalized.isInstanceOf[MultiCommutativeOp])

    // Multiply
    assert(Multiply(literal1, Multiply(literal2, literal3))
      .semanticEquals(Multiply(Multiply(literal1, literal2), literal3)))
    assert(!Multiply(literal1, Multiply(literal2, literal3))
      .canonicalized.isInstanceOf[MultiCommutativeOp])

    // And
    val literalBool1 = Literal.create(true, BooleanType)
    val literalBool2 = Literal.create(true, BooleanType)
    val literalBool3 = Literal.create(true, BooleanType)
    assert(And(literalBool1, And(literalBool2, literalBool3))
      .semanticEquals(And(And(literalBool1, literalBool2), literalBool3)))
    assert(!And(literalBool1, And(literalBool2, literalBool3))
      .canonicalized.isInstanceOf[MultiCommutativeOp])

    // Or
    assert(Or(literalBool1, Or(literalBool2, literalBool3))
      .semanticEquals(Or(Or(literalBool1, literalBool2), literalBool3)))
    assert(!Or(literalBool1, Or(literalBool2, literalBool3))
      .canonicalized.isInstanceOf[MultiCommutativeOp])

    // BitwiseAnd
    val literalBit1 = Literal(1)
    val literalBit2 = Literal(2)
    val literalBit3 = Literal(3)
    assert(BitwiseAnd(literalBit1, BitwiseAnd(literalBit2, literalBit3))
      .semanticEquals(BitwiseAnd(BitwiseAnd(literalBit1, literalBit2), literalBit3)))
    assert(!BitwiseAnd(literalBit1, BitwiseAnd(literalBit2, literalBit3))
      .canonicalized.isInstanceOf[MultiCommutativeOp])

    // BitwiseOr
    assert(BitwiseOr(literalBit1, BitwiseOr(literalBit2, literalBit3))
      .semanticEquals(BitwiseOr(BitwiseOr(literalBit1, literalBit2), literalBit3)))
    assert(!BitwiseOr(literalBit1, BitwiseOr(literalBit2, literalBit3))
      .canonicalized.isInstanceOf[MultiCommutativeOp])

    // BitwiseXor
    assert(BitwiseXor(literalBit1, BitwiseXor(literalBit2, literalBit3))
      .semanticEquals(BitwiseXor(BitwiseXor(literalBit1, literalBit2), literalBit3)))
    assert(!BitwiseXor(literalBit1, BitwiseXor(literalBit2, literalBit3))
      .canonicalized.isInstanceOf[MultiCommutativeOp])

    SQLConf.get.setConfString(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD.key, default.toString)
  }

  test("toJSON works properly with MultiCommutativeOp") {
    val default = SQLConf.get.getConf(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD)
    SQLConf.get.setConfString(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD.key, "1")

    val d = Decimal(1.2)
    val literal1 = Literal.create(d, DecimalType(2, 1))
    val literal2 = Literal.create(d, DecimalType(2, 1))
    val literal3 = Literal.create(d, DecimalType(3, 2))
    val op = Add(literal1, Add(literal2, literal3))
    assert(op.canonicalized.toJSON.nonEmpty)
    SQLConf.get.setConfString(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD.key, default.toString)
  }

  test("canonicalization of With expressions with one common expression") {
    val expr = Divide(Literal.create(1, IntegerType), AttributeReference("a", IntegerType)())
    val common1 = IsNull(With(expr.copy()) { case Seq(expr) =>
      If(EqualTo(expr, Literal.create(0.0, DoubleType)), Literal.create(0.0, DoubleType), expr)
    })
    val common2 = IsNull(With(expr.copy()) { case Seq(expr) =>
      If(EqualTo(expr, Literal.create(0.0, DoubleType)), Literal.create(0.0, DoubleType), expr)
    })
    // Check that canonicalization is consistent across multiple executions.
    assert(common1.canonicalized == common2.canonicalized)
    // Check that CommonExpressionDef starts ID'ing at 1 and that its child is canonicalized.
    assert(common1.canonicalized.exists {
      case d: CommonExpressionDef => d.id.id == 1 && d.child == expr.canonicalized
      case _ => false
    })
    // Check that CommonExpressionRef ID corresponds to the def.
    assert(common1.canonicalized.exists {
      case r: CommonExpressionRef => r.id.id == 1
      case _ => false
    })
  }

  test("canonicalization of With expressions with multiple common expressions") {
    val expr1 = Divide(Literal.create(1, IntegerType), AttributeReference("a", IntegerType)())
    val expr2 = Multiply(Literal.create(2, IntegerType), AttributeReference("a", IntegerType)())
    val common1 = With(expr1.copy(), expr2.copy()) { case Seq(expr1, expr2) =>
      If(EqualTo(expr1, expr2), expr1, expr2)
    }
    val common2 = With(expr1.copy(), expr2.copy()) { case Seq(expr1, expr2) =>
      If(EqualTo(expr1, expr2), expr1, expr2)
    }
    // Check that canonicalization is consistent across multiple executions.
    assert(common1.canonicalized == common2.canonicalized)
    // Check that CommonExpressionDef starts ID'ing at 1 and that its child is canonicalized.
    assert(common1.canonicalized.exists {
      case d: CommonExpressionDef => d.id.id == 1 && d.child == expr1.canonicalized
      case _ => false
    })
    assert(common1.canonicalized.exists {
      case d: CommonExpressionDef => d.id.id == 2 && d.child == expr2.canonicalized
      case _ => false
    })
    // Check that CommonExpressionRef ID corresponds to the def.
    assert(common1.canonicalized.exists {
      case r: CommonExpressionRef => r.id.id == 1
      case _ => false
    })
    assert(common1.canonicalized.exists {
      case r: CommonExpressionRef => r.id.id == 2
      case _ => false
    })
  }

  test("canonicalization of With expressions with nested common expressions") {
    val expr1 = AttributeReference("a", BooleanType)()
    val expr2 = AttributeReference("b", BooleanType)()

    val common1 = With(expr1) { case Seq(expr1) =>
      Or(With(expr2) { case Seq(expr2) =>
        And(EqualTo(expr1, expr2), EqualTo(expr1, expr2))
      }, expr1)
    }
    val common2 = With(expr1) { case Seq(expr1) =>
      Or(With(expr2) { case Seq(expr2) =>
        And(EqualTo(expr1, expr2), EqualTo(expr1, expr2))
      }, expr1)
    }
    // Check that canonicalization is consistent across multiple executions.
    assert(common1.canonicalized == common2.canonicalized)
    // Check that CommonExpressionDef starts ID'ing at 1 and that its child is canonicalized.
    assert(common1.canonicalized.exists {
      case d: CommonExpressionDef => d.id.id == 1 && d.child == expr2.canonicalized
      case _ => false
    })
    assert(common1.canonicalized.exists {
      case d: CommonExpressionDef => d.id.id == 2 && d.child == expr1.canonicalized
      case _ => false
    })
    // Check that CommonExpressionRef ID corresponds to the def.
    assert(common1.canonicalized.exists {
      case r: CommonExpressionRef => r.id.id == 1
      case _ => false
    })
    assert(common1.canonicalized.exists {
      case r: CommonExpressionRef => r.id.id == 2
      case _ => false
    })

    val common3 = With(expr1.newInstance()) { case Seq(expr1) =>
      Or(With(expr2.newInstance()) { case Seq(expr2) =>
        And(EqualTo(expr1, expr2), EqualTo(expr1, expr2))
      }, expr1)
    }
    val common4 = With(expr1.newInstance()) { case Seq(expr1) =>
      Or(With(expr2.newInstance()) { case Seq(expr2) =>
        And(EqualTo(expr2, expr1), EqualTo(expr2, expr1))
      }, expr1)
    }
    // Check that canonicalization for two different expressions with similar structures is
    // different.
    assert(common3.canonicalized != common4.canonicalized)
  }

  test("SPARK-48035: Add/Multiply operator canonicalization should take into account the" +
    "evaluation mode of the operands before operand reordering") {
    Seq(1, 10) map { multiCommutativeOpOptThreshold =>
        val default = SQLConf.get.getConf(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD)
        SQLConf.get.setConfString(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD.key,
          multiCommutativeOpOptThreshold.toString)
        try {
          val l1 = Literal(1)
          val l2 = Literal(2)
          val l3 = Literal(3)

          val expr1 = Add(Add(l1, l2), l3)
          val expr2 = Add(Add(l2, l1, EvalMode.TRY), l3)
          assert(!expr1.semanticEquals(expr2))

          val expr3 = Multiply(Multiply(l1, l2), l3)
          val expr4 = Multiply(Multiply(l2, l1, EvalMode.TRY), l3)
          assert(!expr3.semanticEquals(expr4))
        } finally {
          SQLConf.get.setConfString(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD.key,
            default.toString)
        }
    }
  }

  private def withThreshold[T](threshold: Int)(f: => T): T = {
    SQLConf.get.setConfString(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD.key, threshold.toString)
    try f finally SQLConf.get.unsetConf(MULTI_COMMUTATIVE_OP_OPT_THRESHOLD)
  }

  test("SPARK-60178: Do not re-associate floating-point and maximum-precision decimal " +
    "Add/Multiply in canonicalization") {
    // A DECIMAL(38, 18) sum or product has the maximum precision, so its steps round.
    Seq(FloatType, DoubleType, DecimalType(DecimalType.MAX_PRECISION, 18)).foreach { dt =>
      val a = AttributeReference("a", dt)()
      val b = AttributeReference("b", dt)()
      val c = AttributeReference("c", dt)()
      Seq[(Expression, Expression) => Expression](Add(_, _), Multiply(_, _)).foreach { op =>
        // Commutativity of a single operator still holds.
        assert(op(a, b).semanticEquals(op(b, a)))
        assert(op(op(a, b), c).semanticEquals(op(c, op(b, a))))
        // Re-association can change the floating-point or decimal result.
        assert(!op(op(a, b), c).semanticEquals(op(a, op(b, c))))
        assert(!op(op(a, b), c).semanticEquals(op(op(a, c), b)))
        // Whether nested binary operators would replace a MultiCommutativeOp does not matter.
        withThreshold(10) {
          assert(op(op(a, b), c).semanticEquals(op(c, op(b, a))))
          assert(!op(op(a, b), c).semanticEquals(op(a, op(b, c))))
        }
        // Equal operands, on their own and as a part of equal steps.
        assert(op(op(a, a), b).semanticEquals(op(b, op(a, a))))
        assert(!op(op(a, a), b).semanticEquals(op(op(a, b), a)))
        assert(op(op(a, b), op(b, a)).semanticEquals(op(op(b, a), op(b, a))))
        assert(!op(op(a, b), op(a, b)).semanticEquals(op(op(a, a), op(b, b))))
      }
    }

    // Below the maximum precision every decimal step is exact, so the chain still re-associates.
    val Seq(x, y, z) = Seq("x", "y", "z").map(AttributeReference(_, DecimalType(10, 2))())
    assert(Add(Add(x, y), z).semanticEquals(Add(x, Add(y, z))))
    assert(Multiply(Multiply(x, y), z).semanticEquals(Multiply(x, Multiply(y, z))))
  }

  test("SPARK-60178: decimal Add/Multiply steps are classified by their uncapped precision") {
    // Exact steps whose result has exactly 38 digits still re-associate.
    val Seq(a, b, c) = Seq("a", "b", "c").map(AttributeReference(_, DecimalType(36, 0))())
    assert(Add(Add(a, b), c).dataType === DecimalType(38, 0))
    assert(Add(Add(a, b), c).semanticEquals(Add(a, Add(b, c))))
    val Seq(m, n, o) = Seq("m", "n", "o").map(AttributeReference(_, DecimalType(12, 2))())
    assert(Multiply(Multiply(m, n), o).dataType === DecimalType(38, 6))
    assert(Multiply(Multiply(m, n), o).semanticEquals(Multiply(m, Multiply(n, o))))

    // Products of operands below 38 digits can still be capped.
    val Seq(x, y, z) = Seq("x", "y", "z").map(AttributeReference(_, DecimalType(30, 10))())
    assert(!Multiply(Multiply(x, y), z).semanticEquals(Multiply(x, Multiply(y, z))))

    // Each step is classified on its own: all steps exact vs. a capped root.
    val p = AttributeReference("p", DecimalType(37, 0))()
    val Seq(q, r) = Seq("q", "r").map(AttributeReference(_, DecimalType(10, 0))())
    assert(Add(p, Add(q, r)).dataType === DecimalType(38, 0))
    assert(Add(Add(p, q), r).dataType === DecimalType(38, 0))
    assert(!Add(p, Add(q, r)).semanticEquals(Add(Add(p, q), r)))

    // The exact steps below a capped one still re-associate.
    val d = AttributeReference("d", DecimalType(38, 0))()
    assert(Add(Add(Add(a, b), c), d).semanticEquals(Add(d, Add(a, Add(c, b)))))
    assert(!Add(Add(Add(a, b), c), d).semanticEquals(Add(Add(Add(a, b), d), c)))
    // Unless that changes their type, which decides how the capped step rounds.
    assert(!Add(Add(Add(q, r), a), d).semanticEquals(Add(d, Add(q, Add(a, r)))))
  }

  test("SPARK-60178: an exact decimal Add keeps its order when re-association changes its type") {
    // Ordering the two operands would make sums equal that were not before, which changes the
    // grouping IDs of a ROLLUP, and would change the hash that orders the operands of other sums.
    val p = AttributeReference("p", DecimalType(20, 18))()
    val q = AttributeReference("q", DecimalType(10, 0))()
    val r = AttributeReference("r", DecimalType(18, 0))()
    assert(Add(Add(q, r), p).dataType === DecimalType(38, 18))
    assert(!Add(p, Add(q, r)).semanticEquals(Add(Add(q, r), p)))
    assert(Add(p, Add(q, r)).semanticEquals(Add(p, Add(r, q))))
  }

  test("SPARK-60178: canonicalization keeps each operator's eval mode") {
    val Seq(d1, d2, d3) =
      Seq("d1", "d2", "d3").map(AttributeReference(_, DecimalType(DecimalType.MAX_PRECISION, 18))())
    val tryInner = Add(Add(d1, d2, EvalMode.TRY), d3, EvalMode.ANSI)
    val ansiInner = Add(Add(d1, d2, EvalMode.ANSI), d3, EvalMode.ANSI)
    assert(!tryInner.semanticEquals(ansiInner))
    assert(tryInner.semanticEquals(Add(d3, Add(d2, d1, EvalMode.TRY), EvalMode.ANSI)))
    assert(ansiInner.semanticEquals(Add(d3, Add(d2, d1, EvalMode.ANSI), EvalMode.ANSI)))
  }

  private def withLegacyReassociation[T](f: => T): T = {
    SQLConf.get.setConfString(SQLConf.LEGACY_REASSOCIATE_INEXACT_ARITHMETIC.key, "true")
    try f finally SQLConf.get.unsetConf(SQLConf.LEGACY_REASSOCIATE_INEXACT_ARITHMETIC)
  }

  test("SPARK-60178: legacy setting re-associates floating-point and maximum-precision decimal " +
    "Add/Multiply in canonicalization") {
    Seq(DoubleType, DecimalType(DecimalType.MAX_PRECISION, 18)).foreach { dt =>
      val Seq(a, b, c) = Seq("a", "b", "c").map(AttributeReference(_, dt)())
      def chains: Seq[Expression] = Seq(
        Add(Add(a, b), c), Add(a, Add(b, c)),
        Multiply(Multiply(a, b), c), Multiply(a, Multiply(b, c)))
      // The setting applies to the expressions built while it is set, wherever they are
      // canonicalized.
      val Seq(legacyAdd1, legacyAdd2, legacyMul1, legacyMul2) = withLegacyReassociation(chains)
      assert(legacyAdd1.semanticEquals(legacyAdd2))
      assert(legacyMul1.semanticEquals(legacyMul2))
      val Seq(add1, add2, mul1, mul2) = chains
      withLegacyReassociation {
        assert(!add1.semanticEquals(add2))
        assert(!mul1.semanticEquals(mul2))
      }
      assert(!legacyAdd1.semanticEquals(add1))
      assert(!legacyMul1.semanticEquals(mul1))
      // Two operands cannot be re-associated.
      assert(withLegacyReassociation(Add(a, b)).semanticEquals(Add(b, a)))
      assert(withLegacyReassociation(Multiply(a, b)).semanticEquals(Multiply(b, a)))
    }
  }

  // Runs `body` on a thread with a 1 MiB stack, smaller than the one tests run with, so that a
  // recursion through a deep chain overflows it. Returns what `body` threw, or null.
  private def runOnSmallStack(body: => Unit): Throwable = {
    @volatile var thrown: Throwable = null
    val runnable = new Runnable {
      override def run(): Unit = {
        try body catch { case t: Throwable => thrown = t }
      }
    }
    val t = new Thread(null, runnable, "spark-60178-deep-chain", 1024 * 1024)
    t.setDaemon(true)
    t.start()
    t.join(java.util.concurrent.TimeUnit.MINUTES.toMillis(5))
    assert(!t.isAlive, "the canonicalization did not finish")
    thrown
  }

  test("SPARK-60178: canonicalize a deep floating-point Add/Multiply chain") {
    val columns = (1 to 30000).map(i => AttributeReference(s"c$i", DoubleType)())
    val thrown = runOnSmallStack {
      Seq[(Expression, Expression) => Expression](Add(_, _), Multiply(_, _)).foreach { op =>
        // The lazy values that recurse through a chain are computed one operator at a time, so
        // that only the canonicalization and the comparison can recurse through it.
        def resolvedOp(l: Expression, r: Expression): Expression = {
          val e = op(l, r)
          assert(e.resolved && e.deterministic)
          e.height
          e.treePatternBits
          e
        }
        val leftDeep = columns.reduceLeft[Expression](resolvedOp)
        val rightDeep = columns.reduceRight[Expression](resolvedOp)
        // The same chains with the two operands of every operator swapped.
        val leftDeepCommuted = columns.reduceLeft[Expression]((acc, c) => resolvedOp(c, acc))
        val rightDeepCommuted = columns.reduceRight[Expression]((c, acc) => resolvedOp(acc, c))
        assert(leftDeep.semanticHash() == leftDeepCommuted.semanticHash())
        assert(rightDeep.semanticHash() == rightDeepCommuted.semanticHash())
        assert(leftDeep.semanticEquals(leftDeepCommuted))
        assert(rightDeep.semanticEquals(rightDeepCommuted))
        assert(!leftDeep.semanticEquals(rightDeep))
        // Only the innermost operands differ.
        val otherInnermost = (columns.last +: columns.tail).reduceLeft[Expression](resolvedOp)
        assert(!leftDeep.semanticEquals(otherInnermost))

        // The chains are also compared as a part of the keys of other expressions.
        val equivalence = new EquivalentExpressions
        assert(!equivalence.addExpr(Sum(leftDeep).toAggregateExpression()))
        assert(equivalence.addExpr(Sum(leftDeepCommuted).toAggregateExpression()))

        // An integral Add above a cast checks that its re-associated canonical form is resolved,
        // which reads the canonical form of the chain.
        val outer = Add(Cast(leftDeep, LongType), Literal(1L))
        assert(outer.resolved)
        outer.semanticHash()
      }
    }
    if (thrown != null) fail("canonicalizing the deep chain failed", thrown)
  }

  test("SPARK-60178: constraints of a deep floating-point Add/Multiply chain") {
    val x = AttributeReference("x", DoubleType)()
    val thrown = runOnSmallStack {
      Seq[(Expression, Expression) => Expression](Add(_, _), Multiply(_, _)).foreach { op =>
        val chain = (1 until 10000).foldLeft[Expression](x) { (acc, _) =>
          val e = op(x, acc)
          assert(e.resolved && e.deterministic && e.height > 0 && e.references.size == 1)
          e.treePatternBits
          e
        }
        assert(Project(Seq(x, Alias(chain, "k")()), LocalRelation(x)).constraints.size == 1)
      }
    }
    if (thrown != null) fail("computing the constraints failed", thrown)
  }

  test("SPARK-60178: canonical forms of a floating-point chain do not nest") {
    val columns = (1 to 1000).map(i => AttributeReference(s"c$i", DoubleType)())
    Seq[(Expression, Expression) => Expression](Add(_, _), Multiply(_, _)).foreach { op =>
      // Subexpression elimination canonicalizes every operator of the chain.
      val equivalence = new EquivalentExpressions
      equivalence.addExprTree(columns.reduceLeft[Expression](op))
      val canonicalForms = equivalence.getAllExprStates().map(_.expr.canonicalized)
      assert(canonicalForms.size == columns.size - 1)
      assert(canonicalForms.forall(_.children.forall(_.isInstanceOf[AttributeReference])))
    }
  }

  test("SPARK-60178: operands with equal hashes") {
    val ctx = NumericEvalContext(
      EvalMode.ANSI, allowDecimalPrecisionLoss = true, reassociateInexactArithmetic = false)
    val x = Add(Literal(0.06D), Literal(0.73D), ctx)
    val y = Add(Literal(1.17D), Literal(5.67D), ctx)
    assert(x.canonicalized.hashCode() == y.canonicalized.hashCode())
    assert(!x.semanticEquals(y))

    val a = AttributeReference("a", DoubleType)()
    assert(Add(a, Add(x, y, ctx), ctx).semanticEquals(Add(a, Add(y, x, ctx), ctx)))
    // The operands of one chain keep their order, whatever the setting is.
    val legacyCtx = ctx.withReassociateInexactArithmetic(true)
    assert(!Multiply(x, y, ctx).semanticEquals(Multiply(y, x, ctx)))
    assert(!Multiply(x, y, legacyCtx).semanticEquals(Multiply(y, x, legacyCtx)))
    // Equal operands that are distinct objects.
    val commutedX = Add(Literal(0.73D), Literal(0.06D), ctx)
    assert(Add(x, commutedX, ctx).semanticEquals(Add(commutedX, x, ctx)))
  }

  test("SPARK-60178: commuted operands that only differ in association") {
    val p = AttributeReference("p", DecimalType(37, 0))()
    val Seq(q, r) = Seq("q", "r").map(AttributeReference(_, DecimalType(10, 0))())
    val Seq(a, b, c) = Seq("a", "b", "c").map(AttributeReference(_, DoubleType)())
    def nested(e: Expression): Expression = Add(Multiply(Multiply(a, e), b), c)
    val pairs = Seq[(Expression, Expression)](
      Add(Add(a, b), c) -> Add(a, Add(b, c)),
      Multiply(Multiply(a, b), c) -> Multiply(a, Multiply(b, c)),
      Cast(Add(Add(a, b), c), LongType) -> Cast(Add(a, Add(b, c)), LongType),
      nested(Add(Add(a, b), c)) -> nested(Add(a, Add(b, c))),
      // The first sum is exact and the second one is capped.
      Add(p, Add(q, r)) -> Add(Add(p, q), r))
    pairs.foreach { case (x, y) =>
      assert(x.semanticHash() == y.semanticHash())
      assert(!x.semanticEquals(y))
      val zero = Literal.default(x.dataType)
      Seq[(Expression, Expression) => Expression](
        Add(_, _), Multiply(_, _), EqualTo(_, _), EqualNullSafe(_, _),
        (l, r) => Greatest(Seq(l, r)), (l, r) => Least(Seq(l, r)), (l, r) => In(zero, Seq(l, r)),
        (l, r) => And(EqualTo(l, zero), EqualTo(r, zero)),
        (l, r) => Or(EqualTo(l, zero), EqualTo(r, zero))).foreach { op =>
        assert(op(x, y).semanticEquals(op(y, x)), op(x, y))
        assert(!op(x, x).semanticEquals(op(x, y)), op(x, y))
        assert(!op(x, y).semanticEquals(op(y, y)), op(x, y))
      }
      val in = Seq(x, y, x, zero, y).permutations.map(In(zero, _).canonicalized).toSeq
      assert(in.distinct.size == 1)
    }
  }

  test("SPARK-60178: comparing equal nested inexact chains does not repeat the comparison") {
    var comparisons = 0L
    def build(depth: Int): Expression = {
      def leaf: Expression = ComparisonCountingValue(() => comparisons += 1)
      if (depth == 0) {
        leaf
      } else if (depth % 2 == 0) {
        Add(Add(build(depth - 1), build(depth - 1)), leaf)
      } else {
        Multiply(Multiply(build(depth - 1), build(depth - 1)), leaf)
      }
    }
    val depth = 8
    val equivalence = new EquivalentExpressions
    equivalence.addExprTree(build(depth))
    equivalence.addExprTree(build(depth))
    assert(equivalence.getAllExprStates(1).nonEmpty)
    // A tree has 2 ^ (depth + 1) leaves. Each is compared a few times for every level above it.
    val leaves = 1L << (depth + 1)
    assert(comparisons > 0 && comparisons < 20 * leaves * depth)
  }

  test("SPARK-60178: the re-association setting is not a part of the context equality") {
    // Hashes order the operands of every commutative operator, including the operators that the
    // setting does not affect, so they are the ones from before the setting existed.
    val contexts = for {
      evalMode <- EvalMode.values.toSeq
      allowPrecisionLoss <- Seq(true, false)
    } yield {
      val Seq(on, off) =
        Seq(true, false).map(NumericEvalContext(evalMode, allowPrecisionLoss, _))
      assert(on == off)
      assert(on.hashCode() == off.hashCode())
      assert(on.hashCode() ==
        BeforeReassociationSetting.NumericEvalContext(evalMode, allowPrecisionLoss).hashCode())
      on
    }
    assert(contexts.map(_.hashCode()).distinct.size == contexts.size)
  }

  test("SPARK-60178: equality of Add and Multiply") {
    val Seq(a, b, c) = Seq("a", "b", "c").map(AttributeReference(_, DoubleType)())
    val ansi = NumericEvalContext(EvalMode.ANSI)
    val legacy = NumericEvalContext(EvalMode.LEGACY)
    Seq[(Expression, Expression, NumericEvalContext) => Expression](
      Add(_, _, _), Multiply(_, _, _)).foreach { op =>
      val chain = op(op(a, b, ansi), c, ansi)
      assert(chain == op(op(a, b, ansi), c, ansi))
      assert(chain.hashCode() == op(op(a, b, ansi), c, ansi).hashCode())
      assert(chain != op(op(b, a, ansi), c, ansi))
      assert(chain != op(a, op(b, c, ansi), ansi))
      assert(chain != op(op(a, b, legacy), c, ansi))
      assert(chain != op(op(a, b, ansi), c, legacy))
      // Or else a transformation that only changes the setting would have no effect.
      val reassociating = ansi.withReassociateInexactArithmetic(true)
      assert(chain != op(op(a, b, ansi), c, reassociating))
      assert(chain != op(op(a, b, reassociating), c, ansi))
      // Both operands are chains.
      assert(op(chain, chain, ansi) == op(chain, op(op(a, b, ansi), c, ansi), ansi))
      assert(op(chain, chain, ansi) != op(chain, op(op(a, c, ansi), b, ansi), ansi))
      assert(op(chain, chain, ansi) != op(op(op(a, c, ansi), b, ansi), chain, ansi))
      assert(chain != a && a != chain)
      assert(!chain.equals(null))
    }
    assert(!Add(a, b, ansi).equals(Multiply(a, b, ansi)))
    assert(Add(Multiply(a, b, ansi), c, ansi) != Add(Add(a, b, ansi), c, ansi))
  }

  test("unit test for gatherCommutative()") {
    val addExpression = Add(
      Literal(1),
      Add(
        Literal(2),
        Literal(3)
      )
    )
    val commutativeExpressions = addExpression.gatherCommutative(addExpression,
      { case Add(l, r, _) => Seq(l, r)})
    assert(commutativeExpressions == Seq(Literal(1), Literal(2), Literal(3)))
  }
}

/** A value that calls `onComparison` when it is compared with another instance. */
private case class ComparisonCountingValue(onComparison: () => Unit) extends LeafExpression
  with Unevaluable {
  override def dataType: DataType = DoubleType
  override def nullable: Boolean = false
  override def equals(other: Any): Boolean = other match {
    case that: ComparisonCountingValue =>
      onComparison()
      true
    case _ => false
  }
  override def hashCode(): Int = 1
}

private object BeforeReassociationSetting {
  case class NumericEvalContext(evalMode: EvalMode.Value, allowDecimalPrecisionLoss: Boolean)
}
