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

package org.apache.spark.sql.catalyst.planning

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.encoders.ExamplePointUDT
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Cast, Coalesce,
  CollationKey, EqualNullSafe, EqualTo, EvalMode, Expression, IsNull, Literal, Or, RaiseError}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti}
import org.apache.spark.sql.catalyst.plans.logical.{AsOfJoin, Join, LocalRelation}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, ExampleObjectUDT, IntegerType, MetadataBuilder, SqlObjectType, StringType, StructField, StructType}

class ExtractEquiJoinKeysSuite extends SparkFunSuite with SQLConfHelper {

  private val c = AttributeReference("c", StringType("UTF8_LCASE"))()
  private val t = AttributeReference("t", StringType("UTF8_LCASE"))()
  private val left = LocalRelation($"a".int, $"s".string, c)
  private val right = LocalRelation($"z".int, t)
  private val Seq(a, s, _) = left.output
  private val z = right.output.head
  // The cast is built in ANSI mode, where it can fail.
  private val cast = Cast(s, IntegerType, evalMode = EvalMode.ANSI)
  private val throwing = IsNull(RaiseError(Literal("boom")))

  private def keysOf(join: Join): (Seq[Expression], Seq[Expression], Option[Expression]) =
    join match {
      case ExtractEquiJoinKeys(_, leftKeys, rightKeys, otherCondition, _, _, _, _) =>
        (leftKeys, rightKeys, otherCondition)
      case other => fail(s"Expected an equi-join, got $other")
    }

  private def join(condition: Expression): Join =
    left.join(right, Inner, Some(condition)).asInstanceOf[Join]

  test("SPARK-62241: an equality that can fail after a throwable conjunct is not a join key") {
    // A join computes its keys on every row, so after the throwable conjunct the equality on the
    // cast is not a key, and stays after the throwable conjunct in the other condition. `a = z`,
    // which can not fail, is a key. Every equality is a key of `ExtractAllEquiJoinKeys`.
    val condition = throwing && cast === z && a === z
    assert(keysOf(join(condition)) === ((Seq(a), Seq(z), Some(throwing && cast === z))))
    join(condition) match {
      case ExtractAllEquiJoinKeys(_, leftKeys, rightKeys, otherCondition, _, _, _, _) =>
        assert(leftKeys === Seq(cast, a))
        assert(rightKeys === Seq(z, z))
        assert(otherCondition === Some(throwing))
      case other => fail(s"Expected an equi-join, got $other")
    }
    // Written before the throwable conjunct, the equality on the cast is a key.
    assert(keysOf(join(cast === z && throwing)) === ((Seq(cast), Seq(z), Some(throwing))))
  }

  test("SPARK-62241: the first conjunct may be a join key, also when it is throwable") {
    // The first conjunct is evaluated first on every pair anyway. After it, only an equality that
    // can not fail is a key.
    val throwingKey = Coalesce(Seq(z, Cast(RaiseError(Literal("missing")), IntegerType)))
    assert(keysOf(join(a === throwingKey && cast === z && a === z)) ===
      ((Seq(a, a), Seq(throwingKey, z), Some(cast === z))))
  }

  test("SPARK-62241: a collation key after a throwable conjunct is a join key") {
    // `RewriteCollationJoin` compares strings of a non-binary collation by their collation keys,
    // which can not fail.
    assert(keysOf(join(throwing && CollationKey(c) === CollationKey(t))) ===
      ((Seq(CollationKey(c)), Seq(CollationKey(t)), Some(throwing))))
  }

  test("SPARK-62163: OBJECT equalities are join keys") {
    val objectType = SqlObjectType(Array(StructField("x", IntegerType)))
    // Also when the OBJECT is nested in another type.
    Seq(objectType, ArrayType(objectType), new StructType().add("o", objectType))
      .foreach(checkKeys)
  }

  test("SPARK-62163: values with an OBJECT and a user-defined type are not join keys") {
    // Nothing normalizes a user-defined type, so that equal values could have different hashes.
    val udt = new ExampleObjectUDT
    val pointObject = SqlObjectType(Array(StructField("u", new ExamplePointUDT)))
    Seq(udt, ArrayType(udt), SqlObjectType(Array(StructField("u", udt))), pointObject,
      ArrayType(pointObject), new StructType().add("o", pointObject),
      new StructType().add("o", SqlObjectType(Array(StructField("x", IntegerType))))
        .add("u", new ExamplePointUDT)
    ).foreach(dt => checkNoKeys(dt, dt))

    // Without an OBJECT, such a value is a key as before.
    checkKeys(new ExamplePointUDT)
  }

  test("SPARK-62163: OBJECT values of different types are not join keys") {
    def nested(name: String): SqlObjectType =
      SqlObjectType(Array(StructField("a", new StructType().add(name, IntegerType))))
    checkNoKeys(nested("x"), nested("y"))
    checkNoKeys(ArrayType(nested("x")), ArrayType(nested("y")))
    checkNoKeys(new StructType().add("o", nested("x")), new StructType().add("o", nested("y")))
    checkNoKeys(new StructType().add("o", nested("x")), new StructType().add("p", nested("x")))

    // Differences in nullability and metadata do not matter, and neither do the names of the
    // fields if there is no OBJECT.
    val metadata = new MetadataBuilder().putString("comment", "c").build()
    checkKeys(nested("x"), SqlObjectType(Array(StructField("a",
      new StructType().add("x", IntegerType, nullable = false), nullable = false, metadata))))
    checkKeys(new StructType().add("x", IntegerType), new StructType().add("y", IntegerType))
  }

  private def checkNoKeys(leftType: DataType, rightType: DataType): Unit = {
    withClue(s"$leftType, $rightType: ") {
      val l = AttributeReference("l", leftType)()
      val r = AttributeReference("r", rightType)()
      val left = LocalRelation(a, l)
      val right = LocalRelation(z, r)
      Seq(EqualTo(l, r), EqualNullSafe(l, r)).foreach { equality =>
        val join = left.join(right, Inner, Some(equality && a === z)).asInstanceOf[Join]
        assert(keysOf(join) === ((Seq(a), Seq(z), Some(equality))))
        assert(AsOfJoin.extractEquiJoinKeys(equality && a === z, left, right) ===
          ((Seq(a), Seq(z), Some(equality))))
      }
      val equality = EqualTo(l, r)
      val anti = left.join(right, LeftAnti, Some(Or(equality, IsNull(equality))))
        .asInstanceOf[Join]
      withSQLConf(SQLConf.OPTIMIZE_NULL_AWARE_ANTI_JOIN.key -> "true") {
        assert(ExtractSingleColumnNullAwareAntiJoin.unapply(anti) === None)
      }
    }
  }

  private def checkKeys(dt: DataType): Unit = checkKeys(dt, dt)

  private def checkKeys(leftType: DataType, rightType: DataType): Unit = {
    val l = AttributeReference("l", leftType)()
    val r = AttributeReference("r", rightType)()
    val leftWithObject = LocalRelation(a, l)
    val rightWithObject = LocalRelation(z, r)
    def join(condition: Expression): Join =
      leftWithObject.join(rightWithObject, Inner, Some(condition)).asInstanceOf[Join]

    assert(keysOf(join(EqualTo(l, r))) === ((Seq(l), Seq(r), None)))
    assert(keysOf(join(EqualTo(r, l) && a === z)) === ((Seq(l, a), Seq(r, z), None)))
    def nullSafeKeys(e: Expression): Seq[Expression] = {
      val value = if (TypeUtils.hasObjectType(e.dataType)) Cast(e, e.dataType.asNullable) else e
      Seq(Coalesce(Seq(value, Literal.default(value.dataType))), IsNull(e))
    }
    assert(keysOf(join(EqualNullSafe(l, r))) === ((nullSafeKeys(l), nullSafeKeys(r), None)))

    // Only `=` gives a key of an AS OF join.
    assert(AsOfJoin.extractEquiJoinKeys(EqualTo(l, r), leftWithObject, rightWithObject) ===
      ((Seq(l), Seq(r), None)))
    val nullSafe = EqualNullSafe(l, r)
    assert(AsOfJoin.extractEquiJoinKeys(a === z && nullSafe, leftWithObject, rightWithObject) ===
      ((Seq(a), Seq(z), Some(nullSafe))))

    val equality = EqualTo(l, r)
    val anti = leftWithObject.join(rightWithObject, LeftAnti,
      Some(Or(equality, IsNull(equality)))).asInstanceOf[Join]
    withSQLConf(SQLConf.OPTIMIZE_NULL_AWARE_ANTI_JOIN.key -> "true") {
      assert(ExtractSingleColumnNullAwareAntiJoin.unapply(anti) === Some((Seq(l), Seq(r))))
    }
  }
}
