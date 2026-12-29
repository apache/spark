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

import org.apache.spark.SparkArithmeticException
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.analysis.{EliminateSubqueryAliases, UnresolvedExtractValue}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.objects.{AssertNestedNotNull, Invoke, StaticInvoke}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.ByteArray

class ConstantFoldingSuite extends PlanTest {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("AnalysisNodes", Once,
        EliminateSubqueryAliases) ::
      Batch("ConstantFolding", Once,
        OptimizeIn,
        ConstantFolding,
        BooleanSimplification) :: Nil
  }

  val testRelation = LocalRelation($"a".int, $"b".int, $"c".int)

  test("constantFolding folds a foldable expression tree to a literal") {
    assert(ConstantFolding.constantFolding(Literal(1) + Literal(2)) == Literal(3))
  }

  test("constantFolding folds nested foldable subtrees") {
    assert(ConstantFolding.constantFolding((Literal(1) + Literal(2)) * Literal(3)) == Literal(9))
  }

  test("constantFolding folds only the foldable parts of a partially-foldable tree") {
    val a = testRelation.output.head
    assert(ConstantFolding.constantFolding(a + (Literal(1) + Literal(2))) == a + Literal(3))
  }

  test("constantFolding returns a literal unchanged") {
    assert(ConstantFolding.constantFolding(Literal(5)) == Literal(5))
  }

  test("eliminate subqueries") {
    val originalQuery =
      testRelation
        .subquery("y")
        .select($"a")

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer =
      testRelation
        .select($"a".attr)
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  /**
   * Unit tests for constant folding in expressions.
   */
  test("Constant folding test: expressions only have literals") {
    val originalQuery =
      testRelation
        .select(
          Literal(2) + Literal(3) + Literal(4) as "2+3+4",
          Literal(2) * Literal(3) + Literal(4) as "2*3+4",
          Literal(2) * (Literal(3) + Literal(4)) as "2*(3+4)")
        .where(
          Literal(1) === Literal(1) &&
          Literal(2) > Literal(3) ||
          Literal(3) > Literal(2) )
        .groupBy(
          Literal(2) * Literal(3) - Literal(6) / (Literal(4) - Literal(2))
        )(Literal(9) / Literal(3) as "9/3")

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer =
      testRelation
        .select(
          Literal(9) as "2+3+4",
          Literal(10) as "2*3+4",
          Literal(14) as "2*(3+4)")
        .where(Literal(true))
        .groupBy(Literal(3.0))(Literal(3.0) as "9/3")
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Constant folding test: expressions have attribute references and literals in " +
    "arithmetic operations") {
    val originalQuery =
      testRelation
        .select(
          Literal(2) + Literal(3) + $"a" as "c1",
          $"a" + Literal(2) + Literal(3) as "c2",
          Literal(2) * $"a" + Literal(4) as "c3",
          $"a" * (Literal(3) + Literal(4)) as "c4")

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer =
      testRelation
        .select(
          Literal(5) + $"a" as "c1",
          $"a" + Literal(2) + Literal(3) as "c2",
          Literal(2) * $"a" + Literal(4) as "c3",
          $"a" * Literal(7) as "c4")
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Constant folding test: expressions have attribute references and literals in " +
    "predicates") {
    val originalQuery =
      testRelation
        .where(
          (($"a" > 1 && Literal(1) === Literal(1)) ||
           ($"a" < 10 && Literal(1) === Literal(2)) ||
           (Literal(1) === Literal(1) && $"b" > 1) ||
           (Literal(1) === Literal(2) && $"b" < 10)) &&
           (($"a" > 1 || Literal(1) === Literal(1)) &&
            ($"a" < 10 || Literal(1) === Literal(2)) &&
            (Literal(1) === Literal(1) || $"b" > 1) &&
            (Literal(1) === Literal(2) || $"b" < 10)))

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer =
      testRelation
        .where(($"a" > 1 || $"b" > 1) && ($"a" < 10 && $"b" < 10))
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Constant folding test: expressions have foldable functions") {
    val originalQuery =
      testRelation
        .select(
          Cast(Literal("2"), IntegerType) + Literal(3) + $"a" as "c1",
          Coalesce(Seq(
            Cast(Literal("abc"), IntegerType, evalMode = EvalMode.TRY), Literal(3))) as "c2")

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer =
      testRelation
        .select(
          Literal(5) + $"a" as "c1",
          Literal(3) as "c2")
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Constant folding test: expressions have nonfoldable functions") {
    val originalQuery =
      testRelation
        .select(
          Rand(5L) + Literal(1) as "c1",
          sum($"a") as "c2")

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer =
      testRelation
        .select(
          Rand(5L) + Literal(1.0) as "c1",
          sum($"a") as "c2")
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Constant folding test: expressions have null literals") {
    val originalQuery = testRelation.select(
      IsNull(Literal(null)) as "c1",
      IsNotNull(Literal(null)) as "c2",

      UnresolvedExtractValue(Literal.create(null, ArrayType(IntegerType)), 1) as "c3",
      UnresolvedExtractValue(
        Literal.create(Seq(1), ArrayType(IntegerType)),
        Literal.create(null, IntegerType)) as "c4",
      UnresolvedExtractValue(
        Literal.create(null, StructType(Seq(StructField("a", IntegerType, true)))),
        "a") as "c5",

      UnaryMinus(Literal.create(null, IntegerType)) as "c6",
      Cast(Literal(null), IntegerType) as "c7",
      Not(Literal.create(null, BooleanType)) as "c8",

      Add(Literal.create(null, IntegerType), 1) as "c9",
      Add(1, Literal.create(null, IntegerType)) as "c10",

      EqualTo(Literal.create(null, IntegerType), 1) as "c11",
      EqualTo(1, Literal.create(null, IntegerType)) as "c12",

      new Like(Literal.create(null, StringType), "abc") as "c13",
      new Like("abc", Literal.create(null, StringType)) as "c14",

      Upper(Literal.create(null, StringType)) as "c15",

      Substring(Literal.create(null, StringType), 0, 1) as "c16",
      Substring("abc", Literal.create(null, IntegerType), 1) as "c17",
      Substring("abc", 0, Literal.create(null, IntegerType)) as "c18",

      Contains(Literal.create(null, StringType), "abc") as "c19",
      Contains("abc", Literal.create(null, StringType)) as "c20"
    )

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer =
      testRelation
        .select(
          Literal(true) as "c1",
          Literal(false) as "c2",

          Literal.create(null, IntegerType) as "c3",
          Literal.create(null, IntegerType) as "c4",
          Literal.create(null, IntegerType) as "c5",

          Literal.create(null, IntegerType) as "c6",
          Literal.create(null, IntegerType) as "c7",
          Literal.create(null, BooleanType) as "c8",

          Literal.create(null, IntegerType) as "c9",
          Literal.create(null, IntegerType) as "c10",

          Literal.create(null, BooleanType) as "c11",
          Literal.create(null, BooleanType) as "c12",

          Literal.create(null, BooleanType) as "c13",
          Literal.create(null, BooleanType) as "c14",

          Literal.create(null, StringType) as "c15",

          Literal.create(null, StringType) as "c16",
          Literal.create(null, StringType) as "c17",
          Literal.create(null, StringType) as "c18",

          Literal.create(null, BooleanType) as "c19",
          Literal.create(null, BooleanType) as "c20"
        ).analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Constant folding test: Fold In(v, list) into true or false") {
    val originalQuery =
      testRelation
        .select($"a")
        .where(In(Literal(1), Seq(Literal(1), Literal(2))))

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer =
      testRelation
        .select($"a")
        .where(Literal(true))
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33544: Constant folding test with side effects") {
    val originalQuery =
      testRelation
        .select($"a")
        .where(Size(CreateArray(Seq(rand(0)))) > 0)

    val optimized = Optimize.execute(originalQuery.analyze)
    comparePlans(optimized, originalQuery.analyze)
  }

  object OptimizeForCreate extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("AnalysisNodes", Once,
        EliminateSubqueryAliases) ::
      Batch("ConstantFolding", FixedPoint(4),
        OptimizeIn,
        ConstantFolding,
        PruneFilters) :: Nil
  }

  test("SPARK-33544: Constant folding test CreateArray") {
    val originalQuery =
      testRelation
        .select($"a")
        .where(Size(CreateArray(Seq($"a"))) > 0)

    val optimized = OptimizeForCreate.execute(originalQuery.analyze)

    val correctAnswer =
      testRelation
        .select($"a")
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-60820: Do not fold the size of CreateArray over an ANSI cast in a non-ANSI session") {
    val t = LocalRelation($"s".string)
    Seq(false, true).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        EvalMode.values.foreach { evalMode =>
          val cast = Cast($"s", IntegerType, evalMode = evalMode)
          val query = t.select(Size(CreateArray(Seq(cast))).as("d")).analyze
          val expected = if (!ansiEnabled && evalMode != EvalMode.ANSI) {
            t.select(Literal(1).as("d")).analyze
          } else {
            query
          }
          comparePlans(Optimize.execute(query), expected)
        }
      }
    }
  }

  test("SPARK-60868: Do not fold the size of CreateArray over a LEGACY cast that can fail") {
    val t = LocalRelation($"i".int, $"d".dayTimeInterval())
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      Seq(
        // These cannot fail: a LEGACY cast as in SPARK-37392, and a TRY cast that returns null.
        Cast($"i", StringType) -> true,
        Cast($"d", ByteType, evalMode = EvalMode.TRY) -> true,
        // These fail with CAST_OVERFLOW, EXCEED_LIMIT_LENGTH, and CAST_OVERFLOW in the child.
        Cast($"d", ByteType) -> false,
        Cast($"i", VarcharType(2)) -> false,
        Cast(Cast($"d", ByteType), StringType) -> false).foreach { case (cast, foldable) =>
        assert(cast.evalMode != EvalMode.ANSI)
        val query = t.select(Size(CreateArray(Seq(cast))).as("s")).analyze
        val expected = if (foldable) t.select(Literal(1).as("s")).analyze else query
        comparePlans(Optimize.execute(query), expected)
      }
    }
  }

  test("Fold the size of CreateArray only over CreateArray and CreateNamedStruct") {
    val t = LocalRelation($"i".int, $"s".string)
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      Seq[(Expression, Boolean)](
        CreateArray(Seq($"i", Literal(1))) -> true,
        CreateNamedStruct(Seq(Literal("f"), $"s")) -> true,
        // The other expressions marked `NoThrow` are evaluated, although they cannot fail.
        // SPARK-61667 is to fold them too, and then these become true.
        ($"i" > 1) -> false,
        ($"i".isNull || $"s".startsWith("a")) -> false,
        Coalesce(Seq($"i", Literal(0))) -> false,
        Length($"s") -> false,
        CreateArray(Seq($"i" > 1)) -> false).foreach { case (e, foldable) =>
        assert(e.isInstanceOf[NoThrow], e)
        val query = t.select(Size(CreateArray(Seq(e))).as("n")).analyze
        val expected = if (foldable) t.select(Literal(1).as("n")).analyze else query
        comparePlans(Optimize.execute(query), expected)
      }
    }
  }

  test("SPARK-60849: Constant folding test CreateMap") {
    // Building a map deduplicates its keys, so its size can be less than the number of pairs.
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
      val originalQuery = testRelation
        .select(Size(CreateMap(Seq(Literal(1), Literal(1), Literal(1), Literal(2)))).as("s"))
      comparePlans(
        Optimize.execute(originalQuery.analyze),
        testRelation.select(Literal(1).as("s")).analyze)
    }

    // Building a map can throw, for example on a NULL key.
    val originalQuery = testRelation
      .select(Size(CreateArray(Seq(CreateMap(Seq($"a", Literal(1)))))).as("s"))
      .analyze
    comparePlans(Optimize.execute(originalQuery), originalQuery)
  }

  test("SPARK-37907: InvokeLike support ConstantFolding") {
    val originalQuery =
      testRelation
        .select(
          StaticInvoke(
            classOf[ByteArray],
            BinaryType,
            "lpad",
            Seq(Literal("Spark".getBytes), Literal(7), Literal("W".getBytes)),
            Seq(BinaryType, IntegerType, BinaryType),
            returnNullable = false).as("c1"),
          Invoke(
            Literal.create("a", StringType),
            "substring",
            StringType,
            Seq(Literal(0), Literal(1))).as("c2"))

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer =
      testRelation
        .select(
          Literal("WWSpark".getBytes()).as("c1"),
          Literal.create("a", StringType).as("c2"))
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-40380: InvokeLike should only constant-fold to serializable types") {
    val serializableObjType = ObjectType(classOf[SerializableBoxedInt])
    val notSerializableObjType = ObjectType(classOf[NotSerializableBoxedInt])

    val originalQuery =
      testRelation
        .select(
          // SerializableBoxedInt(42).add(1).toNotSerializable().addAsInt($"a")
          Invoke(
            Invoke(
              Invoke(
                Literal.fromObject(SerializableBoxedInt(42), serializableObjType),
                "add",
                serializableObjType,
                Literal(1) :: Nil
              ),
              "toNotSerializable",
              notSerializableObjType),
            "addAsInt",
            IntegerType,
            $"a" :: Nil).as("c1"))

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer = originalQuery.analyze

    // If serializable ObjectType is allowed to be constant-folded in the future, this chain can
    // be optimized into:
    // val correctAnswer =
    //   testRelation
    //     .select(
    //       // SerializableBoxedInt(43).toNotSerializable().addAsInt($"a")
    //       Invoke(
    //         Invoke(
    //           Literal.fromObject(SerializableBoxedInt(43), serializableObjType),
    //           "toNotSerializable",
    //           notSerializableObjType),
    //         "addAsInt",
    //         IntegerType,
    //         $"a" :: Nil).as("c1"))
    //     .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-39106: Correct conditional expression constant folding") {
    val t = LocalRelation.fromExternalRows(
      $"c".double :: Nil,
      Row(1d) :: Row(null) :: Row(Double.NaN) :: Nil)

    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      // conditional expression is foldable, throw exception during query compilation
      Seq(
        t.select(CaseWhen((Divide(1, 0) === 1, Add(1, 0)) :: Nil, Subtract(1, 0))),
        t.select(If(Divide(1, 0) === 1, Add(1, 0), Add(1, 0))),
        t.select(Coalesce(Divide(1, 0) :: Add(1, 0) :: Nil)),
        t.select(NaNvl(Divide(1, 0), Add(1, 0)))
      ).foreach { query =>
        intercept[SparkArithmeticException] {
          Optimize.execute(query.analyze)
        }
      }

      // conditional expression is not foldable, suppress the exception during query compilation
      Seq(
        t.select(CaseWhen(($"c" === 1d, Divide(1, 0)) :: Nil, 1d)),
        t.select(If($"c" === 1d, Divide(1, 0), 1d)),
        t.select(Coalesce($"c" :: Divide(1, 0) :: Nil)),
        t.select(NaNvl($"c", Divide(1, 0)))
      ).foreach { query =>
        val optimized = Optimize.execute(query.analyze)
        val failedToEvaluated = optimized.expressions.flatMap(_.collect {
          case e: Expression if e.getTagValue(ConstantFolding.FAILED_TO_EVALUATE).isDefined => e
        })
        assert(failedToEvaluated.size == 1)
        comparePlans(query.analyze, optimized)
      }
    }
  }

  test("SPARK-63364: Remove AssertNestedNotNull if the value cannot fail the check") {
    val target = new StructType().add("a", IntegerType, nullable = false)
    def optimize(e: Expression, target: DataType = target): Expression = {
      val check = AssertNestedNotNull(e, target)
      NullPropagation(testRelation.select(check.as("c"))).expressions.head.children.head
    }
    Seq(null, Row(1)).foreach { value =>
      val literal = Literal.create(value, target.asNullable)
      assert(optimize(literal) == Literal(literal.value, target))
    }
    val notNull = CreateNamedStruct(Seq(Literal("a"), Coalesce(Seq($"a".int, Literal(1)))))
    assert(optimize(notNull) == notNull)
    // The type of the value is stricter than the target.
    val twoFields = target.add("b", IntegerType)
    val stricter = CreateNamedStruct(notNull.children ++ Seq(Literal("b"), Literal(1)))
    assert(optimize(stricter, twoFields) == stricter)

    // A cast to the target is enough if it never returns NULL.
    def castTo(fieldType: DataType, ansi: Boolean, value: Expression): (Cast, DataType) = {
      val target = ArrayType(new StructType().add("a", fieldType, nullable = false))
      val array = CreateArray(Seq(CreateNamedStruct(Seq(Literal("a"), value))))
      Cast(array, target.asNullable, Some("UTC"), ansi) -> target
    }
    val notNullInt = Coalesce(Seq($"a".int, Literal(1)))
    for (ansi <- Seq(true, false); fieldType <- Seq(IntegerType, LongType, StringType)) {
      val (cast, target) = castTo(fieldType, ansi, notNullInt)
      cast.setTagValue(Cast.BY_VARIABLE_ASSIGNMENT, ())
      val optimized = optimize(cast, target)
      assert(optimized == cast.copy(dataType = target))
      assert(optimized.containsTag(Cast.BY_VARIABLE_ASSIGNMENT))
    }
    // These casts can return NULL for a value that is not NULL, some of them also in ANSI mode.
    for {
      ansi <- Seq(true, false)
      (fieldType, value) <- Seq(
        CalendarIntervalType -> Cast(notNullInt, StringType),
        DecimalType(5, 2) -> Cast(notNullInt, DoubleType),
        IntegerType -> Cast(notNullInt, StringType))
    } {
      val (cast, target) = castTo(fieldType, ansi, value)
      assert(optimize(cast, target) == AssertNestedNotNull(cast, target))
    }
    // With a NOT NULL field, a TRY_CAST that fails returns NULL instead of the array.
    val (ansiCast, longTarget) = castTo(LongType, ansi = true, notNullInt)
    val tryCast = ansiCast.copy(evalMode = EvalMode.TRY)
    assert(optimize(tryCast, longTarget) == AssertNestedNotNull(tryCast, longTarget))
    // An ANSI cast to a type with a NOT NULL VARIANT field is invalid, unless the types are equal.
    val variantTarget = new StructType()
      .add("v", VariantType, nullable = false)
      .add("a", LongType, nullable = false)
    val variantStruct =
      CreateNamedStruct(Seq(Literal("v"), Cast(Literal(1), VariantType), Literal("a"), notNullInt))
    val variantCast = Cast(variantStruct, variantTarget.asNullable, Some("UTC"), ansiEnabled = true)
    assert(optimize(variantCast, variantTarget) == AssertNestedNotNull(variantCast, variantTarget))
    // A cast from VARIANT returns NULL for a missing key, also if a config allows the target.
    Seq(true, false).foreach { allowed =>
      withSQLConf(SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET.key -> allowed.toString) {
        val variant = AttributeReference("v", VariantType)()
        val cast = Cast(variant, target.asNullable, Some("UTC"), ansiEnabled = true)
        assert(cast.copy(dataType = target).checkInputDataTypes().isSuccess == allowed)
        assert(optimize(cast) == AssertNestedNotNull(cast, target))
      }
    }

    // These can fail, which must only happen at run time.
    Seq(
      Literal.create(Row(null), target.asNullable),
      CreateNamedStruct(Seq(Literal("a"), testRelation.output.head))
    ).foreach { e =>
      assert(optimize(e) == AssertNestedNotNull(e, target))
    }
  }

  test("SPARK-62181: Remove AssertNestedNotNull of an OBJECT, but keep its type") {
    def objectType(dataType: DataType): SqlObjectType =
      SqlObjectType(Array(StructField("a", dataType, nullable = false)))
    val target = objectType(LongType)
    def optimize(check: AssertNestedNotNull): Expression =
      NullPropagation(testRelation.select(check.as("c"))).expressions.head.children.head
    def castTo(target: SqlObjectType, value: Expression): Cast = {
      val source = StructToObject(CreateNamedStruct(Seq(Literal("a"), value)), Seq(Metadata.empty))
      val cast = Cast(source, target.asNullable, Some("UTC"), ansiEnabled = true)
      cast.setTagValue(Cast.BY_VARIABLE_ASSIGNMENT, ())
      cast
    }
    val notNullInt = Coalesce(Seq($"a".int, Literal(1)))
    val cast = castTo(target, notNullInt)
    val literal = Literal.create(Row(1L), target.asNullable)
    // The type is nullable if the analyzer could not rule out a NULL.
    Seq(false -> target, true -> target.asNullable).foreach { case (nestedNullable, dataType) =>
      def check(child: Expression): AssertNestedNotNull =
        AssertNestedNotNull(child, target, nestedNullable = Some(nestedNullable))
      assert(check(cast).dataType == dataType)
      assert(optimize(check(cast)) == cast.copy(dataType = dataType))
      assert(optimize(check(literal)) == Literal(literal.value, dataType))
    }
    // These can fail, which must only happen at run time.
    Seq(
      AssertNestedNotNull(Literal.create(Row(null), target.asNullable), target),
      AssertNestedNotNull(castTo(target, testRelation.output.head), target),
      AssertNestedNotNull(
        castTo(objectType(DecimalType(5, 2)), Cast(notNullInt, DoubleType)),
        objectType(DecimalType(5, 2)))
    ).foreach(check => assert(optimize(check) == check))

    // A user CAST matches the attributes by name. Only by position, no conversion returns NULL.
    val source = StructToObject(
      CreateNamedStruct(Seq(Literal("a"), Cast(notNullInt, DoubleType), Literal("b"), notNullInt)),
      Seq(Metadata.empty, Metadata.empty))
    Seq((DecimalType(10, 0), DoubleType, false), (DoubleType, DecimalType(10, 0), true)).foreach {
      case (a, b, redundant) =>
        val reordered = SqlObjectType(Array(
          StructField("b", b, nullable = false), StructField("a", a, nullable = false)))
        val userCast = Cast(source, reordered.asNullable, Some("UTC"), ansiEnabled = true)
        userCast.setTagValue(Cast.USER_SPECIFIED_CAST, ())
        val check = AssertNestedNotNull(userCast, reordered)
        assert(optimize(check) == (if (redundant) userCast.copy(dataType = reordered) else check))
    }
  }

  test("SPARK-44527: Replace ScalarSubquery with null if its maxRows is 0") {
    val emptyRelation = LocalRelation($"a".int)
    val oneRowRelation = LocalRelation.fromExternalRows(Seq($"a".int), Seq(Row(1)))
    val nullIntLit = Literal(null, IntegerType)

    comparePlans(
      Optimize.execute(testRelation.select(ScalarSubquery(emptyRelation).as("o")).analyze),
      testRelation.select(nullIntLit.as("o")).analyze)

    Seq(EqualTo, LessThan, GreaterThan).foreach { comparison =>
      comparePlans(
        Optimize.execute(testRelation
          .select(comparison($"a", ScalarSubquery(emptyRelation)).as("o")).analyze),
        testRelation.select(comparison($"a", nullIntLit).as("o")).analyze)
    }

    val oneRowScalarSubquery = testRelation.select(ScalarSubquery(oneRowRelation).as("o")).analyze
    comparePlans(
      Optimize.execute(oneRowScalarSubquery),
      oneRowScalarSubquery)
  }

  test("SPARK-53360: Once strategy with ConstantFolding's idempotence should not be broken") {
    val emptyRelation = LocalRelation($"a".int)
    val nullIntLit = Literal(null, IntegerType)

    Seq(EqualTo, LessThan, GreaterThan).foreach { comparison =>
      comparePlans(
        Optimize.execute(testRelation
          .select(comparison($"a",
            Multiply(ScalarSubquery(emptyRelation), Literal(1, IntegerType))).as("o")).analyze),
        testRelation.select(comparison($"a", nullIntLit).as("o")).analyze)
    }
  }
}

case class SerializableBoxedInt(intVal: Int) {
  def add(other: Int): SerializableBoxedInt = SerializableBoxedInt(intVal + other)
  def toNotSerializable(): NotSerializableBoxedInt = new NotSerializableBoxedInt(intVal)
}

class NotSerializableBoxedInt(intVal: Int) {
  def addAsInt(other: Int): Int = intVal + other
}
