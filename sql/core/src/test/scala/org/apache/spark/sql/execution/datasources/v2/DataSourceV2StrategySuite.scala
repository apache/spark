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

import java.time.{LocalDate, LocalTime}
import java.util.{EnumSet, OptionalLong, TimeZone}

import org.apache.logging.log4j.Level

import org.apache.spark.{SparkConf, SparkNumberFormatException}
import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.{Row, SQLContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, Complete, Count, Max, Percentile, PercentileDisc}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.expressions.variant.VariantGet
import org.apache.spark.sql.catalyst.optimizer.{BooleanSimplification, CombineFilters, ConstantFolding, UnwrapCastInBinaryComparison}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, JoinHint, Limit, LogicalPlan, Offset, OneRowRelation, Project, Sort}
import org.apache.spark.sql.catalyst.util.{CharVarcharCodegenUtils, CharVarcharUtils, V2ExpressionBuilder}
import org.apache.spark.sql.connector.catalog.{SupportsRead, Table, TableCapability}
import org.apache.spark.sql.connector.expressions.{Cast => V2Cast, Expression => V2Expression, Extract => V2Extract, FieldReference, GeneralScalarExpression, LiteralValue, SortOrder => V2SortOrder, VariantGet => V2VariantGet}
import org.apache.spark.sql.connector.expressions.aggregate.Aggregation
import org.apache.spark.sql.connector.expressions.filter.{AlwaysFalse, AlwaysTrue, And => V2And, Not => V2Not, Or => V2Or, Predicate}
import org.apache.spark.sql.connector.join.{JoinType => V2JoinType}
import org.apache.spark.sql.connector.read.{Batch, InputPartition, LocalScan, PartitionReader, PartitionReaderFactory, Scan, ScanBuilder, Statistics, SupportsPushDownAggregates, SupportsPushDownFilters, SupportsPushDownJoin, SupportsPushDownLimit, SupportsPushDownOffset, SupportsPushDownRequiredColumns, SupportsPushDownTopN, SupportsPushDownV2Filters, SupportsPushDownVariantExtractions, SupportsReportStatistics, V1Scan, VariantExtraction}
import org.apache.spark.sql.execution.{InSubqueryExec, LocalTableScanExec, SubqueryExec}
import org.apache.spark.sql.execution.python.DummyUDF
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.{InferredFilter, SupportsPushDownCatalystFilters}
import org.apache.spark.sql.sources.{BaseRelation, TableScan}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, BooleanType, DataType, DateType, DecimalType, DoubleType, FloatType, IntegerType, LongType, MapType, MetadataBuilder, StringType, StructField, StructType, TimestampNTZNanosType, TimestampNTZType, TimestampType, TimeType, VariantType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.udf.worker.UDFWorkerSpecification
import org.apache.spark.unsafe.types.UTF8String

@DataSourceV2Test
class DataSourceV2StrategySuite extends SharedSparkSession {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.ANSI_ENABLED, true)

  val attrInts = Seq(
    $"cint".int,
    $"`c.int`".int,
    GetStructField($"a".struct(StructType(
      StructField("cstr", StringType, nullable = true) ::
        StructField("cint", IntegerType, nullable = true) :: Nil)), 1, None),
    GetStructField($"a".struct(StructType(
      StructField("c.int", IntegerType, nullable = true) ::
        StructField("cstr", StringType, nullable = true) :: Nil)), 0, None),
    GetStructField($"`a.b`".struct(StructType(
      StructField("cstr1", StringType, nullable = true) ::
        StructField("cstr2", StringType, nullable = true) ::
        StructField("cint", IntegerType, nullable = true) :: Nil)), 2, None),
    GetStructField($"`a.b`".struct(StructType(
      StructField("c.int", IntegerType, nullable = true) :: Nil)), 0, None),
    GetStructField(GetStructField($"a".struct(StructType(
      StructField("cstr1", StringType, nullable = true) ::
        StructField("b", StructType(StructField("cint", IntegerType, nullable = true) ::
          StructField("cstr2", StringType, nullable = true) :: Nil)) :: Nil)), 1, None), 0, None)
  ).zip(Seq(
    "cint",
    "`c.int`", // single level field that contains `dot` in name
    "a.cint", // two level nested field
    "a.`c.int`", // two level nested field, and nested level contains `dot`
    "`a.b`.cint", // two level nested field, and top level contains `dot`
    "`a.b`.`c.int`", // two level nested field, and both levels contain `dot`
    "a.b.cint" // three level nested field
  ))

  val attrStrs = Seq(
    $"cstr".string,
    $"`c.str`".string,
    GetStructField($"a".struct(StructType(
      StructField("cint", IntegerType, nullable = true) ::
        StructField("cstr", StringType, nullable = true) :: Nil)), 1, None),
    GetStructField($"a".struct(StructType(
      StructField("c.str", StringType, nullable = true) ::
        StructField("cint", IntegerType, nullable = true) :: Nil)), 0, None),
    GetStructField($"`a.b`".struct(StructType(
      StructField("cint1", IntegerType, nullable = true) ::
        StructField("cint2", IntegerType, nullable = true) ::
        StructField("cstr", StringType, nullable = true) :: Nil)), 2, None),
    GetStructField($"`a.b`".struct(StructType(
      StructField("c.str", StringType, nullable = true) :: Nil)), 0, None),
    GetStructField(GetStructField($"a".struct(StructType(
      StructField("cint1", IntegerType, nullable = true) ::
        StructField("b", StructType(StructField("cstr", StringType, nullable = true) ::
          StructField("cint2", IntegerType, nullable = true) :: Nil)) :: Nil)), 1, None), 0, None)
  ).zip(Seq(
    "cstr",
    "`c.str`", // single level field that contains `dot` in name
    "a.cstr", // two level nested field
    "a.`c.str`", // two level nested field, and nested level contains `dot`
    "`a.b`.cstr", // two level nested field, and top level contains `dot`
    "`a.b`.`c.str`", // two level nested field, and both levels contain `dot`
    "a.b.cstr" // three level nested field
  ))

  test("translate simple expression") { attrInts.zip(attrStrs)
    .foreach { case ((attrInt, intColName), (attrStr, strColName)) =>
      testTranslateFilter(EqualTo(attrInt, 1),
        Some(new Predicate("=", Array(FieldReference(intColName), LiteralValue(1, IntegerType)))))
      testTranslateFilter(EqualTo(1, attrInt),
        Some(new Predicate("=", Array(FieldReference(intColName), LiteralValue(1, IntegerType)))))

      testTranslateFilter(EqualNullSafe(attrInt, 1),
        Some(new Predicate("<=>", Array(FieldReference(intColName), LiteralValue(1, IntegerType)))))
      testTranslateFilter(EqualNullSafe(1, attrInt),
        Some(new Predicate("<=>", Array(FieldReference(intColName), LiteralValue(1, IntegerType)))))

      testTranslateFilter(GreaterThan(attrInt, 1),
        Some(new Predicate(">", Array(FieldReference(intColName), LiteralValue(1, IntegerType)))))
      testTranslateFilter(GreaterThan(1, attrInt),
        Some(new Predicate("<", Array(FieldReference(intColName), LiteralValue(1, IntegerType)))))

      testTranslateFilter(LessThan(attrInt, 1),
        Some(new Predicate("<", Array(FieldReference(intColName), LiteralValue(1, IntegerType)))))
      testTranslateFilter(LessThan(1, attrInt),
        Some(new Predicate(">", Array(FieldReference(intColName), LiteralValue(1, IntegerType)))))

      testTranslateFilter(GreaterThanOrEqual(attrInt, 1),
        Some(new Predicate(">=", Array(FieldReference(intColName), LiteralValue(1, IntegerType)))))
      testTranslateFilter(GreaterThanOrEqual(1, attrInt),
        Some(new Predicate("<=", Array(FieldReference(intColName), LiteralValue(1, IntegerType)))))

      testTranslateFilter(LessThanOrEqual(attrInt, 1),
        Some(new Predicate("<=", Array(FieldReference(intColName), LiteralValue(1, IntegerType)))))
      testTranslateFilter(LessThanOrEqual(1, attrInt),
        Some(new Predicate(">=", Array(FieldReference(intColName), LiteralValue(1, IntegerType)))))

      testTranslateFilter(IsNull(attrInt),
        Some(new Predicate("IS_NULL", Array(FieldReference(intColName)))))
      testTranslateFilter(IsNotNull(attrInt),
        Some(new Predicate("IS_NOT_NULL", Array(FieldReference(intColName)))))

      testTranslateFilter(InSet(attrInt, Set(1, 2, 3)),
        Some(new Predicate("IN", Array(FieldReference(intColName),
          LiteralValue(1, IntegerType), LiteralValue(2, IntegerType),
          LiteralValue(3, IntegerType)))))

      testTranslateFilter(In(attrInt, Seq(1, 2, 3)),
        Some(new Predicate("IN", Array(FieldReference(intColName),
          LiteralValue(1, IntegerType), LiteralValue(2, IntegerType),
          LiteralValue(3, IntegerType)))))

      // cint > 1 AND cint < 10
      testTranslateFilter(And(
        GreaterThan(attrInt, 1),
        LessThan(attrInt, 10)),
        Some(new V2And(
          new Predicate(">", Array(FieldReference(intColName), LiteralValue(1, IntegerType))),
          new Predicate("<", Array(FieldReference(intColName), LiteralValue(10, IntegerType))))))

      // cint >= 8 OR cint <= 2
      testTranslateFilter(Or(
        GreaterThanOrEqual(attrInt, 8),
        LessThanOrEqual(attrInt, 2)),
        Some(new V2Or(
          new Predicate(">=", Array(FieldReference(intColName), LiteralValue(8, IntegerType))),
          new Predicate("<=", Array(FieldReference(intColName), LiteralValue(2, IntegerType))))))

      testTranslateFilter(Not(GreaterThanOrEqual(attrInt, 8)),
        Some(new V2Not(new Predicate(">=", Array(FieldReference(intColName),
          LiteralValue(8, IntegerType))))))

      testTranslateFilter(StartsWith(attrStr, "a"),
        Some(new Predicate("STARTS_WITH", Array(FieldReference(strColName),
          LiteralValue(UTF8String.fromString("a"), StringType)))))

      testTranslateFilter(EndsWith(attrStr, "a"),
        Some(new Predicate("ENDS_WITH", Array(FieldReference(strColName),
          LiteralValue(UTF8String.fromString("a"), StringType)))))

      testTranslateFilter(Contains(attrStr, "a"),
        Some(new Predicate("CONTAINS", Array(FieldReference(strColName),
          LiteralValue(UTF8String.fromString("a"), StringType)))))
    }
  }

  test("translate complex expression") {
    attrInts.foreach { case (attrInt, intColName) =>

      // ABS(cint) - 2 <= 1
      testTranslateFilter(LessThanOrEqual(
        // Expressions are not supported
        // Functions such as 'Abs' are not pushed down with ANSI mode off
        Subtract(Abs(attrInt, failOnError = false), 2), 1), None)

      // (cin1 > 1 AND cint < 10) OR (cint > 50 AND cint > 100)
      testTranslateFilter(Or(
        And(
          GreaterThan(attrInt, 1),
          LessThan(attrInt, 10)
        ),
        And(
          GreaterThan(attrInt, 50),
          LessThan(attrInt, 100))),
        Some(new V2Or(
          new V2And(
            new Predicate(">", Array(FieldReference(intColName), LiteralValue(1, IntegerType))),
            new Predicate("<", Array(FieldReference(intColName), LiteralValue(10, IntegerType)))),
          new V2And(
            new Predicate(">", Array(FieldReference(intColName), LiteralValue(50, IntegerType))),
            new Predicate("<", Array(FieldReference(intColName),
              LiteralValue(100, IntegerType)))))
        )
      )

      // (cint > 1 AND ABS(cint) < 10) OR (cint < 50 AND cint > 100)
      testTranslateFilter(Or(
        And(
          GreaterThan(attrInt, 1),
          // Functions such as 'Abs' are not pushed down with ANSI mode off
          LessThan(Abs(attrInt, failOnError = false), 10)
        ),
        And(
          GreaterThan(attrInt, 50),
          LessThan(attrInt, 100))), None)

      // NOT ((cint <= 1 OR ABS(cint) >= 10) AND (cint <= 50 OR cint >= 100))
      testTranslateFilter(Not(And(
        Or(
          LessThanOrEqual(attrInt, 1),
          // Functions such as 'Abs' are not pushed down with ANSI mode off
          GreaterThanOrEqual(Abs(attrInt, failOnError = false), 10)
        ),
        Or(
          LessThanOrEqual(attrInt, 50),
          GreaterThanOrEqual(attrInt, 100)))), None)

      // (cint = 1 OR cint = 10) OR (cint > 0 OR cint < -10)
      testTranslateFilter(Or(
        Or(
          EqualTo(attrInt, 1),
          EqualTo(attrInt, 10)
        ),
        Or(
          GreaterThan(attrInt, 0),
          LessThan(attrInt, -10))),
        Some(new V2Or(
          new V2Or(
            new Predicate("=", Array(FieldReference(intColName), LiteralValue(1, IntegerType))),
            new Predicate("=", Array(FieldReference(intColName), LiteralValue(10, IntegerType)))),
          new V2Or(
            new Predicate(">", Array(FieldReference(intColName), LiteralValue(0, IntegerType))),
            new Predicate("<", Array(FieldReference(intColName), LiteralValue(-10, IntegerType)))))
        )
      )

      // (cint = 1 OR ABS(cint) = 10) OR (cint > 0 OR cint < -10)
      testTranslateFilter(Or(
        Or(
          EqualTo(attrInt, 1),
          // Functions such as 'Abs' are not pushed down with ANSI mode off
          EqualTo(Abs(attrInt, failOnError = false), 10)
        ),
        Or(
          GreaterThan(attrInt, 0),
          LessThan(attrInt, -10))), None)

      // In end-to-end testing, conjunctive predicate should has been split
      // before reaching DataSourceStrategy.translateFilter.
      // This is for UT purpose to test each [[case]].
      // (cint > 1 AND cint < 10) AND (cint = 6 AND cint IS NOT NULL)
      testTranslateFilter(And(
        And(
          GreaterThan(attrInt, 1),
          LessThan(attrInt, 10)
        ),
        And(
          EqualTo(attrInt, 6),
          IsNotNull(attrInt))),
        Some(new V2And(
          new V2And(
            new Predicate(">", Array(FieldReference(intColName), LiteralValue(1, IntegerType))),
            new Predicate("<", Array(FieldReference(intColName), LiteralValue(10, IntegerType)))),
          new V2And(
            new Predicate("=", Array(FieldReference(intColName), LiteralValue(6, IntegerType))),
            new Predicate("IS_NOT_NULL", Array(FieldReference(intColName)))))
        )
      )

      // (cint > 1 AND cint < 10) AND (ABS(cint) = 6 AND cint IS NOT NULL)
      testTranslateFilter(And(
        And(
          GreaterThan(attrInt, 1),
          LessThan(attrInt, 10)
        ),
        And(
          // Functions such as 'Abs' are not pushed down with ANSI mode off
          EqualTo(Abs(attrInt, failOnError = false), 6),
          IsNotNull(attrInt))), None)

      // (cint > 1 OR cint < 10) AND (cint = 6 OR cint IS NOT NULL)
      testTranslateFilter(And(
        Or(
          GreaterThan(attrInt, 1),
          LessThan(attrInt, 10)
        ),
        Or(
          EqualTo(attrInt, 6),
          IsNotNull(attrInt))),
        Some(new V2And(
          new V2Or(
            new Predicate(">", Array(FieldReference(intColName), LiteralValue(1, IntegerType))),
            new Predicate("<", Array(FieldReference(intColName), LiteralValue(10, IntegerType)))),
          new V2Or(
            new Predicate("=", Array(FieldReference(intColName), LiteralValue(6, IntegerType))),
            new Predicate("IS_NOT_NULL", Array(FieldReference(intColName)))))
        )
      )

      // (cint > 1 OR cint < 10) AND (cint = 6 OR cint IS NOT NULL)
      testTranslateFilter(And(
        Or(
          GreaterThan(attrInt, 1),
          LessThan(attrInt, 10)
        ),
        Or(
          // Functions such as 'Abs' are not pushed down with ANSI mode off
          EqualTo(Abs(attrInt, failOnError = false), 6),
          IsNotNull(attrInt))), None)
    }
  }

  private def isNullOfCast(
      child: Expression, to: DataType, evalMode: EvalMode.Value): Option[V2Expression] =
    new V2ExpressionBuilder(IsNull(Cast(child, to, None, evalMode)), true).build()

  private def isNullOfV2Cast(column: String, from: DataType, to: DataType): Option[V2Expression] =
    Some(new Predicate("IS_NULL",
      Array[V2Expression](new V2Cast(FieldReference(column), from, to))))

  test("A map cast that applies the map key dedup policy is not translated") {
    // BIGINT to DOUBLE is an up-cast, but it can merge map keys, e.g. 2^53 and 2^53 + 1, so in
    // every eval mode the cast applies spark.sql.mapKeyDedupPolicy, which a pushed cast does not
    // carry.
    val longKeys = MapType(LongType, IntegerType)
    val doubleKeys = MapType(DoubleType, IntegerType)
    val m = AttributeReference("m", longKeys)()
    Seq(EvalMode.ANSI, EvalMode.LEGACY, EvalMode.TRY).foreach { evalMode =>
      assert(isNullOfCast(m, doubleKeys, evalMode).isEmpty, evalMode)
      // Also for such a map in a struct field, an array element or a map value.
      Seq(
        new StructType().add("m", longKeys) -> new StructType().add("m", doubleKeys),
        ArrayType(longKeys) -> ArrayType(doubleKeys),
        MapType(IntegerType, longKeys) -> MapType(IntegerType, doubleKeys)).foreach {
        case (from, to) =>
          val nested = AttributeReference("n", from)()
          assert(Cast.canUpCast(from, to), from.sql)
          assert(isNullOfCast(nested, to, evalMode).isEmpty, s"${from.sql} $evalMode")
      }
    }
    // Casts that can not fail on a duplicate key keep their translation.
    val intKeys = MapType(IntegerType, IntegerType)
    val i = AttributeReference("i", intKeys)()
    val c = AttributeReference("c", IntegerType)()
    Seq(EvalMode.ANSI, EvalMode.LEGACY, EvalMode.TRY).foreach { evalMode =>
      assert(isNullOfCast(i, longKeys, evalMode) == isNullOfV2Cast("i", intKeys, longKeys),
        evalMode)
      assert(isNullOfCast(c, LongType, evalMode) == isNullOfV2Cast("c", IntegerType, LongType),
        evalMode)
    }
  }

  test("A cast of a VARIANT into a map with collated keys is not translated") {
    // Such a cast applies spark.sql.mapKeyDedupPolicy to field names that are equal under the
    // collation, as variant_get does, which a pushed cast does not carry.
    val v = AttributeReference("v", VariantType)()
    val lcaseKeys = MapType(StringType("UTF8_LCASE"), IntegerType)
    Seq(lcaseKeys, ArrayType(lcaseKeys), new StructType().add("m", lcaseKeys)).foreach { to =>
      assert(isNullOfCast(v, to, EvalMode.ANSI).isEmpty, to.sql)
    }
    // Also for a VARIANT in a struct field, an array element or a map value.
    val plainKeys = MapType(StringType, IntegerType)
    Seq[(DataType, DataType => DataType)](
      new StructType().add("v", VariantType) -> (m => new StructType().add("v", m)),
      ArrayType(VariantType) -> (m => ArrayType(m)),
      MapType(IntegerType, VariantType) -> (m => MapType(IntegerType, m))).foreach {
      case (from, toWith) =>
        val nested = AttributeReference("n", from)()
        assert(isNullOfCast(nested, toWith(lcaseKeys), EvalMode.ANSI).isEmpty, from.sql)
        // With keys of binary equality, the same cast keeps its translation.
        assert(isNullOfCast(nested, toWith(plainKeys), EvalMode.ANSI) ==
          isNullOfV2Cast("n", from, toWith(plainKeys)), from.sql)
    }
    // A cast of a VARIANT into a map whose keys have binary equality keeps its translation.
    assert(isNullOfCast(v, plainKeys, EvalMode.ANSI) ==
      isNullOfV2Cast("v", VariantType, plainKeys))
  }

  test("SPARK-36644: Push down boolean column filter") {
    testTranslateFilter($"col".boolean,
      Some(new Predicate("=", Array(FieldReference("col"), LiteralValue(true, BooleanType)))))
  }

  test("inability to convert unknown expressions and predicates") {
    val unknownExpr = new GeneralScalarExpression("UNKNOWN", Array())
    assert(V2ExpressionUtils.toCatalyst(unknownExpr).isEmpty)

    val unknownPred = new Predicate("UNKNOWN", Array())
    assert(V2ExpressionUtils.toCatalyst(unknownPred).isEmpty)
  }

  Seq(true, false).foreach { ansiEnabled =>
    test(s"boolean operators wrap boolean casts for V2 pushdown with ANSI $ansiEnabled") {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        val intCol = AttributeReference("c", IntegerType)()
        val boolCast = Cast(intCol, BooleanType)
        val predicate = GreaterThan(intCol, Literal(0))
        val v2BoolCast = new V2Cast(FieldReference("c"), IntegerType, BooleanType)
        val wrappedBoolCast = new Predicate("BOOLEAN_EXPRESSION",
          Array[V2Expression](v2BoolCast))
        val v2Predicate = new Predicate(">",
          Array[V2Expression](FieldReference("c"), LiteralValue(0, IntegerType)))
        val expectedCast: Option[V2Expression] = if (ansiEnabled) Some(v2BoolCast) else None
        assertResult(expectedCast) {
          new V2ExpressionBuilder(boolCast).build()
        }
        val conditions = Seq[(Expression, Predicate)](
          Not(boolCast) -> new V2Not(wrappedBoolCast),
          And(boolCast, predicate) -> new V2And(wrappedBoolCast, v2Predicate),
          Or(predicate, boolCast) -> new V2Or(v2Predicate, wrappedBoolCast))
        conditions.foreach { case (condition, v2Condition) =>
          val filter = Coalesce(Seq(condition, Literal(false)))
          val expectedCondition: Option[Predicate] =
            if (ansiEnabled) Some(v2Condition) else None
          val expectedFilter = expectedCondition.map { translated =>
            new Predicate("COALESCE", Array[V2Expression](translated, new AlwaysFalse))
          }
          testTranslateFilter(filter, expectedFilter)
          assertResult(expectedCondition) {
            new V2ExpressionBuilder(condition, isPredicate = true).buildPredicate()
          }
        }
        assertResult(Some(new V2Not(v2Predicate))) {
          new V2ExpressionBuilder(Not(predicate), isPredicate = true).buildPredicate()
        }
      }
    }
  }

  test("boolean cast operands fall back when V2 predicate wrapping is disabled") {
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.DATA_SOURCE_ALWAYS_CREATE_V2_PREDICATE.key -> "false") {
      val intCol = AttributeReference("c", IntegerType)()
      val boolCast = Cast(intCol, BooleanType)
      val predicate = GreaterThan(intCol, Literal(0))
      val conditions: Seq[Expression] = Seq(
        Not(boolCast),
        And(boolCast, predicate),
        Or(predicate, boolCast))
      conditions.foreach { condition =>
        testTranslateFilter(Coalesce(Seq(condition, Literal(false))), None)
        assertResult(Option.empty[Predicate]) {
          new V2ExpressionBuilder(condition, isPredicate = true).buildPredicate()
        }
      }
    }
  }

  test("round trip conversion of CASE_WHEN expression") {
    val intCol = $"cint".int
    val intColRef = FieldReference("cint")
    // CASE WHEN cond1 THEN value1 WHEN cond2 THEN value2
    checkRoundTripConversion(
      catalystExpr = CaseWhen(
        Seq(
          (EqualTo(intCol, Literal(2)), Literal("a")),
          (EqualTo(intCol, Literal(4)), Literal("b"))),
        None),
      v2Expr = new GeneralScalarExpression(
        "CASE_WHEN",
        Array(
          new Predicate("=", Array(intColRef, LiteralValue(2, IntegerType))),
          LiteralValue(UTF8String.fromString("a"), StringType),
          new Predicate("=", Array(intColRef, LiteralValue(4, IntegerType))),
          LiteralValue(UTF8String.fromString("b"), StringType))))

    // CASE WHEN cond1 THEN value1 ELSE elseValue
    checkRoundTripConversion(
      catalystExpr = CaseWhen(
        Seq((EqualTo(intCol, Literal(2)), Literal("yes"))),
        Some(Literal("no"))),
      v2Expr = new GeneralScalarExpression(
        "CASE_WHEN",
        Array(
          new Predicate("=", Array(intColRef, LiteralValue(2, IntegerType))),
          LiteralValue(UTF8String.fromString("yes"), StringType),
          LiteralValue(UTF8String.fromString("no"), StringType))))

    // CASE WHEN cond1 THEN true ELSE false
    checkRoundTripConversion(
      catalystExpr = CaseWhen(
        Seq((EqualTo(intCol, Literal(2)), Literal(true))),
        Some(Literal(false))),
      v2Expr = new Predicate(
        "CASE_WHEN",
        Array(
          new Predicate("=", Array(intColRef, LiteralValue(2, IntegerType))),
          new AlwaysTrue,
          new AlwaysFalse)),
      isPredicate = true)

    // CASE WHEN cond1 THEN true WHEN cond2 THEN false ELSE true
    checkRoundTripConversion(
      catalystExpr = CaseWhen(
        Seq(
          (EqualTo(intCol, Literal(2)), Literal(true)),
          (EqualTo(intCol, Literal(4)), Literal(false))),
        Some(Literal(true))),
      v2Expr = new Predicate(
        "CASE_WHEN",
        Array(
          new Predicate("=", Array(intColRef, LiteralValue(2, IntegerType))),
          new AlwaysTrue,
          new Predicate("=", Array(intColRef, LiteralValue(4, IntegerType))),
          new AlwaysFalse,
          new AlwaysTrue)),
      isPredicate = true)
  }

  test("round trip conversion of math functions") {
    val intCol = $"cint".int
    val intColRef = FieldReference("cint")
    val doubleCol = $"cdouble".double
    val doubleColRef = FieldReference("cdouble")
    checkRoundTripConversion(
      catalystExpr = Log10(intCol),
      v2Expr = new GeneralScalarExpression("LOG10", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = new Rand(),
      v2Expr = new GeneralScalarExpression("RAND", Array()))

    checkRoundTripConversion(
      catalystExpr = new Rand(intCol),
      v2Expr = new GeneralScalarExpression("RAND", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = Abs(intCol, failOnError = true),
      v2Expr = new GeneralScalarExpression("ABS", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = UnaryMinus(intCol, failOnError = true),
      v2Expr = new GeneralScalarExpression("-", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = Log2(intCol),
      v2Expr = new GeneralScalarExpression("LOG2", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = Log(intCol),
      v2Expr = new GeneralScalarExpression("LN", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = Exp(doubleCol),
      v2Expr = new GeneralScalarExpression("EXP", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = Sqrt(doubleCol),
      v2Expr = new GeneralScalarExpression("SQRT", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = Floor(doubleCol),
      v2Expr = new GeneralScalarExpression("FLOOR", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = Ceil(doubleCol),
      v2Expr = new GeneralScalarExpression("CEIL", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = Sin(intCol),
      v2Expr = new GeneralScalarExpression("SIN", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = Sinh(intCol),
      v2Expr = new GeneralScalarExpression("SINH", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = Cos(intCol),
      v2Expr = new GeneralScalarExpression("COS", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = Cosh(intCol),
      v2Expr = new GeneralScalarExpression("COSH", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = Tan(intCol),
      v2Expr = new GeneralScalarExpression("TAN", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = Tanh(intCol),
      v2Expr = new GeneralScalarExpression("TANH", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = Cot(intCol),
      v2Expr = new GeneralScalarExpression("COT", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = Asin(doubleCol),
      v2Expr = new GeneralScalarExpression("ASIN", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = Asinh(doubleCol),
      v2Expr = new GeneralScalarExpression("ASINH", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = Acos(doubleCol),
      v2Expr = new GeneralScalarExpression("ACOS", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = Acosh(doubleCol),
      v2Expr = new GeneralScalarExpression("ACOSH", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = Atan(doubleCol),
      v2Expr = new GeneralScalarExpression("ATAN", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = Atanh(doubleCol),
      v2Expr = new GeneralScalarExpression("ATANH", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = Cbrt(doubleCol),
      v2Expr = new GeneralScalarExpression("CBRT", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = ToDegrees(doubleCol),
      v2Expr = new GeneralScalarExpression("DEGREES", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = ToRadians(doubleCol),
      v2Expr = new GeneralScalarExpression("RADIANS", Array(doubleColRef)))

    checkRoundTripConversion(
      catalystExpr = Signum(intCol),
      v2Expr = new GeneralScalarExpression("SIGN", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = Add(intCol, Literal(2), EvalMode.ANSI),
      v2Expr = new GeneralScalarExpression(
        "+",
        Array(intColRef, LiteralValue(2, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = Subtract(intCol, Literal(3), EvalMode.ANSI),
      v2Expr = new GeneralScalarExpression(
        "-",
        Array(intColRef, LiteralValue(3, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = Multiply(intCol, Literal(4), EvalMode.ANSI),
      v2Expr = new GeneralScalarExpression(
        "*",
        Array(intColRef, LiteralValue(4, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = Divide(intCol, Literal(2), EvalMode.ANSI),
      v2Expr = new GeneralScalarExpression(
        "/",
        Array(intColRef, LiteralValue(2, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = Remainder(intCol, Literal(3), EvalMode.ANSI),
      v2Expr = new GeneralScalarExpression(
        "%",
        Array(intColRef, LiteralValue(3, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = Logarithm(Literal(10), intCol),
      v2Expr = new GeneralScalarExpression(
        "LOG",
        Array(LiteralValue(10, IntegerType), intColRef)))

    checkRoundTripConversion(
      catalystExpr = Pow(intCol, Literal(3)),
      v2Expr = new GeneralScalarExpression(
        "POWER",
        Array(intColRef, LiteralValue(3, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = Round(doubleCol, Literal(2), ansiEnabled = true),
      v2Expr = new GeneralScalarExpression(
        "ROUND",
        Array(doubleColRef, LiteralValue(2, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = Atan2(doubleCol, Literal(1.0)),
      v2Expr = new GeneralScalarExpression(
        "ATAN2",
        Array(doubleColRef, LiteralValue(1.0, DoubleType))))

    checkRoundTripConversion(
      catalystExpr = Coalesce(Seq(Literal(null, IntegerType), intCol)),
      v2Expr = new GeneralScalarExpression(
        "COALESCE",
        Array(LiteralValue(null, IntegerType), intColRef)))

    checkRoundTripConversion(
      catalystExpr = Greatest(Seq(intCol, Literal(2))),
      v2Expr = new GeneralScalarExpression(
        "GREATEST",
        Array(intColRef, LiteralValue(2, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = Least(Seq(intCol, Literal(2))),
      v2Expr = new GeneralScalarExpression(
        "LEAST",
        Array(intColRef, LiteralValue(2, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = WidthBucket(intCol, Literal(0), Literal(10), Literal(5)),
      v2Expr = new GeneralScalarExpression(
        "WIDTH_BUCKET",
        Array(
          intColRef,
          LiteralValue(0, IntegerType),
          LiteralValue(10, IntegerType),
          LiteralValue(5, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = Sqrt(Pow(Abs(intCol, failOnError = true), Literal(2))),
      v2Expr = new GeneralScalarExpression(
        "SQRT",
        Array(
          new GeneralScalarExpression(
            "POWER",
            Array(new GeneralScalarExpression("ABS", Array(intColRef)),
              LiteralValue(2, IntegerType))))))
  }

  test("round trip conversion of bitwise functions") {
    val intCol = $"cint".int
    val intColRef = FieldReference("cint")

    checkRoundTripConversion(
      catalystExpr = BitwiseNot(intCol),
      v2Expr = new GeneralScalarExpression("~", Array(intColRef)))

    checkRoundTripConversion(
      catalystExpr = BitwiseAnd(intCol, Literal(3)),
      v2Expr = new GeneralScalarExpression("&", Array(
        intColRef,
        LiteralValue(3, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = BitwiseOr(intCol, Literal(1)),
      v2Expr = new GeneralScalarExpression("|", Array(
        intColRef,
        LiteralValue(1, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = BitwiseXor(intCol, Literal(5)),
      v2Expr = new GeneralScalarExpression("^", Array(
        intColRef,
        LiteralValue(5, IntegerType))))
  }

  test("round trip conversion of predicate expressions") {
    val intCol = $"cint".int
    val intColRef = FieldReference("cint")
    checkRoundTripConversion(
      catalystExpr = IsNull($"a".boolean),
      v2Expr = new Predicate("IS_NULL", Array(FieldReference("a"))))

    checkRoundTripConversion(
      catalystExpr = IsNotNull($"a".boolean),
      v2Expr = new Predicate("IS_NOT_NULL", Array(FieldReference("a"))))

    checkV2Conversion(
      catalystExpr = Not($"a".boolean),
      v2Expr = new V2Not(new Predicate(
        "=",
        Array(FieldReference("a"), LiteralValue(true, BooleanType)))))

    checkCatalystConversion(
      v2Expr = new V2Not(new Predicate(
        "=",
        Array(FieldReference("a"), LiteralValue(true, BooleanType)))),
      catalystExpr = Not(EqualTo($"a".boolean, Literal(true))))
    checkRoundTripConversion(
      catalystExpr = EqualTo(intCol, Literal(2)),
      v2Expr = new Predicate(
        "=",
        Array(intColRef, LiteralValue(2, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = EqualNullSafe(intCol, Literal(2)),
      v2Expr = new Predicate(
        "<=>",
        Array(intColRef, LiteralValue(2, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = GreaterThan(intCol, Literal(2)),
      v2Expr = new Predicate(
        ">",
        Array(intColRef, LiteralValue(2, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = GreaterThanOrEqual(intCol, Literal(2)),
      v2Expr = new Predicate(
        ">=",
        Array(intColRef, LiteralValue(2, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = LessThan(intCol, Literal(2)),
      v2Expr = new Predicate(
        "<",
        Array(intColRef, LiteralValue(2, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = LessThanOrEqual(intCol, Literal(2)),
      v2Expr = new Predicate(
        "<=",
        Array(intColRef, LiteralValue(2, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = Not(EqualTo(intCol, Literal(2))),
      v2Expr = new Predicate(
        "<>",
        Array(intColRef, LiteralValue(2, IntegerType))))

    checkRoundTripConversion(
      catalystExpr = StartsWith($"a".string, Literal("foo")),
      v2Expr = new Predicate(
        "STARTS_WITH",
        Array(FieldReference("a"), LiteralValue(UTF8String.fromString("foo"), StringType))))

    checkRoundTripConversion(
      catalystExpr = EndsWith($"a".string, Literal("bar")),
      v2Expr = new Predicate(
        "ENDS_WITH",
        Array(FieldReference("a"), LiteralValue(UTF8String.fromString("bar"), StringType))))

    checkRoundTripConversion(
      catalystExpr = Contains($"a".string, Literal("baz")),
      v2Expr = new Predicate(
        "CONTAINS",
        Array(FieldReference("a"), LiteralValue(UTF8String.fromString("baz"), StringType))))

    checkRoundTripConversion(
      catalystExpr = In($"a".int, Seq(Literal(1), Literal(2), Literal(3))),
      v2Expr = new Predicate("IN", Array(
        FieldReference("a"),
        LiteralValue(1, IntegerType),
        LiteralValue(2, IntegerType),
        LiteralValue(3, IntegerType))))
  }

  test("Constant foldable CASE_WHEN expression") {
    checkV2Conversion(
      catalystExpr = CaseWhen(
        Seq(
          (EqualTo(Literal(1), Literal(2)), Literal("a")),
          (EqualTo(Literal(3), Literal(3)), Literal("b"))),
        None),
      v2Expr = LiteralValue(UTF8String.fromString("b"), StringType)
    )

    checkV2Conversion(
      catalystExpr = CaseWhen(
        Seq((EqualTo(Literal(1), Literal(1)), Literal("yes"))),
        Some(Literal("no"))),
      v2Expr = LiteralValue(UTF8String.fromString("yes"), StringType)
    )
  }

  test("Constant foldable math functions") {
    checkV2Conversion(
      catalystExpr = Log10(Literal(100.0)),
      v2Expr = LiteralValue(2.0, DoubleType)
    )

    checkV2Conversion(
      catalystExpr = Abs(Literal(-5), failOnError = true),
      v2Expr = LiteralValue(5, IntegerType)
    )

    checkV2Conversion(
      catalystExpr = UnaryMinus(Literal(5), failOnError = true),
      v2Expr = LiteralValue(-5, IntegerType)
    )

    checkV2Conversion(
      catalystExpr = Log2(Literal(8.0)),
      v2Expr = LiteralValue(3.0, DoubleType)
    )

    checkV2Conversion(
      catalystExpr = Sqrt(Literal(4.0)),
      v2Expr = LiteralValue(2.0, DoubleType)
    )

    checkV2Conversion(
      catalystExpr = Floor(Literal(3.7)),
      v2Expr = LiteralValue(3L, LongType)
    )

    checkV2Conversion(
      catalystExpr = Ceil(Literal(3.1)),
      v2Expr = LiteralValue(4L, LongType)
    )
  }

  test("Partial constant folding of math functions") {
    checkV2Conversion(
      catalystExpr = Log10(Literal(100.0)) + $"cint".int,
      v2Expr = new GeneralScalarExpression("+", Array(
        LiteralValue(2.0, DoubleType),
        FieldReference("cint"))))

    checkV2Conversion(
      catalystExpr = Abs(Literal(-10), failOnError = true) * $"cdouble".double,
      v2Expr = new GeneralScalarExpression("*", Array(
        LiteralValue(10, IntegerType),
        FieldReference("cdouble"))))

    checkV2Conversion(
      catalystExpr = Sqrt(Literal(16.0)) - $"cint".int,
      v2Expr = new GeneralScalarExpression("-", Array(
        LiteralValue(4.0, DoubleType),
        FieldReference("cint"))))

    checkV2Conversion(
      catalystExpr = $"cdouble".double / Log2(Literal(32.0)),
      v2Expr = new GeneralScalarExpression("/", Array(
        FieldReference("cdouble"),
        LiteralValue(5.0, DoubleType))))

    checkV2Conversion(
      catalystExpr = Floor(Literal(7.9)) + Ceil(Literal(2.1)),
      v2Expr = LiteralValue(10L, LongType))

    checkV2Conversion(
      catalystExpr = $"cint".int % Abs(Literal(-3), failOnError = true),
      v2Expr = new GeneralScalarExpression("%", Array(
        FieldReference("cint"),
        LiteralValue(3, IntegerType))))

    checkV2Conversion(
      catalystExpr = Exp(Literal(0.0)) * $"cdouble".double,
      v2Expr = new GeneralScalarExpression("*", Array(
        LiteralValue(1.0, DoubleType),
        FieldReference("cdouble"))))
  }

  test("VariantGet translates to V2VariantGet connector expression") {
    val ref = AttributeReference("v", VariantType)()
    val path = Literal.create("$.city", StringType)
    val expr = VariantGet(ref, path, StringType, failOnError = true)
    val gt = GreaterThan(expr, Literal.create("NYC", StringType))
    val result = new V2ExpressionBuilder(gt, isPredicate = true).build()
    result match {
      case Some(v2pred: Predicate) if v2pred.name() == ">" =>
        v2pred.children()(0) match {
          case vg: V2VariantGet =>
            assert(vg.path() == "$.city")
            assert(vg.targetType() == StringType)
            assert(vg.failOnError())
            assert(vg.timeZoneId() == null)
            assert(vg.children().length == 1)
            assert(vg.children()(0) == FieldReference("v"))
          case other => fail(s"expected V2VariantGet, got ${other.getClass.getName}")
        }
      case _ => fail("expected predicate with name '>'")
    }
  }

  test("try_variant_get translates with failOnError=false") {
    val ref = AttributeReference("v", VariantType)()
    val path = Literal.create("$.city", StringType)
    val expr = VariantGet(ref, path, StringType, failOnError = false)
    val gt = GreaterThan(expr, Literal.create("NYC", StringType))
    val result = new V2ExpressionBuilder(gt, isPredicate = true).build()
    result match {
      case Some(v2pred: Predicate) if v2pred.name() == ">" =>
        v2pred.children()(0) match {
          case vg: V2VariantGet =>
            assert(!vg.failOnError())
            assert(vg.path() == "$.city")
          case other => fail(s"expected V2VariantGet, got ${other.getClass.getName}")
        }
      case _ => fail("expected predicate with name '>'")
    }
  }

  test("VariantGet predicate is translated by translateFilterV2") {
    val ref = AttributeReference("v", VariantType)()
    val path = Literal.create("$.city", StringType)
    val expr = VariantGet(ref, path, StringType, failOnError = true)
    val gt = GreaterThan(expr, Literal.create("NYC", StringType))
    val result = DataSourceV2Strategy.translateFilterV2(gt)
    assert(result.isDefined)
    result.get.children()(0) match {
      case vg: V2VariantGet =>
        assert(vg.path() == "$.city")
        assert(vg.targetType() == StringType)
        assert(vg.failOnError())
      case other =>
        fail(s"expected V2VariantGet in translated predicate, got " +
          s"${other.getClass.getName}")
    }
  }

  test("VariantGet with integer targetType preserves type") {
    val ref = AttributeReference("v", VariantType)()
    val path = Literal.create("$.count", StringType)
    val expr = VariantGet(ref, path, IntegerType, failOnError = true)
    val gt = GreaterThan(expr, Literal(100))
    val result = new V2ExpressionBuilder(gt, isPredicate = true).build()
    assert(result.isDefined)
    result.get.children()(0) match {
      case vg: V2VariantGet =>
        assert(vg.path() == "$.count")
        assert(vg.targetType() == IntegerType)
      case other => fail(s"expected V2VariantGet, got ${other.getClass.getName}")
    }
  }

  gridTest("VariantGet translation uses the captured path parser mode")(
      Seq(false, true)) { legacy =>
    val ref = AttributeReference("v", VariantType)()
    val conf = SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key
    for {
      (path, modeSensitive) <- Seq(
        "$['city']" -> false,
        """$.a\nb""" -> false,
        """$['a\qb']""" -> false,
        """$['a\nb']""" -> true,
        """$["a\nb"]""" -> true,
        """$['a\']""" -> true)
      failOnError <- Seq(false, true)
    } {
      val expression = VariantGet(
        ref, Literal(path), BooleanType, failOnError, legacyPathBackslashAsLiteral = legacy)
      val expected = Option.when(!legacy || !modeSensitive)(
        new V2VariantGet(FieldReference("v"), path, BooleanType, failOnError, null))
      withSQLConf(conf -> (!legacy).toString) {
        assert(new V2ExpressionBuilder(expression).build() == expected)
        testTranslateFilter(expression,
          expected.map(extraction => new Predicate("BOOLEAN_EXPRESSION", Array(extraction))))
      }
    }
  }

  test("VariantGet with non-foldable path returns None") {
    val ref = AttributeReference("v", VariantType)()
    val s = AttributeReference("s", StringType)()
    val expr = VariantGet(ref, s, StringType, failOnError = true)
    val result = new V2ExpressionBuilder(expr).build()
    assert(result.isEmpty, "non-foldable path should not translate")
  }

  test("VariantGet with a [*] path returns None") {
    val ref = AttributeReference("v", VariantType)()
    val wildcard = VariantGet(ref, Literal("$.a[*].b"), StringType, failOnError = true)
    assert(new V2ExpressionBuilder(wildcard).build().isEmpty)
    // `['*']` is an object key.
    val key = VariantGet(ref, Literal("$['*']"), StringType, failOnError = true)
    assert(new V2ExpressionBuilder(key).build().isDefined)
  }

  test("VariantGet with foldable null path returns None") {
    val ref = AttributeReference("v", VariantType)()
    val nullPath = Literal.create(null, StringType)
    val expr = VariantGet(ref, nullPath, StringType, failOnError = true)
    val result = new V2ExpressionBuilder(expr).build()
    assert(result.isEmpty, "null path should not translate (graceful, no NPE)")
  }

  test("VariantGet into a map with collated keys is not translated") {
    // Such an extraction applies spark.sql.mapKeyDedupPolicy to field names that are equal under
    // the collation, which the connector VariantGet does not carry.
    val ref = AttributeReference("v", VariantType)()
    val lcaseKeys = MapType(StringType("UTF8_LCASE"), IntegerType)
    def isNullOfGet(targetType: DataType, failOnError: Boolean): Option[V2Expression] =
      new V2ExpressionBuilder(IsNull(VariantGet(ref, Literal("$"), targetType, failOnError,
        Some("UTC"), legacyPathBackslashAsLiteral = false)), isPredicate = true).build()
    Seq(
      lcaseKeys,
      ArrayType(lcaseKeys),
      new StructType().add("m", lcaseKeys),
      MapType(StringType, lcaseKeys)).foreach { targetType =>
      Seq(false, true).foreach { failOnError =>
        assert(isNullOfGet(targetType, failOnError).isEmpty, s"${targetType.sql} $failOnError")
      }
    }
    // Other target types keep their translation.
    Seq(MapType(StringType, IntegerType), IntegerType).foreach { targetType =>
      val expected = new Predicate("IS_NULL", Array[V2Expression](
        new V2VariantGet(FieldReference("v"), "$", targetType, false, "UTC")))
      assert(isNullOfGet(targetType, failOnError = false) == Some(expected), targetType.sql)
    }
  }

  test("A variant extraction into a map with collated keys is not offered to a DSv2 scan") {
    // Spark applies spark.sql.mapKeyDedupPolicy to field names that are equal under the
    // collation, see `VariantGet.buildMap`, which a pushed extraction does not carry.
    val lcaseKeys = MapType(StringType("UTF8_LCASE"), IntegerType)
    val dedupTargets = Seq[DataType](
      lcaseKeys,
      ArrayType(lcaseKeys),
      new StructType().add("m", lcaseKeys),
      MapType(StringType, lcaseKeys))
    val otherTargets = Seq[DataType](MapType(StringType, IntegerType), IntegerType)
    // The target types of the extractions that a scan builder accepting every extraction is
    // offered for a query extracting each of `targets` from a VARIANT column, with variant_get,
    // try_variant_get, a cast and a TRY cast.
    def offeredTypes(targets: Seq[DataType]): Seq[DataType] = {
      val table = new RecordingVariantPushdownTable(new StructType().add("v", VariantType))
      val relation =
        DataSourceV2Relation.create(table, None, None, CaseInsensitiveStringMap.empty)
      val v = relation.output.head
      val extractions = targets.zipWithIndex.flatMap { case (target, i) =>
        Seq(
          VariantGet(v, Literal(s"$$.f$i"), target, failOnError = true, timeZoneId = Some("UTC")),
          VariantGet(v, Literal(s"$$.f$i"), target, failOnError = false, timeZoneId = Some("UTC")),
          Cast(v, target, Some("UTC"), EvalMode.ANSI),
          Cast(v, target, Some("UTC"), EvalMode.TRY))
      }
      V2ScanRelationPushDown(
        Project(extractions.zipWithIndex.map { case (e, i) => Alias(e, s"e$i")() }, relation))
      assert(table.builder != null && table.builder.offered.nonEmpty,
        "the scan builder was offered no variant extraction")
      table.builder.offered.map(_.expectedDataType())
    }
    withSQLConf(
        SQLConf.PUSH_VARIANT_INTO_SCAN.key -> "true",
        SQLConf.PUSH_VARIANT_INTO_SCAN_DEFER_CAST_ERROR.key -> "false",
        SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS.key -> "false") {
      val offered = offeredTypes(dedupTargets ++ otherTargets)
      // The other extractions are offered, so the pushdown ran.
      otherTargets.foreach(t => assert(offered.contains(t), s"${t.sql} in $offered"))
      dedupTargets.foreach(t => assert(!offered.contains(t), s"${t.sql} in $offered"))
    }
    // With the legacy config set, such a map keeps every field, so the extraction is offered.
    withSQLConf(
        SQLConf.PUSH_VARIANT_INTO_SCAN.key -> "true",
        SQLConf.PUSH_VARIANT_INTO_SCAN_DEFER_CAST_ERROR.key -> "false",
        SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS.key -> "true") {
      val offered = offeredTypes(dedupTargets)
      dedupTargets.foreach(t => assert(offered.contains(t), s"${t.sql} in $offered"))
    }
  }

  test("SPARK-60542: percentile_cont over nanosecond timestamps is not pushed down") {
    def translate(agg: AggregateFunction): Option[V2Expression] =
      new V2ExpressionBuilder(AggregateExpression(agg, Complete, isDistinct = false)).build()
    val d = AttributeReference("d", DoubleType)()
    val ts = AttributeReference("ts", TimestampNTZNanosType(9))()
    assert(translate(new Percentile(d, Literal(0.5))).isDefined)
    // A source would interpolate with its own rounding; percentile_disc returns an input value.
    assert(translate(new Percentile(ts, Literal(0.5))).isEmpty)
    assert(translate(PercentileDisc(ts, Literal(0.5))).isDefined)
  }

  test("SPARK-62950: a null-on-error date_add from try_add is not pushed down") {
    val d = AttributeReference("d", DateType)()
    val n = AttributeReference("n", IntegerType)()
    val since = Literal(LocalDate.of(2020, 1, 1))
    assert(new V2ExpressionBuilder(DateAdd(d, n)).build().isDefined)
    assert(new V2ExpressionBuilder(GreaterThan(DateAdd(d, n), since), isPredicate = true)
      .buildPredicate().isDefined)
    // A source's DATE_ADD may fail where try_add returns NULL.
    assert(new V2ExpressionBuilder(DateAdd(d, n, nullOnError = true)).build().isEmpty)
    assert(new V2ExpressionBuilder(
      GreaterThan(DateAdd(d, n, nullOnError = true), since), isPredicate = true)
      .buildPredicate().isEmpty)
  }

  test("SPARK-61560: time-zone-dependent expressions are pushed only with the rules of the JVM " +
      "default time zone") {
    assert(TimeZone.getDefault.getID == "America/Los_Angeles")
    // Another ID for the rules of America/Los_Angeles, and a zone with other rules.
    val sameRules = "US/Pacific"
    val otherRules = "Pacific/Honolulu"
    val ts = AttributeReference("ts", TimestampType)()
    def hourOf(attr: Attribute, zone: String): Option[V2Expression] =
      new V2ExpressionBuilder(Hour(attr, Some(zone))).build()
    def castToDate(zone: String): Option[V2Expression] =
      new V2ExpressionBuilder(Cast(ts, DateType, Some(zone), EvalMode.ANSI)).build()
    def maxHourOf(zone: String): Option[V2Expression] = new V2ExpressionBuilder(
      AggregateExpression(Max(Hour(ts, Some(zone))), Complete, isDistinct = false)).build()
    def checkHour(actual: Option[V2Expression], column: String): Unit = actual match {
      case Some(e: V2Extract) =>
        assert(e.field() == "HOUR" && e.source() == FieldReference(column))
      case other => fail(s"expected EXTRACT(HOUR FROM $column), got $other")
    }
    val castTs = new V2Cast(FieldReference("ts"), TimestampType, DateType)

    // A source would evaluate the expression in its own zone: Spark keeps it.
    assert(hourOf(ts, otherRules).isEmpty)
    assert(castToDate(otherRules).isEmpty)
    assert(maxHourOf(otherRules).isEmpty)
    // The zone has the rules of the JVM default: the source gets the same result.
    checkHour(hourOf(ts, sameRules), "ts")
    assert(castToDate(sameRules).contains(castTs))
    // A timestamp without time zone does not depend on the zone.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      Seq(TimestampNTZType, TimestampNTZNanosType(9)).foreach { ntzType =>
        checkHour(hourOf(AttributeReference("ntz", ntzType)(), otherRules), "ntz")
      }
    }
    // DDL metadata describes a condition or value rather than a source evaluation.
    checkHour(new V2ExpressionBuilder(Hour(ts, Some(otherRules)), checkTimeZone = false).build(),
      "ts")
    // The legacy conf restores the zone-ignoring translation.
    withSQLConf(SQLConf.LEGACY_PUSH_DOWN_DATETIME_IGNORING_TIME_ZONE.key -> "true") {
      checkHour(hourOf(ts, otherRules), "ts")
      assert(castToDate(otherRules).contains(castTs))
      assert(maxHourOf(otherRules).isDefined)
    }
    // An expression the guard never reads translates the same under both settings.
    val gt = GreaterThan(attrInts.head._1, Literal(1))
    val v2Gt = new Predicate(">",
      Array[V2Expression](FieldReference("cint"), LiteralValue(1, IntegerType)))
    Seq("false", "true").foreach { legacy =>
      withSQLConf(SQLConf.LEGACY_PUSH_DOWN_DATETIME_IGNORING_TIME_ZONE.key -> legacy) {
        assert(new V2ExpressionBuilder(gt, isPredicate = true).build().contains(v2Gt))
      }
    }
  }

  test("SPARK-62936: decimal arithmetic that Spark rounds to its result scale is not translated") {
    // The result types below, and so which cases Spark rounds, assume precision loss is allowed.
    withSQLConf(SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> "true") {
      val d = AttributeReference("d", DecimalType(10, 2))()
      val big = AttributeReference("big", DecimalType(38, 18))()
      val three = Literal(BigDecimal("3"))
      val tiny = Literal(BigDecimal("0.000000000000000004"))
      // Spark rounds these to DECIMAL(14, 6), DECIMAL(38, 6) and DECIMAL(38, 17).
      val rounded = Seq(
        Divide(d, three, EvalMode.ANSI),
        Multiply(big, big, EvalMode.ANSI),
        Add(big, tiny, EvalMode.ANSI),
        Subtract(big, tiny, EvalMode.ANSI))
      val exact = Seq(
        Add(d, d, EvalMode.ANSI),
        Subtract(d, three, EvalMode.ANSI),
        Multiply(d, three, EvalMode.ANSI),
        Remainder(d, three, EvalMode.ANSI),
        Divide(AttributeReference("x", DoubleType)(), Literal(2.0), EvalMode.ANSI))
      rounded.foreach { e =>
        assert(new V2ExpressionBuilder(e).build().isEmpty, e)
        assert(new V2ExpressionBuilder(EqualTo(e, d), isPredicate = true).build().isEmpty, e)
        // DDL metadata is converted back to catalyst expressions, which apply Spark's types.
        assert(new V2ExpressionBuilder(e, checkResultScale = false).build().isDefined, e)
      }
      exact.foreach { e => assert(new V2ExpressionBuilder(e).build().isDefined, e) }
      // The scale of an addition is not reduced without precision loss, but a multiplication whose
      // exact scale exceeds 38 is still rounded.
      withSQLConf(SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> "false") {
        assert(new V2ExpressionBuilder(Add(big, tiny, EvalMode.ANSI)).build().isDefined)
        val wide = AttributeReference("wide", DecimalType(38, 20))()
        assert(new V2ExpressionBuilder(Multiply(wide, wide, EvalMode.ANSI)).build().isEmpty)
      }
      withSQLConf(SQLConf.LEGACY_PUSH_DOWN_DECIMAL_ARITHMETIC_IGNORING_RESULT_SCALE.key -> "true") {
        rounded.foreach { e => assert(new V2ExpressionBuilder(e).build().isDefined, e) }
      }
    }
  }

  test("VariantGet with non-column child returns None") {
    val lit = Literal("v")
    val path = Literal.create("$.a", StringType)
    val expr = VariantGet(lit, path, StringType, failOnError = true)
    val result = new V2ExpressionBuilder(expr).build()
    assert(result.isEmpty, "non-column child should not translate")
  }

  test("VariantGet boolean targetType wraps in BOOLEAN_EXPRESSION predicate when isPredicate") {
    val ref = AttributeReference("v", VariantType)()
    val path = Literal.create("$.flag", StringType)
    val expr = VariantGet(ref, path, BooleanType, failOnError = true)
    val result = new V2ExpressionBuilder(expr, isPredicate = true).build()
    result match {
      case Some(p: Predicate) if p.name() == "BOOLEAN_EXPRESSION" =>
        p.children()(0) match {
          case vg: V2VariantGet =>
            assert(vg.targetType() == BooleanType)
          case other =>
            fail(s"expected V2VariantGet inside BOOLEAN_EXPRESSION, got " +
              s"${other.getClass.getName}")
        }
      case _ => fail(s"expected BOOLEAN_EXPRESSION predicate, got $result")
    }
  }

  test("VariantGet boolean targetType translates under Or (isPredicate path)") {
    val ref = AttributeReference("v", VariantType)()
    val path = Literal.create("$.flag", StringType)
    val boolExpr = VariantGet(ref, path, BooleanType, failOnError = true)
    val x = AttributeReference("x", IntegerType)()
    val orExpr = Or(boolExpr, GreaterThan(x, Literal(0)))
    // BOOLEAN_EXPRESSION wraps the boolean VariantGet so Or receives a V2Predicate operand.
    val result = new V2ExpressionBuilder(orExpr, isPredicate = true).build()
    assert(result.isDefined, "Or with boolean VariantGet should translate to a V2 predicate")
    result.get match {
      case p: Predicate => // expected
      case other => fail(s"expected a Predicate, got ${other.getClass.getName}")
    }
  }

  test("VariantGet boolean targetType is scalar when not isPredicate") {
    val ref = AttributeReference("v", VariantType)()
    val path = Literal.create("$.flag", StringType)
    val expr = VariantGet(ref, path, BooleanType, failOnError = true)
    val result = new V2ExpressionBuilder(expr, isPredicate = false).build()
    result match {
      case Some(vg: V2VariantGet) =>
        assert(vg.targetType() == BooleanType)
      case _ => fail(s"expected V2VariantGet scalar when isPredicate=false, got $result")
    }
  }

  test("V2VariantGet toString renders as variant_get SQL") {
    val ref = AttributeReference("v", VariantType)()
    val vg = new V2VariantGet(FieldReference("v"), "$.city", StringType, true, null)
    assert(vg.toString == "variant_get(v, '$.city', string)")
  }

  test("V2VariantGet toString renders as try_variant_get with timezone") {
    val vg = new V2VariantGet(FieldReference("v"), "$.ts", TimestampType, false, "UTC")
    assert(vg.toString == "try_variant_get(v, '$.ts', timestamp, tz=UTC)")
  }

  test("VariantGet with resolved timeZoneId passes it through the builder") {
    val ref = AttributeReference("v", VariantType)()
    val path = Literal.create("$.ts", StringType)
    val expr = VariantGet(ref, path, TimestampType, failOnError = true, timeZoneId = Some("UTC"))
    val gt = GreaterThan(expr, Literal.create(null, TimestampType))
    val result = new V2ExpressionBuilder(gt, isPredicate = true).build()
    assert(result.isDefined)
    result.get.children()(0) match {
      case vg: V2VariantGet =>
        assert(vg.timeZoneId() == "UTC")
        assert(vg.targetType() == TimestampType)
      case other => fail(s"expected V2VariantGet, got ${other.getClass.getName}")
    }
  }

  test("VariantGet with struct-nested variant column translates to nested FieldReference") {
    val structType = StructType(Seq(StructField("v", VariantType)))
    val parentRef = AttributeReference("s", structType)()
    val nestedVariant = GetStructField(parentRef, 0)
    val path = Literal.create("$.city", StringType)
    val expr = VariantGet(nestedVariant, path, StringType, failOnError = true)
    val gt = GreaterThan(expr, Literal.create("NYC", StringType))
    val result = new V2ExpressionBuilder(gt, isPredicate = true).build()
    assert(result.isDefined)
    result.get.children()(0) match {
      case vg: V2VariantGet =>
        assert(vg.children()(0) == FieldReference(Seq("s", "v")))
        assert(vg.path() == "$.city")
        assert(vg.targetType() == StringType)
      case other => fail(s"expected V2VariantGet with nested FieldReference, got " +
        s"${other.getClass.getName}")
    }
  }

  test("Current Like functions are not supported") {
    val currentFunctions = Seq(
      CurrentDate(),
      CurrentTimestamp(),
      CurrentUser()
    )

    currentFunctions.foreach { catalystExpr =>
      assert(new V2ExpressionBuilder(catalystExpr).build().isEmpty)
    }
  }

  test("SPARK-53474: Check failure when datasourceV2ExprFolding = false") {
    // when spark.sql.optimizer.datasourceV2ExprFolding = true
    // expression will first convert to V2 expressions, then fold to constant
    val expr = Abs(Literal(-5), failOnError = true)
    checkV2Conversion(expr, LiteralValue(5, IntegerType))

    withSQLConf("spark.sql.optimizer.datasourceV2ExprFolding" -> "false") {
      // when spark.sql.optimizer.datasourceV2ExprFolding = false
      // expression will be converted to V2 expressions, but not folded
      checkV2Conversion(expr,
        new GeneralScalarExpression("ABS", Array(LiteralValue(-5, IntegerType))))
    }
  }

  test("SPARK-58428: translating an expression that failed to evaluate does not loop forever") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      // `coalesce(c, 1 div 0) = 1`. Constant folding defers the divide by zero error because the
      // failing expression sits in a conditional branch, so it is tagged FAILED_TO_EVALUATE and
      // left as is. `div` returns BIGINT, so `c` is LONG to keep the `coalesce` inputs equal.
      val c = AttributeReference("c", LongType)()
      val predicate =
        EqualTo(Coalesce(Seq(c, IntegralDivide(Literal(1), Literal(0)))), Literal(1L))
      val folded = ConstantFolding.constantFolding(predicate)
      assert(
        folded.exists(_.containsTag(ConstantFolding.FAILED_TO_EVALUATE)),
        "expected the divide by zero branch to be tagged FAILED_TO_EVALUATE")

      // Translating such an expression used to recurse forever. Note that a regression hangs
      // this test instead of failing it, as the recursion is in tail position.
      assert(new V2ExpressionBuilder(folded, isPredicate = true).build().isEmpty)
    }
  }

  test("inferred filters use dotted names for nested columns") {
    val tableSchema = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("s", StructType(Seq(
        StructField("tz", StringType, nullable = true))), nullable = true)))
    val inferredFilter =
      EqualTo(AttributeReference("s.tz", StringType)(), Literal("UTC"))
    val relation = DataSourceV2Relation.create(
      new InMemoryCatalystFilterTable(tableSchema, Seq(inferredFilter)),
      None,
      None,
      CaseInsensitiveStringMap.empty)
    val id = relation.output.find(_.name == "id").get
    val struct = relation.output.find(_.name == "s").get
    val expected = EqualTo(GetStructField(struct, 0, Some("tz")), Literal("UTC"))

    val pushedPlan = V2ScanRelationPushDown(Filter(EqualTo(id, Literal(1L)), relation))
    assert(pushedPlan.exists {
      case scan: DataSourceV2ScanRelation =>
        scan.inferredFilters.exists(_.child.semanticEquals(expected))
      case _ => false
    }, s"expected rebound nested inferred filter in:\n$pushedPlan")
  }

  test("inferred filters support quoted dotted name parts") {
    val tableSchema = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("a.b", StructType(Seq(
        StructField("c.d", StringType, nullable = true))), nullable = true)))
    val inferredFilter =
      EqualTo(AttributeReference("`a.b`.`c.d`", StringType)(), Literal("PST"))
    val relation = DataSourceV2Relation.create(
      new InMemoryCatalystFilterTable(tableSchema, Seq(inferredFilter)),
      None,
      None,
      CaseInsensitiveStringMap.empty)
    val id = relation.output.find(_.name == "id").get
    val struct = relation.output.find(_.name == "a.b").get
    val expected = EqualTo(GetStructField(struct, 0, Some("c.d")), Literal("PST"))

    val pushedPlan = V2ScanRelationPushDown(Filter(EqualTo(id, Literal(1L)), relation))
    assert(pushedPlan.exists {
      case scan: DataSourceV2ScanRelation =>
        scan.inferredFilters.exists(_.child.semanticEquals(expected))
      case _ => false
    }, s"expected rebound quoted inferred filter in:\n$pushedPlan")
  }

  test("inferred filters require originals from the pushed query filters") {
    val schema = StructType(Seq(StructField("id", LongType, nullable = false)))
    val inferred = GreaterThanOrEqual(AttributeReference("id", LongType)(), Literal(0L))
    val reconstructed = GreaterThan(AttributeReference("id", LongType)(), Literal(5L))
    Seq(Nil, Seq(Literal.TrueLiteral), Seq(reconstructed)).foreach { originals =>
      val relation = DataSourceV2Relation.create(
        new InMemoryCatalystFilterTable(schema, Seq(inferred),
          reportedOriginals = Some(originals)), None, None, CaseInsensitiveStringMap.empty)
      val id = relation.output.head
      val plan = V2ScanRelationPushDown(Filter(GreaterThan(id, Literal(5L)), relation))
      assert(findScan(plan).inferredFilters.isEmpty)
    }
  }

  test("invalid inferred filter warnings identify the original predicates") {
    val schema = new StructType().add("id", LongType)
    val reportedId = AttributeReference("id", LongType)()
    val original = GreaterThan(reportedId, Literal(5L))
    val inferred = GreaterThanOrEqual(reportedId, Literal(0L))
    val relation = DataSourceV2Relation.create(
      new InMemoryCatalystFilterTable(schema, Seq(inferred),
        reportedOriginals = Some(Seq(original))), None, None, CaseInsensitiveStringMap.empty)
    val appender = new LogAppender("invalid inferred originals")
    withLogAppender(appender, level = Some(Level.WARN)) {
      val plan = V2ScanRelationPushDown(
        Filter(GreaterThan(relation.output.head, Literal(5L)), relation))
      assert(findScan(plan).inferredFilters.isEmpty)
    }
    val warnings = appender.loggingEvents.map(_.getMessage.getFormattedMessage)
    assert(warnings.exists(message => message.contains(inferred.toString) &&
      message.contains(original.toString)))
  }

  gridTest("inferred filter mappings preserve each implication")(
      for {
        estimateInferred <- Seq(false, true)
        mapping <- Seq("one to one", "one to many", "many to one", "many to many",
          "alternative proofs", "duplicate proof")
      } yield (estimateInferred, mapping)) { case (estimateInferred, mapping) =>
    withSQLConf(SQLConf.PRESERVE_QUERY_FILTER_ORDER.key -> "true") {
      val schema = new StructType().add("id", LongType).add("value", LongType)
      val reportedValue = AttributeReference("value", LongType)()
      val lower = GreaterThanOrEqual(reportedValue, Literal(0L))
      val upper = LessThanOrEqual(reportedValue, Literal(100L))
      val report: Seq[Expression] => Seq[InferredFilter] = { originals =>
        val Seq(first, second) = originals
        mapping match {
          case "one to one" => Seq(InferredFilter(lower, Seq(first)))
          case "one to many" => Seq(InferredFilter(And(lower, upper), Seq(first)))
          case "many to one" => Seq(InferredFilter(lower, Seq(first, second)))
          case "many to many" => Seq(InferredFilter(And(lower, upper), Seq(first, second)))
          case "alternative proofs" =>
            Seq(InferredFilter(lower, Seq(first)), InferredFilter(lower, Seq(second)))
          case "duplicate proof" => Seq.fill(2)(InferredFilter(lower, Seq(first)))
        }
      }
      val relation = DataSourceV2Relation.create(
        new InMemoryCatalystFilterTable(schema, estimateInferred = estimateInferred,
          inferredFilterBuilder = Some(report)), None, None, CaseInsensitiveStringMap.empty)
      val Seq(id, value) = relation.output
      val first = GreaterThan(id, Literal(5L))
      val second = LessThan(id, Literal(10L))
      val plan = V2ScanRelationPushDown(Filter(And(first, second), relation))
      val scan = findScan(plan)
      val reboundLower = GreaterThanOrEqual(value, Literal(0L))
      val reboundUpper = LessThanOrEqual(value, Literal(100L))
      val expectedOriginals = if (mapping == "many to one" || mapping == "many to many") {
        Seq(first, second)
      } else {
        Seq(first)
      }
      val expected = mapping match {
        case "alternative proofs" =>
          Seq(InferredFilter(reboundLower, Seq(first)), InferredFilter(reboundLower, Seq(second)))
        case "one to many" | "many to many" =>
          Seq(reboundLower, reboundUpper).map(InferredFilter(_, expectedOriginals))
        case _ => Seq(InferredFilter(reboundLower, expectedOriginals))
      }
      assert(scan.inferredFilters == expected)
      val markers = filterConditions(plan).flatMap(_.collect {
        case inferred: InferredFilter => inferred
      })
      val expectedPredicates = ExpressionSet(expected.map(_.child))
      assert(markers.size == (if (estimateInferred) 0 else expectedPredicates.size))
      if (!estimateInferred) {
        assert(ExpressionSet(markers.map(_.child)) == expectedPredicates)
      }
    }
  }

  test("inferred filters exclude user-defined expressions") {
    val schema = StructType(Seq(StructField("id", LongType, nullable = false)))
    val inferredUDF = ScalaUDF(
      function = (() => true),
      dataType = BooleanType,
      children = Nil,
      udfName = Some("inferred_udf"))
    val externalInferredUDF = ExternalUserDefinedFunction(
      name = Some("external_inferred_udf"),
      workerSpec = UDFWorkerSpecification.getDefaultInstance,
      payload = Array.emptyByteArray,
      dataType = BooleanType,
      children = Nil,
      udfDeterministic = true,
      udfNullable = false)

    Seq(inferredUDF, externalInferredUDF).foreach { udf =>
      val relation = DataSourceV2Relation.create(
        new InMemoryCatalystFilterTable(schema, Seq(udf)),
        None,
        None,
        CaseInsensitiveStringMap.empty)
      val id = relation.output.head

      val pushedPlan = V2ScanRelationPushDown(Filter(EqualTo(id, Literal(1L)), relation))
      val scan = pushedPlan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get
      assert(scan.inferredFilters.isEmpty)
      assert(!pushedPlan.exists {
        case Filter(condition, _) => condition.exists(_ eq udf)
        case _ => false
      }, s"user-defined inferred filter $udf must be discarded:\n$pushedPlan")
    }
  }

  test("inferred filters exclude non-deterministic and subquery expressions") {
    val scalarSubquery = ScalarSubquery(
      Project(Seq(Alias(Literal(1L), "value")()), OneRowRelation()))
    val invalidInferredFilters = Seq(
      GreaterThan(Rand(0), Literal(0.5)),
      GreaterThan(scalarSubquery, Literal(0L)))

    invalidInferredFilters.foreach { inferred =>
      val schema = StructType(Seq(StructField("id", LongType, nullable = false)))
      val relation = DataSourceV2Relation.create(
        new InMemoryCatalystFilterTable(schema, Seq(inferred)),
        None,
        None,
        CaseInsensitiveStringMap.empty)
      val pushedPlan = V2ScanRelationPushDown(
        Filter(EqualTo(relation.output.head, Literal(1L)), relation))
      val scan = pushedPlan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get

      assert(scan.inferredFilters.isEmpty)
      assert(!pushedPlan.exists {
        case Filter(condition, _) => condition.exists(_.semanticEquals(inferred))
        case _ => false
      }, s"invalid inferred filter $inferred must be discarded:\n$pushedPlan")
    }
  }

  test("inferred filters ignore unresolvable and ill-typed expressions") {
    val schema = StructType(Seq(StructField("id", LongType, nullable = false)))
    val invalidInferredFilters = Seq(
      GreaterThan(AttributeReference("missing", LongType)(), Literal(0L)),
      GreaterThan(AttributeReference("id", StringType)(), Literal("zero")),
      AttributeReference("id", LongType)())

    invalidInferredFilters.foreach { inferred =>
      val relation = DataSourceV2Relation.create(
        new InMemoryCatalystFilterTable(schema, Seq(inferred)),
        None,
        None,
        CaseInsensitiveStringMap.empty)
      val pushedPlan = V2ScanRelationPushDown(
        Filter(EqualTo(relation.output.head, Literal(1L)), relation))
      val scan = pushedPlan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get
      assert(scan.inferredFilters.isEmpty,
        s"invalid inferred filter $inferred must be ignored:\n$pushedPlan")
    }

    val ambiguousSchema = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("ID", LongType, nullable = false)))
    val ambiguousInferred =
      GreaterThan(AttributeReference("Id", LongType)(), Literal(0L))
    val ambiguousRelation = DataSourceV2Relation.create(
      new InMemoryCatalystFilterTable(ambiguousSchema, Seq(ambiguousInferred)),
      None,
      None,
      CaseInsensitiveStringMap.empty)
    val ambiguousPlan = V2ScanRelationPushDown(
      Filter(EqualTo(ambiguousRelation.output.head, Literal(1L)), ambiguousRelation))
    val ambiguousScan =
      ambiguousPlan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get
    assert(ambiguousScan.inferredFilters.isEmpty,
      s"ambiguous inferred filter must be ignored:\n$ambiguousPlan")
  }

  test("inferred filters reject bound column references after pruning") {
    val schema = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("value", LongType, nullable = false)))
    val inferred = EqualTo(BoundReference(99, LongType, nullable = false), Literal(0L))
    val relation = DataSourceV2Relation.create(
      new InMemoryCatalystFilterTable(schema, Seq(inferred)),
      None,
      None,
      CaseInsensitiveStringMap.empty)
    val id = relation.output.find(_.name == "id").get
    val pushedPlan = V2ScanRelationPushDown(
      Project(Seq(id), Filter(EqualTo(id, Literal(1L)), relation)))
    val scan = pushedPlan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get

    assert(scan.output.map(_.name) == Seq("id"), s"expected value to be pruned:\n$pushedPlan")
    assert(scan.inferredFilters.isEmpty,
      s"bound inferred filter must be ignored after pruning:\n$pushedPlan")
  }

  test("inferred filters exclude expressions unsupported in Filter") {
    val schema = StructType(Seq(StructField("id", LongType, nullable = false)))
    val id = AttributeReference("id", LongType, nullable = false)()
    val windowSpec = WindowSpecDefinition(
      Nil,
      Seq(id.asc),
      SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow))
    val invalidInferredFilters = Seq(
      GreaterThan(Count(id).toAggregateExpression(), Literal(0L)),
      GreaterThan(WindowExpression(RowNumber(), windowSpec), Literal(0)),
      IsNotNull(Explode(CreateArray(Seq(id)))))

    invalidInferredFilters.foreach { inferred =>
      val relation = DataSourceV2Relation.create(
        new InMemoryCatalystFilterTable(schema, Seq(inferred)),
        None,
        None,
        CaseInsensitiveStringMap.empty)
      val pushedPlan = V2ScanRelationPushDown(
        Filter(EqualTo(relation.output.head, Literal(1L)), relation))
      val scan = pushedPlan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get

      assert(scan.inferredFilters.isEmpty,
        s"inferred filter unsupported in Filter must be ignored: $inferred\n$pushedPlan")
    }
  }

  gridTest("inferred filters reject source-reported field ordinals")(
      Seq(false, true)) { estimateInferred =>
    val struct = StructType(Seq(StructField("a", IntegerType), StructField("b", IntegerType)))
    val reportedStruct = StructType(struct.fields.reverse)
    val schema = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("s", struct),
      StructField("arr", ArrayType(struct))))
    val invalidInferredFilters = Seq(
      LessThanOrEqual(
        GetStructField(AttributeReference("s", reportedStruct)(), 0, Some("b")), Literal(0)),
      EqualTo(
        GetArrayStructFields(AttributeReference("arr", ArrayType(reportedStruct))(),
          reportedStruct("b"), 0, 2, containsNull = true),
        CreateArray(Seq(Literal(0)))))

    invalidInferredFilters.foreach { inferred =>
      assert(inferred.resolved && inferred.dataType == BooleanType)
      val relation = DataSourceV2Relation.create(
        new InMemoryCatalystFilterTable(schema, Seq(inferred), estimateInferred = estimateInferred),
        None,
        None,
        CaseInsensitiveStringMap.empty)
      val pushedPlan = V2ScanRelationPushDown(
        Filter(EqualTo(relation.output.head, Literal(1L)), relation))
      val scan = pushedPlan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get

      assert(scan.inferredFilters.isEmpty,
        s"a source field ordinal must be rejected before rebinding: $inferred\n$pushedPlan")
      assert(!pushedPlan.exists {
        case Filter(condition, _) => condition.exists {
          case _: GetStructField | _: GetArrayStructFields => true
          case _ => false
        }
        case _ => false
      })
    }
  }

  gridTest("inferred filters exclude unevaluable and runtime-replaceable expressions")(
      Seq(false, true)) { estimateInferred =>
    val schema = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("ts", TimestampType)))
    val id = AttributeReference("id", LongType, nullable = false)()
    val ts = AttributeReference("ts", TimestampType)()
    val invalidInferredFilters = Seq(
      IsNotNull(TimeWindow(ts, "1 minute", "1 minute", "0 second")),
      EqualTo(SortOrder(id, Ascending), Literal(1L)),
      LessThan(new Nvl(id, Literal(0L)), Literal(100L)),
      new Between(id, Literal(-100L), Literal(100L)))

    invalidInferredFilters.foreach { inferred =>
      assert(inferred.dataType == BooleanType)
      if (!inferred.exists(_.isInstanceOf[TimeWindow])) {
        assert(inferred.resolved)
      }
      val relation = DataSourceV2Relation.create(
        new InMemoryCatalystFilterTable(schema, Seq(inferred), estimateInferred = estimateInferred),
        None,
        None,
        CaseInsensitiveStringMap.empty)
      val condition = EqualTo(relation.output.head, Literal(1L))
      val pushedPlan = V2ScanRelationPushDown(Filter(condition, relation))
      val scan = pushedPlan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get

      assert(scan.inferredFilters.isEmpty,
        s"inferred filter requiring earlier rewrites must be ignored: $inferred\n$pushedPlan")
      val filters = pushedPlan.collect { case Filter(predicate, _) => predicate }
      assert(filters.size == 1 && filters.head.semanticEquals(condition))
    }
  }

  test("Boolean simplification keeps inferred filters out of executable predicates") {
    val schema = StructType(Seq(
      StructField("a", BooleanType, nullable = false),
      StructField("b", BooleanType, nullable = false),
      StructField("c", BooleanType, nullable = false)))
    val inferred = Or(
      EqualTo(AttributeReference("a", BooleanType)(), Literal(true)),
      EqualTo(AttributeReference("b", BooleanType)(), Literal(true)))
    val relation = DataSourceV2Relation.create(
      new InMemoryCatalystFilterTable(schema, Seq(inferred)),
      None,
      None,
      CaseInsensitiveStringMap.empty)
    val a = relation.output.find(_.name == "a").get
    val c = relation.output.find(_.name == "c").get
    val residual = Or(EqualTo(a, Literal(true)), EqualTo(c, Literal(true)))

    val optimized = BooleanSimplification(CombineFilters(
      V2ScanRelationPushDown(Filter(residual, relation))))
    val logicalFilters = optimized.collect { case filter: Filter => filter.condition }
    assert(!logicalFilters.exists(_.references.exists(_.name == "b")),
      s"Boolean simplification must not add inferred predicates to a Filter:\n$optimized")
    val scan = optimized.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get
    assert(scan.inferredFilters.exists(_.references.exists(_.name == "b")))
    val physicalPlans = new DataSourceV2Strategy(spark).apply(optimized)
    assert(!physicalPlans.exists(_.exists {
      case filter: org.apache.spark.sql.execution.FilterExec =>
        filter.condition.references.exists(_.name == "b")
      case _ => false
    }), s"the inferred filter must not reach FilterExec:\n" +
      physicalPlans.mkString("\n"))
  }

  test("inferred filters remain logical adjustment filters without scan opt-in") {
    checkInferredFiltersForScan(addLogicalFilter = true) { tableSchema =>
      new Scan with SupportsSparkFilterEstimation {
        override def readSchema(): StructType = tableSchema

        override def toBatch: Batch = emptyBatch
      }
    }
  }

  test("inferred filters remain metadata for opted-in V1 scan adapters") {
    checkInferredFiltersForScan(addLogicalFilter = false) { tableSchema =>
      new V1Scan with SupportsInferredFilterEstimation {
        override def readSchema(): StructType = tableSchema

        override def toV1TableScan[T <: BaseRelation with TableScan](
            context: SQLContext): T = {
          new BaseRelation with TableScan {
            override def sqlContext: SQLContext = context

            override def schema: StructType = tableSchema

            override def buildScan() = context.sparkContext.emptyRDD[Row]
          }.asInstanceOf[T]
        }
      }
    }
  }

  test("inferred filters remain metadata for opted-in local scans") {
    checkInferredFiltersForScan(addLogicalFilter = false) { tableSchema =>
      new LocalScan with SupportsInferredFilterEstimation {
        override def readSchema(): StructType = tableSchema

        override def rows(): Array[InternalRow] = Array.empty
      }
    }
  }

  test("inferred filters do not block limit pushdown") {
    val (table, relation) = newPushdownRelation()
    val id = relation.output.find(_.name == "id").get
    val plan = Limit(Literal(5), Filter(EqualTo(id, Literal(1L)), relation))

    val pushedPlan = V2ScanRelationPushDown(plan)
    assert(table.builder.pushedLimit.contains(5))
    assertInferredFilter(pushedPlan)
  }

  test("inferred filters do not block offset pushdown") {
    val (table, relation) = newPushdownRelation()
    val id = relation.output.find(_.name == "id").get
    val plan = Offset(Literal(3), Filter(EqualTo(id, Literal(1L)), relation))

    val pushedPlan = V2ScanRelationPushDown(plan)
    assert(table.builder.pushedOffset.contains(3))
    assertInferredFilter(pushedPlan)
  }

  test("inferred filters do not block top-N pushdown") {
    val (table, relation) = newPushdownRelation()
    val id = relation.output.find(_.name == "id").get
    val filtered = Filter(EqualTo(id, Literal(1L)), relation)
    val plan = Limit(Literal(5), Sort(Seq(id.asc), global = true, filtered))

    val pushedPlan = V2ScanRelationPushDown(plan)
    assert(table.builder.pushedTopN.exists(_._2 == 5))
    assertInferredFilter(pushedPlan)
  }

  test("inferred filters do not block aggregate pushdown") {
    val (table, relation) = newPushdownRelation()
    val id = relation.output.find(_.name == "id").get
    val filtered = Filter(EqualTo(id, Literal(1L)), relation)
    val inferredFilter = GreaterThanOrEqual(id, Literal(0L))
    val count = Alias(Count(id).toAggregateExpression(), "count")()
    val plan = Aggregate(Nil, Seq(count), filtered)

    val pushedPlan = V2ScanRelationPushDown(plan)
    assert(table.builder.pushedAggregation.nonEmpty)
    val scan = pushedPlan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get
    assert(scan.inferredFilters.isEmpty,
      s"aggregate output replacement must discard inferred metadata:\n$pushedPlan")
    assert(!pushedPlan.exists {
      case filter: Filter => filter.condition.exists(_.semanticEquals(inferredFilter))
      case _ => false
    }, s"the original inferred filter must not survive aggregate pushdown:\n$pushedPlan")
    val physicalPlans = new DataSourceV2Strategy(spark).apply(pushedPlan)
    assert(physicalPlans.nonEmpty, s"expected DataSourceV2Strategy to plan:\n$pushedPlan")
    assert(!physicalPlans.exists(_.exists {
      case filter: org.apache.spark.sql.execution.FilterExec =>
        filter.condition.exists(_.semanticEquals(inferredFilter))
      case _ => false
    }), s"the original inferred filter must not reach FilterExec:\n${physicalPlans.mkString("\n")}")
  }

  test("inferred filters do not block join pushdown") {
    withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
      val (leftTable, left) = newPushdownRelation()
      val (rightTable, right) = newPushdownRelation()
      val leftId = left.output.find(_.name == "id").get
      val rightId = right.output.find(_.name == "id").get
      val leftFiltered = Filter(EqualTo(leftId, Literal(1L)), left)
      val rightFiltered = Filter(EqualTo(rightId, Literal(1L)), right)
      val plan = Join(
        leftFiltered,
        rightFiltered,
        Inner,
        Some(EqualTo(leftId, rightId)),
        JoinHint.NONE)

      val pushedPlan = V2ScanRelationPushDown(plan)
      assert(leftTable.builder.joinPushed)
      assert(!rightTable.builder.joinPushed)
      val scan = pushedPlan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get
      assert(scan.inferredFilters.isEmpty)
      assert(!pushedPlan.exists {
        case filter: Filter => filter.condition.exists(_.isInstanceOf[GreaterThanOrEqual])
        case _ => false
      }, s"inferred filters must not survive join pushdown:\n$pushedPlan")
    }
  }

  test("inferred filters do not block variant pushdown") {
    val schema = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("v", VariantType, nullable = true)))
    val inferredFilter = GreaterThan(
      VariantGet(
        AttributeReference("v", VariantType)(),
        Literal("$.b"),
        IntegerType,
        failOnError = true,
        timeZoneId = Some("UTC")),
      Literal(0))
    val table = new VariantPushdownTable(schema, inferredFilter)
    val relation = DataSourceV2Relation.create(
      table,
      None,
      None,
      CaseInsensitiveStringMap.empty)
    val id = relation.output.find(_.name == "id").get
    val variant = relation.output.find(_.name == "v").get
    val extracted = VariantGet(
      variant,
      Literal("$.a"),
      IntegerType,
      failOnError = true,
      timeZoneId = Some("UTC"))
    val plan = Project(
      Seq(Alias(extracted, "a")()),
      Filter(EqualTo(id, Literal(1L)), relation))

    val pushedPlan = V2ScanRelationPushDown(plan)
    assert(table.builder.variantPushed)
    val scan = pushedPlan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get
    assert(scan.inferredFilters.isEmpty)
    assert(!pushedPlan.exists {
      case filter: Filter => filter.condition.exists(_.semanticEquals(inferredFilter))
      case _ => false
    }, s"inferred filters must not survive variant pushdown:\n$pushedPlan")
  }

  // Filter order and grouping

  private val filterGroupingSchema = new StructType().add("value", "int").add("other", "int")

  private case class PushdownMode(name: String, isFullyPushed: Expression => Boolean) {
    override def toString: String = name
  }

  private val noPushdown = PushdownMode("none pushed", _ => false)
  private val equalityPushdown = PushdownMode("equalities pushed", _.isInstanceOf[EqualTo])
  private val fullPushdown = PushdownMode("all deterministic filters pushed", _ => true)
  private val pushdownModes = Seq(noPushdown, equalityPushdown, fullPushdown)

  gridTest("SPARK-62453: preserve grouping before BooleanSimplification")(
      Seq(false, true)) { adjustStatistics =>
    val source = newFilterGroupingRelation(adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val firstNotIn = Not(In(value, Seq(Literal(1), Literal(2), Literal(3))))
    val secondNotIn = Not(In(value, Seq(Literal(4), Literal(5))))
    val first = Or(IsNull(value), firstNotIn)
    val second = Or(IsNull(value), secondNotIn)
    val notNull = IsNotNull(queryColumn(source, "other"))
    val condition = And(first, And(second, notNull))
    val originalPlan = Filter(condition, source)
    assert(BooleanSimplification(originalPlan) == originalPlan)

    // Regrouping AND exposes the shared IsNull expression to BooleanSimplification.
    val leftAssociatedCondition = And(And(first, second), notNull)
    val factoredCondition = And(Or(IsNull(value), And(firstNotIn, secondNotIn)), notNull)
    assert(BooleanSimplification(Filter(leftAssociatedCondition, source)) ==
      Filter(factoredCondition, source))

    val (conditions, scan) = pushDown(originalPlan)
    assert(conditions == Seq(condition))
    assert(BooleanSimplification(Filter(conditions.head, scan)) == Filter(condition, scan))
  }

  gridTest("SPARK-62453: retain residual grouping after partial pushdown")(
      Seq(false, true)) { adjustStatistics =>
    val source = newFilterGroupingRelation(equalityPushdown, adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val first = GreaterThan(value, Literal(1))
    val pushed = EqualTo(value, Literal(2))
    val third = GreaterThan(value, Literal(3))
    val fourth = GreaterThan(value, Literal(4))
    val condition = And(And(first, pushed), And(third, fourth))

    val (conditions, scan) = pushDown(Project(Seq(value), Filter(condition, source)))

    val residual = And(first, And(third, fourth))
    val expected = if (adjustStatistics) And(residual, pushed) else residual
    assert(conditions == Seq(expected))
    assert(scan.output.map(_.name) == Seq("value"))
  }

  gridTest("SPARK-62453: append fully pushed filters only for statistics adjustment")(
      Seq(false, true)) { adjustStatistics =>
    val source = newFilterGroupingRelation(fullPushdown, adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val Seq(first, second, third, fourth) = (1 to 4).map(i => GreaterThan(value, Literal(i)))
    val condition = And(And(first, second), And(third, fourth))

    val (conditions, scan) = pushDown(Project(Seq(value), Filter(condition, source)))

    val adjustment = And(And(And(first, second), third), fourth)
    assert(conditions == (if (adjustStatistics) Seq(adjustment) else Nil))
    assert(scan.output.map(_.name) == Seq("value"))
  }

  gridTest("SPARK-62453: keep matching predicates inside OR")(
      Seq(false, true)) { preserveOrder =>
    val source = newFilterGroupingRelation(equalityPushdown, adjustStatistics = false)
    val value = queryColumn(source, "value")
    val pushed = EqualTo(value, Literal(2))
    val disjunction = Or(pushed, IsNull(value))
    val random = newRandomPredicate()
    val condition = And(pushed, And(random, disjunction))

    val (conditions, scan) = pushDown(Filter(condition, source), preserveOrder)

    val expected = if (preserveOrder) And(random, disjunction) else And(disjunction, random)
    assert(conditions == Seq(expected))
    assert(scan.pushedFilters == Seq(pushed))
  }

  test("SPARK-62453: retain residual grouping when a fully pushed column is pruned") {
    val source = newFilterGroupingRelation(equalityPushdown, adjustStatistics = true)
    val value = queryColumn(source, "value")
    val first = GreaterThan(value, Literal(1))
    val pushed = EqualTo(queryColumn(source, "other"), Literal(2))
    val third = GreaterThan(value, Literal(3))
    val fourth = GreaterThan(value, Literal(4))
    val condition = And(And(first, pushed), And(third, fourth))
    val (conditions, scan) = pushDown(Project(Seq(value), Filter(condition, source)))
    assert(conditions == Seq(And(first, And(third, fourth))))
    assert(scan.output.map(_.name) == Seq("value"))
    assert(conditions.forall(_.references.subsetOf(scan.outputSet)))
  }

  gridTest("SPARK-62453: control inferred adjustment filter grouping")(
      Seq(false, true)) { preserveOrder =>
    val reportedValue = AttributeReference("value", IntegerType)()
    val reportedFilters = Seq(
      IsNotNull(reportedValue), GreaterThan(reportedValue, Literal(0)))
    val source = newFilterGroupingRelation(equalityPushdown, inferredFilters = reportedFilters)
    val value = queryColumn(source, "value")
    val first = GreaterThan(value, Literal(1))
    val second = EqualTo(value, Literal(2))
    val third = GreaterThan(value, Literal(3))
    val condition = And(first, And(second, third))

    val pushedPlan = withSQLConf(
        SQLConf.PRESERVE_QUERY_FILTER_ORDER.key -> preserveOrder.toString) {
      V2ScanRelationPushDown(Filter(condition, source))
    }

    val scan = findScan(pushedPlan)
    val inferred: Seq[Expression] = Seq(IsNotNull(value), GreaterThan(value, Literal(0)))
      .map(InferredFilter(_, Seq(first, second, third)))
    val inferredCondition = And(inferred.head, inferred.last)
    val expected = if (preserveOrder) {
      Filter(And(first, third), Filter(And(inferredCondition, second), scan))
    } else {
      Filter(And(first, third), Filter(inferred.last, Filter(And(inferred.head, second), scan)))
    }
    assert(pushedPlan == expected)
    assert(scan.inferredFilters == inferred)

    if (preserveOrder) {
      // CombineFilters flattens the outer condition and keeps the inner condition on the left.
      val combined = Filter(And(And(inferredCondition, second), And(first, third)), scan)
      assert(CombineFilters(pushedPlan) == combined)
    }
  }

  gridTest("SPARK-62453: disable filter order and grouping restoration")(
      for {
        adjustStatistics <- Seq(false, true)
        mode <- pushdownModes
      } yield (adjustStatistics, mode)) { case (adjustStatistics, mode) =>
    val source = newFilterGroupingRelation(mode, adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val first = GreaterThan(value, Literal(1))
    val equal = EqualTo(value, Literal(2))
    val last = GreaterThan(value, Literal(3))
    val random = newRandomPredicate()
    val condition = And(random, And(first, And(equal, last)))

    val (conditions, scan) = pushDown(Filter(condition, source), preserveOrder = false)

    val expected = mode match {
      case `noPushdown` => And(And(And(first, equal), last), random)
      case `equalityPushdown` =>
        val residual = And(And(first, last), random)
        if (adjustStatistics) And(residual, equal) else residual
      case `fullPushdown` =>
        if (adjustStatistics) And(random, And(And(first, equal), last)) else random
      case other => fail(s"Unexpected pushdown mode: $other")
    }
    assert(conditions == Seq(expected))
    assert(scan.pushedFilters == Seq(first, equal, last).filter(mode.isFullyPushed))
    val calls = conditions.flatMap(splitConjunctivePredicates).filterNot(_.deterministic)
    assert(calls.size == 1 && (calls.head eq random))
  }

  gridTest("SPARK-62453: retain additional residual filters")(
      Seq(false, true)) { adjustStatistics =>
    val source = newFilterGroupingRelation(adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val first = GreaterThan(value, Literal(1))
    val second = GreaterThan(value, Literal(2))
    val third = GreaterThan(value, Literal(3))
    val extra = GreaterThan(value, Literal(4))
    val condition = And(first, And(second, third))
    val (conditions, _) = pushDown(Filter(extra, Filter(condition, source)))
    assert(conditions == Seq(And(And(And(first, second), third), extra)))
  }

  gridTest("SPARK-62453: preserve predicate order, grouping and repeated occurrences")(
      for {
        adjustStatistics <- Seq(false, true)
        mode <- pushdownModes
      } yield (adjustStatistics, mode)) { case (adjustStatistics, mode) =>
    val source = newFilterGroupingRelation(pushdownMode = mode, adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val firstCall = newRandomPredicate()
    val secondCall = newRandomPredicate()
    assert(firstCall == secondCall)
    assert(!(firstCall eq secondCall))
    val greater = GreaterThan(value, Literal(1))
    val equal = EqualTo(value, Literal(2))
    val tail = And(secondCall, And(greater, firstCall))
    val condition = And(firstCall, And(greater, And(equal, tail)))

    val (conditions, _) = pushDown(Filter(condition, source))

    val expected = mode match {
      case `noPushdown` => condition
      case `equalityPushdown` =>
        val residual = And(firstCall, And(greater, tail))
        if (adjustStatistics) And(residual, equal) else residual
      case `fullPushdown` =>
        val residual = And(firstCall, And(secondCall, firstCall))
        if (adjustStatistics) And(residual, And(And(greater, equal), greater)) else residual
      case other => fail(s"Unexpected pushdown mode: $other")
    }
    assert(conditions == Seq(expected))
    val calls = conditions.flatMap(splitConjunctivePredicates).filterNot(_.deterministic)
    assert(calls.corresponds(Seq(firstCall, secondCall, firstCall))(_ eq _))
  }

  test("SPARK-62453: preserve nondeterministic grouping during name normalization") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val source = newFilterGroupingRelation()
      val value = queryColumn(source, "VALUE")
      val udf = newNonDeterministicUdf(value)
      val condition = And(udf, And(GreaterThan(value, Literal(1)), IsNotNull(value)))

      val (conditions, _) = pushDown(Filter(condition, source))

      val normalizedValue = queryColumn(source, "value")
      val expected = And(udf.copy(children = Seq(normalizedValue)),
        And(GreaterThan(normalizedValue, Literal(1)), IsNotNull(normalizedValue)))
      assert(conditions == Seq(expected))
    }
  }

  gridTest("SPARK-62453: control translated and untranslatable residual order")(
      for {
        api <- Seq("V1", "V2")
        preserveOrder <- Seq(false, true)
      } yield (api, preserveOrder)) { case (api, preserveOrder) =>
    val source = DataSourceV2Relation.create(new ResidualFilterTable(api), None, None)
    val value = source.output.head
    val udf = ScalaUDF(() => true, BooleanType, Nil)
    val comparison = EqualTo(value, Literal("12"))
    val notNull = IsNotNull(value)
    val condition = And(udf, And(comparison, notNull))

    val (conditions, _) = pushDown(Filter(condition, source), preserveOrder)

    val expected = if (preserveOrder) condition else And(And(comparison, notNull), udf)
    assert(conditions == Seq(expected))
  }

  gridTest("SPARK-62453: rollback restores translated-first evaluation before an ANSI cast")(
      for {
        preserveOrder <- Seq(false, true)
        ansi <- Seq(false, true)
      } yield (preserveOrder, ansi)) { case (preserveOrder, ansi) =>
    withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
      val source = DataSourceV2Relation.create(new ResidualFilterTable("V1"), None, None)
      val value = source.output.head
      val cast = GreaterThan(Cast(value, IntegerType), Literal(0))
      val guard = Not(EqualTo(value, Literal("n/a")))
      val (conditions, scan) = pushDown(Filter(And(cast, guard), source), preserveOrder)
      assert(conditions == Seq(if (preserveOrder) And(cast, guard) else And(guard, cast)))
      val predicate = org.apache.spark.sql.catalyst.expressions.Predicate.create(
        conditions.head, scan.output)
      val rows = scan.scan.asInstanceOf[LocalScan].rows()

      if (preserveOrder && ansi) {
        val error = intercept[SparkNumberFormatException] {
          rows.filter(predicate.eval)
        }
        assert(error.getCondition == "CAST_INVALID_INPUT")
      } else {
        assert(rows.filter(predicate.eval).map(_.getUTF8String(0).toString).toSeq == Seq("12"))
      }
    }
  }

  gridTest("SPARK-62453: restore an early scalar-subquery residual")(
      Seq(false, true)) { preserveOrder =>
    val source = newFilterGroupingRelation(adjustStatistics = false)
    val value = queryColumn(source, "value")
    val subquery = GreaterThan(ScalarSubquery(
      Project(Seq(Alias(Literal(1), "value")()), OneRowRelation())), Literal(0))
    val comparison = GreaterThan(value, Literal(1))
    val notNull = IsNotNull(value)
    val condition = And(subquery, And(comparison, notNull))

    val (conditions, _) = pushDown(Filter(condition, source), preserveOrder)

    val expected = if (preserveOrder) condition else And(And(comparison, notNull), subquery)
    assert(conditions == Seq(expected))
  }

  gridTest("SPARK-62453: restore interleaved nondeterministic subquery residuals")(
      Seq(false, true)) { preserveOrder =>
    val source = newFilterGroupingRelation(adjustStatistics = false)
    val firstSubquery = newNonDeterministicSubqueryPredicate(1L)
    val secondSubquery = newNonDeterministicSubqueryPredicate(2L)
    val firstRandom = newRandomPredicate()
    val secondRandom = newRandomPredicate()
    val writtenOrder = Seq(firstSubquery, firstRandom, secondSubquery, secondRandom)
    assert(writtenOrder.forall(!_.deterministic))
    val condition = writtenOrder.reduceRight(And)

    val (conditions, _) = pushDown(Filter(condition, source), preserveOrder)

    val pushdownOrder = Seq(firstRandom, secondRandom, firstSubquery, secondSubquery)
    val expected = if (preserveOrder) condition else pushdownOrder.reduceLeft(And)
    assert(conditions == Seq(expected))
    val expectedOrder = if (preserveOrder) writtenOrder else pushdownOrder
    assert(conditions.flatMap(splitConjunctivePredicates).corresponds(expectedOrder)(_ eq _))
  }

  gridTest("SPARK-62453: restore residual order and grouping with variant extraction")(
      Seq(false, true)) { preserveOrder =>
    withSQLConf(SQLConf.PUSH_VARIANT_INTO_SCAN.key -> "true") {
      val schema = new StructType().add("id", LongType).add("v", VariantType)
      val table = new VariantPushdownTable(schema, Literal.TrueLiteral,
        fullyPushed = _.isInstanceOf[EqualTo])
      val source = DataSourceV2Relation.create(table, None, None)
      val id = queryColumn(source, "id")
      val extracted = VariantGet(queryColumn(source, "v"), Literal("$.a"), IntegerType,
        failOnError = false, timeZoneId = Some("UTC"))
      val subquery = newNonDeterministicSubqueryPredicate(1L)
      val random = newRandomPredicate()
      val first = GreaterThan(id, Literal(1L))
      val pushed = EqualTo(id, Literal(2L))
      val last = GreaterThan(extracted, Literal(3))
      val condition = And(subquery, And(random, And(first, And(pushed, last))))
      val plan = Project(Seq(id, Alias(extracted, "a")()), Filter(condition, source))

      val pushedPlan = withSQLConf(
          SQLConf.PRESERVE_QUERY_FILTER_ORDER.key -> preserveOrder.toString) {
        V2ScanRelationPushDown(plan)
      }
      val conditions = filterConditions(pushedPlan)
      val scan = findScan(pushedPlan)

      assert(table.builder.variantPushed)
      val variantSchema = scan.scan.readSchema()("v").dataType.asInstanceOf[StructType]
      assert(variantSchema.fieldNames.toSeq == Seq("0"))
      assert(variantSchema.head.dataType == IntegerType)
      val projectedVariant = pushedPlan.collectFirst {
        case p: Project if p.child == scan => p.output.find(_.name == "v").get
      }.get
      val rewrittenValue = GetStructField(projectedVariant, 0)
      assert(!conditions.head.exists(_.isInstanceOf[VariantGet]))
      val rewrittenLast = GreaterThan(rewrittenValue, Literal(3))
      val expected = if (preserveOrder) {
        And(subquery, And(random, And(first, rewrittenLast)))
      } else {
        And(And(And(first, rewrittenLast), random), subquery)
      }
      assert(conditions == Seq(expected))
      val calls = conditions.flatMap(splitConjunctivePredicates).filterNot(_.deterministic)
      val expectedCalls = if (preserveOrder) Seq(subquery, random) else Seq(random, subquery)
      assert(calls.corresponds(expectedCalls)(_ eq _))
    }
  }

  gridTest("SPARK-62453: retain additional residuals with variant extraction")(
      Seq(false, true)) { preserveOrder =>
    withSQLConf(
        SQLConf.PUSH_VARIANT_INTO_SCAN.key -> "true",
        SQLConf.PRESERVE_QUERY_FILTER_ORDER.key -> preserveOrder.toString) {
      val schema = new StructType().add("id", LongType).add("v", VariantType)
      val source = DataSourceV2Relation.create(
        new VariantPushdownTable(schema, Literal.TrueLiteral), None, None)
      val id = queryColumn(source, "id")
      val Seq(first, second, third, extra) = (1L to 4L).map(i => GreaterThan(id, Literal(i)))
      val condition = And(first, And(second, third))
      val holder = holderWithOriginalCondition(source, condition)
      val extracted = VariantGet(queryColumn(source, "v"), Literal("$.a"), IntegerType,
        failOnError = false, timeZoneId = Some("UTC"))
      val plan = Project(Seq(Alias(extracted, "a")()), Filter(extra, Filter(condition, holder)))

      val withVariants = V2ScanRelationPushDown.pushDownVariants(plan)
      val result = V2ScanRelationPushDown.buildScanWithPushedVariants(withVariants)

      assert(filterConditions(result) == Seq(And(And(And(first, second), third), extra)))
    }
  }

  gridTest("SPARK-62453: retain rewritten deterministic residuals")(
      Seq(false, true)) { adjustStatistics =>
    val source = newFilterGroupingRelation(adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val first = GreaterThan(value, Literal(1))
    val second = GreaterThan(value, Literal(2))
    val originalCondition = And(first, And(second, IsNotNull(value)))
    val holder = holderWithOriginalCondition(source, originalCondition)
    val rewritten = And(first, GreaterThan(value, Literal(3)))
    val result = withSQLConf(SQLConf.PRESERVE_QUERY_FILTER_ORDER.key -> "true") {
      V2ScanRelationPushDown.pruneColumns(Filter(rewritten, holder))
    }
    assert(filterConditions(result) == Seq(rewritten))
  }

  gridTest("SPARK-62453: retain changed nondeterministic residuals")(
      Seq("replaced", "reordered", "duplicated", "removed")) { change =>
    val source = newFilterGroupingRelation(adjustStatistics = false)
    val first = newRandomPredicate()
    val second = newRandomPredicate()
    val deterministic = GreaterThan(queryColumn(source, "value"), Literal(1))
    val originalCondition = And(first, And(deterministic, second))
    val holder = holderWithOriginalCondition(source, originalCondition)
    val currentCalls = change match {
      case "replaced" => Seq(newRandomPredicate(), second)
      case "reordered" => Seq(second, first)
      case "duplicated" => Seq(first, second, first)
      case "removed" => Seq(first)
    }
    val current = (Seq(deterministic) ++ currentCalls).reduceLeft(And)
    // Model another rule changing residuals between filter pushdown and column pruning.
    val changed = Filter(current, holder)
    val result = withSQLConf(SQLConf.PRESERVE_QUERY_FILTER_ORDER.key -> "true") {
      V2ScanRelationPushDown.pruneColumns(changed)
    }
    val conditions = filterConditions(result)

    assert(conditions == Seq(current))
    val calls = conditions.flatMap(splitConjunctivePredicates).filterNot(_.deterministic)
    assert(calls.corresponds(currentCalls)(_ eq _))
  }

  gridTest("SPARK-62453: retain changed nondeterministic subquery residuals")(
      Seq("replaced", "random reordered", "subqueries reordered", "duplicated", "removed")) {
      change =>
    val source = newFilterGroupingRelation(adjustStatistics = false)
    val firstSubquery = newNonDeterministicSubqueryPredicate(1L)
    val secondSubquery = newNonDeterministicSubqueryPredicate(2L)
    val firstRandom = newRandomPredicate()
    val secondRandom = newRandomPredicate()
    val originalCondition = And(firstSubquery, And(firstRandom, And(secondSubquery, secondRandom)))
    val holder = holderWithOriginalCondition(source, originalCondition)
    val currentCalls = change match {
      case "replaced" =>
        Seq(firstRandom, secondRandom, firstSubquery.copy(), secondSubquery)
      case "random reordered" => Seq(secondRandom, firstRandom, firstSubquery, secondSubquery)
      case "subqueries reordered" => Seq(firstRandom, secondRandom, secondSubquery, firstSubquery)
      case "duplicated" =>
        Seq(firstRandom, secondRandom, firstSubquery, secondSubquery, firstSubquery)
      case "removed" => Seq(firstRandom, secondRandom, firstSubquery)
    }
    val current = currentCalls.reduceLeft(And)
    val result = withSQLConf(SQLConf.PRESERVE_QUERY_FILTER_ORDER.key -> "true") {
      V2ScanRelationPushDown.pruneColumns(Filter(current, holder))
    }
    val conditions = filterConditions(result)

    assert(conditions == Seq(current))
    assert(conditions.flatMap(splitConjunctivePredicates).corresponds(currentCalls)(_ eq _))
  }

  gridTest("SPARK-62453: retain an outer nondeterministic filter over a fully pushed filter")(
      for {
        adjustStatistics <- Seq(false, true)
        preserveOrder <- Seq(false, true)
      } yield (adjustStatistics, preserveOrder)) { case (adjustStatistics, preserveOrder) =>
    val source = newFilterGroupingRelation(fullPushdown, adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val originalCondition = GreaterThan(value, Literal(1))
    val randomCondition = newRandomPredicate()
    val plan = Filter(randomCondition, Filter(originalCondition, source))
    assert(CombineFilters(plan) == plan)
    val (conditions, scan) = pushDown(plan, preserveOrder)

    val expected = if (adjustStatistics) {
      And(randomCondition, originalCondition)
    } else {
      randomCondition
    }
    assert(conditions == Seq(expected))
    assert(scan.pushedFilters == Seq(originalCondition))
  }

  gridTest("SPARK-62453: retain an outer nondeterministic filter over a residual filter")(
      for {
        adjustStatistics <- Seq(false, true)
        preserveOrder <- Seq(false, true)
      } yield (adjustStatistics, preserveOrder)) { case (adjustStatistics, preserveOrder) =>
    val source = newFilterGroupingRelation(adjustStatistics = adjustStatistics)
    val condition = GreaterThan(queryColumn(source, "value"), Literal(1))
    val random = newRandomPredicate()

    val (conditions, scan) = pushDown(Filter(random, Filter(condition, source)), preserveOrder)

    assert(conditions == Seq(random, condition))
    assert(conditions.head eq random)
    assert(scan.pushedFilters.isEmpty)
  }

  gridTest("SPARK-62453: restore the pushed filter under an outer nondeterministic filter")(
      Seq(false, true)) { preserveOrder =>
    val source = DataSourceV2Relation.create(new ResidualFilterTable("V1"), None, None)
    val value = source.output.head
    val udf = ScalaUDF(() => true, BooleanType, Nil)
    val comparison = EqualTo(value, Literal("12"))
    val notNull = IsNotNull(value)
    val condition = And(udf, And(comparison, notNull))
    val random = newRandomPredicate()

    val (conditions, scan) = pushDown(Filter(random, Filter(condition, source)), preserveOrder)

    val expected = if (preserveOrder) condition else And(And(comparison, notNull), udf)
    assert(conditions == Seq(random, expected))
    assert(conditions.head eq random)
    assert(scan.pushedFilters.isEmpty)
  }

  gridTest("SPARK-62453: restore the pushed filter under an outer deterministic filter")(
      for {
        adjustStatistics <- Seq(false, true)
        preserveOrder <- Seq(false, true)
      } yield (adjustStatistics, preserveOrder)) { case (adjustStatistics, preserveOrder) =>
    val source = newFilterGroupingRelation(equalityPushdown, adjustStatistics = adjustStatistics)
    val value = queryColumn(source, "value")
    val random = newRandomPredicate()
    val comparison = GreaterThan(value, Literal(1))
    val pushed = EqualTo(value, Literal(3))
    val condition = And(random, And(comparison, pushed))
    val outer = GreaterThan(value, Literal(2))

    val (conditions, scan) = pushDown(Filter(outer, Filter(condition, source)), preserveOrder)

    val residual = if (preserveOrder) And(random, comparison) else And(comparison, random)
    val expected = if (adjustStatistics) And(residual, pushed) else residual
    assert(conditions == Seq(outer, expected))
    val remainingRandom = splitConjunctivePredicates(conditions.last).filterNot(_.deterministic)
    assert(remainingRandom.size == 1 && (remainingRandom.head eq random))
    assert(scan.pushedFilters == Seq(pushed))
  }

  gridTest("SPARK-62453: restore the pushed filter under multiple outer filter levels")(
      Seq(false, true)) { preserveOrder =>
    val source = newFilterGroupingRelation(adjustStatistics = false)
    val value = queryColumn(source, "value")
    val Seq(first, second, third, outer) = (1 to 4).map(i => GreaterThan(value, Literal(i)))
    val condition = And(first, And(second, third))
    val random = newRandomPredicate()
    val plan = Filter(outer, Filter(random, Filter(condition, source)))
    assert(CombineFilters(plan) == plan)

    val (conditions, scan) = pushDown(plan, preserveOrder)

    val expected = if (preserveOrder) condition else And(And(first, second), third)
    assert(conditions == Seq(outer, random, expected))
    assert(conditions(1) eq random)
    assert(scan.pushedFilters.isEmpty)
  }

  gridTest("SPARK-62453: retain grouping through nested schema pruning")(
      Seq(false, true)) { adjustStatistics =>
    withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      val structType = new StructType().add("unused", "int").add("value", "int")
      val source = newFilterGroupingRelation(
        pushdownMode = equalityPushdown,
        adjustStatistics = adjustStatistics,
        sourceSchema = new StructType().add("s", structType))
      val value = GetStructField(queryColumn(source, "S"), 1, Some("value"))
      val random = newRandomPredicate()
      val condition = And(random, And(GreaterThan(value, Literal(1)),
        And(EqualTo(value, Literal(2)), GreaterThan(value, Literal(3)))))

      val (conditions, scan) = pushDown(
        Project(Seq(Alias(value, "selected")()), Filter(condition, source)))

      assert(scan.scan.readSchema() ==
        new StructType().add("s", new StructType().add("value", "int")))
      val prunedValue = GetStructField(scan.output.head, 0)
      val residual = And(random, And(GreaterThan(prunedValue, Literal(1)),
        GreaterThan(prunedValue, Literal(3))))
      val expected = if (adjustStatistics) {
        And(residual, EqualTo(prunedValue, Literal(2)))
      } else {
        residual
      }
      assert(conditions == Seq(expected))
      assert(conditions.forall(_.references.subsetOf(scan.outputSet)))
      assert(splitConjunctivePredicates(conditions.head).head eq random)
      assert(scan.outputBoundPushedFilters == Seq(EqualTo(prunedValue, Literal(2))))
      val originalPushed = Seq(EqualTo(value, Literal(2)))
      assert(scan.pushedFilters.corresponds(originalPushed)(_.semanticEquals(_)))
    }
  }

  test("SPARK-62453: retain residual grouping when a fully pushed nested field is pruned") {
    withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      val structType = new StructType().add("pushed", "int").add("value", "int")
      val source = newFilterGroupingRelation(
        pushdownMode = equalityPushdown,
        sourceSchema = new StructType().add("s", structType))
      val struct = queryColumn(source, "s")
      val value = GetStructField(struct, 1)
      val condition = And(GreaterThan(value, Literal(1)),
        And(EqualTo(GetStructField(struct, 0), Literal(2)), GreaterThan(value, Literal(3))))
      val (conditions, scan) = pushDown(
        Project(Seq(Alias(value, "selected")()), Filter(condition, source)))

      assert(scan.scan.readSchema() ==
        new StructType().add("s", new StructType().add("value", "int")))
      val prunedValue = GetStructField(scan.output.head, 0)
      assert(conditions == Seq(
        And(GreaterThan(prunedValue, Literal(1)), GreaterThan(prunedValue, Literal(3)))))
      assert(conditions.forall(_.references.subsetOf(scan.outputSet)))
      assert(scan.pushedFilters == Seq(EqualTo(GetStructField(struct, 0), Literal(2))))
      assert(scan.outputBoundPushedFilters.isEmpty)
    }
  }

  test("SPARK-62453: retain residual order after pruning a pushed nested field") {
    withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      val structType = new StructType().add("pushed", "int").add("value", "int")
      val source = newFilterGroupingRelation(
        pushdownMode = equalityPushdown,
        adjustStatistics = false,
        sourceSchema = new StructType().add("s", structType))
      val struct = queryColumn(source, "s")
      val value = GetStructField(struct, 1)
      val random = newRandomPredicate()
      val pushed = EqualTo(GetStructField(struct, 0), Literal(2))
      val condition = And(random, And(GreaterThan(value, Literal(1)),
        And(pushed, GreaterThan(value, Literal(3)))))

      val (conditions, scan) = pushDown(
        Project(Seq(Alias(value, "selected")()), Filter(condition, source)))

      assert(scan.scan.readSchema() ==
        new StructType().add("s", new StructType().add("value", "int")))
      val prunedValue = GetStructField(scan.output.head, 0)
      val expected = And(random,
        And(GreaterThan(prunedValue, Literal(1)), GreaterThan(prunedValue, Literal(3))))
      assert(conditions == Seq(expected))
      assert(conditions.forall(_.references.subsetOf(scan.outputSet)))
      assert(splitConjunctivePredicates(conditions.head).head eq random)
      assert(scan.pushedFilters == Seq(pushed))
      assert(scan.outputBoundPushedFilters.isEmpty)
    }
  }

  private def newFilterGroupingRelation(
      pushdownMode: PushdownMode = noPushdown,
      adjustStatistics: Boolean = true,
      inferredFilters: Seq[Expression] = Nil,
      sourceSchema: StructType = filterGroupingSchema): DataSourceV2Relation = {
    val table = new InMemoryCatalystFilterTable(
      sourceSchema,
      inferredFilters,
      scanFactory = Some(new FilterGroupingScan(_, adjustStatistics)),
      fullyPushed = pushdownMode.isFullyPushed)
    DataSourceV2Relation.create(table, None, None)
  }

  private class ResidualFilterTable(api: String) extends Table with SupportsRead {
    private val tableSchema = new StructType().add("s", StringType, nullable = false)

    override def name(): String = "residual-filter-table"
    override def schema(): StructType = tableSchema
    override def capabilities(): java.util.Set[TableCapability] =
      EnumSet.of(TableCapability.BATCH_READ)

    override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
      val scan = new LocalScan {
        override def readSchema(): StructType = tableSchema
        override def rows(): Array[InternalRow] =
          Array(InternalRow(UTF8String.fromString("12")), InternalRow(UTF8String.fromString("n/a")))
      }
      api match {
        case "V1" => new ScanBuilder with SupportsPushDownFilters {
          override def pushFilters(filters: Array[org.apache.spark.sql.sources.Filter])
              : Array[org.apache.spark.sql.sources.Filter] = filters
          override def pushedFilters(): Array[org.apache.spark.sql.sources.Filter] = Array.empty
          override def build(): Scan = scan
        }
        case "V2" => new ScanBuilder with SupportsPushDownV2Filters {
          override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = predicates
          override def pushedPredicates(): Array[Predicate] = Array.empty
          override def build(): Scan = scan
        }
        case other => fail(s"Unexpected filter API: $other")
      }
    }
  }

  private class FilterGroupingScan(requiredSchema: StructType, adjustStatistics: Boolean)
      extends Scan with SupportsSparkFilterEstimation {
    override def readSchema(): StructType = requiredSchema
    override def toBatch: Batch = emptyBatch
    override def reflectsFullyPushedDownFilters(): Boolean = !adjustStatistics
  }

  /** The relation's column as a query resolves it when spelling it `name`. */
  private def queryColumn(relation: DataSourceV2Relation, name: String): AttributeReference =
    relation.output.find(_.name.equalsIgnoreCase(name)).get.withName(name)

  // Calls are structurally equal, but each must remain a distinct predicate occurrence.
  private def newRandomPredicate(): Expression = GreaterThan(Rand(Literal(0L)), Literal(0.5))

  private def newNonDeterministicSubqueryPredicate(seed: Long): GreaterThan = {
    val plan = Project(Seq(Alias(Rand(Literal(seed)), "value")()), OneRowRelation())
    GreaterThan(ScalarSubquery(plan), Literal(0.5))
  }

  private def newNonDeterministicUdf(value: Expression): PythonUDF = {
    PythonUDF("f", new DummyUDF, BooleanType, Seq(value),
      PythonEvalType.SQL_BATCHED_UDF, udfDeterministic = false)
  }

  // Build the intermediate state so tests can change residual filters before column pruning.
  private def holderWithOriginalCondition(
      relation: DataSourceV2Relation,
      condition: Expression): ScanBuilderHolder = {
    val builder = relation.table.asInstanceOf[SupportsRead]
      .newScanBuilder(CaseInsensitiveStringMap.empty)
    val holder = ScanBuilderHolder(relation.output, relation, builder)
    holder.originalFilterCondition = Some(condition)
    holder
  }

  private def filterConditions(plan: LogicalPlan): Seq[Expression] = {
    plan.collect { case Filter(condition, _) => condition }
  }

  private def findScan(plan: LogicalPlan): DataSourceV2ScanRelation = {
    plan.collectFirst { case scan: DataSourceV2ScanRelation => scan }
      .getOrElse(fail("expected a V2 scan relation"))
  }

  private def pushDown(
      plan: LogicalPlan,
      preserveOrder: Boolean = true): (Seq[Expression], DataSourceV2ScanRelation) = {
    withSQLConf(SQLConf.PRESERVE_QUERY_FILTER_ORDER.key -> preserveOrder.toString) {
      val pushedPlan = V2ScanRelationPushDown(plan)
      (filterConditions(pushedPlan), findScan(pushedPlan))
    }
  }

  private def newPushdownRelation(
      inferredColumn: String = "id"): (PushdownTable, DataSourceV2Relation) = {
    val schema = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("value", LongType, nullable = false)))
    val inferredFilter =
      GreaterThanOrEqual(AttributeReference(inferredColumn, LongType)(), Literal(0L))
    val table = new PushdownTable(schema, inferredFilter)
    val relation = DataSourceV2Relation.create(
      table,
      None,
      None,
      CaseInsensitiveStringMap.empty)
    (table, relation)
  }

  private def assertInferredFilter(plan: LogicalPlan, addLogicalFilter: Boolean = false): Unit = {
    val scan = plan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get
    assert(scan.inferredFilters.nonEmpty)
    val filters = plan.collect { case filter: Filter => filter.condition }
    assert(scan.inferredFilters.forall { inferred =>
      filters.exists(_.exists(_.semanticEquals(inferred))) == addLogicalFilter
    }, s"expected inferred logical filter = $addLogicalFilter:\n$plan")
    assertNoInferredEvaluation(plan)
  }

  private def assertNoInferredEvaluation(plan: LogicalPlan): Unit = {
    val scan = plan.collectFirst { case scan: DataSourceV2ScanRelation => scan }.get
    val physicalPlans = spark.sessionState.planner.plan(plan).toSeq
    assert(physicalPlans.nonEmpty, s"expected physical planning to succeed:\n$plan")
    val physicalFilters = physicalPlans.flatMap(_.collect {
      case filter: org.apache.spark.sql.execution.FilterExec => filter.condition
    })
    assert(scan.inferredFilters.forall { inferred =>
      !physicalFilters.exists(_.exists { expression =>
        expression.isInstanceOf[InferredFilter] || expression.semanticEquals(inferred.child)
      })
    }, s"inferred predicates must not reach FilterExec:\n" + physicalPlans.mkString("\n"))
  }

  private def checkInferredFiltersForScan(addLogicalFilter: Boolean)(
      scanFactory: StructType => Scan): Unit = {
    val schema = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("value", LongType, nullable = false)))
    val inferredFilter =
      GreaterThanOrEqual(AttributeReference("value", LongType)(), Literal(0L))
    val relation = DataSourceV2Relation.create(
      new InMemoryCatalystFilterTable(schema, Seq(inferredFilter), Some(scanFactory)),
      None,
      None,
      CaseInsensitiveStringMap.empty)
    val id = relation.output.find(_.name == "id").get
    val pushedPlan = V2ScanRelationPushDown(Filter(EqualTo(id, Literal(1L)), relation))

    assertInferredFilter(pushedPlan, addLogicalFilter)
  }

  private def emptyBatch: Batch = new Batch {
    override def planInputPartitions() = Array.empty

    override def createReaderFactory(): PartitionReaderFactory = new PartitionReaderFactory {
      override def createReader(partition: InputPartition): PartitionReader[InternalRow] =
        throw new UnsupportedOperationException("reader is not needed")
    }
  }

  private trait SupportsSparkFilterEstimation extends SupportsReportStatistics {
    override def estimateStatistics(): Statistics = new Statistics {
      override def sizeInBytes(): OptionalLong = OptionalLong.empty()
      override def numRows(): OptionalLong = OptionalLong.empty()
    }

    override def reflectsFullyPushedDownFilters(): Boolean = false
  }

  private trait SupportsInferredFilterEstimation extends SupportsSparkFilterEstimation {
    override def useInferredFilterEstimation(): Boolean = true
  }

  private class InMemoryCatalystFilterTable(
      tableSchema: StructType,
      inferredFilters: Seq[Expression] = Nil,
      scanFactory: Option[StructType => Scan] = None,
      estimateInferred: Boolean = true,
      fullyPushed: Expression => Boolean = _ => false,
      reportedOriginals: Option[Seq[Expression]] = None,
      inferredFilterBuilder: Option[Seq[Expression] => Seq[InferredFilter]] = None)
    extends Table with SupportsRead {

    override def name(): String = "in-memory-catalyst-filter-table"

    override def schema(): StructType = tableSchema

    override def capabilities(): java.util.Set[TableCapability] =
      EnumSet.of(TableCapability.BATCH_READ)

    override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
      new InMemoryCatalystFilterScanBuilder(
        tableSchema, inferredFilters, scanFactory, estimateInferred, fullyPushed, reportedOriginals,
        inferredFilterBuilder)
  }

  private class InMemoryCatalystFilterScanBuilder(
      tableSchema: StructType,
      reportedInferredFilters: Seq[Expression],
      scanFactory: Option[StructType => Scan],
      estimateInferred: Boolean,
      fullyPushed: Expression => Boolean,
      reportedOriginals: Option[Seq[Expression]],
      inferredFilterBuilder: Option[Seq[Expression] => Seq[InferredFilter]])
    extends ScanBuilder
    with SupportsPushDownCatalystFilters
    with SupportsPushDownRequiredColumns {

    private var requiredSchema = tableSchema
    private var originalFilters = Seq.empty[Expression]

    override def build(): Scan = scanFactory.map(_(requiredSchema)).getOrElse {
      new Scan with SupportsSparkFilterEstimation {
        override def readSchema(): StructType = requiredSchema

        override def toBatch: Batch = emptyBatch

        override def useInferredFilterEstimation(): Boolean = estimateInferred
      }
    }

    override def pruneColumns(requiredSchema: StructType): Unit = {
      this.requiredSchema = requiredSchema
    }

    override def pushFilters(filters: Seq[Expression]): Seq[Expression] = {
      originalFilters = filters
      filters.filterNot(fullyPushed)
    }

    override def pushedFilters: Array[Predicate] = Array.empty

    override def inferredFilters: Seq[InferredFilter] = {
      inferredFilterBuilder.map(_(originalFilters)).getOrElse {
        reportedInferredFilters.map(InferredFilter(_, reportedOriginals.getOrElse(originalFilters)))
      }
    }
  }

  private class PushdownTable(
      tableSchema: StructType,
      inferredFilter: Expression) extends Table with SupportsRead {

    var builder: PushdownScanBuilder = _

    override def name(): String = "pushdown-catalyst-filter-table"

    override def schema(): StructType = tableSchema

    override def capabilities(): java.util.Set[TableCapability] =
      EnumSet.of(TableCapability.BATCH_READ)

    override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
      builder = new PushdownScanBuilder(tableSchema, inferredFilter)
      builder
    }
  }

  private class PushdownScanBuilder(
      tableSchema: StructType,
      inferredFilter: Expression)
    extends ScanBuilder
    with SupportsPushDownCatalystFilters
    with SupportsPushDownAggregates
    with SupportsPushDownJoin
    with SupportsPushDownLimit
    with SupportsPushDownOffset
    with SupportsPushDownTopN {

    var pushedAggregation: Option[Aggregation] = None
    var pushedLimit: Option[Int] = None
    var pushedOffset: Option[Int] = None
    var pushedTopN: Option[(Array[V2SortOrder], Int)] = None
    var joinPushed: Boolean = false
    private var scanSchema: StructType = tableSchema
    private var originalFilters = Seq.empty[Expression]

    override def build(): Scan = new Scan with SupportsInferredFilterEstimation {
      override def readSchema(): StructType = scanSchema

      override def toBatch: Batch = emptyBatch
    }

    override def pushFilters(filters: Seq[Expression]): Seq[Expression] = {
      originalFilters = filters
      Nil
    }

    override def pushedFilters: Array[Predicate] = Array.empty

    override def inferredFilters: Seq[InferredFilter] =
      Seq(InferredFilter(inferredFilter, originalFilters))

    override def supportCompletePushDown(aggregation: Aggregation): Boolean = true

    override def pushAggregation(aggregation: Aggregation): Boolean = {
      pushedAggregation = Some(aggregation)
      val fields =
        aggregation.groupByExpressions().indices.map(i => StructField(s"group_$i", LongType)) ++
          aggregation.aggregateExpressions().indices.map(i => StructField(s"agg_$i", LongType))
      scanSchema = StructType(fields)
      true
    }

    override def isOtherSideCompatibleForJoin(other: SupportsPushDownJoin): Boolean =
      other.isInstanceOf[PushdownScanBuilder]

    override def pushDownJoin(
        other: SupportsPushDownJoin,
        joinType: V2JoinType,
        leftColumns: Array[SupportsPushDownJoin.ColumnWithAlias],
        rightColumns: Array[SupportsPushDownJoin.ColumnWithAlias],
        condition: Predicate): Boolean = {
      joinPushed = true
      scanSchema = StructType((leftColumns ++ rightColumns).map { column =>
        StructField(Option(column.alias()).getOrElse(column.colName()), LongType)
      })
      true
    }

    override def pushLimit(limit: Int): Boolean = {
      pushedLimit = Some(limit)
      true
    }

    override def pushOffset(offset: Int): Boolean = {
      pushedOffset = Some(offset)
      true
    }

    override def pushTopN(orders: Array[V2SortOrder], limit: Int): Boolean = {
      pushedTopN = Some((orders, limit))
      true
    }

    override def isPartiallyPushed(): Boolean = false
  }

  private class VariantPushdownTable(
      tableSchema: StructType,
      inferredFilter: Expression,
      fullyPushed: Expression => Boolean = _ => true) extends Table with SupportsRead {

    var builder: VariantPushdownScanBuilder = _

    override def name(): String = "variant-pushdown-catalyst-filter-table"

    override def schema(): StructType = tableSchema

    override def capabilities(): java.util.Set[TableCapability] =
      EnumSet.of(TableCapability.BATCH_READ)

    override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
      builder = new VariantPushdownScanBuilder(tableSchema, inferredFilter, fullyPushed)
      builder
    }
  }

  private class VariantPushdownScanBuilder(
      tableSchema: StructType,
      inferredFilter: Expression,
      fullyPushed: Expression => Boolean)
    extends ScanBuilder
    with SupportsPushDownCatalystFilters
    with SupportsPushDownVariantExtractions {

    var variantPushed: Boolean = false
    private var scanSchema: StructType = tableSchema
    private var originalFilters = Seq.empty[Expression]

    override def build(): Scan = new Scan {
      override def readSchema(): StructType = scanSchema

      override def toBatch: Batch = emptyBatch
    }

    override def pushFilters(filters: Seq[Expression]): Seq[Expression] = {
      originalFilters = filters
      filters.filterNot(fullyPushed)
    }

    override def pushedFilters: Array[Predicate] = Array.empty

    override def inferredFilters: Seq[InferredFilter] =
      Seq(InferredFilter(inferredFilter, originalFilters))

    override def pushVariantExtractions(extractions: Array[VariantExtraction]): Array[Boolean] = {
      variantPushed = true
      scanSchema = withVariantExtractions(tableSchema, extractions)
      Array.fill(extractions.length)(true)
    }
  }

  // A table whose scan builder accepts every variant extraction and records the ones it is
  // offered.
  private class RecordingVariantPushdownTable(tableSchema: StructType)
    extends Table with SupportsRead {

    var builder: RecordingVariantPushdownScanBuilder = _

    override def name(): String = "recording-variant-pushdown-table"

    override def schema(): StructType = tableSchema

    override def capabilities(): java.util.Set[TableCapability] =
      EnumSet.of(TableCapability.BATCH_READ)

    override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
      builder = new RecordingVariantPushdownScanBuilder(tableSchema)
      builder
    }
  }

  private class RecordingVariantPushdownScanBuilder(tableSchema: StructType)
    extends ScanBuilder
    with SupportsPushDownVariantExtractions {

    var offered: Seq[VariantExtraction] = Nil
    private var scanSchema: StructType = tableSchema

    override def build(): Scan = new Scan {
      override def readSchema(): StructType = scanSchema

      override def toBatch: Batch = emptyBatch
    }

    override def pushVariantExtractions(extractions: Array[VariantExtraction]): Array[Boolean] = {
      offered = extractions.toSeq
      scanSchema = withVariantExtractions(tableSchema, extractions)
      Array.fill(extractions.length)(true)
    }
  }

  // The read schema of a scan that accepted every one of `extractions`.
  private def withVariantExtractions(
      tableSchema: StructType,
      extractions: Array[VariantExtraction]): StructType = {
    val extractionsByColumn = extractions.groupBy(_.columnName().head)
    StructType(tableSchema.fields.map { field =>
      extractionsByColumn.get(field.name) match {
        case Some(columnExtractions) =>
          val extractedFields = columnExtractions.zipWithIndex.map { case (extraction, index) =>
            StructField(
              index.toString,
              extraction.expectedDataType(),
              nullable = true,
              extraction.metadata())
          }
          field.copy(dataType = StructType(extractedFields))
        case None =>
          field
      }
    })
  }

  /**
   * Translate the given Catalyst [[Expression]] into data source V2 [[Predicate]]
   * then verify against the given [[Predicate]].
   */
  def testTranslateFilter(catalystFilter: Expression, result: Option[Predicate]): Unit = {
    assertResult(result) {
      DataSourceV2Strategy.translateFilterV2(catalystFilter)
    }
  }

  test("SPARK-61579: a column or nested field known not to be NULL translates as the reference") {
    val s = $"s".struct(StructType.fromDDL("z STRING NOT NULL, b BOOLEAN NOT NULL"))
    def translate(e: Expression): Option[V2Expression] =
      new V2ExpressionBuilder(e, isPredicate = true).build()
    Seq[Expression](GetStructField(s, 0, Some("z")), $"c".string).foreach { ref =>
      val expected = translate(EqualTo(ref, Literal("x")))
      assert(expected.isDefined)
      assert(translate(EqualTo(KnownNotNull(ref), Literal("x"))) === expected)
    }
    val b = GetStructField(s, 1, Some("b"))
    assert(translate(b).isDefined)
    assert(translate(KnownNotNull(b)) === translate(b))
    // Only a reference reads through the tag.
    val upper = Upper(GetStructField(s, 0))
    assert(translate(EqualTo(upper, Literal("X"))).isDefined)
    assert(translate(EqualTo(KnownNotNull(upper), Literal("X"))).isEmpty)
  }

  test("SPARK-60479: read-side CHAR padding StaticInvoke translates") {
    val md = new MetadataBuilder()
      .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, "char(1)")
      .build()
    val col = AttributeReference("flag", StringType, metadata = md)()
    val padded = CharVarcharUtils.addPaddingForScan(col)
    val eq = EqualTo(padded, Literal("Y"))
    val result = new V2ExpressionBuilder(eq, isPredicate = true).build()
    assert(result.isDefined, "readSidePadding should translate to a V2 predicate")
    result.get match {
      case p: Predicate if p.name() == "=" =>
        p.children()(0) match {
          case g: GeneralScalarExpression
              if g.name() == CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING =>
            assert(g.children()(0) === FieldReference("flag"))
            assert(g.children()(1) === LiteralValue(1, IntegerType))
            assert(g.children()(2) ===
              LiteralValue(UTF8String.fromString(" "), StringType))
          case other =>
            fail(s"expected CHAR_READ_SIDE_PADDING, got ${other.describe()}")
        }
        assert(p.children()(1) === LiteralValue(UTF8String.fromString("Y"), StringType))
      case other =>
        fail(s"expected '=' predicate, got ${other.describe()}")
    }

    val isNull = new V2ExpressionBuilder(IsNull(padded), isPredicate = true).build()
    assert(isNull.isDefined)
    isNull.get match {
      case p: Predicate if p.name() == "IS_NULL" =>
        assert(p.children()(0) === FieldReference("flag"))
      case other => fail(s"expected IS_NULL on the raw column, got ${other.describe()}")
    }

    val nseq = new V2ExpressionBuilder(EqualNullSafe(padded, Literal("Y")), isPredicate = true)
      .build()
    assert(nseq.isDefined)
    nseq.get match {
      case p: Predicate if p.name() == "<=>" =>
        p.children()(0) match {
          case g: GeneralScalarExpression
              if g.name() == CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING =>
            assert(g.children()(0) === FieldReference("flag"))
            assert(g.children()(1) === LiteralValue(1, IntegerType))
            assert(g.children()(2) ===
              LiteralValue(UTF8String.fromString(" "), StringType))
          case other =>
            fail(s"expected CHAR_READ_SIDE_PADDING, got ${other.describe()}")
        }
        assert(p.children()(1) === LiteralValue(UTF8String.fromString("Y"), StringType))
      case other => fail(s"expected '<=>' predicate, got ${other.describe()}")
    }
    val in = new V2ExpressionBuilder(In(padded, Seq(Literal("Y"))), isPredicate = true).build()
    assert(in.isDefined)
    val neq = new V2ExpressionBuilder(Not(EqualTo(padded, Literal("Y"))), isPredicate = true)
      .build()
    assert(neq.isDefined)
    neq.get match {
      case p: Predicate if p.name() == "<>" =>
        p.children()(0) match {
          case g: GeneralScalarExpression
              if g.name() == CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING =>
            assert(g.children()(0) === FieldReference("flag"))
            assert(g.children()(1) === LiteralValue(1, IntegerType))
            assert(g.children()(2) ===
              LiteralValue(UTF8String.fromString(" "), StringType))
          case other =>
            fail(s"expected CHAR_READ_SIDE_PADDING, got ${other.describe()}")
        }
        assert(p.children()(1) === LiteralValue(UTF8String.fromString("Y"), StringType))
      case other => fail(s"expected '<>' predicate, got ${other.describe()}")
    }
    val inSet = new V2ExpressionBuilder(
      InSet(padded, Set(UTF8String.fromString("Y"))), isPredicate = true).build()
    assert(inSet.isDefined)
    inSet.get match {
      case p: Predicate if p.name() == "IN" =>
        assert(p.children().length === 2)
        p.children()(0) match {
          case g: GeneralScalarExpression
              if g.name() == CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING =>
            assert(g.children()(0) === FieldReference("flag"))
            assert(g.children()(1) === LiteralValue(1, IntegerType))
            assert(g.children()(2) ===
              LiteralValue(UTF8String.fromString(" "), StringType))
          case other =>
            fail(s"expected CHAR_READ_SIDE_PADDING, got ${other.describe()}")
        }
        assert(p.children()(1) === LiteralValue(UTF8String.fromString("Y"), StringType))
      case other =>
        fail(s"expected IN predicate, got ${other.describe()}")
    }
    val inNull = new V2ExpressionBuilder(
      In(padded, Seq(Literal("Y"), Literal(null, StringType))), isPredicate = true).build()
    assert(inNull.isEmpty, "IN list with NULL should stay local")
    val litLeft = new V2ExpressionBuilder(EqualTo(Literal("Y"), padded), isPredicate = true)
      .build()
    assert(litLeft.isDefined, "literal on the left of equality should still translate")
    assert(new V2ExpressionBuilder(EqualTo(padded, Literal("YY")), isPredicate = true)
      .build().isEmpty, "over-long literal should stay local")
    assert(new V2ExpressionBuilder(GreaterThan(padded, Literal("A")), isPredicate = true)
      .build().isEmpty, "range comparison should stay local")
    val other = AttributeReference("other", StringType)()
    assert(new V2ExpressionBuilder(EqualTo(padded, other), isPredicate = true).build().isEmpty,
      "CHAR vs column should stay local")
    val nestedRpad = StringRPad(padded, Literal(3), Literal("x"))
    assert(new V2ExpressionBuilder(EqualTo(nestedRpad, Literal("Yxx")), isPredicate = true)
      .build().isEmpty, "rpad of padded CHAR should stay local")

    def paddingInvoke(cls: Class[_], functionName: String): StaticInvoke = {
      StaticInvoke(cls, StringType, functionName, col :: Literal(1) :: Nil, returnNullable = false)
    }
    val otherClass = paddingInvoke(classOf[String], CharVarcharUtils.READ_SIDE_PADDING)
    assert(new V2ExpressionBuilder(EqualTo(otherClass, Literal("Y")), isPredicate = true)
      .build().isEmpty)
    Seq(CharVarcharUtils.CHAR_TYPE_READ_SIDE_CHECK,
        CharVarcharUtils.VARCHAR_TYPE_READ_SIDE_CHECK).foreach { name =>
      assert(new V2ExpressionBuilder(
        EqualTo(paddingInvoke(classOf[CharVarcharCodegenUtils], name), Literal("Y")),
        isPredicate = true).build().isEmpty,
        s"$name should not translate")
    }
  }

  test("SPARK-59301: translate runtime IN filter") {
    attrInts.foreach { case (attr, name) =>
      checkRuntimeFilter(runtimeFilter(attr, Array[Any](1, 2)), name,
        Set(LiteralValue(1, IntegerType), LiteralValue(2, IntegerType)))
    }
    // the values are pushed as given
    val predicate = DataSourceV2Strategy.translateRuntimeFilterV2(
      runtimeFilter($"cint".int, Array[Any](2, 1, 2))).get
    assert(predicate.children().toSeq == Seq(FieldReference("cint"),
      LiteralValue(2, IntegerType), LiteralValue(1, IntegerType), LiteralValue(2, IntegerType)))
    // no subquery result, so no row can match
    assert(DataSourceV2Strategy.translateRuntimeFilterV2(
      runtimeFilter($"cint".int, Array.empty[Any])).contains(new AlwaysFalse()))
  }

  test("SPARK-59301: translate runtime IN filter on a cast column") {
    // the values are converted to the column type, values out of its range are dropped and
    // nulls are kept, the same as `UnwrapCastInBinaryComparison` does for `InSet`
    attrInts.foreach { case (attr, name) =>
      val in = runtimeFilter(Cast(attr, LongType), Array[Any](1L, 2L, Int.MaxValue + 1L, null))
      checkRuntimeFilter(in, name, Set(LiteralValue(1, IntegerType), LiteralValue(2, IntegerType),
        LiteralValue(null, IntegerType)))
    }
    // values rounded by the conversion are dropped
    checkRuntimeFilter(runtimeFilter(Cast($"cfloat".float, DoubleType), Array[Any](0.5d, 3.14d)),
      "cfloat", Set(LiteralValue(0.5f, FloatType)))
    // no value is representable in the column type, so no row can match
    assert(DataSourceV2Strategy.translateRuntimeFilterV2(
      runtimeFilter(Cast($"cint".int, LongType), Array[Any](Int.MaxValue + 1L)))
      .contains(new AlwaysFalse()))
    // the cast is not unwrapped when it is lossy
    assert(DataSourceV2Strategy.translateRuntimeFilterV2(
      runtimeFilter(Cast($"clong".long, DoubleType), Array[Any](1.0d))).isEmpty)
    assert(DataSourceV2Strategy.translateRuntimeFilterV2(
      runtimeFilter(Cast($"cint".int, StringType), Array[Any](UTF8String.fromString("1")))).isEmpty)
  }

  test("SPARK-60355: translate runtime IN filter on a time column cast to a larger precision") {
    // values with more fractional digits than the column type are dropped and nulls are kept,
    // the same as `UnwrapCastInBinaryComparison` does for `InSet`
    val noon = LocalTime.NOON.toNanoOfDay
    val ctime = AttributeReference("ctime", TimeType(6))()
    val in = runtimeFilter(Cast(ctime, TimeType(9)), Array[Any](noon, noon + 1, null))
    checkRuntimeFilter(in, "ctime",
      Set(LiteralValue(noon, TimeType(6)), LiteralValue(null, TimeType(6))))
  }

  test("SPARK-59317: translate scalar subquery filter on a cast column") {
    // the value is converted to the column type, the same as `UnwrapCastInBinaryComparison`
    // does for a comparison with a literal
    attrInts.foreach { case (attr, name) =>
      testTranslateScalarSubqueryFilter(EqualTo(Cast(attr, LongType), Literal(1L)),
        Some(new Predicate("=", Array(FieldReference(name), LiteralValue(1, IntegerType)))))
      testTranslateScalarSubqueryFilter(GreaterThan(Cast(attr, LongType), Literal(1L)),
        Some(new Predicate(">", Array(FieldReference(name), LiteralValue(1, IntegerType)))))
    }
    // a value rounded by the conversion equals no column value
    testTranslateScalarSubqueryFilter(
      EqualTo(Cast($"cfloat".float, DoubleType), Literal(3.14d)), Some(new AlwaysFalse()))
    // a value above the column range: no row can match, and every non-null row is below it
    testTranslateScalarSubqueryFilter(
      EqualTo(Cast($"cint".int, LongType), Literal(Int.MaxValue + 1L)), Some(new AlwaysFalse()))
    testTranslateScalarSubqueryFilter(
      LessThan(Cast($"cint".int, LongType), Literal(Int.MaxValue + 1L)),
      Some(new Predicate("IS_NOT_NULL", Array(FieldReference("cint")))))
    // the cast is not unwrapped when it is lossy, the filter is pushed as it was
    val lossy = EqualTo(Cast($"clong".long, DoubleType), Literal(1.0d))
    testTranslateScalarSubqueryFilter(lossy, DataSourceV2Strategy.translateFilterV2(lossy))
  }

  test("SPARK-59317: translate a scalar subquery filter on a cast column below a conjunction") {
    val other = GreaterThan($"cint".int, Literal(0))
    val otherPredicate = new Predicate(">",
      Array(FieldReference("cint"), LiteralValue(0, IntegerType)))
    // the comparisons a value out of the column range reduces to are translated the same below a
    // conjunction as they are on their own: no row can match the equality, and every non-null row
    // is below the value
    testTranslateScalarSubqueryFilter(
      And(EqualTo(Cast($"cint".int, LongType), Literal(Int.MaxValue + 1L)), other),
      Some(new V2And(new AlwaysFalse(), otherPredicate)))
    testTranslateScalarSubqueryFilter(
      And(LessThan(Cast($"cint".int, LongType), Literal(Int.MaxValue + 1L)), other),
      Some(new V2And(new Predicate("IS_NOT_NULL", Array(FieldReference("cint"))), otherPredicate)))
  }

  test("SPARK-59317: translate a scalar subquery filter on a cast column below a disjunction") {
    val other = GreaterThan($"cint".int, Literal(100))
    val otherPredicate = new Predicate(">",
      Array(FieldReference("cint"), LiteralValue(100, IntegerType)))
    // a null result drops the row like a false one below a disjunction as well
    testTranslateScalarSubqueryFilter(
      Or(EqualTo(Cast($"cint".int, LongType), Literal(Int.MaxValue + 1L)), other),
      Some(new V2Or(new AlwaysFalse(), otherPredicate)))
    testTranslateScalarSubqueryFilter(
      Or(LessThan(Cast($"cint".int, LongType), Literal(Int.MaxValue + 1L)), other),
      Some(new V2Or(new Predicate("IS_NOT_NULL", Array(FieldReference("cint"))), otherPredicate)))
  }

  test("SPARK-59317: translate a scalar subquery filter no row of the cast column can match") {
    // no value of the list is in the column range
    testTranslateScalarSubqueryFilter(
      In(Cast($"cint".int, LongType),
        Seq(Literal(Int.MaxValue + 1L), Literal(Int.MinValue - 1L))),
      Some(new AlwaysFalse()))
    // a date is never equal to a timestamp with a non-zero time part
    val oneAm = Literal(3600L * 1000000L, TimestampType)
    testTranslateScalarSubqueryFilter(
      EqualTo(Cast($"cdate".date, TimestampType, Some("UTC")), oneAm),
      Some(new AlwaysFalse()))
  }

  test("SPARK-59317: translate a negated scalar subquery filter on a cast column") {
    // a filter drops the rows a comparison returns null for like the ones it returns false for,
    // which is what lets the equality above be translated to `AlwaysFalse`. A `Not` tells the two
    // apart, so below one the cast is unwrapped the way the optimizer rule does.
    val negated = Not(EqualTo(Cast($"cint".int, LongType), Literal(Int.MaxValue + 1L)))
    val translated = DataSourceV2Strategy.translateScalarSubqueryFilterV2(negated)
    assert(translated.isDefined)
    assert(!translated.contains(new V2Not(new AlwaysFalse())),
      "A negated equality no row can match must not be translated to NOT(FALSE)")
    assertResult(translated) {
      DataSourceV2Strategy.translateFilterV2(
        UnwrapCastInBinaryComparison.unwrapCastInExpression(negated))
    }
  }

  private def testTranslateScalarSubqueryFilter(
      catalystFilter: Expression,
      result: Option[Predicate]): Unit = {
    assertResult(result) {
      DataSourceV2Strategy.translateScalarSubqueryFilterV2(catalystFilter)
    }
  }

  private def runtimeFilter(child: Expression, values: Array[Any]): InSubqueryExec = {
    val plan = SubqueryExec("dpp", LocalTableScanExec(Nil, Nil, None))
    InSubqueryExec(child, plan, ExprId(0), isDynamicPruning = true, resultBroadcast = null,
      result = values)
  }

  private def checkRuntimeFilter(
      in: InSubqueryExec,
      column: String,
      values: Set[LiteralValue[_]]): Unit = {
    val predicate = DataSourceV2Strategy.translateRuntimeFilterV2(in).getOrElse {
      fail(s"can't translate runtime filter: $in")
    }
    assert(predicate.name() == "IN")
    assert(predicate.children().head == FieldReference(column))
    assert(predicate.children().tail.toSet == values)
  }

  private def checkV2Conversion(
      catalystExpr: Expression,
      v2Expr: V2Expression,
      isPredicate: Boolean = false): Unit = {
    val v2ExprActual = new V2ExpressionBuilder(catalystExpr, isPredicate).build().getOrElse {
      fail(s"can't convert to V2 expression: $catalystExpr")
    }
    assert(v2ExprActual == v2Expr, "V2 expressions must match")
  }

  private def checkCatalystConversion(
      v2Expr: V2Expression,
      catalystExpr: Expression): Unit = {
    val catalystExprActual = V2ExpressionUtils.toCatalyst(v2Expr).getOrElse {
      fail(s"can't convert to Catalyst expression: $v2Expr")
    }
    val catalystExprExpected = catalystExpr.transform {
      case attr: Attribute => UnresolvedAttribute(attr.name)
    }
    assert(catalystExprActual == catalystExprExpected, "V1 expressions must match")
  }

  private def checkRoundTripConversion(
      catalystExpr: Expression,
      v2Expr: V2Expression,
      isPredicate: Boolean = false): Unit = {
    checkV2Conversion(catalystExpr, v2Expr, isPredicate)
    checkCatalystConversion(v2Expr, catalystExpr)
  }
}
