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

package org.apache.spark.sql.catalyst.statsEstimation

import java.sql.Date

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.Literal.{FalseLiteral, TrueLiteral}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.ColumnStatsMap
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils._
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, DateTimeUtils}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{TimestampNanosVal, UTF8String}

/**
 * In this test suite, we test predicates containing the following operators:
 * =, <, <=, >, >=, AND, OR, IS NULL, IS NOT NULL, IN, NOT IN
 */
class FilterEstimationSuite extends StatsEstimationTestBase {

  // Suppose our test table has 10 rows and 10 columns.
  // column cint has values: 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
  // Hence, distinctCount:10, min:1, max:10, nullCount:0, avgLen:4, maxLen:4
  val attrInt = AttributeReference("cint", IntegerType)()
  val colStatInt = ColumnStat(distinctCount = Some(10), min = Some(1), max = Some(10),
    nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))

  // column cbool has only 2 distinct values
  val attrBool = AttributeReference("cbool", BooleanType)()
  val colStatBool = ColumnStat(distinctCount = Some(2), min = Some(false), max = Some(true),
    nullCount = Some(0), avgLen = Some(1), maxLen = Some(1))

  // column cdate has 10 values from 2017-01-01 through 2017-01-10.
  val dMin = DateTimeUtils.fromJavaDate(Date.valueOf("2017-01-01"))
  val dMax = DateTimeUtils.fromJavaDate(Date.valueOf("2017-01-10"))
  val attrDate = AttributeReference("cdate", DateType)()
  val colStatDate = ColumnStat(distinctCount = Some(10),
    min = Some(dMin), max = Some(dMax),
    nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))

  // column cdecimal has 4 values from 0.20 through 0.80 at increment of 0.20.
  val decMin = Decimal("0.200000000000000000")
  val decMax = Decimal("0.800000000000000000")
  val attrDecimal = AttributeReference("cdecimal", DecimalType(18, 18))()
  val colStatDecimal = ColumnStat(distinctCount = Some(4),
    min = Some(decMin), max = Some(decMax),
    nullCount = Some(0), avgLen = Some(8), maxLen = Some(8))

  // column cdouble has 10 double values: 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0
  val attrDouble = AttributeReference("cdouble", DoubleType)()
  val colStatDouble = ColumnStat(distinctCount = Some(10), min = Some(1.0), max = Some(10.0),
    nullCount = Some(0), avgLen = Some(8), maxLen = Some(8))

  // column cstring has 10 String values:
  // "A0", "A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8", "A9"
  val attrString = AttributeReference("cstring", StringType)()
  val colStatString = ColumnStat(distinctCount = Some(10), min = None, max = None,
    nullCount = Some(0), avgLen = Some(2), maxLen = Some(2))

  val attrChar = AttributeReference("cchar", CharType(2))()
  val colStatChar = ColumnStat(distinctCount = Some(10), min = None, max = None,
    nullCount = Some(0), avgLen = Some(2), maxLen = Some(2))
  val attrVarchar = AttributeReference("cvarchar", VarcharType(2))()
  val colStatVarchar = ColumnStat(distinctCount = Some(10), min = None, max = None,
    nullCount = Some(0), avgLen = Some(2), maxLen = Some(2))

  // column cint2 has values: 7, 8, 9, 10, 11, 12, 13, 14, 15, 16
  // Hence, distinctCount:10, min:7, max:16, nullCount:0, avgLen:4, maxLen:4
  // This column is created to test "cint < cint2
  val attrInt2 = AttributeReference("cint2", IntegerType)()
  val colStatInt2 = ColumnStat(distinctCount = Some(10), min = Some(7), max = Some(16),
    nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))

  // column cint3 has values: 30, 31, 32, 33, 34, 35, 36, 37, 38, 39
  // Hence, distinctCount:10, min:30, max:39, nullCount:0, avgLen:4, maxLen:4
  // This column is created to test "cint = cint3 without overlap at all.
  val attrInt3 = AttributeReference("cint3", IntegerType)()
  val colStatInt3 = ColumnStat(distinctCount = Some(10), min = Some(30), max = Some(39),
    nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))

  // column cint4 has values in the range from 1 to 10
  // distinctCount:10, min:1, max:10, nullCount:0, avgLen:4, maxLen:4
  // This column is created to test complete overlap
  val attrInt4 = AttributeReference("cint4", IntegerType)()
  val colStatInt4 = ColumnStat(distinctCount = Some(10), min = Some(1), max = Some(10),
    nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))

  // column cintHgm has values: 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 with histogram.
  // Note that cintHgm has an even distribution with histogram information built.
  // Hence, distinctCount:10, min:1, max:10, nullCount:0, avgLen:4, maxLen:4
  val attrIntHgm = AttributeReference("cintHgm", IntegerType)()
  val hgmInt = Histogram(2.0, Array(HistogramBin(1.0, 2.0, 2),
    HistogramBin(2.0, 4.0, 2), HistogramBin(4.0, 6.0, 2),
    HistogramBin(6.0, 8.0, 2), HistogramBin(8.0, 10.0, 2)))
  val colStatIntHgm = ColumnStat(distinctCount = Some(10), min = Some(1), max = Some(10),
    nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmInt))

  // column cintSkewHgm has values: 1, 4, 4, 5, 5, 5, 5, 6, 6, 10 with histogram.
  // Note that cintSkewHgm has a skewed distribution with histogram information built.
  // distinctCount:5, min:1, max:10, nullCount:0, avgLen:4, maxLen:4
  val attrIntSkewHgm = AttributeReference("cintSkewHgm", IntegerType)()
  val hgmIntSkew = Histogram(2.0, Array(HistogramBin(1.0, 4.0, 2),
    HistogramBin(4.0, 5.0, 2), HistogramBin(5.0, 5.0, 1),
    HistogramBin(5.0, 6.0, 2), HistogramBin(6.0, 10.0, 2)))
  val colStatIntSkewHgm = ColumnStat(distinctCount = Some(5), min = Some(1), max = Some(10),
    nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmIntSkew))

  val attributeMap = AttributeMap(Seq(
    attrInt -> colStatInt,
    attrBool -> colStatBool,
    attrDate -> colStatDate,
    attrDecimal -> colStatDecimal,
    attrDouble -> colStatDouble,
    attrString -> colStatString,
    attrChar -> colStatChar,
    attrVarchar -> colStatVarchar,
    attrInt2 -> colStatInt2,
    attrInt3 -> colStatInt3,
    attrInt4 -> colStatInt4,
    attrIntHgm -> colStatIntHgm,
    attrIntSkewHgm -> colStatIntSkewHgm
  ))

  test("true") {
    validateEstimatedStats(
      Filter(TrueLiteral, childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> colStatInt),
      expectedRowCount = 10)
  }

  test("false") {
    validateEstimatedStats(
      Filter(FalseLiteral, childStatsTestPlan(Seq(attrInt), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("null") {
    validateEstimatedStats(
      Filter(Literal(null, IntegerType), childStatsTestPlan(Seq(attrInt), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("Not(null)") {
    validateEstimatedStats(
      Filter(Not(Literal(null, IntegerType)), childStatsTestPlan(Seq(attrInt), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("Not(Not(null))") {
    validateEstimatedStats(
      Filter(Not(Not(Literal(null, IntegerType))), childStatsTestPlan(Seq(attrInt), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cint < 3 AND null") {
    val condition = And(LessThan(attrInt, Literal(3)), Literal(null, IntegerType))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cint < 3 OR null") {
    val condition = Or(LessThan(attrInt, Literal(3)), Literal(null, IntegerType))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> colStatInt.copy(distinctCount = Some(3))),
      expectedRowCount = 3)
  }

  test("Not(cint < 3 AND null)") {
    val condition = Not(And(LessThan(attrInt, Literal(3)), Literal(null, IntegerType)))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> colStatInt.copy(distinctCount = Some(8))),
      expectedRowCount = 8)
  }

  test("Not(cint < 3 OR null)") {
    val condition = Not(Or(LessThan(attrInt, Literal(3)), Literal(null, IntegerType)))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("Not(cint < 3 AND Not(null))") {
    val condition = Not(And(LessThan(attrInt, Literal(3)), Not(Literal(null, IntegerType))))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> colStatInt.copy(distinctCount = Some(8))),
      expectedRowCount = 8)
  }

  test("cint = 2") {
    validateEstimatedStats(
      Filter(EqualTo(attrInt, Literal(2)), childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(1), min = Some(2), max = Some(2),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 1)
  }

  test("cint = 2 - missing min/max but has NDV") {
    val attrIntNoMinMax = AttributeReference("cint_no_min_max", IntegerType)()
    val colStatIntNoMinMax = ColumnStat(distinctCount = Some(10), min = None, max = None,
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))
    val childPlan = StatsTestPlan(
      outputList = Seq(attrIntNoMinMax),
      rowCount = 10L,
      attributeStats = AttributeMap(Seq(attrIntNoMinMax -> colStatIntNoMinMax))
    )
    validateEstimatedStats(
      Filter(EqualTo(attrIntNoMinMax, Literal(2)), childPlan),
      Seq(attrIntNoMinMax -> colStatIntNoMinMax.copy(distinctCount = Some(1),
        min = Some(2), max = Some(2), nullCount = Some(0))),
      expectedRowCount = 1)
  }

  test("cint = 2 - missing all column stats") {
    val attrIntNoStats = AttributeReference("cint_no_stats", IntegerType)()
    val colStatIntNoStats = ColumnStat()
    val childPlan = StatsTestPlan(
      outputList = Seq(attrIntNoStats),
      rowCount = 10L,
      attributeStats = AttributeMap(Seq(attrIntNoStats -> colStatIntNoStats))
    )
    validateEstimatedStats(
      Filter(EqualTo(attrIntNoStats, Literal(2)), childPlan),
      Seq(attrIntNoStats -> colStatIntNoStats),
      expectedRowCount = 10)
  }

  test("cint <=> 2") {
    validateEstimatedStats(
      Filter(EqualNullSafe(attrInt, Literal(2)), childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(1), min = Some(2), max = Some(2),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 1)
  }

  test("cint = 0") {
    // This is an out-of-range case since 0 is outside the range [min, max]
    validateEstimatedStats(
      Filter(EqualTo(attrInt, Literal(0)), childStatsTestPlan(Seq(attrInt), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cint < 3") {
    validateEstimatedStats(
      Filter(LessThan(attrInt, Literal(3)), childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(3), min = Some(1), max = Some(3),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 3)
  }

  test("cint < 0") {
    // This is a corner case since literal 0 is smaller than min.
    validateEstimatedStats(
      Filter(LessThan(attrInt, Literal(0)), childStatsTestPlan(Seq(attrInt), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cint <= 3") {
    validateEstimatedStats(
      Filter(LessThanOrEqual(attrInt, Literal(3)), childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(3), min = Some(1), max = Some(3),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 3)
  }

  test("cint > 6") {
    validateEstimatedStats(
      Filter(GreaterThan(attrInt, Literal(6)), childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(5), min = Some(6), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 5)
  }

  test("cint > 10") {
    // This is a corner case since max value is 10.
    validateEstimatedStats(
      Filter(GreaterThan(attrInt, Literal(10)), childStatsTestPlan(Seq(attrInt), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cint >= 6") {
    validateEstimatedStats(
      Filter(GreaterThanOrEqual(attrInt, Literal(6)), childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(5), min = Some(6), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 5)
  }

  test("cint IS NULL") {
    validateEstimatedStats(
      Filter(IsNull(attrInt), childStatsTestPlan(Seq(attrInt), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cint IS NOT NULL") {
    validateEstimatedStats(
      Filter(IsNotNull(attrInt), childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(10), min = Some(1), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 10)
  }

  test("IS NOT NULL should not increase sizeInBytes over child") {
    val attrStringLarge = AttributeReference("cstring_large", StringType)()
    val colStatStringLarge = ColumnStat(distinctCount = Some(10), min = None, max = None,
      nullCount = Some(0), avgLen = Some(1000), maxLen = Some(1000))
    val childPlan = StatsTestPlan(
      outputList = Seq(attrStringLarge),
      rowCount = 1000,
      attributeStats = AttributeMap(Seq(attrStringLarge -> colStatStringLarge)),
      size = Some(1000)
    )
    val filter = Filter(IsNotNull(attrStringLarge), childPlan)
    val filterStats = filter.stats
    assert(filterStats.rowCount.contains(1000))
    assert(filterStats.sizeInBytes == 1000)
  }

  test("Range filter should scale sizeInBytes based on child size") {
    val childPlan = StatsTestPlan(
      outputList = Seq(attrInt),
      rowCount = 10L,
      attributeStats = AttributeMap(Seq(attrInt -> colStatInt)),
      size = Some(100)
    )
    val filter = Filter(GreaterThan(attrInt, Literal(6)), childPlan)
    val filterStats = filter.stats
    assert(filterStats.rowCount.contains(5))
    assert(filterStats.sizeInBytes == 50)
  }

  test("cint IS NOT NULL && null") {
    // 'cint < null' will be optimized to 'cint IS NOT NULL && null'.
    // More similar cases can be found in the Optimizer NullPropagation.
    val condition = And(IsNotNull(attrInt), Literal(null, IntegerType))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cint > 3 AND cint <= 6") {
    val condition = And(GreaterThan(attrInt, Literal(3)), LessThanOrEqual(attrInt, Literal(6)))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(4), min = Some(3), max = Some(6),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 4)
  }

  test("cint = 3 OR cint = 6") {
    val condition = Or(EqualTo(attrInt, Literal(3)), EqualTo(attrInt, Literal(6)))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> colStatInt.copy(distinctCount = Some(2))),
      expectedRowCount = 2)
  }

  test("Not(cint > 3 AND cint <= 6)") {
    val condition = Not(And(GreaterThan(attrInt, Literal(3)), LessThanOrEqual(attrInt, Literal(6))))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> colStatInt.copy(distinctCount = Some(6))),
      expectedRowCount = 6)
  }

  test("Not(cint <= 3 OR cint > 6)") {
    val condition = Not(Or(LessThanOrEqual(attrInt, Literal(3)), GreaterThan(attrInt, Literal(6))))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> colStatInt.copy(distinctCount = Some(5))),
      expectedRowCount = 5)
  }

  test("Not(cint = 3 AND cstring < 'A8')") {
    val condition = Not(And(EqualTo(attrInt, Literal(3)), LessThan(attrString, Literal("A8"))))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt, attrString), 10L)),
      Seq(attrInt -> colStatInt, attrString -> colStatString),
      expectedRowCount = 10)
  }

  test("Not(cint = 3 OR cstring < 'A8')") {
    val condition = Not(Or(EqualTo(attrInt, Literal(3)), LessThan(attrString, Literal("A8"))))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt, attrString), 10L)),
      Seq(attrInt -> colStatInt.copy(distinctCount = Some(9)),
        attrString -> colStatString.copy(distinctCount = Some(9))),
      expectedRowCount = 9)
  }

  test("cint IN (3, 4, 5)") {
    validateEstimatedStats(
      Filter(InSet(attrInt, Set(3, 4, 5)), childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(3), min = Some(3), max = Some(5),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 3)
  }

  test("cint IN (3, 4, 5) - missing min/max but has NDV") {
    val attrIntNoMinMax = AttributeReference("cint_no_min_max", IntegerType)()
    val colStatIntNoMinMax = ColumnStat(distinctCount = Some(10), min = None, max = None,
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))
    val childPlan = StatsTestPlan(
      outputList = Seq(attrIntNoMinMax),
      rowCount = 10L,
      attributeStats = AttributeMap(Seq(attrIntNoMinMax -> colStatIntNoMinMax))
    )
    validateEstimatedStats(
      Filter(InSet(attrIntNoMinMax, Set(3, 4, 5)), childPlan),
      Seq(attrIntNoMinMax -> colStatIntNoMinMax),
      expectedRowCount = 10)
  }

  test("evaluateInSet with all zeros") {
    validateEstimatedStats(
      Filter(InSet(attrString, Set(3, 4, 5)),
        StatsTestPlan(Seq(attrString), 0,
          AttributeMap(Seq(attrString ->
            ColumnStat(distinctCount = Some(0), min = None, max = None,
              nullCount = Some(0), avgLen = Some(0), maxLen = Some(0)))))),
      Seq(attrString -> ColumnStat(distinctCount = Some(0))),
      expectedRowCount = 0)
  }

  test("evaluateInSet with string") {
    validateEstimatedStats(
      Filter(InSet(attrString, Set("A0")),
        StatsTestPlan(Seq(attrString), 10,
          AttributeMap(Seq(attrString ->
            ColumnStat(distinctCount = Some(10), min = None, max = None,
              nullCount = Some(0), avgLen = Some(2), maxLen = Some(2)))))),
      Seq(attrString -> ColumnStat(distinctCount = Some(1), min = None, max = None,
        nullCount = Some(0), avgLen = Some(2), maxLen = Some(2))),
      expectedRowCount = 1)
  }

  test("cint NOT IN (3, 4, 5)") {
    validateEstimatedStats(
      Filter(Not(InSet(attrInt, Set(3, 4, 5))), childStatsTestPlan(Seq(attrInt), 10L)),
      Seq(attrInt -> colStatInt.copy(distinctCount = Some(7))),
      expectedRowCount = 7)
  }

  test("cbool IN (true)") {
    validateEstimatedStats(
      Filter(InSet(attrBool, Set(true)), childStatsTestPlan(Seq(attrBool), 10L)),
      Seq(attrBool -> ColumnStat(distinctCount = Some(1), min = Some(true), max = Some(true),
        nullCount = Some(0), avgLen = Some(1), maxLen = Some(1))),
      expectedRowCount = 5)
  }

  test("cbool = true") {
    validateEstimatedStats(
      Filter(EqualTo(attrBool, Literal(true)), childStatsTestPlan(Seq(attrBool), 10L)),
      Seq(attrBool -> ColumnStat(distinctCount = Some(1), min = Some(true), max = Some(true),
        nullCount = Some(0), avgLen = Some(1), maxLen = Some(1))),
      expectedRowCount = 5)
  }

  test("cbool > false") {
    validateEstimatedStats(
      Filter(GreaterThan(attrBool, Literal(false)), childStatsTestPlan(Seq(attrBool), 10L)),
      Seq(attrBool -> ColumnStat(distinctCount = Some(1), min = Some(false), max = Some(true),
        nullCount = Some(0), avgLen = Some(1), maxLen = Some(1))),
      expectedRowCount = 5)
  }

  test("cdate = cast('2017-01-02' AS DATE)") {
    val d20170102 = DateTimeUtils.fromJavaDate(Date.valueOf("2017-01-02"))
    validateEstimatedStats(
      Filter(EqualTo(attrDate, Literal(d20170102, DateType)),
        childStatsTestPlan(Seq(attrDate), 10L)),
      Seq(attrDate -> ColumnStat(distinctCount = Some(1),
        min = Some(d20170102), max = Some(d20170102),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 1)
  }

  test("cdate < cast('2017-01-03' AS DATE)") {
    val d20170101 = DateTimeUtils.fromJavaDate(Date.valueOf("2017-01-01"))
    val d20170103 = DateTimeUtils.fromJavaDate(Date.valueOf("2017-01-03"))
    validateEstimatedStats(
      Filter(LessThan(attrDate, Literal(d20170103, DateType)),
        childStatsTestPlan(Seq(attrDate), 10L)),
      Seq(attrDate -> ColumnStat(distinctCount = Some(3),
        min = Some(d20170101), max = Some(d20170103),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 3)
  }

  test("""cdate IN ( cast('2017-01-03' AS DATE),
      cast('2017-01-04' AS DATE), cast('2017-01-05' AS DATE) )""") {
    val d20170103 = DateTimeUtils.fromJavaDate(Date.valueOf("2017-01-03"))
    val d20170104 = DateTimeUtils.fromJavaDate(Date.valueOf("2017-01-04"))
    val d20170105 = DateTimeUtils.fromJavaDate(Date.valueOf("2017-01-05"))
    validateEstimatedStats(
      Filter(In(attrDate, Seq(Literal(d20170103, DateType), Literal(d20170104, DateType),
        Literal(d20170105, DateType))), childStatsTestPlan(Seq(attrDate), 10L)),
      Seq(attrDate -> ColumnStat(distinctCount = Some(3),
        min = Some(d20170103), max = Some(d20170105),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 3)
  }

  test("cdecimal = 0.400000000000000000") {
    val dec_0_40 = Decimal("0.400000000000000000")
    validateEstimatedStats(
      Filter(EqualTo(attrDecimal, Literal(dec_0_40)),
        childStatsTestPlan(Seq(attrDecimal), 4L)),
      Seq(attrDecimal -> ColumnStat(distinctCount = Some(1),
        min = Some(dec_0_40), max = Some(dec_0_40),
        nullCount = Some(0), avgLen = Some(8), maxLen = Some(8))),
      expectedRowCount = 1)
  }

  test("cdecimal < 0.60 ") {
    val dec_0_20 = Decimal("0.200000000000000000")
    val dec_0_60 = Decimal("0.600000000000000000")
    validateEstimatedStats(
      Filter(LessThan(attrDecimal, Literal(dec_0_60)),
        childStatsTestPlan(Seq(attrDecimal), 4L)),
      Seq(attrDecimal -> ColumnStat(distinctCount = Some(3),
        min = Some(dec_0_20), max = Some(dec_0_60),
        nullCount = Some(0), avgLen = Some(8), maxLen = Some(8))),
      expectedRowCount = 3)
  }

  test("cdouble < 3.0") {
    validateEstimatedStats(
      Filter(LessThan(attrDouble, Literal(3.0)), childStatsTestPlan(Seq(attrDouble), 10L)),
      Seq(attrDouble -> ColumnStat(distinctCount = Some(3), min = Some(1.0), max = Some(3.0),
        nullCount = Some(0), avgLen = Some(8), maxLen = Some(8))),
      expectedRowCount = 3)
  }

  test("cstring = 'A2'") {
    validateEstimatedStats(
      Filter(EqualTo(attrString, Literal("A2")), childStatsTestPlan(Seq(attrString), 10L)),
      Seq(attrString -> ColumnStat(distinctCount = Some(1), min = None, max = None,
        nullCount = Some(0), avgLen = Some(2), maxLen = Some(2))),
      expectedRowCount = 1)
  }

  test("cstring < 'A2' - unsupported condition") {
    validateEstimatedStats(
      Filter(LessThan(attrString, Literal("A2")), childStatsTestPlan(Seq(attrString), 10L)),
      Seq(attrString -> ColumnStat(distinctCount = Some(10), min = None, max = None,
        nullCount = Some(0), avgLen = Some(2), maxLen = Some(2))),
      expectedRowCount = 10)
  }

  test("cstring startsWith 'A' - bounded by the non-null fraction") {
    // Only non-null rows can match, so selectivity <= 1 - nullPercent = 0.5.
    val colStatNullableString = colStatString.copy(nullCount = Some(5))
    validateEstimatedStats(
      Filter(StartsWith(attrString, Literal("A")),
        childStatsTestPlan(Seq(attrString), tableRowCount = 10L,
          attributeMap = AttributeMap(Seq(attrString -> colStatNullableString)))),
      Seq(attrString -> colStatString.copy(distinctCount = Some(5))),
      expectedRowCount = 5)
  }

  test("cstring endsWith / contains 'A' - bounded by the non-null fraction") {
    val colStatNullableString = colStatString.copy(nullCount = Some(5))
    Seq(EndsWith(attrString, Literal("A")), Contains(attrString, Literal("A"))).foreach { cond =>
      validateEstimatedStats(
        Filter(cond,
          childStatsTestPlan(Seq(attrString), tableRowCount = 10L,
            attributeMap = AttributeMap(Seq(attrString -> colStatNullableString)))),
        Seq(attrString -> colStatString.copy(distinctCount = Some(5))),
        expectedRowCount = 5)
    }
  }

  test("cstring startsWith operand longer than maxLen matches nothing") {
    // colStatString.maxLen is 2, so a 3-character prefix cannot match any value.
    validateEstimatedStats(
      Filter(StartsWith(attrString, Literal("abc")), childStatsTestPlan(Seq(attrString), 10L)),
      Seq(attrString -> colStatString),
      expectedRowCount = 0)
  }

  test("cstring startsWith on an all-null column matches nothing") {
    val colStatAllNull = colStatString.copy(nullCount = Some(10))
    validateEstimatedStats(
      Filter(StartsWith(attrString, Literal("A")),
        childStatsTestPlan(Seq(attrString), tableRowCount = 10L,
          attributeMap = AttributeMap(Seq(attrString -> colStatAllNull)))),
      Seq(attrString -> colStatAllNull),
      expectedRowCount = 0)
  }

  test("cstring startsWith on a non-null column is unchanged (selectivity 1.0)") {
    validateEstimatedStats(
      Filter(StartsWith(attrString, Literal("A")), childStatsTestPlan(Seq(attrString), 10L)),
      Seq(attrString -> colStatString),
      expectedRowCount = 10)
  }

  test("Not(cstring startsWith / endsWith / contains) falls back to the default") {
    // The positive estimate is only an upper bound, so it must not be complemented: on a
    // non-null column the bound is 1.0 and its complement would estimate no rows.
    val colStatNullableString = colStatString.copy(nullCount = Some(5))
    Seq(colStatString, colStatNullableString).foreach { colStat =>
      Seq(StartsWith(attrString, Literal("A")), EndsWith(attrString, Literal("A")),
          Contains(attrString, Literal("A")), StartsWith(attrString, Literal("abc"))).foreach {
        cond =>
          validateEstimatedStats(
            Filter(Not(cond), childStatsTestPlan(Seq(attrString), tableRowCount = 10L,
              attributeMap = AttributeMap(Seq(attrString -> colStat)))),
            Seq(attrString -> colStat),
            expectedRowCount = 10)
      }
    }
    // Not-operator pushdown reaches the same case: Not(A AND B) => Not(A) OR Not(B).
    validateEstimatedStats(
      Filter(Not(And(StartsWith(attrString, Literal("A")), EqualTo(attrInt, Literal(3)))),
        childStatsTestPlan(Seq(attrInt, attrString), 10L)),
      Seq(attrInt -> colStatInt, attrString -> colStatString),
      expectedRowCount = 10)
  }

  test("cstring IS NULL AND startsWith / endsWith / contains matches nothing in either order") {
    // A null input never matches these predicates. IsNull leaves no non-null value
    // (distinctCount = 0) without updating nullCount, so that state must be honored too.
    val colStatNullableString = colStatString.copy(nullCount = Some(5))
    Seq(StartsWith(attrString, Literal("A")), EndsWith(attrString, Literal("A")),
        Contains(attrString, Literal("A"))).foreach { cond =>
      Seq(And(IsNull(attrString), cond), And(cond, IsNull(attrString))).foreach { condition =>
        validateEstimatedStats(
          Filter(condition, childStatsTestPlan(Seq(attrString), tableRowCount = 10L,
            attributeMap = AttributeMap(Seq(attrString -> colStatNullableString)))),
          Nil,
          expectedRowCount = 0)
      }
    }
  }

  test("cstring IS NOT NULL AND startsWith / endsWith / contains counts the nulls once") {
    // InferFiltersFromConstraints adds IsNotNull to a null-intolerant predicate, so this is the
    // condition an optimized plan has. Both conjuncts are bounded by the non-null fraction (0.5),
    // and whichever comes first sets nullCount to 0, so the bound is not applied a second time:
    // 5 rows, not 0.5 * 0.5 * 10 rounded up to 3.
    val colStatNullableString = colStatString.copy(nullCount = Some(5))
    Seq(StartsWith(attrString, Literal("A")), EndsWith(attrString, Literal("A")),
        Contains(attrString, Literal("A"))).foreach { cond =>
      Seq(And(IsNotNull(attrString), cond), And(cond, IsNotNull(attrString))).foreach {
        condition =>
          validateEstimatedStats(
            Filter(condition, childStatsTestPlan(Seq(attrString), tableRowCount = 10L,
              attributeMap = AttributeMap(Seq(attrString -> colStatNullableString)))),
            Seq(attrString -> colStatString.copy(distinctCount = Some(5))),
            expectedRowCount = 5)
      }
    }
  }

  test("string predicates are estimated only under binary-equality collations") {
    // CHAR/VARCHAR use binary equality, so the maxLen bound applies to an operand typed like the
    // column (as LikeSimplification creates it).
    Seq(attrChar -> colStatChar, attrVarchar -> colStatVarchar).foreach { case (attr, colStat) =>
      validateEstimatedStats(
        Filter(StartsWith(attr, Literal.create("abc", attr.dataType)),
          childStatsTestPlan(Seq(attr), 10L)),
        Nil,
        expectedRowCount = 0)
    }
    // Under other collations a value can match a longer operand (e.g. RTRIM ignores the operand's
    // trailing spaces, and case mapping can change the length), so these fall back even when the
    // operand is longer than maxLen.
    Seq("UTF8_LCASE", "UTF8_BINARY_RTRIM", "UNICODE_CI").foreach { collation =>
      val attr = AttributeReference("cstring_collated", StringType(collation))()
      validateEstimatedStats(
        Filter(StartsWith(attr, Literal.create("A  ", attr.dataType)),
          childStatsTestPlan(Seq(attr), tableRowCount = 10L,
            attributeMap = AttributeMap(Seq(attr -> colStatString)))),
        Seq(attr -> colStatString),
        expectedRowCount = 10)
    }
  }

  test("SPARK-59273: CHAR/VARCHAR equality, IN, and range fall back like STRING") {
    Seq(attrChar -> colStatChar, attrVarchar -> colStatVarchar).foreach {
      case (attr, colStat) =>
        validateEstimatedStats(
          Filter(EqualTo(attr, Literal("A2")), childStatsTestPlan(Seq(attr), 10L)),
          Seq(attr -> colStat.copy(distinctCount = Some(1), nullCount = Some(0))),
          expectedRowCount = 1)
        validateEstimatedStats(
          Filter(InSet(attr, Set("A0")), childStatsTestPlan(Seq(attr), 10L)),
          Seq(attr -> colStat.copy(distinctCount = Some(1), nullCount = Some(0))),
          expectedRowCount = 1)
        validateEstimatedStats(
          Filter(LessThan(attr, Literal("A2")), childStatsTestPlan(Seq(attr), 10L)),
          Seq(attr -> colStat),
          expectedRowCount = 10)
    }
    validateEstimatedStats(
      Filter(GreaterThan(attrChar, attrVarchar),
        childStatsTestPlan(Seq(attrChar, attrVarchar), 10L)),
      Seq(attrChar -> colStatChar, attrVarchar -> colStatVarchar),
      expectedRowCount = 10)
  }

  test("cint IN (1, 2, 3, 4, 5)") {
    // This is a corner test case.  We want to test if we can handle the case when the number of
    // valid values in IN clause is greater than the number of distinct values for a given column.
    // For example, column has only 2 distinct values 1 and 6.
    // The predicate is: column IN (1, 2, 3, 4, 5).
    val cornerChildColStatInt = ColumnStat(distinctCount = Some(2),
      min = Some(1), max = Some(6),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))
    val cornerChildStatsTestplan = StatsTestPlan(
      outputList = Seq(attrInt),
      rowCount = 2L,
      attributeStats = AttributeMap(Seq(attrInt -> cornerChildColStatInt))
    )
    validateEstimatedStats(
      Filter(InSet(attrInt, Set(1, 2, 3, 4, 5)), cornerChildStatsTestplan),
      Seq(attrInt -> ColumnStat(distinctCount = Some(2), min = Some(1), max = Some(5),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 2)
  }

  // This is a limitation test. We should remove it after the limitation is removed.
  test("don't estimate IsNull or IsNotNull if the child is a non-leaf node") {
    val attrIntLargerRange = AttributeReference("c1", IntegerType)()
    val colStatIntLargerRange = ColumnStat(distinctCount = Some(20),
      min = Some(1), max = Some(20),
      nullCount = Some(10), avgLen = Some(4), maxLen = Some(4))
    val smallerTable = childStatsTestPlan(Seq(attrInt), 10L)
    val largerTable = StatsTestPlan(
      outputList = Seq(attrIntLargerRange),
      rowCount = 30,
      attributeStats = AttributeMap(Seq(attrIntLargerRange -> colStatIntLargerRange)))
    val nonLeafChild = Join(largerTable, smallerTable, LeftOuter,
      Some(EqualTo(attrIntLargerRange, attrInt)), JoinHint.NONE)

    Seq(IsNull(attrIntLargerRange), IsNotNull(attrIntLargerRange)).foreach { predicate =>
      validateEstimatedStats(
        Filter(predicate, nonLeafChild),
        // column stats don't change
        Seq(attrInt -> colStatInt, attrIntLargerRange -> colStatIntLargerRange),
        expectedRowCount = 30)
    }
  }

  // Same limitation as above: string predicates only use `nullCount` if the child is a leaf node.
  test("don't estimate string predicates from nullCount if the child is a non-leaf node") {
    val colStatNullableString = colStatString.copy(distinctCount = Some(2), nullCount = Some(5))
    val leafChild = StatsTestPlan(
      outputList = Seq(attrInt, attrString),
      rowCount = 10,
      attributeStats = AttributeMap(Seq(attrInt -> colStatInt,
        attrString -> colStatNullableString)))
    // An Aggregate keeps its child's nullCount (5) while its row count drops to the number of
    // groups (2 distinct values plus null = 3), so nullCount exceeds the row count.
    val aggregate = Aggregate(Seq(attrString), Seq(attrString), leafChild)
    val leftOuterJoin = Join(leafChild, childStatsTestPlan(Seq(attrInt2), 10L), LeftOuter,
      Some(EqualTo(attrInt, attrInt2)), JoinHint.NONE)

    Seq(aggregate, leftOuterJoin).foreach { nonLeafChild =>
      val nonLeafChildStats = nonLeafChild.stats
      Seq(StartsWith(attrString, Literal("A")), EndsWith(attrString, Literal("A")),
          Contains(attrString, Literal("A"))).foreach { predicate =>
        validateEstimatedStats(
          Filter(predicate, nonLeafChild),
          // column stats don't change
          nonLeafChildStats.attributeStats.toSeq,
          expectedRowCount = nonLeafChildStats.rowCount.get.toInt)
      }
      // The maxLen bound does not depend on nullCount, so it still applies.
      validateEstimatedStats(
        Filter(StartsWith(attrString, Literal("abc")), nonLeafChild),
        Nil,
        expectedRowCount = 0)
    }
  }

  test("cint = cint2") {
    // partial overlap case
    validateEstimatedStats(
      Filter(EqualTo(attrInt, attrInt2), childStatsTestPlan(Seq(attrInt, attrInt2), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(4), min = Some(7), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        attrInt2 -> ColumnStat(distinctCount = Some(4), min = Some(7), max = Some(10),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 4)
  }

  test("cint > cint2") {
    // partial overlap case
    validateEstimatedStats(
      Filter(GreaterThan(attrInt, attrInt2), childStatsTestPlan(Seq(attrInt, attrInt2), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(4), min = Some(7), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        attrInt2 -> ColumnStat(distinctCount = Some(4), min = Some(7), max = Some(10),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 4)
  }

  test("cint < cint2") {
    // partial overlap case
    validateEstimatedStats(
      Filter(LessThan(attrInt, attrInt2), childStatsTestPlan(Seq(attrInt, attrInt2), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(4), min = Some(1), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        attrInt2 -> ColumnStat(distinctCount = Some(4), min = Some(7), max = Some(16),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 4)
  }

  test("cint = cint4") {
    // complete overlap case
    validateEstimatedStats(
      Filter(EqualTo(attrInt, attrInt4), childStatsTestPlan(Seq(attrInt, attrInt4), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(10), min = Some(1), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        attrInt4 -> ColumnStat(distinctCount = Some(10), min = Some(1), max = Some(10),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 10)
  }

  test("cint < cint4") {
    // partial overlap case
    validateEstimatedStats(
      Filter(LessThan(attrInt, attrInt4), childStatsTestPlan(Seq(attrInt, attrInt4), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(4), min = Some(1), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        attrInt4 -> ColumnStat(distinctCount = Some(4), min = Some(1), max = Some(10),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 4)
  }

  test("cint = cint3") {
    // no records qualify due to no overlap
    validateEstimatedStats(
      Filter(EqualTo(attrInt, attrInt3), childStatsTestPlan(Seq(attrInt, attrInt3), 10L)),
      Nil, // set to empty
      expectedRowCount = 0)
  }

  test("cint < cint3") {
    // all table records qualify.
    validateEstimatedStats(
      Filter(LessThan(attrInt, attrInt3), childStatsTestPlan(Seq(attrInt, attrInt3), 10L)),
      Seq(attrInt -> ColumnStat(distinctCount = Some(10), min = Some(1), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        attrInt3 -> ColumnStat(distinctCount = Some(10), min = Some(30), max = Some(39),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))),
      expectedRowCount = 10)
  }

  test("cint > cint3") {
    // no records qualify due to no overlap
    validateEstimatedStats(
      Filter(GreaterThan(attrInt, attrInt3), childStatsTestPlan(Seq(attrInt, attrInt3), 10L)),
      Nil, // set to empty
      expectedRowCount = 0)
  }

  test("update ndv for columns based on overall selectivity") {
    // filter condition: cint > 3 AND cint4 <= 6
    val condition = And(GreaterThan(attrInt, Literal(3)), LessThanOrEqual(attrInt4, Literal(6)))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrInt, attrInt4, attrString), 10L)),
      Seq(
        attrInt -> ColumnStat(distinctCount = Some(5), min = Some(3), max = Some(10),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        attrInt4 -> ColumnStat(distinctCount = Some(5), min = Some(1), max = Some(6),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        attrString -> colStatString.copy(distinctCount = Some(5))),
      expectedRowCount = 5)
  }

  // The following test cases have histogram information collected for the test column with
  // an even distribution
  test("Not(cintHgm < 3 AND null)") {
    val condition = Not(And(LessThan(attrIntHgm, Literal(3)), Literal(null, IntegerType)))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrIntHgm), 10L)),
      Seq(attrIntHgm -> colStatIntHgm.copy(distinctCount = Some(7))),
      expectedRowCount = 7)
  }

  test("cintHgm = 5") {
    validateEstimatedStats(
      Filter(EqualTo(attrIntHgm, Literal(5)), childStatsTestPlan(Seq(attrIntHgm), 10L)),
      Seq(attrIntHgm -> ColumnStat(distinctCount = Some(1), min = Some(5), max = Some(5),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmInt))),
      expectedRowCount = 1)
  }

  test("cintHgm = 0") {
    // This is an out-of-range case since 0 is outside the range [min, max]
    validateEstimatedStats(
      Filter(EqualTo(attrIntHgm, Literal(0)), childStatsTestPlan(Seq(attrIntHgm), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cintHgm < 3") {
    validateEstimatedStats(
      Filter(LessThan(attrIntHgm, Literal(3)), childStatsTestPlan(Seq(attrIntHgm), 10L)),
      Seq(attrIntHgm -> ColumnStat(distinctCount = Some(3), min = Some(1), max = Some(3),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmInt))),
      expectedRowCount = 3)
  }

  test("cintHgm < 0") {
    // This is a corner case since literal 0 is smaller than min.
    validateEstimatedStats(
      Filter(LessThan(attrIntHgm, Literal(0)), childStatsTestPlan(Seq(attrIntHgm), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cintHgm <= 3") {
    validateEstimatedStats(
      Filter(LessThanOrEqual(attrIntHgm, Literal(3)), childStatsTestPlan(Seq(attrIntHgm), 10L)),
      Seq(attrIntHgm -> ColumnStat(distinctCount = Some(3), min = Some(1), max = Some(3),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmInt))),
      expectedRowCount = 3)
  }

  test("cintHgm > 6") {
    validateEstimatedStats(
      Filter(GreaterThan(attrIntHgm, Literal(6)), childStatsTestPlan(Seq(attrIntHgm), 10L)),
      Seq(attrIntHgm -> ColumnStat(distinctCount = Some(4), min = Some(6), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmInt))),
      expectedRowCount = 4)
  }

  test("cintHgm > 10") {
    // This is a corner case since max value is 10.
    validateEstimatedStats(
      Filter(GreaterThan(attrIntHgm, Literal(10)), childStatsTestPlan(Seq(attrIntHgm), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cintHgm >= 6") {
    validateEstimatedStats(
      Filter(GreaterThanOrEqual(attrIntHgm, Literal(6)), childStatsTestPlan(Seq(attrIntHgm), 10L)),
      Seq(attrIntHgm -> ColumnStat(distinctCount = Some(5), min = Some(6), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmInt))),
      expectedRowCount = 5)
  }

  test("cintHgm > 3 AND cintHgm <= 6") {
    val condition = And(GreaterThan(attrIntHgm,
      Literal(3)), LessThanOrEqual(attrIntHgm, Literal(6)))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrIntHgm), 10L)),
      Seq(attrIntHgm -> ColumnStat(distinctCount = Some(4), min = Some(3), max = Some(6),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmInt))),
      expectedRowCount = 4)
  }

  test("cintHgm = 3 OR cintHgm = 6") {
    val condition = Or(EqualTo(attrIntHgm, Literal(3)), EqualTo(attrIntHgm, Literal(6)))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrIntHgm), 10L)),
      Seq(attrIntHgm -> colStatIntHgm.copy(distinctCount = Some(3))),
      expectedRowCount = 3)
  }

  // The following test cases have histogram information collected for the test column with
  // a skewed distribution.
  test("Not(cintSkewHgm < 3 AND null)") {
    val condition = Not(And(LessThan(attrIntSkewHgm, Literal(3)), Literal(null, IntegerType)))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrIntSkewHgm), 10L)),
      Seq(attrIntSkewHgm -> colStatIntSkewHgm.copy(distinctCount = Some(5))),
      expectedRowCount = 9)
  }

  test("cintSkewHgm = 5") {
    validateEstimatedStats(
      Filter(EqualTo(attrIntSkewHgm, Literal(5)), childStatsTestPlan(Seq(attrIntSkewHgm), 10L)),
      Seq(attrIntSkewHgm -> ColumnStat(distinctCount = Some(1), min = Some(5), max = Some(5),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmIntSkew))),
      expectedRowCount = 4)
  }

  test("cintSkewHgm = 0") {
    // This is an out-of-range case since 0 is outside the range [min, max]
    validateEstimatedStats(
      Filter(EqualTo(attrIntSkewHgm, Literal(0)), childStatsTestPlan(Seq(attrIntSkewHgm), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cintSkewHgm < 3") {
    validateEstimatedStats(
      Filter(LessThan(attrIntSkewHgm, Literal(3)), childStatsTestPlan(Seq(attrIntSkewHgm), 10L)),
      Seq(attrIntSkewHgm -> ColumnStat(distinctCount = Some(1), min = Some(1), max = Some(3),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmIntSkew))),
      expectedRowCount = 2)
  }

  test("cintSkewHgm < 0") {
    // This is a corner case since literal 0 is smaller than min.
    validateEstimatedStats(
      Filter(LessThan(attrIntSkewHgm, Literal(0)), childStatsTestPlan(Seq(attrIntSkewHgm), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cintSkewHgm <= 3") {
    validateEstimatedStats(
      Filter(LessThanOrEqual(attrIntSkewHgm, Literal(3)),
        childStatsTestPlan(Seq(attrIntSkewHgm), 10L)),
      Seq(attrIntSkewHgm -> ColumnStat(distinctCount = Some(1), min = Some(1), max = Some(3),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmIntSkew))),
      expectedRowCount = 2)
  }

  test("cintSkewHgm > 6") {
    validateEstimatedStats(
      Filter(GreaterThan(attrIntSkewHgm, Literal(6)), childStatsTestPlan(Seq(attrIntSkewHgm), 10L)),
      Seq(attrIntSkewHgm -> ColumnStat(distinctCount = Some(1), min = Some(6), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmIntSkew))),
      expectedRowCount = 2)
  }

  test("cintSkewHgm > 10") {
    // This is a corner case since max value is 10.
    validateEstimatedStats(
      Filter(GreaterThan(attrIntSkewHgm, Literal(10)),
        childStatsTestPlan(Seq(attrIntSkewHgm), 10L)),
      Nil,
      expectedRowCount = 0)
  }

  test("cintSkewHgm >= 6") {
    validateEstimatedStats(
      Filter(GreaterThanOrEqual(attrIntSkewHgm, Literal(6)),
        childStatsTestPlan(Seq(attrIntSkewHgm), 10L)),
      Seq(attrIntSkewHgm -> ColumnStat(distinctCount = Some(2), min = Some(6), max = Some(10),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmIntSkew))),
      expectedRowCount = 3)
  }

  test("cintSkewHgm > 3 AND cintSkewHgm <= 6") {
    val condition = And(GreaterThan(attrIntSkewHgm,
      Literal(3)), LessThanOrEqual(attrIntSkewHgm, Literal(6)))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrIntSkewHgm), 10L)),
      Seq(attrIntSkewHgm -> ColumnStat(distinctCount = Some(4), min = Some(3), max = Some(6),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4), histogram = Some(hgmIntSkew))),
      expectedRowCount = 8)
  }

  test("cintSkewHgm = 3 OR cintSkewHgm = 6") {
    val condition = Or(EqualTo(attrIntSkewHgm, Literal(3)), EqualTo(attrIntSkewHgm, Literal(6)))
    validateEstimatedStats(
      Filter(condition, childStatsTestPlan(Seq(attrIntSkewHgm), 10L)),
      Seq(attrIntSkewHgm -> colStatIntSkewHgm.copy(distinctCount = Some(2))),
      expectedRowCount = 3)
  }

  test("SPARK-36079: Null count should be no higher than row count after filter") {
    val colStatNullableString = colStatString.copy(nullCount = Some(10))
    val condition = Filter(EqualTo(attrBool, Literal(true)),
      childStatsTestPlan(Seq(attrBool, attrString), tableRowCount = 10L,
        attributeMap = AttributeMap(Seq(
          attrBool -> colStatBool, attrString -> colStatNullableString))))
    validateEstimatedStats(
      condition,
      Seq(attrBool -> colStatBool.copy(distinctCount = Some(1), min = Some(true)),
        attrString -> colStatNullableString.copy(distinctCount = Some(5), nullCount = Some(5))),
      expectedRowCount = 5)
  }

  test("SPARK-36079: Null count higher than row count") {
    val colStatNullableString = colStatString.copy(nullCount = Some(15))
    val condition = Filter(IsNotNull(attrString),
      childStatsTestPlan(Seq(attrString), tableRowCount = 10L,
        attributeMap = AttributeMap(Seq(attrString -> colStatNullableString))))
    validateEstimatedStats(
      condition,
      Seq(attrString -> colStatNullableString),
      expectedRowCount = 0)
  }

  test("SPARK-36079: Bound selectivity >= 0") {
    val colStatNullableString = colStatString.copy(nullCount = Some(-1))
    val condition = Filter(IsNotNull(attrString),
      childStatsTestPlan(Seq(attrString), tableRowCount = 10L,
        attributeMap = AttributeMap(Seq(attrString -> colStatNullableString))))
    validateEstimatedStats(
      condition,
      Seq(attrString -> colStatString),
      expectedRowCount = 10)
  }

  test("SPARK-60810: predicates on a read-side padded CHAR column use the column's stats") {
    val padded = CharVarcharUtils.addPaddingForScan(
      charAttr("cstring", 2).withExprId(attrString.exprId))
    assert(padded match {
      case CharVarcharUtils.ReadSidePadding(a: Attribute, _) => a.exprId == attrString.exprId
      case _ => false
    }, s"expected read-side padding over cstring, got $padded")
    val child = childStatsTestPlan(Seq(attrString), tableRowCount = 10L)
    // colStatString has 10 distinct values and no nulls over 10 rows.
    Seq(
      EqualTo(padded, Literal("A0")) -> 1,
      EqualTo(Literal("A0"), padded) -> 1,
      In(padded, Seq(Literal("A0"), Literal("A1"))) -> 2,
      InSet(padded, Set(UTF8String.fromString("A0"), UTF8String.fromString("A1"))) -> 2,
      IsNull(padded) -> 0).foreach { case (condition, expectedRows) =>
      val filter = Filter(condition, child)
      assert(filter.stats.rowCount.contains(BigInt(expectedRows)), condition)
    }
    // With no nulls IS NOT NULL keeps every row, which an unsupported predicate does too, so
    // use a child with nulls. The update lands on the column's own stat (in a plan, the padding
    // Project above passes it on): nullCount becomes 0, where scaling alone would give 3.
    val childWithNulls = childStatsTestPlan(Seq(attrString), tableRowCount = 10L,
      attributeMap = AttributeMap(Seq(attrString -> colStatString.copy(nullCount = Some(4)))))
    validateEstimatedStats(
      Filter(IsNotNull(padded), childWithNulls),
      Seq(attrString -> colStatString.copy(distinctCount = Some(6), nullCount = Some(0))),
      expectedRowCount = 6)
    // Under Not the predicate is estimated without update; the output stat is only scaled to
    // the 9 remaining rows.
    validateEstimatedStats(
      Filter(Not(EqualTo(padded, Literal("A0"))), child),
      Seq(attrString -> colStatString.copy(distinctCount = Some(9))),
      expectedRowCount = 9)
  }

  test("SPARK-60830: predicates on a CHAR/VARCHAR column read as a first-class type") {
    // colStatString has 10 distinct values and no nulls over 10 rows.
    val child = childStatsTestPlan(Seq(attrString), tableRowCount = 10L)
    val childWithNulls = childStatsTestPlan(Seq(attrString), tableRowCount = 10L,
      attributeMap = AttributeMap(Seq(attrString -> colStatString.copy(nullCount = Some(4)))))
    val reads = for {
      column <- Seq(charAttr("cstring", 2), varcharAttr("cstring", 2))
      standardSemantics <- Seq(true, false)
    } yield firstClassRead(column.withExprId(attrString.exprId), standardSemantics)
    reads.foreach { read =>
      assert(Seq(CharType(2), VarcharType(2)).contains(read.dataType) &&
        read.references.toSeq.map(_.exprId) == Seq(attrString.exprId), read)
      // A comparison with a STRING casts the column to it.
      val cast = Cast(read, StringType)
      Seq(
        EqualTo(cast, Literal("A0")) -> 1,
        EqualTo(Literal("A0"), cast) -> 1,
        EqualNullSafe(cast, Literal("A0")) -> 1,
        In(cast, Seq(Literal("A0"), Literal("A1"))) -> 2,
        InSet(cast, Set(UTF8String.fromString("A0"), UTF8String.fromString("A1"))) -> 2,
        IsNull(read) -> 0,
        Not(EqualTo(cast, Literal("A0"))) -> 9,
        // Casts to another collation or to a length-checked type can change what matches.
        EqualTo(Cast(read, StringType("UTF8_LCASE")), Literal("A0")) -> 10,
        EqualTo(Cast(read, VarcharType(1)), Literal("A")) -> 10).foreach {
        case (condition, expectedRows) =>
          assert(Filter(condition, child).stats.rowCount.contains(BigInt(expectedRows)), condition)
      }
      // The update lands on the column's own stat, as for the read-side padding.
      validateEstimatedStats(
        Filter(IsNotNull(read), childWithNulls),
        Seq(attrString -> colStatString.copy(distinctCount = Some(6), nullCount = Some(0))),
        expectedRowCount = 6)
    }
    // A method of the same name on another class is not a read-side check.
    val otherClass = StaticInvoke(classOf[String], StringType,
      CharVarcharUtils.CHAR_TYPE_READ_SIDE_CHECK, attrString :: Literal(2) :: Nil)
    assert(Filter(EqualTo(otherClass, Literal("A0")), child).stats.rowCount
      .contains(BigInt(10)))
    // A cast of a column of another type to STRING is not stripped, so all 10 rows are kept.
    val intChild = childStatsTestPlan(Seq(attrInt), tableRowCount = 10L)
    assert(Filter(EqualTo(Cast(attrInt, StringType), Literal("1")), intChild).stats.rowCount
      .contains(BigInt(10)))
  }

  test("string predicates on a padded CHAR read use at least the CHAR length as maxLen") {
    // colStatString describes values of at most 2 characters, as statistics collected without the
    // read-side padding, or reported by a connector, can for a CHAR(5) column. A read pads the
    // values to 5 characters, so an operand of up to 5 characters can match: 'A0   ' starts with
    // 'A0 '. colStatString has no nulls over 10 rows, so the bound is then every row.
    val child = childStatsTestPlan(Seq(attrString), tableRowCount = 10L)
    val charColumn = charAttr("cstring", 5).withExprId(attrString.exprId)
    val paddedReads = Seq(
      CharVarcharUtils.addPaddingForScan(charColumn),
      firstClassRead(charColumn, standardSemantics = false),
      firstClassRead(charColumn, standardSemantics = true))
    paddedReads.foreach { read =>
      assert(read match {
        case CharVarcharUtils.ReadSidePaddingOrCheck(_: Attribute, 5, true) => true
        case _ => false
      }, s"expected a read padding cstring to 5 characters, got $read")
    }
    // A comparison with a STRING casts a first-class CHAR read to it.
    paddedReads.flatMap(read => Seq(read, Cast(read, StringType))).foreach { read =>
      Seq(
        StartsWith(read, Literal("A0 ")) -> 10,
        EndsWith(read, Literal("   ")) -> 10,
        Contains(read, Literal("0  ")) -> 10,
        StartsWith(read, Literal("A0   ")) -> 10,
        // The padded values are no longer than 5 characters either.
        StartsWith(read, Literal("A0    ")) -> 0).foreach { case (condition, expectedRows) =>
        assert(Filter(condition, child).stats.rowCount.contains(BigInt(expectedRows)), condition)
      }
    }
    // The VARCHAR check never makes a value longer, and a VARCHAR column is otherwise read as it
    // is, so no value is longer than maxLen.
    val varcharColumn = varcharAttr("cstring", 5).withExprId(attrString.exprId)
    Seq(true, false).map(firstClassRead(varcharColumn, _)).foreach { read =>
      assert(Filter(StartsWith(read, Literal("A0 ")), child).stats.rowCount.contains(BigInt(0)),
        read)
    }
  }

  test("SPARK-60810: equality on a string or binary column with a reported histogram") {
    // DSv2 connectors can report a histogram for any type. Only numeric-like types have
    // equi-height histograms, so string and binary columns fall back to their distinct count.
    val histogram = Histogram(height = 1, Array(HistogramBin(lo = 0, hi = 10, ndv = 10)))
    val stat = colStatString.copy(min = Some(UTF8String.fromString("A0")),
      max = Some(UTF8String.fromString("A9")), histogram = Some(histogram))
    val child = childStatsTestPlan(Seq(attrString), tableRowCount = 10L,
      attributeMap = AttributeMap(Seq(attrString -> stat)))
    validateEstimatedStats(
      Filter(EqualTo(attrString, Literal("A0")), child),
      Seq(attrString -> stat.copy(distinctCount = Some(1))),
      expectedRowCount = 1)

    val attrBinary = AttributeReference("cbinary", BinaryType)()
    val binaryStat = ColumnStat(distinctCount = Some(10), min = Some(Array[Byte](0)),
      max = Some(Array[Byte](9)), nullCount = Some(0), avgLen = Some(1), maxLen = Some(1),
      histogram = Some(histogram))
    val binaryChild = StatsTestPlan(
      outputList = Seq(attrBinary),
      rowCount = 10,
      attributeStats = AttributeMap(Seq(attrBinary -> binaryStat)))
    assert(Filter(EqualTo(attrBinary, Literal(Array[Byte](1))), binaryChild).stats.rowCount
      .contains(BigInt(1)))
  }

  test("SPARK-61724: predicates on datetime and ANSI interval columns with min/max") {
    // The Long or Int values of the first four types are estimated like cint (1 to 10) and
    // cint2 (7 to 16). Nanosecond timestamps cannot be converted to Double, so their min/max
    // give no range: comparisons are not estimated, and equality and IN use the distinct count.
    def nanos(micros: Int): Any = new TimestampNanosVal(micros, 1.toShort)
    Seq[(DataType, Int => Any, Seq[Int])](
      (TimestampNTZType, _.toLong, Seq(1, 3, 1, 4)),
      (TimeType(), _.toLong, Seq(1, 3, 1, 4)),
      (YearMonthIntervalType(), identity, Seq(1, 3, 1, 4)),
      (DayTimeIntervalType(), _.toLong, Seq(1, 3, 1, 4)),
      (TimestampNTZNanosType(9), nanos, Seq(1, 10, 2, 10))).foreach { case (dt, value, rows) =>
      val (col, col2) = (AttributeReference("c", dt)(), AttributeReference("c2", dt)())
      val child = StatsTestPlan(Seq(col, col2), rowCount = 10, AttributeMap(Seq(
        col -> colStatInt.copy(min = Some(value(1)), max = Some(value(10))),
        col2 -> colStatInt2.copy(min = Some(value(7)), max = Some(value(16))))))
      Seq(
        EqualTo(col, Literal(value(3), dt)),
        LessThan(col, Literal(value(3), dt)),
        In(col, Seq(Literal(value(3), dt), Literal(value(20), dt))),
        LessThan(col, col2)).zip(rows).foreach { case (condition, expectedRows) =>
        assert(Filter(condition, child).stats.rowCount.contains(BigInt(expectedRows)),
          s"$dt: $condition")
      }
    }
  }

  test("ColumnStatsMap tests") {
    val attrNoDistinct = AttributeReference("att_without_distinct", IntegerType)()
    val attrNoCount = AttributeReference("att_without_count", BooleanType)()
    val attrNoMinMax = AttributeReference("att_without_min_max", DateType)()
    val colStatNoDistinct = ColumnStat(distinctCount = None, min = Some(1), max = Some(10),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))
    val colStatNoCount = ColumnStat(distinctCount = Some(2), min = Some(false), max = Some(true),
      nullCount = None, avgLen = Some(1), maxLen = Some(1))
    val colStatNoMinMax = ColumnStat(distinctCount = Some(1), min = None, max = None,
      nullCount = Some(1), avgLen = None, maxLen = None)
    val columnStatsMap = ColumnStatsMap(AttributeMap(Seq(
      attrNoDistinct -> colStatNoDistinct,
      attrNoCount -> colStatNoCount,
      attrNoMinMax -> colStatNoMinMax
    )))
    assert(!columnStatsMap.hasDistinctCount(attrNoDistinct))
    assert(columnStatsMap.hasDistinctCount(attrNoCount))
    assert(columnStatsMap.hasDistinctCount(attrNoMinMax))
    assert(!columnStatsMap.hasCountStats(attrNoDistinct))
    assert(!columnStatsMap.hasCountStats(attrNoCount))
    assert(columnStatsMap.hasCountStats(attrNoMinMax))
    assert(columnStatsMap.hasMinMaxStats(attrNoDistinct))
    assert(columnStatsMap.hasMinMaxStats(attrNoCount))
    assert(!columnStatsMap.hasMinMaxStats(attrNoMinMax))
  }

  private def childStatsTestPlan(
      outList: Seq[Attribute],
      tableRowCount: BigInt,
      attributeMap: AttributeMap[ColumnStat] = attributeMap): StatsTestPlan = {
    StatsTestPlan(
      outputList = outList,
      rowCount = tableRowCount,
      attributeStats = AttributeMap(outList.map(a => a -> attributeMap(a))))
  }

  private def validateEstimatedStats(
      filterNode: Filter,
      expectedColStats: Seq[(Attribute, ColumnStat)],
      expectedRowCount: Int): Unit = {

    // If the filter has a binary operator (including those nested inside AND/OR/NOT), swap the
    // sides of the attribute and the literal, reverse the operator, and then check again.
    val swappedFilter = filterNode transformExpressionsDown {
      case EqualTo(attr: Attribute, l: Literal) =>
        EqualTo(l, attr)

      case LessThan(attr: Attribute, l: Literal) =>
        GreaterThan(l, attr)
      case LessThanOrEqual(attr: Attribute, l: Literal) =>
        GreaterThanOrEqual(l, attr)

      case GreaterThan(attr: Attribute, l: Literal) =>
        LessThan(l, attr)
      case GreaterThanOrEqual(attr: Attribute, l: Literal) =>
        LessThanOrEqual(l, attr)
    }

    val testFilters = if (swappedFilter != filterNode) {
      Seq(swappedFilter, filterNode)
    } else {
      Seq(filterNode)
    }

    testFilters.foreach { filter =>
      val expectedAttributeMap = AttributeMap(expectedColStats)
      val expectedStats = Statistics(
        sizeInBytes = getOutputSize(filter.output, expectedRowCount, expectedAttributeMap),
        rowCount = Some(expectedRowCount),
        attributeStats = expectedAttributeMap)

      val filterStats = filter.stats
      assert(filterStats.sizeInBytes == expectedStats.sizeInBytes)
      assert(filterStats.rowCount == expectedStats.rowCount)
      val rowCountValue = filterStats.rowCount.getOrElse(0)
      // check the output column stats if the row count is > 0.
      // When row count is 0, the output is set to empty.
      if (rowCountValue != 0) {
        // Need to check attributeStats one by one because we may have multiple output columns.
        // Due to update operation, the output columns may be in different order.
        assert(expectedColStats.size == filterStats.attributeStats.size)
        expectedColStats.foreach { kv =>
          val filterColumnStat = filterStats.attributeStats.get(kv._1).get
          assert(filterColumnStat == kv._2)
        }
      }
    }
  }

}
