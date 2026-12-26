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

import java.sql.{Date, Timestamp}

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeMap, AttributeReference, Cast, Expression, Literal, StringRPad}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, DateTimeUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._


class ProjectEstimationSuite extends StatsEstimationTestBase {

  test("project with alias") {
    val (ar1, colStat1) = (attr("key1"), ColumnStat(distinctCount = Some(2), min = Some(1),
      max = Some(2), nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))
    val (ar2, colStat2) = (attr("key2"), ColumnStat(distinctCount = Some(1), min = Some(10),
      max = Some(10), nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))

    val child = StatsTestPlan(
      outputList = Seq(ar1, ar2),
      rowCount = 2,
      attributeStats = AttributeMap(Seq(ar1 -> colStat1, ar2 -> colStat2)))

    val proj = Project(Seq(ar1, Alias(ar2, "abc")()), child)
    val expectedColStats = Seq("key1" -> colStat1, "abc" -> colStat2)
    val expectedAttrStats = toAttributeMap(expectedColStats, proj)
    val expectedStats = Statistics(
      sizeInBytes = 2 * (8 + 4 + 4),
      rowCount = Some(2),
      attributeStats = expectedAttrStats)
    assert(proj.stats == expectedStats)
  }

  test("project on empty table") {
    val (ar1, colStat1) = (attr("key1"), ColumnStat(distinctCount = Some(0), min = None, max = None,
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))
    val child = StatsTestPlan(
      outputList = Seq(ar1),
      rowCount = 0,
      attributeStats = AttributeMap(Seq(ar1 -> colStat1)))
    checkProjectStats(
      child = child,
      projectAttrMap = child.attributeStats,
      expectedSize = 1,
      expectedRowCount = 0)
  }

  test("test row size estimation") {
    val dec1 = Decimal("1.000000000000000000")
    val dec2 = Decimal("8.000000000000000000")
    val d1 = DateTimeUtils.fromJavaDate(Date.valueOf("2016-05-08"))
    val d2 = DateTimeUtils.fromJavaDate(Date.valueOf("2016-05-09"))
    val t1 = DateTimeUtils.fromJavaTimestamp(Timestamp.valueOf("2016-05-08 00:00:01"))
    val t2 = DateTimeUtils.fromJavaTimestamp(Timestamp.valueOf("2016-05-09 00:00:02"))

    val columnInfo: AttributeMap[ColumnStat] = AttributeMap(Seq(
      AttributeReference("cbool", BooleanType)() -> ColumnStat(distinctCount = Some(2),
        min = Some(false), max = Some(true),
        nullCount = Some(0), avgLen = Some(1), maxLen = Some(1)),
      AttributeReference("cbyte", ByteType)() -> ColumnStat(distinctCount = Some(2),
        min = Some(1), max = Some(2),
        nullCount = Some(0), avgLen = Some(1), maxLen = Some(1)),
      AttributeReference("cshort", ShortType)() -> ColumnStat(distinctCount = Some(2),
        min = Some(1), max = Some(3),
        nullCount = Some(0), avgLen = Some(2), maxLen = Some(2)),
      AttributeReference("cint", IntegerType)() -> ColumnStat(distinctCount = Some(2),
        min = Some(1), max = Some(4),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
      AttributeReference("clong", LongType)() -> ColumnStat(distinctCount = Some(2),
        min = Some(1), max = Some(5),
        nullCount = Some(0), avgLen = Some(8), maxLen = Some(8)),
      AttributeReference("cdouble", DoubleType)() -> ColumnStat(distinctCount = Some(2),
        min = Some(1.0), max = Some(6.0),
        nullCount = Some(0), avgLen = Some(8), maxLen = Some(8)),
      AttributeReference("cfloat", FloatType)() -> ColumnStat(distinctCount = Some(2),
        min = Some(1.0), max = Some(7.0),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
      AttributeReference("cdecimal", DecimalType.SYSTEM_DEFAULT)() -> ColumnStat(
        distinctCount = Some(2), min = Some(dec1), max = Some(dec2),
        nullCount = Some(0), avgLen = Some(16), maxLen = Some(16)),
      AttributeReference("cstring", StringType)() -> ColumnStat(distinctCount = Some(2),
        min = None, max = None, nullCount = Some(0), avgLen = Some(3), maxLen = Some(3)),
      AttributeReference("cbinary", BinaryType)() -> ColumnStat(distinctCount = Some(2),
        min = None, max = None, nullCount = Some(0), avgLen = Some(3), maxLen = Some(3)),
      AttributeReference("cdate", DateType)() -> ColumnStat(distinctCount = Some(2),
        min = Some(d1), max = Some(d2),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
      AttributeReference("ctimestamp", TimestampType)() -> ColumnStat(distinctCount = Some(2),
        min = Some(t1), max = Some(t2),
        nullCount = Some(0), avgLen = Some(8), maxLen = Some(8))
    ))
    val columnSizes: Map[Attribute, Long] = columnInfo.map(kv => (kv._1, getColSize(kv._1, kv._2)))
    val child = StatsTestPlan(
      outputList = columnInfo.keys.toSeq,
      rowCount = 2,
      attributeStats = columnInfo)

    // Row with single column
    columnInfo.keys.foreach { attr =>
      withClue(s"For data type ${attr.dataType}") {
        checkProjectStats(
          child = child,
          projectAttrMap = AttributeMap(attr -> columnInfo(attr) :: Nil),
          expectedSize = 2 * (8 + columnSizes(attr)),
          expectedRowCount = 2)
      }
    }

    // Row with multiple columns
    checkProjectStats(
      child = child,
      projectAttrMap = columnInfo,
      expectedSize = 2 * (8 + columnSizes.values.sum),
      expectedRowCount = 2)
  }

  test("SPARK-39989: Support estimate column statistics if it is foldable expression") {
    val (ar1, colStat1) = (attr("key1"), ColumnStat(distinctCount = Some(2), min = Some(1),
      max = Some(2), nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))

    val child = StatsTestPlan(
      outputList = Seq(ar1),
      rowCount = 2,
      attributeStats = AttributeMap(Seq(ar1 -> colStat1)))

    // nullable expression
    val proj1 = Project(Seq(ar1, Alias(Literal(null, IntegerType), "v")()), child)
    val expectedColStats1 = Seq(
      "key1" -> colStat1,
      "v" -> ColumnStat(Some(0), None, None, Some(2), Some(4), Some(4), None, 2))
    val expectedStats1 = Statistics(
      sizeInBytes = 2 * (8 + 4 + 4),
      rowCount = Some(2),
      attributeStats = toAttributeMap(expectedColStats1, proj1))
    assert(proj1.stats == expectedStats1)

    // non-nullable expression
    val proj2 = Project(Seq(ar1, Alias(Literal(10L, LongType), "v")()), child)
    val expectedColStats2 = Seq(
      "key1" -> colStat1,
      "v" -> ColumnStat(Some(1), Some(10L), Some(10L), Some(0), Some(8), Some(8), None, 2))
    val expectedStats2 = Statistics(
      sizeInBytes = 2 * (8 + 4 + 8),
      rowCount = Some(2),
      attributeStats = toAttributeMap(expectedColStats2, proj2))
    assert(proj2.stats == expectedStats2)
  }

  test("SPARK-60810: column stats of a CHAR column survive read-side padding") {
    val c = charAttr("c", 5)
    val colStat = ColumnStat(distinctCount = Some(10), nullCount = Some(0),
      avgLen = Some(5), maxLen = Some(5))
    val child = StatsTestPlan(
      outputList = Seq(c),
      rowCount = 1000,
      attributeStats = AttributeMap(Seq(c -> colStat)))

    val padded = CharVarcharUtils.addPaddingForScan(c)
    assert(padded != c, "expected a read-side padding expression for a CHAR column")
    val proj = Project(Seq(Alias(padded, "c")()), child)
    assert(proj.stats.attributeStats.get(proj.output.head).contains(colStat))

    // Statistics of values shorter than N, e.g. collected with read-side padding off: every
    // non-null padded value has at least N characters.
    val shortStat = colStat.copy(avgLen = Some(3), maxLen = Some(4))
    val shortChild = child.copy(attributeStats = AttributeMap(Seq(c -> shortStat)))
    val shortProj = Project(Seq(Alias(padded, "c")()), shortChild)
    assert(shortProj.stats.attributeStats.get(shortProj.output.head).contains(colStat))
    // The same without a distinct count, e.g. from a connector that reports only lengths.
    val noNdvChild = child.copy(
      attributeStats = AttributeMap(Seq(c -> shortStat.copy(distinctCount = None))))
    val noNdvProj = Project(Seq(Alias(padded, "c")()), noNdvChild)
    assert(noNdvProj.stats.attributeStats.get(noNdvProj.output.head)
      .contains(colStat.copy(distinctCount = None)))
    // Padding leaves longer values as they are, so lengths above N are kept.
    val longStat = colStat.copy(avgLen = Some(7), maxLen = Some(9))
    val longProj = Project(Seq(Alias(padded, "c")()),
      child.copy(attributeStats = AttributeMap(Seq(c -> longStat))))
    assert(longProj.stats.attributeStats.get(longProj.output.head).contains(longStat))

    // An all-null column has no values to pad; ANALYZE stores the default size of the string
    // type, 20, as its lengths, which a CHAR(30) floor must not raise.
    val wide = charAttr("w", 30)
    val nullStat = ColumnStat(distinctCount = Some(0), nullCount = Some(1000),
      avgLen = Some(20), maxLen = Some(20))
    val nullChild = StatsTestPlan(
      outputList = Seq(wide),
      rowCount = 1000,
      attributeStats = AttributeMap(Seq(wide -> nullStat)))
    val nullProj = Project(Seq(Alias(CharVarcharUtils.addPaddingForScan(wide), "w")()), nullChild)
    assert(nullProj.stats.attributeStats.get(nullProj.output.head).contains(nullStat))
    // An IS NULL filter below the padding Project sets the distinct count to 0 and scales the
    // null count down, so it no longer covers every row the filter returns.
    val isNullStat = ColumnStat(distinctCount = Some(0), nullCount = Some(200),
      avgLen = Some(3), maxLen = Some(4))
    val isNullProj = Project(Seq(Alias(padded, "c")()),
      child.copy(attributeStats = AttributeMap(Seq(c -> isNullStat))))
    assert(isNullProj.stats.attributeStats.get(isNullProj.output.head).contains(isNullStat))
    // A null count covering every row is not a sign of no values: a filter that leaves 1 of
    // 1000 rows scales 999 nulls up to 1, while the column still has a value.
    val scaledStat = ColumnStat(distinctCount = Some(1), nullCount = Some(1),
      avgLen = Some(2), maxLen = Some(2))
    val scaledProj = Project(Seq(Alias(padded, "c")()), child.copy(rowCount = 1,
      attributeStats = AttributeMap(Seq(c -> scaledStat))))
    assert(scaledProj.stats.attributeStats.get(scaledProj.output.head)
      .contains(scaledStat.copy(avgLen = Some(5), maxLen = Some(5))))
  }

  test("SPARK-60830: column stats survive the read-side checks of standard CHAR/VARCHAR") {
    val stat = ColumnStat(distinctCount = Some(10), nullCount = Some(0),
      avgLen = Some(3), maxLen = Some(4))
    val nullStat = ColumnStat(distinctCount = Some(0), nullCount = Some(1000),
      avgLen = Some(20), maxLen = Some(20))
    def checkedStat(column: AttributeReference, columnStat: ColumnStat): Option[ColumnStat] = {
      val child = StatsTestPlan(
        outputList = Seq(column),
        rowCount = 1000,
        attributeStats = AttributeMap(Seq(column -> columnStat)))
      val checked = readSideCheck(column)
      assert(checked != column, s"expected a read-side check for $column")
      val proj = Project(Seq(Alias(checked, column.name)()), child)
      proj.stats.attributeStats.get(proj.output.head)
    }

    // The CHAR check pads shorter values to N characters, as the read-side padding does. An
    // all-null column has no values to pad, so its default lengths of 20 stay under CHAR(30).
    val c = charAttr("c", 5)
    assert(checkedStat(c, stat).contains(stat.copy(avgLen = Some(5), maxLen = Some(5))))
    assert(checkedStat(charAttr("w", 30), nullStat).contains(nullStat))
    // The VARCHAR check never makes a value longer, so its lengths are kept.
    assert(checkedStat(varcharAttr("v", 5), stat).contains(stat))
    // An all-null VARCHAR column keeps its stats too.
    assert(checkedStat(varcharAttr("w", 30), nullStat).contains(nullStat))
  }

  test("SPARK-60830: column stats survive a cast of a CHAR/VARCHAR read to STRING") {
    // E.g. the cast that a union with a STRING column adds to a first-class CHAR or VARCHAR
    // column. Short values, so that a CHAR read raises the lengths to 5.
    val stat = ColumnStat(distinctCount = Some(10), nullCount = Some(0),
      avgLen = Some(3), maxLen = Some(4))
    def aliasStat(child: LogicalPlan, cast: Expression): Option[ColumnStat] = {
      val proj = Project(Seq(Alias(cast, "c")()), child)
      proj.stats.attributeStats.get(proj.output.head)
    }
    for {
      column <- Seq(charAttr("c", 5), varcharAttr("c", 5))
      standardSemantics <- Seq(true, false)
    } {
      val read = firstClassRead(column, standardSemantics)
      val child = StatsTestPlan(Seq(column), 1000, AttributeMap(Seq(column -> stat)))
      val expected = if (read.dataType == CharType(5)) {
        stat.copy(avgLen = Some(5), maxLen = Some(5))
      } else {
        stat
      }
      assert(aliasStat(child, Cast(read, StringType)).contains(expected), read)
      // Casts to a length-checked type or to another collation are not stripped.
      assert(aliasStat(child, Cast(read, VarcharType(2))).isEmpty, read)
      assert(aliasStat(child, Cast(read, StringType("UTF8_LCASE"))).isEmpty, read)
    }
    // Nor is a cast of a column of another type.
    val i = attr("i")
    val intChild = StatsTestPlan(Seq(i), 1000, AttributeMap(Seq(i -> ColumnStat(
      distinctCount = Some(10), min = Some(1), max = Some(10), nullCount = Some(0),
      avgLen = Some(4), maxLen = Some(4)))))
    assert(aliasStat(intChild, Cast(i, StringType)).isEmpty)
  }

  test("SPARK-61871: column stats survive the padding and widening of CHAR/VARCHAR values") {
    // E.g. a union of VARCHAR columns of different lengths, or a user-written rpad. Short values,
    // so that the padding raises the lengths.
    val stat = ColumnStat(distinctCount = Some(10), nullCount = Some(0),
      avgLen = Some(3), maxLen = Some(4))
    val nullStat = ColumnStat(distinctCount = Some(0), nullCount = Some(1000),
      avgLen = Some(20), maxLen = Some(20))
    def aliasStat(column: AttributeReference, columnStat: ColumnStat)(
        e: Expression): Option[ColumnStat] = {
      val child = StatsTestPlan(Seq(column), 1000, AttributeMap(Seq(column -> columnStat)))
      val proj = Project(Seq(Alias(e, "k")()), child)
      proj.stats.attributeStats.get(proj.output.head)
    }
    def lengths(n: Long): ColumnStat = stat.copy(avgLen = Some(n), maxLen = Some(n))

    // rpad of a CHAR(5) column to 10.
    val c = charAttr("c", 5)
    val padded = CharVarcharUtils.createStringRPad(c, Literal(10))
    assert(aliasStat(c, stat)(padded).contains(lengths(10)))
    // rpad truncates longer values, so the stats must show values that fit.
    assert(aliasStat(c, stat.copy(maxLen = Some(15)))(padded).isEmpty)
    assert(aliasStat(c, stat.copy(maxLen = None))(padded).isEmpty)
    // Nor are values longer than CHAR(5), such as ones written without a length check, followed:
    // padding to 10 makes 'ab     ' equal to 'ab   ', padded on write.
    assert(aliasStat(c, stat.copy(maxLen = Some(7)))(padded).isEmpty)
    // An all-null column has no values to pad or truncate.
    assert(aliasStat(c, nullStat)(padded).contains(nullStat))
    // On the legacy path that treats CHAR as STRING, writes do not pad CHAR values, so rpad can
    // make stored values equal, such as 'ab' and 'ab '.
    val legacy = SQLConf.get.clone()
    legacy.setConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING, true)
    assert(SQLConf.withExistingConf(legacy)(aliasStat(c, stat)(padded)).isEmpty)
    // Under `preserveCharVarcharTypeInfo` and legacy, writes still pad CHAR values, so rpad is
    // estimated from the column.
    val legacyWithPreserve = SQLConf.get.clone()
    legacyWithPreserve.setConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING, true)
    legacyWithPreserve.setConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO, true)
    assert(SQLConf.withExistingConf(legacyWithPreserve)(aliasStat(c, stat)(padded))
      .contains(lengths(10)))

    // As first-class types: a cast to CHAR pads, a cast to VARCHAR keeps the lengths of the read.
    Seq(true, false).foreach { standardSemantics =>
      val read = firstClassRead(c, standardSemantics)
      assert(aliasStat(c, stat)(Cast(read, CharType(10))).contains(lengths(10)), read)
      assert(aliasStat(c, stat)(Cast(read, VarcharType(10))).contains(lengths(5)), read)
      // Values longer than CHAR(5) can become equal when a cast pads them, but not when it keeps
      // them. Under standard semantics the read-side check returns at most 5 characters.
      val longStat = stat.copy(avgLen = Some(5), maxLen = Some(7))
      assert(aliasStat(c, longStat)(Cast(read, CharType(10))).isDefined == standardSemantics,
        read)
      assert(aliasStat(c, longStat)(Cast(read, VarcharType(10))).isDefined, read)
      assert(aliasStat(c, stat)(Cast(read, CharType(10, "UTF8_LCASE"))).isEmpty, read)
      val v = varcharAttr("v", 10)
      val vRead = firstClassRead(v, standardSemantics)
      assert(aliasStat(v, stat)(Cast(vRead, VarcharType(20))).contains(stat), vRead)
      // Under standard semantics the read-side check returns at most 10 characters, so the
      // values fit in 20 also where the stats show longer ones or no maximum length.
      Seq(stat.copy(maxLen = Some(25)), stat.copy(maxLen = None)).foreach { vStat =>
        val castStat = aliasStat(v, vStat)(Cast(vRead, VarcharType(20)))
        val expected = Some(vStat.copy(maxLen = Some(10))).filter(_ => standardSemantics)
        assert(castStat == expected, s"$vRead, $vStat")
      }
      // An all-null column has no values for the check to bound, so its default lengths of 20
      // are kept.
      assert(aliasStat(v, nullStat)(Cast(vRead, VarcharType(20))).contains(nullStat), vRead)
      // A cast to a shorter type can truncate, also where stale stats show values that fit.
      assert(aliasStat(v, stat)(Cast(vRead, VarcharType(5))).isEmpty, vRead)
      if (standardSemantics) {
        // Under standard semantics rpad takes the value cast to STRING, which is not followed.
        val padded = StringRPad(Cast(read, StringType), Literal(10), Literal(" "))
        assert(aliasStat(c, stat)(padded).isEmpty, padded)
      } else {
        // Under `preserveCharVarcharTypeInfo` alone rpad keeps the type of its input, so a cast
        // of rpad(c, 10) to CHAR(7) casts CHAR(5) to a longer type, but truncates the padded
        // values.
        val padded = StringRPad(read, Literal(10), Literal(" "))
        assert(padded.dataType == CharType(5), padded)
        assert(aliasStat(c, stat)(Cast(padded, CharType(10))).contains(lengths(10)), padded)
        assert(aliasStat(c, stat)(Cast(padded, CharType(7))).isEmpty, padded)
      }
    }
  }

  private def checkProjectStats(
      child: LogicalPlan,
      projectAttrMap: AttributeMap[ColumnStat],
      expectedSize: BigInt,
      expectedRowCount: BigInt): Unit = {
    val proj = Project(projectAttrMap.keys.toSeq, child)
    val expectedStats = Statistics(
      sizeInBytes = expectedSize,
      rowCount = Some(expectedRowCount),
      attributeStats = projectAttrMap)
    assert(proj.stats == expectedStats)
  }
}
