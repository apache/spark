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

import java.util
import java.util.{HashMap, Map => JMap, OptionalLong}

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.catalog.{CatalogColumnStat, CatalogStatistics}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.{ConstantFolding, NullPropagation, PruneFilters}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.plans.logical.{ColumnStat, Filter, Histogram, HistogramBin, Project, Statistics, Union}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.{EstimationUtils, FilterEstimation}
import org.apache.spark.sql.catalyst.streaming.StreamingRelationV2
import org.apache.spark.sql.catalyst.trees.{TreeNodeTag, TreePattern}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{CharPaddingMetadata, CharVarcharReadMode, CharVarcharReadPolicy, CharVarcharUtils}
import org.apache.spark.sql.catalyst.util.FieldMetadataUtils.FIELD_ID_METADATA_KEY
import org.apache.spark.sql.catalyst.util.INTERNAL_METADATA_KEYS
import org.apache.spark.sql.connector.catalog.{Column, MetadataColumn, SupportsMetadataColumns, Table, TableCapability}
import org.apache.spark.sql.connector.expressions.{FieldReference, NamedReference}
import org.apache.spark.sql.connector.read.{Scan, Statistics => V2Statistics, SupportsReportStatistics}
import org.apache.spark.sql.connector.read.colstats.ColumnStatistics
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.InferredFilter
import org.apache.spark.sql.types.{CharType, DataType, IntegerType, Metadata, MetadataBuilder, StringType, StructField, StructType, VarcharType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class DataSourceV2RelationSuite extends SparkFunSuite with SQLHelper {

  test("DataSourceV2Relation.v1StatsToV2Stats") {
    val schema = StructType(Seq(
      StructField("id", IntegerType),
      StructField("name", StringType)))

    val idColStat = CatalogColumnStat(
      distinctCount = Some(10),
      min = Some("1"),
      max = Some("100"),
      nullCount = Some(0),
      avgLen = Some(4),
      maxLen = Some(4))

    val catalogStats = CatalogStatistics(
      sizeInBytes = 1024,
      rowCount = Some(10),
      colStats = Map(
        "id" -> idColStat,
        // "extra" is not in schema, should be silently skipped
        "extra" -> CatalogColumnStat(distinctCount = Some(5))))

    val v2Stats = DataSourceV2Relation.v1StatsToV2Stats(catalogStats, schema)

    // sizeInBytes is always populated
    assert(v2Stats.sizeInBytes().getAsLong === 1024L)

    // numRows is present when rowCount is defined
    assert(v2Stats.numRows().isPresent)
    assert(v2Stats.numRows().getAsLong === 10L)

    // only columns present in schema are returned; "extra" is skipped
    val colStats = v2Stats.columnStats()
    assert(colStats.size() === 1, "only 'id' is in schema; 'extra' should be skipped")
    val idV2 = colStats.get(FieldReference.column("id"))
    assert(idV2 != null)
    assert(idV2.distinctCount().getAsLong === 10L)
    assert(idV2.nullCount().getAsLong === 0L)
    assert(idV2.avgLen().getAsLong === 4L)
    assert(idV2.maxLen().getAsLong === 4L)
    assert(idV2.min().isPresent)
    assert(idV2.min().get() === 1)   // deserialized from "1" as IntegerType
    assert(idV2.max().get() === 100)

    // No rowCount: numRows should be empty
    val statsNoRows = CatalogStatistics(sizeInBytes = 512, colStats = Map.empty)
    val v2NoRows = DataSourceV2Relation.v1StatsToV2Stats(statsNoRows, schema)
    assert(v2NoRows.sizeInBytes().getAsLong === 512L)
    assert(!v2NoRows.numRows().isPresent)
    assert(v2NoRows.columnStats().isEmpty)

    // Histogram is round-tripped through v1ColStatToV2ColStat
    val hist = Histogram(10.0, Array(HistogramBin(1.0, 50.0, 5L), HistogramBin(50.0, 100.0, 5L)))
    val colStatWithHist = CatalogColumnStat(
      distinctCount = Some(10),
      min = Some("1"),
      max = Some("100"),
      nullCount = Some(0),
      avgLen = Some(4),
      maxLen = Some(4),
      histogram = Some(hist))
    val statsWithHist = CatalogStatistics(
      sizeInBytes = 1024,
      rowCount = Some(10),
      colStats = Map("id" -> colStatWithHist))
    val v2StatsWithHist = DataSourceV2Relation.v1StatsToV2Stats(statsWithHist, schema)
    val idV2WithHist = v2StatsWithHist.columnStats().get(FieldReference.column("id"))
    assert(idV2WithHist != null)
    assert(idV2WithHist.histogram().isPresent)
    val v2Hist = idV2WithHist.histogram().get()
    assert(v2Hist.height() === 10.0)
    assert(v2Hist.bins().length === 2)
    assert(v2Hist.bins()(0).lo() === 1.0)
    assert(v2Hist.bins()(0).hi() === 50.0)
    assert(v2Hist.bins()(0).ndv() === 5L)
    assert(v2Hist.bins()(1).lo() === 50.0)
    assert(v2Hist.bins()(1).hi() === 100.0)
    assert(v2Hist.bins()(1).ndv() === 5L)

    // When no histogram: histogram() should be empty
    val idV2NoHist = colStats.get(FieldReference.column("id"))
    assert(!idV2NoHist.histogram().isPresent)
  }

  private def scanRel(
      output: Seq[AttributeReference],
      scan: Scan,
      table: Table = new FakeTableWithSchema()): DataSourceV2ScanRelation = {
    DataSourceV2ScanRelation(
      DataSourceV2Relation(table, output, None, None, CaseInsensitiveStringMap.empty()),
      scan,
      output)
  }

  private def optLong(value: Option[Long]): OptionalLong =
    value.map(OptionalLong.of).getOrElse(OptionalLong.empty())

  private def v2ColumnStat(
      distinct: Option[Long] = None,
      avg: Option[Long] = None): ColumnStatistics = new ColumnStatistics {
    override def distinctCount(): OptionalLong = optLong(distinct)
    override def avgLen(): OptionalLong = optLong(avg)
  }

  private def v2ColumnStatsMap(
      entries: (String, ColumnStatistics)*): JMap[NamedReference, ColumnStatistics] = {
    val map = new HashMap[NamedReference, ColumnStatistics]()
    entries.foreach { case (name, stat) => map.put(FieldReference.column(name), stat) }
    map
  }

  private def v2Statistics(
      size: OptionalLong = OptionalLong.empty(),
      rows: OptionalLong = OptionalLong.empty(),
      colStats: JMap[NamedReference, ColumnStatistics] =
        new HashMap[NamedReference, ColumnStatistics]()): V2Statistics =
    new V2Statistics {
      override def sizeInBytes(): OptionalLong = size
      override def numRows(): OptionalLong = rows
      override def columnStats(): JMap[NamedReference, ColumnStatistics] = colStats
    }

  /** Evaluates stats for each estimateStatistics() call. */
  private def newStatsScan(
      stats: => V2Statistics,
      schema: StructType = StructType(Seq(StructField("id", IntegerType))),
      sizeEstimate: OptionalLong = OptionalLong.empty()): Scan =
    new Scan with SupportsReportStatistics {
      override def readSchema(): StructType = schema
      override def estimateStatistics(): V2Statistics = stats
      override def estimateSizeInBytes(): OptionalLong = sizeEstimate
    }

  private def scanWithIntegerStats(
      rowCount: Option[BigInt] = Some(BigInt(1000)),
      reportColumnStats: Boolean = true,
      reflectsPushedFilters: Boolean = false,
      estimateInferredFilters: Boolean = true): DataSourceV2ScanRelation = {
    val output = Seq("i", "j").map(AttributeReference(_, IntegerType)())
    val schema = output.toStructType
    val colStats = if (reportColumnStats) {
      Map(
        "i" -> CatalogColumnStat(distinctCount = Some(1000), min = Some("0"),
          max = Some("999"), nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        "j" -> CatalogColumnStat(distinctCount = Some(1000), min = Some("-999"),
          max = Some("0"), nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))
    } else {
      Map.empty[String, CatalogColumnStat]
    }
    val scan = new Scan with SupportsReportStatistics {
      override def readSchema(): StructType = schema

      override def estimateStatistics(): V2Statistics = {
        DataSourceV2Relation.v1StatsToV2Stats(
          CatalogStatistics(sizeInBytes = 16000, rowCount = rowCount, colStats = colStats), schema)
      }

      override def reflectsFullyPushedDownFilters(): Boolean = reflectsPushedFilters

      override def useInferredFilterEstimation(): Boolean = estimateInferredFilters
    }
    scanRel(output, scan)
  }

  test("inferred filters use the smaller estimate for fully pushed originals") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val inferred = LessThan(j, Literal(-899))
      Seq(899 -> 101, 949 -> 51).foreach { case (threshold, expectedRows) =>
        val original = GreaterThan(i, Literal(threshold))
        val scan = base.copy(pushedFilters = Seq(original),
          inferredFilters = Seq(InferredFilter(inferred, Seq(original))))
        val expected = Filter(original, base).stats

        assert(scan.stats.rowCount.contains(BigInt(expectedRows)))
        assert(scan.stats == expected,
          "the selected estimate must retain its matching size and column statistics")
      }
    }
  }

  test("inferred estimates compound with unrelated original filters") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val original = GreaterThan(UnaryMinus(j), Literal(899))
      val inferred = LessThan(j, Literal(-899))
      val unrelated = LessThan(i, Literal(499))
      val scan = base.copy(inferredFilters = Seq(InferredFilter(inferred, Seq(original))))
      val expected = Filter(And(unrelated, inferred), base).stats
      assert(expected.rowCount.exists(_ < 101))
      assert(Filter(And(original, unrelated), scan).stats == expected)
      assert(scan.copy(pushedFilters = Seq(original, unrelated)).stats == expected)
    }
  }

  test("independent mappings can choose different predicate groups") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      // These statistics describe the Cartesian product of i in [0, 999] and j in [-999, 0].
      val base = scanWithIntegerStats(rowCount = Some(BigInt(1000000)))
      val Seq(i, j) = base.output
      val firstOriginal = EqualTo(i, Literal(999))
      val secondOriginal = EqualTo(UnaryMinus(j), Literal(999))
      val firstInferred = GreaterThan(i, Literal(799))
      val secondInferred = EqualTo(j, Literal(-999))
      val scan = base.copy(
        pushedFilters = Seq(firstOriginal, secondOriginal),
        inferredFilters = Seq(
          InferredFilter(firstInferred, Seq(firstOriginal)),
          InferredFilter(secondInferred, Seq(secondOriginal))))
      val expected = Filter(And(firstOriginal, secondInferred), base).stats
      assert(expected.rowCount.contains(BigInt(1)))
      assert(scan.stats == expected)
    }
  }

  test("overlapping mappings compare their complete original and inferred groups once") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val first = GreaterThan(i, Literal(899))
      val second = GreaterThan(UnaryMinus(j), Literal(899))
      val broad = LessThan(j, Literal(-799))
      val narrow = LessThan(j, Literal(-899))
      val mappings = Seq(
        Seq(InferredFilter(broad, Seq(first)), InferredFilter(narrow, Seq(first))),
        Seq(InferredFilter(narrow, Seq(first, second))),
        Seq(InferredFilter(broad, Seq(first, second)), InferredFilter(narrow, Seq(second))),
        Seq(InferredFilter(narrow, Seq(first)), InferredFilter(narrow, Seq(second))))
      mappings.foreach { inferred =>
        val scan = base.copy(pushedFilters = Seq(first, second), inferredFilters = inferred)
        assert(scan.stats == Filter(And(first, second), base).stats, inferred)
        assert(scan.stats.rowCount.contains(BigInt(101)))
      }
    }
  }

  test("inferred mappings keep the two range bounds in one group") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val lower = GreaterThan(i, Literal(899))
      val upper = LessThan(i, Literal(901))
      val condition = And(lower, upper)
      val expected = Filter(condition, base).stats
      assert(expected.rowCount.contains(BigInt(3)))
      for {
        inferredUpper <- Seq(GreaterThan(j, Literal(-910)), LessThan(i, Literal(1000)))
        pushed <- Seq(false, true)
        mappings = Seq(
          InferredFilter(LessThanOrEqual(j, Literal(-900)), Seq(lower)),
          InferredFilter(inferredUpper, Seq(upper)))
        inferred <- Seq(mappings, mappings.reverse, mappings.take(1), mappings.drop(1))
      } {
        val scan = base.copy(pushedFilters = if (pushed) Seq(lower, upper) else Nil,
          inferredFilters = inferred)
        val actual = if (pushed) scan.stats else Filter(condition, scan).stats
        assert(actual == expected)
      }
    }
  }

  test("a residual inferred predicate participates in its comparison only once") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val original = GreaterThan(i, Literal(499))
      val inferred = Or(LessThan(j, Literal(-899)), GreaterThan(j, Literal(0)))
      val condition = And(original, inferred)
      val expected = Filter(condition, base).stats
      assert(expected.rowCount.contains(BigInt(51)))
      Seq(false, true).foreach { pushed =>
        val scan = base.copy(pushedFilters = if (pushed) Seq(original) else Nil,
          inferredFilters = Seq(InferredFilter(inferred, Seq(original))))
        val residual = if (pushed) inferred else condition
        assert(Filter(residual, scan).stats == expected)
      }
    }
  }

  test("transitive mappings compare one connected original and inferred group") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val first = GreaterThan(i, Literal(899))
      val second = GreaterThan(UnaryMinus(j), Literal(899))
      val broad = LessThan(j, Literal(-799))
      val narrow = LessThan(j, Literal(-899))
      val fromSecond = GreaterThan(i, Literal(799))
      val scan = base.copy(pushedFilters = Seq(first, second), inferredFilters = Seq(
        InferredFilter(broad, Seq(first)),
        InferredFilter(fromSecond, Seq(second)),
        InferredFilter(narrow, Seq(first, second))))
      val expected = Filter(And(first, second), base).stats
      assert(expected.rowCount.contains(BigInt(101)))
      assert(scan.stats == expected)
    }
  }

  test("inferred mappings connect predicates used as both originals and inferred filters") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val first = GreaterThan(i, Literal(899))
      val middle = GreaterThan(UnaryMinus(j), Literal(899))
      val last = LessThan(j, Literal(-899))
      val scan = base.copy(inferredFilters = Seq(
        InferredFilter(middle, Seq(first)), InferredFilter(last, Seq(middle))))
      val expected = Filter(And(first, middle), base).stats
      assert(expected.rowCount.contains(BigInt(101)))
      assert(Filter(And(first, middle), scan).stats == expected)
    }
  }

  test("inferred predicates on different derived columns do not compound within a group") {
    val timestamp = AttributeReference("ts", IntegerType)()
    val day = AttributeReference("day", IntegerType)()
    val year = AttributeReference("year", IntegerType)()
    val dayFilter = EqualTo(day, Literal(400))
    val yearFilter = EqualTo(year, Literal(1))
    val originals = Seq(GreaterThanOrEqual(timestamp, Literal(9600)),
      LessThan(timestamp, Literal(9624)))
    val stats = Statistics(
      sizeInBytes = 12000000,
      rowCount = Some(BigInt(1000000)),
      attributeStats = AttributeMap(Seq(
        day -> ColumnStat(distinctCount = Some(1000), min = Some(0), max = Some(999),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
        year -> ColumnStat(distinctCount = Some(3), min = Some(0), max = Some(2),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))
    val estimator = FilterEstimation(originals.reduceLeft(And), stats,
      Seq(timestamp, day, year), childIsLeaf = true)
    val expected = estimator.copy(condition = dayFilter).estimate
    assert(expected.get.rowCount.contains(BigInt(1000)))
    assert(estimator.estimateWithInferredFilters(Seq(
      InferredFilter(dayFilter, originals), InferredFilter(yearFilter, originals))) == expected)
    assert(estimator.copy(condition = GreaterThan(timestamp, Literal(0)))
      .estimateWithInferredFilters(Seq(InferredFilter(dayFilter, originals),
        InferredFilter(yearFilter, originals))) == expected)
  }

  test("inferred mappings distinguish sibling fields of a struct") {
    for (nested <- Seq(false, true); sameField <- Seq(false, true)) {
      val fields = new StructType().add("a", IntegerType).add("b", IntegerType)
      val s = AttributeReference("s",
        if (nested) new StructType().add("inner", fields) else fields)()
      val parent = if (nested) GetStructField(s, 0) else s
      val pa = AttributeReference("pa", IntegerType)()
      val pb = AttributeReference("pb", IntegerType)()
      val first = GreaterThan(GetStructField(parent, 0), Literal(5))
      val second = LessThan(GetStructField(parent, if (sameField) 0 else 1),
        Literal(if (sameField) 9 else 3))
      val inferredA = GreaterThan(pa, Literal(5))
      val inferredB = LessThan(pb, Literal(3))
      val columnStat = ColumnStat(distinctCount = Some(10), min = Some(0), max = Some(9),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))
      val stats = Statistics(sizeInBytes = 24000, rowCount = Some(BigInt(1000)),
        attributeStats = AttributeMap(Seq(pa -> columnStat, pb -> columnStat)))
      val estimator = FilterEstimation(And(first, second), stats, Seq(s, pa, pb),
        childIsLeaf = true)
      val expected = estimator.copy(condition =
        if (sameField) inferredB else And(inferredA, inferredB)).estimate
      assert(expected.get.rowCount.contains(BigInt(if (sameField) 334 else 149)))
      val mappings = Seq(InferredFilter(inferredA, Seq(first)),
        InferredFilter(inferredB, Seq(second)))
      Seq(mappings, mappings.reverse).foreach { inferred =>
        assert(estimator.estimateWithInferredFilters(inferred) == expected,
          s"nested=$nested, sameField=$sameField")
      }
    }
  }

  test("inferred leaf estimates retain residual proofs with unrelated pushed filters") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val original = GreaterThan(UnaryMinus(j), Literal(899))
      val inferred = LessThan(j, Literal(-899))
      val pushed = LessThan(i, Literal(499))
      Seq(Nil, Seq(pushed)).foreach { filters =>
        val scan = base.copy(pushedFilters = filters,
          inferredFilters = Seq(InferredFilter(inferred, Seq(original))))
        val condition = (filters :+ inferred).reduceLeft(And)
        assert(scan.stats == Filter(condition, base).stats)
        assert(Filter(Literal.TrueLiteral, scan).stats == scan.stats)
      }
    }
  }

  test("constant folding retains typed inferred metadata on scans") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val output = base.output.map(_.withNullability(false))
      val original = GreaterThan(output.head, Literal(899))
      val scan = base.copy(output = output, pushedFilters = Seq(original),
        inferredFilters = Seq(InferredFilter(IsNotNull(output.last), Seq(original))))
      val folded = ConstantFolding(NullPropagation(scan)).asInstanceOf[DataSourceV2ScanRelation]
      assert(folded.inferredFilters == Seq(InferredFilter(Literal.TrueLiteral, Seq(original))))
      val filter = Filter(folded.inferredFilters.head, folded)
      assert(PruneFilters(PruneFilters(filter)) eq folded)
      assert(folded.canonicalized.asInstanceOf[DataSourceV2ScanRelation].inferredFilters.nonEmpty)
      assert(folded.stats.rowCount.nonEmpty)
    }
  }

  test("a rewritten original falls back to ordinary filter estimation") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val original = GreaterThan(Add(i, Literal(0)), Literal(899))
      val rewritten = GreaterThan(i, Literal(899))
      val scan = base.copy(inferredFilters = Seq(
        InferredFilter(LessThan(j, Literal(-899)), Seq(original))))
      assert(Filter(rewritten, scan).stats == Filter(rewritten, base).stats)
    }
  }

  test("unmatched originals retain the scan's inferred estimate as a bound") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val original = GreaterThan(Add(i, Literal(0)), Literal(899))
      val inferred = LessThan(j, Literal(-899))
      val scan = base.copy(inferredFilters = Seq(InferredFilter(inferred, Seq(original))))
      val expected = Filter(inferred, base).stats
      assert(expected.rowCount.contains(BigInt(101)))
      assert(Filter(GreaterThan(i, Literal(0)), scan).stats == expected)
    }
  }

  test("unmatched inferred estimates do not increase above an opted-in scan") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val original = GreaterThan(UnaryMinus(j), Literal(899))
      val rewritten = GreaterThan(Add(UnaryMinus(j), Literal(0)), Literal(899))
      val scan = base.copy(pushedFilters = Seq(LessThan(i, Literal(499))),
        inferredFilters = Seq(InferredFilter(LessThan(j, Literal(-899)), Seq(original))))
      assert(scan.stats.rowCount.contains(BigInt(50)))
      assert(Filter(rewritten, scan).stats == scan.stats)
      val project = Project(Seq(Alias(j, "k")()), scan)
      val projectedFilter = Filter(
        GreaterThan(Add(UnaryMinus(project.output.head), Literal(0)), Literal(899)), project)
      assert(projectedFilter.stats == project.stats)
    }
  }

  test("an alternative inference remains usable when another original is rewritten") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val original = GreaterThan(UnaryMinus(j), Literal(899))
      val otherOriginal = GreaterThan(Add(i, Literal(0)), Literal(0))
      val rewritten = GreaterThan(i, Literal(0))
      val inferred = LessThan(j, Literal(-899))
      val usable = InferredFilter(inferred, Seq(original))
      val unavailable = InferredFilter(inferred, Seq(otherOriginal))
      val condition = And(original, rewritten)
      val expected = Filter(And(inferred, rewritten), base).stats
      assert(expected.rowCount.get < Filter(condition, base).stats.rowCount.get)

      Seq(Seq(usable, unavailable), Seq(unavailable, usable)).foreach { mappings =>
        val scan = base.copy(inferredFilters = mappings)
        assert(Filter(condition, scan).stats == expected)
        assert(scan.copy(pushedFilters = Seq(original, rewritten)).stats == expected)
      }
    }
  }

  test("inferred estimates retain mappings when original columns are pruned") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val original = GreaterThan(i, Literal(899))
      val inferred = LessThan(j, Literal(-899))
      val pruned = base.copy(output = Seq(j))
      val scan = pruned.copy(pushedFilters = Seq(original),
        inferredFilters = Seq(InferredFilter(inferred, Seq(original))))
      assert(scan.outputBoundPushedFilters.isEmpty)
      assert(scan.stats == Filter(inferred, pruned).stats)
    }
  }

  test("inferred estimates retain mappings when original nested fields are pruned") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val data = AttributeReference("data", StructType(Seq(
        StructField("source", IntegerType), StructField("kept", IntegerType))))()
      val pruned = data.withDataType(StructType(Seq(StructField("kept", IntegerType))))
      val output = base.output :+ pruned
      val original = GreaterThan(GetStructField(data, 0, Some("source")), Literal(899))
      val inferred = LessThan(j, Literal(-899))
      val unrelated = GreaterThan(i, Literal(499))
      val estimate = FilterEstimation(unrelated, base.stats, output, childIsLeaf = true)
        .estimateWithInferredFilters(Seq(InferredFilter(inferred, Seq(original))))
      val expected = FilterEstimation(And(unrelated, inferred), base.stats, output,
        childIsLeaf = true).estimate
      assert(estimate == expected)
      assert(estimate.get.rowCount.exists(_ < 101))
    }
  }

  test("SPARK-60810: pushed and inferred filters on a read-side padded CHAR column") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val c = DataTypeUtils.toAttribute(CharVarcharUtils.replaceCharVarcharWithStringInSchema(
        StructType(Seq(StructField("c", CharType(5))))).head)
      val schema = StructType(Seq(StructField("c", StringType)))
      val scan = new Scan with SupportsReportStatistics {
        override def readSchema(): StructType = schema
        override def estimateStatistics(): V2Statistics = DataSourceV2Relation.v1StatsToV2Stats(
          CatalogStatistics(sizeInBytes = 16000, rowCount = Some(BigInt(1000)), colStats = Map(
            "c" -> CatalogColumnStat(distinctCount = Some(10), nullCount = Some(200),
              avgLen = Some(5), maxLen = Some(5)))),
          schema)
        override def reflectsFullyPushedDownFilters(): Boolean = false
        override def useInferredFilterEstimation(): Boolean = true
      }
      // Filters pushed into a scan compare the padding expression, like a Filter pushed below
      // the padding Project. Of 1000 rows the equality keeps 100 and IS NOT NULL keeps 800, and
      // the smaller estimate of the two groups wins; STARTSWITH cannot be estimated.
      val padded = CharVarcharUtils.addPaddingForScan(c)
      Seq(
        EqualTo(padded, Literal("3    ")) -> 100,
        StartsWith(padded, Literal("3")) -> 800).foreach { case (pushed, expectedRows) =>
        val withFilters = scanRel(Seq(c), scan).copy(
          pushedFilters = Seq(pushed),
          inferredFilters = Seq(InferredFilter(IsNotNull(padded), Seq(pushed))))
        assert(withFilters.stats.rowCount.contains(BigInt(expectedRows)), pushed)
      }
    }
  }

  test("inferred filters improve estimates for opaque original predicates") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val j = base.output(1)
      val original = GreaterThan(UnaryMinus(j), Literal(899))
      val inferred = LessThan(j, Literal(-899))
      val expected = Filter(inferred, base).stats
      assert(Filter(original, base).stats.rowCount.contains(BigInt(1000)))
      assert(expected.rowCount.contains(BigInt(101)))

      val pushed = base.copy(pushedFilters = Seq(original),
        inferredFilters = Seq(InferredFilter(inferred, Seq(original))))
      val residual = Filter(original,
        base.copy(inferredFilters = Seq(InferredFilter(inferred, Seq(original)))))
      assert(pushed.stats == expected)
      assert(residual.stats == expected)
    }
  }

  test("inferred filters require scan opt-in for separate estimation") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats(estimateInferredFilters = false)
      val j = base.output(1)
      val original = GreaterThan(UnaryMinus(j), Literal(899))
      val scan = base.copy(
        pushedFilters = Seq(original),
        inferredFilters = Seq(InferredFilter(LessThan(j, Literal(-899)), Seq(original))))

      assert(scan.stats == base.stats)
      assert(Filter(original, scan).stats == Filter(original, base).stats)
    }
  }

  test("inferred filters are not estimated again by residual filters") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val original = GreaterThan(i, Literal(899))
      val scan = base.copy(
        inferredFilters = Seq(InferredFilter(LessThan(j, Literal(-899)), Seq(original))))
      val expected = Filter(original, base).stats
      // Populate the scan's stats cache before estimating its parent.
      assert(scan.stats.rowCount.contains(BigInt(101)))
      assert(Filter(original, scan).stats == expected)

      val inner = Filter(GreaterThan(i, Literal(799)), scan)
      assert(Filter(original, inner).stats.rowCount.contains(BigInt(101)))

      val pushed = GreaterThan(i, Literal(949))
      val pushedScan = scan.copy(pushedFilters = Seq(pushed))
      assert(pushedScan.stats.rowCount.contains(BigInt(51)))
      val mixed = Filter(original, pushedScan)
      assert(mixed.stats.rowCount.contains(BigInt(51)),
        "the original group must include fully pushed predicates as well as residuals")
    }
  }

  test("inferred filter estimates include residuals through aliased projections") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val base = scanWithIntegerStats()
      val Seq(i, j) = base.output
      val original = GreaterThan(i, Literal(899))
      val scan = base.copy(
        inferredFilters = Seq(InferredFilter(LessThan(j, Literal(-899)), Seq(original))))
      val alias = Alias(i, "renamed")()
      val projects = Seq(alias, j)
      val plan = Filter(GreaterThan(alias.toAttribute, Literal(899)), Project(projects, scan))
      val expected = Project(projects, Filter(GreaterThan(i, Literal(899)), base)).stats

      assert(plan.stats.rowCount.contains(BigInt(101)))
      assert(plan.stats == expected)
      assert(plan.stats.attributeStats.contains(alias.toAttribute))
      assert(!plan.stats.attributeStats.contains(i))
    }
  }

  test("inferred filter estimates handle missing statistics and empty scans") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val noRows = scanWithIntegerStats(rowCount = None)
      val noRowsInferred = noRows.copy(
        inferredFilters = Seq(InferredFilter(LessThan(noRows.output(1), Literal(-899)),
          Seq(GreaterThan(noRows.output.head, Literal(899))))))
      assert(noRowsInferred.stats == noRows.stats)
      val residual = GreaterThan(noRows.output.head, Literal(899))
      assert(Filter(residual, noRowsInferred).stats == Filter(residual, noRows).stats)

      val noColumns = scanWithIntegerStats(reportColumnStats = false)
      val noColumnsInferred = noColumns.copy(
        inferredFilters = Seq(InferredFilter(LessThan(noColumns.output(1), Literal(-899)),
          Seq(GreaterThan(noColumns.output.head, Literal(899))))))
      assert(noColumnsInferred.stats == noColumns.stats)

      val empty = scanWithIntegerStats(rowCount = Some(BigInt(0)))
      val emptyInferred = empty.copy(
        inferredFilters = Seq(InferredFilter(LessThan(empty.output(1), Literal(-899)),
          Seq(GreaterThan(empty.output.head, Literal(899))))))
      assert(emptyInferred.stats.rowCount.contains(BigInt(0)))
      assert(emptyInferred.stats.sizeInBytes == 1)
      assert(emptyInferred.stats.attributeStats.isEmpty)
    }
  }

  test("inferred filters preserve source-owned statistics and require CBO") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val exact = scanWithIntegerStats(
        rowCount = Some(BigInt(100)), reflectsPushedFilters = true)
      val scan = exact.copy(
        pushedFilters = Seq(GreaterThan(exact.output.head, Literal(899))),
        inferredFilters = Seq(InferredFilter(LessThan(exact.output(1), Literal(-899)),
          Seq(GreaterThan(exact.output.head, Literal(899))))))
      assert(scan.stats == exact.stats)
    }

    Seq("true", "false").foreach { planStats =>
      withSQLConf(SQLConf.CBO_ENABLED.key -> "false", SQLConf.PLAN_STATS_ENABLED.key -> planStats) {
        val base = scanWithIntegerStats()
        val scan = base.copy(
          pushedFilters = Seq(GreaterThan(base.output.head, Literal(899))),
          inferredFilters = Seq(InferredFilter(LessThan(base.output(1), Literal(-899)),
            Seq(GreaterThan(base.output.head, Literal(899))))))
        assert(scan.stats == base.stats)
      }
    }
  }

  test("SPARK-61870: a scan with only row-wise pushdowns reads the same rows again") {
    val scan = scanRel(Seq(AttributeReference("id", IntegerType)()),
      newStatsScan(v2Statistics(rows = OptionalLong.of(1L))))
    assert(!scan.isRepeatableRead)
    assert(scan.copy(onlyRowWisePushdowns = true).isRepeatableRead)
    assert(scan.copy(repeatableRead = true).isRepeatableRead)
  }

  test("DataSourceV2ScanRelation.computeStats uses non-empty scan stats with CBO") {
    val idAttr = AttributeReference("id", IntegerType)()
    val output = Seq(idAttr)
    val scan = newStatsScan(v2Statistics(
      rows = OptionalLong.of(42L),
      colStats = v2ColumnStatsMap("id" -> v2ColumnStat(distinct = Some(40L), avg = Some(4L)))))

    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val stats = scanRel(output, scan).computeStats()

      assert(stats.rowCount.contains(BigInt(42)))
      assert(stats.attributeStats.size === 1)
      assert(stats.attributeStats(idAttr).distinctCount.contains(BigInt(40)))
      assert(stats.attributeStats(idAttr).avgLen.contains(4L))
      assert(stats.sizeInBytes ===
        EstimationUtils.getOutputSize(output, BigInt(42), stats.attributeStats))
    }
  }

  test("a scan that pads a CHAR column reports the padded length, whatever its read schema says") {
    // The relation declares CHAR(10). The scan's attribute lacks the declared type, as it does when
    // the scan's read schema reports STRING, but has the relation attribute's exprId.
    val declared = CharVarcharUtils.replaceCharVarcharWithStringInSchema(
      StructType(Seq(StructField("c", CharType(10))))).head
    val relationAttr = AttributeReference("c", StringType, metadata = declared.metadata)()
    val scanAttr = relationAttr.withMetadata(Metadata.empty)
    val scan = newStatsScan(
      v2Statistics(
        rows = OptionalLong.of(2L),
        colStats = v2ColumnStatsMap("c" -> v2ColumnStat(distinct = Some(2L), avg = Some(3L)))),
      schema = StructType(Seq(StructField("c", StringType))))
    def relation(mode: Option[CharVarcharReadMode]): DataSourceV2Relation =
      DataSourceV2Relation(new FakeTableWithSchema(), Seq(relationAttr), None, None,
        CaseInsensitiveStringMap.empty()).copy(charVarcharReadMode = mode)

    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val padded = DataSourceV2ScanRelation(
        relation(Some(CharVarcharReadMode.Padding)), scan, Seq(scanAttr)).computeStats()
      val unpadded = DataSourceV2ScanRelation(
        relation(None), scan, Seq(scanAttr)).computeStats()
      assert(padded.attributeStats(scanAttr).avgLen.contains(10L))
      assert(unpadded.attributeStats(scanAttr).avgLen.contains(3L))
    }
  }

  test("DataSourceV2ScanRelation.computeStats matches column stats for names needing quoting") {
    val colAttr = AttributeReference("col-1", IntegerType)()
    val output = Seq(colAttr)
    val scan = newStatsScan(
      v2Statistics(
        rows = OptionalLong.of(42L),
        colStats = v2ColumnStatsMap("col-1" -> v2ColumnStat(distinct = Some(40L)))),
      schema = StructType(Seq(StructField("col-1", IntegerType))))

    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val stats = scanRel(output, scan).computeStats()
      assert(stats.rowCount.contains(BigInt(42)))
      assert(stats.attributeStats.size === 1,
        "column stat keyed by a name needing quoting must be attached to its attribute")
      assert(stats.attributeStats(colAttr).distinctCount.contains(BigInt(40)))
    }
  }

  test("DataSourceV2ScanRelation.computeStats matches column stats respecting case sensitivity") {
    val idAttr = AttributeReference("id", IntegerType)()
    val output = Seq(idAttr)
    val scan = newStatsScan(v2Statistics(
      rows = OptionalLong.of(42L),
      colStats = v2ColumnStatsMap("ID" -> v2ColumnStat(distinct = Some(40L)))))

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      val stats = scanRel(output, scan).computeStats()
      assert(stats.attributeStats.size === 1,
        "case-insensitive resolution should match 'ID' to attribute 'id'")
      assert(stats.attributeStats(idAttr).distinctCount.contains(BigInt(40)))
    }

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "true") {
      val stats = scanRel(output, scan).computeStats()
      assert(stats.attributeStats.isEmpty,
        "case-sensitive resolution should not match 'ID' to attribute 'id'")
    }
  }

  test("DataSourceV2ScanRelation.computeStats resolves case-conflicting outputs uniquely") {
    val idAttr = AttributeReference("id", IntegerType)()
    val upperIdAttr = AttributeReference("ID", IntegerType)()
    val output = Seq(idAttr, upperIdAttr)

    def scanKeyed(name: String): Scan = newStatsScan(
      v2Statistics(
        rows = OptionalLong.of(42L),
        colStats = v2ColumnStatsMap(name -> v2ColumnStat(distinct = Some(40L)))),
      schema = StructType(Seq(StructField("id", IntegerType), StructField("ID", IntegerType))))

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      val idStats = scanRel(output, scanKeyed("id")).computeStats()
      assert(idStats.attributeStats.size === 1)
      assert(idStats.attributeStats(idAttr).distinctCount.contains(BigInt(40)))

      val ambiguousStats = scanRel(output, scanKeyed("Id")).computeStats()
      assert(ambiguousStats.attributeStats.isEmpty,
        "an ambiguous case-insensitive match must not be attached to any attribute")
    }
  }

  test("DataSourceV2ScanRelation.computeStats prefers the exact-name key when several keys " +
    "map to one output") {
    val idAttr = AttributeReference("id", IntegerType)()
    val output = Seq(idAttr)
    val scan = newStatsScan(v2Statistics(
      rows = OptionalLong.of(42L),
      colStats = v2ColumnStatsMap(
        "ID" -> v2ColumnStat(distinct = Some(10L)),
        "id" -> v2ColumnStat(distinct = Some(40L)))))

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      val stats = scanRel(output, scan).computeStats()
      assert(stats.attributeStats.size === 1)
      assert(stats.attributeStats(idAttr).distinctCount.contains(BigInt(40)),
        "the exact-name key must win deterministically over a case-folded key")
    }
  }

  test("DataSourceV2ScanRelation.computeStats matches column stats consistently with the " +
    "analyzer for case-folding-equal names") {
    // scalastyle:off nonascii
    val longS = "\u017f"
    // scalastyle:on nonascii
    val colAttr = AttributeReference(longS, IntegerType)()
    val output = Seq(colAttr)
    val scan = newStatsScan(
      v2Statistics(
        rows = OptionalLong.of(42L),
        colStats = v2ColumnStatsMap("s" -> v2ColumnStat(distinct = Some(40L)))),
      schema = StructType(Seq(StructField(longS, IntegerType))))

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      val stats = scanRel(output, scan).computeStats()
      assert(stats.attributeStats.isEmpty,
        "a stat keyed by an ASCII name must not attach to a case-folding-equal non-ASCII column")
    }
  }

  test("DataSourceV2ScanRelation.computeStats derives size 1 for a zero-row scan with CBO") {
    val idAttr = AttributeReference("id", IntegerType)()
    val output = Seq(idAttr)
    val scan = newStatsScan(v2Statistics(rows = OptionalLong.of(0L)))

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.DEFAULT_SIZE_IN_BYTES.key -> "12345") {
      val stats = scanRel(output, scan).computeStats()

      assert(stats.rowCount.contains(BigInt(0)))
      assert(stats.sizeInBytes === BigInt(1))
    }
  }

  test("DataSourceV2ScanRelation.computeStats uses full stats with plan stats enabled") {
    val idAttr = AttributeReference("id", IntegerType)()
    val output = Seq(idAttr)
    val scan = newStatsScan(
      v2Statistics(size = OptionalLong.of(1000L), rows = OptionalLong.of(7L)),
      sizeEstimate = OptionalLong.of(50L))

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "false",
        SQLConf.PLAN_STATS_ENABLED.key -> "true") {
      val stats = scanRel(output, scan).computeStats()

      assert(stats.sizeInBytes === BigInt(1000))
      assert(stats.rowCount.contains(BigInt(7)))
    }
  }

  test("DataSourceV2ScanRelation.computeStats treats column-only scan stats as non-empty") {
    val idAttr = AttributeReference("id", IntegerType)()
    val output = Seq(idAttr)
    val scan = newStatsScan(v2Statistics(
      colStats = v2ColumnStatsMap("id" -> v2ColumnStat(distinct = Some(7L)))))

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.DEFAULT_SIZE_IN_BYTES.key -> "12345") {
      val stats = scanRel(output, scan).computeStats()

      assert(stats.sizeInBytes === BigInt(12345))
      assert(stats.rowCount.isEmpty)
      assert(stats.attributeStats.size === 1)
      assert(stats.attributeStats(idAttr).distinctCount.contains(BigInt(7)))
    }
  }

  test("DataSourceV2ScanRelation.computeStats uses size-only estimates without CBO") {
    val idAttr = AttributeReference("id", IntegerType)()
    val output = Seq(idAttr)
    val scan = newStatsScan(
      v2Statistics(size = OptionalLong.of(1000L), rows = OptionalLong.of(5L)),
      sizeEstimate = OptionalLong.of(50L))

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "false",
        SQLConf.PLAN_STATS_ENABLED.key -> "false") {
      val stats = scanRel(output, scan).computeStats()

      assert(stats.sizeInBytes === BigInt(50))
      assert(stats.rowCount.isEmpty)
      assert(stats.attributeStats.isEmpty)
    }
  }

  test("DataSourceV2ScanRelation.computeStats uses default estimateSizeInBytes without CBO") {
    val idAttr = AttributeReference("id", IntegerType)()
    val output = Seq(idAttr)
    val scan = newStatsScan(v2Statistics(size = OptionalLong.of(64L), rows = OptionalLong.of(5L)))

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "false",
        SQLConf.PLAN_STATS_ENABLED.key -> "false") {
      val stats = scanRel(output, scan).computeStats()

      assert(stats.sizeInBytes === BigInt(64))
      assert(stats.rowCount.isEmpty)
      assert(stats.attributeStats.isEmpty)
    }
  }

  test("DataSourceV2ScanRelation.computeStats infers size-only estimates from row count") {
    val idAttr = AttributeReference("id", IntegerType)()
    val output = Seq(idAttr)
    val scan = newStatsScan(v2Statistics(rows = OptionalLong.of(5L)))

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "false",
        SQLConf.PLAN_STATS_ENABLED.key -> "false") {
      val stats = scanRel(output, scan).computeStats()

      assert(stats.sizeInBytes === EstimationUtils.getSizePerRow(output) * BigInt(5))
      assert(stats.rowCount.isEmpty)
      assert(stats.attributeStats.isEmpty)
    }
  }

  test("DataSourceV2ScanRelation.computeStats invokes estimateStatistics once without CBO") {
    val idAttr = AttributeReference("id", IntegerType)()
    val output = Seq(idAttr)
    // Scan with only a row count and the default estimateSizeInBytes(): the size-only path must
    // consult the full statistics exactly once, not once for the (empty) size and again for the row
    // count.
    var estimateStatisticsCalls = 0
    val scan = newStatsScan({
      estimateStatisticsCalls += 1
      v2Statistics(rows = OptionalLong.of(5L))
    })

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "false",
        SQLConf.PLAN_STATS_ENABLED.key -> "false") {
      val stats = scanRel(output, scan).computeStats()

      assert(stats.sizeInBytes === EstimationUtils.getSizePerRow(output) * BigInt(5))
      assert(estimateStatisticsCalls === 1,
        s"estimateStatistics should be called at most once, was $estimateStatisticsCalls")
    }
  }

  test("DataSourceV2ScanRelation.computeStats uses default size without CBO for empty stats") {
    val output = Seq(AttributeReference("id", IntegerType)())
    val scan = newStatsScan(v2Statistics())

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "false",
        SQLConf.PLAN_STATS_ENABLED.key -> "false",
        SQLConf.DEFAULT_SIZE_IN_BYTES.key -> "12345") {
      val stats = scanRel(output, scan).computeStats()

      assert(stats.sizeInBytes === BigInt(12345))
      assert(stats.rowCount.isEmpty)
    }
  }

  test("DataSourceV2ScanRelation.computeStats uses default size without reported stats") {
    val output = Seq(AttributeReference("id", IntegerType)())
    val scan = new Scan {
      override def readSchema(): StructType = StructType(Seq(StructField("id", IntegerType)))
    }

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "false",
        SQLConf.PLAN_STATS_ENABLED.key -> "false",
        SQLConf.DEFAULT_SIZE_IN_BYTES.key -> "12345") {
      val stats = scanRel(output, scan).computeStats()

      assert(stats.sizeInBytes === BigInt(12345))
      assert(stats.rowCount.isEmpty)
    }

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.DEFAULT_SIZE_IN_BYTES.key -> "12345") {
      val stats = scanRel(output, scan).computeStats()

      assert(stats.sizeInBytes === BigInt(12345))
      assert(stats.rowCount.isEmpty)
    }
  }

  test("DataSourceV2ScanRelation.computeStats uses default size for empty scan stats") {
    val output = Seq(AttributeReference("id", IntegerType)())
    val scan = newStatsScan(v2Statistics())

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.DEFAULT_SIZE_IN_BYTES.key -> "12345") {
      val stats = scanRel(output, scan).computeStats()

      assert(stats.sizeInBytes === BigInt(12345))
      assert(stats.rowCount.isEmpty)
    }
  }

  test("DataSourceV2ScanRelation.computeStats uses default size for null scan stats") {
    val output = Seq(AttributeReference("id", IntegerType)())
    val nullStatsScan = newStatsScan(stats = null)
    val nullColumnStatsScan = newStatsScan(v2Statistics(colStats = null))

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.DEFAULT_SIZE_IN_BYTES.key -> "12345") {
      Seq(nullStatsScan, nullColumnStatsScan).foreach { scan =>
        val stats = scanRel(output, scan).computeStats()

        assert(stats.sizeInBytes === BigInt(12345))
        assert(stats.rowCount.isEmpty)
      }
    }

    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "false",
        SQLConf.PLAN_STATS_ENABLED.key -> "false",
        SQLConf.DEFAULT_SIZE_IN_BYTES.key -> "12345") {
      Seq(nullStatsScan, nullColumnStatsScan).foreach { scan =>
        val stats = scanRel(output, scan).computeStats()

        assert(stats.sizeInBytes === BigInt(12345))
        assert(stats.rowCount.isEmpty)
      }
    }
  }

  test("DataSourceV2ScanRelation.computeStats tolerates null column stats with row count") {
    val idAttr = AttributeReference("id", IntegerType)()
    val output = Seq(idAttr)
    // numRows present, columnStats null: isNotEmpty is true (via numRows), so the conversion runs
    // and must not NPE on the null column-stats map.
    val rowCountScan = newStatsScan(v2Statistics(rows = OptionalLong.of(42L), colStats = null))
    // sizeInBytes present, columnStats null: same null-tolerance requirement, reached via
    // sizeInBytes instead of numRows.
    val sizeScan = newStatsScan(v2Statistics(size = OptionalLong.of(1000L), colStats = null))

    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val rowCountStats = scanRel(output, rowCountScan).computeStats()
      assert(rowCountStats.rowCount.contains(BigInt(42)))
      assert(rowCountStats.attributeStats.isEmpty)
      assert(rowCountStats.sizeInBytes ===
        EstimationUtils.getOutputSize(output, BigInt(42), rowCountStats.attributeStats))

      val sizeStats = scanRel(output, sizeScan).computeStats()
      assert(sizeStats.sizeInBytes === BigInt(1000))
      assert(sizeStats.rowCount.isEmpty)
      assert(sizeStats.attributeStats.isEmpty)
    }
  }

  test("create strips leaked internal metadata but preserves column IDs") {
    // A column carrying both a column ID (surfaced on purpose) and every internal metadata key
    // (listed in INTERNAL_METADATA_KEYS), simulating a v2 source that leaks internal metadata.
    // The column ID key is excluded here since it is set via `.id(...)` below.
    val leakedBuilder = new MetadataBuilder()
    INTERNAL_METADATA_KEYS.filter(_ != FIELD_ID_METADATA_KEY).foreach { key =>
      leakedBuilder.putString(key, "leaked")
    }
    val leakedMetadata = leakedBuilder.build()
    val table = new Table {
      override def name(): String = "t"
      override def columns(): Array[Column] = Array(
        Column.builderFor("id", IntegerType)
          .id("1")
          .metadata(leakedMetadata.json)
          .build())
      override def capabilities(): util.Set[TableCapability] =
        util.Set.of[TableCapability]()
    }

    val relation =
      DataSourceV2Relation.create(table, None, None, CaseInsensitiveStringMap.empty())
    val field = relation.schema.head

    // All leaked internal metadata keys are stripped from the relation output ...
    INTERNAL_METADATA_KEYS.filter(_ != FIELD_ID_METADATA_KEY).foreach { key =>
      assert(!field.metadata.contains(key), s"internal metadata key $key should be stripped")
    }
    // ... but the column ID is preserved.
    assert(field.id.contains("1"))
    assert(field.metadata.contains(FIELD_ID_METADATA_KEY))
  }

  test("V2 relations capture the read policy at construction and retain it across copies") {
    val schema = new StructType().add("c", CharType(2))
    val table = new FakeTableWithSchema(schema)
    val output = DataTypeUtils.toAttributes(
      CharVarcharUtils.replaceCharVarcharWithStringInSchemaAlways(schema))
    val options = CaseInsensitiveStringMap.empty()
    val inScan = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key
    withSQLConf(inScan -> "true") {
      val expected = CharVarcharReadPolicy.fromConf(SQLConf.get)
      implicit val ambient: CharVarcharReadPolicy = expected.copy(inScan = false)
      val raw = DataSourceV2Relation(table, output, None, None, options)
      assert(raw.readPolicy == expected)

      withSQLConf(inScan -> "false") {
        val mode = Some(CharVarcharReadMode.Padding)
        val read = raw.copy(charVarcharReadMode = mode)
        val differentPolicy = DataSourceV2Relation(table, output, None, None, options, None,
          mode)(ambient)
        assert(read == differentPolicy)
        assert(read.hashCode == differentPolicy.hashCode)
        assert(read != raw)
        Seq(read, read.newInstance(), read.clone(), read.canonicalized).foreach { plan =>
          assert(plan.asInstanceOf[DataSourceV2Relation].readPolicy == expected)
        }
      }
    }
  }

  test("canonical V2 reads distinguish only the declarations they normalize") {
    val table = new FakeTableWithSchema()
    def padded(a: DataType, b: DataType): DataSourceV2Relation = {
      val schema = StructType(Seq(StructField("a", a), StructField("b", b)))
      val output = DataTypeUtils.toAttributes(
        CharVarcharUtils.replaceCharVarcharWithStringInSchemaAlways(schema))
      DataSourceV2Relation(table, output, None, None, CaseInsensitiveStringMap.empty())
        .copy(charVarcharReadMode = Some(CharVarcharReadMode.Padding))
    }

    val read = padded(CharType(2), VarcharType(4))
    val swapped = padded(VarcharType(4), CharType(2))
    assert(!read.sameResult(swapped))
    assert(!read.sameResult(padded(CharType(3), VarcharType(4))))
    assert(read.sameResult(padded(CharType(2), VarcharType(5))))
    assert(read.sameResult(read.newInstance()))
    val a = read.output.head
    val metadata = new MetadataBuilder().withMetadata(a.metadata)
      .putString("comment", "code").build()
    assert(read.sameResult(read.copy(output = Seq(a.withMetadata(metadata), read.output(1)))))
    val raw = read.copy(charVarcharReadMode = None)
    assert(raw.sameResult(swapped.copy(charVarcharReadMode = None)))

    def nested(varcharWidth: Int): DataSourceV2Relation = {
      val struct = new StructType().add("c", CharType(2)).add("v", VarcharType(varcharWidth))
      padded(struct, StringType)
    }
    assert(nested(4).sameResult(nested(5)))
    val check = Some(CharVarcharReadMode.Check)
    assert(!nested(4).copy(charVarcharReadMode = check)
      .sameResult(nested(5).copy(charVarcharReadMode = check)))

    val scan = newStatsScan(v2Statistics())
    def scanOf(r: DataSourceV2Relation, ordinal: Int): DataSourceV2ScanRelation =
      DataSourceV2ScanRelation(r, scan, Seq(r.output(ordinal).withMetadata(Metadata.empty)))

    assert(!scanOf(read, 0).sameResult(scanOf(swapped, 0)))
    assert(!scanOf(read, 0).sameResult(scanOf(read, 1)))
    assert(scanOf(read, 1).sameResult(scanOf(read.newInstance(), 1)))
    assert(scanOf(read, 1).sameResult(scanOf(read, 1).canonicalized))
  }

  test("withMetadataColumns preserves tags") {
    val table = new Table with SupportsMetadataColumns {
      override def name(): String = "t"
      override def columns(): Array[Column] = Array(Column.create("id", IntegerType))
      override def metadataColumns(): Array[MetadataColumn] =
        Array(new MetadataColumn {
          override def name(): String = "index"
          override def dataType(): DataType = IntegerType
          override def isNullable(): Boolean = false
        })
      override def capabilities(): util.Set[TableCapability] =
        util.Set.of[TableCapability]()
    }
    val relation =
      DataSourceV2Relation.create(table, None, None, CaseInsensitiveStringMap.empty())
    val tag = TreeNodeTag[Unit]("metadata-columns-test")
    relation.setTagValue(tag, ())

    val relationWithMetadata = relation.withMetadataColumns()

    assert(relationWithMetadata ne relation)
    assert(relationWithMetadata.getTagValue(tag).contains(()))
  }

  test("SPARK-62533: a streaming relation's identity includes its effective CHAR read mode") {
    val table = new FakeTableWithSchema() with SupportsMetadataColumns {
      override def metadataColumns(): Array[MetadataColumn] = Array(new MetadataColumn {
        override def name(): String = "tag"
        override def dataType(): DataType = CharType(3)
      })
    }
    def relation(standard: Boolean, padding: Boolean): StreamingRelationV2 = {
      withSQLConf(
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standard.toString,
          SQLConf.READ_SIDE_CHAR_PADDING.key -> padding.toString,
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
        StreamingRelationV2.create(None, table.name(), table, CaseInsensitiveStringMap.empty(),
          None, None, None)
      }
    }
    val sources = Seq(relation(false, false), relation(false, true), relation(true, true))
    // The policy for a hidden CHAR is not part of the identity until the column is exposed.
    assert(sources.forall(_.sameResult(sources.head)))
    val reads = sources.map(_.withMetadataColumns())
    assert(reads.map(_.schema).distinct.size === 1)
    assert(reads.map(_.canonicalized).distinct.size === 3)
    // The policy belongs only to CHAR attributes in the analyzed query. The schema a table
    // stores contains the raw type but not the query's runtime policy.
    val padding = CharPaddingMetadata
    reads.foreach { r =>
      assert(padding.get(r.output.head.metadata).isEmpty)
      val charMetadata = r.output.last.metadata
      assert(padding.get(charMetadata).isDefined)
      assert(DataTypeUtils.fromAttributes(r.output).fields.last.metadata eq charMetadata)
      val schema = padding.publicSchema(r.schema)
      assert(schema.fields.head eq r.schema.fields.head)
      assert(padding.publicSchema(schema) eq schema)
      val exported = schema.fields.last.metadata
      assert(exported === charMetadata)
      assert(padding.get(exported).isEmpty)
      val stored = Metadata.fromJson(exported.json)
      assert(CharVarcharUtils.getRawType(stored).contains(CharType(3)))
      assert(padding.get(stored).isEmpty)
    }

    val checked = reads.last
    checked.setAnalyzed()
    withSQLConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "false") {
      val fresh = checked.newInstance().asInstanceOf[StreamingRelationV2]
      assert(fresh.outputSet.intersect(checked.outputSet).isEmpty)
      assert(fresh.failableOutputAttributes === AttributeSet(Seq(fresh.output.last)))
      assert(fresh.analyzed)
      assert(fresh.sameResult(checked))
    }
    // A connector rule can copy the relation with its output reordered, pruned or extended.
    val reordered = checked.copy(output = checked.output.reverse)
    assert(reordered.failableOutputAttributes === AttributeSet(Seq(checked.output.last)))
    val pruned = checked.copy(output = checked.output.init)
    assert(pruned.failableOutputAttributes.isEmpty && pruned.charVarcharReadMode.isEmpty)
    val added = sources.last.copy(output = sources.last.output :+ checked.output.last)
    assert(added.charVarcharReadMode.contains(CharVarcharReadMode.Check))
    assert(added.failableOutputAttributes === AttributeSet(Seq(checked.output.last)))
    // Canonicalization keeps the declaration at each normalized ordinal.
    val char2Md = new MetadataBuilder()
      .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, "char(2)").build()
    val varchar2Md = new MetadataBuilder()
      .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, "varchar(2)").build()
    val char2 = sources.last.copy(
      output = sources.last.output :+ AttributeReference("c", StringType, metadata = char2Md)())
    val varchar2 = sources.last.copy(
      output = sources.last.output :+ AttributeReference("c", StringType, metadata = varchar2Md)())
    assert(!char2.sameResult(varchar2))
  }

  test("SPARK-62533: a streaming relation keeps the nested NOT NULL handling of its analysis") {
    val table = new FakeTableWithSchema() with SupportsMetadataColumns {
      override def metadataColumns(): Array[MetadataColumn] = Array(new MetadataColumn {
        override def name(): String = "tag"
        override def dataType(): DataType = CharType(3)
      })
    }
    for (legacy <- Seq(false, true)) {
      val relation = withSQLConf(
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true",
          SQLConf.LEGACY_CHAR_VARCHAR_IGNORE_NESTED_NOT_NULL.key -> legacy.toString) {
        StreamingRelationV2.create(None, table.name(), table, CaseInsensitiveStringMap.empty(),
          None, None, None)
      }
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_IGNORE_NESTED_NOT_NULL.key -> (!legacy).toString) {
        val read = relation.withMetadataColumns()
        assert(read.charVarcharReadMode.isDefined)
        assert(read.charVarcharTrustNestedNotNull == !legacy)
      }
    }
  }

  test("SPARK-62533: a union keeps the CHAR read policy when it widens a declared VARCHAR") {
    val padding = CharPaddingMetadata
    def attr(length: Option[Int], policy: padding.Value): Attribute = {
      val dt = StructType(Seq(StructField("c", StringType), StructField("v", StringType)))
      val metadata = length.fold(Metadata.empty) { n =>
        padding.mark(new MetadataBuilder().putString(
          CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY,
          s"struct<c:char(3),v:varchar($n)>").build(), policy)
      }
      AttributeReference("s", dt, nullable = true, metadata)()
    }
    def merge(children: Attribute*): Attribute =
      Union.mergeChildOutputs(children.map(Seq(_))).head
    def declared(a: Attribute): Option[String] = CharVarcharUtils.getRawTypeString(a.metadata)
    val Seq(raw3, raw10) = Seq(3, 10).map(n => attr(Some(n), padding.Raw))
    val padded3 = attr(Some(3), padding.Padded)
    val string = attr(None, padding.Raw)

    // The same declaration keeps a policy for the values of both children.
    assert(padding.get(merge(raw3, padded3).metadata).contains(padding.Mixed))
    // Different declarations have no common policy, also after widening or restoring the type.
    for (widened <- Seq(merge(raw3, raw10), merge(merge(raw3, raw10), raw10))) {
      assert(declared(widened).contains("struct<c:char(3),v:varchar(10)>"))
      assert(padding.get(widened.metadata).contains(padding.NoCommonDeclaration))
    }
    val restored = merge(merge(raw3, string), raw10)
    assert(declared(restored).contains("struct<c:char(3),v:varchar(3)>"))
    assert(padding.get(restored.metadata).contains(padding.NoCommonDeclaration))
    val removed = merge(string, raw3)
    assert(declared(removed).isEmpty && padding.get(removed.metadata).isEmpty)

    // A union cast that only changes nullability keeps the values and their policy.
    val notNull = StructType(Seq(StructField("x", StringType, nullable = false)))
    val childMetadata = padding.mark(new MetadataBuilder()
      .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, "struct<x:char(3)>")
      .build(), padding.Raw)
    val child = AttributeReference("s", notNull, nullable = true, childMetadata)()
    val castMetadata = Union.coercionCastMetadata(child, notNull.asNullable)
    assert(castMetadata.flatMap(padding.get).contains(padding.Raw))
  }

  test("SPARK-62533: a union merges nested CHAR policies, not other metadata") {
    val padding = CharPaddingMetadata
    val dt = CharType(3, "UTF8_LCASE")
    def output(name: String, nullable: Boolean, policy: padding.Value): Seq[Attribute] = {
      val metadata = new MetadataBuilder()
        .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, dt.catalogString)
        .putString("comment", name).build()
      val field = StructField(name, dt.toStringType, nullable, padding.mark(metadata, policy))
      Seq(AttributeReference("s", StructType(Seq(field)), nullable)())
    }
    val children = Seq(output("left", nullable = false, padding.Raw),
      output("right", nullable = true, padding.Padded))
    val merged = Union.mergeChildOutputs(children).head
    assert(merged.nullable && merged.exprId == children.head.head.exprId)
    assert(merged.dataType === children.map(_.head.dataType).reduce(StructType.unionLikeMerge))
    val field = merged.dataType.asInstanceOf[StructType].fields.head
    assert(field.name == "left" && field.nullable && field.dataType == dt.toStringType)
    assert(field.metadata.getString("comment") == "left")
    assert(padding.get(field.metadata).contains(padding.Mixed))
    assert(Union.mergeChildOutputs(Seq.fill(2)(children.head)).head eq children.head.head)
  }

  test("SPARK-62533: a heterogeneous partial union never acquires a CHAR read policy") {
    val padding = CharPaddingMetadata
    val key = CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY
    val c = new MetadataBuilder().putString(key, "char(3)").putString("comment", "left").build()
    val raw = padding.mark(c, padding.Raw)
    val padded = padding.mark(c, padding.Padded)
    for (other <- Seq(Metadata.empty, new MetadataBuilder().putString(key, "varchar(3)").build(),
        padding.mark(new MetadataBuilder().putString(key, "char(4)").build(), padding.Raw))) {
      for (first <- Seq(c, raw, padding.merge(raw, padded))) {
        val partial = padding.merge(first, other)
        // The persisted schema and its unrelated metadata are unchanged, even for an
        // entirely unmarked partial union. Only the driver remembers the incompatibility.
        assert(partial == c)
        assert(padding.get(partial).contains(padding.NoCommonDeclaration))
        assert(padding.get(padding.merge(raw, partial)).contains(padding.NoCommonDeclaration))
        assert(padding.merge(partial, raw) eq partial)
        val exported = padding.publicSchema(StructType(Seq(StructField("k", StringType,
          metadata = partial))))
        assert(exported("k").metadata == c && padding.get(exported("k").metadata).isEmpty)
      }
    }
  }

  test("nodePatterns declare the DSv2 relation identity tree patterns") {
    val table = new Table {
      override def name(): String = "t"
      override def columns(): Array[Column] =
        Array(Column.create("id", IntegerType))
      override def capabilities(): util.Set[TableCapability] =
        util.Set.of[TableCapability]()
    }

    val relation =
      DataSourceV2Relation.create(table, None, None, CaseInsensitiveStringMap.empty())
    assert(relation.containsPattern(TreePattern.DATA_SOURCE_V2_RELATION))

    val scan = new Scan {
      override def readSchema(): StructType = relation.schema
    }
    val scanRelation = DataSourceV2ScanRelation(relation, scan, relation.output)
    assert(scanRelation.containsPattern(TreePattern.DATA_SOURCE_V2_SCAN_RELATION))
    // The scan leaf must not inherit the pre-pushdown relation's identity pattern from its
    // `relation` field (which is a case-class arg, not a child), so pruning on the two bits
    // stays distinct.
    assert(!scanRelation.containsPattern(TreePattern.DATA_SOURCE_V2_RELATION))
  }
}

private class FakeTableWithSchema(
    tableSchema: StructType = StructType(Seq(StructField("id", IntegerType))))
    extends Table {

  override def name(): String = "fake"
  override def schema(): StructType = tableSchema
  override def capabilities(): java.util.Set[TableCapability] = java.util.Set.of()
}
