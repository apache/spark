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

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.analysis.MultiInstanceRelation
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap, AttributeReference, Expression}
import org.apache.spark.sql.catalyst.plans.logical.{ColumnStat, LeafNode, LogicalPlan, Statistics}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{CharType, IntegerType, StringType, StructField, StructType, VarcharType}


trait StatsEstimationTestBase extends SparkFunSuite {

  var originalCBOValue: Boolean = false
  var originalPlanStatsValue: Boolean = false
  // Confs that the estimates under test depend on, pinned to their defaults: the CHAR/VARCHAR
  // modes (read-side padding and the estimate of explicit rpad depend on them; `firstClassRead`
  // turns one on), and the propagation of distinct keys (uniqueness depends on it).
  private val pinnedConfs = Seq(
    SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO -> false,
    SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS -> false,
    SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING -> false,
    SQLConf.PROPAGATE_DISTINCT_KEYS_ENABLED -> true)
  private var originalPinnedValues: Seq[Boolean] = Nil

  override def beforeAll(): Unit = {
    super.beforeAll()
    // Enable stats estimation based on CBO.
    originalCBOValue = SQLConf.get.getConf(SQLConf.CBO_ENABLED)
    originalPlanStatsValue = SQLConf.get.getConf(SQLConf.PLAN_STATS_ENABLED)
    SQLConf.get.setConf(SQLConf.CBO_ENABLED, true)
    originalPinnedValues = pinnedConfs.map { case (conf, _) => SQLConf.get.getConf(conf) }
    pinnedConfs.foreach { case (conf, value) => SQLConf.get.setConf(conf, value) }
  }

  override def afterAll(): Unit = {
    SQLConf.get.setConf(SQLConf.CBO_ENABLED, originalCBOValue)
    SQLConf.get.setConf(SQLConf.PLAN_STATS_ENABLED, originalPlanStatsValue)
    pinnedConfs.zip(originalPinnedValues).foreach { case ((conf, _), value) =>
      SQLConf.get.setConf(conf, value)
    }
    super.afterAll()
  }

  def getColSize(attribute: Attribute, colStat: ColumnStat): Long = attribute.dataType match {
    // For UTF8String: base + offset + numBytes
    case _: StringType => colStat.avgLen.getOrElse(attribute.dataType.defaultSize.toLong) + 8 + 4
    case _ => colStat.avgLen.getOrElse(attribute.dataType.defaultSize)
  }

  def attr(colName: String): AttributeReference = AttributeReference(colName, IntegerType)()

  /** A CHAR(n) column as a table scan outputs it, before read-side padding. */
  def charAttr(colName: String, n: Int): AttributeReference =
    DataTypeUtils.toAttribute(CharVarcharUtils.replaceCharVarcharWithStringInSchema(
      StructType(Seq(StructField(colName, CharType(n))))).head)

  /**
   * A VARCHAR(n) column as a table scan outputs it when CHAR and VARCHAR are not first-class
   * types; `firstClassRead` gives the read its VARCHAR type.
   */
  def varcharAttr(colName: String, n: Int): AttributeReference =
    DataTypeUtils.toAttribute(CharVarcharUtils.replaceCharVarcharWithStringInSchema(
      StructType(Seq(StructField(colName, VarcharType(n))))).head)

  /**
   * A CHAR or VARCHAR scan column as a scan reads it when CHAR and VARCHAR are first-class types:
   * in a read-side check under standard semantics, and under `preserveCharVarcharTypeInfo` alone
   * in the read-side padding for CHAR and as is for VARCHAR. The read has the CHAR or VARCHAR type.
   */
  def firstClassRead(attr: Attribute, standardSemantics: Boolean): Expression = {
    val conf = SQLConf.get.clone()
    conf.setConf(if (standardSemantics) SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS
      else SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO, true)
    // The scan column has the CHAR or VARCHAR type, which the read keeps.
    val column = attr.withDataType(
      CharVarcharUtils.getRawType(attr.metadata).getOrElse(fail(s"not CHAR or VARCHAR: $attr")))
    SQLConf.withExistingConf(conf)(CharVarcharUtils.addPaddingForScan(column))
  }

  /** A CHAR or VARCHAR scan column wrapped as standard CHAR/VARCHAR semantics read it. */
  def readSideCheck(attr: Attribute): Expression = firstClassRead(attr, standardSemantics = true)

  /** Convert (column name, column stat) pairs to an AttributeMap based on plan output. */
  def toAttributeMap(colStats: Seq[(String, ColumnStat)], plan: LogicalPlan)
    : AttributeMap[ColumnStat] = {
    val nameToAttr: Map[String, Attribute] = plan.output.map(a => (a.name, a)).toMap
    AttributeMap(colStats.map(kv => nameToAttr(kv._1) -> kv._2))
  }

  /** Get a test ColumnStat with given distinctCount and nullCount */
  def rangeColumnStat(distinctCount: Int, nullCount: Int): ColumnStat =
    ColumnStat(distinctCount = Some(distinctCount),
      min = Some(1), max = Some(distinctCount),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4))
}

/**
 * This class is used for unit-testing. It's a logical plan whose output and stats are passed in.
 */
case class StatsTestPlan(
    outputList: Seq[Attribute],
    rowCount: BigInt,
    attributeStats: AttributeMap[ColumnStat],
    size: Option[BigInt] = None) extends LeafNode with MultiInstanceRelation {
  override def output: Seq[Attribute] = outputList
  override def computeStats(): Statistics = Statistics(
    // If sizeInBytes is useless in testing, we just use a fake value
    sizeInBytes = size.getOrElse(Int.MaxValue),
    rowCount = Some(rowCount),
    attributeStats = attributeStats)
  override def newInstance(): LogicalPlan = copy(outputList = outputList.map(_.newInstance()))
}
