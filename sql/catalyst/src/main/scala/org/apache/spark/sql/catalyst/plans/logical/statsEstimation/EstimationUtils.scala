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

package org.apache.spark.sql.catalyst.plans.logical.statsEstimation

import scala.collection.mutable.ArrayBuffer
import scala.math.BigDecimal.RoundingMode

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeMap, AttributeSet, EmptyRow, Expression}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.types.{DecimalType, _}

object EstimationUtils {

  /** Check if each plan has rowCount in its statistics. */
  def rowCountsExist(plans: LogicalPlan*): Boolean =
    plans.forall(_.stats.rowCount.isDefined)

  /** Check if each attribute has column stat in the corresponding statistics. */
  def columnStatsExist(statsAndAttr: (Statistics, Attribute)*): Boolean = {
    statsAndAttr.forall { case (stats, attr) =>
      stats.attributeStats.contains(attr)
    }
  }

  /** Statistics for a Column containing only NULLs. */
  def nullColumnStat(dataType: DataType, rowCount: BigInt): ColumnStat = {
    ColumnStat(distinctCount = Some(0), min = None, max = None, nullCount = Some(rowCount),
      avgLen = Some(dataType.defaultSize), maxLen = Some(dataType.defaultSize))
  }

  /**
   * Updates (scales down) a statistic (eg. number of distinct values) if the number of rows
   * decreases after some operation (such as filter, join). Otherwise keep it unchanged.
   */
  def updateStat(
      oldNumRows: BigInt,
      newNumRows: BigInt,
      oldStatOpt: Option[BigInt],
      updatedStatOpt: Option[BigInt]): Option[BigInt] = {
    if (oldStatOpt.isDefined && updatedStatOpt.isDefined && updatedStatOpt.get > 1 &&
      newNumRows < oldNumRows) {
        // no need to scale down since it is already down to 1
        Some(ceil(BigDecimal(oldStatOpt.get) * BigDecimal(newNumRows) / BigDecimal(oldNumRows)))
    } else {
      updatedStatOpt
    }
  }

  def ceil(bigDecimal: BigDecimal): BigInt = bigDecimal.setScale(0, RoundingMode.CEILING).toBigInt

  /** Get column stats for output attributes. */
  def getOutputMap(inputMap: AttributeMap[ColumnStat], output: Seq[Attribute])
    : AttributeMap[ColumnStat] = {
    AttributeMap(output.flatMap(a => inputMap.get(a).map(a -> _)))
  }

  /**
   * Returns the stats for aliases of child's attributes
   */
  def getAliasStats(
      expressions: Seq[Expression],
      attributeStats: AttributeMap[ColumnStat],
      rowCount: BigInt): Seq[(Attribute, ColumnStat)] = {
    object ReadColumnStat {
      def unapply(e: Expression): Option[ColumnStat] =
        readColumn(e, attributeStats).map(_.readStat)
    }
    expressions.collect {
      // A scan wraps each CHAR column in read-side padding, or under standard CHAR/VARCHAR
      // semantics each CHAR and VARCHAR column in a read-side check. ANALYZE TABLE reads the table
      // through them as well, so the statistics already describe the values they return.
      // Statistics collected otherwise (with padding off, or reported by a connector) can describe
      // shorter values, and more distinct ones: the padding and the checks can make values equal
      // that differ only in trailing spaces. The distinct count is kept as is. See `readColumn`
      // for the casts and the padding above the read, e.g. the cast a union with a STRING adds.
      case alias @ Alias(ReadColumnStat(stat), _) => alias.toAttribute -> stat
      case alias @ Alias(expr: Expression, _) if expr.foldable && expr.deterministic =>
        val value = expr.eval(EmptyRow)
        val size = expr.dataType.defaultSize
        val columnStat = if (value == null) {
          ColumnStat(Some(0), None, None, Some(rowCount), Some(size), Some(size), None, 2)
        } else {
          ColumnStat(Some(1), Some(value), Some(value), Some(0), Some(size), Some(size), None, 2)
        }
        alias.toAttribute -> columnStat
    }
  }

  /**
   * Adjusts the statistics of the CHAR columns of a relation whose scan pads their values, as
   * `getAliasStats` does for the padding above a relation. The padding of a scan is not an
   * expression of the plan, so the relation applies it to its own statistics. When the statistics
   * have a row count, the size is estimated again from the padded lengths, as `ProjectEstimation`
   * estimates the size of the padding projection.
   */
  def padCharColumnStats(stats: Statistics, output: Seq[Attribute]): Statistics = {
    // The raw type of a column is parsed from its metadata only when the column has statistics.
    val padded = if (stats.attributeStats.isEmpty) Nil else output.flatMap { attr =>
      stats.attributeStats.get(attr).flatMap { stat =>
        CharVarcharUtils.getRawType(attr.metadata).collect {
          case CharType(n, _) => attr -> padToCharLength(stat, n)
        }
      }
    }
    if (padded.isEmpty) {
      stats
    } else {
      val paddedSet = AttributeSet(padded.map(_._1))
      val attributeStats = AttributeMap(
        stats.attributeStats.toSeq.filterNot { case (attr, _) => paddedSet.contains(attr) } ++
          padded)
      val sizeInBytes = stats.rowCount.fold(stats.sizeInBytes)(
        getOutputSize(output, _, attributeStats))
      stats.copy(sizeInBytes = sizeInBytes, attributeStats = attributeStats)
    }
  }

  /**
   * Raises the lengths of a column to the length N of the CHAR its non-null values are padded to.
   * A distinct count of 0 means no non-null values, so there is nothing to pad (ANALYZE then stores
   * the type's default size as the lengths). The distinct count is left as is. It is too high only
   * when stored values differ just in trailing spaces, which the padding makes equal.
   */
  private def padToCharLength(stat: ColumnStat, n: Int): ColumnStat = {
    if (stat.distinctCount.contains(BigInt(0))) {
      stat
    } else {
      stat.copy(avgLen = stat.avgLen.map(_.max(n)), maxLen = stat.maxLen.map(_.max(n)))
    }
  }

  /**
   * Bounds the maximum length of a column by the length N that a read-side check allows, unless
   * the column has no non-null values (see `padToCharLength`). The check fails on values that are
   * longer than N after trimming trailing spaces, so it returns at most N characters, also where
   * the statistics show longer values or no maximum length.
   */
  private def maxLenAtMost(stat: ColumnStat, n: Int): ColumnStat = {
    if (stat.distinctCount.contains(BigInt(0))) {
      stat
    } else {
      stat.copy(maxLen = Some(stat.maxLen.fold(n.toLong)(_.min(n))))
    }
  }

  /**
   * A column that an expression reads (see `readColumn`), with the column's statistics, which a
   * read-side check bounds, and the length N of the CHAR that the expression pads the column's
   * values to, if any.
   */
  private[statsEstimation] case class ColumnRead(
      attr: Attribute,
      stat: ColumnStat,
      padTo: Option[Int]) {
    /**
     * Whether the expression pads the values, through the read-side padding or CHAR check or
     * through an rpad or a cast to CHAR that `CharVarcharWidening` matches.
     */
    def padded: Boolean = padTo.isDefined

    /**
     * The statistics of the expression: the column's, with the lengths raised to at least N
     * unless the column has no non-null values.
     */
    def readStat: ColumnStat = padTo.fold(stat)(padToCharLength(stat, _))

    /**
     * Whether the statistics show that the non-null values of the expression have at most n
     * characters: there are none (a distinct count of 0), or the maximum length, raised to N, is
     * at most n.
     */
    def fitsIn(n: Int): Boolean = stat.distinctCount.contains(BigInt(0)) ||
      stat.maxLen.exists(maxLen => padTo.fold(maxLen)(maxLen.max(_)) <= n)
  }

  /**
   * Returns the column that an expression reads and its statistics, through any of: the read-side
   * padding or check of a CHAR or VARCHAR column, a cast to a STRING of the same collation (see
   * `CharVarcharUtils.stripCastToPlainString`), and an rpad or a cast that
   * `CharVarcharUtils.CharVarcharWidening` matches, such as one a comparison or a union adds. Such
   * an rpad or cast to length N is followed only if the statistics show that the values fit in N
   * characters, since an rpad truncates longer ones and a cast trims their trailing spaces. An
   * rpad or a cast that pads to N also needs them
   * to fit in the declared length M of the value, or in the length it is padded to already: a
   * longer value, written without a length check, can become equal to a shorter one that it
   * extends with trailing spaces. Returns None if the expression reads no column through these,
   * the column has no statistics, or the values do not fit.
   */
  private[statsEstimation] def readColumn(
      e: Expression,
      attributeStats: AttributeMap[ColumnStat]): Option[ColumnRead] = {
    def through(
        child: Expression,
        n: Int,
        padsToLength: Boolean,
        fitLength: ColumnRead => Option[Int]): Option[ColumnRead] =
      readColumn(child, attributeStats).collect {
        case read if fitLength(read).forall(read.fitsIn) => read.copy(
          padTo = if (padsToLength) Some(read.padTo.fold(n)(_.max(n))) else read.padTo)
      }
    e match {
      // Every read ends at a column with statistics. Without any, skip the type checks, which can
      // parse the CHAR or VARCHAR type in an attribute's metadata.
      case _ if attributeStats.isEmpty => None
      case attr: Attribute =>
        attributeStats.get(attr).map(ColumnRead(attr, _, padTo = None))
      // The read-side padding leaves values longer than N as they are.
      case CharVarcharUtils.ReadSidePadding(child, n) =>
        through(child, n, padsToLength = true, _ => None)
      // The other match is a read-side check, which returns at most N characters.
      case CharVarcharUtils.ReadSidePaddingOrCheck(child, n, padsToLength) =>
        through(child, n, padsToLength, _ => None).map { read =>
          read.copy(stat = maxLenAtMost(read.stat, n))
        }
      case CharVarcharUtils.CharVarcharWidening(child, n, padsToLength, m) =>
        through(child, n, padsToLength, read =>
          Some(if (padsToLength) read.padTo.fold(m)(_.max(m)).min(n) else n))
      case _ =>
        val uncast = CharVarcharUtils.stripCastToPlainString(e)
        if (uncast eq e) None else readColumn(uncast, attributeStats)
    }
  }

  def getSizePerRow(
      attributes: Seq[Attribute],
      attrStats: AttributeMap[ColumnStat] = AttributeMap(Nil)): BigInt = {
    // We assign a generic overhead for a Row object, the actual overhead is different for different
    // Row format.
    8 + attributes.map { attr =>
      if (attrStats.get(attr).map(_.avgLen.isDefined).getOrElse(false)) {
        attr.dataType match {
          case _: StringType =>
            // UTF8String: base + offset + numBytes
            attrStats(attr).avgLen.get + 8 + 4
          case _ =>
            attrStats(attr).avgLen.get
        }
      } else {
        attr.dataType.defaultSize
      }
    }.sum
  }

  def getOutputSize(
      attributes: Seq[Attribute],
      outputRowCount: BigInt,
      attrStats: AttributeMap[ColumnStat] = AttributeMap(Nil)): BigInt = {
    // Output size can't be zero, or sizeInBytes of BinaryNode will also be zero
    // (simple computation of statistics returns product of children).
    if (outputRowCount > 0) outputRowCount * getSizePerRow(attributes, attrStats) else 1
  }

  /**
   * Whether a column of this type can be estimated with an equi-height histogram: the types
   * whose values [[toDouble]] converts. A DSv2 connector can report a histogram for any type.
   */
  def canEstimateWithHistogram(dataType: DataType): Boolean = canConvertToDouble(dataType)

  /**
   * Whether [[toDouble]] and [[fromDouble]] convert values of this type. The min/max of other
   * types, e.g. nanosecond timestamps, give no numeric value range, even when they are known.
   */
  def canConvertToDouble(dataType: DataType): Boolean = dataType match {
    case _: NumericType | DateType | TimestampType | TimestampNTZType | _: TimeType |
         _: AnsiIntervalType | BooleanType => true
    case _ => false
  }

  /**
   * For simplicity we use Double to unify operations for data types whose min/max values can be
   * represented as numbers, e.g. Boolean can be represented as 0 (false) or 1 (true).
   * The two methods below are the contract of conversion.
   */
  def toDouble(value: Any, dataType: DataType): Double = {
    dataType match {
      case BooleanType => if (value.asInstanceOf[Boolean]) 1 else 0
      case _ if canConvertToDouble(dataType) => value.toString.toDouble
    }
  }

  def fromDouble(double: Double, dataType: DataType): Any = {
    dataType match {
      case BooleanType => double.toInt == 1
      case DateType | _: YearMonthIntervalType => double.toInt
      case TimestampType | TimestampNTZType | _: TimeType | _: DayTimeIntervalType => double.toLong
      case ByteType => double.toByte
      case ShortType => double.toShort
      case IntegerType => double.toInt
      case LongType => double.toLong
      case FloatType => double.toFloat
      case DoubleType => double
      case _: DecimalType => Decimal(double)
    }
  }

  /**
   * Returns the index of the first bin into which the given value falls for a specified
   * numeric equi-height histogram.
   */
  private def findFirstBinForValue(value: Double, bins: Array[HistogramBin]): Int = {
    var i = 0
    while ((i < bins.length) && (value > bins(i).hi)) {
      i += 1
    }
    i
  }

  /**
   * Returns the index of the last bin into which the given value falls for a specified
   * numeric equi-height histogram.
   */
  private def findLastBinForValue(value: Double, bins: Array[HistogramBin]): Int = {
    var i = bins.length - 1
    while ((i >= 0) && (value < bins(i).lo)) {
      i -= 1
    }
    i
  }

  /**
   * Returns the possibility of the given histogram bin holding values within the given range
   * [lowerBound, upperBound].
   */
  private def binHoldingRangePossibility(
      upperBound: Double,
      lowerBound: Double,
      bin: HistogramBin): Double = {
    assert(bin.lo <= lowerBound && lowerBound <= upperBound && upperBound <= bin.hi)
    if (bin.hi == bin.lo) {
      // the entire bin is covered in the range
      1.0
    } else if (upperBound == lowerBound) {
      // set percentage to 1/NDV
      1.0 / bin.ndv.toDouble
    } else {
      // Use proration since the range falls inside this bin.
      math.min((upperBound - lowerBound) / (bin.hi - bin.lo), 1.0)
    }
  }

  /**
   * Returns the number of histogram bins holding values within the given range
   * [lowerBound, upperBound].
   *
   * Note that the returned value is double type, because the range boundaries usually occupy a
   * portion of a bin. An extreme case is [value, value] which is generated by equal predicate
   * `col = value`, we can get higher accuracy by allowing returning portion of histogram bins.
   *
   * @param upperBound the highest value of the given range
   * @param upperBoundInclusive whether the upperBound is included in the range
   * @param lowerBound the lowest value of the given range
   * @param lowerBoundInclusive whether the lowerBound is included in the range
   * @param bins an array of bins for a given numeric equi-height histogram
   */
  def numBinsHoldingRange(
      upperBound: Double,
      upperBoundInclusive: Boolean,
      lowerBound: Double,
      lowerBoundInclusive: Boolean,
      bins: Array[HistogramBin]): Double = {
    assert(bins.head.lo <= lowerBound && lowerBound <= upperBound && upperBound <= bins.last.hi,
      "Given range does not fit in the given histogram.")
    assert(upperBound != lowerBound || upperBoundInclusive || lowerBoundInclusive,
      s"'$lowerBound < value < $upperBound' is an invalid range.")

    val upperBinIndex = if (upperBoundInclusive) {
      findLastBinForValue(upperBound, bins)
    } else {
      findFirstBinForValue(upperBound, bins)
    }
    val lowerBinIndex = if (lowerBoundInclusive) {
      findFirstBinForValue(lowerBound, bins)
    } else {
      findLastBinForValue(lowerBound, bins)
    }
    assert(lowerBinIndex <= upperBinIndex, "Invalid histogram data.")


    if (lowerBinIndex == upperBinIndex) {
      binHoldingRangePossibility(upperBound, lowerBound, bins(lowerBinIndex))
    } else {
      // Computes the occupied portion of bins of the upperBound and lowerBound.
      val lowerBin = bins(lowerBinIndex)
      val lowerPart = binHoldingRangePossibility(lowerBin.hi, lowerBound, lowerBin)

      val higherBin = bins(upperBinIndex)
      val higherPart = binHoldingRangePossibility(upperBound, higherBin.lo, higherBin)

      // The total number of bins is lowerPart + higherPart + bins between them
      lowerPart + higherPart + upperBinIndex - lowerBinIndex - 1
    }
  }

  /**
   * Returns overlapped ranges between two histograms, in the given value range
   * [lowerBound, upperBound].
   */
  def getOverlappedRanges(
    leftHistogram: Histogram,
    rightHistogram: Histogram,
    lowerBound: Double,
    upperBound: Double): Seq[OverlappedRange] = {
    val overlappedRanges = new ArrayBuffer[OverlappedRange]()
    // Only bins whose range intersect [lowerBound, upperBound] have join possibility.
    val leftBins = leftHistogram.bins
      .filter(b => b.lo <= upperBound && b.hi >= lowerBound)
    val rightBins = rightHistogram.bins
      .filter(b => b.lo <= upperBound && b.hi >= lowerBound)

    leftBins.foreach { lb =>
      rightBins.foreach { rb =>
        val (left, leftHeight) = trimBin(lb, leftHistogram.height, lowerBound, upperBound)
        val (right, rightHeight) = trimBin(rb, rightHistogram.height, lowerBound, upperBound)
        // Only collect overlapped ranges.
        if (left.lo <= right.hi && left.hi >= right.lo) {
          // Collect overlapped ranges.
          val range = if (right.lo >= left.lo && right.hi >= left.hi) {
            // Case1: the left bin is "smaller" than the right bin
            //      left.lo            right.lo     left.hi          right.hi
            // --------+------------------+------------+----------------+------->
            if (left.hi == right.lo) {
              // The overlapped range has only one value.
              OverlappedRange(
                lo = right.lo,
                hi = right.lo,
                leftNdv = 1,
                rightNdv = 1,
                leftNumRows = leftHeight / left.ndv,
                rightNumRows = rightHeight / right.ndv
              )
            } else {
              val leftRatio = (left.hi - right.lo) / (left.hi - left.lo)
              val rightRatio = (left.hi - right.lo) / (right.hi - right.lo)
              OverlappedRange(
                lo = right.lo,
                hi = left.hi,
                leftNdv = left.ndv * leftRatio,
                rightNdv = right.ndv * rightRatio,
                leftNumRows = leftHeight * leftRatio,
                rightNumRows = rightHeight * rightRatio
              )
            }
          } else if (right.lo <= left.lo && right.hi <= left.hi) {
            // Case2: the left bin is "larger" than the right bin
            //      right.lo           left.lo      right.hi         left.hi
            // --------+------------------+------------+----------------+------->
            if (right.hi == left.lo) {
              // The overlapped range has only one value.
              OverlappedRange(
                lo = right.hi,
                hi = right.hi,
                leftNdv = 1,
                rightNdv = 1,
                leftNumRows = leftHeight / left.ndv,
                rightNumRows = rightHeight / right.ndv
              )
            } else {
              val leftRatio = (right.hi - left.lo) / (left.hi - left.lo)
              val rightRatio = (right.hi - left.lo) / (right.hi - right.lo)
              OverlappedRange(
                lo = left.lo,
                hi = right.hi,
                leftNdv = left.ndv * leftRatio,
                rightNdv = right.ndv * rightRatio,
                leftNumRows = leftHeight * leftRatio,
                rightNumRows = rightHeight * rightRatio
              )
            }
          } else if (right.lo >= left.lo && right.hi <= left.hi) {
            // Case3: the left bin contains the right bin
            //      left.lo            right.lo     right.hi         left.hi
            // --------+------------------+------------+----------------+------->
            val leftRatio = (right.hi - right.lo) / (left.hi - left.lo)
            OverlappedRange(
              lo = right.lo,
              hi = right.hi,
              leftNdv = left.ndv * leftRatio,
              rightNdv = right.ndv.toDouble,
              leftNumRows = leftHeight * leftRatio,
              rightNumRows = rightHeight
            )
          } else {
            assert(right.lo <= left.lo && right.hi >= left.hi)
            // Case4: the right bin contains the left bin
            //      right.lo           left.lo      left.hi          right.hi
            // --------+------------------+------------+----------------+------->
            val rightRatio = (left.hi - left.lo) / (right.hi - right.lo)
            OverlappedRange(
              lo = left.lo,
              hi = left.hi,
              leftNdv = left.ndv.toDouble,
              rightNdv = right.ndv * rightRatio,
              leftNumRows = leftHeight,
              rightNumRows = rightHeight * rightRatio
            )
          }
          overlappedRanges += range
        }
      }
    }
    overlappedRanges.toSeq
  }

  /**
   * Given an original bin and a value range [lowerBound, upperBound], returns the trimmed part
   * of the bin in that range and its number of rows.
   * @param bin the input histogram bin.
   * @param height the number of rows of the given histogram bin inside an equi-height histogram.
   * @param lowerBound lower bound of the given range.
   * @param upperBound upper bound of the given range.
   * @return trimmed part of the given bin and its number of rows.
   */
  def trimBin(bin: HistogramBin, height: Double, lowerBound: Double, upperBound: Double)
  : (HistogramBin, Double) = {
    val (lo, hi) = if (bin.lo <= lowerBound && bin.hi >= upperBound) {
      //       bin.lo          lowerBound     upperBound      bin.hi
      // --------+------------------+------------+-------------+------->
      (lowerBound, upperBound)
    } else if (bin.lo <= lowerBound && bin.hi >= lowerBound) {
      //       bin.lo          lowerBound      bin.hi      upperBound
      // --------+------------------+------------+-------------+------->
      (lowerBound, bin.hi)
    } else if (bin.lo <= upperBound && bin.hi >= upperBound) {
      //    lowerBound            bin.lo     upperBound       bin.hi
      // --------+------------------+------------+-------------+------->
      (bin.lo, upperBound)
    } else {
      //    lowerBound            bin.lo        bin.hi     upperBound
      // --------+------------------+------------+-------------+------->
      assert(bin.lo >= lowerBound && bin.hi <= upperBound)
      (bin.lo, bin.hi)
    }

    if (hi == lo) {
      // Note that bin.hi == bin.lo also falls into this branch.
      (HistogramBin(lo, hi, 1), height / bin.ndv)
    } else {
      assert(bin.hi != bin.lo)
      val ratio = (hi - lo) / (bin.hi - bin.lo)
      (HistogramBin(lo, hi, math.ceil(bin.ndv * ratio).toLong), height * ratio)
    }
  }

  /**
   * A join between two equi-height histograms may produce multiple overlapped ranges.
   * Each overlapped range is produced by a part of one bin in the left histogram and a part of
   * one bin in the right histogram.
   * @param lo lower bound of this overlapped range.
   * @param hi higher bound of this overlapped range.
   * @param leftNdv ndv in the left part.
   * @param rightNdv ndv in the right part.
   * @param leftNumRows number of rows in the left part.
   * @param rightNumRows number of rows in the right part.
   */
  case class OverlappedRange(
    lo: Double,
    hi: Double,
    leftNdv: Double,
    rightNdv: Double,
    leftNumRows: Double,
    rightNumRows: Double)
}
