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

package org.apache.spark.sql.execution.stat

import java.util.Locale

import org.apache.spark.internal.Logging
import org.apache.spark.sql.Column
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.classic.{DataFrame, Dataset, ExpressionUtils}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.ArrayImplicits._

object StatFunctions extends Logging {

  /**
   * Calculates the approximate quantiles of multiple numerical columns of a DataFrame in one pass.
   *
   * The result of this algorithm has the following deterministic bound:
   * If the DataFrame has N elements and if we request the quantile at probability `p` up to error
   * `err`, then the algorithm will return a sample `x` from the DataFrame so that the *exact* rank
   * of `x` is close to (p * N).
   * More precisely,
   *
   *   floor((p - err) * N) <= rank(x) <= ceil((p + err) * N).
   *
   * This method implements a variation of the Greenwald-Khanna algorithm (with some speed
   * optimizations).
   * The algorithm was first present in <a href="https://doi.org/10.1145/375663.375670">
   * Space-efficient Online Computation of Quantile Summaries</a> by Greenwald and Khanna.
   *
   * @param df the dataframe
   * @param cols numerical columns of the dataframe
   * @param probabilities a list of quantile probabilities
   *   Each number must belong to [0, 1].
   *   For example 0 is the minimum, 0.5 is the median, 1 is the maximum.
   * @param relativeError The relative target precision to achieve (greater than or equal 0).
   *   If set to zero, the exact quantiles are computed, which could be very expensive.
   *   Note that values greater than 1 are accepted but give the same result as 1.
   *
   * @return for each column, returns the requested approximations
   *
   * @note null and NaN values will be ignored in numerical columns before calculation. For
   *   a column only containing null or NaN values, an empty array is returned.
   *
   * @note TIME columns are also supported. Their quantiles are computed and returned as
   *   seconds since midnight (with a fractional part preserving full nanosecond-of-day
   *   precision), not as TIME values.
   */
  def multipleApproxQuantiles(
      df: DataFrame,
      cols: Seq[String],
      probabilities: Seq[Double],
      relativeError: Double): Seq[Seq[Double]] = {
    require(relativeError >= 0,
      s"Relative Error must be non-negative but got $relativeError")
    require(probabilities.forall(p => p >= 0 && p <= 1.0),
      "percentile should be in the range [0.0, 1.0]")
    val columns: Seq[Column] = cols.map { colName =>
      val field = df.resolve(colName)
      require(field.dataType.isInstanceOf[NumericType] || field.dataType.isInstanceOf[TimeType],
        s"Quantile calculation for column $colName with data type ${field.dataType}" +
        " is not supported.")
      if (field.dataType.isInstanceOf[TimeType]) {
        // TimeType -> LongType truncates to whole seconds (Cast.timeToLong). Route through
        // DecimalType(14, 9) instead, which preserves the full nanosecond-of-day value.
        col(colName).cast(DecimalType(14, 9)).cast(DoubleType)
      } else {
        col(colName).cast(DoubleType)
      }
    }

    // approx_percentile needs integer accuracy
    val accuracy = if (relativeError == 0.0) {
      Int.MaxValue
    } else {
      val raw = (1.0 / relativeError).ceil.toLong
      math.max(1, math.min(Int.MaxValue, raw)).toInt
    }

    val results = Array.fill(cols.size)(Seq.empty[Double])
    df.select(posexplode(array(columns: _*)).as(Seq("index", "value")))
      .where(!isnull(col("value")) && !isnan(col("value")))
      .groupBy("index")
      .agg(approx_percentile(col("value"), lit(probabilities), lit(accuracy)))
      .collect()
      .foreach { row =>
        val index = row.getInt(0)
        val quantiles = row.getSeq[Double](1)
        results(index) = quantiles
      }
    results.toImmutableArraySeq
  }

  /** Calculate the Pearson Correlation Coefficient for the given columns */
  def pearsonCorrelation(df: DataFrame, cols: Seq[String]): Double = {
    calculateCorrImpl(df, cols).head().getDouble(0)
  }

  private[sql] def calculateCorrImpl(
    df: DataFrame,
    cols: Seq[String],
    method: String = "pearson"): DataFrame = {
    require(method == "pearson", "Currently only the calculation of the Pearson Correlation " +
      "coefficient is supported.")
    require(cols.length == 2,
      "Currently correlation calculation is supported between two columns.")

    val Seq(col1, col2) = cols.map { c =>
      val dataType = df.resolve(c).dataType
      require(dataType.isInstanceOf[NumericType],
        "Currently correlation calculation for columns with dataType " +
          s"${dataType.catalogString} not supported.")
      when(isnull(col(c)), lit(0.0))
        .otherwise(col(c).cast(DoubleType))
    }
    val correlation = corr(col1, col2)
    df.select(
      when(isnull(correlation), lit(Double.NaN))
        .otherwise(correlation)
        .as("corr")
    )
  }

  /**
   * Calculate the covariance of two numerical columns of a DataFrame.
   * @param df The DataFrame
   * @param cols the column names
   * @return the covariance of the two columns.
   */
  def calculateCov(df: DataFrame, cols: Seq[String]): Double = {
    calculateCovImpl(df, cols).head().getDouble(0)
  }

  private[sql] def calculateCovImpl(df: DataFrame, cols: Seq[String]): DataFrame = {
    require(cols.length == 2,
      "Currently covariance calculation is supported between two columns.")
    val Seq(col1, col2) = cols.map { c =>
      val dataType = df.resolve(c).dataType
      require(dataType.isInstanceOf[NumericType],
        "Currently covariance calculation for columns with dataType " +
          s"${dataType.catalogString} not supported.")
      when(isnull(col(c)), lit(0.0))
        .otherwise(col(c).cast(DoubleType))
    }
    val covariance = covar_samp(col1, col2)
    df.select(
      when(isnull(covariance), lit(0.0))
        .otherwise(covariance)
        .as("cov")
    )
  }

  /** Generate a table of frequencies for the elements of two columns. */
  def crossTabulate(df: DataFrame, col1: String, col2: String): DataFrame = {
    // The pivot value of a non-null value is computed by crossTabulatePivotValue, which decodes
    // the value into a Java String, turning each ill-formed UTF-8 subsequence into U+FFFD, before
    // it removes the backticks. So values that decode to the same text share one column, as they
    // share its name, and removing a backtick does not join the bytes around it.
    val pivotValue = ExpressionUtils.column(StaticInvoke(
      StatFunctions.getClass,
      StringType,
      "crossTabulatePivotValue",
      Seq(ExpressionUtils.expression(castToString(df, col2)))))
    df.groupBy(
      when(isnull(col(col1)), "null")
        .otherwise(castToString(df, col1))
        .as(s"${col1}_$col2")
    ).pivot(
      when(isnull(col(col2)), "null")
        .otherwise(pivotValue)
    ).count().na.fill(0L)
  }

  /**
   * The cast of a column of `df` to STRING, for an operation that casts a caller's column itself.
   * `Column.cast` tags its cast as written by the user, and a cast of a FILE that a user writes
   * reads the file. So the cast of a FILE column is built without that tag: it fails at analysis,
   * as a cast of a FILE to STRING that no user wrote, before any file is read.
   */
  private def castToString(df: DataFrame, name: String): Column = {
    val isFile = df.queryExecution.analyzed
      .resolveQuoted(name, df.sparkSession.sessionState.analyzer.resolver)
      .exists(_.dataType.isInstanceOf[FileType])
    if (isFile) {
      ExpressionUtils.column(Cast(ExpressionUtils.expression(col(name)), StringType))
    } else {
      col(name).cast("string")
    }
  }

  /**
   * The pivot value of `crossTabulate` for a non-null value of its second column cast to STRING:
   * the value decoded into a Java String, which turns each ill-formed UTF-8 subsequence into
   * U+FFFD, without its backticks, encoded as UTF-8.
   */
  def crossTabulatePivotValue(value: UTF8String): UTF8String =
    UTF8String.fromString(value.toString.replace("`", ""))

  /** Calculate selected summary statistics for a dataset */
  def summary(ds: Dataset[_], statistics: Seq[String]): DataFrame = {
    val selectedStatistics = if (statistics.nonEmpty) {
      statistics.toArray
    } else {
      Array("count", "mean", "stddev", "min", "25%", "50%", "75%", "max")
    }

    val percentiles = selectedStatistics.filter(a => a.endsWith("%")).map { p =>
      try {
        p.stripSuffix("%").toDouble / 100.0
      } catch {
        case e: NumberFormatException =>
          throw QueryExecutionErrors.cannotParseStatisticAsPercentileError(p, e)
      }
    }
    require(percentiles.forall(p => p >= 0 && p <= 1), "Percentiles must be in the range [0, 1]")

    var mapColumns = Seq.empty[Column]
    var columnNames = Seq.empty[String]

    ds.schema.fields.foreach { field =>
      if (field.dataType.isInstanceOf[NumericType] || field.dataType.isInstanceOf[StringType] ||
          field.dataType.isInstanceOf[TimeType]) {
        val column = col(field.name)
        var casted = column
        if (field.dataType.isInstanceOf[StringType]) {
          casted = column.try_cast(DoubleType)
        }
        // avg/stddev require a numeric input; TIME has no meaningful numeric mean, so those
        // statistics are left null for TIME columns. percentile_approx supports TimeType
        // directly and returns a typed TIME result, so `casted` (== the raw column) is used as-is.
        val isTimeColumn = field.dataType.isInstanceOf[TimeType]

        val percentilesCol = if (percentiles.nonEmpty) {
          percentile_approx(casted, lit(percentiles),
            lit(ApproximatePercentile.DEFAULT_PERCENTILE_ACCURACY))
        } else null

        var aggColumns = Seq.empty[Column]
        var percentileIndex = 0
        selectedStatistics.foreach { stats =>
          aggColumns :+= lit(stats)

          stats.toLowerCase(Locale.ROOT) match {
            case "count" => aggColumns :+= count(column)

            case "count_distinct" => aggColumns :+= count_distinct(column)

            case "approx_count_distinct" => aggColumns :+= approx_count_distinct(column)

            case "mean" =>
              aggColumns :+= (if (isTimeColumn) lit(null).cast(StringType) else avg(casted))

            case "stddev" =>
              aggColumns :+= (if (isTimeColumn) lit(null).cast(StringType) else stddev(casted))

            case "min" => aggColumns :+= min(column)

            case "max" => aggColumns :+= max(column)

            case percentile if percentile.endsWith("%") =>
              aggColumns :+= get(percentilesCol, lit(percentileIndex))
              percentileIndex += 1

            case _ => throw QueryExecutionErrors.statisticNotRecognizedError(stats)
          }
        }

        // map { "count" -> "1024", "min" -> "1.0", ... }
        mapColumns :+= map(aggColumns.map(_.cast(StringType)): _*).as(field.name)
        columnNames :+= field.name
      }
    }

    if (mapColumns.isEmpty) {
      ds.sparkSession.createDataFrame(selectedStatistics.map(Tuple1.apply).toImmutableArraySeq)
        .withColumnRenamed("_1", "summary")
    } else {
      val valueColumns = columnNames.map { columnName =>
        element_at(col(columnName), col("summary")).as(columnName)
      }
      import org.apache.spark.util.ArrayImplicits._
      ds.select(mapColumns: _*)
        .withColumn("summary", explode(lit(selectedStatistics)))
        .select((Array(col("summary")) ++ valueColumns).toImmutableArraySeq: _*)
    }
  }
}
