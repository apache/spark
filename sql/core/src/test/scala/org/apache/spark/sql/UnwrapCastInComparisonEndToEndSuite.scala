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

package org.apache.spark.sql

import java.time.{LocalDate, LocalDateTime, ZoneId}

import org.apache.spark.sql.catalyst.expressions.IntegralLiteralTestUtils.{negativeInt, positiveInt}
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.Decimal

class UnwrapCastInComparisonEndToEndSuite extends SharedSparkSession {
  import testImplicits._

  val t = "test_table"

  test("cases when literal is max") {
    withTable(t) {
      Seq[(Integer, java.lang.Short, java.lang.Float)](
        (1, 100.toShort, 3.14.toFloat),
        (2, Short.MaxValue, Float.NaN),
        (3, Short.MinValue, Float.PositiveInfinity),
        (4, 0.toShort, Float.MaxValue),
        (5, null, null))
        .toDF("c1", "c2", "c3").write.saveAsTable(t)
      val df = spark.table(t)

      val lit = Short.MaxValue.toInt
      checkAnswer(df.where(s"c2 > $lit").select("c1"), Seq.empty)
      checkAnswer(df.where(s"c2 >= $lit").select("c1"), Row(2))
      checkAnswer(df.where(s"c2 == $lit").select("c1"), Row(2))
      checkAnswer(df.where(s"c2 <=> $lit").select("c1"), Row(2))
      checkAnswer(df.where(s"c2 != $lit").select("c1"), Row(1) :: Row(3) :: Row(4) :: Nil)
      checkAnswer(df.where(s"c2 <= $lit").select("c1"), Row(1) :: Row(2) :: Row(3) :: Row(4) :: Nil)
      checkAnswer(df.where(s"c2 < $lit").select("c1"), Row(1) :: Row(3) :: Row(4) :: Nil)

      checkAnswer(df.where(s"c3 > double('nan')").select("c1"), Seq.empty)
      checkAnswer(df.where(s"c3 >= double('nan')").select("c1"), Row(2))
      checkAnswer(df.where(s"c3 == double('nan')").select("c1"), Row(2))
      checkAnswer(df.where(s"c3 <=> double('nan')").select("c1"), Row(2))
      checkAnswer(df.where(s"c3 != double('nan')").select("c1"), Row(1) :: Row(3) :: Row(4) :: Nil)
      checkAnswer(df.where(s"c3 <= double('nan')").select("c1"),
        Row(1) :: Row(2) :: Row(3) :: Row(4) :: Nil)
      checkAnswer(df.where(s"c3 < double('nan')").select("c1"), Row(1) :: Row(3) :: Row(4) :: Nil)
    }
  }

  test("cases when literal is > max") {
    withTable(t) {
      Seq[(Integer, java.lang.Short)](
        (1, 100.toShort),
        (2, Short.MaxValue),
        (3, null))
        .toDF("c1", "c2").write.saveAsTable(t)
      val df = spark.table(t)
      val lit = positiveInt
      checkAnswer(df.where(s"c2 > $lit").select("c1"), Seq.empty)
      checkAnswer(df.where(s"c2 >= $lit").select("c1"), Seq.empty)
      checkAnswer(df.where(s"c2 == $lit").select("c1"), Seq.empty)
      checkAnswer(df.where(s"c2 <=> $lit").select("c1"), Seq.empty)
      checkAnswer(df.where(s"c2 != $lit").select("c1"), Row(1) :: Row(2) :: Nil)
      checkAnswer(df.where(s"c2 <= $lit").select("c1"), Row(1) :: Row(2) :: Nil)
      checkAnswer(df.where(s"c2 < $lit").select("c1"), Row(1) :: Row(2) :: Nil)

      // No test for float case since NaN is greater than any other numeric value
    }
  }

  test("cases when literal is min") {
    withTable(t) {
      Seq[(Integer, java.lang.Short, java.lang.Float)](
        (1, 100.toShort, 3.14.toFloat),
        (2, Short.MinValue, Float.NegativeInfinity),
        (3, Short.MaxValue, Float.MinValue),
        (4, null, null))
        .toDF("c1", "c2", "c3").write.saveAsTable(t)
      val df = spark.table(t)

      val lit = Short.MinValue.toInt
      checkAnswer(df.where(s"c2 > $lit").select("c1"), Row(1) :: Row(3) :: Nil)
      checkAnswer(df.where(s"c2 >= $lit").select("c1"), Row(1) :: Row(2) :: Row(3) :: Nil)
      checkAnswer(df.where(s"c2 == $lit").select("c1"), Row(2))
      checkAnswer(df.where(s"c2 <=> $lit").select("c1"), Row(2))
      checkAnswer(df.where(s"c2 != $lit").select("c1"), Row(1) :: Row(3) :: Nil)
      checkAnswer(df.where(s"c2 <= $lit").select("c1"), Row(2))
      checkAnswer(df.where(s"c2 < $lit").select("c1"), Seq.empty)

      checkAnswer(df.where(s"c3 > double('-inf')").select("c1"), Row(1) :: Row(3) :: Nil)
      checkAnswer(df.where(s"c3 >= double('-inf')").select("c1"), Row(1) :: Row(2) :: Row(3) :: Nil)
      checkAnswer(df.where(s"c3 == double('-inf')").select("c1"), Row(2))
      checkAnswer(df.where(s"c3 <=> double('-inf')").select("c1"), Row(2))
      checkAnswer(df.where(s"c3 != double('-inf')").select("c1"), Row(1) :: Row(3) :: Nil)
      checkAnswer(df.where(s"c3 <= double('-inf')").select("c1"), Row(2) :: Nil)
      checkAnswer(df.where(s"c3 < double('-inf')").select("c1"), Seq.empty)
    }
  }

  test("cases when literal is < min") {
    val t = "test_table"
    withTable(t) {
      Seq[(Integer, java.lang.Short)](
        (1, 100.toShort),
        (2, Short.MinValue),
        (3, null))
        .toDF("c1", "c2").write.saveAsTable(t)
      val df = spark.table(t)

      val lit = negativeInt
      checkAnswer(df.where(s"c2 > $lit").select("c1"), Row(1) :: Row(2) :: Nil)
      checkAnswer(df.where(s"c2 >= $lit").select("c1"), Row(1) :: Row(2) :: Nil)
      checkAnswer(df.where(s"c2 == $lit").select("c1"), Seq.empty)
      checkAnswer(df.where(s"c2 <=> $lit").select("c1"), Seq.empty)
      checkAnswer(df.where(s"c2 != $lit").select("c1"), Row(1) :: Row(2) :: Nil)
      checkAnswer(df.where(s"c2 <= $lit").select("c1"), Seq.empty)
      checkAnswer(df.where(s"c2 < $lit").select("c1"), Seq.empty)
    }
  }

  test("cases when literal is within range (min, max)") {
    withTable(t) {
      Seq((1, 300.toShort), (2, 500.toShort)).toDF("c1", "c2").write.saveAsTable(t)
      val df = spark.table(t)

      checkAnswer(df.where("c2 < 200").select("c1"), Seq.empty)
      checkAnswer(df.where("c2 < 400").select("c1"), Row(1) :: Nil)
      checkAnswer(df.where("c2 < 600").select("c1"), Row(1) :: Row(2) :: Nil)

      checkAnswer(df.where("c2 <= 100").select("c1"), Seq.empty)
      checkAnswer(df.where("c2 <= 300").select("c1"), Row(1) :: Nil)
      checkAnswer(df.where("c2 <= 500").select("c1"), Row(1) :: Row(2) :: Nil)

      checkAnswer(df.where("c2 == 100").select("c1"), Seq.empty)
      checkAnswer(df.where("c2 == 300").select("c1"), Row(1) :: Nil)
      checkAnswer(df.where("c2 == 500").select("c1"), Row(2) :: Nil)

      checkAnswer(df.where("c2 <=> 100").select("c1"), Seq.empty)
      checkAnswer(df.where("c2 <=> 300").select("c1"), Row(1) :: Nil)
      checkAnswer(df.where("c2 <=> 500").select("c1"), Row(2) :: Nil)
      checkAnswer(df.where("c2 <=> null").select("c1"), Seq.empty)

      checkAnswer(df.where("c2 >= 200").select("c1"), Row(1) :: Row(2) :: Nil)
      checkAnswer(df.where("c2 >= 400").select("c1"), Row(2) :: Nil)
      checkAnswer(df.where("c2 >= 600").select("c1"), Seq.empty)

      checkAnswer(df.where("c2 > 100").select("c1"), Row(1) :: Row(2) :: Nil)
      checkAnswer(df.where("c2 > 300").select("c1"), Row(2) :: Nil)
      checkAnswer(df.where("c2 > 500").select("c1"), Seq.empty)
    }
  }

  test("cases when literal is within range (min, max) and has rounding up or down") {
    withTable(t) {
      Seq((1, 100, 3.14.toFloat, decimal(200.12)))
        .toDF("c1", "c2", "c3", "c4").write.saveAsTable(t)
      val df = spark.table(t)

      checkAnswer(df.where("c2 > 99.6").select("c1"), Row(1))
      checkAnswer(df.where("c2 > 100.4").select("c1"), Seq.empty)
      checkAnswer(df.where("c2 == 100.4").select("c1"), Seq.empty)
      checkAnswer(df.where("c2 <=> 100.4").select("c1"), Seq.empty)
      checkAnswer(df.where("c2 < 99.6").select("c1"), Seq.empty)
      checkAnswer(df.where("c2 < 100.4").select("c1"), Row(1))

      checkAnswer(df.where("c3 >= 3.14").select("c1"), Row(1))
      // float(3.14) is casted to double(3.140000104904175)
      checkAnswer(df.where("c3 >= 3.14000010").select("c1"), Row(1))
      checkAnswer(df.where("c3 == 3.14").select("c1"), Seq.empty)
      checkAnswer(df.where("c3 <=> 3.14").select("c1"), Seq.empty)
      checkAnswer(df.where("c3 < 3.14000010").select("c1"), Seq.empty)
      checkAnswer(df.where("c3 <= 3.14").select("c1"), Seq.empty)

      checkAnswer(df.where("c4 > cast(200.1199 as decimal(10, 4))").select("c1"), Row(1))
      checkAnswer(df.where("c4 >= cast(200.1201 as decimal(10, 4))").select("c1"), Seq.empty)
      checkAnswer(df.where("c4 == cast(200.1156 as decimal(10, 4))").select("c1"), Seq.empty)
      checkAnswer(df.where("c4 <=> cast(200.1201 as decimal(10, 4))").select("c1"), Seq.empty)
      checkAnswer(df.where("c4 <= cast(200.1201 as decimal(10, 4))").select("c1"), Row(1))
      checkAnswer(df.where("c4 < cast(200.1159 as decimal(10, 4))").select("c1"), Seq.empty)
    }
  }

  test("SPARK-36607: Support BooleanType in UnwrapCastInBinaryComparison") {
    // If ANSI mode is on, Spark disallows comparing Int with Boolean.
    if (!conf.ansiEnabled) {
      withTable(t) {
        Seq(Some(true), Some(false), None).toDF().write.saveAsTable(t)
        val df = spark.table(t)

        checkAnswer(df.where("value = -1"), Seq.empty)
        checkAnswer(df.where("value = 0"), Row(false))
        checkAnswer(df.where("value = 1"), Row(true))
        checkAnswer(df.where("value = 2"), Seq.empty)
        checkAnswer(df.where("value <=> -1"), Seq.empty)
        checkAnswer(df.where("value <=> 0"), Row(false))
        checkAnswer(df.where("value <=> 1"), Row(true))
        checkAnswer(df.where("value <=> 2"), Seq.empty)
      }
    }
  }

  test("SPARK-39476: Should not unwrap cast from Long to Double/Float") {
    withTable(t) {
      Seq((6470759586864300301L))
        .toDF("c1").write.saveAsTable(t)
      val df = spark.table(t)

      checkAnswer(
        df.where("cast(c1 as double) == cast(6470759586864300301L as double)")
          .select("c1"),
        Row(6470759586864300301L))

      checkAnswer(
        df.where("cast(c1 as float) == cast(6470759586864300301L as float)")
          .select("c1"),
        Row(6470759586864300301L))
    }
  }

  test("SPARK-39476: Should not unwrap cast from Integer to Float") {
    withTable(t) {
      Seq((33554435))
        .toDF("c1").write.saveAsTable(t)
      val df = spark.table(t)

      checkAnswer(
        df.where("cast(c1 as float) == cast(33554435 as float)")
          .select("c1"),
        Row(33554435))
    }
  }

  test("SPARK-42597: Support unwrap date type to timestamp type") {
    val ts1 = LocalDateTime.of(2023, 1, 1, 23, 59, 59, 99999000)
    val ts2 = LocalDateTime.of(2023, 1, 1, 23, 59, 59, 999998000)
    val ts3 = LocalDateTime.of(2023, 1, 2, 23, 59, 59, 8000)

    withTable(t) {
      Seq(ts1, ts2, ts3).toDF("ts").write.saveAsTable(t)
      val df = spark.table(t)

      checkAnswer(
        df.where("cast(ts as date) > date'2023-01-01'"), Seq(ts3).map(Row(_)))
      checkAnswer(
        df.where("cast(ts as date) >= date'2023-01-01'"), Seq(ts1, ts2, ts3).map(Row(_)))
      checkAnswer(
        df.where("cast(ts as date) < date'2023-01-02'"), Seq(ts1, ts2).map(Row(_)))
      checkAnswer(
        df.where("cast(ts as date) <= date'2023-01-02'"), Seq(ts1, ts2, ts3).map(Row(_)))
      checkAnswer(
        df.where("cast(ts as date) = date'2023-01-01'"), Seq(ts1, ts2).map(Row(_)))
    }
  }

  test("SPARK-46069: Support unwrap timestamp type to date type") {
    val d1 = java.sql.Date.valueOf("2023-01-01")
    val d2 = java.sql.Date.valueOf("2023-01-02")
    val d3 = java.sql.Date.valueOf("2023-01-03")

    withTable(t) {
      Seq(d1, d2, d3).toDF("dt").write.saveAsTable(t)
      val df = spark.table(t)

      val ts1 = "timestamp'2023-01-02 10:00:00'"
      checkAnswer(df.where(s"cast(dt as timestamp) > $ts1"), Seq(d3).map(Row(_)))
      checkAnswer(df.where(s"cast(dt as timestamp) >= $ts1"), Seq(d3).map(Row(_)))
      checkAnswer(df.where(s"cast(dt as timestamp) = $ts1"), Seq().map(Row(_)))
      checkAnswer(df.where(s"cast(dt as timestamp) < $ts1"), Seq(d1, d2).map(Row(_)))
      checkAnswer(df.where(s"cast(dt as timestamp) <= $ts1"), Seq(d1, d2).map(Row(_)))

      val ts2 = "timestamp'2023-01-02 00:00:00'"
      checkAnswer(df.where(s"cast(dt as timestamp) > $ts2"), Seq(d3).map(Row(_)))
      checkAnswer(df.where(s"cast(dt as timestamp) >= $ts2"), Seq(d2, d3).map(Row(_)))
      checkAnswer(df.where(s"cast(dt as timestamp) = $ts2"), Seq(d2).map(Row(_)))
      checkAnswer(df.where(s"cast(dt as timestamp) < $ts2"), Seq(d1).map(Row(_)))
      checkAnswer(df.where(s"cast(dt as timestamp) <= $ts2"), Seq(d1, d2).map(Row(_)))
    }
  }

  test("SPARK-63330: unwrapped date and timestamp casts keep the results around clock changes") {
    val rule = "org.apache.spark.sql.catalyst.optimizer.UnwrapCastInBinaryComparison"
    // Clocks go back across midnight, go back, go forward, go forward at midnight, skip a date.
    Seq(
      "America/St_Johns" -> "2010-11-07",
      "America/Los_Angeles" -> "2024-11-03",
      "America/Los_Angeles" -> "2024-03-10",
      "America/Sao_Paulo" -> "2018-11-04",
      "Pacific/Apia" -> "2011-12-30").foreach { case (tz, day) =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        withTable(t) {
          // Every 15 minutes of the 36 hours before and after noon UTC.
          spark.range(-144, 145).selectExpr(
            "id",
            s"timestamp'$day 12:00:00Z' + make_dt_interval(0, 0, int(id) * 15) AS ts",
            s"timestamp_ntz'$day 12:00:00' + make_dt_interval(0, 0, int(id) * 15) AS ntz",
            s"date_add(date'$day', int(id % 4)) AS dt").write.saveAsTable(t)
          val conditions = for {
            op <- Seq("=", "<", "<=", ">", ">=")
            (cast, literals) <- Seq(
              "cast(ts as date)" -> Seq(-1, 0, 1).map(i => s"date_add(date'$day', $i)"),
              "cast(ts as timestamp_ntz)" ->
                Seq("00:00", "01:30", "03:00").map(h => s"timestamp_ntz'$day $h:00'"),
              "cast(ntz as timestamp_ltz)" ->
                Seq("01:30", "02:45", "10:30").map(h => s"timestamp_ltz'$day $h:00Z'"),
              "cast(dt as timestamp_ltz)" ->
                Seq("02:45", "07:00", "10:00").map(h => s"timestamp_ltz'$day $h:00Z'"))
            literal <- literals
          } yield s"$cast $op $literal"
          def results(): Seq[Row] =
            spark.table(t).selectExpr("id" +: conditions: _*).orderBy("id").collect().toSeq
          val expected = withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> rule)(results())
          results().zip(expected).foreach { case (actual, row) =>
            conditions.zipWithIndex.foreach { case (c, i) =>
              assert(actual.get(i + 1) === row.get(i + 1), s"$tz id=${row.get(0)}: $c")
            }
          }
        }
      }
    }
  }

  test("SPARK-62378: Support unwrap string type to date type") {
    withTable(t) {
      val d1 = java.sql.Date.valueOf("2023-06-15")
      val d2 = java.sql.Date.valueOf("2024-01-01")
      Seq(d1, d2).toDF("d").write.saveAsTable(t)
      val df = spark.table(t)

      checkAnswer(df.where("cast(d as string) = '2023-06-15'"), Row(d1))
      checkAnswer(df.where("cast(d as string) <= '2023-06-15'"), Row(d1))
      checkAnswer(df.where("cast(d as string) > '2023-06-15'"), Row(d2))

      // Out-of-range literal '+10000-04-09' sorts before in-range dates as a string.
      checkAnswer(df.where("cast(d as string) <= '+10000-04-09'"), Seq.empty)
      checkAnswer(df.where("cast(d as string) < '+10000-04-09'"), Seq.empty)
      checkAnswer(df.where("cast(d as string) >= '+10000-04-09'"), Seq(Row(d1), Row(d2)))
      checkAnswer(df.where("cast(d as string) > '+10000-04-09'"), Seq(Row(d1), Row(d2)))

      // Implicit Cast(Date, String) inserted by legacy datetimeToString type coercion.
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "false",
          SQLConf.LEGACY_CAST_DATETIME_TO_STRING.key -> "true") {
        checkAnswer(df.where("d = '2023-06-15'"), Row(d1))
        checkAnswer(df.where("d <= '2023-06-15'"), Row(d1))
        checkAnswer(df.where("d > '2023-06-15'"), Row(d2))
      }
    }
  }

  test("SPARK-62378: pushdown must not corrupt non-round-tripping dates") {
    def checkDate(d: LocalDate, s: String): Unit = {
      withSQLConf(
          SQLConf.DATETIME_JAVA8API_ENABLED.key -> "false",
          SQLConf.PARQUET_FILTER_PUSHDOWN_DATE_ENABLED.key -> "true") {
        withTable(t) {
          Seq(d).toDF("d").write.saveAsTable(t)
          val df = spark.table(t)
          // Assert on cast(d as string), since collecting raw `d` goes through toJavaDate.
          for (op <- Seq("=", "<=", ">=")) {
            checkAnswer(
              df.where(s"cast(d as string) $op '$s'").selectExpr("cast(d as string)"),
              Row(s))
          }
        }
      }
    }

    // Julian/Gregorian cutover gap (1582-10-05..1582-10-14).
    checkDate(LocalDate.of(1582, 10, 10), "1582-10-10")
    // Day skipped by the JVM default time zone (Pacific/Apia skipped 2011-12-30).
    DateTimeTestUtils.withDefaultTimeZone(ZoneId.of("Pacific/Apia")) {
      checkDate(LocalDate.of(2011, 12, 30), "2011-12-30")
    }
  }

  private def decimal(v: BigDecimal): Decimal = Decimal(v, 5, 2)
}
