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

import java.time.LocalDateTime

import org.apache.spark.sql.catalyst.expressions.Year
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class UnwrapYearInComparisonEndToEndSuite extends QueryTest with SharedSparkSession {

  private def pushedFilters(df: DataFrame): String = {
    df.queryExecution.executedPlan.collectFirst {
      case s: FileSourceScanExec => s.metadata("PushedFilters")
    }.get
  }

  test("year compared with a literal is pushed down as a range") {
    Seq("America/Los_Angeles", "UTC").foreach { tz =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> tz) {
        withTempPath { path =>
          sql("""SELECT *, CAST(ts AS TIMESTAMP_NTZ) AS ntz FROM VALUES
            |  (1, date'2019-12-31', timestamp_ltz'2019-12-31 23:59:59.999999'),
            |  (2, date'2020-01-01', timestamp_ltz'2020-01-01 00:00:00'),
            |  (3, date'2020-12-31', timestamp_ltz'2020-12-31 23:59:59.999999'),
            |  (4, date'2021-01-01', timestamp_ltz'2021-01-01 00:00:00'),
            |  (5, null, null) AS t(id, d, ts)""".stripMargin)
            .write.parquet(path.getCanonicalPath)
          val df = spark.read.parquet(path.getCanonicalPath)

          Seq("d", "ts", "ntz").foreach { c =>
            val eq = df.where(s"year($c) = 2020").select("id")
            checkAnswer(eq, Seq(Row(2), Row(3)))
            assert(pushedFilters(eq).contains(s"GreaterThanOrEqual($c,"), pushedFilters(eq))
            assert(pushedFilters(eq).contains(s"LessThan($c,"), pushedFilters(eq))
            checkAnswer(df.where(s"year($c) > 2020").select("id"), Row(4))
            checkAnswer(df.where(s"2020 >= year($c)").select("id"), Seq(Row(1), Row(2), Row(3)))
          }
        }
      }
    }
  }

  test("year of a computed date is evaluated once in an aggregate FILTER") {
    withTempPath { path =>
      sql("SELECT * FROM VALUES (1, '2019-12-31'), (2, '2020-06-01'), (4, '2021-01-01') AS t(v, s)")
        .write.parquet(path.getCanonicalPath)
      spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
      withTempView("t") {
        val df = sql("SELECT sum(v) FILTER (WHERE year(CAST(s AS DATE)) = 2020) FROM t")
        checkAnswer(df, Row(2))
        val years = df.queryExecution.optimizedPlan.collect {
          case a: Aggregate => a.expressions.flatMap(_.collect { case y: Year => y })
        }.flatten
        assert(years.length == 1)
      }
    }
  }

  test("year is not rewritten when the time zone shifts around New Year") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Phoenix") {
      withTempPath { path =>
        sql("SELECT timestamp_seconds(-820517400) AS ts").write.parquet(path.getCanonicalPath)
        val df = spark.read.parquet(path.getCanonicalPath)
        checkAnswer(df.where("year(ts) = 1944"), Seq.empty)
        checkAnswer(df.where("year(ts) = 1943"), df)
        checkAnswer(df.where("year(CAST(ts AS TIMESTAMP_NTZ)) = 1944"), Seq.empty)
      }
    }
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Pacific/Kiritimati") {
      withTempPath { path =>
        sql("SELECT TIMESTAMP_NTZ'1994-12-31 12:00:00' AS ts").write.parquet(path.getCanonicalPath)
        val df = spark.read.parquet(path.getCanonicalPath)
        checkAnswer(
          df.where("year(CAST(ts AS TIMESTAMP_LTZ)) = 1995"),
          Row(LocalDateTime.of(1994, 12, 31, 12, 0)))
      }
    }
  }
}
