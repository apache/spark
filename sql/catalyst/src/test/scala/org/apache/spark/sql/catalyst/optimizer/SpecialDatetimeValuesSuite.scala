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

import java.time.{Instant, LocalDate, LocalDateTime, LocalTime, ZoneId}

import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, Cast, Concat, CreateArray, ElementAt, Expression, Literal}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_MINUTE
import org.apache.spark.sql.catalyst.util.DateTimeUtils.{instantToMicros, localDateTimeToMicros}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{TimestampNanosVal, UTF8String}

class SpecialDatetimeValuesSuite extends PlanTest {
  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches = Seq(Batch("SpecialDatetimeValues", Once, SpecialDatetimeValues))
  }

  test("special date values") {
    testSpecialDatetimeValues { zoneId =>
      val expected = Set(
        LocalDate.ofEpochDay(0),
        LocalDate.now(zoneId),
        LocalDate.now(zoneId).minusDays(1),
        LocalDate.now(zoneId).plusDays(1)
      ).map(_.toEpochDay.toInt)
      val in = Project(Seq(
        Alias(Cast(Literal("epoch"), DateType, Some(zoneId.getId)), "epoch")(),
        Alias(Cast(Literal("today"), DateType, Some(zoneId.getId)), "today")(),
        Alias(Cast(Literal("yesterday"), DateType, Some(zoneId.getId)), "yesterday")(),
        Alias(Cast(Literal("tomorrow"), DateType, Some(zoneId.getId)), "tomorrow")()),
        LocalRelation())

      val plan = Optimize.execute(in.analyze).asInstanceOf[Project]
      val lits = new scala.collection.mutable.ArrayBuffer[Int]
      plan.transformAllExpressions { case e: Literal if e.dataType == DateType =>
        lits += e.value.asInstanceOf[Int]
        e
      }
      assert(expected === lits.toSet)
    }
  }

  test("applyForExpression rewrites a foldable special datetime cast to a literal") {
    val zoneId = ZoneId.systemDefault()
    val cast = Cast(Literal("epoch"), DateType, Some(zoneId.getId))
    assert(SpecialDatetimeValues.applyForExpression(cast) == Literal(0, DateType))
  }

  test("applyForExpression folds special timestamp values") {
    val cast = Cast(Literal("epoch"), TimestampType, Some("UTC"))
    assert(SpecialDatetimeValues.applyForExpression(cast) == Literal(0L, TimestampType))
    Seq(TimestampLTZNanosType(9), TimestampNTZNanosType(7)).foreach { dt =>
      assert(SpecialDatetimeValues.applyForExpression(Cast(Literal("epoch"), dt, Some("UTC"))) ==
        Literal(TimestampNanosVal.ZERO, dt))
    }
  }

  test("applyForExpression leaves non-special casts and other expressions unchanged") {
    val cast = Cast(Literal("2021-01-01"), DateType, Some("UTC"))
    assert(SpecialDatetimeValues.applyForExpression(cast) == cast)
    assert(SpecialDatetimeValues.applyForExpression(Literal(1)) == Literal(1))
  }

  test("SPARK-59112: special datetime values from CHAR/VARCHAR") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val stringTypes = Seq(CharType(10), VarcharType(10))
      val datetimeTypes = Seq(DateType, TimestampType, TimestampNTZType,
        TimestampLTZNanosType(9), TimestampNTZNanosType(7))
      val expressions = for {
        stringType <- stringTypes
        datetimeType <- datetimeTypes
      } yield {
        val value = if (stringType.isInstanceOf[CharType]) "epoch     " else "epoch"
        Alias(
          Cast(
            Literal.create(UTF8String.fromString(value), stringType),
            datetimeType,
            Some("UTC")),
          "v")()
      }
      val plan = Optimize.execute(Project(expressions, LocalRelation()))

      assert(plan.expressions.flatMap(_.collect { case cast: Cast => cast }).isEmpty)
    }
  }

  test("SPARK-59182: special values trim C0 control characters, spaces and DEL") {
    def padded(value: String): Seq[String] =
      Seq("\u0000\u001F \t" + value + "\n \u0001", "\u007F" + value + "\u007F")
    Seq(
      DateType -> 0,
      TimestampType -> 0L,
      TimestampNTZType -> 0L,
      TimestampLTZNanosType(9) -> TimestampNanosVal.ZERO,
      TimestampNTZNanosType(7) -> TimestampNanosVal.ZERO
    ).foreach { case (dt, epoch) =>
      padded("epoch").foreach { s =>
        val cast = Cast(Literal(s), dt, Some("UTC"))
        assert(SpecialDatetimeValues.applyForExpression(cast) == Literal(epoch, dt))
      }
      padded("today").foreach { s =>
        assert(SpecialDatetimeValues.readsCurrentDate(UTF8String.fromString(s), dt))
      }
    }
  }

  private def testSpecialTs(tsType: AtomicType, expected: Set[Long], zoneId: ZoneId): Unit = {
    val in = Project(Seq(
      Alias(Cast(Literal("epoch"), tsType, Some(zoneId.getId)), "epoch")(),
      Alias(Cast(Literal("now"), tsType, Some(zoneId.getId)), "now")(),
      Alias(Cast(Literal("tomorrow"), tsType, Some(zoneId.getId)), "tomorrow")(),
      Alias(Cast(Literal("yesterday"), tsType, Some(zoneId.getId)), "yesterday")()),
      LocalRelation())

    val plan = Optimize.execute(in.analyze).asInstanceOf[Project]
    val lits = new scala.collection.mutable.ArrayBuffer[Long]
    plan.transformAllExpressions { case e: Literal if e.dataType == tsType =>
      lits += e.value.asInstanceOf[Long]
      e
    }
    assert(lits.forall(ts => expected.exists(ets => Math.abs(ets -ts) <= MICROS_PER_MINUTE)))
  }

  test("special timestamp_ltz values") {
    testSpecialDatetimeValues { zoneId =>
      val expected = Set(
        Instant.ofEpochSecond(0),
        Instant.now(),
        Instant.now().atZone(zoneId).`with`(LocalTime.MIDNIGHT).plusDays(1).toInstant,
        Instant.now().atZone(zoneId).`with`(LocalTime.MIDNIGHT).minusDays(1).toInstant
      ).map(instantToMicros)
      testSpecialTs(TimestampType, expected, zoneId)
    }
  }

  test("special timestamp_ntz values") {
    testSpecialDatetimeValues { zoneId =>
      val expected = Set(
        LocalDateTime.of(1970, 1, 1, 0, 0),
        LocalDateTime.now(zoneId),
        LocalDateTime.now(zoneId).`with`(LocalTime.MIDNIGHT).plusDays(1),
        LocalDateTime.now(zoneId).`with`(LocalTime.MIDNIGHT).minusDays(1)
      ).map(localDateTimeToMicros)
      testSpecialTs(TimestampNTZType, expected, zoneId)
    }
  }

  test("SPARK-61538: special nanosecond timestamp values") {
    testSpecialDatetimeValues { zoneId =>
      for {
        p <- Seq(7, 8, 9)
        (nanosType, microType) <- Seq(
          TimestampLTZNanosType(p) -> TimestampType,
          TimestampNTZNanosType(p) -> TimestampNTZType)
      } {
        def fold(e: Expression, dt: DataType): Any = {
          val in = Project(Seq(Alias(Cast(e, dt, Some(zoneId.getId)), "c")()), LocalRelation())
          Optimize.execute(in.analyze).expressions.head match {
            case Alias(Literal(v, `dt`), _) => v
            case other => fail(s"$e AS $dt was not folded to a literal: $other")
          }
        }
        // Equal to the micro value cast to the nanos type.
        Seq("epoch", " Epoch ", "today", "tomorrow", "yesterday CET").map(Literal(_)).foreach { e =>
          val expected =
            Cast(Literal(fold(e, microType), microType), nanosType, Some(zoneId.getId)).eval()
          assert(fold(e, nanosType) === expected, s"$e AS $nanosType")
        }
        assert(fold(Concat(Seq(Literal("ep"), Literal("och"))), nanosType) ===
          TimestampNanosVal.ZERO)
        // `now` is floored to the precision and close to the micro `now`.
        val now = fold(Literal(" NOW "), nanosType).asInstanceOf[TimestampNanosVal]
        val microNow = fold(Literal("now"), microType).asInstanceOf[Long]
        assert(Math.abs(now.epochMicros - microNow) <= MICROS_PER_MINUTE)
        assert(now.nanosWithinMicro % math.pow(10, 9 - p).toInt === 0)
      }
    }
  }

  test("SPARK-61538: non-special or non-foldable strings cast to nanosecond timestamps are kept") {
    val str = AttributeReference("s", StringType)()
    Seq(TimestampLTZNanosType(9), TimestampNTZNanosType(7)).foreach { dt =>
      Seq(Literal("epochs"), Literal("now UTC"), Literal("2020-01-01"),
          Literal(null, StringType), str).foreach { e =>
        val cast = Cast(e, dt, Some("UTC"))
        assert(SpecialDatetimeValues.applyForExpression(cast) == cast)
      }
    }
  }

  test("SPARK-61538: a foldable string that fails to evaluate is left to a nanosecond cast") {
    val failing = ElementAt(CreateArray(Seq(Literal("epoch"))), Literal(2), failOnError = true)
    Seq(TimestampLTZNanosType(9), TimestampNTZNanosType(7)).foreach { dt =>
      val cast = Cast(failing, dt, Some("UTC"))
      assert(SpecialDatetimeValues.applyForExpression(cast) == cast)
    }
  }

  test("SPARK-60032: a cast of a special value reads the current date unless it is 'epoch'") {
    Seq(DateType, TimestampType, TimestampNTZType, TimestampLTZNanosType(9),
        TimestampNTZNanosType(7)).foreach { dt =>
      Seq("now", " Today ", "TOMORROW", "yesterday", "tomorrow CET").foreach { s =>
        assert(SpecialDatetimeValues.readsCurrentDate(UTF8String.fromString(s), dt), s"$s $dt")
      }
      Seq("epoch", "now UTC", "2020-01-01", "12:00:00", "", "abc").foreach { s =>
        assert(!SpecialDatetimeValues.readsCurrentDate(UTF8String.fromString(s), dt), s"$s $dt")
      }
    }
    assert(!SpecialDatetimeValues.readsCurrentDate(UTF8String.fromString("now"), StringType))
  }
}
