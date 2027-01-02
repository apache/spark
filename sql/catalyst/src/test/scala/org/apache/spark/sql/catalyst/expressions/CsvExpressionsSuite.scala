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

package org.apache.spark.sql.catalyst.expressions

import java.text.SimpleDateFormat
import java.util.{Calendar, Locale, TimeZone}

import org.scalatest.exceptions.TestFailedException

import org.apache.spark.{SparkException, SparkFunSuite}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.{PST, UTC_OPT}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String}

class CsvExpressionsSuite extends SparkFunSuite with ExpressionEvalHelper {
  val badCsv = "\u0000\u0000\u0000A\u0001AAA"

  test("from_csv") {
    val csvData = "1"
    val schema = StructType(StructField("a", IntegerType) :: Nil)
    checkEvaluation(
      CsvToStructs(schema, Map.empty, Literal(csvData), UTC_OPT),
      InternalRow(1)
    )
  }

  test("from_csv - invalid data") {
    val csvData = "---"
    val schema = StructType(StructField("a", DoubleType) :: Nil)
    checkEvaluation(
      CsvToStructs(schema, Map("mode" -> PermissiveMode.name), Literal(csvData), UTC_OPT),
      InternalRow(null))

    // Default mode is Permissive
    checkEvaluation(CsvToStructs(schema, Map.empty, Literal(csvData), UTC_OPT), InternalRow(null))
  }

  test("from_csv null input column") {
    val schema = StructType(StructField("a", IntegerType) :: Nil)
    checkEvaluation(
      CsvToStructs(schema, Map.empty, Literal.create(null, StringType), UTC_OPT),
      null
    )
  }

  test("from_csv bad UTF-8") {
    val schema = StructType(StructField("a", IntegerType) :: Nil)
    checkEvaluation(
      CsvToStructs(schema, Map.empty, Literal(badCsv), UTC_OPT),
      InternalRow(null))
  }

  test("from_csv with timestamp") {
    val schema = StructType(StructField("t", TimestampType) :: Nil)

    val csvData1 = "2016-01-01T00:00:00.123Z"
    var c = Calendar.getInstance(DateTimeUtils.TimeZoneUTC)
    c.set(2016, 0, 1, 0, 0, 0)
    c.set(Calendar.MILLISECOND, 123)
    checkEvaluation(
      CsvToStructs(schema, Map.empty, Literal(csvData1), UTC_OPT),
      InternalRow(c.getTimeInMillis * 1000L)
    )
    // The result doesn't change because the CSV string includes timezone string ("Z" here),
    // which means the string represents the timestamp string in the timezone regardless of
    // the timeZoneId parameter.
    checkEvaluation(
      CsvToStructs(schema, Map.empty, Literal(csvData1), Option(PST.getId)),
      InternalRow(c.getTimeInMillis * 1000L)
    )

    val csvData2 = "2016-01-01T00:00:00"
    for (zid <- DateTimeTestUtils.outstandingZoneIds) {
      c = Calendar.getInstance(TimeZone.getTimeZone(zid))
      c.set(2016, 0, 1, 0, 0, 0)
      c.set(Calendar.MILLISECOND, 0)
      checkEvaluation(
        CsvToStructs(
          schema,
          Map("timestampFormat" -> "yyyy-MM-dd'T'HH:mm:ss"),
          Literal(csvData2),
          Option(zid.getId)),
        InternalRow(c.getTimeInMillis * 1000L)
      )
      checkEvaluation(
        CsvToStructs(
          schema,
          Map("timestampFormat" -> "yyyy-MM-dd'T'HH:mm:ss",
            DateTimeUtils.TIMEZONE_OPTION -> zid.getId),
          Literal(csvData2),
          UTC_OPT),
        InternalRow(c.getTimeInMillis * 1000L)
      )
    }
  }

  test("from_csv empty input column") {
    val schema = StructType(StructField("a", IntegerType) :: Nil)
    checkEvaluation(
      CsvToStructs(schema, Map.empty, Literal.create(" ", StringType), UTC_OPT),
      InternalRow(null)
    )
  }

  test("forcing schema nullability") {
    val input = """1,,"foo""""
    val csvSchema = new StructType()
      .add("a", LongType, nullable = false)
      .add("b", StringType, nullable = false)
      .add("c", StringType, nullable = false)
    val output = InternalRow(1L, null, UTF8String.fromString("foo"))
    val expr = CsvToStructs(csvSchema, Map.empty, Literal.create(input, StringType), UTC_OPT)
    checkEvaluation(expr, output)
    val schema = expr.dataType
    val schemaToCompare = csvSchema.asNullable
    assert(schemaToCompare == schema)
  }


  test("from_csv missing columns") {
    val schema = new StructType()
      .add("a", IntegerType)
      .add("b", IntegerType)
    checkEvaluation(
      CsvToStructs(schema, Map.empty, Literal.create("1"), UTC_OPT),
      InternalRow(1, null)
    )
  }

  test("unsupported mode") {
    val csvData = "---"
    val schema = StructType(StructField("a", DoubleType) :: Nil)

    checkError(
      exception = intercept[TestFailedException] {
        checkEvaluation(
          CsvToStructs(schema, Map("mode" -> DropMalformedMode.name), Literal(csvData), UTC_OPT),
          InternalRow(null))
      }.getCause.asInstanceOf[AnalysisException],
      condition = "PARSE_MODE_UNSUPPORTED",
      parameters = Map(
        "funcName" -> "`from_csv`",
        "mode" -> "DROPMALFORMED"))
  }

  test("infer schema of CSV strings") {
    checkEvaluation(new SchemaOfCsv(Literal.create("1,abc")), "STRUCT<_c0: INT, _c1: STRING>")
  }

  test("infer schema of CSV strings by using options") {
    checkEvaluation(
      new SchemaOfCsv(Literal.create("1|abc"), Map("delimiter" -> "|")),
      "STRUCT<_c0: INT, _c1: STRING>")
  }

  test("SPARK-59917: schema_of_csv and from_csv keep CHAR padding") {
    val padded = Literal.create("1  ", StringType)
    val charInput = Literal.create("1  ", CharType(3))
    val options = Map("delimiter" -> " ")
    val schema = new StructType().add("_c0", IntegerType)

    checkEvaluation(
      SchemaOfCsv(padded, options),
      "STRUCT<_c0: INT, _c1: STRING, _c2: STRING>")
    checkEvaluation(
      SchemaOfCsv(charInput, options),
      "STRUCT<_c0: INT, _c1: STRING, _c2: STRING>")
    // Extra empty fields from CHAR padding: PERMISSIVE still parses the first token.
    checkEvaluation(CsvToStructs(schema, options, padded, UTC_OPT), InternalRow(1))
    checkEvaluation(CsvToStructs(schema, options, charInput, UTC_OPT), InternalRow(1))
    checkErrorInExpression[SparkException](
      CsvToStructs(schema, options + ("mode" -> FailFastMode.name), charInput, UTC_OPT),
      "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION",
      Map("badRecord" -> "[1]", "failFastMode" -> "FAILFAST"))

    val commaChar = Literal.create("1,2  ", CharType(5))
    val twoInts = new StructType().add("a", IntegerType).add("b", IntegerType)
    val intString = new StructType().add("a", IntegerType).add("b", StringType)
    checkEvaluation(
      SchemaOfCsv(Literal.create("1  ", CharType(3)), Map.empty),
      "STRUCT<_c0: DOUBLE>")
    checkEvaluation(CsvToStructs(twoInts, Map.empty, commaChar, UTC_OPT), InternalRow(1, null))
    checkEvaluation(
      CsvToStructs(intString, Map.empty, Literal.create("1,ab  ", CharType(6)), UTC_OPT),
      InternalRow(1, UTF8String.fromString("ab  ")))
    checkEvaluation(
      CsvToStructs(
        twoInts, Map("ignoreTrailingWhiteSpace" -> "true"), commaChar, UTC_OPT),
      InternalRow(1, 2))
  }

  test("to_csv - struct") {
    val schema = StructType(StructField("a", IntegerType) :: Nil)
    val struct = Literal.create(create_row(1), schema)
    checkEvaluation(StructsToCsv(Map.empty, struct, UTC_OPT), "1")
  }

  test("to_csv null input column") {
    val schema = StructType(StructField("a", IntegerType) :: Nil)
    val struct = Literal.create(null, schema)
    checkEvaluation(
      StructsToCsv(Map.empty, struct, UTC_OPT),
      null
    )
  }

  test("to_csv with timestamp") {
    val schema = StructType(StructField("t", TimestampType) :: Nil)
    val c = Calendar.getInstance(DateTimeUtils.TimeZoneUTC)
    c.set(2016, 0, 1, 0, 0, 0)
    c.set(Calendar.MILLISECOND, 0)
    val struct = Literal.create(create_row(c.getTimeInMillis * 1000L), schema)

    checkEvaluation(StructsToCsv(Map.empty, struct, UTC_OPT), "2016-01-01T00:00:00.000Z")
    checkEvaluation(
      StructsToCsv(Map.empty, struct, Option(PST.getId)), "2015-12-31T16:00:00.000-08:00")

    checkEvaluation(
      StructsToCsv(
        Map("timestampFormat" -> "yyyy-MM-dd'T'HH:mm:ss",
          DateTimeUtils.TIMEZONE_OPTION -> UTC_OPT.get),
        struct,
        UTC_OPT),
      "2016-01-01T00:00:00"
    )
    checkEvaluation(
      StructsToCsv(
        Map("timestampFormat" -> "yyyy-MM-dd'T'HH:mm:ss",
          DateTimeUtils.TIMEZONE_OPTION -> PST.getId),
        struct,
        UTC_OPT),
      "2015-12-31T16:00:00"
    )
  }

  test("parse date with locale") {
    Seq("en-US", "ru-RU").foreach { langTag =>
      val locale = Locale.forLanguageTag(langTag)
      val date = new SimpleDateFormat("yyyy-MM-dd").parse("2018-11-05")
      val schema = new StructType().add("d", DateType)
      val dateFormat = "MMM yyyy"
      val sdf = new SimpleDateFormat(dateFormat, locale)
      val dateStr = sdf.format(date)
      val options = Map("dateFormat" -> dateFormat, "locale" -> langTag)

      checkEvaluation(
        CsvToStructs(schema, options, Literal.create(dateStr), UTC_OPT),
        InternalRow(17836)) // number of days from 1970-01-01
    }
  }

  test("verify corrupt column") {
    checkErrorInExpression[AnalysisException](
      CsvToStructs(
        schema = StructType.fromDDL("i int, _unparsed boolean"),
        options = Map("columnNameOfCorruptRecord" -> "_unparsed"),
        child = Literal.create("a"),
        timeZoneId = UTC_OPT), null, "INVALID_CORRUPT_RECORD_TYPE",
      Map("columnName" -> "`_unparsed`", "actualType" -> "\"BOOLEAN\""))
  }

  test("from/to csv with intervals") {
    val schema = new StructType().add("a", "interval")
    checkEvaluation(
      StructsToCsv(Map.empty, Literal.create(create_row(new CalendarInterval(1, 2, 3)), schema)),
       "1 months 2 days 0.000003 seconds")
    checkEvaluation(
      CsvToStructs(schema, Map.empty, Literal.create("1 day")),
      InternalRow(new CalendarInterval(0, 1, 0)))
  }

  test("StructsToCsv should not generate codes beyond 64KB") {
    val range = Range.inclusive(1, 5000)
    val struct = CreateStruct.create(range.map(Literal.apply))
    val expected = range.mkString(",")
    checkEvaluation(StructsToCsv(Map.empty, struct), expected)
  }

  test("from_csv/to_csv with TIME type - all precisions") {
    import java.time.LocalTime

    val testData = List(
      (0, LocalTime.of(14, 30, 45), "14:30:45"),
      (1, LocalTime.of(14, 30, 45, 100000000), "14:30:45.1"),
      (2, LocalTime.of(14, 30, 45, 120000000), "14:30:45.12"),
      (3, LocalTime.of(14, 30, 45, 123000000), "14:30:45.123"),
      (4, LocalTime.of(14, 30, 45, 123400000), "14:30:45.1234"),
      (5, LocalTime.of(14, 30, 45, 123450000), "14:30:45.12345"),
      (6, LocalTime.of(14, 30, 45, 123456000), "14:30:45.123456"),
      (7, LocalTime.of(14, 30, 45, 123456700), "14:30:45.1234567"),
      (8, LocalTime.of(14, 30, 45, 123456780), "14:30:45.12345678"),
      (9, LocalTime.of(14, 30, 45, 123456789), "14:30:45.123456789")
    )

    testData.foreach { case (precision, timeValue, timeStr) =>
      val schema = StructType(StructField("time", TimeType(precision)) :: Nil)
      val timeNanos = SparkDateTimeUtils.localTimeToNanos(timeValue)

      checkEvaluation(
        CsvToStructs(schema, Map.empty, Literal(timeStr), UTC_OPT),
        InternalRow(timeNanos))

      val struct = Literal.create(create_row(timeNanos), schema)
      checkEvaluation(StructsToCsv(Map.empty, struct, UTC_OPT), timeStr)

      val csvResult = StructsToCsv(Map.empty, struct, UTC_OPT)
      checkEvaluation(
        CsvToStructs(schema, Map.empty, csvResult, UTC_OPT),
        InternalRow(timeNanos))
    }

    val customFormat = "HH-mm-ss.SSSSSS"
    val customTime = LocalTime.of(14, 30, 45, 123456000)
    val customSchema = StructType(StructField("time", TimeType(6)) :: Nil)
    val customTimeNanos = SparkDateTimeUtils.localTimeToNanos(customTime)

    checkEvaluation(
      CsvToStructs(customSchema, Map("timeFormat" -> customFormat),
        Literal("14-30-45.123456"), UTC_OPT),
      InternalRow(customTimeNanos))

    val customStruct = Literal.create(create_row(customTimeNanos), customSchema)
    checkEvaluation(
      StructsToCsv(Map("timeFormat" -> customFormat), customStruct, UTC_OPT),
      "14-30-45.123456")
  }

  test("TIME type with nulls") {
    val schema = StructType(StructField("time", TimeType(3)) :: Nil)

    checkEvaluation(
      CsvToStructs(schema, Map.empty, Literal.create(null, StringType), UTC_OPT),
      null)
  }

  test("CsvToStructs and StructsToCsv are stateful and produce fresh copies") {
    val schema = StructType(StructField("a", IntegerType) :: Nil)

    val csvToStructs = CsvToStructs(schema, Map.empty, Literal("1"), UTC_OPT)
    assert(csvToStructs.stateful)
    assert(csvToStructs.freshCopyIfContainsStatefulExpression() ne csvToStructs)

    val struct = Literal.create(create_row(1), schema)
    val structsToCsv = StructsToCsv(Map.empty, struct, UTC_OPT)
    assert(structsToCsv.stateful)
    assert(structsToCsv.freshCopyIfContainsStatefulExpression() ne structsToCsv)
  }

  test("SPARK-63545: queries that share a schema_of_csv expression do not share its CSV parser") {
    val schemaOfCsv = new SchemaOfCsv(Literal.create("1,abc"))
    // Each query evaluates a fresh copy of the expression.
    def evaluator(): AnyRef =
      schemaOfCsv.freshCopyIfContainsStatefulExpression().asInstanceOf[SchemaOfCsv]
        .replacement.asInstanceOf[Invoke].targetObject.eval().asInstanceOf[AnyRef]
    assert(evaluator() ne evaluator())
  }
}
