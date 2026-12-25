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

package org.apache.spark.sql.catalyst.parser

import org.antlr.v4.runtime.{CharStreams, CommonToken, CommonTokenStream, ParserRuleContext}
import org.antlr.v4.runtime.tree.TerminalNodeImpl

import org.apache.spark.{SparkArithmeticException, SparkException, SparkFunSuite, SparkIllegalArgumentException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils.foreachNanosPrecision
import org.apache.spark.sql.errors.DataTypeErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.TimestampTypes
import org.apache.spark.sql.types._

class DataTypeParserSuite extends SparkFunSuite with SQLHelper {

  def parse(sql: String): DataType = DataTypeParser.parseDataType(sql)

  def checkDataType(dataTypeString: String, expectedDataType: DataType): Unit = {
    test(s"parse ${dataTypeString.replace("\n", "")}") {
      assert(parse(dataTypeString) === expectedDataType)
    }
  }

  def intercept(sql: String): ParseException =
    intercept[ParseException](CatalystSqlParser.parseDataType(sql))

  def unsupported(dataTypeString: String): Unit = {
    test(s"$dataTypeString is not supported") {
      intercept(dataTypeString)
    }
  }

  checkDataType("int", IntegerType)
  checkDataType("integer", IntegerType)
  checkDataType("BooLean", BooleanType)
  checkDataType("tinYint", ByteType)
  checkDataType("smallINT", ShortType)
  checkDataType("INT", IntegerType)
  checkDataType("INTEGER", IntegerType)
  checkDataType("bigint", LongType)
  checkDataType("float", FloatType)
  checkDataType("dOUBle", DoubleType)
  checkDataType("decimal(10, 5)", DecimalType(10, 5))
  checkDataType("decimal", DecimalType.USER_DEFAULT)
  checkDataType("Dec(10, 5)", DecimalType(10, 5))
  checkDataType("deC", DecimalType.USER_DEFAULT)
  checkDataType("DATE", DateType)
  checkDataType("TimE", TimeType())
  checkDataType("TimE WiTHOUT TiME ZoNE", TimeType())
  checkDataType("time(0)", TimeType(0))
  checkDataType("time(0) without time zone", TimeType(0))
  checkDataType("TIME(6)", TimeType(6))
  checkDataType("TIME(6) WITHOUT TIME ZONE", TimeType(6))
  checkDataType("time(7)", TimeType(7))
  checkDataType("TIME(8)", TimeType(8))
  checkDataType("time(9)", TimeType(9))
  checkDataType("TIME(9) WITHOUT TIME ZONE", TimeType(9))
  checkDataType("timestamp", TimestampType)
  checkDataType("TIMESTAMP WITH LOCAL TIME ZONE", TimestampType)
  checkDataType("TIMESTAMP WITHOUT TIME ZONE", TimestampNTZType)
  checkDataType("timestamp_ntz", TimestampNTZType)
  checkDataType("timestamp_ltz", TimestampType)
  // Precision 6 (microseconds) maps to the GA types and needs no preview flag.
  checkDataType("TIMESTAMP_NTZ(6)", TimestampNTZType)
  checkDataType("TIMESTAMP_LTZ(6)", TimestampType)
  checkDataType("TIMESTAMP(6) WITHOUT TIME ZONE", TimestampNTZType)
  checkDataType("TIMESTAMP(6) WITH LOCAL TIME ZONE", TimestampType)
  checkDataType("string", StringType)
  checkDataType("ChaR(5)", CharType(5))
  checkDataType("ChaRacter(5)", CharType(5))
  checkDataType("varchAr(20)", VarcharType(20))
  checkDataType("cHaR(27)", CharType(27))
  checkDataType("BINARY", BinaryType)
  checkDataType("void", NullType)
  checkDataType("FILE EXTERNAL", FileType.external)
  checkDataType("file external", FileType.external)
  // A bare FILE has the UNKNOWN mode.
  checkDataType("FILE", FileType())
  checkDataType("array<FILE EXTERNAL>", ArrayType(FileType.external))
  checkDataType("map<string, FILE EXTERNAL>", MapType(StringType, FileType.external))
  checkDataType(
    "struct<f: FILE EXTERNAL, file: int>",
    StructType(Seq(StructField("f", FileType.external), StructField("file", IntegerType))))
  checkDataType("interval", CalendarIntervalType)
  checkDataType("INTERVAL YEAR TO MONTH", YearMonthIntervalType())
  checkDataType("interval day to second", DayTimeIntervalType())

  checkDataType("array<doublE>", ArrayType(DoubleType, true))
  checkDataType("Array<map<int, tinYint>>", ArrayType(MapType(IntegerType, ByteType, true), true))
  checkDataType(
    "array<struct<tinYint:tinyint>>",
    ArrayType(StructType(StructField("tinYint", ByteType, true) :: Nil), true)
  )
  checkDataType("MAP<int, STRING>", MapType(IntegerType, StringType, true))
  checkDataType("MAp<int, ARRAY<double>>", MapType(IntegerType, ArrayType(DoubleType), true))
  checkDataType(
    "MAP<int, struct<varchar:string>>",
    MapType(IntegerType, StructType(StructField("varchar", StringType, true) :: Nil), true)
  )

  checkDataType(
    "struct<intType: int, ts:timestamp>",
    StructType(
      StructField("intType", IntegerType, true) ::
      StructField("ts", TimestampType, true) :: Nil)
  )
  // It is fine to use the data type string as the column name.
  checkDataType(
    "Struct<int: int, timestamp:timestamp>",
    StructType(
      StructField("int", IntegerType, true) ::
      StructField("timestamp", TimestampType, true) :: Nil)
  )
  checkDataType(
    """
      |struct<
      |  struct:struct<deciMal:DECimal, anotherDecimal:decimAL(5,2)>,
      |  MAP:Map<timestamp, varchar(10)>,
      |  arrAy:Array<double>,
      |  anotherArray:Array<char(9)>>
    """.stripMargin,
    StructType(
      StructField("struct",
        StructType(
          StructField("deciMal", DecimalType.USER_DEFAULT, true) ::
          StructField("anotherDecimal", DecimalType(5, 2), true) :: Nil), true) ::
      StructField("MAP", MapType(TimestampType, VarcharType(10)), true) ::
      StructField("arrAy", ArrayType(DoubleType, true), true) ::
      StructField("anotherArray", ArrayType(CharType(9), true), true) :: Nil)
  )
  // Use backticks to quote column names having special characters.
  checkDataType(
    "struct<`x+y`:int, `!@#$%^&*()`:string, `1_2.345<>:\"`:varchar(20)>",
    StructType(
      StructField("x+y", IntegerType, true) ::
      StructField("!@#$%^&*()", StringType, true) ::
      StructField("1_2.345<>:\"", VarcharType(20), true) :: Nil)
  )
  // Empty struct.
  checkDataType("strUCt<>", StructType(Nil))
  // struct data type definition without ":"
  checkDataType("struct<x int, y string>",
    StructType(
      StructField("x", IntegerType, true) ::
      StructField("y", StringType, true) :: Nil)
  )

  unsupported("it is not a data type")
  unsupported("struct<x+y: int, 1.1:timestamp>")
  unsupported("struct<x: int")

  test("SPARK-62155: parse OBJECT types") {
    val ab = SqlObjectType(Array(StructField("a", IntegerType), StructField("b", StringType)))
    val y = SqlObjectType(Array(StructField("y", IntegerType)))
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      // Colon, colon-free, mixed and whitespace forms are equivalent.
      Seq(
        "object<a int, b string>",
        "OBJECT<a: INT, b: STRING>",
        "Object<a: int, b string>",
        "object<a int, b: string>",
        "object<a : int, b :string>",
        "object < a int , b string >",
        "object /* c */ <a int, -- c\n b string>").foreach { s =>
        assert(parse(s) === ab, s)
      }
      assert(parse("object<>") === SqlObjectType(Array.empty))
      assert(parse("OBJECT< >") === SqlObjectType(Array.empty))
      assert(parse("object<`x y`: int not null comment 'c', `a``b` string>") ===
        SqlObjectType(Array(
          StructField("x y", IntegerType, nullable = false).withComment("c"),
          StructField("a`b", StringType))))
      // Nesting in OBJECT, STRUCT, ARRAY and MAP keys and values, including '>>' and '>>>'.
      assert(parse("object<o object<y int>>") === SqlObjectType(Array(StructField("o", y))))
      assert(parse("object<o: object<e: object<>>>") === SqlObjectType(Array(
        StructField("o", SqlObjectType(Array(StructField("e", SqlObjectType(Array.empty))))))))
      assert(parse("struct<o: object<y int>>") === StructType(Seq(StructField("o", y))))
      assert(parse("array<object<y int>>") === ArrayType(y))
      assert(parse("map<object<y int>, object<y int>>") === MapType(y, y))
      assert(parse("object<a array<array<object<y int>>>>") ===
        SqlObjectType(Array(StructField("a", ArrayType(ArrayType(y))))))
      // Whatever the lexer hides between OBJECT and '<' does not affect closing nested types.
      // scalastyle:off nonascii
      val separators = Seq("\u00A0", "\u2007", "\u202F", "/* x /* y */ */", "-- c\r")
      // scalastyle:on nonascii
      separators.foreach { sep =>
        assert(parse(s"object$sep<o object$sep<y int>>") ===
          SqlObjectType(Array(StructField("o", y))), sep)
        assert(parse(s"array<object$sep<o object$sep<y int>>>") ===
          ArrayType(SqlObjectType(Array(StructField("o", y)))), sep)
      }
      // `sql` round trip.
      val t = parse(
        "object<`a b`: int not null comment 'c', o: object<y: array<int>>, e: object<>>")
      assert(parse(t.sql) === t)
      // STRUCT is unchanged.
      assert(parse("struct<a int, b: string>") ===
        StructType(Seq(StructField("a", IntegerType), StructField("b", StringType))))
      // DataType.fromDDL and StructType.fromDDL.
      assert(DataType.fromDDL("object<a int, b string>") === ab)
      assert(StructType.fromDDL("o object<a: int, b: string>") ===
        StructType(Seq(StructField("o", ab))))
    }
  }

  test("SPARK-62155: malformed OBJECT types") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      Seq(
        "object<a:>",
        "object<: int>",
        "object<a::int>",
        "object<a: : int>",
        "object<a int b string>",
        "object<a int,>",
        "object<a int").foreach { s =>
        // Rejected by the parser; the exact error class is not part of the contract.
        intercept(s)
      }
      // A bare OBJECT, like a bare STRUCT, is not a valid type: a bare STRUCT is rejected as an
      // incomplete type, and a bare OBJECT as an unsupported type.
      intercept("object")
      intercept[Exception](DataType.fromDDL("object"))
    }
  }

  test("SPARK-62155: OBJECT types are gated by SQL conf") {
    assert(SQLConf.OBJECT_TYPE_ENABLED.defaultValue === Some(false))
    def checkDisabled(f: => Any): Unit = checkError(
      exception = intercept[SparkException](f),
      condition = "FEATURE_NOT_ENABLED",
      parameters = Map(
        "featureName" -> "OBJECT type",
        "configKey" -> "spark.sql.objectType.enabled",
        "configValue" -> "true"))
    val gated = Seq(
      "object<a: int>", "object<>", "array<object<a int>>", "struct<o: object<a int>>",
      "map<string, object<a int>>")
    // Explicitly disabled, then the default.
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      gated.foreach(s => checkDisabled(CatalystSqlParser.parseDataType(s)))
      checkDisabled(DataType.fromDDL("object<a int>"))
      checkDisabled(StructType.fromDDL("o object<a int>"))
      assert(parse("struct<a: int>") === StructType(Seq(StructField("a", IntegerType))))
    }
    assert(!SQLConf.get.contains(SQLConf.OBJECT_TYPE_ENABLED.key))
    gated.foreach(s => checkDisabled(CatalystSqlParser.parseDataType(s)))
    checkDisabled(DataType.fromDDL("object<a int>"))
  }

  test("SPARK-62156: OBJECT attribute names must be non-empty and unique") {
    // `fragment` is the OBJECT that the error points at, by default the whole input.
    def checkInvalid(
        sql: String,
        fragment: String,
        condition: String,
        sqlState: String,
        parameters: Map[String, String],
        parser: String => DataType): Unit = {
      val expected = Option(fragment).getOrElse(sql)
      val start = sql.indexOf(expected)
      checkError(
        exception = intercept[AnalysisException](parser(sql)),
        condition = condition,
        sqlState = sqlState,
        parameters = parameters,
        context = ExpectedContext(
          fragment = expected, start = start, stop = start + expected.length - 1))
    }
    def checkDuplicate(
        sql: String,
        name: String,
        objectType: String,
        fragment: String = null,
        parser: String => DataType = parse): Unit = checkInvalid(
      sql, fragment, "OBJECT_DUPLICATE_ATTRIBUTE", "42711",
      Map("attributeName" -> s"`$name`", "objectType" -> ("\"" + objectType + "\"")), parser)
    def checkEmpty(
        sql: String,
        position: Int,
        objectType: String,
        fragment: String = null,
        parser: String => DataType = parse): Unit = checkInvalid(
      sql, fragment, "OBJECT_EMPTY_ATTRIBUTE_NAME", "42602",
      Map("attributePosition" -> position.toString, "objectType" -> ("\"" + objectType + "\"")),
      parser)
    val dupType = "OBJECT<a: INT, A: STRING>"
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      // Both spellings, nested OBJECTs and OBJECTs nested in other types.
      checkDuplicate("object<a int, A string>", "A", dupType)
      checkDuplicate("OBJECT<a: INT, A: STRING>", "A", dupType)
      checkDuplicate("object<a int, b int, a: int>", "a", "OBJECT<a: INT, b: INT, a: INT>")
      checkDuplicate("object<o: object<a int, A string>>", "A", dupType,
        fragment = "object<a int, A string>")
      checkDuplicate("object<o object<x int>, O object<y int>>", "O",
        "OBJECT<o: OBJECT<x: INT>, O: OBJECT<y: INT>>")
      checkDuplicate("struct<s: array<object<a int, A string>>>", "A", dupType,
        fragment = "object<a int, A string>")
      checkDuplicate("map<string, object<a: int, A: string>>", "A", dupType,
        fragment = "object<a: int, A: string>")
      checkDuplicate("object<a int, A string>", "A", dupType, parser = DataType.fromDDL)
      checkDuplicate("o object<a: int, A: string>", "A", dupType,
        fragment = "object<a: int, A: string>", parser = StructType.fromDDL)
      // Quoted empty identifiers, in both spellings.
      checkEmpty("object<`` int>", 1, "OBJECT<``: INT>")
      checkEmpty("object<a: int, ``: string>", 2, "OBJECT<a: INT, ``: STRING>")
      checkEmpty("object<o: object<``: int>>", 1, "OBJECT<``: INT>",
        fragment = "object<``: int>")
      checkEmpty("object<a int, `` int>", 2, "OBJECT<a: INT, ``: INT>",
        parser = DataType.fromDDL)
      // OBJECT<> is allowed.
      assert(parse("object<>") === SqlObjectType(Array.empty))
      assert(parse("object<o: object<>, p object<>>") === SqlObjectType(Array(
        StructField("o", SqlObjectType(Array.empty)),
        StructField("p", SqlObjectType(Array.empty)))))
      // STRUCT is unchanged.
      assert(parse("struct<a int, A string, a: int, ``: int>").asInstanceOf[StructType]
        .fieldNames.toSeq === Seq("a", "A", "a", ""))
    }
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "true") {
      assert(parse("object<a int, A: string>") === SqlObjectType(Array(
        StructField("a", IntegerType), StructField("A", StringType))))
      assert(DataType.fromDDL("object<o: object<a int, A int>>").isInstanceOf[SqlObjectType])
      checkDuplicate("object<A: int, A string>", "A", "OBJECT<A: INT, A: STRING>")
      checkEmpty("object<``: int>", 1, "OBJECT<``: INT>")
    }
    // The feature flag is checked before the attribute names.
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      Seq("object<a int, A int>", "object<`` int>").foreach { s =>
        checkError(
          exception = intercept[SparkException](parse(s)),
          condition = "FEATURE_NOT_ENABLED",
          parameters = Map(
            "featureName" -> "OBJECT type",
            "configKey" -> "spark.sql.objectType.enabled",
            "configValue" -> "true"))
      }
    }
  }

  test("Do not print empty parentheses for no params") {
    checkError(
      exception = intercept("unknown"),
      condition = "UNSUPPORTED_DATATYPE",
      parameters = Map("typeName" -> "\"UNKNOWN\"")
    )
    checkError(
      exception = intercept("unknown(1,2,3)"),
      condition = "UNSUPPORTED_DATATYPE",
      parameters = Map("typeName" -> "\"UNKNOWN(1,2,3)\"")
    )
  }

  test("Set default timestamp type") {
    withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> TimestampTypes.TIMESTAMP_NTZ.toString) {
      assert(parse("timestamp") === TimestampNTZType)
      assert(parse("timestamp with local time zone") === TimestampType)
      assert(parse("timestamp without time zone") === TimestampNTZType)
      // Bare TIMESTAMP(6) resolves to the session default GA type, no preview flag needed.
      assert(parse("timestamp(6)") === TimestampNTZType)
      withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
        assert(parse("timestamp(9)") === TimestampNTZNanosType(9))
        // Bare TIMESTAMP(p) routes through SqlApiConf.get.timestampType, so an
        // out-of-range precision must surface as the NTZ error here.
        checkError(
          exception = intercept[SparkException] {
            CatalystSqlParser.parseDataType("timestamp(10)")
          },
          condition = "INVALID_TIMESTAMP_PRECISION",
          parameters = Map("precision" -> "10", "type" -> "TIMESTAMP_NTZ"))
      }
    }
    withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> TimestampTypes.TIMESTAMP_LTZ.toString) {
      assert(parse("timestamp") === TimestampType)
      assert(parse("timestamp with local time zone") === TimestampType)
      assert(parse("timestamp without time zone") === TimestampNTZType)
      // Bare TIMESTAMP(6) resolves to the session default GA type, no preview flag needed.
      assert(parse("timestamp(6)") === TimestampType)
      withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
        assert(parse("timestamp(9)") === TimestampLTZNanosType(9))
        // Bare TIMESTAMP(p) under LTZ default must surface as the LTZ error.
        checkError(
          exception = intercept[SparkException] {
            CatalystSqlParser.parseDataType("timestamp(10)")
          },
          condition = "INVALID_TIMESTAMP_PRECISION",
          parameters = Map("precision" -> "10", "type" -> "TIMESTAMP_LTZ"))
      }
    }
  }

  test("parse nanos timestamp types when the preview flag is enabled") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      assert(parse("TIMESTAMP_NTZ(7)") === TimestampNTZNanosType(7))
      assert(parse("TIMESTAMP_NTZ(8)") === TimestampNTZNanosType(8))
      assert(parse("TIMESTAMP_NTZ(9)") === TimestampNTZNanosType(9))
      assert(parse("TIMESTAMP_LTZ(7)") === TimestampLTZNanosType(7))
      assert(parse("TIMESTAMP_LTZ(8)") === TimestampLTZNanosType(8))
      assert(parse("TIMESTAMP_LTZ(9)") === TimestampLTZNanosType(9))
      assert(parse("Timestamp_Ntz(9)") === TimestampNTZNanosType(9))
      assert(parse("timestamp_ltz(7)") === TimestampLTZNanosType(7))
      assert(parse("TIMESTAMP(9) WITHOUT TIME ZONE") === TimestampNTZNanosType(9))
      assert(parse("TIMESTAMP(7) WITH LOCAL TIME ZONE") === TimestampLTZNanosType(7))
      assert(parse("timestamp(8) without time zone") === TimestampNTZNanosType(8))
      assert(parse("timestamp(8) with local time zone") === TimestampLTZNanosType(8))
    }
  }

  test("nanos timestamp parser surface is gated by SQL conf when disabled") {
    val gatedSpellings = Seq(
      "TIMESTAMP_NTZ(7)",
      "TIMESTAMP_LTZ(9)",
      "TIMESTAMP(9) WITHOUT TIME ZONE",
      "TIMESTAMP(9) WITH LOCAL TIME ZONE",
      "TIMESTAMP(9)")
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
      gatedSpellings.foreach { spelling =>
        checkError(
          exception = intercept[SparkException] {
            CatalystSqlParser.parseDataType(spelling)
          },
          condition = "FEATURE_NOT_ENABLED",
          parameters = Map(
            "featureName" -> "Nanosecond-precision timestamp types",
            "configKey" -> "spark.sql.timestampNanosTypes.enabled",
            "configValue" -> "true"))
      }
      // Bare unparameterized forms remain accepted even with the gate off.
      assert(parse("TIMESTAMP_NTZ") === TimestampNTZType)
      assert(parse("TIMESTAMP_LTZ") === TimestampType)
      assert(parse("TIMESTAMP WITHOUT TIME ZONE") === TimestampNTZType)
      assert(parse("TIMESTAMP WITH LOCAL TIME ZONE") === TimestampType)
      // Precision 6 maps to the GA types and stays accepted with the gate off.
      assert(parse("TIMESTAMP_NTZ(6)") === TimestampNTZType)
      assert(parse("TIMESTAMP_LTZ(6)") === TimestampType)
      assert(parse("TIMESTAMP(6) WITHOUT TIME ZONE") === TimestampNTZType)
      assert(parse("TIMESTAMP(6) WITH LOCAL TIME ZONE") === TimestampType)
      // Out-of-range precisions surface as INVALID_TIMESTAMP_PRECISION regardless of the flag.
      Seq("TIMESTAMP_NTZ" -> "TIMESTAMP_NTZ", "TIMESTAMP_LTZ" -> "TIMESTAMP_LTZ").foreach {
        case (spelling, errorType) =>
          Seq(0, 1, 5, 10, 99).foreach { p =>
            checkError(
              exception = intercept[SparkException] {
                CatalystSqlParser.parseDataType(s"$spelling($p)")
              },
              condition = "INVALID_TIMESTAMP_PRECISION",
              parameters = Map("precision" -> p.toString, "type" -> errorType))
          }
      }
    }
  }

  // DataType parser accepts certain reserved keywords.
  checkDataType(
    "Struct<TABLE: string, DATE:boolean>",
    StructType(
      StructField("TABLE", StringType, true) ::
        StructField("DATE", BooleanType, true) :: Nil)
  )

  // Use SQL keywords.
  checkDataType("struct<end: long, select: int, from: string>",
    (new StructType).add("end", LongType).add("select", IntegerType).add("from", StringType))

  // DataType parser accepts comments.
  checkDataType("Struct<x: INT, y: STRING COMMENT 'test'>",
    (new StructType).add("x", IntegerType).add("y", StringType, true, "test"))

  test("unsupported precision of the time data type") {
    checkError(
      exception = intercept[SparkException] {
        CatalystSqlParser.parseDataType("time(10)")
      },
      condition = "UNSUPPORTED_TIME_PRECISION",
      parameters = Map("precision" -> "10"))
    checkError(
      exception = intercept[SparkException] {
        CatalystSqlParser.parseDataType("time(11) without time zone")
      },
      condition = "UNSUPPORTED_TIME_PRECISION",
      parameters = Map("precision" -> "11"))
    checkError(
      exception = intercept[ParseException] {
        CatalystSqlParser.parseDataType("time(-1)")
      },
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "'-'", "hint" -> ""))
    checkError(
      exception = intercept[ParseException] {
        CatalystSqlParser.parseDataType("time(-100) WITHOUT TIME ZONE")
      },
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "'-'", "hint" -> ""))
  }

  test("invalid TIME suffix") {
    checkError(
      exception = intercept[ParseException] {
        CatalystSqlParser.parseDataType("time(0) WITHOUT TIMEZONE")
      },
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "'WITHOUT'", "hint" -> ""))
    checkError(
      exception = intercept[ParseException] {
        CatalystSqlParser.parseDataType("time(0) WITH TIME ZONE")
      },
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "'WITH'", "hint" -> ""))
  }

  test("invalid TIMESTAMP suffix") {
    checkError(
      exception = intercept[ParseException] {
        CatalystSqlParser.parseDataType("timestamp WITHOUT TIMEZONE")
      },
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "'WITHOUT'", "hint" -> ""))
    checkError(
      exception = intercept[ParseException] {
        CatalystSqlParser.parseDataType("timestamp WITH TIME ZONE")
      },
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "'WITH'", "hint" -> ""))
  }

  test("invalid precision of the nanos timestamp data type") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      Seq("TIMESTAMP_NTZ" -> "TIMESTAMP_NTZ", "TIMESTAMP_LTZ" -> "TIMESTAMP_LTZ").foreach {
        case (spelling, errorType) =>
          // Precision 6 is valid (maps to the GA type); only [0, 5] and [10, ...] are invalid.
          // Precision 5 is included to pin the lower boundary of the p=6 carve-out.
          Seq(0, 1, 5, 10, 99).foreach { p =>
            checkError(
              exception = intercept[SparkException] {
                CatalystSqlParser.parseDataType(s"$spelling($p)")
              },
              condition = "INVALID_TIMESTAMP_PRECISION",
              parameters = Map("precision" -> p.toString, "type" -> errorType))
          }
      }
      // Integer overflow: regex matches but Int.parseInt fails. Original digits are preserved.
      checkError(
        exception = intercept[SparkException] {
          CatalystSqlParser.parseDataType("TIMESTAMP_NTZ(99999999999)")
        },
        condition = "INVALID_TIMESTAMP_PRECISION",
        parameters = Map("precision" -> "99999999999", "type" -> "TIMESTAMP_NTZ"))
      // TIMESTAMP(p) with zone aliases route to the corresponding nanos type's error.
      checkError(
        exception = intercept[SparkException] {
          CatalystSqlParser.parseDataType("TIMESTAMP(10) WITH LOCAL TIME ZONE")
        },
        condition = "INVALID_TIMESTAMP_PRECISION",
        parameters = Map("precision" -> "10", "type" -> "TIMESTAMP_LTZ"))
      // Negative precision is rejected by the parser, not by the type constructor.
      checkError(
        exception = intercept[ParseException] {
          CatalystSqlParser.parseDataType("TIMESTAMP_NTZ(-1)")
        },
        condition = "PARSE_SYNTAX_ERROR",
        parameters = Map("error" -> "'-'", "hint" -> ""))
      checkError(
        exception = intercept[ParseException] {
          CatalystSqlParser.parseDataType("TIMESTAMP_LTZ(-100)")
        },
        condition = "PARSE_SYNTAX_ERROR",
        parameters = Map("error" -> "'-'", "hint" -> ""))
    }
  }

  test("SPARK-57164: nanos timestamp types via DataType.fromDDL and StructType.fromDDL") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      foreachNanosPrecision { p =>
        Seq(
          s"TIMESTAMP_NTZ($p)" -> TimestampNTZNanosType(p),
          s"TIMESTAMP_LTZ($p)" -> TimestampLTZNanosType(p),
          s"TIMESTAMP($p) WITHOUT TIME ZONE" -> TimestampNTZNanosType(p),
          s"TIMESTAMP($p) WITH LOCAL TIME ZONE" -> TimestampLTZNanosType(p)).foreach {
          case (spelling, expected) =>
            val expectedStruct = new StructType().add("c", expected)
            assert(DataType.fromDDL(s"c $spelling") === expectedStruct)
            assert(StructType.fromDDL(s"c $spelling") === expectedStruct)
            // A bare type string (no column name) resolves directly to the nanos type.
            assert(DataType.fromDDL(spelling) === expected)
        }
        // Bare TIMESTAMP(p) follows the session default timestamp type.
        withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> TimestampTypes.TIMESTAMP_NTZ.toString) {
          assert(DataType.fromDDL(s"c TIMESTAMP($p)") ===
            new StructType().add("c", TimestampNTZNanosType(p)))
        }
        withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> TimestampTypes.TIMESTAMP_LTZ.toString) {
          assert(DataType.fromDDL(s"c TIMESTAMP($p)") ===
            new StructType().add("c", TimestampLTZNanosType(p)))
        }
      }
    }
  }

  test("SPARK-57164: fromDDL maps TIMESTAMP_*(6) to GA micro types and rejects bad precision") {
    // Precision 6 maps to the GA micro types regardless of the preview flag.
    Seq("true", "false").foreach { flag =>
      withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> flag) {
        assert(DataType.fromDDL("c TIMESTAMP_NTZ(6)") ===
          new StructType().add("c", TimestampNTZType))
        assert(DataType.fromDDL("c TIMESTAMP_LTZ(6)") ===
          new StructType().add("c", TimestampType))
      }
    }
    // Out-of-range precision surfaces as INVALID_TIMESTAMP_PRECISION. The bare-type spelling is
    // used so the primary parser raises the precision error (a SparkThrowable), which
    // parseTypeWithFallback rethrows in preference to the fallback's parse error.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      Seq("TIMESTAMP_NTZ" -> "TIMESTAMP_NTZ", "TIMESTAMP_LTZ" -> "TIMESTAMP_LTZ").foreach {
        case (spelling, errorType) =>
          Seq(0, 5, 10).foreach { p =>
            checkError(
              exception = intercept[SparkException] {
                DataType.fromDDL(s"$spelling($p)")
              },
              condition = "INVALID_TIMESTAMP_PRECISION",
              parameters = Map("precision" -> p.toString, "type" -> errorType))
          }
      }
    }
    // With the flag off, nanos precisions are rejected with FEATURE_NOT_ENABLED.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
      Seq("TIMESTAMP_NTZ(9)", "TIMESTAMP_LTZ(7)").foreach { spelling =>
        checkError(
          exception = intercept[SparkException] {
            DataType.fromDDL(spelling)
          },
          condition = "FEATURE_NOT_ENABLED",
          parameters = Map(
            "featureName" -> "Nanosecond-precision timestamp types",
            "configKey" -> "spark.sql.timestampNanosTypes.enabled",
            "configValue" -> "true"))
      }
    }
  }

  test("SPARK-57164: nanos timestamp types via StructType.add(name, dataTypeString)") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      foreachNanosPrecision { p =>
        Seq(
          s"TIMESTAMP_NTZ($p)" -> TimestampNTZNanosType(p),
          s"TIMESTAMP_LTZ($p)" -> TimestampLTZNanosType(p),
          s"TIMESTAMP($p) WITHOUT TIME ZONE" -> TimestampNTZNanosType(p),
          s"TIMESTAMP($p) WITH LOCAL TIME ZONE" -> TimestampLTZNanosType(p)).foreach {
          case (spelling, expected) =>
            assert(new StructType().add("c", spelling) ===
              new StructType().add("c", expected))
        }
      }
    }
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
      checkError(
        exception = intercept[SparkException] {
          new StructType().add("c", "TIMESTAMP_NTZ(9)")
        },
        condition = "FEATURE_NOT_ENABLED",
        parameters = Map(
          "featureName" -> "Nanosecond-precision timestamp types",
          "configKey" -> "spark.sql.timestampNanosTypes.enabled",
          "configValue" -> "true"))
    }
  }

  test("SPARK-57164: parseTypeWithFallback resolves nanos types via DDL and JSON fallback") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      foreachNanosPrecision { p =>
        // DDL path: the primary parser (fromDDL) succeeds and the fallback is never consulted.
        assert(
          DataType.parseTypeWithFallback(
            s"c TIMESTAMP_NTZ($p)",
            DataType.fromDDL,
            fallbackParser = DataType.fromJson) ===
            new StructType().add("c", TimestampNTZNanosType(p)))
        // JSON fallback path: the DDL parser fails on the quoted JSON name, so the JSON parser
        // handles it. This is the single best guard against Family A (DDL) and Family B (JSON)
        // drifting apart.
        val jsonName = TimestampLTZNanosType(p).typeName // "timestamp_ltz(p)"
        assert(
          DataType.parseTypeWithFallback(
            s"""\"$jsonName\"""",
            parser = DataType.fromDDL,
            fallbackParser = DataType.fromJson) === TimestampLTZNanosType(p))
      }
    }
  }

  test("SPARK-57955: integer type parameters that overflow Int surface a proper error") {
    // The grammar backs length/precision/scale/SRID with `INTEGER_VALUE : DIGIT+` (an unbounded
    // digit run), so a value > Int.MaxValue overflows Int. It must raise a Spark error with an
    // error class -- mirroring the existing TIMESTAMP(p) behavior -- rather than a raw
    // NumberFormatException. `tooLarge` is Int.MaxValue + 1, the first value that overflows.
    val tooLarge = (Int.MaxValue.toLong + 1).toString // 2147483648

    // A parameter equal to Int.MaxValue does NOT overflow: it parses to an Int and is then handled
    // by each type's own validation, so no DATATYPE_PARAMETER_VALUE_OUT_OF_RANGE is raised for it.
    // CHAR(Int.MaxValue) is a valid declaration (only length >= 0 is checked at construction).
    assert(CatalystSqlParser.parseDataType(s"CHAR(${Int.MaxValue})") === CharType(Int.MaxValue))

    // DECIMAL precision reuses DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION (a
    // SparkArithmeticException): an overflowing value trivially exceeds the max precision of 38,
    // matching the error DECIMAL(50) already produces. Covers both the scale-present and
    // scale-absent call sites.
    Seq(s"DECIMAL($tooLarge, 2)", s"DECIMAL($tooLarge)").foreach { typeString =>
      checkError(
        exception = intercept[SparkArithmeticException] {
          CatalystSqlParser.parseDataType(typeString)
        },
        condition = "DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION",
        parameters = Map("precision" -> tooLarge, "maxPrecision" -> "38"))
    }

    // DECIMAL scale and CHAR/VARCHAR length use the generic DATATYPE_PARAMETER_VALUE_OUT_OF_RANGE.
    // Both the bare and the COLLATE-qualified CHAR/VARCHAR branches are exercised.
    Seq(
      s"DECIMAL(10, $tooLarge)" -> ("scale", "DECIMAL"),
      s"CHAR($tooLarge)" -> ("length", "CHAR"),
      s"CHAR($tooLarge) COLLATE UTF8_BINARY" -> ("length", "CHAR"),
      s"VARCHAR($tooLarge)" -> ("length", "VARCHAR"),
      s"VARCHAR($tooLarge) COLLATE UTF8_BINARY" -> ("length", "VARCHAR")).foreach {
      case (typeString, (parameter, typeName)) =>
        checkError(
          exception = intercept[SparkException] {
            CatalystSqlParser.parseDataType(typeString)
          },
          condition = "DATATYPE_PARAMETER_VALUE_OUT_OF_RANGE",
          parameters = Map(
            "parameter" -> parameter,
            "value" -> tooLarge,
            "type" -> typeName))
    }

    // TIME precision reuses UNSUPPORTED_TIME_PRECISION.
    checkError(
      exception = intercept[SparkException] {
        CatalystSqlParser.parseDataType(s"TIME($tooLarge)")
      },
      condition = "UNSUPPORTED_TIME_PRECISION",
      parameters = Map("precision" -> tooLarge))

    // GEOMETRY/GEOGRAPHY SRID reuses ST_INVALID_SRID_VALUE (a SparkIllegalArgumentException): an
    // overflowing SRID surfaces the same error as an in-range but unsupported SRID.
    Seq(s"GEOMETRY($tooLarge)", s"GEOGRAPHY($tooLarge)").foreach { typeString =>
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          CatalystSqlParser.parseDataType(typeString)
        },
        condition = "ST_INVALID_SRID_VALUE",
        parameters = Map("srid" -> tooLarge))
    }

    // An unsupported parameterized type must not leak a raw NumberFormatException from rendering
    // its (oversized) parameter into the error message.
    checkError(
      exception = intercept[ParseException] {
        CatalystSqlParser.parseDataType(s"FOO($tooLarge)")
      },
      condition = "UNSUPPORTED_DATATYPE",
      parameters = Map("typeName" -> s""""FOO($tooLarge)""""))

    // The JSON path (DataType.fromJson) is guarded consistently with the parser path, for every
    // capture that converts to Int: decimal precision, decimal scale, char length, varchar length.
    checkError(
      exception = intercept[SparkArithmeticException] {
        DataType.fromJson(s""""decimal($tooLarge,2)"""")
      },
      condition = "DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION",
      parameters = Map("precision" -> tooLarge, "maxPrecision" -> "38"))
    Seq(
      s"decimal(10,$tooLarge)" -> ("scale", "DECIMAL"),
      s"char($tooLarge)" -> ("length", "CHAR"),
      s"varchar($tooLarge)" -> ("length", "VARCHAR")).foreach {
      case (jsonName, (parameter, typeName)) =>
        checkError(
          exception = intercept[SparkException] {
            DataType.fromJson(s""""$jsonName"""")
          },
          condition = "DATATYPE_PARAMETER_VALUE_OUT_OF_RANGE",
          parameters = Map(
            "parameter" -> parameter,
            "value" -> tooLarge,
            "type" -> typeName))
    }

    // The legacy case-class type-string parser (Spark <= 1.1 Parquet compatibility) is guarded the
    // same way. It is only reachable as a fallback from StructType.fromString when JSON parsing
    // fails, so it must not leak a raw NumberFormatException either.
    checkError(
      exception = intercept[SparkArithmeticException] {
        LegacyTypeStringParser.parseString(s"DecimalType($tooLarge,2)")
      },
      condition = "DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION",
      parameters = Map("precision" -> tooLarge, "maxPrecision" -> "38"))
    checkError(
      exception = intercept[SparkException] {
        LegacyTypeStringParser.parseString(s"DecimalType(10,$tooLarge)")
      },
      condition = "DATATYPE_PARAMETER_VALUE_OUT_OF_RANGE",
      parameters = Map("parameter" -> "scale", "value" -> tooLarge, "type" -> "DECIMAL"))
  }

  test("SPARK-59545: PostProcessor leaves a context its parent no longer holds alone") {
    // The state ANTLR's finally-driven exitRule presents after an error interrupted the identifier
    // rewrite halfway: the context still holds its token, but the parent, which held the context
    // as its last child, has had it removed and nothing put back. A second run of the listener
    // used to remove the parent's last child regardless and fail with an IndexOutOfBoundsException
    // that replaced the original error.
    val parent = new ParserRuleContext()
    val ctx = new SqlBaseParser.QuotedIdentifierContext(parent, 0)
    val token = new CommonToken(SqlBaseParser.BACKQUOTED_IDENTIFIER, "`a`")
    ctx.addChild(new TerminalNodeImpl(token))
    // Attach and remove, so the parent's child list is empty rather than never created: that is
    // what a second exitRule finds, and the only state in which the old code threw.
    parent.addChild(ctx)
    parent.removeLastChild()
    PostProcessor.exitQuotedIdentifier(ctx)
    assert(parent.getChildCount === 0)
    assert(ctx.getChild(0).getPayload == token)
  }

  test("SPARK-59545: PostProcessor leaves a context that matched no token alone") {
    // The other state an unwinding error can present: the context is attached to its parent but
    // the error struck before its token was consumed. The listener used to detach it and then fail
    // with a NullPointerException reading the token that is not there.
    val parent = new ParserRuleContext()
    val ctx = new SqlBaseParser.NonReservedContext(parent, 0)
    parent.addChild(ctx)
    PostProcessor.exitNonReserved(ctx)
    assert(parent.getChildCount === 1)
    assert(parent.getChild(0) == ctx)
    assert(ctx.getChildCount === 0)
  }

  test("SPARK-59545: the identifier rewrite does not replace the overflow that interrupted it") {
    // A type nested deeply enough to exhaust a small stack, written with backquoted identifiers so
    // that PostProcessor's identifier rewrite is on the unwinding path. Where the overflow lands
    // moves with the JIT's frame layouts and cannot be forced from here, so this states the
    // property a caller relies on rather than reproducing the failure: however the parse
    // overflows, cold or warm, what comes out is the StackOverflowError itself. The two tests
    // above pin the exact states that broke.
    val deep = "struct<`>`:" * 1000 + "int" + ">" * 1000
    (1 to 2).foreach { attempt =>
      @volatile var thrown: Throwable = null
      val runnable: Runnable = () => {
        try CatalystSqlParser.parseDataType(deep) catch { case e: Throwable => thrown = e }
      }
      val t = new Thread(null, runnable, s"spark-59545-deep-type-$attempt", 256 * 1024)
      t.start()
      t.join()
      if (!thrown.isInstanceOf[StackOverflowError]) {
        fail(s"attempt $attempt: expected the StackOverflowError itself, got $thrown", thrown)
      }
    }
  }

  test("enabled VECTOR DDL accepts aliases and nesting and round-trips through SQL") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      Seq(
        "VECTOR(768, FLOAT)" -> VectorDataType(FloatType, 768),
        "VECTOR(1, FLOAT)" -> VectorDataType(FloatType, 1),
        "VECTOR(16384, DOUBLE)" -> VectorDataType(DoubleType, 16384),
        "vector(4, real)" -> VectorDataType(FloatType, 4),
        "Vector(3, Double)" -> VectorDataType(DoubleType, 3),
        "VECTOR(4, DOUBLE)" -> VectorDataType(DoubleType, 4),
        "STRUCT<v: VECTOR(3, FLOAT)>" -> new StructType().add("v", VectorDataType(FloatType, 3)),
        "ARRAY<VECTOR(3, FLOAT)>" -> ArrayType(VectorDataType(FloatType, 3)),
        "MAP<STRING, VECTOR(3, FLOAT)>" -> MapType(StringType, VectorDataType(FloatType, 3))
      ).foreach { case (ddl, expected) =>
        assert(CatalystSqlParser.parseDataType(ddl) === expected, ddl)
      }
      VectorDataType.SUPPORTED_ELEMENT_TYPES.foreach { elementType =>
        val vector = VectorDataType(elementType, 5)
        assert(DataType.fromDDL(vector.sql) === vector)
      }
    }
  }

  test("VECTOR DDL with a zero or an out-of-range dimension fails with DIMENSION") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      Seq("0", "16385", "99999999999").foreach { dimension =>
        val declaration = s"VECTOR($dimension, FLOAT)"
        val ddl = s"STRUCT<first: VECTOR(1, DOUBLE), second: ARRAY<$declaration>>"
        val start = ddl.indexOf(declaration)
        checkError(
          exception = intercept[SparkIllegalArgumentException] {
            CatalystSqlParser.parseDataType(ddl)
          },
          condition = "INVALID_VECTOR_TYPE.DIMENSION",
          sqlState = "22023",
          parameters = Map("dimension" -> dimension, "maxDimension" -> "16384"),
          context = ExpectedContext(fragment = declaration, start = start,
            stop = start + declaration.length - 1))
      }
    }
  }

  test("VECTOR DDL with a parameter marker as the dimension fails with DIMENSION") {
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "true",
        SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "false") {
      Seq("?", ":d").foreach { marker =>
        val declaration = s"VECTOR($marker, FLOAT)"
        val ddl = s"STRUCT<v: $declaration>"
        val start = ddl.indexOf(declaration)
        checkError(
          exception = intercept[SparkIllegalArgumentException] {
            CatalystSqlParser.parseDataType(ddl)
          },
          condition = "INVALID_VECTOR_TYPE.DIMENSION",
          sqlState = "22023",
          parameters = Map("dimension" -> marker, "maxDimension" -> "16384"),
          context = ExpectedContext(fragment = declaration, start = start,
            stop = start + declaration.length - 1))
      }
    }
  }

  test("VECTOR DDL with an unsupported coordinate type fails with COORDINATE_TYPE") {
    val supportedTypes =
      VectorDataType.SUPPORTED_ELEMENT_TYPES.map(t => DataTypeErrors.toSQLType(t)).mkString(", ")
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      Seq(
        "INT" -> IntegerType,
        "INTEGER" -> IntegerType,
        "BIGINT" -> LongType,
        "LONG" -> LongType,
        "STRING" -> StringType,
        "VECTOR(2, FLOAT)" -> VectorDataType(FloatType, 2)).foreach {
        case (ddl, elementType) =>
          checkError(
            exception = intercept[SparkIllegalArgumentException] {
              CatalystSqlParser.parseDataType(s"VECTOR(3, $ddl)")
            },
            condition = "INVALID_VECTOR_TYPE.COORDINATE_TYPE",
            sqlState = "22023",
            parameters = Map(
              "coordinateType" -> DataTypeErrors.toSQLType(elementType),
              "supportedTypes" -> supportedTypes))
      }
    }
  }

  test("VECTOR DDL with misplaced or missing parameters is a syntax error") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      // The dimension precedes the coordinate type. It can be an unsigned integer literal
      // or a parameter marker unless spark.sql.legacy.parameterSubstitution.constantsOnly is true.
      Seq("VECTOR(-1, FLOAT)", "VECTOR(FLOAT, 3)", "VECTOR()").foreach { ddl =>
        checkVectorSyntaxError(ddl, "'('")
      }
    }
  }

  test("VECTOR without both parameters is an unsupported type name") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      // Without both parameters, VECTOR is not the vector type, so it is an unknown type name.
      Seq("VECTOR(3)", "VECTOR").foreach { ddl =>
        checkError(
          exception = intercept(ddl),
          condition = "UNSUPPORTED_DATATYPE",
          sqlState = "0A000",
          parameters = Map("typeName" -> DataTypeErrors.toSQLType(ddl)))
      }
    }
  }

  test("the grammar rejects VECTOR declarations when disabled, before checking dimensions") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      val declarations = Seq("VECTOR(3, FLOAT)", "VECTOR(0, DOUBLE)", "VECTOR(16385, FLOAT)",
        "VECTOR(99999999999, FLOAT)", "ARRAY<VECTOR(3, FLOAT)>", "STRUCT<v: VECTOR(3, FLOAT)>")
      declarations.foreach { ddl =>
        checkError(
          exception = intercept[ParseException](DataType.fromDDL(ddl)),
          condition = "PARSE_SYNTAX_ERROR",
          sqlState = "42601",
          parameters = Map("error" -> "'VECTOR'", "hint" -> ""))
      }
    }
  }

  test("a configured parser keeps its VECTOR setting when the session setting changes") {
    val ddl = "VECTOR(3, FLOAT)"
    val tokens = new CommonTokenStream(new SqlBaseLexer(CharStreams.fromString(ddl)))
    val parser = new SqlBaseParser(tokens)
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      AbstractParser.configureParser(parser, ddl, tokens, SQLConf.get)
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      val parsed = CatalystSqlParser.astBuilder.visitSingleDataType(parser.singleDataType())
      assert(parsed === VectorDataType(FloatType, 3))
    }
  }

  test("each parse reads the current VECTOR setting") {
    Seq(false, true, false).foreach { enabled =>
      withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> enabled.toString) {
        if (enabled) {
          assert(DataType.fromDDL("VECTOR(3, FLOAT)") === VectorDataType(FloatType, 3))
        } else {
          checkError(
            exception = intercept[ParseException](DataType.fromDDL("VECTOR(3, FLOAT)")),
            condition = "PARSE_SYNTAX_ERROR",
            sqlState = "42601",
            parameters = Map("error" -> "'VECTOR'", "hint" -> ""))
        }
      }
    }
  }

  private def checkVectorSyntaxError(ddl: String, error: String): Unit = {
    checkError(
      exception = intercept(ddl),
      condition = "PARSE_SYNTAX_ERROR",
      sqlState = "42601",
      parameters = Map("error" -> error, "hint" -> ""))
  }

  test("vector is still a valid identifier") {
    Seq("true", "false").foreach { enabled =>
      withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> enabled) {
        assert(CatalystSqlParser.parseTableSchema("vector INT, v2 ARRAY<FLOAT>") ===
          StructType(Seq(
            StructField("vector", IntegerType),
            StructField("v2", ArrayType(FloatType)))))
        CatalystSqlParser.parsePlan("SELECT vector, vector(1, col) FROM vector")
      }
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      assert(CatalystSqlParser.parseTableSchema("vector VECTOR(3, FLOAT)") ===
        StructType(Seq(StructField("vector", VectorDataType(FloatType, 3)))))
    }
  }

  test("FILE is a non-reserved keyword and can still be used as an identifier") {
    assert(CatalystSqlParser.parseTableSchema("file INT, file2 FILE EXTERNAL") ===
      StructType(Seq(StructField("file", IntegerType), StructField("file2", FileType.external))))
    assert(CatalystSqlParser.parseExpression("file").sql === "file")
  }

  test("FILE is not recognized when the FILE type is disabled") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
      Seq("FILE", "FILE EXTERNAL", "array<FILE EXTERNAL>").foreach { ddl =>
        intercept(ddl)
      }
    }
  }
}
