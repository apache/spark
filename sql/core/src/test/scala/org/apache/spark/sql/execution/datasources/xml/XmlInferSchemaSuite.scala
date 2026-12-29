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
package org.apache.spark.sql.execution.datasources.xml

import java.io.File
import java.nio.file.Files
import java.util.UUID

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Encoders, QueryTest, Row}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{
  ArrayType,
  BooleanType,
  DateType,
  DecimalType,
  DoubleType,
  IntegerType,
  LongType,
  StringType,
  StructField,
  StructType,
  TimestampLTZNanosType,
  TimestampType,
  TimeType
}

class XmlInferSchemaSuite
    extends SharedSparkSession
    with TestXmlData
    with XmlSchemaInferenceCaseSensitivityTests {

  protected val legacyParserEnabled: Boolean = false

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.LEGACY_XML_PARSER_ENABLED, legacyParserEnabled)

  private val baseOptions = Map("rowTag" -> "ROW")

  private val ignoreSurroundingSpacesOptions = Map("ignoreSurroundingSpaces" -> "true")

  private val notIgnoreSurroundingSpacesOptions = Map("ignoreSurroundingSpaces" -> "false")

  private val valueTagName = "_VALUE"

  def readData(xmlString: Seq[String], options: Map[String, String] = Map.empty): DataFrame = {
    val dataset = spark.createDataset(spark.sparkContext.parallelize(xmlString))(Encoders.STRING)
    spark.read.options(baseOptions ++ options).xml(dataset)
  }

  override protected def customSQLConf
      : Map[String, String] = Map.empty

  // TODO: add tests for type widening
  test("Type conflict in primitive field values") {
    val xmlDF = readData(primitiveFieldValueTypeConflict, Map("nullValue" -> ""))
    val expectedSchema = StructType(
      StructField("num_bool", StringType, true) ::
      StructField("num_num_1", LongType, true) ::
      StructField("num_num_2", DoubleType, true) ::
      StructField("num_num_3", DoubleType, true) ::
      StructField("num_str", StringType, true) ::
      StructField("str_bool", StringType, true) :: Nil
    )
    val expectedAns = Row("true", 11L, null, 1.1, "13.1", "str1") ::
      Row("12", null, 21474836470.9, null, null, "true") ::
      Row("false", 21474836470L, 92233720368547758070d, 100, "str1", "false") ::
      Row(null, 21474836570L, 1.1, 21474836470L, "92233720368547758070", null) :: Nil
    assert(expectedSchema == xmlDF.schema)
    checkAnswer(xmlDF, expectedAns)
  }

  test("Type conflict in complex field values") {
    val xmlDF = readData(
      complexFieldValueTypeConflict,
      Map("nullValue" -> "", "ignoreSurroundingSpaces" -> "true")
    )
    // XML will merge an array and a singleton into an array
    val expectedSchema = StructType(
      StructField("array", ArrayType(LongType, true), true) ::
      StructField("num_struct", StringType, true) ::
      StructField("str_array", ArrayType(StringType), true) ::
      StructField("struct", StructType(StructField("field", StringType, true) :: Nil), true) ::
      StructField("struct_array", ArrayType(StringType), true) :: Nil
    )

    assert(expectedSchema === xmlDF.schema)
    checkAnswer(
      xmlDF,
      Row(Seq(null), "11", Seq("1", "2", "3"), Row(null), Seq(null)) ::
      Row(Seq(null), """<field>false</field>""", Seq(null), Row(null), Seq(null)) ::
      Row(Seq(4, 5, 6), null, Seq("str"), Row(null), Seq("7", "8", "9")) ::
      Row(Seq(7), null, Seq("str1", "str2", "33"), Row("str"), Seq("""<field>true</field>""")) ::
      Nil
    )
  }

  test("Type conflict in array elements") {
    val xmlDF =
      readData(
        arrayElementTypeConflict,
        Map("ignoreSurroundingSpaces" -> "true", "nullValue" -> ""))

    val expectedSchema = StructType(
      StructField(
        "array1",
        ArrayType(StructType(StructField("element", ArrayType(StringType)) :: Nil), true),
        true
      ) ::
      StructField(
        "array2",
        ArrayType(StructType(StructField("field", LongType, true) :: Nil), true),
        true
      ) ::
      StructField("array3", ArrayType(StringType, true), true) :: Nil
    )

    assert(xmlDF.schema === expectedSchema)
    checkAnswer(
      xmlDF,
      Row(
        Seq(
          Row(List("1", "1.1", "true", null, "<array></array>", "<object></object>")),
          Row(
            List(
              """<array>
            |            <element>2</element>
            |            <element>3</element>
            |            <element>4</element>
            |         </array>""".stripMargin,
              """<object>
            |            <field>str</field>
            |         </object>""".stripMargin
            )
          )
        ),
        Seq(Row(214748364700L), Row(1)),
        null
      ) ::
      Row(null, null, Seq("""<field>str</field>""", """<field>1</field>""")) ::
      Row(null, null, Seq("1", "2", "3")) :: Nil
    )
  }

  test("Handling missing fields") {
    val xmlDF = readData(missingFields)

    val expectedSchema = StructType(
      StructField("a", BooleanType, true) ::
      StructField("b", LongType, true) ::
      StructField("c", ArrayType(LongType, true), true) ::
      StructField("d", StructType(StructField("field", BooleanType, true) :: Nil), true) ::
      StructField("e", StringType, true) :: Nil
    )

    assert(expectedSchema === xmlDF.schema)

  }

  test("Complex field and type inferring") {
    val xmlDF = readData(complexFieldAndType1, Map("prefersDecimal" -> "true"))
    val expectedSchema = StructType(
      StructField(
        "arrayOfArray1",
        ArrayType(StructType(StructField("item", ArrayType(StringType, true)) :: Nil)),
        true
      ) ::
      StructField(
        "arrayOfArray2",
        ArrayType(StructType(StructField("item", ArrayType(DecimalType(21, 1), true)) :: Nil), true)
      ) ::
      StructField("arrayOfBigInteger", ArrayType(DecimalType(21, 0), true), true) ::
      StructField("arrayOfBoolean", ArrayType(BooleanType, true), true) ::
      StructField("arrayOfDouble", ArrayType(DoubleType, true), true) ::
      StructField("arrayOfInteger", ArrayType(LongType, true), true) ::
      StructField("arrayOfLong", ArrayType(DecimalType(20, 0), true), true) ::
      StructField("arrayOfNull", ArrayType(StringType, true), true) ::
      StructField("arrayOfString", ArrayType(StringType, true), true) ::
      StructField(
        "arrayOfStruct",
        ArrayType(
          StructType(
            StructField("field1", BooleanType, true) ::
            StructField("field2", StringType, true) ::
            StructField("field3", StringType, true) :: Nil
          ),
          true
        ),
        true
      ) ::
      StructField(
        "struct",
        StructType(
          StructField("field1", BooleanType, true) ::
          StructField("field2", DecimalType(20, 0), true) :: Nil
        ),
        true
      ) ::
      StructField(
        "structWithArrayFields",
        StructType(
          StructField("field1", ArrayType(LongType, true), true) ::
          StructField("field2", ArrayType(StringType, true), true) :: Nil
        ),
        true
      ) :: Nil
    )
    assert(expectedSchema === xmlDF.schema)
  }

  test("complex arrays") {
    val xmlDF = readData(complexFieldAndType2)
    val expectedSchemaArrayOfArray1 = new StructType().add(
      "arrayOfArray1",
      ArrayType(
        new StructType()
          .add("array", ArrayType(new StructType().add("item", ArrayType(LongType))))
      )
    )
    assert(xmlDF.select("arrayOfArray1").schema === expectedSchemaArrayOfArray1)
    checkAnswer(
      xmlDF.select("arrayOfArray1"),
      Row(
        Seq(
          Row(Seq(Row(Seq(5)))),
          Row(Seq(Row(Seq(6, 7)), Row(Seq(8))))
        )
      ) :: Nil
    )
    val expectedSchemaArrayOfArray2 = new StructType().add(
      "arrayOfArray2",
      ArrayType(
        new StructType()
          .add(
            "array",
            ArrayType(
              new StructType().add(
                "item",
                ArrayType(
                  new StructType()
                    .add("inner1", StringType)
                    .add("inner2", ArrayType(StringType))
                    .add("inner3", ArrayType(new StructType().add("inner4", ArrayType(LongType))))
                )
              )
            )
          )
      )
    )
    assert(xmlDF.select("arrayOfArray2").schema === expectedSchemaArrayOfArray2)
    checkAnswer(
      xmlDF.select("arrayOfArray2"),
      Row(
        Seq(
          Row(Seq(Row(Seq(Row("str1", null, null))))),
          Row(
            Seq(
              Row(null),
              Row(Seq(Row(null, Seq("str3", "str33"), null), Row("str11", Seq("str4"), null)))
            )
          ),
          Row(Seq(Row(Seq(Row(null, null, Seq(Row(Seq(2, 3)), Row(null)))))))
        )
      ) :: Nil
    )
  }

  test("Complex field and type inferring with null in sampling") {
    val xmlDF = readData(xmlNullStruct)
    val expectedSchema = StructType(
      StructField(
        "headers",
        StructType(
          StructField("Charset", StringType, true) ::
          StructField("Host", StringType, true) :: Nil
        ),
        true
      ) ::
      StructField("ip", StringType, true) ::
      StructField("nullstr", StringType, true) :: Nil
    )

    assert(expectedSchema === xmlDF.schema)
    checkAnswer(
      xmlDF.select("nullStr", "headers.Host"),
      Seq(Row("", "1.abc.com"), Row("", null), Row("", null), Row("", null))
    )
  }

  test("empty records") {
    val emptyDF = readData(emptyRecords)
    val expectedSchema = new StructType()
      .add(
        "a",
        new StructType()
          .add(
            "struct",
            StructType(StructField("b", StructType(StructField("c", StringType) :: Nil)) :: Nil)))
      .add(
        "b",
        new StructType()
          .add(
            "item",
            ArrayType(
              new StructType().add("c", StructType(StructField("struct", StringType) :: Nil)))))
    assert(emptyDF.schema === expectedSchema)
  }

  test("nulls in arrays") {
    val expectedSchema = StructType(
      StructField(
        "field1",
        ArrayType(
          new StructType()
            .add("array1", ArrayType(new StructType().add("array2", ArrayType(StringType))))
        )
      ) ::
      StructField(
        "field2",
        ArrayType(
          new StructType()
            .add("array1", ArrayType(StructType(StructField("Test", LongType) :: Nil)))
        )
      ) :: Nil
    )
    val expectedAns = Seq(
      Row(Seq(Row(Seq(Row(Seq("value1", "value2")), Row(null))), Row(null)), null),
      Row(null, Seq(Row(null), Row(Seq(Row(1), Row(null))))),
      Row(Seq(Row(null), Row(Seq(Row(null)))), Seq(Row(null)))
    )
    val xmlDF = readData(nullsInArrays)
    assert(xmlDF.schema === expectedSchema)
    checkAnswer(xmlDF, expectedAns)
  }

  test("corrupt records: fail fast mode") {
    // fail fast mode is covered in the testcase: DSL test for failing fast in XmlSuite
    val schemaOne = StructType(
      StructField("a", StringType, true) ::
      StructField("b", StringType, true) ::
      StructField("c", StringType, true) :: Nil
    )
    // `DROPMALFORMED` mode should skip corrupt records
    val xmlDFOne = readData(corruptRecords, Map("mode" -> "DROPMALFORMED"))
    checkAnswer(
      xmlDFOne,
      Row("1", "2", null) ::
      Row("str_a_4", "str_b_4", "str_c_4") :: Nil
    )
    assert(xmlDFOne.schema === schemaOne)
  }

  test("turn non-nullable schema into a nullable schema") {
    // XML field is missing.
    val missingFieldInput = """<ROW><c1>1</c1></ROW>"""
    val missingFieldInputDS =
      spark.createDataset(spark.sparkContext.parallelize(missingFieldInput :: Nil))(Encoders.STRING)
    // XML filed is null.
    val nullValueInput = """<ROW><c1>1</c1><c2/></ROW>"""
    val nullValueInputDS =
      spark.createDataset(spark.sparkContext.parallelize(nullValueInput :: Nil))(Encoders.STRING)

    val schema = StructType(
      Seq(
        StructField("c1", IntegerType, nullable = false),
        StructField("c2", IntegerType, nullable = false)
      )
    )
    val expected = schema.asNullable

    Seq(missingFieldInputDS, nullValueInputDS).foreach { xmlStringDS =>
      Seq("DROPMALFORMED", "FAILFAST", "PERMISSIVE").foreach { mode =>
        val df = spark.read
          .option("mode", mode)
          .option("rowTag", "ROW")
          .schema(schema)
          .xml(xmlStringDS)
        assert(df.schema == expected)
        checkAnswer(df, Row(1, null) :: Nil)
      }
      withSQLConf(SQLConf.LEGACY_RESPECT_NULLABILITY_IN_TEXT_DATASET_CONVERSION.key -> "true") {
        checkAnswer(
          spark.read
            .schema(
              StructType(
                StructField("c1", LongType, nullable = false) ::
                StructField("c2", LongType, nullable = false) :: Nil
              )
            )
            .option("rowTag", "ROW")
            .option("mode", "DROPMALFORMED")
            .xml(xmlStringDS),
          // It is for testing legacy configuration. This is technically a bug as
          // `0` has to be `null` but the schema is non-nullable.
          Row(1, 0)
        )
      }
    }
  }

  test("XML with partitions") {
    def makePartition(rows: Seq[String], parent: File, partName: String, partValue: Any): File = {
      val spark = this.spark
      import spark.implicits._
      val p = new File(parent, s"$partName=${partValue.toString}")
      (Seq("<ROWS>") ++ rows ++ Seq("</ROWS>")).toDF("data")
        .coalesce(1)
        .write.text(p.getAbsolutePath)
      p
    }

    withTempPath(root => {
      withTempView("test_myxml_with_part") {
        val d1 = new File(root, "d1=1")
        // root/d1=1/col1=abc
        makePartition(
          (2 to 5).map(i => s"""<ROW><a>1</a><b>str$i</b></ROW>"""),
          d1,
          "col1",
          "abc"
        )

        // root/d1=1/col1=abd
        makePartition(
          (6 to 10).map(i => s"""<ROW><a>1</a><c>str$i</c></ROW>"""),
          d1,
          "col1",
          "abd"
        )
        val expectedSchema = new StructType()
          .add("a", LongType)
          .add("b", StringType)
          .add("c", StringType)
          .add("d1", IntegerType)
          .add("col1", StringType)

        val df = spark.read.option("rowTag", "ROW").xml(root.getAbsolutePath)
        assert(df.schema === expectedSchema)
        assert(df.where(col("d1") === 1).where(col("col1") === "abc").select("a").count() == 4)
        assert(df.where(col("d1") === 1).where(col("col1") === "abd").select("a").count() == 5)
        assert(df.where(col("d1") === 1).select("a").count() == 9)
      }
    })
  }

  test("value tag - type conflict and root level value tags") {
    val xmlDF = readData(valueTagsTypeConflict, ignoreSurroundingSpacesOptions)
    val expectedSchema = new StructType()
      .add(valueTagName, ArrayType(StringType))
      .add(
        "a",
        new StructType()
          .add(valueTagName, LongType)
          .add("b", new StructType().add(valueTagName, StringType).add("c", LongType))
      )
    assert(xmlDF.schema == expectedSchema)
    val expectedAns = Seq(
      Row(Seq("13.1", "string"), Row(11, Row("true", 1))),
      Row(Seq("string", "true"), Row(21474836470L, Row("false", 2))),
      Row(Seq("92233720368547758070"), Row(null, Row("12", 3)))
    )
    checkAnswer(xmlDF, expectedAns)
  }

  test("value tag - spaces and empty values") {
    val expectedSchema = new StructType()
      .add(valueTagName, ArrayType(StringType))
      .add("a", new StructType().add(valueTagName, StringType).add("b", LongType))
    // even though we don't ignore the surrounding spaces of characters,
    // we won't put whitespaces as value tags :)
    val xmlDFWSpaces =
      readData(emptyValueTags, notIgnoreSurroundingSpacesOptions)
    val xmlDFWOSpaces = readData(emptyValueTags, ignoreSurroundingSpacesOptions)
    assert(xmlDFWSpaces.schema == expectedSchema)
    assert(xmlDFWOSpaces.schema == expectedSchema)

    val expectedAnsWSpaces = Seq(
      Row(Seq("\n    str1\n    ", "str2\n"), Row(null, 1)),
      Row(null, Row(" value", null)),
      Row(null, Row(null, 3)),
      Row(Seq("\n    str3\n"), Row(null, 4))
    )
    checkAnswer(xmlDFWSpaces, expectedAnsWSpaces)
    val expectedAnsWOSpaces = Seq(
      Row(Seq("str1", "str2"), Row(null, 1)),
      Row(null, Row("value", null)),
      Row(null, Row(null, 3)),
      Row(Seq("str3"), Row(null, 4))
    )
    checkAnswer(xmlDFWOSpaces, expectedAnsWOSpaces)
  }

  test("value tags - multiple lines") {
    val xmlDF = readData(multilineValueTags, ignoreSurroundingSpacesOptions)
    val expectedSchema =
      new StructType().add(valueTagName, ArrayType(StringType)).add("a", LongType)
    val expectedAns = Seq(
      Row(Seq("value1", "value2"), 1),
      Row(Seq("value3\n    value4"), 1)
    )
    assert(xmlDF.schema == expectedSchema)
    checkAnswer(xmlDF, expectedAns)
  }

  test("value tags - around structs") {
    val xmlDF = readData(valueTagsAroundStructs)
    val expectedSchema = new StructType()
      .add(valueTagName, ArrayType(StringType))
      .add(
        "a",
        new StructType()
          .add(valueTagName, ArrayType(StringType))
          .add("b", new StructType().add(valueTagName, LongType).add("c", LongType))
      )

    assert(xmlDF.schema == expectedSchema)
    val expectedAns = Seq(
      Row(
        Seq("value1", "value5"),
        Row(Seq("value2", "value4"), Row(3, 1))
      ),
      Row(
        Seq("value6"),
        Row(Seq("value4", "value5"), Row(null, null))
      ),
      Row(
        Seq("value1", "value5"),
        Row(Seq("value2", "value4"), Row(3, null))
      ),
      Row(
        Seq("value1"),
        Row(Seq("value2", "value4"), Row(3, null))
      )
    )
    checkAnswer(xmlDF, expectedAns)
  }

  test("value tags - around arrays") {
    val xmlDF = readData(valueTagsAroundArrays)
    val expectedSchema = new StructType()
      .add(valueTagName, ArrayType(StringType))
      .add(
        "array1",
        ArrayType(
          new StructType()
            .add(valueTagName, ArrayType(StringType))
            .add(
              "array2",
              ArrayType(new StructType()
                // The value tag is not of long type due to:
                // 1. when we infer the type for the array2 in the second array1,
                // it combines a struct type and a primitive type and results in a string type
                // 2. when we merge the inferred type for the first array2 and the second,
                // we are merging a struct with longtype value tag and a string type.
                // It results in merging the long type value tag with the primitive type
                // and thus finally we got a struct with string type value tag.
                .add(valueTagName, ArrayType(StringType))
                .add("num", LongType)))))
    assert(xmlDF.schema === expectedSchema)
    val expectedAns = Seq(
      Row(
        Seq("value1", "value8", "value12", "value13"),
        Seq(
          Row(
            Seq("value2", "value3", "value4", "value5", "value6\n        value7"),
            Seq(Row(Seq("1", "2"), 1), Row(Seq("2"), null))),
          Row(
            Seq("value9", "value10", "value11"),
            Seq(Row(null, 2), Row(null, null), Row(null, null), Row(Seq("3"), null))))),
      Row(
        null,
        Seq(
          Row(
            Seq("value1"), null))),
      Row(
        Seq("value1"),
        Seq(
          Row(
            null,
            Seq(Row(Seq("1"), null))))))
    checkAnswer(xmlDF, expectedAns)
  }

  test("value tag - user specifies a conflicting name for valueTag") {
    val xmlDF = readData(valueTagConflictName, Map("valueTag" -> "a"))
    val expectedSchema = new StructType().add("a", ArrayType(LongType))
    assert(xmlDF.schema == expectedSchema)
    checkAnswer(xmlDF, Seq(Row(Seq(1, 2))))
  }

  test("value tag - comments") {
    val xmlDF = readData(valueTagWithComments)
    val expectedSchema = new StructType()
      .add(valueTagName, LongType)
      .add("a", ArrayType(new StructType().add("_attr", LongType)))
    val expectedAns = Seq(
      Row(2, Seq(Row(null), Row(1))))
    assert(xmlDF.schema === expectedSchema)
    checkAnswer(xmlDF, expectedAns)
  }

  test("value tags - CDATA") {
    val xmlDF = readData(valueTagWithCDATA)
    val expectedSchema = new StructType()
      .add(valueTagName, StringType)
      .add("a", new StructType()
        .add(valueTagName, ArrayType(StringType))
        .add("b", ArrayType(LongType)))

    val expectedAns = Seq(
      Row(
        "This is a CDATA section containing <sample1> text.",
        Row(
          Seq(
            "This is a CDATA section containing <sample2> text.\n" +
              "        This is a CDATA section containing <sample3> text.",
            "This is a CDATA section containing <sample4> text."
          ),
          Seq(1, 2)
        )
      )
    )
    assert(xmlDF.schema === expectedSchema)
    checkAnswer(xmlDF, expectedAns)
  }

  test("value tag - equals to null value") {
    // A value tag equal to the nullValue option is treated as null during inference (matching
    // CSVInferSchema and the parser, which reads it as null), so it carries no type and the
    // all-null field canonicalizes to StringType rather than being inferred as LongType.
    val xmlDF = readData(valueTagIsNullValue, Map("nullValue" -> "1"))
    val expectedSchema = new StructType()
      .add(valueTagName, StringType)
    val expectedAns = Seq(Row(null))
    assert(xmlDF.schema === expectedSchema)
    checkAnswer(xmlDF, expectedAns)
  }

  test("SPARK-58133: empty values are not skipped during inference (no data loss)") {
    // An attribute that mixes empty ("") and numeric values across rows must infer as StringType,
    // not LongType. With the default nullValue (null), the parser does NOT read "" as null, so if
    // the column inferred LongType, convertTo("", LongType) would throw NumberFormatException and
    // PERMISSIVE-mode error recovery could silently drop sibling records. Inference therefore lets
    // an empty value fall through the cascade to StringType, keeping it consistent with the parser.
    val rows = Seq(
      """<ROW><entry Code="001">first</entry><entry Code="002">second</entry></ROW>""",
      """<ROW><entry Code="">third</entry><entry Code="003">fourth</entry></ROW>""",
      """<ROW><entry Code="004">fifth</entry><entry Code="">sixth</entry></ROW>""")
    val df = readData(rows)
    val entryStruct = df.schema("entry").dataType match {
      case ArrayType(s: StructType, _) => s
      case s: StructType => s
      case other => fail(s"Expected ArrayType(StructType) or StructType for `entry`, got $other")
    }
    assert(entryStruct("_Code").dataType === StringType)
    // All three rows (six entries) must survive -- the empty attribute must not trigger the
    // PERMISSIVE error-recovery path that drops sibling records.
    assert(df.count() === 3)
    assert(df.selectExpr("sum(size(entry))").head().getLong(0) === 6)
  }

  test("SPARK-58133: empty and numeric element values still infer via NullType") {
    // Empty *elements* (<c/>) are read as NullType by the parser's EndElement branch, so a column
    // mixing empty and numeric elements infers LongType and reads the empty element as null. This
    // documents the element/attribute asymmetry (only attribute empties fall through to String).
    val rows = Seq(
      """<ROW><c>1</c></ROW>""",
      """<ROW><c/></ROW>""",
      """<ROW><c>3</c></ROW>""")
    val df = readData(rows)
    assert(df.schema("c").dataType === LongType)
    checkAnswer(df, Seq(Row(1L), Row(null), Row(3L)))
  }

  test("TIME type inference") {
    val xmlString = Seq("""<ROW><t>13:31:24.123456</t></ROW>""")
    val df = readData(xmlString)
    assert(df.schema === new StructType().add("t", TimeType(TimeType.DEFAULT_PRECISION)))
    checkAnswer(df, Row(java.time.LocalTime.of(13, 31, 24, 123456000)))
  }

  test("TIME type inference - disabled when timeType.enabled is false") {
    withSQLConf(SQLConf.TIME_TYPE_ENABLED.key -> "false") {
      val xmlString = Seq("""<ROW><t>13:31:24</t></ROW>""")
      val df = readData(xmlString)
      // Falls through to TimestampType when TIME inference is disabled
      assert(df.schema.fields.head.dataType === TimestampType)
    }
  }

  test("TIME type inference - negative cases") {
    // Date strings should not infer as TIME
    val xmlDate = Seq("""<ROW><t>2024-01-15</t></ROW>""")
    val dfDate = readData(xmlDate)
    assert(dfDate.schema.fields.head.dataType === DateType)

    // Timestamp strings should not infer as TIME
    val xmlTs = Seq("""<ROW><t>2024-01-15T13:31:24</t></ROW>""")
    val dfTs = readData(xmlTs)
    assert(dfTs.schema.fields.head.dataType != TimeType(TimeType.DEFAULT_PRECISION))
  }

  test("TIME type inference - cross-row merge") {
    // TIME + TIME -> TIME
    val xmlTime = Seq(
      """<ROW><t>13:31:24</t></ROW>""",
      """<ROW><t>09:15:00.123</t></ROW>""")
    val dfTime = readData(xmlTime)
    assert(dfTime.schema === new StructType().add("t", TimeType(TimeType.DEFAULT_PRECISION)))

    // TIME + non-time string -> StringType
    val xmlMixed = Seq(
      """<ROW><t>13:31:24</t></ROW>""",
      """<ROW><t>not-a-time</t></ROW>""")
    val dfMixed = readData(xmlMixed)
    assert(dfMixed.schema.fields.head.dataType === StringType)

    // TIME + Date -> StringType (incompatible types widen)
    val xmlTimeDate = Seq(
      """<ROW><t>13:31:24</t></ROW>""",
      """<ROW><t>2024-01-15</t></ROW>""")
    val dfTimeDate = readData(xmlTimeDate)
    assert(dfTimeDate.schema.fields.head.dataType === StringType)
  }

  test("incremental inference widens the type across rows monotonically") {
    // Long -> Double: once a value forces Double, a later Long value must not narrow it back.
    val longThenDouble = Seq(
      """<ROW><v>1</v></ROW>""",
      """<ROW><v>1.5</v></ROW>""",
      """<ROW><v>2</v></ROW>""")
    assert(readData(longThenDouble).schema.fields.head.dataType === DoubleType)

    // Long -> String: an incompatible later value widens all the way to the top type.
    val longThenString = Seq(
      """<ROW><v>1</v></ROW>""",
      """<ROW><v>abc</v></ROW>""")
    assert(readData(longThenString).schema.fields.head.dataType === StringType)

    // The result is independent of row order (the merge is commutative).
    val doubleThenLong = Seq(
      """<ROW><v>1.5</v></ROW>""",
      """<ROW><v>2</v></ROW>""")
    assert(readData(doubleThenLong).schema.fields.head.dataType === DoubleType)
  }

  test("preferDate gates date inference (consistent with CSV)") {
    val xmlDate = Seq("""<ROW><d>2024-01-15</d></ROW>""")
    // preferDate controls whether date inference is attempted, matching CSVInferSchema: when true
    // a bare date infers as DateType; when false date inference is skipped and the value falls
    // through to timestamp inference.
    assert(readData(xmlDate, Map("preferDate" -> "true"))
      .schema.fields.head.dataType === DateType)
    assert(readData(xmlDate, Map("preferDate" -> "false"))
      .schema.fields.head.dataType === TimestampType)
  }

  test("incremental type casting yields the same schema as the legacy batch path") {
    // Incremental inference (the default) must produce the same inferred schema as the legacy
    // per-record path across a range of shapes: mixed numerics, nested structs, repeated elements
    // (arrays), attributes, value tags, cross-row widening to StringType, and -- the case that
    // makes incremental inference actually differ if the type-so-far is threaded naively --
    // prefersDecimal fields mixing a decimal and an integer, in both row orders.
    //
    // All records are read as a SINGLE partition so that the incremental path actually threads
    // one record's type into the next within the partition; with the default parallelism each
    // record lands in its own partition and both paths trivially agree via the final merge.
    def readOnePartition(xml: Seq[String], options: Map[String, String]): StructType = {
      val ds = spark.createDataset(spark.sparkContext.parallelize(xml, 1))(Encoders.STRING)
      spark.read.options(Map("rowTag" -> "ROW") ++ options).xml(ds).schema
    }

    val cases: Seq[(Seq[String], Map[String, String])] = Seq(
      Seq("""<ROW><a>1</a><b>1.5</b></ROW>""", """<ROW><a>2.5</a><b>3</b></ROW>""") -> Map.empty,
      Seq("""<ROW><n><x>1</x><y>t</y></n></ROW>""",
        """<ROW><n><x>2.0</x><y>u</y></n></ROW>""") -> Map.empty,
      Seq("""<ROW><arr>1</arr><arr>2</arr><arr>3.5</arr></ROW>""") -> Map.empty,
      Seq("""<ROW><e k="1">text</e></ROW>""", """<ROW><e k="2.5">other</e></ROW>""") -> Map.empty,
      Seq("""<ROW><v>2024-01-15</v></ROW>""",
        """<ROW><v>2024-01-15T10:00:00</v></ROW>""") -> Map.empty,
      Seq("""<ROW><v>1</v></ROW>""", """<ROW><v>not-a-number</v></ROW>""") -> Map.empty,
      // prefersDecimal: a decimal then an integer, and the reverse order.
      Seq("""<ROW><a>123.45</a></ROW>""", """<ROW><a>5</a></ROW>""") ->
        Map("prefersDecimal" -> "true"),
      Seq("""<ROW><a>5</a></ROW>""", """<ROW><a>123.45</a></ROW>""") ->
        Map("prefersDecimal" -> "true"),
      // Temporal family with a time-requiring timestampFormat, in both row orders. A date-only
      // value must widen with a timestamp identically whether it is seen first (so the field is
      // Date when the timestamp arrives) or last (so the field is Timestamp when the date arrives):
      // entering the temporal cascade at its top keeps the date-only value inferring as Date rather
      // than falling through to String, so `findWiderDateTimeType` widens Date + Timestamp to
      // Timestamp on both the incremental and the legacy path.
      Seq("""<ROW><v>2024-01-15T10:00:00</v></ROW>""", """<ROW><v>2024-01-15</v></ROW>""") ->
        Map("timestampFormat" -> "yyyy-MM-dd'T'HH:mm:ss"),
      Seq("""<ROW><v>2024-01-15</v></ROW>""", """<ROW><v>2024-01-15T10:00:00</v></ROW>""") ->
        Map("timestampFormat" -> "yyyy-MM-dd'T'HH:mm:ss"))

    cases.foreach { case (xml, options) =>
      val incremental = withSQLConf(
        SQLConf.XML_SCHEMA_INFERENCE_INCREMENTAL_TYPECASTING.key -> "true") {
        readOnePartition(xml, options)
      }
      val batch = withSQLConf(
        SQLConf.XML_SCHEMA_INFERENCE_INCREMENTAL_TYPECASTING.key -> "false") {
        readOnePartition(xml, options)
      }
      assert(incremental === batch, s"incremental and batch schemas differ for: $xml")
    }
  }

  test("SPARK-63437: incremental inference widens a temporal field to string on a bare integer") {
    // A bare integer such as 94105 infers as Long from scratch, and a date or timestamp merged
    // with Long widens to String. Incremental inference must give the same result when the field
    // is already temporal, rather than parsing the integer as a timestamp year, so the schema does
    // not depend on row order.
    val dateThenInteger = Seq(
      """<order><id>1</id><ship_date>2024-03-01</ship_date></order>""",
      """<order><id>2</id><ship_date>94105</ship_date></order>""")
    Seq(dateThenInteger, dateThenInteger.reverse).foreach { xml =>
      Seq("true", "false").foreach { incremental =>
        withSQLConf(SQLConf.XML_SCHEMA_INFERENCE_INCREMENTAL_TYPECASTING.key -> incremental) {
          // One partition, so the first record's inferred type feeds the second.
          val ds = spark.createDataset(spark.sparkContext.parallelize(xml, 1))(Encoders.STRING)
          val df = spark.read.option("rowTag", "order").xml(ds)
          assert(df.schema("ship_date").dataType === StringType,
            s"incremental=$incremental, rows=$xml")
          checkAnswer(df.select("id", "ship_date"), Seq(Row(1L, "2024-03-01"), Row(2L, "94105")))
        }
      }
    }
  }

  test("SPARK-57810: XML infers nanosecond LTZ timestamps from sub-microsecond fractional digits") {
    withSQLConf(
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true",
      SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ") {
      // A timestamp with >6 fractional digits and timezone info should infer as
      // TimestampLTZNanosType(9) when nanos types are enabled.
      val xmlNanos = Seq(
        """<ROW><ts>2025-06-15T12:30:45.123456789+00:00</ts></ROW>""")
      val df = readData(xmlNanos)
      assert(df.schema("ts").dataType === TimestampLTZNanosType(9),
        s"Expected TimestampLTZNanosType(9), got ${df.schema("ts").dataType}")
    }
  }

  test("SPARK-57810: XML infers TimestampType for <=6 fractional digits even with nanos enabled") {
    withSQLConf(
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true",
      SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ") {
      // A timestamp with exactly 6 fractional digits (microsecond precision) should still
      // infer as TimestampType, not nanos type.
      val xmlMicros = Seq(
        """<ROW><ts>2025-06-15T12:30:45.123456+00:00</ts></ROW>""")
      val df = readData(xmlMicros)
      assert(df.schema("ts").dataType === TimestampType,
        s"Expected TimestampType, got ${df.schema("ts").dataType}")
    }
  }

  test("SPARK-57810: XML inferred type is TimestampType for mixed nano/micro LTZ rows") {
    // When some rows have >6 fractional digits (nano) and others have <=6 (micro), the inferred
    // type must widen to TimestampType since compatibleType merges LTZ nanos + LTZ to LTZ.
    withSQLConf(
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true",
      SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ") {
      val xmlMixed = Seq(
        """<ROW><ts>2025-06-15T12:30:45.123456789+00:00</ts></ROW>""",
        """<ROW><ts>2025-06-15T12:30:45.123456+00:00</ts></ROW>""")
      val df = readData(xmlMixed)
      assert(df.schema("ts").dataType === TimestampType,
        s"Expected TimestampType for mixed nano/micro, got ${df.schema("ts").dataType}")
    }
  }

  test("SPARK-57810: LTZ nano timestamp + non-datetime field widens to StringType") {
    withSQLConf(
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true",
      SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ") {
      val xmlNanoAndString = Seq(
        """<ROW><ts>2025-06-15T12:30:45.123456789+00:00</ts></ROW>""",
        """<ROW><ts>not-a-timestamp</ts></ROW>""")
      val df = readData(xmlNanoAndString)
      assert(df.schema("ts").dataType === StringType,
        s"Expected StringType for nano + non-datetime, got ${df.schema("ts").dataType}")
    }
  }

  test("SPARK-57810: nanosecond-precision timestamp infers as TimestampType when config is off") {
    // Production default: TIMESTAMP_NANOS_TYPES_ENABLED = false.
    // A nano-precision value must still infer as plain TimestampType (micros).
    withSQLConf(
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false",
      SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ") {
      val xmlNanos = Seq(
        """<ROW><ts>2020-01-01T12:00:00.123456789+00:00</ts></ROW>""")
      val df = readData(xmlNanos)
      assert(df.schema("ts").dataType === TimestampType,
        s"Expected TimestampType with config off, got ${df.schema("ts").dataType}")
    }
  }

  test("SPARK-57810: 7-digit trailing-zero fractional seconds infers as TimestampType not nanos") {
    // .1234560 has 7 fractional digits but nanosWithinMicro == 0.
    // Must infer as TimestampType, not nanos -- semantics are 'nonzero sub-microsecond value'.
    withSQLConf(
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true",
      SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ") {
      val xmlTrailingZero = Seq(
        """<ROW><ts>2020-01-01T12:00:00.1234560+00:00</ts></ROW>""")
      val df = readData(xmlTrailingZero)
      assert(df.schema("ts").dataType === TimestampType,
        s"Expected TimestampType for trailing-zero 7 digits, got ${df.schema("ts").dataType}")
    }
  }
}

trait XmlSchemaInferenceCaseSensitivityTests extends QueryTest {

  protected def customSQLConf: Map[String, String] = Map.empty

  private def writeXmlStringToFile(
      xmlString: String,
      dir: File,
      multiline: Boolean = true,
      fileName: String = UUID.randomUUID().toString): String = {
    val xmlStringWithRootTag =
      s"""
         |<ROWS>
         |$xmlString
         |</ROWS>""".stripMargin
    val bytes =
      if (multiline) xmlStringWithRootTag.getBytes()
      else xmlStringWithRootTag.filter(_ >= ' ').getBytes
    Files.write(new File(dir, fileName).toPath, bytes)
    dir.getCanonicalPath + s"/$fileName"
  }

  private val valueTagCaseSensitivityTestcase: XmlSchemaInferenceCaseSensitiveTestCase = {
    val caseSensitiveValueTag =
      """
        |<ROWS>
        |<ROW>
        |    <a>
        |       1
        |       <b>2</b>
        |    </a>
        |</ROW>
        |<ROW>
        |    <A>
        |       3
        |    </A>
        |</ROW>
        |</ROWS>
        |""".stripMargin
    XmlSchemaInferenceCaseSensitiveTestCase(
      "value tag",
      caseSensitiveValueTag,
      expectedCaseSensitiveSchema = new StructType()
        .add("A", LongType)
        .add("a", new StructType().add("_VALUE", LongType).add("b", LongType)),
      expectedCaseSensitiveAns = Seq(
        Row(null, Row(1, 2)),
        Row(3, null)
      ),
      expectedCaseInsensitiveSchema = new StructType()
        .add("a", new StructType().add("_VALUE", LongType).add("b", LongType)),
      expectedCaseInsensitiveAns = Seq(
        Row(Row(1, 2)),
        Row(Row(3, null))
      )
    )
  }

  //  array type: a A b and A & a struct<b, c> and A struct<b, c>, a <struct B, c>
  private val arrayComplexCaseSensitivityTestcase: XmlSchemaInferenceCaseSensitiveTestCase = {
    val caseSensitiveArrayType =
      """
        |<ROWS>
        |<ROW>
        |    <a>
        |        1
        |        <b>2</b>
        |        <c>3</c>
        |    </a>
        |    <A>
        |        4
        |    </A>
        |</ROW>
        |<ROW>
        |    <A>5</A>
        |</ROW>
        |</ROWS>
        |""".stripMargin
    XmlSchemaInferenceCaseSensitiveTestCase(
      "array type - simple",
      caseSensitiveArrayType,
      expectedCaseSensitiveSchema = new StructType()
        .add("A", LongType)
        .add(
          "a",
          new StructType()
            .add("_VALUE", LongType)
            .add("b", LongType)
            .add("c", LongType)
        ),
      expectedCaseSensitiveAns = Seq(
        Row(4, Row(1, 2, 3)),
        Row(5, null)
      ),
      expectedCaseInsensitiveSchema = new StructType()
        .add(
          "a",
          ArrayType(
            new StructType()
              .add("_VALUE", LongType)
              .add("b", LongType)
              .add("c", LongType)
          )
        ),
      expectedCaseInsensitiveAns = Seq(
        Row(List(Row(1, 2, 3), Row(4, null, null))),
        Row(List(Row(5, null, null)))
      )
    )
  }

  private val arraySimpleCaseSensitivityTestcase: XmlSchemaInferenceCaseSensitiveTestCase = {
    val caseSensitiveArrayType =
      """
        |<ROWS>
        |<ROW>
        |    <a>
        |        <b>1</b>
        |        <c>2</c>
        |    </a>
        |    <A>
        |        <B>3</B>
        |        <c>4</c>
        |    </A>
        |</ROW>
        |</ROWS>
        |""".stripMargin
    XmlSchemaInferenceCaseSensitiveTestCase(
      "array type - complex",
      caseSensitiveArrayType,
      expectedCaseSensitiveSchema = new StructType()
        .add("A", new StructType().add("B", LongType).add("c", LongType))
        .add("a", new StructType().add("b", LongType).add("c", LongType)),
      expectedCaseSensitiveAns = Seq(
        Row(Row(3, 4), Row(1, 2))
      ),
      expectedCaseInsensitiveSchema = new StructType()
        .add("a", ArrayType(new StructType().add("b", LongType).add("c", LongType))),
      expectedCaseInsensitiveAns = Seq(
        Row(List(Row(1, 2), Row(3, 4)))
      )
    )
  }

  private val primitiveTypeCaseSensitivityTestcase: XmlSchemaInferenceCaseSensitiveTestCase = {
    val caseInSensitivePrimitiveTypes =
      """
        |<ROW>
        |    <a>1</a>
        |    <b>2</b>
        |    <c>3</c>
        |</ROW>
        |<ROW>
        |    <a>4</a>
        |    <B>5</B>
        |    <c>6</c>
        |</ROW>
        |""".stripMargin
    XmlSchemaInferenceCaseSensitiveTestCase(
      "primitive type",
      caseInSensitivePrimitiveTypes,
      expectedCaseSensitiveSchema = new StructType()
        .add("B", LongType)
        .add("a", LongType)
        .add("b", LongType)
        .add("c", LongType),
      expectedCaseSensitiveAns = Seq(
        Row(null, 1, 2, 3),
        Row(5, 4, null, 6)
      ),
      expectedCaseInsensitiveSchema = new StructType()
        .add("a", LongType)
        .add("b", LongType)
        .add("c", LongType),
      expectedCaseInsensitiveAns = Seq(
        Row(1, 2, 3),
        Row(4, 5, 6)
      )
    )
  }

  private val attributesCaseSensitivityTestcase: XmlSchemaInferenceCaseSensitiveTestCase = {
    val caseSensitiveAttr =
      """
        |<ROW attr="1">
        |    <a>1</a>
        |    <b>2</b>
        |    <c>3</c>
        |</ROW>
        |<ROW aTtr="2">
        |    <a>4</a>
        |    <b>5</b>
        |    <c>6</c>
        |</ROW>
        |""".stripMargin
    XmlSchemaInferenceCaseSensitiveTestCase(
      "attributes",
      caseSensitiveAttr,
      expectedCaseSensitiveSchema = new StructType()
        .add("_aTtr", LongType)
        .add("_attr", LongType)
        .add("a", LongType)
        .add("b", LongType)
        .add("c", LongType),
      expectedCaseSensitiveAns = Seq(
        Row(null, 1, 1, 2, 3),
        Row(2, null, 4, 5, 6)
      ),
      expectedCaseInsensitiveSchema = new StructType()
        .add("_attr", LongType)
        .add("a", LongType)
        .add("b", LongType)
        .add("c", LongType),
      expectedCaseInsensitiveAns = Seq(
        Row(1, 1, 2, 3),
        Row(2, 4, 5, 6)
      )
    )
  }

  // struct: A struct<a, c> and a <A, c>
  private val structCaseSensitivityTestcase: XmlSchemaInferenceCaseSensitiveTestCase = {
    val caseSensitiveStruct =
      """
        |<ROW>
        |    <A>
        |        <a>1</a>
        |        <c>3</c>
        |    </A>
        |</ROW>
        |<ROW>
        |    <a>
        |        <A>5</A>
        |        <c>7</c>
        |    </a>
        |</ROW>
        |""".stripMargin
    XmlSchemaInferenceCaseSensitiveTestCase(
      "struct",
      caseSensitiveStruct,
      expectedCaseSensitiveSchema = new StructType()
        .add(
          "A",
          new StructType()
            .add("a", LongType)
            .add("c", LongType)
        )
        .add(
          "a",
          new StructType()
            .add("A", LongType)
            .add("c", LongType)
        ),
      expectedCaseSensitiveAns = Seq(
        Row(Row(1, 3), null),
        Row(null, Row(5, 7))
      ),
      expectedCaseInsensitiveSchema = new StructType()
        .add(
          "A",
          new StructType()
            .add("a", LongType)
            .add("c", LongType)
        ),
      expectedCaseInsensitiveAns = Seq(
        Row(Row(1, 3)),
        Row(Row(5, 7))
      )
    )
  }

  case class XmlSchemaInferenceCaseSensitiveTestCase(
      name: String,
      xmlString: String,
      expectedCaseSensitiveSchema: StructType,
      expectedCaseSensitiveAns: Seq[Row],
      expectedCaseInsensitiveSchema: StructType,
      expectedCaseInsensitiveAns: Seq[Row]
  )

  private val testcases: Seq[XmlSchemaInferenceCaseSensitiveTestCase] = Seq(
    valueTagCaseSensitivityTestcase,
    arrayComplexCaseSensitivityTestcase,
    arraySimpleCaseSensitivityTestcase,
    primitiveTypeCaseSensitivityTestcase,
    structCaseSensitivityTestcase,
    attributesCaseSensitivityTestcase
  )

  testcases.foreach { testcase =>
    test(s"case sensitivity test - ${testcase.name}") {
      withTempDir { dir =>
        withSQLConf(customSQLConf.toSeq: _*) {
          val baseOptions = Map("rowTag" -> "ROW")
          writeXmlStringToFile(testcase.xmlString, dir)
          withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
            val xml =
              spark.read
                .options(baseOptions)
                .xml(dir.getCanonicalPath)
            assert(xml.schema == testcase.expectedCaseInsensitiveSchema)
            checkAnswer(xml, testcase.expectedCaseInsensitiveAns)
          }
          withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
            val xml = spark.read
              .options(baseOptions)
              .xml(dir.getCanonicalPath)
            assert(xml.schema == testcase.expectedCaseSensitiveSchema)
            checkAnswer(xml, testcase.expectedCaseSensitiveAns)
          }
        }
      }
    }
  }
}

class XmlInferSchemaSuiteWithLegacyParser extends XmlInferSchemaSuite {
  override val legacyParserEnabled: Boolean = true
}
