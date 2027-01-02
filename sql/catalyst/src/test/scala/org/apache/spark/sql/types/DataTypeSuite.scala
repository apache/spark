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

package org.apache.spark.sql.types

import java.util.Locale

import com.fasterxml.jackson.core.JsonParseException
import org.json4s.jackson.JsonMethods

import org.apache.spark.{SparkClassNotFoundException, SparkException, SparkFunSuite}
import org.apache.spark.SparkIllegalArgumentException
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.{caseInsensitiveResolution, caseSensitiveResolution}
import org.apache.spark.sql.catalyst.parser.{CatalystSqlParser, ParseException}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.types.{
  DataTypeUtils,
  PhysicalDataType,
  PhysicalStructType,
  UninitializedPhysicalType}
import org.apache.spark.sql.catalyst.util.{CollationFactory, StringConcat}
import org.apache.spark.sql.errors.DataTypeErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.DataTypeTestUtils.{dayTimeIntervalTypes, yearMonthIntervalTypes}

class DataTypeSuite extends SparkFunSuite with SQLHelper {

  private val UNICODE_COLLATION_ID = CollationFactory.collationNameToId("UNICODE")
  private val UTF8_LCASE_COLLATION_ID = CollationFactory.collationNameToId("UTF8_LCASE")

  test("PythonUserDefinedType equality includes the SQL type") {
    val pyUDT = "org.apache.spark.sql.types.ExamplePythonUDT"
    val first = new PythonUserDefinedType(StringType, pyUDT, "firstSerializedClass")
    val same = new PythonUserDefinedType(StringType, pyUDT, "secondSerializedClass")
    val differentSqlType =
      new PythonUserDefinedType(StringType("UTF8_LCASE"), pyUDT, "firstSerializedClass")

    assert(first === same)
    assert(first.hashCode === same.hashCode)
    assert(first !== differentSqlType)
  }

  test("SPARK-62184: comparisons of OBJECT types ignore only field metadata") {
    val metadata = new MetadataBuilder().putString("comment", "c").build()
    def struct(name: String, nullable: Boolean, metadata: Metadata): DataType =
      StructType(Array(StructField(name, IntegerType, nullable, metadata)))
    def obj(name: String, nullable: Boolean, metadata: Metadata): DataType =
      SqlObjectType(Array(StructField(name, IntegerType, nullable, metadata)))
    def inObject(dt: DataType): DataType = SqlObjectType(Array(StructField("n", dt)))
    val wrappers = Seq[DataType => DataType](
      identity, inObject, dt => ArrayType(dt), dt => MapType(StringType, dt),
      dt => inObject(ArrayType(dt)))
    val comparisons = Seq[(DataType, DataType) => Boolean](
      DataType.equalsIgnoreNullability,
      DataType.equalsIgnoreCaseAndNullability,
      DataType.equalsIgnoreCompatibleNullability,
      DataType.equalsStructurally(_, _, ignoreNullability = true),
      DataType.equalsStructurally(_, _, ignoreNullability = false))
    val cases = wrappers.map(w => (n: String, b: Boolean, m: Metadata) => w(obj(n, b, m))) :+
      ((n: String, b: Boolean, m: Metadata) => inObject(struct(n, b, m)))
    for (dt <- cases; compare <- comparisons) {
      val from = dt("a", true, Metadata.empty)
      assert(from !== dt("a", true, metadata))
      assert(compare(from, dt("a", true, metadata)), from)
      // The names and the nullability must match, also those of a STRUCT in an OBJECT.
      assert(!compare(from, dt("b", true, Metadata.empty)), from)
      assert(!compare(from, dt("A", true, Metadata.empty)), from)
      assert(!compare(from, dt("a", false, Metadata.empty)), from)
    }
    val (left, right) = (obj("a", true, metadata), obj("a", true, Metadata.empty))
    assert(StructType.unionLikeMerge(left, right) === left)
    assert(StructType.unionLikeMerge(right, left) === right)
  }

  test("construct an ArrayType") {
    val array = ArrayType(StringType)

    assert(ArrayType(StringType, true) === array)
  }

  test("construct an MapType") {
    val map = MapType(StringType, IntegerType)

    assert(MapType(StringType, IntegerType, true) === map)
  }

  test("SPARK-63364: merge OBJECT types that differ in nullability") {
    def objectType(name: String, nullable: Boolean, innerNullable: Boolean): DataType =
      SqlObjectType(Array(
        StructField(name, IntegerType, nullable),
        StructField("s", new StructType().add("i", IntegerType, innerNullable), !nullable)))
    val left = objectType("a", nullable = true, innerNullable = false)
    val right = objectType("a", nullable = false, innerNullable = true)
    val merged = SqlObjectType(Array(
      StructField("a", IntegerType), StructField("s", new StructType().add("i", IntegerType))))
    assert(StructType.unionLikeMerge(left, right) === merged)
    assert(StructType.unionLikeMerge(ArrayType(left, false), ArrayType(right, false)) ===
      ArrayType(merged, false))
    intercept[SparkException] {
      StructType.unionLikeMerge(left, objectType("b", nullable = true, innerNullable = false))
    }
    // Nested types inside the attributes are merged, too.
    Seq[(DataType, Boolean) => DataType](
      ArrayType(_, _),
      MapType(StringType, _, _),
      (dt, nullable) => MapType(dt, StringType, nullable),
      (dt, nullable) => SqlObjectType(Array(StructField("o", dt, nullable)))
    ).foreach { nest =>
      def nested(dt: DataType, nullable: Boolean): DataType =
        SqlObjectType(Array(StructField("n", nest(dt, nullable), nullable = false)))
      val (l, r) = (nested(left, nullable = false), nested(right, nullable = true))
      assert(StructType.unionLikeMerge(l, r) === nested(merged, nullable = true))
      assert(StructType.unionLikeMerge(r, l) === nested(merged, nullable = true))
    }
    // Equal types are not merged by name, which fails for names that differ only in case.
    val equal = SqlObjectType(
      Array(StructField("s", new StructType().add("x", IntegerType).add("X", StringType))))
    assert(StructType.merge(equal, equal, caseSensitive = false) === equal)
  }

  test("construct a SqlObjectType") {
    val fields = Array(
      StructField("a", IntegerType, nullable = false),
      StructField("b", ArrayType(StringType)))
    val objectType = SqlObjectType(fields)

    assert(objectType === SqlObjectType(fields.clone()))
    assert(objectType.hashCode === SqlObjectType(fields.clone()).hashCode)
    assert(objectType !== StructType(fields))
    assert(objectType.toString === "SqlObjectType(StructField(a,IntegerType,false)," +
      "StructField(b,ArrayType(StringType,true),true))")
    assert(objectType.simpleString === "object<a:int,b:array<string>>")
    assert(objectType.simpleString(1) === "object<a:int,... 1 more fields>")
    assert(objectType.catalogString === "object<a:int,b:array<string>>")
    assert(objectType.sql === "OBJECT<a: INT NOT NULL, b: ARRAY<STRING>>")

    val emptyObject = SqlObjectType(Array.empty)
    assert(emptyObject.simpleString === "object<>")
    assert(emptyObject.catalogString === "object<>")
    assert(emptyObject.sql === "OBJECT<>")

    val threeFieldObject = SqlObjectType(Array(
      StructField("a", IntegerType),
      StructField("b", IntegerType),
      StructField("c", IntegerType)))
    withSQLConf(SQLConf.MAX_TO_STRING_FIELDS.key -> "2") {
      assert(threeFieldObject.simpleString === "object<a:int,b:int,... 1 more fields>")
      assert(threeFieldObject.catalogString === "object<a:int,b:int,c:int>")
    }
    val nestedObject = SqlObjectType(Array(StructField("o", threeFieldObject)))
    assert(nestedObject.simpleString(2) ===
      "object<o:object<a:int,b:int,... 1 more fields>>")
  }

  test("SPARK-62159: treeString shows the fields of an OBJECT") {
    val inner = SqlObjectType(Array(StructField("x", IntegerType, nullable = false)))
    val schema = new StructType()
      .add("o", SqlObjectType(Array(
        StructField("s", new StructType().add("i", inner)),
        StructField("arr", ArrayType(inner)))))
      .add("e", SqlObjectType(Array.empty))
    assert(schema.treeString ===
      """root
        | |-- o: object (nullable = true)
        | |    |-- s: struct (nullable = true)
        | |    |    |-- i: object (nullable = true)
        | |    |    |    |-- x: integer (nullable = false)
        | |    |-- arr: array (nullable = true)
        | |    |    |-- element: object (containsNull = true)
        | |    |    |    |-- x: integer (nullable = false)
        | |-- e: object (nullable = true)
        |""".stripMargin)
    assert(schema.treeString(1) ===
      """root
        | |-- o: object (nullable = true)
        | |-- e: object (nullable = true)
        |""".stripMargin)
  }

  test("SPARK-62155: DataType.fromDDL creates OBJECT only when enabled; fromJson is ungated") {
    val objectType = SqlObjectType(Array(
      StructField("a", IntegerType, nullable = false),
      StructField("b", ArrayType(StringType)),
      StructField("c", SqlObjectType(Array.empty))))
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      assert(DataType.fromDDL(objectType.sql) === objectType)
      assert(DataType.fromDDL(objectType.catalogString) === objectType.asNullable)
      assert(DataType.fromJson(objectType.json) === objectType)
    }
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      checkError(
        exception = intercept[SparkException](DataType.fromDDL(objectType.sql)),
        condition = "FEATURE_NOT_ENABLED",
        parameters = Map(
          "featureName" -> "OBJECT type",
          "configKey" -> "spark.sql.objectType.enabled",
          "configValue" -> "true"))
      assert(DataType.fromJson(objectType.json) === objectType)
    }
  }

  test("SPARK-62156: OBJECT attribute names must be non-empty and unique") {
    val a = StructField("a", IntegerType)
    val b = StructField("b", IntegerType)
    // The constructor rules do not depend on the session.
    for (enabled <- Seq("true", "false"); caseSensitive <- Seq("true", "false")) {
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> enabled,
          SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
        def checkDuplicate(f: => Any): Unit = checkError(
          exception = intercept[AnalysisException](f),
          condition = "OBJECT_DUPLICATE_ATTRIBUTE",
          parameters = Map(
            "attributeName" -> "`a`", "objectType" -> "\"OBJECT<a: INT, a: INT>\""))
        def checkEmpty(f: => Any): Unit = checkError(
          exception = intercept[AnalysisException](f),
          condition = "OBJECT_EMPTY_ATTRIBUTE_NAME",
          parameters = Map(
            "attributePosition" -> "2", "objectType" -> "\"OBJECT<a: INT, ``: INT>\""))
        val valid = SqlObjectType(Array(a, b))
        checkDuplicate(SqlObjectType(Array(a, a)))
        checkDuplicate(new SqlObjectType(Array(a, a)))
        checkDuplicate(valid.copy(fields = Array(a, a)))
        checkDuplicate(DataType.fromJson(valid.json.replace("\"b\"", "\"a\"")))
        checkEmpty(SqlObjectType(Array(a, StructField("", IntegerType))))
        checkEmpty(DataType.fromJson(valid.json.replace("\"b\"", "\"\"")))
        assert(SqlObjectType(Array.empty).fields.isEmpty)
        // STRUCT is unchanged: duplicate and empty field names are still allowed.
        assert(StructType(Seq(a, a, StructField("", IntegerType))).length === 3)
      }
    }
  }

  test("SPARK-62156: OBJECT attributes that differ in case can be restored in any session") {
    val mixed = SqlObjectType(Array(StructField("a", IntegerType), StructField("A", IntegerType)))
    val schema = StructType(Seq(StructField("o", mixed)))
    Seq("true", "false").foreach { caseSensitive =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
        assert(DataType.fromJson(schema.json) === schema)
        assert(mixed.copy() === mixed)
        assert(mixed.asNullable === mixed)
        assert(mixed.transformRecursively { case IntegerType => LongType } ===
          SqlObjectType(Array(StructField("a", LongType), StructField("A", LongType))))
      }
    }
  }

  // scalastyle:off nonascii
  test("SPARK-62156: OBJECT duplicate attributes follow the resolver") {
    // LONG S equalsIgnoreCase "s", but its lower case form is still LONG S.
    Seq(("a", "A"), ("\u017f", "s")).foreach { case (first, second) =>
      val objectType = SqlObjectType(
        Array(StructField(first, IntegerType), StructField(second, IntegerType)))
      objectType.checkAttributeNames(caseSensitive = true)
      checkError(
        exception = intercept[AnalysisException](
          objectType.checkAttributeNames(caseSensitive = false)),
        condition = "OBJECT_DUPLICATE_ATTRIBUTE",
        parameters = Map(
          "attributeName" -> s"`$second`", "objectType" -> ("\"" + objectType.sql + "\"")))
    }
  }
  // scalastyle:on nonascii

  test("StructLike extracts STRUCT and OBJECT layouts") {
    val fields = Array(StructField("a", IntegerType))

    assert(StructLike.unapply(StructType(fields)).exists(_.sameElements(fields)))
    assert(StructLike.unapply(SqlObjectType(fields)).exists(_.sameElements(fields)))
    assert(StructLike.unapply(ArrayType(IntegerType)).isEmpty)
  }

  test("STRUCT and OBJECT have the same physical layout") {
    val fields = Array(StructField("a", IntegerType))

    assert(PhysicalDataType(StructType(fields)) === PhysicalStructType(fields))
    assert(PhysicalDataType(SqlObjectType(fields)) === PhysicalStructType(fields))
  }

  test("construct with add") {
    val struct = (new StructType)
      .add("a", IntegerType, true)
      .add("b", LongType, false)
      .add("c", StringType, true)

    assert(StructField("b", LongType, false) === struct("b"))
  }

  test("construct with add from StructField") {
    // Test creation from StructField type
    val struct = (new StructType)
      .add(StructField("a", IntegerType, true))
      .add(StructField("b", LongType, false))
      .add(StructField("c", StringType, true))

    assert(StructField("b", LongType, false) === struct("b"))
  }

  test("construct with add from StructField with comments") {
    // Test creation from StructField using four different ways
    val struct = (new StructType)
      .add("a", "int", true, "test1")
      .add("b", StringType, true, "test3")
      .add(StructField("c", LongType, false).withComment("test4"))
      .add(StructField("d", LongType))

    assert(StructField("a", IntegerType, true).withComment("test1") == struct("a"))
    assert(StructField("b", StringType, true).withComment("test3") == struct("b"))
    assert(StructField("c", LongType, false).withComment("test4") == struct("c"))
    assert(StructField("d", LongType) == struct("d"))

    assert(struct("c").getComment() == Option("test4"))
    assert(struct("d").getComment().isEmpty)
  }

  test("construct with String DataType") {
    // Test creation with DataType as String
    val struct = (new StructType)
      .add("a", "int", true)
      .add("b", "long", false)
      .add("c", "string", true)

    assert(StructField("a", IntegerType, true) === struct("a"))
    assert(StructField("b", LongType, false) === struct("b"))
    assert(StructField("c", StringType, true) === struct("c"))
  }

  test("extract fields from a StructType") {
    val struct = StructType(
      StructField("a", IntegerType, true) ::
      StructField("b", LongType, false) ::
      StructField("c", StringType, true) ::
      StructField("d", FloatType, true) :: Nil)

    assert(StructField("b", LongType, false) === struct("b"))

    intercept[SparkIllegalArgumentException] {
      struct("e")
    }

    val expectedStruct = StructType(
      StructField("b", LongType, false) ::
      StructField("d", FloatType, true) :: Nil)

    assert(expectedStruct === struct(Set("b", "d")))
    intercept[SparkIllegalArgumentException] {
      struct(Set("b", "d", "e", "f"))
    }
  }

  test("extract field index from a StructType") {
    val struct = StructType(
      StructField("a", LongType) ::
      StructField("b", FloatType) :: Nil)

    assert(struct.fieldIndex("a") === 0)
    assert(struct.fieldIndex("b") === 1)

    intercept[SparkIllegalArgumentException] {
      struct.fieldIndex("non_existent")
    }
  }

  test("fieldsMap returns map of name to StructField") {
    val struct = StructType(
      StructField("a", LongType) ::
      StructField("b", FloatType) :: Nil)

    val mapped = StructType.fieldsMap(struct.fields)

    val expected = Map(
      "a" -> StructField("a", LongType),
      "b" -> StructField("b", FloatType))

    assert(mapped === expected)
  }

  test("fieldNames and names returns field names") {
    val struct = StructType(
      StructField("a", LongType) :: StructField("b", FloatType) :: Nil)

    assert(struct.fieldNames === Seq("a", "b"))
    assert(struct.names === Seq("a", "b"))
  }

  test("merge where right contains type conflict") {
    val left = StructType(
      StructField("a", LongType) ::
      StructField("b", FloatType) :: Nil)

    val right = StructType(
      StructField("b", LongType) :: Nil)

    checkError(
      exception = intercept[SparkException] {
        left.merge(right)
      },
      condition = "CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE",
      parameters = Map("left" -> "\"FLOAT\"", "right" -> "\"BIGINT\""
      )
    )
  }

  test("existsRecursively") {
    val struct = StructType(
      StructField("a", LongType) ::
      StructField("b", FloatType) :: Nil)
    assert(struct.existsRecursively(_.isInstanceOf[LongType]))
    assert(struct.existsRecursively(_.isInstanceOf[StructType]))
    assert(!struct.existsRecursively(_.isInstanceOf[IntegerType]))

    val mapType = MapType(struct, StringType)
    assert(mapType.existsRecursively(_.isInstanceOf[LongType]))
    assert(mapType.existsRecursively(_.isInstanceOf[StructType]))
    assert(mapType.existsRecursively(_.isInstanceOf[StringType]))
    assert(mapType.existsRecursively(_.isInstanceOf[MapType]))
    assert(!mapType.existsRecursively(_.isInstanceOf[IntegerType]))

    val arrayType = ArrayType(mapType)
    assert(arrayType.existsRecursively(_.isInstanceOf[LongType]))
    assert(arrayType.existsRecursively(_.isInstanceOf[StructType]))
    assert(arrayType.existsRecursively(_.isInstanceOf[StringType]))
    assert(arrayType.existsRecursively(_.isInstanceOf[MapType]))
    assert(arrayType.existsRecursively(_.isInstanceOf[ArrayType]))
    assert(!arrayType.existsRecursively(_.isInstanceOf[IntegerType]))
  }

  test("SqlObjectType recursive helpers") {
    val metadata = new MetadataBuilder().putString("key", "value").build()
    val nestedObject = SqlObjectType(Array(
      StructField("value", LongType, nullable = false, metadata)))
    val objectType = SqlObjectType(Array(
      StructField(
        "nested",
        StructType(Array(
          StructField(
            "items",
            ArrayType(
              MapType(StringType, nestedObject, valueContainsNull = false),
              containsNull = false),
            nullable = false,
            metadata))),
        nullable = false,
        metadata)))

    val nullableObject = objectType.asNullable
    val nullableStruct = nullableObject.fields.head.dataType.asInstanceOf[StructType]
    val nullableArray = nullableStruct.fields.head.dataType.asInstanceOf[ArrayType]
    val nullableMap = nullableArray.elementType.asInstanceOf[MapType]
    val nullableNestedObject = nullableMap.valueType.asInstanceOf[SqlObjectType]
    assert(nullableObject.fields.head.nullable)
    assert(nullableStruct.fields.head.nullable)
    assert(nullableArray.containsNull)
    assert(nullableMap.valueContainsNull)
    assert(nullableNestedObject.fields.head.nullable)
    assert(nullableObject.fields.head.metadata === metadata)
    assert(nullableStruct.fields.head.metadata === metadata)
    assert(nullableNestedObject.fields.head.metadata === metadata)

    assert(objectType.existsRecursively(_ == nestedObject))
    assert(objectType.existsRecursively(_.isInstanceOf[StructType]))
    assert(objectType.existsRecursively(_.isInstanceOf[ArrayType]))
    assert(objectType.existsRecursively(_.isInstanceOf[MapType]))
    assert(objectType.existsRecursively(_.isInstanceOf[LongType]))
    assert(!objectType.existsRecursively(_.isInstanceOf[DoubleType]))

    val transformed = objectType.transformRecursively {
      case _: SqlObjectType => StringType
      case _: StructType => fail("root transformation should stop recursion")
    }
    assert(transformed === StringType)

    // A leaf rewrite recurses through every nested type and keeps names, nullability and
    // metadata.
    val leafRewritten = objectType.transformRecursively {
      case LongType => IntegerType
    }
    val expectedLeafRewrite = SqlObjectType(Array(
      StructField(
        "nested",
        StructType(Array(
          StructField(
            "items",
            ArrayType(
              MapType(
                StringType,
                SqlObjectType(Array(
                  StructField("value", IntegerType, nullable = false, metadata))),
                valueContainsNull = false),
              containsNull = false),
            nullable = false,
            metadata))),
        nullable = false,
        metadata)))
    assert(leafRewritten === expectedLeafRewrite)
  }

  test("SPARK-36224: Backwards compatibility test for NullType.json") {
    assert(DataType.fromJson("\"null\"") == NullType)
  }

  test("SPARK-42723: Parse timestamp_ltz as TimestampType") {
    assert(DataType.fromJson("\"timestamp_ltz\"") == TimestampType)
    val expectedStructType = StructType(Seq(StructField("ts", TimestampType)))
    assert(DataType.fromDDL("ts timestamp_ltz") == expectedStructType)
  }

  test("loading a UDT class from a schema string is enabled by default") {
    val udt = new ExampleBaseTypeUDT()
    assert(DataType.fromJson(udt.json).isInstanceOf[ExampleBaseTypeUDT])
  }

  test("loading a UDT class from a schema string can be disabled") {
    val udt = new ExampleBaseTypeUDT()
    withSQLConf(SQLConf.ALLOW_CREATING_UDT_FROM_STRING.key -> "false") {
      checkError(
        exception = intercept[SparkException] {
          DataType.fromJson(udt.json)
        },
        condition = "UDT_CLASS_LOADING_DISABLED",
        parameters = Map("udtClass" -> udt.getClass.getName, "allowed" -> ""))
    }
  }

  test("disabled UDT loading still honors the allow list") {
    val udt = new ExampleBaseTypeUDT()
    withSQLConf(
        SQLConf.ALLOW_CREATING_UDT_FROM_STRING.key -> "false",
        SQLConf.ALLOWED_DYNAMIC_UDT_CLASSES.key -> udt.getClass.getName) {
      assert(DataType.fromJson(udt.json).isInstanceOf[ExampleBaseTypeUDT])
    }
  }

  test("a schema string cannot load an arbitrary non-UserDefinedType class") {
    // Simulate a crafted schema string (e.g. from Parquet file metadata) whose UDT "class" field
    // points at an arbitrary class that is not a UserDefinedType. Spark must refuse to load and
    // instantiate it, both when UDT loading is enabled and when the class is explicitly allowed.
    val gadget = classOf[java.lang.Object].getName
    val json = s"""{"type":"udt","class":"$gadget","pyClass":null,"sqlType":"integer"}"""
    Seq(
      Map(SQLConf.ALLOW_CREATING_UDT_FROM_STRING.key -> "true"),
      Map(
        SQLConf.ALLOW_CREATING_UDT_FROM_STRING.key -> "false",
        SQLConf.ALLOWED_DYNAMIC_UDT_CLASSES.key -> gadget)
    ).foreach { conf =>
      withSQLConf(conf.toSeq: _*) {
        checkError(
          exception = intercept[SparkException] {
            DataType.fromJson(json)
          },
          condition = "UDT_CLASS_NOT_USER_DEFINED_TYPE",
          parameters = Map("udtClass" -> gadget))
      }
    }
  }

  test("UDT_CLASS_NOT_FOUND.WITHOUT_USER_CLASS when UDT class is not on classpath") {
    val fakeUdtClass = "org.apache.spark.sql.types.NonExistentUDT"
    val udtJson =
      s"""{"class":"$fakeUdtClass","pyClass":"","sqlType":"integer","type":"udt"}"""
    checkError(
      exception = intercept[SparkClassNotFoundException] {
        DataType.fromJson(udtJson)
      },
      condition = "UDT_CLASS_NOT_FOUND.WITHOUT_USER_CLASS",
      sqlState = Some("38000"),
      parameters = Map("udtClass" -> fakeUdtClass))
  }

  def checkDataTypeFromJson(dataType: DataType): Unit = {
    test(s"from Json - $dataType") {
      assert(DataType.fromJson(dataType.json) === dataType)
    }
  }

  def checkDataTypeFromDDL(dataType: DataType): Unit = {
    test(s"from DDL - $dataType") {
      val parsed = StructType.fromDDL(s"a ${dataType.sql}")
      val expected = new StructType().add("a", dataType)
      assert(DataTypeUtils.sameType(parsed, expected))
    }
  }

  checkDataTypeFromJson(NullType)
  checkDataTypeFromDDL(NullType)

  checkDataTypeFromJson(BooleanType)
  checkDataTypeFromDDL(BooleanType)

  checkDataTypeFromJson(ByteType)
  checkDataTypeFromDDL(ByteType)

  checkDataTypeFromJson(ShortType)
  checkDataTypeFromDDL(ShortType)

  checkDataTypeFromJson(IntegerType)
  checkDataTypeFromDDL(IntegerType)

  checkDataTypeFromJson(LongType)
  checkDataTypeFromDDL(LongType)

  checkDataTypeFromJson(FloatType)
  checkDataTypeFromDDL(FloatType)

  checkDataTypeFromJson(DoubleType)
  checkDataTypeFromDDL(DoubleType)

  checkDataTypeFromJson(DecimalType(10, 5))
  checkDataTypeFromDDL(DecimalType(10, 5))

  checkDataTypeFromJson(DecimalType.SYSTEM_DEFAULT)
  checkDataTypeFromDDL(DecimalType.SYSTEM_DEFAULT)

  checkDataTypeFromJson(DateType)
  checkDataTypeFromDDL(DateType)

  checkDataTypeFromJson(TimestampType)
  checkDataTypeFromDDL(TimestampType)

  checkDataTypeFromJson(TimestampNTZType)
  checkDataTypeFromDDL(TimestampNTZType)

  test("SPARK-56876: from Json roundtrip for nanos timestamp types (preview flag enabled)") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      Seq(
        TimestampLTZNanosType(TimestampLTZNanosType.MIN_PRECISION),
        TimestampLTZNanosType(8),
        TimestampLTZNanosType(TimestampLTZNanosType.MAX_PRECISION),
        TimestampNTZNanosType(TimestampNTZNanosType.MIN_PRECISION),
        TimestampNTZNanosType(8),
        TimestampNTZNanosType(TimestampNTZNanosType.MAX_PRECISION)).foreach { dt =>
        assert(DataType.fromJson(dt.json) === dt)
      }
    }
  }

  checkDataTypeFromJson(StringType)
  checkDataTypeFromDDL(StringType)

  checkDataTypeFromJson(BinaryType)
  checkDataTypeFromDDL(BinaryType)

  checkDataTypeFromJson(ArrayType(DoubleType, true))
  checkDataTypeFromDDL(ArrayType(DoubleType, true))

  checkDataTypeFromJson(ArrayType(StringType, false))
  checkDataTypeFromDDL(ArrayType(StringType, false))

  checkDataTypeFromJson(MapType(IntegerType, StringType, true))
  checkDataTypeFromDDL(MapType(IntegerType, StringType, true))

  checkDataTypeFromJson(MapType(IntegerType, ArrayType(DoubleType), false))
  checkDataTypeFromDDL(MapType(IntegerType, ArrayType(DoubleType), false))

  checkDataTypeFromJson(CharType(1))
  checkDataTypeFromDDL(CharType(1))

  checkDataTypeFromJson(VarcharType(10))
  checkDataTypeFromDDL(VarcharType(11))

  checkDataTypeFromJson(StringType("UTF8_LCASE"))
  checkDataTypeFromJson(StringType("UNICODE_CI"))
  checkDataTypeFromJson(CharType(1, "UNICODE"))
  checkDataTypeFromJson(VarcharType(10, "UNICODE_CI"))

  // GEOMETRY type with default fixed SRID.
  checkDataTypeFromJson(GeometryType(GeometryType.GEOMETRY_DEFAULT_SRID))
  checkDataTypeFromDDL(GeometryType(GeometryType.GEOMETRY_DEFAULT_SRID))

  // GEOMETRY type with non-default fixed SRID.
  checkDataTypeFromJson(GeometryType(3857))
  checkDataTypeFromDDL(GeometryType(3857))

  // GEOMETRY type with mixed SRID.
  checkDataTypeFromJson(GeometryType("ANY"))
  checkDataTypeFromDDL(GeometryType("ANY"))

  // GEOGRAPHY type with default fixed SRID.
  checkDataTypeFromJson(GeographyType(GeographyType.GEOGRAPHY_DEFAULT_SRID))
  checkDataTypeFromDDL(GeographyType(GeographyType.GEOGRAPHY_DEFAULT_SRID))

  // GEOGRAPHY type with mixed SRID.
  checkDataTypeFromJson(GeographyType("ANY"))
  checkDataTypeFromDDL(GeographyType("ANY"))

  dayTimeIntervalTypes.foreach(checkDataTypeFromJson)
  yearMonthIntervalTypes.foreach(checkDataTypeFromJson)

  yearMonthIntervalTypes.foreach(checkDataTypeFromDDL)
  dayTimeIntervalTypes.foreach(checkDataTypeFromDDL)

  val metadata = new MetadataBuilder()
    .putString("name", "age")
    .build()
  val structType = StructType(Seq(
    StructField("a", IntegerType, nullable = true),
    StructField("b", ArrayType(DoubleType), nullable = false),
    StructField("c", DoubleType, nullable = false, metadata)))
  checkDataTypeFromJson(structType)
  checkDataTypeFromDDL(structType)

  val objectType = SqlObjectType(Array(
    StructField(
      "nested",
      ArrayType(SqlObjectType(Array(
        StructField("value", MapType(StringType, IntegerType), nullable = false, metadata))),
        containsNull = false),
      nullable = false)))
  checkDataTypeFromJson(objectType)

  test("fromJson throws an exception when given type string is invalid") {
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        DataType.fromJson(""""abcd"""")
      },
      condition = "INVALID_JSON_DATA_TYPE",
      parameters = Map("invalidType" -> "abcd"))

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        DataType.fromJson("""{"abcd":"a"}""")
      },
      condition = "INVALID_JSON_DATA_TYPE",
      parameters = Map("invalidType" -> """{"abcd":"a"}"""))

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        DataType.fromJson("""{"fields": [{"a":123}], "type": "struct"}""")
      },
      condition = "INVALID_JSON_DATA_TYPE",
      parameters = Map("invalidType" -> """{"a":123}"""))

    // Malformed JSON string
    val message = intercept[JsonParseException] {
      DataType.fromJson("abcd")
    }.getMessage
    assert(message.contains("Unrecognized token 'abcd'"))
  }

  // SPARK-40820: fromJson with only name and type
  test("Deserialized and serialized schema without nullable or metadata in") {
    val schema =
      """
        |{
        |    "type": "struct",
        |    "fields": [
        |        {
        |            "name": "c1",
        |            "type": "string"
        |        }
        |    ]
        |}
        |""".stripMargin
    val dt = DataType.fromJson(schema)

    assert(dt.simpleString equals "struct<c1:string>")
    assert(dt.json equals
      """
        |{"type":"struct","fields":[{"name":"c1","type":"string","nullable":true,"metadata":{}}]}
        |""".stripMargin.trim)
  }

  def checkDefaultSize(dataType: DataType, expectedDefaultSize: Int): Unit = {
    test(s"Check the default size of $dataType") {
      assert(dataType.defaultSize === expectedDefaultSize)
    }
  }

  checkDefaultSize(NullType, 1)
  checkDefaultSize(BooleanType, 1)
  checkDefaultSize(ByteType, 1)
  checkDefaultSize(ShortType, 2)
  checkDefaultSize(IntegerType, 4)
  checkDefaultSize(LongType, 8)
  checkDefaultSize(FloatType, 4)
  checkDefaultSize(DoubleType, 8)
  checkDefaultSize(DecimalType(10, 5), 8)
  checkDefaultSize(DecimalType.SYSTEM_DEFAULT, 16)
  checkDefaultSize(DateType, 4)
  checkDefaultSize(TimestampType, 8)
  checkDefaultSize(TimestampNTZType, 8)
  checkDefaultSize(StringType, 20)
  checkDefaultSize(CharType(20), 20)
  checkDefaultSize(VarcharType(20), 20)
  checkDefaultSize(BinaryType, 100)
  checkDefaultSize(ArrayType(DoubleType, true), 8)
  checkDefaultSize(ArrayType(StringType, false), 20)
  checkDefaultSize(MapType(IntegerType, StringType, true), 24)
  checkDefaultSize(MapType(IntegerType, ArrayType(DoubleType), false), 12)
  checkDefaultSize(structType, 20)
  checkDefaultSize(
    SqlObjectType(Array(StructField("a", IntegerType), StructField("b", LongType))),
    12)
  checkDefaultSize(SqlObjectType(Array.empty), 0)
  checkDefaultSize(CharType(5), 5)
  checkDefaultSize(CharType(100), 100)
  checkDefaultSize(VarcharType(5), 5)
  checkDefaultSize(VarcharType(10), 10)
  yearMonthIntervalTypes.foreach(checkDefaultSize(_, 4))
  dayTimeIntervalTypes.foreach(checkDefaultSize(_, 8))
  checkDefaultSize(TimeType(TimeType.MIN_PRECISION), 8)
  checkDefaultSize(TimeType(TimeType.MAX_PRECISION), 8)
  checkDefaultSize(TimestampLTZNanosType(TimestampLTZNanosType.MIN_PRECISION), 10)
  checkDefaultSize(TimestampLTZNanosType(TimestampLTZNanosType.MAX_PRECISION), 10)
  checkDefaultSize(TimestampNTZNanosType(TimestampNTZNanosType.MIN_PRECISION), 10)
  checkDefaultSize(TimestampNTZNanosType(TimestampNTZNanosType.MAX_PRECISION), 10)

  test("PhysicalDataType for nanosecond timestamp types") {
    for (p <- TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION) {
      assert(PhysicalDataType(TimestampNTZNanosType(p)) != UninitializedPhysicalType)
    }
    for (p <- TimestampLTZNanosType.MIN_PRECISION to TimestampLTZNanosType.MAX_PRECISION) {
      assert(PhysicalDataType(TimestampLTZNanosType(p)) != UninitializedPhysicalType)
    }
  }

  def checkEqualsIgnoreCompatibleNullability(
      from: DataType,
      to: DataType,
      expected: Boolean): Unit = {
    val testName =
      s"equalsIgnoreCompatibleNullability: (from: $from, to: $to)"
    test(testName) {
      assert(DataType.equalsIgnoreCompatibleNullability(from, to) === expected)
    }
  }

  checkEqualsIgnoreCompatibleNullability(
    from = ArrayType(DoubleType, containsNull = true),
    to = ArrayType(DoubleType, containsNull = true),
    expected = true)
  checkEqualsIgnoreCompatibleNullability(
    from = ArrayType(DoubleType, containsNull = false),
    to = ArrayType(DoubleType, containsNull = false),
    expected = true)
  checkEqualsIgnoreCompatibleNullability(
    from = ArrayType(DoubleType, containsNull = false),
    to = ArrayType(DoubleType, containsNull = true),
    expected = true)
  checkEqualsIgnoreCompatibleNullability(
    from = ArrayType(DoubleType, containsNull = true),
    to = ArrayType(DoubleType, containsNull = false),
    expected = false)
  checkEqualsIgnoreCompatibleNullability(
    from = ArrayType(DoubleType, containsNull = false),
    to = ArrayType(StringType, containsNull = false),
    expected = false)
  checkEqualsIgnoreCompatibleNullability(
    from = ArrayType(CharType(5), containsNull = false),
    to = ArrayType(StringType, containsNull = false),
    expected = false)
  checkEqualsIgnoreCompatibleNullability(
    from = ArrayType(VarcharType(5), containsNull = false),
    to = ArrayType(StringType, containsNull = false),
    expected = false)

  checkEqualsIgnoreCompatibleNullability(
    from = MapType(StringType, DoubleType, valueContainsNull = true),
    to = MapType(StringType, DoubleType, valueContainsNull = true),
    expected = true)
  checkEqualsIgnoreCompatibleNullability(
    from = MapType(StringType, DoubleType, valueContainsNull = false),
    to = MapType(StringType, DoubleType, valueContainsNull = false),
    expected = true)
  checkEqualsIgnoreCompatibleNullability(
    from = MapType(StringType, DoubleType, valueContainsNull = false),
    to = MapType(StringType, DoubleType, valueContainsNull = true),
    expected = true)
  checkEqualsIgnoreCompatibleNullability(
    from = MapType(CharType(5), DoubleType, valueContainsNull = false),
    to = MapType(StringType, DoubleType, valueContainsNull = true),
    expected = false)
  checkEqualsIgnoreCompatibleNullability(
    from = MapType(VarcharType(5), DoubleType, valueContainsNull = false),
    to = MapType(StringType, DoubleType, valueContainsNull = true),
    expected = false)
  checkEqualsIgnoreCompatibleNullability(
    from = MapType(StringType, DoubleType, valueContainsNull = true),
    to = MapType(StringType, DoubleType, valueContainsNull = false),
    expected = false)
  checkEqualsIgnoreCompatibleNullability(
    from = MapType(StringType, ArrayType(IntegerType, true), valueContainsNull = true),
    to = MapType(StringType, ArrayType(IntegerType, false), valueContainsNull = true),
    expected = false)
  checkEqualsIgnoreCompatibleNullability(
    from = MapType(StringType, ArrayType(IntegerType, false), valueContainsNull = true),
    to = MapType(StringType, ArrayType(IntegerType, true), valueContainsNull = true),
    expected = true)


  checkEqualsIgnoreCompatibleNullability(
    from = StructType(StructField("a", StringType, nullable = true) :: Nil),
    to = StructType(StructField("a", StringType, nullable = true) :: Nil),
    expected = true)
  checkEqualsIgnoreCompatibleNullability(
    from = StructType(StructField("a", CharType(5), nullable = true) :: Nil),
    to = StructType(StructField("a", StringType, nullable = true) :: Nil),
    expected = false)
  checkEqualsIgnoreCompatibleNullability(
    from = StructType(StructField("a", VarcharType(5), nullable = true) :: Nil),
    to = StructType(StructField("a", StringType, nullable = true) :: Nil),
    expected = false)
  checkEqualsIgnoreCompatibleNullability(
    from = StructType(StructField("a", StringType, nullable = false) :: Nil),
    to = StructType(StructField("a", StringType, nullable = false) :: Nil),
    expected = true)
  checkEqualsIgnoreCompatibleNullability(
    from = StructType(StructField("a", CharType(5), nullable = false) :: Nil),
    to = StructType(StructField("a", StringType, nullable = false) :: Nil),
    expected = false)
  checkEqualsIgnoreCompatibleNullability(
    from = StructType(StructField("a", VarcharType(5), nullable = false) :: Nil),
    to = StructType(StructField("a", StringType, nullable = false) :: Nil),
    expected = false)
  checkEqualsIgnoreCompatibleNullability(
    from = StructType(StructField("a", StringType, nullable = false) :: Nil),
    to = StructType(StructField("a", StringType, nullable = true) :: Nil),
    expected = true)
  checkEqualsIgnoreCompatibleNullability(
    from = StructType(StructField("a", StringType, nullable = true) :: Nil),
    to = StructType(StructField("a", StringType, nullable = false) :: Nil),
    expected = false)
  checkEqualsIgnoreCompatibleNullability(
    from = StructType(
      StructField("a", StringType, nullable = false) ::
      StructField("b", StringType, nullable = true) :: Nil),
    to = StructType(
      StructField("a", StringType, nullable = false) ::
      StructField("b", StringType, nullable = false) :: Nil),
    expected = false)

  def checkCatalogString(dt: DataType): Unit = {
    test(s"catalogString: $dt") {
      val dt2 = CatalystSqlParser.parseDataType(dt.catalogString)
      assert(dt === dt2)
    }
  }
  def createStruct(n: Int): StructType = new StructType(Array.tabulate(n) {
    i => StructField(s"col$i", IntegerType, nullable = true)
  })

  checkCatalogString(NullType)
  checkCatalogString(BooleanType)
  checkCatalogString(ByteType)
  checkCatalogString(ShortType)
  checkCatalogString(IntegerType)
  checkCatalogString(LongType)
  checkCatalogString(FloatType)
  checkCatalogString(DoubleType)
  checkCatalogString(DecimalType(10, 5))
  checkCatalogString(BinaryType)
  checkCatalogString(StringType)
  checkCatalogString(CharType(5))
  checkCatalogString(VarcharType(10))
  checkCatalogString(DateType)
  checkCatalogString(TimestampType)
  checkCatalogString(createStruct(4))
  checkCatalogString(createStruct(40))
  checkCatalogString(ArrayType(IntegerType))
  checkCatalogString(ArrayType(createStruct(40)))
  checkCatalogString(MapType(IntegerType, StringType))
  checkCatalogString(MapType(IntegerType, createStruct(40)))

  def checkEqualsStructurally(
      from: DataType,
      to: DataType,
      expected: Boolean,
      ignoreNullability: Boolean = false): Unit = {
    val testName = s"equalsStructurally: (from: $from, to: $to, " +
      s"ignoreNullability: $ignoreNullability)"
    test(testName) {
      assert(DataType.equalsStructurally(from, to, ignoreNullability) === expected)
    }
  }

  checkEqualsStructurally(BooleanType, BooleanType, true)
  checkEqualsStructurally(IntegerType, IntegerType, true)
  checkEqualsStructurally(IntegerType, LongType, false)
  checkEqualsStructurally(CharType(5), CharType(5), true)
  checkEqualsStructurally(CharType(5), CharType(10), false)
  checkEqualsStructurally(CharType(5), VarcharType(5), false)
  checkEqualsStructurally(VarcharType(5), VarcharType(5), true)
  checkEqualsStructurally(VarcharType(5), VarcharType(10), false)
  checkEqualsStructurally(VarcharType(5), CharType(5), false)
  checkEqualsStructurally(ArrayType(IntegerType, true), ArrayType(IntegerType, true), true)
  checkEqualsStructurally(ArrayType(IntegerType, true), ArrayType(IntegerType, false), false)
  checkEqualsStructurally(ArrayType(CharType(5), true), ArrayType(CharType(5), true), true)
  checkEqualsStructurally(ArrayType(CharType(5), true), ArrayType(CharType(5), false), false)
  checkEqualsStructurally(ArrayType(VarcharType(5), true), ArrayType(VarcharType(5), true), true)
  checkEqualsStructurally(ArrayType(VarcharType(5), true), ArrayType(VarcharType(5), false), false)

  checkEqualsStructurally(
    new StructType().add("f1", IntegerType),
    new StructType().add("f2", IntegerType),
    true)
  checkEqualsStructurally(
    new StructType().add("f1", IntegerType),
    new StructType().add("f2", IntegerType, false),
    false)

  checkEqualsStructurally(
    new StructType().add("f1", CharType(5)),
    new StructType().add("f2", StringType),
    false)
  checkEqualsStructurally(
    new StructType().add("f1", VarcharType(5)),
    new StructType().add("f2", StringType),
    false)

  checkEqualsStructurally(
    new StructType().add("f1", IntegerType).add("f", new StructType().add("f2", StringType)),
    new StructType().add("f2", IntegerType).add("g", new StructType().add("f1", StringType)),
    true)
  checkEqualsStructurally(
    new StructType().add("f1", IntegerType).add("f", new StructType().add("f2", StringType, false)),
    new StructType().add("f2", IntegerType).add("g", new StructType().add("f1", StringType)),
    false)
  checkEqualsStructurally(
    new StructType().add("f1", IntegerType).add("f", new StructType().add("f2", StringType, false)),
    new StructType().add("f2", IntegerType).add("g", new StructType().add("f1", StringType)),
    true,
    ignoreNullability = true)
  checkEqualsStructurally(
    new StructType().add("f1", IntegerType).add("f", new StructType().add("f2", StringType)),
    new StructType().add("f2", IntegerType, nullable = false)
      .add("g", new StructType().add("f1", StringType)),
    true,
    ignoreNullability = true)
  checkEqualsStructurally(
    new StructType().add("f1", IntegerType).add("f", new StructType().add("f2", CharType(5))),
    new StructType().add("f2", IntegerType).add("g", new StructType().add("f1", StringType)),
    false)
  checkEqualsStructurally(
    new StructType().add("f1", IntegerType).add("f", new StructType().add("f2", VarcharType(5))),
    new StructType().add("f2", IntegerType).add("g", new StructType().add("f1", StringType)),
    false)

  checkEqualsStructurally(
    ArrayType(
      ArrayType(IntegerType, true), true),
    ArrayType(
      ArrayType(IntegerType, true), true),
    true,
     ignoreNullability = false)

  checkEqualsStructurally(
    ArrayType(
      ArrayType(IntegerType, true), false),
    ArrayType(
      ArrayType(IntegerType, true), true),
    false,
    ignoreNullability = false)

  checkEqualsStructurally(
    ArrayType(
      ArrayType(IntegerType, true), true),
    ArrayType(
      ArrayType(IntegerType, false), true),
    false,
    ignoreNullability = false)

  checkEqualsStructurally(
    ArrayType(
      ArrayType(IntegerType, true), false),
    ArrayType(
      ArrayType(IntegerType, true), true),
    true,
    ignoreNullability = true)

  checkEqualsStructurally(
    ArrayType(
      ArrayType(IntegerType, true), false),
    ArrayType(
      ArrayType(IntegerType, false), true),
    true,
    ignoreNullability = true)

  checkEqualsStructurally(
    ArrayType(
      ArrayType(CharType(5), true), true),
    ArrayType(
      ArrayType(StringType, true), true),
    false,
    ignoreNullability = false)

  checkEqualsStructurally(
    ArrayType(
      ArrayType(VarcharType(5), true), true),
    ArrayType(
      ArrayType(StringType, true), true),
    false,
    ignoreNullability = false)

  checkEqualsStructurally(
    MapType(
      ArrayType(IntegerType, true), ArrayType(IntegerType, true), true),
    MapType(
      ArrayType(IntegerType, true), ArrayType(IntegerType, true), true),
    true,
    ignoreNullability = false)

  checkEqualsStructurally(
    MapType(
      ArrayType(IntegerType, true), ArrayType(IntegerType, true), true),
    MapType(
      ArrayType(IntegerType, true), ArrayType(IntegerType, true), false),
    false,
    ignoreNullability = false)

  checkEqualsStructurally(
    MapType(
      ArrayType(IntegerType, true), ArrayType(IntegerType, true), true),
    MapType(
      ArrayType(IntegerType, true), ArrayType(IntegerType, false), true),
    false,
    ignoreNullability = false)

  checkEqualsStructurally(
    MapType(
      ArrayType(IntegerType, true), ArrayType(IntegerType, true), true),
    MapType(
      ArrayType(IntegerType, true), ArrayType(IntegerType, true), false),
    true,
    ignoreNullability = true)

  checkEqualsStructurally(
    MapType(
      ArrayType(IntegerType, true), ArrayType(IntegerType, true), true),
    MapType(
      ArrayType(IntegerType, true), ArrayType(IntegerType, false), true),
    true,
    ignoreNullability = true)

  checkEqualsStructurally(
    MapType(
      ArrayType(IntegerType, false), ArrayType(IntegerType, true), true),
    MapType(
      ArrayType(IntegerType, true), ArrayType(IntegerType, true), true),
    true,
    ignoreNullability = true)

  checkEqualsStructurally(
    MapType(
      ArrayType(IntegerType, true), ArrayType(CharType(5), true), true),
    MapType(
      ArrayType(IntegerType, true), ArrayType(StringType, true), true),
    false,
    ignoreNullability = false)

  checkEqualsStructurally(
    MapType(
      ArrayType(IntegerType, true), ArrayType(VarcharType(5), true), true),
    MapType(
      ArrayType(IntegerType, true), ArrayType(StringType, true), true),
    false,
    ignoreNullability = false)

  def checkEqualsStructurallyByName(
      from: DataType,
      to: DataType,
      expected: Boolean,
      caseSensitive: Boolean = false): Unit = {
    val testName = s"SPARK-36918: equalsStructurallyByName: (from: $from, to: $to, " +
        s"caseSensitive: $caseSensitive)"

    val resolver = if (caseSensitive) {
      caseSensitiveResolution
    } else {
      caseInsensitiveResolution
    }

    test(testName) {
      assert(DataType.equalsStructurallyByName(from, to, resolver) === expected)
    }
  }

  checkEqualsStructurallyByName(
    ArrayType(
      ArrayType(IntegerType)),
    ArrayType(
      ArrayType(IntegerType)),
    true)

  // Type doesn't matter
  checkEqualsStructurallyByName(BooleanType, BooleanType, true)
  checkEqualsStructurallyByName(BooleanType, IntegerType, true)
  checkEqualsStructurallyByName(IntegerType, LongType, true)
  checkEqualsStructurallyByName(StringType, CharType(5), true)
  checkEqualsStructurallyByName(StringType, VarcharType(5), true)
  checkEqualsStructurallyByName(CharType(5), StringType, true)
  checkEqualsStructurallyByName(VarcharType(5), StringType, true)

  checkEqualsStructurallyByName(
    new StructType().add("f1", IntegerType).add("f2", IntegerType),
    new StructType().add("f1", LongType).add("f2", StringType),
    true)

  checkEqualsStructurallyByName(
    new StructType().add("f1", IntegerType).add("f2", IntegerType),
    new StructType().add("f1", CharType(5)).add("f2", StringType),
    true)

  checkEqualsStructurallyByName(
    new StructType().add("f1", IntegerType).add("f2", IntegerType),
    new StructType().add("f2", LongType).add("f1", StringType),
    false)

  checkEqualsStructurallyByName(
    new StructType().add("f1", IntegerType).add("f2", VarcharType(5)),
    new StructType().add("f2", LongType).add("f1", StringType),
    false)

  checkEqualsStructurallyByName(
    new StructType().add("f1", IntegerType).add("f", new StructType().add("f2", StringType)),
    new StructType().add("f1", LongType).add("f", new StructType().add("f2", BooleanType)),
    true)

  checkEqualsStructurallyByName(
    new StructType().add("f1", IntegerType).add("f", new StructType().add("f2", StringType)),
    new StructType().add("f1", LongType).add("f", new StructType().add("f2", VarcharType(5))),
    true)

  checkEqualsStructurallyByName(
    new StructType().add("f1", IntegerType).add("f", new StructType().add("f2", StringType)),
    new StructType().add("f", new StructType().add("f2", BooleanType)).add("f1", LongType),
    false)

  checkEqualsStructurallyByName(
    new StructType().add("f1", IntegerType).add("f", new StructType().add("f2", StringType)),
    new StructType().add("f", new StructType().add("f2", CharType(5))).add("f1", LongType),
    false)

  checkEqualsStructurallyByName(
    new StructType().add("f1", IntegerType).add("f2", IntegerType),
    new StructType().add("F1", LongType).add("F2", StringType),
    true,
    caseSensitive = false)

  checkEqualsStructurallyByName(
    new StructType().add("f1", IntegerType).add("f2", IntegerType),
    new StructType().add("F1", LongType).add("F2", CharType(5)),
    true,
    caseSensitive = false)

  checkEqualsStructurallyByName(
    new StructType().add("f1", IntegerType).add("f2", IntegerType),
    new StructType().add("F1", LongType).add("F2", StringType),
    false,
    caseSensitive = true)

  checkEqualsStructurallyByName(
    new StructType().add("f1", IntegerType).add("f2", IntegerType),
    new StructType().add("F1", LongType).add("F2", VarcharType(5)),
    false,
    caseSensitive = true)

  def checkEqualsIgnoreCompatibleCollation(
      from: DataType,
      to: DataType,
      expected: Boolean): Unit = {
    val testName = s"equalsIgnoreCompatibleCollation: (from: $from, to: $to)"

    test(testName) {
      assert(DataType.equalsIgnoreCompatibleCollation(from, to) === expected)
    }
  }

  // Simple types.
  checkEqualsIgnoreCompatibleCollation(IntegerType, IntegerType, expected = true)
  checkEqualsIgnoreCompatibleCollation(IntegerType, BooleanType, expected = false)
  checkEqualsIgnoreCompatibleCollation(IntegerType, StringType, expected = false)
  checkEqualsIgnoreCompatibleCollation(IntegerType, CharType(5), expected = false)
  checkEqualsIgnoreCompatibleCollation(IntegerType, VarcharType(5), expected = false)
  checkEqualsIgnoreCompatibleCollation(BooleanType, IntegerType, expected = false)
  checkEqualsIgnoreCompatibleCollation(BooleanType, BooleanType, expected = true)
  checkEqualsIgnoreCompatibleCollation(BooleanType, StringType, expected = false)
  checkEqualsIgnoreCompatibleCollation(BooleanType, CharType(5), expected = false)
  checkEqualsIgnoreCompatibleCollation(BooleanType, VarcharType(5), expected = false)
  checkEqualsIgnoreCompatibleCollation(StringType, IntegerType, expected = false)
  checkEqualsIgnoreCompatibleCollation(StringType, BooleanType, expected = false)
  checkEqualsIgnoreCompatibleCollation(StringType, StringType, expected = true)
  checkEqualsIgnoreCompatibleCollation(StringType, CharType(5), expected = false)
  checkEqualsIgnoreCompatibleCollation(StringType, VarcharType(5), expected = false)
  checkEqualsIgnoreCompatibleCollation(CharType(5), IntegerType, expected = false)
  checkEqualsIgnoreCompatibleCollation(CharType(5), BooleanType, expected = false)
  checkEqualsIgnoreCompatibleCollation(CharType(5), StringType, expected = false)
  checkEqualsIgnoreCompatibleCollation(CharType(5), CharType(5), expected = true)
  checkEqualsIgnoreCompatibleCollation(CharType(5), CharType(10), expected = false)
  checkEqualsIgnoreCompatibleCollation(CharType(5), VarcharType(5), expected = false)
  checkEqualsIgnoreCompatibleCollation(VarcharType(5), IntegerType, expected = false)
  checkEqualsIgnoreCompatibleCollation(VarcharType(5), BooleanType, expected = false)
  checkEqualsIgnoreCompatibleCollation(VarcharType(5), StringType, expected = false)
  checkEqualsIgnoreCompatibleCollation(VarcharType(5), CharType(5), expected = false)
  checkEqualsIgnoreCompatibleCollation(VarcharType(5), VarcharType(5), expected = true)
  checkEqualsIgnoreCompatibleCollation(VarcharType(5), VarcharType(10), expected = false)
  // Collated `StringType`.
  checkEqualsIgnoreCompatibleCollation(StringType, StringType("UTF8_LCASE"),
    expected = true)
  checkEqualsIgnoreCompatibleCollation(
    StringType("UTF8_LCASE"), StringType("UTF8_BINARY"), expected = true)
  checkEqualsIgnoreCompatibleCollation(
    StringType("UTF8_LCASE"), CharType(5), expected = false)
  checkEqualsIgnoreCompatibleCollation(
    CharType(5), StringType("UTF8_LCASE"), expected = false)
  checkEqualsIgnoreCompatibleCollation(
    StringType("UTF8_LCASE"), VarcharType(5), expected = false)
  checkEqualsIgnoreCompatibleCollation(
    VarcharType(5), StringType("UTF8_LCASE"), expected = false)
  // Complex types.
  checkEqualsIgnoreCompatibleCollation(
    ArrayType(StringType),
    ArrayType(StringType("UTF8_LCASE")),
    expected = true
  )
  checkEqualsIgnoreCompatibleCollation(
    ArrayType(StringType),
    ArrayType(ArrayType(StringType("UTF8_LCASE"))),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    ArrayType(ArrayType(StringType)),
    ArrayType(ArrayType(StringType("UTF8_LCASE"))),
    expected = true
  )
  checkEqualsIgnoreCompatibleCollation(
    ArrayType(ArrayType(StringType)),
    ArrayType(ArrayType(CharType(5))),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    ArrayType(ArrayType(StringType("UTF8_LCASE"))),
    ArrayType(ArrayType(CharType(5))),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    ArrayType(ArrayType(StringType)),
    ArrayType(ArrayType(VarcharType(5))),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    ArrayType(ArrayType(StringType("UTF8_LCASE"))),
    ArrayType(ArrayType(VarcharType(5))),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(StringType, StringType),
    MapType(StringType, StringType("UTF8_LCASE")),
    expected = true
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(StringType("UTF8_LCASE"), StringType),
    MapType(StringType, StringType),
    expected = true
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(StringType("UTF8_LCASE"), StringType),
    MapType(CharType(5), StringType),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(StringType, StringType),
    MapType(CharType(5), StringType),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(StringType("UTF8_LCASE"), StringType),
    MapType(VarcharType(5), StringType),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(StringType, StringType),
    MapType(VarcharType(5), StringType),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(StringType("UTF8_LCASE"), ArrayType(StringType)),
    MapType(StringType("UTF8_LCASE"), ArrayType(StringType("UTF8_LCASE"))),
    expected = true
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(StringType("UTF8_LCASE"), ArrayType(StringType)),
    MapType(StringType("UTF8_LCASE"), ArrayType(CharType(5))),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(StringType("UTF8_LCASE"), ArrayType(StringType("UTF8_LCASE"))),
    MapType(StringType("UTF8_LCASE"), ArrayType(CharType(5))),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(StringType("UTF8_LCASE"), ArrayType(StringType)),
    MapType(StringType("UTF8_LCASE"), ArrayType(VarcharType(5))),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(StringType("UTF8_LCASE"), ArrayType(StringType("UTF8_LCASE"))),
    MapType(StringType("UTF8_LCASE"), ArrayType(VarcharType(5))),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(ArrayType(StringType), IntegerType),
    MapType(ArrayType(StringType("UTF8_LCASE")), IntegerType),
    expected = true
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(ArrayType(StringType("UTF8_LCASE")), IntegerType),
    MapType(ArrayType(StringType("UTF8_LCASE")), IntegerType),
    expected = true
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(ArrayType(StringType), IntegerType),
    MapType(ArrayType(CharType(5)), IntegerType),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(ArrayType(StringType("UTF8_LCASE")), IntegerType),
    MapType(ArrayType(CharType(5)), IntegerType),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(ArrayType(StringType), IntegerType),
    MapType(ArrayType(VarcharType(5)), IntegerType),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(ArrayType(StringType("UTF8_LCASE")), IntegerType),
    MapType(ArrayType(VarcharType(5)), IntegerType),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", StringType) :: Nil),
    StructType(StructField("a", StringType("UTF8_LCASE")) :: Nil),
    expected = true
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", StringType) :: Nil),
    StructType(StructField("a", CharType(5)) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", StringType("UTF8_LCASE")) :: Nil),
    StructType(StructField("a", CharType(5)) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", StringType) :: Nil),
    StructType(StructField("a", VarcharType(5)) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", StringType("UTF8_LCASE")) :: Nil),
    StructType(StructField("a", VarcharType(5)) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", ArrayType(StringType)) :: Nil),
    StructType(StructField("a", ArrayType(StringType("UTF8_LCASE"))) :: Nil),
    expected = true
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", ArrayType(StringType)) :: Nil),
    StructType(StructField("a", ArrayType(CharType(5))) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", ArrayType(StringType("UTF8_LCASE"))) :: Nil),
    StructType(StructField("a", ArrayType(CharType(5))) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", ArrayType(StringType)) :: Nil),
    StructType(StructField("a", ArrayType(VarcharType(5))) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", ArrayType(StringType("UTF8_LCASE"))) :: Nil),
    StructType(StructField("a", ArrayType(VarcharType(5))) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", MapType(StringType, IntegerType)) :: Nil),
    StructType(StructField("a", MapType(StringType("UTF8_LCASE"), IntegerType)) :: Nil),
    expected = true
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", MapType(StringType, IntegerType)) :: Nil),
    StructType(StructField("a", MapType(CharType(5), IntegerType)) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", MapType(StringType("UTF8_LCASE"), IntegerType)) :: Nil),
    StructType(StructField("a", MapType(CharType(5), IntegerType)) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", MapType(StringType, IntegerType)) :: Nil),
    StructType(StructField("a", MapType(VarcharType(5), IntegerType)) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", MapType(StringType("UTF8_LCASE"), IntegerType)) :: Nil),
    StructType(StructField("a", MapType(VarcharType(5), IntegerType)) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", StringType) :: Nil),
    StructType(StructField("b", StringType("UTF8_LCASE")) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", StringType) :: Nil),
    StructType(StructField("b", CharType(5)) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", StringType("UTF8_LCASE")) :: Nil),
    StructType(StructField("b", CharType(5)) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", StringType) :: Nil),
    StructType(StructField("b", VarcharType(5)) :: Nil),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", StringType("UTF8_LCASE")) :: Nil),
    StructType(StructField("b", VarcharType(5)) :: Nil),
    expected = false
  )
  // Null compatibility checks.
  checkEqualsIgnoreCompatibleCollation(
    ArrayType(StringType, containsNull = true),
    ArrayType(StringType, containsNull = false),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    ArrayType(StringType, containsNull = true),
    ArrayType(StringType("UTF8_LCASE"), containsNull = false),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    MapType(StringType, StringType, valueContainsNull = true),
    MapType(StringType, StringType, valueContainsNull = false),
    expected = false
  )
  checkEqualsIgnoreCompatibleCollation(
    StructType(StructField("a", StringType) :: Nil),
    StructType(StructField("a", StringType, nullable = false) :: Nil),
    expected = false
  )

  test("SPARK-25031: MapType should produce current formatted string for complex types") {
    val keyType: DataType = StructType(Seq(
      StructField("a", DataTypes.IntegerType),
      StructField("b", DataTypes.IntegerType)))

    val valueType: DataType = StructType(Seq(
      StructField("c", DataTypes.IntegerType),
      StructField("d", DataTypes.IntegerType)))

    val stringConcat = new StringConcat

    MapType(keyType, valueType).buildFormattedString(prefix = "", stringConcat = stringConcat)

    val result = stringConcat.toString()
    val expected =
      """-- key: struct
        |    |-- a: integer (nullable = true)
        |    |-- b: integer (nullable = true)
        |-- value: struct (valueContainsNull = true)
        |    |-- c: integer (nullable = true)
        |    |-- d: integer (nullable = true)
        |""".stripMargin

    assert(result === expected)
  }

  test("schema with collation should not change during ser/de") {
    val standaloneString = StringType(UNICODE_COLLATION_ID)

    val standaloneArray = ArrayType(StringType(UNICODE_COLLATION_ID))

    val standaloneMap = MapType(StringType(UNICODE_COLLATION_ID),
      StringType(UTF8_LCASE_COLLATION_ID))

    val standaloneNested = ArrayType(MapType(
      StringType(UNICODE_COLLATION_ID),
      ArrayType(StringType(UTF8_LCASE_COLLATION_ID))))

    val simpleStruct = StructType(
      StructField("c1", StringType(UNICODE_COLLATION_ID)) :: Nil)

    val nestedStruct = StructType(
      StructField("nested", simpleStruct) :: Nil)

    val caseInsensitiveNames = StructType(
      StructField("c1", StringType(UNICODE_COLLATION_ID)) ::
      StructField("C1", StringType(UNICODE_COLLATION_ID)) :: Nil)

    val specialCharsInName = StructType(
      StructField("c1.*23?", StringType(UNICODE_COLLATION_ID)) :: Nil)

    val arrayInSchema = StructType(
      StructField("arrayField", ArrayType(StringType(UNICODE_COLLATION_ID))) :: Nil)

    val mapInSchema = StructType(
      StructField("mapField",
        MapType(StringType(UNICODE_COLLATION_ID), StringType(UNICODE_COLLATION_ID))) :: Nil)

    val mapWithKeyInNameInSchema = StructType(
      StructField("name.key", StringType) ::
      StructField("name",
        MapType(StringType(UNICODE_COLLATION_ID), StringType(UNICODE_COLLATION_ID))) :: Nil)

    val arrayInMapInNestedSchema = StructType(
      StructField("arrInMap",
        MapType(StringType(UNICODE_COLLATION_ID),
        ArrayType(StringType(UNICODE_COLLATION_ID)))) :: Nil)

    val nestedArrayInMap = StructType(
      StructField("nestedArrayInMap",
        ArrayType(MapType(StringType(UNICODE_COLLATION_ID),
          ArrayType(ArrayType(StringType(UNICODE_COLLATION_ID)))))) :: Nil)

    val schemaWithMultipleFields = StructType(
      simpleStruct.fields ++ nestedStruct.fields ++ arrayInSchema.fields ++ mapInSchema.fields ++
        mapWithKeyInNameInSchema ++ arrayInMapInNestedSchema.fields ++ nestedArrayInMap.fields)

    Seq(
      standaloneString, standaloneArray, standaloneMap, standaloneNested,
      simpleStruct, caseInsensitiveNames, specialCharsInName, nestedStruct, arrayInSchema,
      mapInSchema, mapWithKeyInNameInSchema, nestedArrayInMap, arrayInMapInNestedSchema,
      schemaWithMultipleFields)
      .foreach { schema =>
        val json = schema.json
        val parsed = DataType.fromJson(json)
        assert(parsed === schema)
      }
  }

  test("non string field has collation metadata") {
    val json =
      s"""
         |{
         |  "type": "struct",
         |  "fields": [
         |    {
         |      "name": "c1",
         |      "type": "integer",
         |      "nullable": true,
         |      "metadata": {
         |        "${DataType.COLLATIONS_METADATA_KEY}": {
         |          "c1": "icu.UNICODE"
         |        }
         |      }
         |    }
         |  ]
         |}
         |""".stripMargin

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        DataType.fromJson(json)
      },
      condition = "INVALID_JSON_DATA_TYPE_FOR_COLLATIONS",
      parameters = Map("jsonType" -> "integer")
    )
  }

  test("non string field in map key has collation metadata") {
    val json =
      s"""
         |{
         |  "type": "struct",
         |  "fields": [
         |    {
         |      "name": "mapField",
         |      "type": {
         |        "type": "map",
         |        "keyType": "string",
         |        "valueType": "integer",
         |        "valueContainsNull": true
         |      },
         |      "nullable": true,
         |      "metadata": {
         |        "${DataType.COLLATIONS_METADATA_KEY}": {
         |          "mapField.value": "icu.UNICODE"
         |        }
         |      }
         |    }
         |  ]
         |}
         |""".stripMargin

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        DataType.fromJson(json)
      },
      condition = "INVALID_JSON_DATA_TYPE_FOR_COLLATIONS",
      parameters = Map("jsonType" -> "integer")
    )
  }

  test("map field has collation metadata") {
    val json =
      s"""
         |{
         |  "type": "struct",
         |  "fields": [
         |    {
         |      "name": "mapField",
         |      "type": {
         |        "type": "map",
         |        "keyType": "string",
         |        "valueType": "integer",
         |        "valueContainsNull": true
         |      },
         |      "nullable": true,
         |      "metadata": {
         |        "${DataType.COLLATIONS_METADATA_KEY}": {
         |          "mapField": "icu.UNICODE"
         |        }
         |      }
         |    }
         |  ]
         |}
         |""".stripMargin

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        DataType.fromJson(json)
      },
      condition = "INVALID_JSON_DATA_TYPE_FOR_COLLATIONS",
      parameters = Map("jsonType" -> "map")
    )
  }

  test("object field has collation metadata") {
    val json =
      s"""
         |{
         |  "type": "struct",
         |  "fields": [
         |    {
         |      "name": "objField",
         |      "type": {
         |        "type": "object",
         |        "fields": [
         |          {
         |            "name": "a",
         |            "type": "string",
         |            "nullable": true,
         |            "metadata": {}
         |          }
         |        ]
         |      },
         |      "nullable": true,
         |      "metadata": {
         |        "${DataType.COLLATIONS_METADATA_KEY}": {
         |          "objField": "icu.UNICODE"
         |        }
         |      }
         |    }
         |  ]
         |}
         |""".stripMargin

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        DataType.fromJson(json)
      },
      condition = "INVALID_JSON_DATA_TYPE_FOR_COLLATIONS",
      parameters = Map("jsonType" -> "object")
    )
  }

  test("non existing collation provider") {
    val json =
      s"""
         |{
         |  "type": "struct",
         |  "fields": [
         |    {
         |      "name": "c1",
         |      "type": "string",
         |      "nullable": true,
         |      "metadata": {
         |        "${DataType.COLLATIONS_METADATA_KEY}": {
         |          "c1": "badProvider.UNICODE"
         |        }
         |      }
         |    }
         |  ]
         |}
         |""".stripMargin

    checkError(
      exception = intercept[SparkException] {
        DataType.fromJson(json)
      },
      condition = "COLLATION_INVALID_PROVIDER",
      parameters = Map("provider" -> "badProvider", "supportedProviders" -> "spark, icu")
    )
  }

  test("parse array type with collation metadata") {
    val unicodeCollationId = CollationFactory.collationNameToId("UNICODE")
    val arrayJson =
      s"""
         |{
         |  "type": "array",
         |  "elementType": "string",
         |  "containsNull": true
         |}
         |""".stripMargin

    val collationsMap = Map("element" -> "UNICODE")

    // Parse without collations map
    assert(DataType.parseDataType(JsonMethods.parse(arrayJson)) === ArrayType(StringType))

    val parsedWithCollations = DataType.parseDataType(
        JsonMethods.parse(arrayJson), fieldPath = "", collationsMap = collationsMap)
    assert(parsedWithCollations === ArrayType(StringType(unicodeCollationId)))
  }

  test("parse map type with collation metadata") {
    val unicodeCollationId = CollationFactory.collationNameToId("UNICODE")
    val mapJson =
      s"""
         |{
         |  "type": "map",
         |  "keyType": "string",
         |  "valueType": "string",
         |  "valueContainsNull": true
         |}
         |""".stripMargin

    val collationsMap = Map("key" -> "UNICODE", "value" -> "UNICODE")

    // Parse without collations map
    assert(DataType.parseDataType(JsonMethods.parse(mapJson)) === MapType(StringType, StringType))

    val parsedWithCollations = DataType.parseDataType(
      JsonMethods.parse(mapJson), fieldPath = "", collationsMap = collationsMap)
    assert(parsedWithCollations ===
      MapType(StringType(unicodeCollationId), StringType(unicodeCollationId)))
  }

  test("SPARK-48680: Add CharType and VarcharType to DataTypes JAVA API") {
    assert(DataTypes.createCharType(1) === CharType(1))
    assert(DataTypes.createVarcharType(100) === VarcharType(100))
    val exception = intercept[IllegalArgumentException] {
      DataTypes.createVarcharType(-1)
    }
    assert(exception.getMessage.contains("The length of varchar type cannot be negative."))
  }

  test("precisions of the TIME data type") {
    TimeType.MIN_PRECISION to TimeType.MAX_PRECISION foreach { p =>
      assert(TimeType(p).sql == s"TIME($p)")
    }

    Seq(
      Int.MinValue,
      TimeType.MIN_PRECISION - 1,
      TimeType.MAX_PRECISION + 1,
      Int.MaxValue).foreach { p =>
      checkError(
        exception = intercept[SparkException] {
          TimeType(p)
        },
        condition = "UNSUPPORTED_TIME_PRECISION",
        parameters = Map("precision" -> p.toString)
      )
    }
  }

  test("Parse time(n) as TimeType(n)") {
    TimeType.MIN_PRECISION to TimeType.MAX_PRECISION foreach { n =>
      assert(DataType.fromJson(s"\"time($n)\"") == TimeType(n))
      val expectedStructType = StructType(Seq(StructField("t", TimeType(n))))
      assert(DataType.fromDDL(s"t time($n)") == expectedStructType)
    }

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        DataType.fromJson("\"time(10)\"")
      },
      condition = "INVALID_JSON_DATA_TYPE",
      parameters = Map("invalidType" -> "time(10)"))
    checkError(
      exception = intercept[ParseException] {
        DataType.fromDDL("t time(-1)")
      },
      condition = "PARSE_SYNTAX_ERROR",
      parameters = Map("error" -> "'time'", "hint" -> ""))
  }

  test("SPARK-56876: precisions of nanos-capable TIMESTAMP_LTZ and TIMESTAMP_NTZ types") {
    TimestampLTZNanosType.MIN_PRECISION to TimestampLTZNanosType.MAX_PRECISION foreach { p =>
      assert(TimestampLTZNanosType(p).sql === s"TIMESTAMP_LTZ($p)")
      assert(TimestampNTZNanosType(p).sql === s"TIMESTAMP_NTZ($p)")
    }

    Seq(6, 10, Int.MinValue, Int.MaxValue).foreach { p =>
      checkError(
        exception = intercept[SparkException] {
          TimestampLTZNanosType(p)
        },
        condition = "INVALID_TIMESTAMP_PRECISION",
        parameters = Map("precision" -> p.toString, "type" -> "TIMESTAMP_LTZ"))
      checkError(
        exception = intercept[SparkException] {
          TimestampNTZNanosType(p)
        },
        condition = "INVALID_TIMESTAMP_PRECISION",
        parameters = Map("precision" -> p.toString, "type" -> "TIMESTAMP_NTZ"))
    }
  }

  test("SPARK-56876: parse timestamp with nanosecond precision from JSON") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      // (json-type-name, sql-type-name-in-error, factory)
      val variants = Seq[(String, String, Int => DataType)](
        ("timestamp_ltz", "TIMESTAMP_LTZ", TimestampLTZNanosType(_)),
        ("timestamp_ntz", "TIMESTAMP_NTZ", TimestampNTZNanosType(_)))
      val overflowing = "9" * 20

      variants.foreach { case (name, sqlTypeName, factory) =>
        // Happy path across valid precisions, tolerant of surrounding whitespace.
        TimestampLTZNanosType.MIN_PRECISION to TimestampLTZNanosType.MAX_PRECISION foreach { n =>
          assert(DataType.fromJson(s"""\"$name($n)\"""") === factory(n))
          assert(DataType.fromJson(s"""\"$name( $n)\"""") === factory(n))
          assert(DataType.fromJson(s"""\"$name($n )\"""") === factory(n))
        }

        // Out-of-range precisions surface as INVALID_TIMESTAMP_PRECISION. Precision 6 is
        // valid (maps to the GA type) and is covered separately. Precision 5 is included
        // to pin the lower boundary of the p=6 carve-out. The overflowing case verifies
        // the original digit string is preserved instead of leaking NumberFormatException.
        Seq("0", "5", "10", overflowing).foreach { p =>
          checkError(
            exception = intercept[SparkException] {
              DataType.fromJson(s"""\"$name($p)\"""")
            },
            condition = "INVALID_TIMESTAMP_PRECISION",
            parameters = Map("precision" -> p, "type" -> sqlTypeName))
        }

        // Malformed precision forms that don't match the regex fall through to
        // INVALID_JSON_DATA_TYPE: negative, empty parens, non-numeric, and uppercase
        // (JSON type-name convention is lowercase).
        Seq(
          s"$name(-1)",
          s"$name()",
          s"$name(abc)",
          s"${name.toUpperCase(Locale.ROOT)}(7)").foreach { raw =>
          checkError(
            exception = intercept[SparkIllegalArgumentException] {
              DataType.fromJson(s"""\"$raw\"""")
            },
            condition = "INVALID_JSON_DATA_TYPE",
            parameters = Map("invalidType" -> raw))
        }
      }

      // JSON round-trip for nanos timestamp types inside struct, array, and map.
      val structWithNanos = StructType(Seq(
        StructField("ntz", TimestampNTZNanosType(7)),
        StructField("ltz", TimestampLTZNanosType(8))))
      assert(DataType.fromJson(structWithNanos.json) === structWithNanos)
      val arrayOfNanos = ArrayType(TimestampNTZNanosType(9), containsNull = false)
      assert(DataType.fromJson(arrayOfNanos.json) === arrayOfNanos)
      val mapOfNanos = MapType(StringType, TimestampNTZNanosType(7), valueContainsNull = true)
      assert(DataType.fromJson(mapOfNanos.json) === mapOfNanos)

      // Family B agrees with Family A: a nanos type's typeName re-parses (as a JSON name) to
      // the same type. For atomic types `json` is exactly the quoted `typeName`, so this pins
      // the type-name spelling that Family A produces against Family B's JSON parser.
      variants.foreach { case (_, _, factory) =>
        TimestampLTZNanosType.MIN_PRECISION to TimestampLTZNanosType.MAX_PRECISION foreach { n =>
          val t = factory(n)
          assert(DataType.fromJson("\"" + t.typeName + "\"") === t)
        }
      }
    }

    // Bare names without parens still map to the legacy single-precision types, regardless
    // of the preview flag.
    assert(DataType.fromJson("\"timestamp_ltz\"") === TimestampType)
    assert(DataType.fromJson("\"timestamp_ntz\"") === TimestampNTZType)
  }

  test("SPARK-57163: parse timestamp_*(6) as the GA microsecond types") {
    // Precision 6 maps to the GA types regardless of the preview flag.
    Seq("true", "false").foreach { flag =>
      withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> flag) {
        // Compact form and whitespace-tolerant forms (mirrors the nanos-type test pattern).
        assert(DataType.fromJson("\"timestamp_ltz(6)\"") === TimestampType)
        assert(DataType.fromJson("\"timestamp_ltz( 6)\"") === TimestampType)
        assert(DataType.fromJson("\"timestamp_ltz(6 )\"") === TimestampType)
        assert(DataType.fromJson("\"timestamp_ntz(6)\"") === TimestampNTZType)
        assert(DataType.fromJson("\"timestamp_ntz( 6)\"") === TimestampNTZType)
        assert(DataType.fromJson("\"timestamp_ntz(6 )\"") === TimestampNTZType)
        assert(DataType.fromDDL("ts timestamp_ntz(6)") ===
          StructType(Seq(StructField("ts", TimestampNTZType))))
        assert(DataType.fromDDL("ts timestamp_ltz(6)") ===
          StructType(Seq(StructField("ts", TimestampType))))
      }
    }
  }

  test("SPARK-57835: JSON parser reconstructs nanos timestamp types when preview flag is off") {
    // Read-through policy: unlike the SQL parser (DataTypeAstBuilder), the JSON path is how a
    // persisted schema is restored from the catalog, so it must reconstruct nanos types even
    // when the preview flag is off. Otherwise a table written with the flag on would become
    // completely inaccessible (DESCRIBE / SHOW CREATE TABLE / DROP) once it is off. The flag is
    // instead enforced at analysis/execution time (TypeUtils.failUnsupportedDataType). This
    // mirrors how TIME types round-trip through fromJson regardless of their own flag.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
      Seq(
        "\"timestamp_ltz(7)\"" -> TimestampLTZNanosType(7),
        "\"timestamp_ntz(9)\"" -> TimestampNTZNanosType(9)).foreach {
        case (json, expected) =>
          assert(DataType.fromJson(json) === expected)
      }
      // Nested nanos types (inside struct/array/map) also reconstruct with the flag off, since
      // that is exactly how catalog schemas are shaped.
      val nested = StructType(Seq(
        StructField("s", StructType(Seq(StructField("ntz", TimestampNTZNanosType(7))))),
        StructField("a", ArrayType(TimestampLTZNanosType(8), containsNull = false)),
        StructField("m", MapType(StringType, TimestampNTZNanosType(9)))))
      assert(DataType.fromJson(nested.json) === nested)
      // Precision 6 maps to the GA types and stays accepted with the gate off.
      assert(DataType.fromJson("\"timestamp_ltz(6)\"") === TimestampType)
      assert(DataType.fromJson("\"timestamp_ntz(6)\"") === TimestampNTZType)
      // Out-of-range precisions surface as INVALID_TIMESTAMP_PRECISION regardless of the flag.
      Seq("timestamp_ltz" -> "TIMESTAMP_LTZ", "timestamp_ntz" -> "TIMESTAMP_NTZ").foreach {
        case (name, sqlTypeName) =>
          Seq("0", "5", "10").foreach { p =>
            checkError(
              exception = intercept[SparkException] {
                DataType.fromJson(s"""\"$name($p)\"""")
              },
              condition = "INVALID_TIMESTAMP_PRECISION",
              parameters = Map("precision" -> p, "type" -> sqlTypeName))
          }
      }
    }
  }

  test("FileType: name, JSON and DDL round trip") {
    // The mode is part of the type's identity.
    assert(FileType.external != FileType())
    assert(FileType() === FileType(FileTypeMode.UNKNOWN))
    assert(FileType.external.typeName === "file external")
    assert(FileType().typeName === "file")
    // A type prints what was written: FILE EXTERNAL for an external file, FILE for a bare FILE.
    assert(FileType.external.sql === "FILE EXTERNAL")
    assert(FileType().sql === "FILE")
    assert(FileType.external.json === "\"file external\"")
    assert(FileType().json === "\"file unknown\"")
    assert(DataType.fromJson("\"file external\"") === FileType.external)
    // A bare "file" has no mode on its own, and is an external file inside a struct field.
    assert(DataType.fromJson("\"file\"") === FileType())
    assert(DataType.fromDDL("FILE EXTERNAL") === FileType.external)
    assert(DataType.fromDDL("FILE") === FileType())
    assert(!(FileType.external: DataType).isInstanceOf[StructType])
    assert(FileType.external.acceptsType(FileType()))
    assert(FileType().acceptsType(FileType.external))
    assert(!FileType().sameType(FileType.external))
    assert(FileType.external.defaultSize > 0)
    assert(FileType.PUBLIC_FIELDS.map(_.name).toSeq ===
      Seq("uri", "offset", "size", "content_type", "checksum"))
    assert(FileType.FIELDS.map(_.name).toSeq ===
      Seq("uri", "offset", "size", "content_type", "checksum", "inline"))

    val schema = new StructType()
      .add("id", IntegerType)
      .add("f", FileType.external, nullable = false)
      .add("fs", ArrayType(FileType.external))
      .add("m", MapType(StringType, FileType.external))
    // A column is declared as FILE EXTERNAL, also when nested.
    assert(schema.toDDL ===
      "id INT,f FILE EXTERNAL NOT NULL,fs ARRAY<FILE EXTERNAL>,m MAP<STRING, FILE EXTERNAL>")
    assert(DataType.fromDDL(schema.toDDL) === schema)
    val nested = new StructType().add("s", new StructType().add("f", FileType.external))
    assert(nested.toDDL === "s STRUCT<f: FILE EXTERNAL>")
    assert(DataType.fromDDL(nested.toDDL) === nested)

    // In JSON the type carries its mode, except for an external file in a field, which is the
    // plain "file".
    assert(DataType.fromJson(schema.json) === schema)
    assert(JsonMethods.compact(JsonMethods.render(schema("f").jsonValue)) ===
      """{"name":"f","type":"file","nullable":false,"metadata":{}}""")
    assert(JsonMethods.compact(JsonMethods.render(schema("fs").jsonValue)) ===
      "{\"name\":\"fs\",\"type\":{\"type\":\"array\",\"elementType\":\"file\"," +
        "\"containsNull\":true},\"nullable\":true,\"metadata\":{}}")
    assert(JsonMethods.compact(JsonMethods.render(schema("m").jsonValue)).contains(
      "\"valueType\":\"file\""))
    assert(FileType.external.json === "\"file external\"")
    // An unknown file stays unknown when it is nested, as in the result type of a UDF.
    val unknown = new StructType()
      .add("u", FileType())
      .add("a", ArrayType(FileType()))
      .add("s", new StructType().add("g", FileType()))
    assert(DataType.fromJson(unknown.json) === unknown)
    assert(unknown.json.contains("\"file unknown\""))
    assert(schema.asNullable("f").nullable)
  }

  test("FileType: a bare file in JSON depends on the context, and decoding ignores the flag") {
    // Recursion outside a struct field keeps the mode unknown.
    assert(DataType.fromJson(ArrayType(FileType()).json) === ArrayType(FileType()))
    assert(DataType.fromJson(MapType(StringType, FileType()).json) ===
      MapType(StringType, FileType()))
    val bareArray = "{\"type\":\"array\",\"elementType\":\"file\",\"containsNull\":true}"
    val bareMap = "{\"type\":\"map\",\"keyType\":\"string\",\"valueType\":\"file\"," +
      "\"valueContainsNull\":true}"
    assert(DataType.fromJson(bareArray) === ArrayType(FileType()))
    assert(DataType.fromJson(bareMap) === MapType(StringType, FileType()))
    // A bare "file" nested in the type of a struct field is external.
    def field(tpe: String): String =
      "{\"type\":\"struct\",\"fields\":[{\"name\":\"f\",\"type\":" + tpe +
        ",\"nullable\":true,\"metadata\":{}}]}"
    assert(DataType.fromJson(field(bareArray)) ===
      new StructType().add("f", ArrayType(FileType.external)))
    assert(DataType.fromJson(field(bareMap)) ===
      new StructType().add("f", MapType(StringType, FileType.external)))
    assert(DataType.fromJson(ArrayType(FileType.external).json) === ArrayType(FileType.external))

    // A bare "file" outside a struct field has no mode, and a mode name that is not known fails.
    assert(DataType.fromJson("\"file\"") === FileType())
    assert(DataType.fromJson("\"file unknown\"") === FileType())
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        DataType.fromJson("\"file other\"")
      },
      condition = "INVALID_JSON_DATA_TYPE",
      parameters = Map("invalidType" -> "file other"))

    // Field shapes without metadata or nullable are still fields, so a bare "file" is external.
    val noMetadata = "{\"type\":\"struct\",\"fields\":[" +
      "{\"name\":\"f\",\"type\":\"file\",\"nullable\":true}]}"
    val noNullable = "{\"type\":\"struct\",\"fields\":[{\"name\":\"f\",\"type\":\"file\"}]}"
    Seq(noMetadata, noNullable).foreach { json =>
      assert(DataType.fromJson(json) === new StructType().add("f", FileType.external))
    }

    // A schema that was written with the type enabled can still be read with it disabled.
    val schema = new StructType()
      .add("f", FileType.external)
      .add("a", ArrayType(FileType.external))
      .add("m", MapType(StringType, FileType.external))
      .add("s", new StructType().add("g", FileType.external))
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
      assert(DataType.fromJson(schema.json) === schema)
      assert(DataType.fromJson(FileType.external.json) === FileType.external)
    }
  }

  test("FileType: an explicit UTF8_BINARY collation next to a file survives the JSON form") {
    val key = StringType("UTF8_BINARY")
    val schema = new StructType().add("m", MapType(key, FileType.external))
    assert(DataType.fromJson(schema.json) === schema)
    assert(JsonMethods.compact(JsonMethods.render(schema("m").dataTypeJsonValue)).contains(
      "\"keyType\":\"string collate UTF8_BINARY\""))
    assert(JsonMethods.compact(JsonMethods.render(schema("m").dataTypeJsonValue)).contains(
      "\"valueType\":\"file\""))
    // The same holds when the field also has collation metadata.
    val collated = new StructType().add("m", MapType(StringType("UNICODE"), FileType.external))
    assert(DataType.fromJson(collated.json) === collated)
    assert(JsonMethods.compact(JsonMethods.render(collated("m").dataTypeJsonValue)).contains(
      "\"valueType\":\"file\""))
  }

  test("FileType: metadata that describes the file in a field is kept as it is") {
    // The metadata of a field is opaque to OSS, so it is neither interpreted nor dropped.
    val json = "{\"type\":\"struct\",\"fields\":[{\"name\":\"f\",\"type\":\"file\"," +
      "\"nullable\":true,\"metadata\":{\"k\":{\"f\":\"v\"}}}]}"
    val schema = DataType.fromJson(json).asInstanceOf[StructType]
    assert(schema("f").dataType === FileType.external)
    assert(schema("f").metadata.contains("k"))
    assert(DataType.fromJson(schema.json) === schema)
    assert(JsonMethods.compact(JsonMethods.render(schema("f").jsonValue)) ===
      "{\"name\":\"f\",\"type\":\"file\",\"nullable\":true," +
        "\"metadata\":{\"k\":{\"f\":\"v\"}}}")
  }

  private val supportedVectorTypes =
    VectorDataType.SUPPORTED_ELEMENT_TYPES.map(t => DataTypeErrors.toSQLType(t)).mkString(", ")

  test("JSON restores a persisted VECTOR schema when the feature is disabled") {
    val schema = withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      DataType.fromDDL("STRUCT<v: ARRAY<VECTOR(3, FLOAT)>>")
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      assert(DataType.fromJson(schema.json) === schema)
      assert(new StructType().add("v", ArrayType(DataTypes.createVectorType(FloatType, 3))) ===
        schema)
    }
  }

  test("VectorDataType JSON round-trips for every coordinate type in any key order") {
    Seq(
      VectorDataType(FloatType, 768) ->
        """{"type":"vector","elementType":"float","dimension":768}""",
      VectorDataType(DoubleType, 3) -> """{"type":"vector","elementType":"double","dimension":3}"""
    ).foreach { case (dataType, json) =>
      assert(dataType.json === json)
      assert(DataType.fromJson(json) === dataType)
    }
    // The order of the keys does not matter on read.
    assert(DataType.fromJson("""{"dimension":4,"type":"vector","elementType":"double"}""") ===
      VectorDataType(DoubleType, 4))
  }

  test("VectorDataType nested in a struct, an array and a map round-trips through JSON") {
    val vector = VectorDataType(FloatType, 4)
    Seq(
      new StructType().add("v", vector),
      ArrayType(vector),
      MapType(StringType, vector),
      new StructType().add("s", new StructType().add("v", vector, nullable = false))
    ).foreach { dataType =>
      assert(DataType.fromJson(dataType.json) === dataType)
    }
  }

  test("VectorDataType equality depends on the dimension and the coordinate type") {
    assert(VectorDataType(FloatType, 768) === VectorDataType(FloatType, 768))
    assert(VectorDataType(FloatType, 768).hashCode === VectorDataType(FloatType, 768).hashCode)
    assert(VectorDataType(FloatType, 768) !== VectorDataType(FloatType, 1536))
    assert(VectorDataType(FloatType, 768) !== VectorDataType(DoubleType, 768))
    assert(VectorDataType(FloatType, 768) !== ArrayType(FloatType, containsNull = false))
    assert(DataTypes.createVectorType(FloatType, 768) === VectorDataType(FloatType, 768))
  }

  test("VectorDataType string forms put the dimension before the coordinate type") {
    val vector = VectorDataType(FloatType, 768)
    assert(vector.typeName === "vector(768,float)")
    assert(vector.simpleString === "vector(768,float)")
    assert(vector.catalogString === "vector(768,float)")
    assert(vector.sql === "VECTOR(768, FLOAT)")
    assert(VectorDataType(DoubleType, 3).sql === "VECTOR(3, DOUBLE)")
  }

  test("VectorDataType schema trees show the dimension and the coordinate type") {
    val schema = new StructType()
      .add("v", VectorDataType(FloatType, 3))
      .add("a", ArrayType(VectorDataType(DoubleType, 768)))
    assert(schema.treeString ===
      """root
        | |-- v: vector(3,float) (nullable = true)
        | |-- a: array (nullable = true)
        | |    |-- element: vector(768,double) (containsNull = true)
        |""".stripMargin)
  }

  test("VectorDataType asNullable returns the same type, since coordinates are never null") {
    val vector = VectorDataType(DoubleType, 3)
    assert(vector.asNullable eq vector)
  }

  test("VectorDataType existsRecursively visits the vector and its coordinate type") {
    val vector = VectorDataType(DoubleType, 3)
    assert(vector.existsRecursively(_ == vector))
    assert(vector.existsRecursively(_ == DoubleType))
    assert(!vector.existsRecursively(_ == FloatType))
  }

  test("VectorDataType defaultSize is dimension times coordinate size") {
    assert(VectorDataType(FloatType, 768).defaultSize === 3072)
    assert(VectorDataType(DoubleType, 768).defaultSize === 6144)
    assert(VectorDataType(DoubleType, 16384).defaultSize === 131072)
  }

  test("VectorDataType JSON with a missing or an extra key is rejected") {
    Seq(
      """{"type":"vector","elementType":"float"}""",
      """{"type":"vector","dimension":3}""",
      """{"type":"vector","elementType":"float","dimension":3,"containsNull":false}""",
      """{"type":"vector","elementType":"float","dimension":3.0}"""
    ).foreach { json =>
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          DataType.fromJson(json)
        },
        condition = "INVALID_JSON_DATA_TYPE",
        sqlState = "2203G",
        parameters = Map("invalidType" -> json))
    }
  }

  test("VectorDataType JSON with a non-positive or out-of-range dimension is rejected") {
    Seq("0", "-1", "16385", "2147483648").foreach { dimension =>
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          DataType.fromJson(s"""{"type":"vector","elementType":"float","dimension":$dimension}""")
        },
        condition = "INVALID_VECTOR_TYPE.DIMENSION",
        sqlState = "22023",
        parameters = Map("dimension" -> dimension, "maxDimension" -> "16384"))
    }
  }

  test("VectorDataType JSON with an unsupported coordinate type is rejected") {
    Seq(StringType, IntegerType, LongType).foreach { elementType =>
      val json = s"""{"type":"vector","elementType":"${elementType.typeName}","dimension":3}"""
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          DataType.fromJson(json)
        },
        condition = "INVALID_VECTOR_TYPE.COORDINATE_TYPE",
        sqlState = "22023",
        parameters = Map(
          "coordinateType" -> DataTypeErrors.toSQLType(elementType),
          "supportedTypes" -> supportedVectorTypes))
    }
  }

  test("VectorDataType accepts dimensions from 1 through 16384") {
    Seq(1, 16384).foreach { dimension =>
      val vector = VectorDataType(FloatType, dimension)
      assert(DataTypes.createVectorType(FloatType, dimension) === vector)
      assert(DataType.fromJson(vector.json) === vector)
    }
    Seq(Int.MinValue, -1, 0, 16385, Int.MaxValue).foreach { dimension =>
      val creators = Seq(
        () => VectorDataType(FloatType, dimension),
        () => DataTypes.createVectorType(FloatType, dimension))
      creators.foreach { create =>
        checkError(
          exception = intercept[SparkIllegalArgumentException] { create() },
          condition = "INVALID_VECTOR_TYPE.DIMENSION",
          sqlState = "22023",
          parameters = Map("dimension" -> dimension.toString, "maxDimension" -> "16384"))
      }
    }
  }

  test("VectorDataType rejects a missing coordinate type") {
    val creators = Seq(() => VectorDataType(null, 3), () => DataTypes.createVectorType(null, 3))
    creators.foreach { create =>
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          create()
        },
        condition = "INVALID_VECTOR_TYPE.COORDINATE_TYPE_MISSING",
        sqlState = "22023",
        parameters = Map.empty[String, String])
    }
  }

  test("VectorDataType coordinates are FLOAT or DOUBLE only") {
    assert(VectorDataType.SUPPORTED_ELEMENT_TYPES === Seq(FloatType, DoubleType))
    // Pins the rendered message parameter, which the other tests build with toSQLType.
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        VectorDataType(IntegerType, 3)
      },
      condition = "INVALID_VECTOR_TYPE.COORDINATE_TYPE",
      sqlState = "22023",
      parameters = Map(
        "coordinateType" -> "\"INT\"",
        "supportedTypes" -> "\"FLOAT\", \"DOUBLE\""))
  }

  test("VectorDataType and DataTypes.createVectorType reject an unsupported coordinate type") {
    Seq(
      IntegerType,
      LongType,
      StringType,
      BooleanType,
      ByteType,
      ShortType,
      DecimalType(10, 2),
      ArrayType(FloatType),
      VectorDataType(FloatType, 2)
    ).foreach { elementType =>
      val creators = Seq(
        () => VectorDataType(elementType, 3),
        () => DataTypes.createVectorType(elementType, 3))
      creators.foreach { create =>
        checkError(
          exception = intercept[SparkIllegalArgumentException] {
            create()
          },
          condition = "INVALID_VECTOR_TYPE.COORDINATE_TYPE",
          sqlState = "22023",
          parameters = Map(
            "coordinateType" -> DataTypeErrors.toSQLType(elementType),
            "supportedTypes" -> supportedVectorTypes))
      }
    }
  }

  test("singleton DataType equality after deserialization") {
    // Singleton DataTypes that use `case object` pattern matching (e.g., `case BinaryType =>`).
    // If a non-singleton instance is created (e.g., via Kryo deserialization which doesn't call
    // readResolve), the pattern match would fail without proper equals/hashCode overrides.
    val singletonTypes: Seq[(DataType, Class[_ <: DataType])] = Seq(
      (BinaryType, classOf[BinaryType]),
      (BooleanType, classOf[BooleanType]),
      (ByteType, classOf[ByteType]),
      (ShortType, classOf[ShortType]),
      (IntegerType, classOf[IntegerType]),
      (LongType, classOf[LongType]),
      (FloatType, classOf[FloatType]),
      (DoubleType, classOf[DoubleType]),
      (DateType, classOf[DateType]),
      (TimestampType, classOf[TimestampType]),
      (TimestampNTZType, classOf[TimestampNTZType]),
      (NullType, classOf[NullType]),
      (CalendarIntervalType, classOf[CalendarIntervalType]),
      (VariantType, classOf[VariantType])
    )

    singletonTypes.foreach { case (singleton, clazz) =>
      val ctor = clazz.getDeclaredConstructor()
      ctor.setAccessible(true)
      val nonSingleton = ctor.newInstance()
      assert(nonSingleton ne singleton,
        s"${clazz.getSimpleName}: reflection should create a distinct instance")

      assert(nonSingleton == singleton,
        s"${clazz.getSimpleName}: non-singleton == singleton should be true")
      assert(singleton == nonSingleton,
        s"${clazz.getSimpleName}: singleton == non-singleton should be true")
      assert(nonSingleton.hashCode == singleton.hashCode,
        s"${clazz.getSimpleName}: hashCode should be equal")

      assert(PhysicalDataType(nonSingleton) != UninitializedPhysicalType,
        s"${clazz.getSimpleName}: PhysicalDataType should recognize non-singleton instance")
    }
  }

  test("SPARK-58350: DecimalType with scale greater than precision throws " +
    "DECIMAL_SCALE_EXCEEDS_PRECISION") {
    checkError(
      exception = intercept[AnalysisException] {
        DecimalType(2, 3)
      },
      condition = "DECIMAL_SCALE_EXCEEDS_PRECISION",
      parameters = Map("scale" -> "3", "precision" -> "2"))
  }

  test("ANSI interval types reject invalid fields") {
    checkError(
      exception = intercept[AnalysisException](DayTimeIntervalType(4.toByte, 4.toByte)),
      condition = "INVALID_INTERVAL_TYPE_FIELDS.DAY_TIME_FIELD_ID",
      sqlState = "22023",
      parameters = Map(
        "field" -> "4",
        "supportedIds" -> "0 (day), 1 (hour), 2 (minute), 3 (second)"))
    checkError(
      exception = intercept[AnalysisException](YearMonthIntervalType(2.toByte, 2.toByte)),
      condition = "INVALID_INTERVAL_TYPE_FIELDS.YEAR_MONTH_FIELD_ID",
      sqlState = "22023",
      parameters = Map("field" -> "2", "supportedIds" -> "0 (year), 1 (month)"))
    checkError(
      exception = intercept[AnalysisException] {
        DayTimeIntervalType(DayTimeIntervalType.SECOND, DayTimeIntervalType.DAY)
      },
      condition = "INVALID_INTERVAL_TYPE_FIELDS.START_FIELD_AFTER_END_FIELD",
      sqlState = "22023",
      parameters = Map("startField" -> "SECOND", "endField" -> "DAY"))
    checkError(
      exception = intercept[AnalysisException] {
        YearMonthIntervalType(YearMonthIntervalType.MONTH, YearMonthIntervalType.YEAR)
      },
      condition = "INVALID_INTERVAL_TYPE_FIELDS.START_FIELD_AFTER_END_FIELD",
      sqlState = "22023",
      parameters = Map("startField" -> "MONTH", "endField" -> "YEAR"))
  }

  test("SPARK-62177: comparing OBJECT types that differ in nullability") {
    def obj(name: String, nullable: Boolean): DataType =
      SqlObjectType(Array(StructField(name, IntegerType, nullable)))
    Seq[DataType => DataType](
      identity, ArrayType(_), MapType(_, IntegerType), dt => SqlObjectType(Array(
        StructField("n", StructType(Array(StructField("s", dt))))))).foreach { wrap =>
      val (notNull, nullable) = (wrap(obj("a", nullable = false)), wrap(obj("a", nullable = true)))
      Seq(notNull -> nullable, nullable -> notNull).foreach { case (left, right) =>
        assert(DataTypeUtils.sameTypeAsNullable(left, right))
        assert(DataTypeUtils.equalsStructurallyAsNullable(left, right))
        // Assignments rely on these to compare the nullability.
        assert(!left.sameType(right))
        assert(!DataType.equalsIgnoreNullability(left, right))
      }
      // A function that expects a NOT NULL attribute does not get a nullable one.
      assert(nullable.acceptsType(notNull))
      assert(!notNull.acceptsType(nullable))
      val renamed = wrap(obj("b", nullable = true))
      assert(!DataTypeUtils.sameTypeAsNullable(nullable, renamed))
      assert(!DataTypeUtils.equalsStructurallyAsNullable(nullable, renamed))
    }

    // Only the names of the fields of a STRUCT that is not inside an OBJECT can differ.
    def struct(name: String): DataType =
      StructType(Array(StructField(name, obj("a", nullable = name == "x"))))
    def inObject(name: String): DataType = SqlObjectType(Array(StructField("n", struct(name))))
    Seq("true", "false").foreach { caseSensitive =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
        val same = DataTypeUtils.sameTypeAsNullable(struct("x"), struct("X"))
        assert(same === (caseSensitive == "false"))
        assert(!DataTypeUtils.sameTypeAsNullable(struct("x"), struct("y")))
        assert(DataTypeUtils.equalsStructurallyAsNullable(struct("x"), struct("y")))
        assert(!DataTypeUtils.sameTypeAsNullable(inObject("x"), inObject("X")))
        assert(!DataTypeUtils.equalsStructurallyAsNullable(inObject("x"), inObject("X")))
        assert(!DataTypeUtils.sameTypeAsNullable(obj("a", true), obj("A", true)))
      }
    }
  }

  test("SPARK-63484: take the field metadata of another type at any depth") {
    // Types that differ only in the field metadata, which is different for each field of a type.
    def types(source: String, a: String, nullable: Boolean): Seq[DataType] = {
      var count = 0
      def field(name: String, dataType: DataType): StructField = {
        count += 1
        StructField(name, dataType, nullable,
          new MetadataBuilder().putString("source", s"$source$count").build())
      }
      def obj: DataType = SqlObjectType(Array(field(a, IntegerType), field("b", StringType)))
      Seq(
        obj,
        ArrayType(obj, nullable),
        MapType(obj, obj, nullable),
        StructType(Array(field("s", obj), field("t", ArrayType(obj, nullable)))),
        SqlObjectType(Array(field("s", obj), field("m", MapType(obj, obj, nullable)))))
    }
    // The names and the nullability of `like` are not used.
    val like = types("like", "x", nullable = true)
    types("own", "a", nullable = false).zip(like).zip(types("like", "a", nullable = false))
      .foreach { case ((dataType, like), expected) =>
        assert(dataType !== expected)
        assert(DataTypeUtils.withFieldMetadataOf(dataType, like) === expected)
      }
  }
}
