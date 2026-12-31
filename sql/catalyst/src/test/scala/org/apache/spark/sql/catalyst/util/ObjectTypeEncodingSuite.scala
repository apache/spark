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

package org.apache.spark.sql.catalyst.util

import org.apache.spark.{SparkFunSuite, SparkThrowable}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.ObjectTypeEncoding.{decode, encode, OBJECTS_METADATA_KEY}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class ObjectTypeEncodingSuite extends SparkFunSuite with SQLHelper {

  private def comment(text: String): Metadata =
    new MetadataBuilder().putString("comment", text).build()

  private def schemaOf(ddl: String): StructType =
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true")(StructType.fromDDL(ddl))

  private def pathsOf(column: StructField): Seq[Seq[String]] =
    column.metadata.getMetadataArray(OBJECTS_METADATA_KEY).toSeq.map(_.getStringArray("path").toSeq)

  /** Checks that `schema` survives being stored as JSON, and returns the stored form. */
  private def checkRoundTrip(schema: StructType): StructType = {
    val stored = encode(schema)
    assert(!stored.existsRecursively(_.isInstanceOf[SqlObjectType]))
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      val read = DataType.fromJson(stored.json).asInstanceOf[StructType]
      assert(read === stored)
      assert(decode(read) === schema)
      assert(decode(schema) === schema)
    }
    stored
  }

  test("SPARK-63482: an OBJECT is stored as a STRUCT with a list of paths") {
    val stored = checkRoundTrip(
      schemaOf("c OBJECT<a INT, b ARRAY<OBJECT<x INT>>, d STRUCT<z: INT>>, i INT"))
    assert(stored("c").dataType ===
      schemaOf("c STRUCT<a: INT, b: ARRAY<STRUCT<x: INT>>, d: STRUCT<z: INT>>").head.dataType)
    assert(stored("c").metadata.json ===
      """{"__OBJECTS":[{"path":["c"]},{"path":["c","b","element"]}]}""")
    assert(stored("i") === StructField("i", IntegerType))
  }

  test("SPARK-63482: the path of an OBJECT at any depth") {
    Seq(
      "c OBJECT<>" -> Seq(Seq("c")),
      "c STRUCT<o: OBJECT<a INT>>" -> Seq(Seq("c", "o")),
      "c OBJECT<o OBJECT<p OBJECT<a INT>>>" -> Seq(Seq("c"), Seq("c", "o"), Seq("c", "o", "p")),
      "c ARRAY<ARRAY<OBJECT<a INT>>>" -> Seq(Seq("c", "element", "element")),
      "c MAP<OBJECT<a INT>, STRUCT<v: OBJECT<a INT>>>" ->
        Seq(Seq("c", "key"), Seq("c", "value", "v")),
      // Field names that look like a path, or like the segment of an ARRAY or MAP.
      "`c.d` OBJECT<`a.b` OBJECT<x INT>, a STRUCT<b: STRUCT<x: INT>>>" ->
        Seq(Seq("c.d"), Seq("c.d", "a.b")),
      "element STRUCT<element: ARRAY<OBJECT<key MAP<INT, OBJECT<value INT>>>>>" ->
        Seq(Seq("element", "element", "element"),
          Seq("element", "element", "element", "key", "value")),
      "c OBJECT<a STRUCT<x: INT>, A OBJECT<x INT>>" -> Seq(Seq("c"), Seq("c", "A")),
      "c STRUCT<`a``b`: OBJECT<x INT>, `a,b:c<d>`: OBJECT<`\"` INT>, ` `: OBJECT<x INT>>" ->
        Seq(Seq("c", "a`b"), Seq("c", "a,b:c<d>"), Seq("c", " "))
    ).foreach { case (ddl, paths) =>
      withClue(s"$ddl: ") {
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          assert(pathsOf(checkRoundTrip(schemaOf(ddl)).head) === paths)
        }
      }
    }
  }

  test("SPARK-63482: nullability and metadata are kept at every level") {
    val nested = SqlObjectType(Array(
      StructField("x", IntegerType, nullable = false, comment("x")),
      StructField("y", StringType, nullable = true)))
    val schema = StructType(Array(StructField(
      "c",
      SqlObjectType(Array(
        StructField("n", nested, nullable = false, comment("n")),
        StructField("l", ArrayType(nested, containsNull = false)),
        StructField("m", MapType(StringType, nested, valueContainsNull = false)))),
      nullable = false,
      comment("c"))))
    val stored = checkRoundTrip(schema).head
    assert(!stored.nullable && stored.metadata.getString("comment") === "c")
    val storedN = stored.dataType.asInstanceOf[StructType]("n")
    assert(!storedN.nullable && storedN.metadata === comment("n"))
  }

  test("SPARK-63482: a schema without OBJECT is stored as it is, without a marker") {
    val schema = schemaOf("a INT COMMENT 'x', s STRUCT<b: ARRAY<STRING>>, c CHAR(3)")
    assert(encode(schema) === schema)
    assert(decode(schema) === schema)
    // The marker follows from the type: one that a user copied from elsewhere is dropped.
    val marked = encode(schemaOf("c OBJECT<a INT>")).head
    assert(encode(StructType(Array(marked))) ===
      StructType(Array(marked.copy(metadata = Metadata.empty))))
    val other = schemaOf("c STRUCT<o: OBJECT<a INT>>").head
    assert(encode(StructType(Array(other.copy(metadata = marked.metadata)))) ===
      encode(StructType(Array(other))))
  }

  test("SPARK-63482: the type string of CHAR/VARCHAR columns has no OBJECT") {
    val udt = new ExampleObjectUDT
    val declared = schemaOf(
      "c OBJECT<`a.b` CHAR(3), l ARRAY<OBJECT<v VARCHAR(4), s STRUCT<`object<`: INT>>>>, " +
        "d CHAR(2)")
      .add("u", SqlObjectType(Array(StructField("v", VarcharType(5)), StructField("u", udt))))
      .add("w", StructType(Array(StructField("v", VarcharType(5)), StructField("u", udt))))
    Seq(true, false).foreach { firstClassTypes =>
      val schema = CharVarcharUtils.charVarcharSchema(declared, firstClassTypes)
      val stored = checkRoundTrip(schema)
      assert(CharVarcharUtils.getRawTypeString(stored("c").metadata).contains(
        "struct<a.b:char(3),l:array<struct<v:varchar(4),s:struct<object<:int>>>>"))
      stored.foreach { column =>
        val typeString = CharVarcharUtils.getRawTypeString(column.metadata).get
        assert(!typeString.replace("object<:", "").contains("object"))
        // Spark versions without the OBJECT type restore the declared types from the STRUCT.
        withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
          val expected = declared(column.name).dataType.transformRecursively {
            case u: ExampleObjectUDT => u.sqlType
          }
          assert(CharVarcharUtils.getRawType(column.dataType, column.metadata).contains(
            DataTypeUtils.objectsAsStructs(expected)))
        }
      }
      Seq("true", "false").foreach { enabled =>
        withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> enabled) {
          assert(CharVarcharUtils.getRawSchema(decode(stored)).map(_.dataType) ===
            declared.map(_.dataType))
        }
      }
    }
  }

  test("SPARK-63482: the type string of a nested field is converted as well") {
    // named_struct keeps the metadata of a column in its field.
    val column = CharVarcharUtils.charVarcharField(
      schemaOf("o OBJECT<a CHAR(3)>").head, firstClassTypes = false)
    val schema = new StructType().add("s", new StructType().add(column))
    val stored = checkRoundTrip(schema)
    val field = stored("s").dataType.asInstanceOf[StructType]("o")
    assert(CharVarcharUtils.getRawTypeString(field.metadata).contains("struct<a:char(3)>"))
  }

  test("SPARK-63482: the marker works with collations") {
    val stored = checkRoundTrip(schemaOf(
      "c OBJECT<s STRING COLLATE UNICODE, l ARRAY<OBJECT<t STRING COLLATE UTF8_LCASE>>>"))
    assert(pathsOf(stored.head) === Seq(Seq("c"), Seq("c", "l", "element")))
  }

  test("SPARK-63482: the stored schema defines everything except which STRUCTs are OBJECTs") {
    val marker = encode(schemaOf("c OBJECT<a INT, n OBJECT<x INT>>")).head.metadata
    val changed =
      schemaOf("c STRUCT<new: STRUCT<y: INT>, n: STRUCT<x: BIGINT NOT NULL COMMENT 'q'>>")
    val stored = StructType(Array(changed.head.copy(metadata = marker)))
    assert(decode(stored) ===
      schemaOf("c OBJECT<new STRUCT<y: INT>, n OBJECT<x BIGINT NOT NULL COMMENT 'q'>>"))
  }

  test("SPARK-63482: the column can have another name than in the paths") {
    // Spark versions without the OBJECT type keep the metadata in SELECT c AS d and SELECT C.
    val column = encode(schemaOf("c OBJECT<a INT, l ARRAY<OBJECT<x INT>>>")).head
    Seq("d", "C").foreach { name =>
      assert(decode(StructType(Array(column.copy(name = name)))) ===
        schemaOf(s"$name OBJECT<a INT, l ARRAY<OBJECT<x INT>>>"))
    }
  }

  private def checkInvalid(
      ddl: String,
      metadata: String,
      condition: String,
      parameters: Map[String, String]): Unit = {
    val column = schemaOf(ddl).head
    val stored = StructType(Array(
      StructField("i", IntegerType), column.copy(metadata = Metadata.fromJson(metadata))))
    checkError(
      exception = intercept[AnalysisException](decode(stored)),
      condition = s"INVALID_OBJECT_TYPE_METADATA.$condition",
      parameters = parameters ++ Map("columnName" -> "`c`", "metadataKey" -> "__OBJECTS"))
  }

  test("SPARK-63482: a path that does not resolve is an error") {
    Seq(
      ("c STRUCT<a: INT>", Seq("c", "A"), "`c`.`A`"),
      ("c STRUCT<a: STRUCT<x: INT>>", Seq("c", "b"), "`c`.`b`"),
      ("c STRUCT<a: STRUCT<x: INT>>", Seq("c", "a", "y", "z"), "`c`.`a`.`y`.`z`"),
      ("c STRUCT<a: STRUCT<x: INT>>", Seq("c", "a", "x", "z"), "`c`.`a`.`x`.`z`"),
      ("c ARRAY<STRUCT<a: INT>>", Seq("c", "a"), "`c`.`a`"),
      ("c MAP<INT, STRUCT<a: INT>>", Seq("c", "element"), "`c`.`element`")
    ).foreach { case (ddl, path, quoted) =>
      withClue(s"$ddl, $quoted: ") {
        checkInvalid(
          ddl,
          s"""{"__OBJECTS":[{"path":[${path.map(p => s""""$p"""").mkString(",")}]}]}""",
          "UNRESOLVED_PATH",
          Map("path" -> quoted, "dataType" -> s""""${schemaOf(ddl).head.dataType.sql}""""))
      }
    }
  }

  test("SPARK-63482: a path to a STRUCT with a repeated field name is ambiguous") {
    val struct = new StructType()
      .add("a", new StructType().add("x", IntegerType))
      .add("a", new StructType().add("x", IntegerType))
    val metadata = Metadata.fromJson("""{"__OBJECTS":[{"path":["c","a"]}]}""")
    checkError(
      exception = intercept[AnalysisException](
        decode(StructType(Array(StructField("c", struct, nullable = true, metadata))))),
      condition = "INVALID_OBJECT_TYPE_METADATA.UNRESOLVED_PATH",
      parameters = Map(
        "columnName" -> "`c`",
        "metadataKey" -> "__OBJECTS",
        "path" -> "`c`.`a`",
        "dataType" -> s""""${struct.sql}""""))
  }

  test("SPARK-63482: a path that does not lead to a STRUCT is an error") {
    Seq(
      ("c INT", """["c"]""", "`c`", "INT"),
      ("c ARRAY<STRUCT<a: INT>>", """["c"]""", "`c`", "ARRAY<STRUCT<a: INT>>"),
      ("c STRUCT<m: MAP<INT, STRING>>", """["c","m","value"]""", "`c`.`m`.`value`", "STRING")
    ).foreach { case (ddl, path, quoted, dataType) =>
      withClue(s"$ddl, $quoted: ") {
        checkInvalid(
          ddl,
          s"""{"__OBJECTS":[{"path":$path}]}""",
          "NOT_A_STRUCT",
          Map("path" -> quoted, "dataType" -> s""""$dataType""""))
      }
    }
  }

  test("SPARK-63482: a marker that is not a list of paths is an error") {
    Seq(
      "\"c\"",
      "[]",
      "[\"c\"]",
      "[{\"path\":[]}]",
      "[{\"path\":[1]}]",
      "[{\"path\":\"c\"}]",
      "[{\"path\":[\"c\"]},{\"other\":[\"c\"]}]"
    ).foreach { marker =>
      withClue(s"$marker: ") {
        checkInvalid(
          "c STRUCT<a: INT>", s"""{"__OBJECTS":$marker}""", "INVALID_VALUE", Map("value" -> marker))
      }
    }
  }

  test("SPARK-63482: attribute names that an OBJECT does not allow are an error") {
    val struct = new StructType().add("a", IntegerType).add("a", IntegerType)
    val metadata = encode(schemaOf("c OBJECT<a INT>")).head.metadata
    val e = intercept[AnalysisException] {
      decode(StructType(Array(StructField("c", struct, nullable = true, metadata))))
    }
    assert(e.asInstanceOf[SparkThrowable].getCondition === "OBJECT_DUPLICATE_ATTRIBUTE")
  }

  test("SPARK-63482: an OBJECT in a field with a repeated name cannot be stored") {
    val obj = SqlObjectType(Array(StructField("x", IntegerType)))
    Seq[DataType](obj, IntegerType).foreach { other =>
      val struct = new StructType().add("a", obj).add("a", other)
      checkError(
        exception = intercept[AnalysisException](encode(new StructType().add("c", struct))),
        condition = "COLUMN_ALREADY_EXISTS",
        parameters = Map("columnName" -> "`a`"))
    }
    val unrelated = new StructType().add("a", IntegerType).add("a", IntegerType).add("o", obj)
    checkRoundTrip(new StructType().add("c", unrelated))
  }

  test("SPARK-63482: the type decides if the type string is out of date") {
    // After ALTER TABLE changes a nested field, a V2 catalog has the new type with the old string.
    def column(ddl: String, typeString: String): StructType = {
      StructType(schemaOf(ddl).map(_.copy(metadata = new MetadataBuilder()
        .putString("__CHAR_VARCHAR_TYPE_STRING", typeString).build())))
    }
    def typeStringOf(schema: StructType): Option[String] =
      CharVarcharUtils.getRawTypeString(schema.head.metadata)

    val before = "object<a:char(3),b:int>"
    Seq(
      "c OBJECT<a CHAR(3), b BIGINT>" -> Some("object<a:char(3),b:bigint>"),
      "c OBJECT<a CHAR(3), b INT, n INT>" -> Some("object<a:char(3),b:int,n:int>"),
      "c OBJECT<a2 CHAR(3), b INT>" -> Some("object<a2:char(3),b:int>"),
      "c OBJECT<a CHAR(3)>" -> Some("object<a:char(3)>"),
      "c OBJECT<b INT>" -> None,
      "c OBJECT<b INT, s STRING>" -> None,
      "c STRUCT<a: CHAR(3), b: BIGINT>" -> Some("struct<a:char(3),b:bigint>")
    ).foreach { case (ddl, expected) =>
      withClue(s"$ddl: ") {
        val stored = encode(column(ddl, before))
        assert(typeStringOf(stored) === expected.map(_.replace("object<", "struct<")))
        assert(typeStringOf(decode(stored)) === expected)
        // The same change by a Spark version without the OBJECT type.
        val changed = StructType(stored.map { c =>
          c.copy(metadata = new MetadataBuilder().withMetadata(c.metadata)
            .putString("__CHAR_VARCHAR_TYPE_STRING", before.replace("object<", "struct<"))
            .build())
        })
        if (ddl.startsWith("c OBJECT")) {
          assert(decode(changed) ===
            StructType(schemaOf(ddl).map(_.copy(metadata = decode(stored).head.metadata))))
          assert(typeStringOf(decode(changed)) === expected)
        }
      }
    }
  }
}
