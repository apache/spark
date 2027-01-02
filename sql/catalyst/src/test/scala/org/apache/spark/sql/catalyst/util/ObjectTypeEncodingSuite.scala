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
import org.apache.spark.sql.catalyst.util.ObjectTypeEncoding.{decode, encode, hasMarkers, removeMarkers, restoreTypes, OBJECTS_METADATA_KEY}
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, TableChange}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class ObjectTypeEncodingSuite extends SparkFunSuite with SQLHelper {

  private def comment(text: String): Metadata =
    new MetadataBuilder().putString("comment", text).build()

  private def schemaOf(ddl: String): StructType =
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true")(StructType.fromDDL(ddl))

  /** The markers in `field`: the names that lead to each field with a marker, and its paths. */
  private def markersOf(
      field: StructField,
      parent: Seq[String] = Nil): Seq[(Seq[String], Seq[String])] = {
    val name = parent :+ field.name
    def nested(dataType: DataType): Seq[(Seq[String], Seq[String])] = dataType match {
      case StructType(fields) => fields.toSeq.flatMap(markersOf(_, name))
      case ArrayType(elementType, _) => nested(elementType)
      case MapType(keyType, valueType, _) => nested(keyType) ++ nested(valueType)
      case _ => Nil
    }
    val own = if (field.metadata.contains(OBJECTS_METADATA_KEY)) {
      Seq(name -> field.metadata.getStringArray(OBJECTS_METADATA_KEY).toSeq)
    } else {
      Nil
    }
    own ++ nested(field.dataType)
  }

  private def withoutMetadata(dataType: DataType): DataType = dataType.transformRecursively {
    case StructType(fields) =>
      StructType(fields.map(f =>
        f.copy(dataType = withoutMetadata(f.dataType), metadata = Metadata.empty)))
  }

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

  test("SPARK-63482: an OBJECT is stored as a STRUCT with a marker") {
    val stored = checkRoundTrip(
      schemaOf("c OBJECT<a INT, b ARRAY<OBJECT<x INT>>, d STRUCT<z: INT>>, i INT"))
    assert(withoutMetadata(stored("c").dataType) ===
      schemaOf("c STRUCT<a: INT, b: ARRAY<STRUCT<x: INT>>, d: STRUCT<z: INT>>").head.dataType)
    assert(stored("c").metadata.json === """{"__OBJECTS":[""]}""")
    val fields = stored("c").dataType.asInstanceOf[StructType]
    assert(fields("a").metadata === Metadata.empty)
    assert(fields("b").metadata.json === """{"__OBJECTS":["element"]}""")
    assert(fields("d").metadata === Metadata.empty)
    assert(stored("i") === StructField("i", IntegerType))
  }

  test("SPARK-63483: fields without an OBJECT are not copied") {
    val plain = CharVarcharUtils.replaceCharVarcharWithStringInSchema(schemaOf(
      "i INT COMMENT 'x', s STRUCT<a: INT, b: ARRAY<STRUCT<c: CHAR(3)>>>, " +
        "m MAP<STRING, STRUCT<v: VARCHAR(3)>>, c CHAR(3)"))
    assert(plain("c").metadata !== Metadata.empty)
    Seq[StructType => StructType](decode(_), encode, removeMarkers).foreach { convert =>
      assert(convert(plain) eq plain)
    }

    val schema = StructType(plain ++ CharVarcharUtils.replaceCharVarcharWithStringInSchema(
      schemaOf("o OBJECT<a INT>, l ARRAY<OBJECT<a INT>>, oc OBJECT<c CHAR(3)>")))
    val stored = checkRoundTrip(schema)
    val restored = decode(stored)
    plain.foreach { field =>
      assert(stored(field.name) eq field)
      assert(restored(field.name) eq field)
    }
  }

  test("SPARK-63482: the path of an OBJECT at any depth") {
    Seq(
      "c OBJECT<>" -> Seq(Seq("c") -> Seq("")),
      "c STRUCT<o: OBJECT<a INT>>" -> Seq(Seq("c", "o") -> Seq("")),
      "c OBJECT<o OBJECT<p OBJECT<a INT>>>" ->
        Seq(Seq("c") -> Seq(""), Seq("c", "o") -> Seq(""), Seq("c", "o", "p") -> Seq("")),
      "c ARRAY<ARRAY<OBJECT<a INT>>>" -> Seq(Seq("c") -> Seq("element.element")),
      "c MAP<OBJECT<a INT>, STRUCT<v: OBJECT<a INT>>>" ->
        Seq(Seq("c") -> Seq("key"), Seq("c", "v") -> Seq("")),
      "c MAP<OBJECT<a INT>, ARRAY<OBJECT<a INT>>>" -> Seq(Seq("c") -> Seq("key", "value.element")),
      // Field names that look like a path.
      "`c.d` OBJECT<`a.b` OBJECT<x INT>, a STRUCT<b: STRUCT<x: INT>>>" ->
        Seq(Seq("c.d") -> Seq(""), Seq("c.d", "a.b") -> Seq("")),
      "element STRUCT<element: ARRAY<OBJECT<key MAP<INT, OBJECT<value INT>>>>>" ->
        Seq(Seq("element", "element") -> Seq("element"),
          Seq("element", "element", "key") -> Seq("value")),
      "c OBJECT<a STRUCT<x: INT>, A OBJECT<x INT>>" ->
        Seq(Seq("c") -> Seq(""), Seq("c", "A") -> Seq(""))
    ).foreach { case (ddl, markers) =>
      withClue(s"$ddl: ") {
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          assert(markersOf(checkRoundTrip(schemaOf(ddl)).head) === markers)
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
    assert(!storedN.nullable)
    assert(storedN.metadata.json === """{"__OBJECTS":[""],"comment":"n"}""")
  }

  test("SPARK-63482: a schema without OBJECT is stored as it is, without a marker") {
    val schema = schemaOf("a INT COMMENT 'x', s STRUCT<b: ARRAY<STRING>>, c CHAR(3)")
    assert(encode(schema) === schema)
    assert(decode(schema) === schema)
    // The marker follows from the type: one that a user copied from elsewhere is dropped.
    val marked = encode(schemaOf("c OBJECT<a INT>")).head
    assert(encode(StructType(Array(marked))) ===
      StructType(Array(marked.copy(metadata = Metadata.empty))))
    val other = schemaOf("c STRUCT<o: OBJECT<a INT>, s: STRUCT<a: INT>>").head
    assert(encode(StructType(Array(other.copy(metadata = marked.metadata)))) ===
      encode(StructType(Array(other))))
    val markedFields = StructType(other.dataType.asInstanceOf[StructType]
      .map(_.copy(metadata = Metadata.fromJson("""{"__OBJECTS":["key"]}"""))))
    assert(encode(StructType(Array(other.copy(dataType = markedFields)))) ===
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
          assert(CharVarcharUtils.getRawType(column.dataType, column.metadata)
            .map(withoutMetadata).contains(DataTypeUtils.objectsAsStructs(expected)))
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

    // The same at any depth, for a field whose CHAR is only in the type string.
    val fields = this.column("o OBJECT<a STRING>", "object<a:char(3)>")
    def storedField(dataType: DataType)(find: DataType => DataType): StructField =
      find(checkRoundTrip(new StructType().add("c", dataType)).head.dataType)
        .asInstanceOf[StructType]("o")
    Seq(
      storedField(ArrayType(fields))(_.asInstanceOf[ArrayType].elementType),
      storedField(MapType(IntegerType, fields))(_.asInstanceOf[MapType].valueType),
      storedField(MapType(fields, IntegerType))(_.asInstanceOf[MapType].keyType),
      storedField(SqlObjectType(fields.fields))(identity)
    ).foreach { f =>
      assert(f.dataType === schemaOf("o STRUCT<a: STRING>").head.dataType)
      assert(CharVarcharUtils.getRawTypeString(f.metadata).contains("struct<a:char(3)>"))
    }
  }

  test("SPARK-63482: the marker works with collations") {
    val stored = checkRoundTrip(schemaOf(
      "c OBJECT<s STRING COLLATE UNICODE, l ARRAY<OBJECT<t STRING COLLATE UTF8_LCASE>>>"))
    assert(markersOf(stored.head) === Seq(Seq("c") -> Seq(""), Seq("c", "l") -> Seq("element")))
  }

  test("SPARK-63482: the stored schema defines everything except which STRUCTs are OBJECTs") {
    val marker = encode(schemaOf("c OBJECT<a INT>")).head.metadata
    val changed = schemaOf("c STRUCT<new: STRUCT<y: INT>, x: BIGINT NOT NULL COMMENT 'q'>")
    val stored = StructType(Array(changed.head.copy(metadata = marker)))
    assert(decode(stored) ===
      schemaOf("c OBJECT<new STRUCT<y: INT>, x BIGINT NOT NULL COMMENT 'q'>"))
  }

  test("SPARK-63482: a Spark version without the OBJECT type changes the fields of an OBJECT") {
    def update(name: String*)(newName: String): TableChange =
      TableChange.renameColumn(name.toArray, newName)
    def delete(name: String*): TableChange = TableChange.deleteColumn(name.toArray, false)
    def add(name: String*)(ddl: String): TableChange =
      TableChange.addColumn(name.toArray, schemaOf(s"c $ddl").head.dataType)
    val table = "c OBJECT<a OBJECT<x INT>, s STRUCT<y: INT>, l ARRAY<OBJECT<z OBJECT<i INT>>>>"
    val list = "l ARRAY<OBJECT<z OBJECT<i INT>>>"
    Seq(
      Seq(update("c", "a")("b")) -> s"c OBJECT<b OBJECT<x INT>, s STRUCT<y: INT>, $list>",
      Seq(delete("c", "a")) -> s"c OBJECT<s STRUCT<y: INT>, $list>",
      Seq(delete("c", "a"), add("c", "a")("STRUCT<z: INT>")) ->
        s"c OBJECT<s STRUCT<y: INT>, $list, a STRUCT<z: INT>>",
      // Two fields get the name of the other one.
      Seq(update("c", "a")("t"), update("c", "s")("a"), update("c", "t")("s")) ->
        s"c OBJECT<s OBJECT<x INT>, a STRUCT<y: INT>, $list>",
      Seq(update("c", "l", "element", "z")("q"), update("c", "l")("k"), update("c")("d")) ->
        ("d OBJECT<a OBJECT<x INT>, s STRUCT<y: INT>, k ARRAY<OBJECT<q OBJECT<i INT>>>>"),
      Seq(delete("c"), add("c")("STRUCT<a: INT>")) -> "c STRUCT<a: INT>"
    ).foreach { case (changes, expected) =>
      withClue(s"$expected: ") {
        val stored = encode(schemaOf(s"id INT, $table"))
        val changed = CatalogV2Util.applySchemaChanges(
          stored, changes, tableProvider = None, statementType = "ALTER TABLE")
        assert(decode(changed) === schemaOf(s"id INT, $expected"))
      }
    }
  }

  test("SPARK-63482: the marker is copied to an alias") {
    // Spark versions without the OBJECT type keep the metadata in SELECT c AS d and SELECT c.l.
    val column = encode(schemaOf("c OBJECT<a INT, l ARRAY<OBJECT<x INT>>>")).head
    assert(decode(StructType(Array(column.copy(name = "d")))) ===
      schemaOf("d OBJECT<a INT, l ARRAY<OBJECT<x INT>>>"))
    assert(decode(StructType(Array(column.dataType.asInstanceOf[StructType]("l")))) ===
      schemaOf("l ARRAY<OBJECT<x INT>>"))
  }

  /** Checks the error for `marker` in the metadata of `c`, or of the field `f` in it. */
  private def checkInvalid(
      ddl: String,
      marker: String,
      condition: String,
      parameters: Map[String, String],
      columnName: String = "`c`"): Unit = {
    val metadata = Metadata.fromJson(s"""{"__OBJECTS":$marker}""")
    val column = schemaOf(ddl).head
    val marked = if (ddl.contains("<f:")) {
      column.copy(dataType = column.dataType.transformRecursively {
        case StructType(Array(f)) if f.name == "f" => StructType(Array(f.copy(metadata = metadata)))
      })
    } else {
      column.copy(metadata = metadata)
    }
    checkError(
      exception = intercept[AnalysisException](
        decode(StructType(Array(StructField("i", IntegerType), marked)))),
      condition = s"INVALID_OBJECT_TYPE_METADATA.$condition",
      parameters = parameters ++ Map("columnName" -> columnName, "metadataKey" -> "__OBJECTS"))
  }

  test("SPARK-63482: a path that does not resolve is an error") {
    Seq(
      ("c STRUCT<a: INT>", "a"),
      ("c STRUCT<a: INT>", "element"),
      ("c INT", "element"),
      ("c ARRAY<STRUCT<a: INT>>", "value"),
      ("c ARRAY<STRUCT<a: INT>>", "Element"),
      ("c ARRAY<STRUCT<a: INT>>", "element."),
      ("c ARRAY<STRUCT<a: INT>>", ".element"),
      ("c ARRAY<STRUCT<element: STRUCT<a: INT>>>", "element.element"),
      ("c MAP<INT, STRUCT<a: INT>>", "element")
    ).foreach { case (ddl, path) =>
      withClue(s"$ddl, $path: ") {
        checkInvalid(ddl, s"""["$path"]""", "UNRESOLVED_PATH",
          Map("path" -> s""""$path"""", "dataType" -> s""""${schemaOf(ddl).head.dataType.sql}""""))
      }
    }
    // Only one of the paths is wrong.
    checkInvalid("c MAP<STRUCT<a: INT>, STRUCT<a: INT>>", """["key","value","element"]""",
      "UNRESOLVED_PATH",
      Map(
        "path" -> "\"element\"",
        "dataType" -> "\"MAP<STRUCT<a: INT>, STRUCT<a: INT>>\""))
    // The error has the name of a nested field.
    checkInvalid("c ARRAY<STRUCT<f: STRUCT<a: INT>>>", """["key"]""", "UNRESOLVED_PATH",
      Map("path" -> "\"key\"", "dataType" -> "\"STRUCT<a: INT>\""),
      columnName = "`c`.`element`.`f`")
  }

  test("SPARK-63482: a path that does not lead to a STRUCT is an error") {
    Seq(
      ("c INT", "", "`c`", "INT"),
      ("c ARRAY<STRUCT<a: INT>>", "", "`c`", "ARRAY<STRUCT<a: INT>>"),
      ("c MAP<INT, STRING>", "value", "`c`.`value`", "STRING"),
      ("c STRUCT<f: MAP<INT, STRING>>", "key", "`c`.`f`.`key`", "INT")
    ).foreach { case (ddl, path, name, dataType) =>
      withClue(s"$ddl, $path: ") {
        checkInvalid(ddl, s"""["$path"]""", "NOT_A_STRUCT",
          Map("path" -> s""""$path"""", "dataType" -> s""""$dataType""""), columnName = name)
      }
    }
  }

  test("SPARK-63482: a marker that is not a list of paths is an error") {
    Seq(
      "\"\"",
      "[]",
      "[1]",
      "[true]",
      "[{\"path\":[\"c\"]}]",
      "{\"path\":\"\"}"
    ).foreach { marker =>
      withClue(s"$marker: ") {
        checkInvalid("c STRUCT<a: INT>", marker, "INVALID_VALUE", Map("value" -> marker))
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

  test("SPARK-63482: fields of a STRUCT with the same name") {
    val obj = SqlObjectType(Array(StructField("x", IntegerType)))
    Seq[DataType](obj, IntegerType, new StructType().add("x", IntegerType)).foreach { other =>
      checkRoundTrip(new StructType().add("c", new StructType().add("a", obj).add("a", other)))
      checkRoundTrip(new StructType().add("c", new StructType().add("a", other).add("a", obj)))
    }
  }

  private def column(ddl: String, typeString: String): StructType = {
    StructType(schemaOf(ddl).map(_.copy(metadata = new MetadataBuilder()
      .putString("__CHAR_VARCHAR_TYPE_STRING", typeString).build())))
  }

  private def typeStringOf(schema: StructType): Option[String] =
    CharVarcharUtils.getRawTypeString(schema.head.metadata)

  test("SPARK-63482: the type decides if the type string is out of date") {
    // After ALTER TABLE changes a nested field, a V2 catalog has the new type with the old string.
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

  test("SPARK-63482: a change of only a CHAR or VARCHAR makes the type string out of date") {
    Seq(
      ("c OBJECT<a VARCHAR(10), b INT>", "object<a:varchar(5),b:int>",
        "object<a:varchar(10),b:int>"),
      ("c OBJECT<a VARCHAR(5), b INT>", "object<a:char(3),b:int>", "object<a:varchar(5),b:int>"),
      ("c OBJECT<a CHAR(3), b STRING>", "object<a:char(3),b:int>", "object<a:char(3),b:string>"),
      ("c STRUCT<a: VARCHAR(9), o: OBJECT<b INT>>", "struct<a:string,o:object<b:int>>",
        "struct<a:varchar(9),o:object<b:int>>"),
      // The collation of a STRING changed.
      ("c OBJECT<a CHAR(3), s STRING COLLATE UNICODE_CI>", "object<a:char(3),s:string>",
        "object<a:char(3),s:string collate UNICODE_CI>"),
      ("c OBJECT<a STRING COLLATE UNICODE, b CHAR(2)>", "object<a:char(3),b:char(2)>",
        "object<a:string collate UNICODE,b:char(2)>"),
      ("c OBJECT<a STRING COLLATE UNICODE>", "object<a:char(3) collate UNICODE>",
        "object<a:char(3) collate UNICODE>")
    ).foreach { case (ddl, before, expected) =>
      withClue(s"$ddl: ") {
        val stored = encode(column(ddl, before))
        assert(typeStringOf(stored) === Some(expected.replace("object<", "struct<")))
        assert(typeStringOf(decode(stored)) === Some(expected))
        // The same change by a Spark version without the OBJECT type.
        val changed = StructType(stored.map(c => c.copy(metadata = new MetadataBuilder()
          .withMetadata(c.metadata)
          .putString("__CHAR_VARCHAR_TYPE_STRING", before.replace("object<", "struct<"))
          .build())))
        assert(typeStringOf(decode(changed)) === Some(expected))
      }
    }
  }

  test("SPARK-63482: declarations that only the type string has are kept") {
    // Readers replace CHAR and VARCHAR with STRING and keep the types in the type string.
    val read = CharVarcharUtils.charVarcharSchema(
      schemaOf("c STRUCT<a: CHAR(3), o: OBJECT<b CHAR(5)>>"), firstClassTypes = false)
    assert(typeStringOf(checkRoundTrip(read)) === Some("struct<a:char(3),o:struct<b:char(5)>>"))

    Seq(
      ("c STRUCT<a: STRING, o: OBJECT<b INT>, n: INT>", "struct<a:char(3),o:object<b:int>>",
        Some("struct<a:char(3),o:object<b:int>,n:int>")),
      // The CHAR in the type is up to date, and the other one is only in the type string.
      ("c STRUCT<a: STRING, o: OBJECT<b CHAR(5)>>", "struct<a:char(3),o:object<b:char(5)>>",
        Some("struct<a:char(3),o:object<b:char(5)>>")),
      ("c STRUCT<a: STRING, o: OBJECT<b CHAR(7)>, n: INT>", "struct<a:char(3),o:object<b:char(5)>>",
        Some("struct<a:char(3),o:object<b:char(7)>,n:int>")),
      ("c OBJECT<n INT, l ARRAY<OBJECT<a STRING>>, m MAP<STRING, STRING>>",
        "object<l:array<object<a:char(3)>>,m:map<varchar(4),char(5)>>",
        Some("object<n:int,l:array<object<a:char(3)>>,m:map<varchar(4),char(5)>>")),
      // It is not clear which of the declarations belongs to the field.
      ("c STRUCT<a: STRING, o: OBJECT<b INT>, n: INT>", "struct<a:char(3),a:int,o:object<b:int>>",
        None),
      // The field or its STRING is gone.
      ("c OBJECT<x STRING, b INT>", "object<a:char(3),b:int>", None),
      ("c OBJECT<a INT, b INT>", "object<a:char(3),b:int>", None),
      ("c OBJECT<a STRING COLLATE UNICODE, n STRING>", "object<a:char(3)>", None)
    ).foreach { case (ddl, before, expected) =>
      withClue(s"$ddl: ") {
        val stored = encode(column(ddl, before))
        assert(typeStringOf(stored) === expected.map(_.replace("object<", "struct<")))
        assert(typeStringOf(decode(stored)) === expected)
      }
    }
  }

  test("SPARK-63482: an outdated type string that cannot be parsed is not changed") {
    Seq(
      // This cannot be parsed without the type that it was written for.
      ("c OBJECT<`a b` STRING, n INT>", "object<a b:char(3)>"),
      // The parser rejects this type while it is disabled.
      ("c OBJECT<a STRING>", "object<a:char(3),t:timestamp_ntz(9)>")
    ).foreach { case (ddl, before) =>
      withClue(s"$ddl: ") {
        withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
          def checkNotRestored(schema: StructType, typeString: String): Unit = {
            assert(typeStringOf(schema) === Some(typeString))
            // The same error as for a STRUCT. The declared length is not lost silently.
            intercept[SparkThrowable](
              CharVarcharUtils.getRawType(schema.head.dataType, schema.head.metadata))
          }
          val stored = encode(column(ddl, before))
          checkNotRestored(stored, before)
          checkNotRestored(decode(stored), before)
          // A Spark version without the OBJECT type made the change.
          val changed = before.replace("object<", "struct<")
          val decoded = decode(StructType(stored.map(c => c.copy(metadata = new MetadataBuilder()
            .withMetadata(c.metadata).putString("__CHAR_VARCHAR_TYPE_STRING", changed).build()))))
          assert(decoded.head.dataType === schemaOf(ddl).head.dataType)
          checkNotRestored(decoded, changed)
        }
      }
    }
  }

  test("SPARK-63482: a Spark version without the OBJECT type changes a nested field") {
    val stored = encode(CharVarcharUtils.charVarcharSchema(
      schemaOf("c OBJECT<a CHAR(3), b INT>"), firstClassTypes = true))
    // Such a version has STRING instead of CHAR in the STRUCT.
    val read = CharVarcharUtils.charVarcharSchema(stored, firstClassTypes = false)
    assert(read.head.dataType === schemaOf("c STRUCT<a: STRING, b: INT>").head.dataType)
    val changed = CatalogV2Util.applySchemaChanges(
      read,
      Seq(TableChange.updateColumnType(Array("c", "b"), LongType)),
      tableProvider = None,
      statementType = "ALTER TABLE")
    val decoded = decode(changed)
    assert(decoded.head.dataType === schemaOf("c OBJECT<a STRING, b BIGINT>").head.dataType)
    assert(typeStringOf(decoded) === Some("object<a:char(3),b:bigint>"))
  }

  test("SPARK-63482: the type string of a column without OBJECT is not changed") {
    // Reading a STRUCT column accepts such a string.
    val schema = column("c STRUCT<a: STRING, b: BIGINT>", "struct<a:char(3),b:int>")
    assert(encode(schema) === schema)
    assert(decode(schema) === schema)
  }

  test("SPARK-63486: restore the OBJECT types of a pruned or reordered schema") {
    val schema = schemaOf(
      "o OBJECT<a INT, n ARRAY<OBJECT<x INT, y INT>>>, s STRUCT<o: OBJECT<b INT>, c: INT>, " +
        "m MAP<OBJECT<k INT>, OBJECT<v INT>>, i INT")
    val stored = encode(schema)
    assert(hasMarkers(stored))
    assert(!hasMarkers(schema))
    assert(!hasMarkers(IntegerType))
    assert(hasMarkers(MapType(StringType, ArrayType(stored))))
    assert(restoreTypes(stored, schema) === schema)
    assert(restoreTypes(schema, schema) === schema)
    // Without the metadata too, as a connector can build the read schema itself.
    assert(restoreTypes(DataTypeUtils.objectsAsStructs(schema), schema) === schema)

    val pruned = schemaOf("i INT, s STRUCT<o: OBJECT<b INT>>, o OBJECT<n ARRAY<OBJECT<y INT>>>")
    assert(restoreTypes(DataTypeUtils.objectsAsStructs(pruned), schema) === pruned)
    assert(restoreTypes(encode(pruned), schema) === pruned)

    // A connector can report everything as nullable. Only an OBJECT needs the nullability of the
    // table.
    val notNull = schemaOf(
      "o OBJECT<a INT NOT NULL, s STRUCT<b: INT NOT NULL>, c INT>, s STRUCT<d: INT NOT NULL>")
    val nullable = DataTypeUtils.objectsAsStructs(notNull).asNullable
    assert(restoreTypes(nullable, notNull, likeNullability = true) === schemaOf(
      "o OBJECT<a INT NOT NULL, s STRUCT<b: INT NOT NULL>, c INT>, s STRUCT<d: INT>"))
    assert(restoreTypes(nullable, notNull) ===
      schemaOf("o OBJECT<a INT, s STRUCT<b: INT>, c INT>, s STRUCT<d: INT>"))

    def collections(hasNull: Boolean): StructType = {
      val fields = Array(
        StructField("l", ArrayType(IntegerType, containsNull = hasNull)),
        StructField("m", MapType(StringType, IntegerType, valueContainsNull = hasNull)))
      StructType(Array(StructField("o", SqlObjectType(fields))))
    }
    assert(restoreTypes(
      DataTypeUtils.objectsAsStructs(collections(hasNull = true)),
      collections(hasNull = false),
      likeNullability = true) === collections(hasNull = false))

    // A field that only the read schema has keeps its type.
    val extra = new StructType().add("z", new StructType().add("a", IntegerType))
    assert(restoreTypes(extra, schema) === extra)
  }
}
