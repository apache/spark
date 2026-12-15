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

import org.apache.spark.{SparkException, SparkFunSuite, SparkRuntimeException}
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.catalyst.encoders.ExamplePointUDT
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, BoundReference, CodegenObjectFactoryMode, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

class CharVarcharReadNormalizationSuite extends SparkFunSuite with SQLHelper {

  private def attr(name: String, rawType: DataType, firstClassTypes: Boolean = false): Attribute = {
    val metadata = new MetadataBuilder()
      .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, rawType.catalogString)
      .build()
    val dataType = if (firstClassTypes) {
      rawType
    } else {
      CharVarcharUtils.replaceCharVarcharWithStringAlways(rawType)
    }
    AttributeReference(name, dataType, nullable = true, metadata)()
  }

  private def plainAttr(name: String): Attribute = AttributeReference(name, StringType)()

  private def normalize(
      mode: CharVarcharReadMode,
      output: Seq[Attribute],
      row: InternalRow): InternalRow = {
    CharVarcharReadNormalization.fromOutput(mode, output).get
      .rowProjection(output)(row)
  }

  private def utf8(s: String): UTF8String = UTF8String.fromString(s)

  test("SPARK-62436: parse nested CHAR annotations with special struct field names") {
    val key = CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY
    // In catalogString the single key field "a:int,b" looks like two valid SQL fields.
    val mapKey = StructType(Seq(StructField("a:int,b", CharType(5), nullable = false)))
    val legacyKey = attr("k", mapKey)
    assert(CharVarcharUtils.restoreCharVarcharTypes(legacyKey.dataType, legacyKey.metadata) ===
      mapKey)
    val value = StructType(Seq(
      StructField("`literal`", VarcharType(7), nullable = false).withComment("keep"),
      StructField("a.b", DecimalType(9, 2)),
      StructField("i`d", StringType)))
    val declared = MapType(mapKey, ArrayType(value, containsNull = false),
      valueContainsNull = false)
    val field = CharVarcharUtils.replaceCharVarcharWithStringInSchemaAlways(
      StructType(Seq(StructField("m", declared)))).head

    // Keep the unquoted catalogString format (as Hive expects) and quote only when parsing.
    assert(CharVarcharUtils.getRawTypeString(field.metadata) === Some(declared.catalogString))
    val quoted = new MetadataBuilder()
      .putString(key, "map<struct<`a:int,b`:char(5)>,array<struct<```literal```:varchar(7)," +
        "`a.b`:decimal(9,2),`i``d`:string>>>")
      .build()
    Seq(field.metadata, quoted).foreach { md =>
      assert(CharVarcharUtils.restoreCharVarcharTypes(field.dataType, md) === declared)
      val schema = CharVarcharUtils.getRawSchema(StructType(Seq(field.copy(metadata = md))))
      assert(DataType.equalsIgnoreNullability(schema.head.dataType, declared))
      val attr = AttributeReference("m", field.dataType, metadata = md)()
      val scan = CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Check, Seq(attr)).get
      assert(DataType.equalsIgnoreNullability(scan.columns.head.rawType, declared))
    }

    // A changed physical nullability must not be hidden by either annotation format.
    val nullable = field.dataType.asInstanceOf[MapType].copy(valueContainsNull = true)
    Seq(field.metadata, quoted).foreach { md =>
      assert(CharVarcharUtils.restoreCharVarcharTypes(nullable, md) ===
        declared.copy(valueContainsNull = true))
    }

    // Collated CHAR/VARCHAR annotations restore only onto a STRING with the same collation.
    val lcaseChar = CharType(5, "UTF8_LCASE")
    val lcaseVarchar = VarcharType(3, "UTF8_LCASE")
    val lcaseCharMd = new MetadataBuilder().putString(key, lcaseChar.catalogString).build()
    val lcaseVarcharMd = new MetadataBuilder().putString(key, lcaseVarchar.catalogString).build()
    assert(CharVarcharUtils.restoreCharVarcharTypes(StringType("UTF8_LCASE"), lcaseCharMd) ===
      lcaseChar)
    assert(CharVarcharUtils.restoreCharVarcharTypes(StringType("UTF8_LCASE"), lcaseVarcharMd) ===
      lcaseVarchar)
    assert(CharVarcharUtils.restoreCharVarcharTypes(StringType, lcaseCharMd) === StringType)
    assert(CharVarcharUtils.restoreCharVarcharTypes(StringType("UNICODE"), lcaseVarcharMd) ===
      StringType("UNICODE"))

    // Reserved SQL keyword struct field names must parse when ANSI reserved keywords are enforced.
    val kwStruct = StructType(Seq(
      StructField("select", CharType(5), nullable = false),
      StructField("from", VarcharType(3))))
    val kwField = CharVarcharUtils.replaceCharVarcharWithStringInSchemaAlways(
      StructType(Seq(StructField("s", kwStruct)))).head
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.ENFORCE_RESERVED_KEYWORDS.key -> "true") {
      assert(DataType.equalsIgnoreNullability(
        CharVarcharUtils.getRawType(kwField.dataType, kwField.metadata).get, kwStruct))
      assert(CharVarcharUtils.restoreCharVarcharTypes(kwField.dataType, kwField.metadata) ===
        kwStruct)
    }

    // getRawType(dataType, metadata) keeps UserDefinedType and TimestampType from the physical
    // schema (matching parseDataType nullability), while rejecting mismatched UDT metadata.
    val udtStruct = StructType(Seq(
      StructField("u", new ExamplePointUDT(), nullable = false),
      StructField("ts", TimestampType, nullable = false),
      StructField("c", CharType(5), nullable = false).withComment("keep"),
      StructField("a", ArrayType(VarcharType(3), containsNull = false)),
      StructField("m", MapType(CharType(2), TimestampType, valueContainsNull = false))))
    val udtField = CharVarcharUtils.replaceCharVarcharWithStringInSchemaAlways(
      StructType(Seq(StructField("s", udtStruct)))).head
    withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_NTZ") {
      assert(DataType.equalsIgnoreNullability(
        CharVarcharUtils.getRawType(udtField.dataType, udtField.metadata).get, udtStruct))
      assert(DataType.equalsIgnoreNullability(
        CharVarcharUtils.getRawSchema(StructType(Seq(udtField))).head.dataType, udtStruct))
      assert(CharVarcharUtils.restoreCharVarcharTypes(udtField.dataType, udtField.metadata) ===
        udtStruct)
    }
    val mismatchedUdt = AttributeReference(
      "u",
      new ExamplePointUDT(),
      nullable = true,
      attr("u", CharType(3)).metadata)()
    intercept[SparkException] {
      CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, Seq(mismatchedUdt))
    }
  }

  test("mode resolves from the configs the way ApplyCharTypePadding applies them") {
    import CharVarcharReadMode.{Check, Padding}
    // (legacy charVarcharAsString, standard semantics, read-side padding) -> mode
    val expected: Seq[((Boolean, Boolean, Boolean), Option[CharVarcharReadMode])] = Seq(
      (false, false, true) -> Some(Padding),
      (false, false, false) -> None,
      // Standard semantics take precedence over the padding config and the legacy flag.
      (false, true, true) -> Some(Check),
      (false, true, false) -> Some(Check),
      (true, true, true) -> Some(Check),
      (true, true, false) -> Some(Check),
      // The legacy flag without standard semantics turns the normalization off.
      (true, false, true) -> None,
      (true, false, false) -> None)
    expected.foreach { case ((asString, standard, readSide), mode) =>
      withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> asString.toString,
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standard.toString,
        SQLConf.READ_SIDE_CHAR_PADDING.key -> readSide.toString) {
        assert(CharVarcharReadMode.fromConf(SQLConf.get) === mode,
          s"asString=$asString, standard=$standard, readSide=$readSide")
      }
    }
  }

  test("no normalization is derived for a plain output or for an unneeded type") {
    val plain = Seq(plainAttr("s"))
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, plain)
      .isEmpty)
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Check, plain)
      .isEmpty)

    // Padding applies to CHAR only, so a VARCHAR column alone needs no normalization there.
    val varcharOnly = Seq(attr("v", VarcharType(3)))
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, varcharOnly)
      .isEmpty)
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Check, varcharOnly)
      .isDefined)
  }

  test("the descriptor records the ordinals and the raw types of the normalized columns") {
    val structRawType = StructType(Seq(StructField("f", CharType(2))))
    val output = Seq(
      plainAttr("a"),
      attr("c", CharType(5)),
      attr("v", VarcharType(3)),
      attr("s", structRawType))

    val padding =
      CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, output)
    assert(padding.get.mode === CharVarcharReadMode.Padding)
    assert(padding.get.columns ===
      Seq(NormalizedColumn(1, CharType(5)), NormalizedColumn(3, structRawType)))

    val check = CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Check, output)
    assert(check.get.columns.map(_.ordinal) === Seq(1, 2, 3))
    assert(check.get.columns(1).rawType === VarcharType(3))
  }

  test("the columns of a descriptor must be in ascending order of ordinal") {
    intercept[IllegalArgumentException] {
      CharVarcharReadNormalization(
        CharVarcharReadMode.Padding,
        Seq(NormalizedColumn(1, CharType(2)), NormalizedColumn(0, CharType(2))))
    }
  }

  test("normalizedExprs references the columns that are not normalized") {
    val output = Seq(plainAttr("a"), attr("c", CharType(5)))
    val exprs = CharVarcharReadNormalization
      .fromOutput(CharVarcharReadMode.Padding, output).get.normalizedExprs(output)
    assert(exprs.length === 2)
    assert(exprs.head === BoundReference(0, StringType, nullable = true))
    assert(!exprs(1).isInstanceOf[BoundReference])
  }

  test("a raw type is restricted to the nested fields that the column still has") {
    val rawType = StructType(Seq(
      StructField("a", CharType(2)),
      StructField("b", CharType(3))))
    // Nested schema pruning keeps the metadata of the root field, but only the field b.
    val pruned = AttributeReference(
      "s",
      StructType(Seq(StructField("b", StringType))),
      nullable = true,
      attr("s", rawType).metadata)()

    val descriptor =
      CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, Seq(pruned))
    assert(descriptor.get.columns ===
      Seq(NormalizedColumn(0, StructType(Seq(StructField("b", CharType(3)))))))
    val row = descriptor.get.rowProjection(Seq(pruned))(InternalRow(InternalRow(utf8("x"))))
    assert(row.getStruct(0, 1).getUTF8String(0) === utf8("x  "))

    // A pruned column that has none of the CHAR fields needs no normalization.
    val noChar = AttributeReference(
      "s",
      StructType(Seq(StructField("n", IntegerType))),
      nullable = true,
      attr("s", StructType(Seq(
        StructField("n", IntegerType),
        StructField("b", CharType(3))))).metadata)()
    assert(CharVarcharReadNormalization
      .fromOutput(CharVarcharReadMode.Padding, Seq(noChar)).isEmpty)
  }

  test("a raw type is restricted below the top level of struct, array and map columns") {
    val unprunedStruct = StructType(Seq(
      StructField("a", CharType(2)),
      StructField("b", CharType(3))))
    val prunedStruct = StructType(Seq(StructField("b", StringType)))
    val keptStruct = StructType(Seq(StructField("b", CharType(3))))

    def pruned(dataType: DataType, rawType: DataType): Attribute = {
      AttributeReference("c", dataType, nullable = true, attr("c", rawType).metadata)()
    }
    def descriptor(column: Attribute): CharVarcharReadNormalization = {
      CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, Seq(column)).get
    }

    val nestedStruct = pruned(
      StructType(Seq(StructField("t", prunedStruct))),
      StructType(Seq(StructField("t", unprunedStruct))))
    assert(descriptor(nestedStruct).columns ===
      Seq(NormalizedColumn(0, StructType(Seq(StructField("t", keptStruct))))))
    val structRow = descriptor(nestedStruct).rowProjection(Seq(nestedStruct))(
      InternalRow(InternalRow(InternalRow(utf8("x")))))
    assert(structRow.getStruct(0, 1).getStruct(0, 1).getUTF8String(0) === utf8("x  "))

    val array = pruned(ArrayType(prunedStruct), ArrayType(unprunedStruct))
    assert(descriptor(array).columns === Seq(NormalizedColumn(0, ArrayType(keptStruct))))
    val arrayRow = descriptor(array).rowProjection(Seq(array))(
      InternalRow(new GenericArrayData(Array[Any](InternalRow(utf8("x"))))))
    assert(arrayRow.getArray(0).getStruct(0, 1).getUTF8String(0) === utf8("x  "))

    // The key keeps its CHAR type, and only the value is restricted.
    val map = pruned(
      MapType(StringType, prunedStruct), MapType(CharType(2), unprunedStruct))
    assert(descriptor(map).columns ===
      Seq(NormalizedColumn(0, MapType(CharType(2), keptStruct))))
    val mapRow = descriptor(map).rowProjection(Seq(map))(InternalRow(new ArrayBasedMapData(
      new GenericArrayData(Array(utf8("k"))),
      new GenericArrayData(Array[Any](InternalRow(utf8("x")))))))
    assert(mapRow.getMap(0).keyArray().getUTF8String(0) === utf8("k "))
    assert(mapRow.getMap(0).valueArray().getStruct(0, 1).getUTF8String(0) === utf8("x  "))
  }

  test("normalization reads untouched siblings with their pruned scan types") {
    val raw = ArrayType(StructType(Seq(
      StructField("dropped", IntegerType), StructField("c", CharType(2)),
      StructField("s", StringType))))
    val sibling = StructField("s", StringType("UTF8_LCASE"), nullable = false).withComment("read")
    def layout(c: DataType): DataType = ArrayType(StructType(Seq(
      sibling, StructField("c", c, nullable = false))), containsNull = false)

    for (c <- Seq(StringType, CharType(2)); mode <- Seq(
        CharVarcharReadMode.Padding, CharVarcharReadMode.Check)) {
      val column = attr("n", raw).withDataType(layout(c))
      val desc = CharVarcharReadNormalization.fromOutput(mode, Seq(column)).get
      assert(desc.columns === Seq(NormalizedColumn(0, layout(CharType(2)))))
      val expr = desc.normalizedExprs(Seq(column)).head
      assert(expr.dataType === layout(c))
      val input = InternalRow(new GenericArrayData(Array(InternalRow(utf8("Z"), utf8("a")))))
      val row = desc.rowProjection(Seq(column))(input).getArray(0).getStruct(0, 2)
      assert(row.getUTF8String(0) === utf8("Z"))
      assert(row.getUTF8String(1) === utf8("a "))
    }

    // A bound that appears only in the reader schema must not trigger its own length check.
    val column = attr("s", StringType).withDataType(CharType(2, "UTF8_LCASE"))
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Check, Seq(column)).isEmpty)
  }

  test("padding pads CHAR values and tolerates values longer than the CHAR length") {
    val output = Seq(attr("c", CharType(5)), attr("long", CharType(3)), attr("v", VarcharType(3)))
    val row = normalize(CharVarcharReadMode.Padding, output,
      InternalRow(utf8("hi"), utf8("abcdef"), utf8("abcdef")))
    assert(row.getUTF8String(0) === utf8("hi   "))
    // The over-long CHAR value is returned as it is.
    assert(row.getUTF8String(1) === utf8("abcdef"))
    // The VARCHAR column is not normalized under padding.
    assert(row.getUTF8String(2) === utf8("abcdef"))
  }

  test("checks pad CHAR values and trim trailing spaces of VARCHAR values") {
    val output = Seq(attr("c", CharType(5)), attr("v", VarcharType(3)))
    // Trailing spaces are trimmed only as far as the length: "abc  " (5) becomes "abc" (3).
    val row = normalize(CharVarcharReadMode.Check, output,
      InternalRow(utf8("hi"), utf8("abc  ")))
    assert(row.getUTF8String(0) === utf8("hi   "))
    assert(row.getUTF8String(1) === utf8("abc"))

    val charRow = normalize(CharVarcharReadMode.Check, Seq(attr("c", CharType(3))),
      InternalRow(utf8("abc  ")))
    assert(charRow.getUTF8String(0) === utf8("abc"))
  }

  test("checks fail on values that are still longer than their length") {
    Seq[DataType](VarcharType(3), CharType(3)).foreach { rawType =>
      checkError(
        exception = intercept[SparkRuntimeException] {
          normalize(CharVarcharReadMode.Check, Seq(attr("c", rawType)), InternalRow(utf8("abcd")))
        },
        condition = "EXCEED_LIMIT_LENGTH",
        parameters = Map("limit" -> "3"))
    }
  }

  test("null values and columns that are not normalized pass through") {
    val output = Seq(attr("c", CharType(5)), plainAttr("s"))
    val row = normalize(CharVarcharReadMode.Padding, output, InternalRow(null, utf8("x")))
    assert(row.isNullAt(0))
    assert(row.getUTF8String(1) === utf8("x"))
  }

  test("nested CHAR fields, elements, keys and values are normalized") {
    val output = Seq(
      attr("s", StructType(Seq(StructField("f", CharType(3))))),
      attr("a", ArrayType(CharType(3))),
      attr("m", MapType(CharType(2), CharType(3))))
    val row = normalize(CharVarcharReadMode.Padding, output,
      InternalRow(
        InternalRow(utf8("x")),
        new GenericArrayData(Array(utf8("y"))),
        new ArrayBasedMapData(
          new GenericArrayData(Array(utf8("k"))), new GenericArrayData(Array(utf8("v"))))))
    assert(row.getStruct(0, 1).getUTF8String(0) === utf8("x  "))
    assert(row.getArray(1).getUTF8String(0) === utf8("y  "))
    assert(row.getMap(2).keyArray().getUTF8String(0) === utf8("k "))
    assert(row.getMap(2).valueArray().getUTF8String(0) === utf8("v  "))
  }

  test("a NULL struct stays NULL, and checks apply to nested VARCHAR values") {
    val structType = StructType(Seq(StructField("f", VarcharType(3))))
    val output = Seq(attr("s", structType))
    assert(normalize(CharVarcharReadMode.Check, output, InternalRow(null)).isNullAt(0))
    val row = normalize(CharVarcharReadMode.Check, output,
      InternalRow(InternalRow(utf8("abc  "))))
    assert(row.getStruct(0, 1).getUTF8String(0) === utf8("abc"))
  }

  test("first-class CHAR and VARCHAR columns are normalized the same way") {
    val raw = Seq[DataType](
      CharType(5),
      VarcharType(3),
      ArrayType(VarcharType(3)),
      MapType(CharType(2), VarcharType(3)))
    val output = raw.zipWithIndex.map { case (rawType, i) =>
      attr(s"c$i", rawType, firstClassTypes = true)
    }
    // The session configs keep CHAR and VARCHAR as STRING, as when a scan runs on an executor.
    withSQLConf(
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      val descriptor =
        CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Check, output).get
      // The expressions keep the first-class types of the columns.
      assert(descriptor.normalizedExprs(output).map(_.dataType) === raw)
      val row = descriptor.rowProjection(output)(InternalRow(
        utf8("hi"),
        utf8("abc  "),
        new GenericArrayData(Array(utf8("abc  "))),
        new ArrayBasedMapData(
          new GenericArrayData(Array(utf8("k"))), new GenericArrayData(Array(utf8("v    "))))))
      assert(row.getUTF8String(0) === utf8("hi   "))
      assert(row.getUTF8String(1) === utf8("abc"))
      assert(row.getArray(2).getUTF8String(0) === utf8("abc"))
      assert(row.getMap(3).keyArray().getUTF8String(0) === utf8("k "))
      assert(row.getMap(3).valueArray().getUTF8String(0) === utf8("v  "))
    }
  }

  test("a descriptor does not apply to an output of another layout") {
    val output = Seq(plainAttr("a"), attr("c", CharType(5)))
    val descriptor =
      CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, output).get
    intercept[IllegalArgumentException] {
      descriptor.normalizedExprs(Seq(plainAttr("a")))
    }
    intercept[IllegalArgumentException] {
      descriptor.normalizedExprs(Seq(plainAttr("a"), AttributeReference("c", IntegerType)()))
    }
  }

  test("a descriptor derived before nested schema pruning does not apply to a pruned column") {
    val unpruned = StructType(Seq(
      StructField("a", CharType(2)),
      StructField("b", CharType(3))))
    def prunedTo(fieldName: String): StructType =
      StructType(Seq(StructField(fieldName, StringType)))
    def rejects(rawType: DataType, prunedType: DataType): Unit = {
      val unprunedOutput = Seq(attr("c", rawType))
      val descriptor =
        CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, unprunedOutput).get
      intercept[IllegalArgumentException] {
        descriptor.normalizedExprs(Seq(AttributeReference("c", prunedType)()))
      }
    }
    // The field that remains is not the one at the position that the descriptor recorded, and the
    // number of fields differs.
    rejects(unpruned, prunedTo("b"))
    rejects(unpruned, prunedTo("a"))
    rejects(ArrayType(unpruned), ArrayType(prunedTo("b")))
    rejects(MapType(StringType, unpruned), MapType(StringType, prunedTo("b")))
  }

  test("nested nullability does not matter to the layout check") {
    // The raw type comes from the catalog string, so it is always all-nullable.
    def column(dataType: DataType, rawType: DataType): Attribute = {
      AttributeReference("c", dataType, nullable = true, attr("c", rawType).metadata)()
    }
    def padded(output: Attribute, row: InternalRow): InternalRow = {
      CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, Seq(output)).get
        .rowProjection(Seq(output))(row)
    }

    val struct = column(
      StructType(Seq(StructField("f", StringType, nullable = false))),
      StructType(Seq(StructField("f", CharType(3)))))
    assert(padded(struct, InternalRow(InternalRow(utf8("x")))).getStruct(0, 1)
      .getUTF8String(0) === utf8("x  "))

    val array = column(ArrayType(StringType, containsNull = false), ArrayType(CharType(3)))
    assert(padded(array, InternalRow(new GenericArrayData(Array(utf8("x")))))
      .getArray(0).getUTF8String(0) === utf8("x  "))

    val map = column(
      MapType(StringType, StringType, valueContainsNull = false),
      MapType(StringType, CharType(3)))
    val mapRow = padded(map, InternalRow(new ArrayBasedMapData(
      new GenericArrayData(Array(utf8("k"))), new GenericArrayData(Array(utf8("v"))))))
    assert(mapRow.getMap(0).keyArray().getUTF8String(0) === utf8("k"))
    assert(mapRow.getMap(0).valueArray().getUTF8String(0) === utf8("v  "))
  }

  test("metadata that does not describe the column is an internal error") {
    val missingField = AttributeReference(
      "s",
      StructType(Seq(StructField("x", StringType))),
      nullable = true,
      attr("s", StructType(Seq(StructField("f", CharType(3))))).metadata)()
    val shape = AttributeReference(
      "s",
      ArrayType(StringType),
      nullable = true,
      attr("s", CharType(3)).metadata)()
    val leaf = AttributeReference(
      "c",
      IntegerType,
      nullable = true,
      attr("c", CharType(3)).metadata)()
    def mismatched(dataType: DataType, rawType: DataType): Attribute = {
      AttributeReference("c", dataType, nullable = true, attr("c", rawType).metadata)()
    }
    val arrayOnString = mismatched(StringType, ArrayType(CharType(3)))
    val intOverStruct = mismatched(
      StructType(Seq(StructField("n", StructType(Seq(StructField("x", StringType)))))),
      StructType(Seq(StructField("n", IntegerType))))
    val mapKey = mismatched(MapType(IntegerType, StringType), MapType(CharType(2), StringType))
    Seq(missingField, shape, leaf, arrayOnString, intOverStruct, mapKey).foreach { column =>
      intercept[SparkException] {
        CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, Seq(column))
      }
    }
  }

  test("SPARK-61579: a rebuilt struct keeps the nested NOT NULL that its input declares") {
    // The raw type comes from the catalog string, so it is always all-nullable.
    val rawType = StructType.fromDDL("c CHAR(2), z STRING, n STRUCT<c: CHAR(2), z: STRING>")
    val inputType = StructType.fromDDL(
      "c STRING, z STRING NOT NULL, n STRUCT<c: STRING, z: STRING NOT NULL> NOT NULL")
    val input = BoundReference(0, inputType, nullable = true)
    // stringLengthCheck reads these session configs when it builds its expression.
    val exprs = withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.LEGACY_CHAR_VARCHAR_IGNORE_NESTED_NOT_NULL.key -> "false") {
      Seq(
        CharVarcharReadMode.Padding -> CharVarcharUtils.addPaddingForScan(
          input, rawType, CharVarcharReadMode.Padding, firstClassTypes = false),
        CharVarcharReadMode.Check -> CharVarcharUtils.addPaddingForScan(
          input, rawType, CharVarcharReadMode.Check, firstClassTypes = false),
        CharVarcharReadMode.Check -> CharVarcharUtils.stringLengthCheck(input, rawType))
    }
    Seq(CodegenObjectFactoryMode.CODEGEN_ONLY, CodegenObjectFactoryMode.NO_CODEGEN).foreach {
      factoryMode =>
        withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> factoryMode.toString) {
          exprs.foreach { case (mode, expr) =>
            assert(expr.nullable)
            assert(expr.dataType === inputType, expr)
            val projection = UnsafeProjection.create(Seq(expr))
            assert(projection(InternalRow(null)).isNullAt(0))
            val row = projection(InternalRow(
              InternalRow(utf8("a"), utf8("z"), InternalRow(utf8("b"), utf8("y")))))
            val struct = row.getStruct(0, 3)
            assert(struct.getUTF8String(0) === utf8("a "))
            assert(struct.getUTF8String(1) === utf8("z"))
            assert(struct.getStruct(2, 2).getUTF8String(0) === utf8("b "))
            assert(struct.getStruct(2, 2).getUTF8String(1) === utf8("y"))
            val overLength = InternalRow(
              InternalRow(utf8("a"), utf8("z"), InternalRow(utf8("abc"), utf8("y"))))
            if (mode == CharVarcharReadMode.Check) {
              checkError(
                exception = intercept[SparkRuntimeException](projection(overLength)),
                condition = "EXCEED_LIMIT_LENGTH",
                parameters = Map("limit" -> "2"))
            } else {
              assert(projection(overLength).getStruct(0, 3).getStruct(2, 2).getUTF8String(0) ===
                utf8("abc"))
            }
          }
        }
    }
  }

  test("the normalization is the same with and without code generation") {
    val output = Seq(
      attr("c", CharType(5)),
      attr("s", StructType(Seq(StructField("f", CharType(3))))))
    Seq(CodegenObjectFactoryMode.CODEGEN_ONLY, CodegenObjectFactoryMode.NO_CODEGEN).foreach {
      factoryMode =>
        withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> factoryMode.toString) {
          val row = normalize(CharVarcharReadMode.Padding, output,
            InternalRow(utf8("hi"), InternalRow(utf8("x"))))
          assert(row.getUTF8String(0) === utf8("hi   "), factoryMode.toString)
          assert(row.getStruct(1, 1).getUTF8String(0) === utf8("x  "), factoryMode.toString)
        }
    }
  }

  test("the descriptor normalizes like the existing read-side normalization of an attribute") {
    val rawTypes: Seq[DataType] = Seq(
      CharType(5),
      VarcharType(3),
      StructType(Seq(StructField("f", CharType(3)), StructField("g", VarcharType(4)))),
      ArrayType(CharType(5)),
      MapType(CharType(2), VarcharType(3)))
    val values = Seq("", "a", "ab ", "abc", "abc  ")
    // The first-class types follow the standard semantics or the preserve config, as for the
    // session of the analysis.
    Seq(
      (CharVarcharReadMode.Padding, false, false),
      (CharVarcharReadMode.Padding, false, true),
      (CharVarcharReadMode.Check, true, true)).foreach { config =>
      val (mode, standardSemantics, firstClassTypes) = config
      rawTypes.foreach { rawType =>
        val column = attr("c", rawType, firstClassTypes)
        values.foreach { value =>
          val input = rawType match {
            case _: StructType => InternalRow(InternalRow(utf8(value), utf8(value)))
            case _: ArrayType => InternalRow(new GenericArrayData(Array(utf8(value))))
            case _: MapType => InternalRow(new ArrayBasedMapData(
              new GenericArrayData(Array(utf8("k"))), new GenericArrayData(Array(utf8(value)))))
            case _ => InternalRow(utf8(value))
          }
          val expectedExpr = withSQLConf(
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standardSemantics.toString,
            SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> firstClassTypes.toString) {
            CharVarcharUtils.addPaddingForScan(column)
          }
          val descriptor = CharVarcharReadNormalization.fromOutput(mode, Seq(column))
          // The existing path leaves a type that needs no normalization as it is.
          val actualExpr = descriptor.map(_.normalizedExprs(Seq(column)).head)
            .getOrElse(BoundReference(0, column.dataType, nullable = true))
          assert(actualExpr.dataType === expectedExpr.dataType, s"$mode $rawType")
          val expected = UnsafeProjection.create(Seq(expectedExpr), Seq(column))(input)
          val actual = UnsafeProjection.create(Seq(actualExpr))(input)
          val dataType = CharVarcharUtils.replaceCharVarcharWithStringAlways(column.dataType)
          assert(
            CatalystTypeConverters.convertToScala(actual.get(0, dataType), dataType) ===
              CatalystTypeConverters.convertToScala(expected.get(0, dataType), dataType),
            s"$mode $rawType '$value'")
        }
      }
    }
  }
}
