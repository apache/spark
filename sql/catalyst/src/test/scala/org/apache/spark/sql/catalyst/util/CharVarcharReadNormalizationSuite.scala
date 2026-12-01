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

import org.apache.spark.{SparkFunSuite, SparkRuntimeException}
import org.apache.spark.sql.catalyst.InternalRow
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
      CharVarcharUtils.replaceCharVarcharWithString(rawType)
    }
    AttributeReference(name, dataType, nullable = true, metadata)()
  }

  private def plainAttr(name: String): Attribute = AttributeReference(name, StringType)()

  private def normalize(
      mode: CharVarcharReadMode,
      output: Seq[Attribute],
      row: InternalRow,
      firstClassTypes: Boolean = false): InternalRow = {
    CharVarcharReadNormalization.fromOutput(mode, output, firstClassTypes).get
      .rowProjection(output)(row)
  }

  private def utf8(s: String): UTF8String = UTF8String.fromString(s)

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
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, plain, false)
      .isEmpty)
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Check, plain, false)
      .isEmpty)

    // Padding applies to CHAR only, so a VARCHAR column alone needs no normalization there.
    val varcharOnly = Seq(attr("v", VarcharType(3)))
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, varcharOnly, false)
      .isEmpty)
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Check, varcharOnly, false)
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
      CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, output, false)
    assert(padding.get.mode === CharVarcharReadMode.Padding)
    assert(padding.get.columns ===
      Seq(NormalizedColumn(1, CharType(5)), NormalizedColumn(3, structRawType)))

    val check = CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Check, output, false)
    assert(check.get.columns.map(_.ordinal) === Seq(1, 2, 3))
    assert(check.get.columns(1).rawType === VarcharType(3))
  }

  test("the columns of a descriptor must be in ascending order of ordinal") {
    intercept[IllegalArgumentException] {
      CharVarcharReadNormalization(
        CharVarcharReadMode.Padding,
        firstClassTypes = false,
        Seq(NormalizedColumn(1, CharType(2)), NormalizedColumn(0, CharType(2))))
    }
  }

  test("normalizedExprs references the columns that are not normalized") {
    val output = Seq(plainAttr("a"), attr("c", CharType(5)))
    val exprs = CharVarcharReadNormalization
      .fromOutput(CharVarcharReadMode.Padding, output, false).get.normalizedExprs(output)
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
      CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, Seq(pruned), false)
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
      .fromOutput(CharVarcharReadMode.Padding, Seq(noChar), false).isEmpty)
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
    val output = Seq(
      attr("c", CharType(5), firstClassTypes = true),
      attr("v", VarcharType(3), firstClassTypes = true))
    val row = normalize(CharVarcharReadMode.Check, output,
      InternalRow(utf8("hi"), utf8("abc  ")), firstClassTypes = true)
    assert(row.getUTF8String(0) === utf8("hi   "))
    assert(row.getUTF8String(1) === utf8("abc"))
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
      StructType(Seq(StructField("f", CharType(3)), StructField("g", VarcharType(4)))))
    val values = Seq("", "a", "ab ", "abc", "abc  ")
    Seq(
      CharVarcharReadMode.Padding -> false,
      CharVarcharReadMode.Check -> true).foreach { case (mode, standardSemantics) =>
      rawTypes.foreach { rawType =>
        val column = attr("c", rawType)
        values.foreach { value =>
          val input = rawType match {
            case _: StructType => InternalRow(InternalRow(utf8(value), utf8(value)))
            case _ => InternalRow(utf8(value))
          }
          val expected = withSQLConf(
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standardSemantics.toString) {
            UnsafeProjection.create(
              Seq(CharVarcharUtils.addPaddingForScan(column)), Seq(column))(input)
          }
          // The existing path leaves a type that needs no normalization as it is.
          val actual = CharVarcharReadNormalization.fromOutput(mode, Seq(column), false)
            .map(_.rowProjection(Seq(column))(input)).getOrElse(input)
          rawType match {
            case _: StructType =>
              assert(actual.getStruct(0, 2).getUTF8String(0) ===
                expected.getStruct(0, 2).getUTF8String(0))
              assert(actual.getStruct(0, 2).getUTF8String(1) ===
                expected.getStruct(0, 2).getUTF8String(1))
            case _ =>
              assert(actual.getUTF8String(0) === expected.getUTF8String(0))
          }
        }
      }
    }
  }
}
