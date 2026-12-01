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
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

class CharVarcharReadNormalizationSuite extends SparkFunSuite with SQLHelper {

  private def attr(name: String, rawType: DataType): Attribute = {
    val metadata = new MetadataBuilder()
      .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, rawType.catalogString)
      .build()
    AttributeReference(
      name, CharVarcharUtils.replaceCharVarcharWithString(rawType), nullable = true, metadata)()
  }

  private def plainAttr(name: String): Attribute = AttributeReference(name, StringType)()

  private def normalize(
      mode: CharVarcharReadMode,
      output: Seq[Attribute],
      row: InternalRow): InternalRow = {
    CharVarcharReadNormalization.fromOutput(mode, output).get.rowProjection(row)
  }

  private def utf8(s: String): UTF8String = UTF8String.fromString(s)

  test("mode resolves from the configs the way ApplyCharTypePadding applies them") {
    def modeFor(
        asString: Boolean,
        standard: Boolean,
        readSide: Boolean): Option[CharVarcharReadMode] = {
      withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> asString.toString,
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standard.toString,
        SQLConf.READ_SIDE_CHAR_PADDING.key -> readSide.toString) {
        CharVarcharReadMode.fromConf(SQLConf.get)
      }
    }
    // The default: read-side padding is on.
    assert(modeFor(asString = false, standard = false, readSide = true) ===
      Some(CharVarcharReadMode.Padding))
    assert(modeFor(asString = false, standard = false, readSide = false) === None)
    // Standard semantics take precedence over the padding config and the legacy flag.
    assert(modeFor(asString = false, standard = true, readSide = false) ===
      Some(CharVarcharReadMode.Check))
    assert(modeFor(asString = true, standard = true, readSide = false) ===
      Some(CharVarcharReadMode.Check))
    // The legacy flag without standard semantics turns the normalization off.
    assert(modeFor(asString = true, standard = false, readSide = true) === None)
  }

  test("no normalization is derived for a plain output or for an unneeded type") {
    val plain = Seq(plainAttr("s"))
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, plain).isEmpty)
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Check, plain).isEmpty)

    // Padding applies to CHAR only, so a VARCHAR column alone needs no normalization there.
    val varcharOnly = Seq(attr("v", VarcharType(3)))
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, varcharOnly)
      .isEmpty)
    assert(CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Check, varcharOnly)
      .isDefined)
  }

  test("the descriptor records the ordinals and the raw types of the normalized columns") {
    val output = Seq(
      plainAttr("a"),
      attr("c", CharType(5)),
      attr("v", VarcharType(3)),
      attr("s", StructType(Seq(StructField("f", CharType(2))))))

    val padding = CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Padding, output)
    assert(padding.get.mode === CharVarcharReadMode.Padding)
    val structRawType = StructType(Seq(StructField("f", CharType(2))))
    assert(padding.get.columns ===
      Seq(NormalizedColumn(1, CharType(5)), NormalizedColumn(3, structRawType)))

    val check = CharVarcharReadNormalization.fromOutput(CharVarcharReadMode.Check, output)
    assert(check.get.columns.map(_.ordinal) === Seq(1, 2, 3))
    assert(check.get.columns(1).rawType === VarcharType(3))
  }

  test("padding pads CHAR values and tolerates values longer than the CHAR length") {
    val output = Seq(attr("c", CharType(5)), attr("v", VarcharType(3)))
    val row = normalize(CharVarcharReadMode.Padding, output,
      InternalRow(utf8("hi"), utf8("abcdef")))
    assert(row.getUTF8String(0) === utf8("hi   "))
    // The VARCHAR column is not normalized under padding.
    assert(row.getUTF8String(1) === utf8("abcdef"))
  }

  test("checks pad CHAR values and trim trailing spaces of VARCHAR values") {
    val output = Seq(attr("c", CharType(5)), attr("v", VarcharType(3)))
    // Trailing spaces are trimmed only as far as the length: "abc  " (5) becomes "abc" (3).
    val row = normalize(CharVarcharReadMode.Check, output,
      InternalRow(utf8("hi"), utf8("abc  ")))
    assert(row.getUTF8String(0) === utf8("hi   "))
    assert(row.getUTF8String(1) === utf8("abc"))
  }

  test("checks fail on values that are still longer than their length") {
    val output = Seq(attr("v", VarcharType(3)))
    intercept[SparkRuntimeException] {
      normalize(CharVarcharReadMode.Check, output, InternalRow(utf8("abcd")))
    }
    val chars = Seq(attr("c", CharType(3)))
    intercept[SparkRuntimeException] {
      normalize(CharVarcharReadMode.Check, chars, InternalRow(utf8("abcd")))
    }
  }

  test("null values and columns that are not normalized pass through") {
    val output = Seq(attr("c", CharType(5)), plainAttr("s"))
    val row = normalize(CharVarcharReadMode.Padding, output, InternalRow(null, utf8("x")))
    assert(row.isNullAt(0))
    assert(row.getUTF8String(1) === utf8("x"))
  }

  test("nested CHAR fields and elements are normalized") {
    val structType = StructType(Seq(StructField("f", CharType(3))))
    val output = Seq(
      attr("s", structType),
      attr("a", ArrayType(CharType(3))))
    val row = normalize(CharVarcharReadMode.Padding, output,
      InternalRow(InternalRow(utf8("x")), new GenericArrayData(Array(utf8("y")))))
    assert(row.getStruct(0, 1).getUTF8String(0) === utf8("x  "))
    assert(row.getArray(1).getUTF8String(0) === utf8("y  "))
  }
}
