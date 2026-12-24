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

package org.apache.spark.sql.catalyst.analysis

import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, Expression, Literal}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.Assignment
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.catalyst.util.CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns.CURRENT_DEFAULT_COLUMN_METADATA_KEY
import org.apache.spark.sql.internal.connector.SchemaAlignmentConfig.AnsiStoreAssignmentCastCheck
import org.apache.spark.sql.types.{CharType, IntegerType, MetadataBuilder, StringType, VarcharType}

class AssignmentUtilsSuite extends PlanTest {

  private val pk = AttributeReference("pk", IntegerType, nullable = false)()

  // A CHAR/VARCHAR type string that does not parse. The INSERT action must not read it, so a
  // column with it shows that the alignment does not parse the type of the column.
  private val unparsableType = "varchar(10"

  /** A nullable target column of the STRING type, with `rawType` as its CHAR/VARCHAR type. */
  private def column(
      name: String,
      rawType: String,
      default: Option[String] = None): AttributeReference = {
    val metadata = new MetadataBuilder().putString(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, rawType)
    default.foreach(metadata.putString(CURRENT_DEFAULT_COLUMN_METADATA_KEY, _))
    AttributeReference(name, StringType, metadata = metadata.build())()
  }

  /** The value that the INSERT action `INSERT (pk) VALUES (1)` of a MERGE fills in for `col`. */
  private def filledValue(col: AttributeReference): Expression = {
    val aligned = AssignmentUtils.alignInsertAssignments(
      Seq(pk, col),
      Seq(Assignment(pk, Literal(1))),
      ansiStoreAssignmentCastCheck = AnsiStoreAssignmentCastCheck.ANALYSIS)
    assert(aligned.map(_.key) == Seq(pk, col))
    aligned(1).value match {
      case a: Alias if a.name == col.name => a.child
      case other => fail(s"The value of ${col.name} is not aliased as the column: $other")
    }
  }

  test("a MERGE INSERT fills the null of an omitted column without a default unchecked") {
    assert(filledValue(column("n", unparsableType)) == Literal(null, StringType))
    assert(filledValue(column("n", "varchar(10)")) == Literal(null, StringType))
    assert(filledValue(column("n", "char(10)")) == Literal(null, StringType))
  }

  test("a MERGE INSERT fills the default of an omitted column unchecked when the check is off") {
    Seq(
      "spark.sql.legacy.defaultColumn.skipMergeInsertLengthCheck",
      "spark.sql.legacy.charVarcharAsString").foreach { key =>
      withSQLConf(key -> "true") {
        Seq(unparsableType, "varchar(10)", "char(10)").foreach { rawType =>
          withClue(s"$key, $rawType") {
            assert(filledValue(column("d", rawType, Some("'abc'"))) == Literal("abc"))
          }
        }
      }
    }
  }

  test("a MERGE INSERT checks the length of the default of an omitted CHAR or VARCHAR column") {
    Seq("varchar(10)" -> VarcharType(10), "char(10)" -> CharType(10)).foreach {
      case (rawType, dataType) =>
        withClue(rawType) {
          assert(filledValue(column("d", rawType, Some("'abc'"))) ==
            CharVarcharUtils.stringLengthCheck(Literal("abc"), dataType))
        }
    }
  }
}
