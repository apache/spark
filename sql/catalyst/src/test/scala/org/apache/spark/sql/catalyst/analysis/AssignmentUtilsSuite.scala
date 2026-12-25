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

  test("MERGE INSERT checks an omitted CHAR or VARCHAR column's default unless the check is off") {
    val pk = AttributeReference("pk", IntegerType, nullable = false)()
    // A CHAR/VARCHAR type that does not parse: the alignment must not parse the type of a column
    // that it does not check.
    val unparsable = "varchar(10"
    val checked = Map("varchar(10)" -> VarcharType(10), "char(10)" -> CharType(10))
    for {
      key <- Seq("", "spark.sql.legacy.defaultColumn.skipMergeInsertLengthCheck",
        "spark.sql.legacy.charVarcharAsString")
      rawType <- unparsable +: checked.keys.toSeq
      default <- Seq(None, Some("'abc'"))
      if key.nonEmpty || default.isEmpty || rawType != unparsable
    } withClue(s"$key, $rawType, $default") {
      // A column without a default is filled with a null, which needs no check.
      val expected = default.fold[Expression](Literal(null, StringType)) { _ =>
        if (key.isEmpty) CharVarcharUtils.stringLengthCheck(Literal("abc"), checked(rawType))
        else Literal("abc")
      }
      val metadata = new MetadataBuilder().putString(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, rawType)
      default.foreach(metadata.putString(CURRENT_DEFAULT_COLUMN_METADATA_KEY, _))
      val col = AttributeReference("col", StringType, metadata = metadata.build())()
      withSQLConf(Seq(key -> "true").filter(_._1.nonEmpty): _*) {
        // The INSERT action `INSERT (pk) VALUES (1)` of a MERGE.
        AssignmentUtils.alignInsertAssignments(Seq(pk, col), Seq(Assignment(pk, Literal(1))),
          ansiStoreAssignmentCastCheck = AnsiStoreAssignmentCastCheck.ANALYSIS) match {
          case Seq(Assignment(`pk`, _), Assignment(`col`, Alias(value, "col"))) =>
            assert(value == expected)
          case other => fail(s"Not aligned as (pk, col) with the value aliased as col: $other")
        }
      }
    }
  }
}
