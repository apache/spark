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

package org.apache.spark.sql.catalyst.expressions

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.types.{ArrayType, BinaryType, DataType, FileType, MapType, StringType, StructType}

/**
 * Helpers for casts to and from the FILE type. Casts to FILE use the same validation in the
 * interpreted and generated paths and for variants.
 */
object FileTypeCastUtils {

  /**
   * Appends a NULL `inline` field to a row of the [[FileType.PUBLIC_FIELDS]], which gives a row
   * of [[FileType.FIELDS]].
   */
  def appendInlineField(row: InternalRow): InternalRow = {
    if (row == null) return row
    if (row.numFields != FileType.PUBLIC_FIELDS.length) {
      throw SparkException.internalError(
        s"Expected a row with ${FileType.PUBLIC_FIELDS.length} fields when casting a struct " +
          s"to FILE, but got ${row.numFields}.")
    }
    val withInline = new GenericInternalRow(FileType.FIELDS.length)
    var i = 0
    while (i < row.numFields) {
      withInline.update(i, row.get(i, FileType.FIELDS(i).dataType))
      i += 1
    }
    // The inline field stays NULL, as GenericInternalRow initializes its values to NULL.
    withInline
  }

  /**
   * Validates a row that a cast of a value of `sourceType` to FILE produced, and returns it. A
   * FILE that a cast produces must have a uri.
   */
  def validateFileTypeRow(row: InternalRow, sourceType: DataType): InternalRow = {
    if (!isValidFileTypeRow(row)) {
      throw QueryExecutionErrors.castToFileTypeNullUriError(sourceType)
    }
    row
  }

  /**
   * Whether [[validateFileTypeRow]] accepts `row`, for casts that return NULL instead of failing.
   */
  def isValidFileTypeRow(row: InternalRow): Boolean =
    row == null || !row.isNullAt(FileType.URI_INDEX)

  /** Replaces FILE leaves cast to STRING or BINARY with reads of their contents. */
  def rewriteFiles(
      expr: Expression,
      targetType: DataType,
      failOnError: Boolean): Option[Expression] = {
    (expr.dataType, targetType) match {
      case (_: FileType, _: StringType) | (_: FileType, BinaryType) =>
        Some(LoadFileContent(expr, failOnError))

      case (StructType(srcFields), StructType(tgtFields))
          if srcFields.length == tgtFields.length =>
        // The source may be nondeterministic, so evaluate it once for the null check and fields.
        val definition = CommonExpressionDef(expr)
        val source = new CommonExpressionRef(definition)
        val fields = srcFields.zip(tgtFields).zipWithIndex.map {
          case ((srcField, tgtField), idx) =>
            val field = GetStructField(source, idx, Some(srcField.name))
            val rewritten = rewriteFiles(field, tgtField.dataType, failOnError)
            (srcField.name, field, rewritten)
        }
        if (fields.forall(_._3.isEmpty)) {
          None
        } else {
          val pairs = fields.flatMap { case (name, field, rewritten) =>
            Seq(Literal(name), rewritten.getOrElse(field))
          }
          val rebuilt = CreateNamedStruct(pairs.toSeq)
          val result = With(If(IsNull(source), Literal.create(null, rebuilt.dataType), rebuilt),
            Seq(definition))
          // A struct may be inside a lambda or conditional branch.
          result.setTagValue(With.READ_IN_PLACE, ())
          Some(result)
        }

      case (ArrayType(srcElem, containsNull), ArrayType(tgtElem, _)) =>
        val param = NamedLambdaVariable("x", srcElem, containsNull)
        rewriteFiles(param, tgtElem, failOnError).map { body =>
          ArrayTransform(expr, LambdaFunction(body, Seq(param)))
        }

      case (MapType(srcKey, srcVal, valNullable), MapType(_, tgtVal, _)) =>
        // FILE cannot occur in map keys.
        val key = NamedLambdaVariable("k", srcKey, nullable = false)
        val value = NamedLambdaVariable("v", srcVal, valNullable)
        rewriteFiles(value, tgtVal, failOnError).map { body =>
          TransformValues(expr, LambdaFunction(body, Seq(key, value)))
        }

      case (source, _: StringType) if source.existsRecursively(_.isInstanceOf[FileType]) =>
        val replacement = source.transformRecursively { case _: FileType => StringType }
        rewriteFiles(expr, replacement, failOnError)

      case _ => None
    }
  }
}
