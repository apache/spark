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
        // A later analyzer batch may widen the source's nullability. Keep the null check in the
        // rebuilt struct so it follows that change, and read fields only for a non-NULL source.
        val nonNullSource = KnownNotNull(source)
        val fields = srcFields.zip(tgtFields).zipWithIndex.map {
          case ((srcField, tgtField), idx) =>
            val field = GetStructField(nonNullSource, idx, Some(srcField.name))
            (field, rewriteFiles(field, tgtField.dataType, failOnError))
        }
        if (fields.forall(_._2.isEmpty)) {
          None
        } else {
          val outputOrdinals = fields.zipWithIndex.map { case ((_, rewritten), idx) =>
            if (rewritten.isDefined) -1 else idx
          }
          val updatedValues = fields.flatMap(_._2)
          val rebuilt = UpdateFieldsExpression(source, updatedValues.toIndexedSeq,
            outputOrdinals.toIndexedSeq, srcFields.toIndexedSeq)
          // The struct may be inside a lambda function, which reads the source per element, or
          // under a filtered aggregate, so the source must not be hoisted into a projection.
          Some(KeepWithInPlace(With(rebuilt, Seq(definition))))
        }

      case (ArrayType(srcElem, containsNull), ArrayType(tgtElem, _)) =>
        val param = NamedLambdaVariable("x", srcElem, containsNull)
        rewriteFiles(param, tgtElem, failOnError).map { body =>
          ArrayTransform(expr, LambdaFunction(body, Seq(param)))
        }

      case (MapType(srcKey, srcVal, valNullable), MapType(_, tgtVal, _)) =>
        // Map keys are never read here; only map values can require FILE content reads.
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
