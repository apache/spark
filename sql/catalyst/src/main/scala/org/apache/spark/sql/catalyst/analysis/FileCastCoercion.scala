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

import org.apache.spark.sql.catalyst.expressions.{Cast, EvalMode, Expression, FileTypeCastUtils}
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, TreeNodeTag}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.FileType

/**
 * Gives a cast of a FILE to BINARY or STRING its meaning, which is to read the bytes of the file.
 * [[Cast]] itself does not accept a cast of a FILE to BINARY or STRING, as a cast that the
 * analyzer inserts, for implicit type coercion or store assignment, must never read a file. So a
 * cast that the user wrote, with `CAST`, `TRY_CAST`, `::` or `Column.cast` (it has the tag
 * [[Cast.USER_SPECIFIED_CAST]]), or with `string(expr)` or `binary(expr)` (the tag
 * [[Cast.FUNCTION_CAST]]), is rewritten to a cast of the bytes:
 *
 * {{{
 *   CAST(f AS STRING)  ==>  CAST(LoadFileContent(f) AS STRING)
 * }}}
 *
 * A read that fails throws, except for the repeatable failures that `TRY_CAST` turns into NULL,
 * whatever the value of `spark.sql.ansi.enabled` is; see
 * [[org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent]]. The cast to STRING
 * then decodes the bytes as a cast of a BINARY does, so it does not check that they are UTF-8.
 *
 * A FILE at any depth in an array element, a struct field or a map value is read in the same
 * way when its place in the target type is BINARY or STRING, or when a value that holds it is cast
 * to STRING. Each read has its own size limit, and a failed TRY_CAST read makes only that element,
 * field or value NULL. The rewrite is kept only when the rewritten cast passes its type check, so
 * that a cast that stays invalid reports the value as written, with its FILE type.
 */
object FileCastCoercion {

  /**
   * The child of a rewritten cast as the user wrote it, which names the cast, as the rewritten
   * child holds the reads and, for a nested FILE, the lambda functions and struct rebuilds.
   */
  val ORIGINAL_CHILD = TreeNodeTag[Expression]("file_cast_original_child")

  def apply(expression: Expression): Expression = expression match {
    case cast @ Cast(child, target, _, evalMode)
        if child.resolved && isUserSpecified(cast) && SQLConf.get.isFileTypeEnabled &&
          child.dataType.existsRecursively(_.isInstanceOf[FileType]) =>
      CurrentOrigin.withOrigin(cast.origin) {
        FileTypeCastUtils.rewriteFiles(child, target, evalMode != EvalMode.TRY).map { replacement =>
          val rewritten = cast.copy(child = replacement)
          rewritten.copyTagsFrom(cast)
          rewritten.setTagValue(ORIGINAL_CHILD, child)
          rewritten
        }.filter(_.checkInputDataTypes().isSuccess).getOrElse(cast)
      }
    case other => other
  }

  private def isUserSpecified(cast: Cast): Boolean =
    cast.containsTag(Cast.USER_SPECIFIED_CAST) || cast.containsTag(Cast.RECOLORED_USER_CAST) ||
      cast.containsTag(Cast.FUNCTION_CAST)
}

/**
 * Applies [[FileCastCoercion]] to the casts whose child has been resolved.
 */
object FileCastCoercionRule extends TypeCoercionRule {
  // Only casts containing a resolved FILE can require a rewrite.
  override val transform: PartialFunction[Expression, Expression] = {
    case cast @ Cast(child, _, _, _)
        if cast.childrenResolved && child.dataType.existsRecursively(_.isInstanceOf[FileType]) =>
      FileCastCoercion(cast)
  }
}
