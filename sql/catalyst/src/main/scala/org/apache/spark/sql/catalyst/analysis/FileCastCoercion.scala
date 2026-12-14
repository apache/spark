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

import org.apache.spark.sql.catalyst.expressions.{Cast, EvalMode, Expression}
import org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, FileType, StringType}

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
 * whatever the value of `spark.sql.ansi.enabled` is; see [[LoadFileContent]]. The cast to STRING
 * then decodes the bytes as a cast of a BINARY does, so it does not check that they are UTF-8.
 *
 * Only a FILE that is the value to cast itself is rewritten. A FILE inside an array, struct or
 * map is not, and the cast of such a value keeps failing.
 */
object FileCastCoercion {

  def apply(expression: Expression): Expression = expression match {
    case cast @ Cast(child, _: StringType | BinaryType, _, evalMode)
        if child.dataType.isInstanceOf[FileType] && isUserSpecified(cast) &&
          SQLConf.get.isFileTypeEnabled =>
      val failOnError = evalMode != EvalMode.TRY
      val rewritten = cast.copy(child = LoadFileContent(child, failOnError))
      rewritten.copyTagsFrom(cast)
      rewritten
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
  // Only a cast of a resolved FILE is rewritten, so that any other expression costs one failed
  // type test, as the rule is tried on every expression of every analysis, also when the FILE type
  // is off.
  override val transform: PartialFunction[Expression, Expression] = {
    case cast @ Cast(child, _, _, _)
        if cast.childrenResolved && child.dataType.isInstanceOf[FileType] =>
      FileCastCoercion(cast)
  }
}
