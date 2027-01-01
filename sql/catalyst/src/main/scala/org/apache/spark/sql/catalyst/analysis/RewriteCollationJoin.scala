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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.types._
import org.apache.spark.sql.types.StringType
import org.apache.spark.util.ArrayImplicits.SparkArrayOps

/**
 * This rule rewrites Join conditions to ensure that all types containing non-binary collated
 * strings are compared correctly. This is necessary because join conditions are evaluated using
 * binary equality, which does not work correctly for non-binary collated strings. However, by
 * injecting CollationKey expressions into the join condition, we can ensure that the comparison
 * is done correctly, which then allows HashJoin to work properly on this type of data.
 */
object RewriteCollationJoin extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan transform {
    case j @ Join(_, _, _, Some(condition), _) =>
      val newCondition = condition transform {
        case e @ Equality(l, r) if canRewrite(l, r) =>
          e.withNewChildren(Seq(processExpression(l, l.dataType), processExpression(r, r.dataType)))
      }
      if (!newCondition.fastEquals(condition)) {
        j.copy(condition = Some(newCondition))
      } else {
        j
      }
  }

  /**
   * Whether the rule rewrites an equality of `left` and `right`. Without a cast that type coercion
   * tagged for comparing values with OBJECTs, both must be columns. With such a cast on either
   * side, each operand may be any deterministic expression that references exactly one column,
   * such as a column whose CHAR attributes are padded.
   */
  private def canRewrite(left: Expression, right: Expression): Boolean = {
    val operands = Seq(left, right)
    val castsObject = operands.exists {
      case c: Cast => c.containsTag(Cast.OBJECT_COMPARISON)
      case _ => false
    }
    if (castsObject) {
      operands.forall(e => e.deterministic && e.references.size == 1)
    } else {
      operands.forall(_.isInstanceOf[AttributeReference])
    }
  }

  /**
   * Recursively process the expression in order to replace non-binary collated strings with their
   * associated collation keys. This is necessary to ensure that the join condition is evaluated
   * correctly for all types containing non-binary collated strings, including structs, OBJECTs and
   * arrays.
   */
  private def processExpression(expr: Expression, dt: DataType): Expression = {
    dt match {
      // For binary stable expressions, no special handling is needed.
      case _ if UnsafeRowUtils.isBinaryStable(dt) =>
        expr

      // Inject CollationKey for non-binary collated strings.
      case _: StringType =>
          CollationKey(expr)

      // Recursively process the fields of non-binary structs and OBJECTs.
      case StructLike(fields) =>
        processStruct(expr, fields)

      // Recursively process array elements for non-binary arrays.
      case ArrayType(et, containsNull) =>
        processArray(expr, et, containsNull)

      // Joins are not supported on maps, so there's no special handling for MapType.
      case _ =>
        expr
    }
  }

  private def processStruct(str: Expression, fields: Array[StructField]): Expression = {
    val struct = CreateNamedStruct(fields.zipWithIndex.flatMap { case (f, i) =>
      Seq(Literal(f.name), processExpression(GetStructField(str, i, Some(f.name)), f.dataType))
    }.toImmutableArraySeq)
    val value = str.dataType match {
      case _: SqlObjectType =>
        CreateObjectValue(struct, SqlObjectType(struct.dataType.fields))
      case _ => struct
    }
    if (str.nullable) {
      If(IsNull(str), Literal(null, value.dataType), value)
    } else {
      value
    }
  }

  private def processArray(arr: Expression, et: DataType, containsNull: Boolean): Expression = {
    val param: NamedExpression = NamedLambdaVariable("a", et, containsNull)
    val funcBody: Expression = processExpression(param, et)
    if (!funcBody.fastEquals(param)) {
      ArrayTransform(arr, LambdaFunction(funcBody, Seq(param)))
    } else {
      arr
    }
  }

}
