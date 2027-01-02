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

package org.apache.spark.sql.catalyst.optimizer

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern._

/**
 * Simplify redundant [[CreateNamedStruct]], [[CreateSqlObject]], [[CreateArray]] and
 * [[CreateMap]] expressions.
 */
object SimplifyExtractValueOps extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(EXTRACT_VALUE), ruleId) {
    case p => p.transformExpressionsUpWithPruning(_.containsPattern(EXTRACT_VALUE), ruleId) {
      // Remove redundant field extraction.
      case GetStructField(createNamedStruct: CreateNamedStruct, ordinal, _) =>
        createNamedStruct.valExprs(ordinal)
      case GetStructField(createObject: CreateSqlObject, ordinal, _) =>
        createObject.valExprs(ordinal)
      case GetStructField(StructToObject(struct: CreateNamedStruct, _), ordinal, _) =>
        struct.valExprs(ordinal)
      // A field of a column or nested field that is known not to be NULL is the field itself,
      // with the tag moved outward where it still says something, so that nested schema
      // pruning and data source pushdown see the plain field access. The same holds for a field
      // of every element of such an array of structs. A struct rebuilt for CHAR/VARCHAR
      // processing tags its NOT NULL fields this way. The data type and the nullability stay the
      // same. When a whole struct is rebuilt from such reads, as Dataset.to does for a nullable
      // struct column, each plain read tests the column's null flag again on every row, which is
      // kept for the nested schema pruning the plain reads allow.
      case g @ GetStructField(KnownNotNull(child), ordinal, name)
          if isColumnOrNestedField(child) =>
        val extract = GetStructField(child, ordinal, name)
        if (!g.nullable && extract.nullable) KnownNotNull(extract) else extract
      case g @ GetArrayStructFields(KnownNotNull(child), _, _, _, _)
          if isColumnOrNestedField(child) =>
        val extract = g.copy(child = child)
        if (!g.nullable && extract.nullable) KnownNotNull(extract) else extract
      // A nullable struct is read twice below, by the null check and by the field, and two reads
      // of a nondeterministic struct can disagree.
      case GetStructField(u: UpdateFields, ordinal, _)
          if !u.structExpr.isInstanceOf[UpdateFields] &&
            (u.structExpr.deterministic || !u.structExpr.nullable) =>
        val structExpr = u.structExpr
        u.newExpr(ordinal) match {
          // if the struct itself is null, then any value extracted from it (expr) will be null
          // so we don't need to wrap expr in If(IsNull(struct), Literal(null, expr.dataType), expr)
          case expr: GetStructField if expr.child.semanticEquals(structExpr) => expr
          case expr =>
            if (structExpr.nullable) {
              If(IsNull(structExpr), Literal(null, expr.dataType), expr)
            } else {
              expr
            }
        }
      case g @ GetStructField(child, ordinal, _) =>
        UpdateFields.extractField(child, ordinal).getOrElse(g)
      // Remove redundant array indexing.
      case GetArrayStructFields(CreateArray(elems, useStringTypeWhenEmpty), field, ordinal, _, _) =>
        // Instead of selecting the field on the entire array, select it from each member
        // of the array. Pushing down the operation this way may open other optimizations
        // opportunities (i.e. struct(...,x,...).x)
        CreateArray(elems.map(GetStructField(_, ordinal, Some(field.name))), useStringTypeWhenEmpty)

      // Remove redundant map lookup.
      case ga @ GetArrayItem(CreateArray(elems, _), IntegerLiteral(idx), _) =>
        // Instead of creating the array and then selecting one row, remove array creation
        // altogether.
        if (idx >= 0 && idx < elems.size) {
          // valid index
          elems(idx)
        } else if (ga.failOnError) {
          // Keep ANSI runtime behavior, which raises on out-of-bounds access.
          ga
        } else {
          // out of bounds, mimic the runtime behavior and return null
          Literal(null, ga.dataType)
        }
      // `CaseKeyWhen` compares the key with each map key in turn, reading it once per comparison,
      // and two reads of a nondeterministic key can disagree.
      case GetMapValue(CreateMap(elems, _), key) if key.deterministic => CaseKeyWhen(key, elems)
    }
  }

  private def isColumnOrNestedField(e: Expression): Boolean = e match {
    case _: Attribute => true
    case GetStructField(child, _, _) => isColumnOrNestedField(child)
    case _ => false
  }
}
