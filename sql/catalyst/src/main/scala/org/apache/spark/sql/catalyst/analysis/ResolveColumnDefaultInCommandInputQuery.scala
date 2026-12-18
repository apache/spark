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

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, VariableReference}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.TreePattern.UNRESOLVED_ATTRIBUTE
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns.{containsExplicitDefaultColumn, getDefaultValueExprOrNullLit, isExplicitDefaultColumn}
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructField

/**
 * A virtual rule to resolve column "DEFAULT" in [[Project]] and [[UnresolvedInlineTable]] under
 * [[InsertIntoStatement]] and [[SetVariable]]. It's only used by the real rule `ResolveReferences`.
 *
 * This virtual rule is triggered if:
 * 1. The column "DEFAULT" can't be resolved normally by `ResolveReferences`. This is guaranteed as
 *    `ResolveReferences` resolves the query plan bottom up. This means that when we reach here to
 *    resolve the command, its child plans have already been resolved by `ResolveReferences`.
 * 2. The plan nodes between [[Project]] and command are all unary nodes that inherit the
 *    output columns from its child.
 * 3. The plan nodes between [[UnresolvedInlineTable]] and command are either
 *    [[Project]], or [[Aggregate]], or [[SubqueryAlias]].
 */
class ResolveColumnDefaultInCommandInputQuery(val catalogManager: CatalogManager)
  extends SQLConfHelper with ColumnResolutionHelper {

  def apply(plan: LogicalPlan): LogicalPlan = plan match {
    case i: InsertIntoStatement if conf.enableDefaultColumns && i.table.resolved &&
        i.query.containsPattern(UNRESOLVED_ATTRIBUTE) =>
      val staticPartCols = i.partitionSpec.filter(_._2.isDefined).keySet.map(normalizeFieldName)
      // For INSERT with static partitions, such as `INSERT INTO t PARTITION(c=1) SELECT ...`, the
      // input query schema should match the table schema excluding columns with static
      // partition values.
      val expectedQuerySchema = i.table.schema.filter { field =>
        !staticPartCols.contains(normalizeFieldName(field.name))
      }
      // Normally, we should match the query schema with the table schema by position. If the n-th
      // column of the query is the DEFAULT column, we should get the default value expression
      // defined for the n-th column of the table. However, if the INSERT has a column list, such as
      // `INSERT INTO t(b, c, a)`, the matching should be by name. For example, the first column of
      // the query should match the column 'b' of the table.
      // To simplify the implementation, `resolveColumnDefault` always does by-position match. If
      // the INSERT has a column list, we reorder the table schema w.r.t. the column list and pass
      // the reordered schema as the expected schema to `resolveColumnDefault`.
      if (i.userSpecifiedCols.isEmpty) {
        resolveColumnDefault(i, expectedQuerySchema)
      } else {
        val colNamesToFields: Map[String, StructField] = expectedQuerySchema.map { field =>
          normalizeFieldName(field.name) -> field
        }.toMap
        val reorder = i.userSpecifiedCols.map { col =>
          colNamesToFields.get(normalizeFieldName(col))
        }
        if (reorder.forall(_.isDefined)) {
          resolveColumnDefault(i, reorder.flatten)
        } else {
          i
        }
      }

    case s: SetVariable if s.targetVariables.forall(_.isInstanceOf[VariableReference]) &&
        s.sourceQuery.containsPattern(UNRESOLVED_ATTRIBUTE) =>
      val expectedQuerySchema = s.targetVariables.map {
        case v: VariableReference =>
          StructField(v.identifier.name, v.dataType, v.nullable)
            .withCurrentDefaultValue(v.varDef.defaultValueSQL)
      }
      // We match the query schema with the SET variable schema by position. If the n-th
      // column of the query is the DEFAULT column, we should get the default value expression
      // defined for the n-th variable of the SET.
      s.withNewChildren(Seq(
        resolveColumnDefault(s.sourceQuery, expectedQuerySchema, identityColumns = Set.empty)))

    case _ => plan
  }

  /**
   * Resolves the column "DEFAULT" in the input query of the INSERT `i`, whose n-th column is the
   * n-th field of `expectedQuerySchema`.
   *
   * A table that accepts any schema leaves the columns that an INSERT omits to the data source,
   * which is expected to generate the values of an omitted identity column. A DEFAULT for such an
   * identity column means the generated value, so an INSERT without BY NAME or REPLACE omits the
   * column where every row of a VALUES list, or the SELECT list, directly under the INSERT gives
   * it, and the INSERT writes another column. The INSERT then lists the other columns, as if the
   * user had written that column list. Any other DEFAULT for such an identity column fails, as it
   * has no value that Spark can write.
   */
  private def resolveColumnDefault(
      i: InsertIntoStatement,
      expectedQuerySchema: Seq[StructField]): LogicalPlan = {
    val identityColumns = i.table match {
      case r: DataSourceV2Relation if r.skipSchemaResolution =>
        r.table.columns().filter(_.identityColumnSpec() != null)
          .map(col => normalizeFieldName(col.name())).toSet
      case _ => Set.empty[String]
    }
    // The rows of the input query, if it is a VALUES list or a SELECT list whose columns the
    // INSERT can omit.
    val rows = i.query match {
      case _ if identityColumns.isEmpty || i.byName || i.replaceCriteriaOpt.nonEmpty => Nil
      case inlineTable: UnresolvedInlineTable => inlineTable.rows
      case p: Project if p.child.resolved => Seq(p.projectList)
      case _ => Nil
    }
    // The positions of the identity columns that every row gives as DEFAULT.
    val omitted = expectedQuerySchema.indices.filter { n =>
      identityColumns.contains(normalizeFieldName(expectedQuerySchema(n).name)) &&
        rows.nonEmpty && rows.forall { row =>
          row.length == expectedQuerySchema.length && (row(n) match {
            case u: UnresolvedAttribute => isExplicitDefaultColumn(u)
            case _ => false
          })
        }
    }.toSet
    if (omitted.isEmpty || omitted.size == expectedQuerySchema.length) {
      i.withNewChildren(Seq(resolveColumnDefault(i.query, expectedQuerySchema, identityColumns)))
    } else {
      def kept[T](values: Seq[T]): Seq[T] =
        values.zipWithIndex.collect { case (value, n) if !omitted.contains(n) => value }
      val query = i.query match {
        case inlineTable: UnresolvedInlineTable =>
          inlineTable.copy(names = kept(inlineTable.names), rows = inlineTable.rows.map(kept(_)))
        case p: Project => p.copy(projectList = kept(p.projectList))
      }
      query.copyTagsFrom(i.query)
      val keptSchema = kept(expectedQuerySchema)
      val newInsert = i.copy(
        userSpecifiedCols = keptSchema.map(_.name),
        query = resolveColumnDefault(query, keptSchema, identityColumns))
      newInsert.copyTagsFrom(i)
      newInsert
    }
  }

  /**
   * Returns the expression of the default value of `field`, which fails if it is one of the
   * `identityColumns`, whose values the data source generates.
   */
  private def defaultValue(field: StructField, identityColumns: Set[String]): Expression = {
    if (identityColumns.contains(normalizeFieldName(field.name))) {
      throw QueryCompilationErrors.identityColumnDefaultPlacementInvalidError(field.name)
    }
    getDefaultValueExprOrNullLit(field)
  }

  /**
   * Resolves the column "DEFAULT" in [[Project]] and [[UnresolvedInlineTable]]. A column is a
   * "DEFAULT" column if all the following conditions are met:
   * 1. The expression inside project list or inline table expressions is a single
   *    [[UnresolvedAttribute]] with name "DEFAULT". This means `SELECT DEFAULT, ...` is valid but
   *    `SELECT DEFAULT + 1, ...` is not.
   * 2. The project list or inline table expressions have less elements than the expected schema.
   *    To find the default value definition, we need to find the matching column for expressions
   *    inside project list or inline table expressions. This matching is by position and it
   *    doesn't make sense if we have more expressions than the columns of expected schema.
   * 3. The plan nodes between [[Project]] and [[InsertIntoStatement]] are
   *    all unary nodes that inherit the output columns from its child.
   * 4. The plan nodes between [[UnresolvedInlineTable]] and [[InsertIntoStatement]] are either
   *    [[Project]], or [[Aggregate]], or [[SubqueryAlias]].
   *
   * @param identityColumns the normalized names of the identity columns whose values the data
   *                        source generates, for which a DEFAULT fails here. See the overload for
   *                        an [[InsertIntoStatement]].
   */
  private def resolveColumnDefault(
      plan: LogicalPlan,
      expectedQuerySchema: Seq[StructField],
      identityColumns: Set[String],
      acceptProject: Boolean = true,
      acceptInlineTable: Boolean = true): LogicalPlan = {
    plan match {
      case _: SubqueryAlias =>
        plan.mapChildren(resolveColumnDefault(
          _, expectedQuerySchema, identityColumns, acceptProject, acceptInlineTable))

      case _: GlobalLimit | _: LocalLimit | _: Offset | _: Sort if acceptProject =>
        plan.mapChildren(
          resolveColumnDefault(_, expectedQuerySchema, identityColumns, acceptInlineTable = false))

      case p: Project if acceptProject && p.child.resolved &&
          p.containsPattern(UNRESOLVED_ATTRIBUTE) &&
          p.projectList.length <= expectedQuerySchema.length =>
        val newProjectList = p.projectList.zipWithIndex.map {
          case (u: UnresolvedAttribute, i) if isExplicitDefaultColumn(u) =>
            Alias(defaultValue(expectedQuerySchema(i), identityColumns), u.name)()
          case (other, _) if containsExplicitDefaultColumn(other) =>
            throw QueryCompilationErrors
              .defaultReferencesNotAllowedInComplexExpressionsInInsertValuesList()
          case (other, _) => other
        }
        val newChild = resolveColumnDefault(
          p.child, expectedQuerySchema, identityColumns, acceptProject = false)
        val newProj = p.copy(projectList = newProjectList, child = newChild)
        newProj.copyTagsFrom(p)
        newProj

      case _: Project | _: Aggregate if acceptInlineTable =>
        plan.mapChildren(
          resolveColumnDefault(_, expectedQuerySchema, identityColumns, acceptProject = false))

      case inlineTable: UnresolvedInlineTable if acceptInlineTable &&
          inlineTable.containsPattern(UNRESOLVED_ATTRIBUTE) &&
          inlineTable.rows.forall(exprs => exprs.length <= expectedQuerySchema.length) =>
        val newRows = inlineTable.rows.map { exprs =>
          exprs.zipWithIndex.map {
            case (u: UnresolvedAttribute, i) if isExplicitDefaultColumn(u) =>
              defaultValue(expectedQuerySchema(i), identityColumns)
            case (other, _) if containsExplicitDefaultColumn(other) =>
              throw QueryCompilationErrors
                .defaultReferencesNotAllowedInComplexExpressionsInInsertValuesList()
            case (other, _) => other
          }
        }
        val newInlineTable = inlineTable.copy(rows = newRows)
        newInlineTable.copyTagsFrom(inlineTable)
        newInlineTable

      case other => other
    }
  }

  /**
   * Normalizes a schema field name suitable for use in looking up into maps keyed by schema field
   * names.
   * @param str the field name to normalize
   * @return the normalized result
   */
  private def normalizeFieldName(str: String): String = {
    if (SQLConf.get.caseSensitiveAnalysis) {
      str
    } else {
      str.toLowerCase()
    }
  }
}
