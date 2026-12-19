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
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, Generator, VariableReference}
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
      s.withNewChildren(Seq(resolveColumnDefault(
        s.sourceQuery, expectedQuerySchema, identityColumns = Set.empty, hasColumnList = false)))

    case _ => plan
  }

  /**
   * Resolves the column "DEFAULT" in the input query of the INSERT `i`, whose n-th column is the
   * n-th field of `expectedQuerySchema`.
   *
   * A DEFAULT for an identity column whose values the data source generates (see
   * `ResolveColumnDefaultInCommandInputQuery.generatedIdentityColumns`) means the generated value,
   * so the INSERT omits such a column if all the following conditions are met:
   * 1. The INSERT can have a column list: it has no BY NAME, and no REPLACE other than a REPLACE
   *    WHERE with `spark.sql.insertIntoReplaceWhereColumnList.enabled`.
   * 2. Its input query is a VALUES list, or a SELECT list whose child is resolved, directly under
   *    the INSERT, so without an alias, ORDER BY, LIMIT or OFFSET.
   * 3. Its rows all give the same number of values `w`: the number of columns of the column list
   *    of the INSERT, or, without a column list, at most the number of columns of the table that
   *    have no static partition value. The rows give values for the first `w` of these columns.
   * 4. Every row gives DEFAULT for the column, and the rows give at least one other column. A
   *    static partition value does not count.
   * The INSERT then lists the other columns among the first `w`, and is analyzed exactly like the
   * INSERT with this column list.
   *
   * Any other DEFAULT for such an identity column fails, except that an INSERT whose rows give
   * different numbers of values, are wider than the table or, with a column list, are of another
   * width than the list, or for which `failsForItsShape` holds, resolves every DEFAULT as for any
   * other table, so that it fails as it does there. A SELECT item counts as one value: an item
   * that gives several columns makes an INSERT without a column list, or with one as wide as the
   * SELECT list, fail with INSERT_COLUMN_ARITY_MISMATCH. With a column list wider than the SELECT
   * list, the DEFAULT still fails if an item may give several columns (a function call or
   * generator without an alias, a multi-alias or a star), as before functions are resolved Spark
   * cannot tell whether the list then gives each listed column. A DEFAULT after such an item is
   * matched to a column by its position in the list, as for any other table.
   */
  private def resolveColumnDefault(
      i: InsertIntoStatement,
      expectedQuerySchema: Seq[StructField]): LogicalPlan = {
    val hasColumnList = i.userSpecifiedCols.nonEmpty
    val identityColumns = ResolveColumnDefaultInCommandInputQuery.generatedIdentityColumns(i.table)
    if (identityColumns.isEmpty || failsForItsShape(i)) {
      i.withNewChildren(Seq(
        resolveColumnDefault(i.query, expectedQuerySchema, Set.empty, hasColumnList)))
    } else {
      val normalizedIdentityColumns = identityColumns.map(normalizeFieldName).toSet
      // An indexed sequence, as the fields of a wide table are looked up by position.
      val schema = expectedQuerySchema.toIndexedSeq
      omitIdentityColumns(i, schema, normalizedIdentityColumns).getOrElse {
        i.withNewChildren(Seq(
          resolveColumnDefault(i.query, schema, normalizedIdentityColumns, hasColumnList)))
      }
    }
  }

  /**
   * Returns whether the INSERT `i` fails whatever its DEFAULTs resolve to, with an error that the
   * identity handling must not replace: its column list names a column twice, it has REPLACE ON,
   * REPLACE USING or IF NOT EXISTS, which `ResolveInsertInto` rejects for a DSv2 table, or its
   * PARTITION clause names a column that is not a partition column.
   */
  private def failsForItsShape(i: InsertIntoStatement): Boolean = {
    val columnNames = i.userSpecifiedCols.map(normalizeFieldName)
    columnNames.distinct.length != columnNames.length ||
      i.replaceCriteriaOpt.exists(_.isReplaceOnOrUsing) || i.ifPartitionNotExists ||
      (i.partitionSpec.nonEmpty && (i.table match {
        case r: DataSourceV2Relation =>
          val partitionColumns = InsertionResolution.partitionColumnNames(r.table)
          !i.partitionSpec.keys.forall(name => partitionColumns.exists(conf.resolver(_, name)))
        case _ => false
      }))
  }

  /**
   * Omits the `identityColumns` that the VALUES or SELECT list of the INSERT `i` gives as DEFAULT,
   * as described for `resolveColumnDefault`, or fails where it cannot. None if it omits none.
   */
  private def omitIdentityColumns(
      i: InsertIntoStatement,
      schema: IndexedSeq[StructField],
      identityColumns: Set[String]): Option[LogicalPlan] = {
    val canHaveColumnList = !i.byName && (i.replaceCriteriaOpt.isEmpty ||
      conf.getConf(SQLConf.INSERT_INTO_REPLACE_WHERE_COLUMN_LIST_ENABLED))
    val rows = i.query match {
      case _ if !canHaveColumnList => Nil
      case inlineTable: UnresolvedInlineTable => inlineTable.rows.map(_.toIndexedSeq)
      case p: Project if p.child.resolved => Seq(p.projectList.toIndexedSeq)
      case _ => Nil
    }
    val width = rows.headOption.map(_.length).getOrElse(0)
    val hasColumnList = i.userSpecifiedCols.nonEmpty
    if (rows.isEmpty || rows.exists(_.length != width) ||
        (if (hasColumnList) width != schema.length else width > schema.length)) {
      None
    } else {
      // The positions of identity columns among the first `width` that a row gives as DEFAULT.
      val defaultPositions = (0 until width).filter { n =>
        identityColumns.contains(normalizeFieldName(schema(n).name)) &&
          rows.exists(row => isDefault(row(n)))
      }
      val invalidPosition = defaultPositions.find(n => !rows.forall(row => isDefault(row(n))))
        // The rows give no other column.
        .orElse(defaultPositions.headOption.filter(_ => defaultPositions.length == width))
      invalidPosition.foreach { n =>
        throw QueryCompilationErrors.identityColumnDefaultPlacementInvalidError(schema(n).name)
      }
      if (defaultPositions.isEmpty) {
        None
      } else {
        Some(omitColumns(i, schema.take(width), defaultPositions.toSet, identityColumns))
      }
    }
  }

  /**
   * Omits the columns at the positions `omitted` of `schema` from the INSERT `i`, whose rows give
   * the columns of `schema`, lists the remaining columns, and resolves the remaining DEFAULTs.
   */
  private def omitColumns(
      i: InsertIntoStatement,
      schema: IndexedSeq[StructField],
      omitted: Set[Int],
      identityColumns: Set[String]): InsertIntoStatement = {
    def kept[T](values: Seq[T]): Seq[T] = values.iterator.zipWithIndex.collect {
      case (value, n) if !omitted.contains(n) => value
    }.toIndexedSeq
    val query = i.query match {
      case inlineTable: UnresolvedInlineTable =>
        inlineTable.copy(names = kept(inlineTable.names), rows = inlineTable.rows.map(kept))
      case p: Project => p.copy(projectList = kept(p.projectList))
    }
    query.copyTagsFrom(i.query)
    val keptSchema = kept(schema)
    // With the column list, `InsertionResolution.createProjectForByNameQuery` writes the values by
    // name and renames the fields of a struct value by position after the fields of its column.
    // This keeps the by-position meaning of the original INSERT for nested fields, which a struct
    // passed unchanged to a write by name could change. As for the INSERT with this column list, a
    // renamed field that collides with a surplus field fails with
    // INCOMPATIBLE_DATA_FOR_TABLE.AMBIGUOUS_COLUMN_NAME.
    val newInsert = i.copy(
      userSpecifiedCols = keptSchema.map(_.name),
      query = resolveColumnDefault(query, keptSchema, identityColumns, hasColumnList = true))
    newInsert.copyTagsFrom(i)
    newInsert
  }

  private def isDefault(e: Expression): Boolean = e match {
    case u: UnresolvedAttribute => isExplicitDefaultColumn(u)
    case _ => false
  }

  /** Whether the SELECT item `e` may give several columns. One alias gives at most one column. */
  private def mayGiveSeveralColumns(e: Expression): Boolean = e match {
    case UnresolvedAlias(child, _) => mayGiveSeveralColumns(child)
    case _: MultiAlias | _: Star | _: Generator | _: UnresolvedFunction => true
    case _ => false
  }

  /**
   * Returns the expression of the default value of `field`, which fails if it is one of the
   * `identityColumns`, whose values the data source generates. Failing keeps such a DEFAULT from
   * resolving to NULL or to another explicit value, which the data source would store or reject.
   * `spark.sql.legacy.identityColumnDefaultAsNull` restores the resolution to NULL.
   */
  private def defaultValue(field: StructField, identityColumns: Set[String]): Expression = {
    if (identityColumns.contains(normalizeFieldName(field.name))) {
      throw QueryCompilationErrors.identityColumnDefaultPlacementInvalidError(field.name)
    }
    getDefaultValueExprOrNullLit(field)
  }

  /**
   * Returns the `identityColumns` for which a DEFAULT fails in rows that give the numbers of values
   * `widths`, or none if the rows fail for their shape anyway: if they give different numbers of
   * values or, with a column list, another number than `expectedWidth`, the width of the list.
   */
  private def identityColumnsFor(
      widths: Seq[Int],
      expectedWidth: Int,
      identityColumns: Set[String],
      hasColumnList: Boolean): Set[String] = {
    lazy val distinctWidths = widths.distinct
    if (identityColumns.isEmpty || distinctWidths.length > 1 ||
        (hasColumnList && distinctWidths.exists(_ != expectedWidth))) {
      Set.empty
    } else {
      identityColumns
    }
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
   * @param identityColumns the normalized names of the identity columns for which a DEFAULT fails
   *                        here, unless the rows fail for their shape anyway.
   * @param hasColumnList whether the expected schema is the column list of an INSERT.
   */
  private def resolveColumnDefault(
      plan: LogicalPlan,
      expectedQuerySchema: Seq[StructField],
      identityColumns: Set[String],
      hasColumnList: Boolean,
      acceptProject: Boolean = true,
      acceptInlineTable: Boolean = true): LogicalPlan = {
    plan match {
      case _: SubqueryAlias =>
        plan.mapChildren(resolveColumnDefault(
          _, expectedQuerySchema, identityColumns, hasColumnList, acceptProject, acceptInlineTable))

      case _: GlobalLimit | _: LocalLimit | _: Offset | _: Sort if acceptProject =>
        plan.mapChildren(resolveColumnDefault(
          _, expectedQuerySchema, identityColumns, hasColumnList, acceptInlineTable = false))

      case p: Project if acceptProject && p.child.resolved &&
          p.containsPattern(UNRESOLVED_ATTRIBUTE) &&
          p.projectList.length <= expectedQuerySchema.length =>
        // A narrower list fails for its shape only if no item may give several columns.
        val identity = identityColumnsFor(Seq(p.projectList.length), expectedQuerySchema.length,
          identityColumns, hasColumnList && !p.projectList.exists(mayGiveSeveralColumns))
        val newProjectList = p.projectList.zipWithIndex.map {
          case (u: UnresolvedAttribute, i) if isExplicitDefaultColumn(u) =>
            Alias(defaultValue(expectedQuerySchema(i), identity), u.name)()
          case (other, _) if containsExplicitDefaultColumn(other) =>
            throw QueryCompilationErrors
              .defaultReferencesNotAllowedInComplexExpressionsInInsertValuesList()
          case (other, _) => other
        }
        val newChild = resolveColumnDefault(
          p.child, expectedQuerySchema, identityColumns, hasColumnList, acceptProject = false)
        val newProj = p.copy(projectList = newProjectList, child = newChild)
        newProj.copyTagsFrom(p)
        newProj

      case _: Project | _: Aggregate if acceptInlineTable =>
        plan.mapChildren(resolveColumnDefault(
          _, expectedQuerySchema, identityColumns, hasColumnList, acceptProject = false))

      case inlineTable: UnresolvedInlineTable if acceptInlineTable &&
          inlineTable.containsPattern(UNRESOLVED_ATTRIBUTE) &&
          inlineTable.rows.forall(exprs => exprs.length <= expectedQuerySchema.length) =>
        val identity = identityColumnsFor(inlineTable.rows.map(_.length),
          expectedQuerySchema.length, identityColumns, hasColumnList)
        val newRows = inlineTable.rows.map { exprs =>
          exprs.zipWithIndex.map {
            case (u: UnresolvedAttribute, i) if isExplicitDefaultColumn(u) =>
              defaultValue(expectedQuerySchema(i), identity)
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

object ResolveColumnDefaultInCommandInputQuery {
  /**
   * Returns the names of the identity columns that the relation `table` reports through
   * `Column.identityColumnSpec()` if it accepts any schema: Spark leaves the columns that a write
   * omits to its data source, which generates their values, so Spark has no value to write for a
   * DEFAULT of these columns. None with `spark.sql.legacy.identityColumnDefaultAsNull`.
   */
  private[analysis] def generatedIdentityColumns(table: LogicalPlan): Seq[String] = table match {
    case r: DataSourceV2Relation if r.skipSchemaResolution &&
        !SQLConf.get.getConf(SQLConf.LEGACY_IDENTITY_COLUMN_DEFAULT_AS_NULL) =>
      r.table.columns().toSeq.filter(_.identityColumnSpec() != null).map(_.name())
    case _ => Nil
  }
}
