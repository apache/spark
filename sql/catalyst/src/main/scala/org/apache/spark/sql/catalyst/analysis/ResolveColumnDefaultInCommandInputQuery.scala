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
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Expression, ExprId, Generator, GeneratorItem, NamedExpression, PipeExpression, Unevaluable, VariableReference}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.trees.TreePattern.{TreePattern, UNRESOLVED_ATTRIBUTE}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns.{getDefaultValueExprOrNullLit, isExplicitDefaultColumn}
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, Metadata, StructField}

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

  /**
   * Resolves the column "DEFAULT" in the input query of the INSERT or SET VARIABLE `plan`.
   * `hasParameterizedQuery` is whether the plan that `ResolveReferences` analyzes holds a
   * parameterized query, with which `BindParameters` can still bind the parameter markers of
   * `plan` on a later pass.
   */
  def apply(plan: LogicalPlan, hasParameterizedQuery: Boolean): LogicalPlan = plan match {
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
        resolveColumnDefault(i, expectedQuerySchema, hasParameterizedQuery)
      } else {
        val colNamesToFields: Map[String, StructField] = expectedQuerySchema.map { field =>
          normalizeFieldName(field.name) -> field
        }.toMap
        val reorder = i.userSpecifiedCols.map { col =>
          colNamesToFields.get(normalizeFieldName(col))
        }
        if (reorder.forall(_.isDefined)) {
          resolveColumnDefault(i, reorder.flatten, hasParameterizedQuery)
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
   *    the INSERT, so without an alias, ORDER BY, SORT BY, LIMIT or OFFSET. The list of an
   *    aggregation without grouping, which `GlobalAggregates` makes of a SELECT list with
   *    aggregate functions, is a SELECT list.
   * 3. Its rows all give the same number of values `w`: the number of columns of the column list
   *    of the INSERT, or, without a column list, at most the number of columns of the table that
   *    have no static partition value. The rows give values for the first `w` of these columns.
   * 4. Every row gives DEFAULT for the column, and the rows give at least one other column. A
   *    static partition value does not count.
   * The INSERT then lists the other columns among the first `w`, and is analyzed exactly like the
   * INSERT with this column list.
   *
   * A SELECT item gives one value for each column of its generator, if it is a resolved one, and
   * one value otherwise, so each DEFAULT of a SELECT list maps to the column that it gives once
   * generators are expanded. While `columnsMayChange` holds for the query, the rule decides on a
   * later pass of the analyzer, and until then it holds every DEFAULT of the list as an
   * [[UnresolvedDefaultColumn]] (see `holdDefaults`), which no other rule resolves, so that no
   * alias or generator column named `default` that appears in the meantime can capture it.
   *
   * Any other DEFAULT for such an identity column fails, except that an INSERT whose rows give
   * different numbers of values, are wider than the table or, with a column list, are of another
   * width than the list, or for which `failsForItsShape` holds, resolves its DEFAULTs as for any
   * other table, so that it fails as it does there. A DEFAULT nested in an expression fails as for
   * any other table. In a VALUES list under a SELECT list other than a single `*`, or under an
   * aggregation, which decides which column each value gives, every DEFAULT fails if that list
   * writes such an identity column, or may write it as one of its items may give several columns,
   * see `valuesColumnUnder`.
   *
   * @param hasParameterizedQuery whether a parameterized query can still bind the parameter markers
   *                              of the INSERT, see `neverResolves`.
   */
  private def resolveColumnDefault(
      i: InsertIntoStatement,
      expectedQuerySchema: Seq[StructField],
      hasParameterizedQuery: Boolean): LogicalPlan = {
    val hasColumnList = i.userSpecifiedCols.nonEmpty
    val identityColumns = ResolveColumnDefaultInCommandInputQuery.generatedIdentityColumns(i.table)
    if (identityColumns.isEmpty || failsForItsShape(i)) {
      i.withNewChildren(Seq(
        resolveColumnDefault(i.query, expectedQuerySchema, Set.empty, hasColumnList)))
    } else if (columnsMayChange(i.query, hasParameterizedQuery)) {
      i.withNewChildren(Seq(holdDefaults(i.query)))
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
   * identity handling must not replace: its column list names a column twice, or its PARTITION
   * clause names a column that is not a partition column.
   */
  private def failsForItsShape(i: InsertIntoStatement): Boolean = {
    val columnNames = i.userSpecifiedCols.map(normalizeFieldName)
    columnNames.distinct.length != columnNames.length ||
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
    val canHaveColumnList = !i.byName && i.replaceCriteriaOpt.forall(_.isReplaceWhere &&
      conf.getConf(SQLConf.INSERT_INTO_REPLACE_WHERE_COLUMN_LIST_ENABLED))
    // The values of each row, at the positions of the columns that they give.
    val rows = (i.query match {
      case _ if !canHaveColumnList => Nil
      case inlineTable: UnresolvedInlineTable => inlineTable.rows
      case query => selectList(query).map(_.flatMap(e => Seq.fill(columnCount(e))(e))).toSeq
    }).map(_.toIndexedSeq)
    val width = rows.headOption.map(_.length).getOrElse(0)
    val hasColumnList = i.userSpecifiedCols.nonEmpty
    if (rows.isEmpty || rows.exists(_.length != width) ||
        (if (hasColumnList) width != schema.length else width > schema.length)) {
      None
    } else {
      checkNoNestedDefault(rows.flatten)
      // The positions of identity columns among the first `width` that a row gives as DEFAULT.
      val defaultPositions = (0 until width).filter { n =>
        identityColumns.contains(normalizeFieldName(schema(n).name)) &&
          rows.exists(row => isDefault(row(n)))
      }
      val invalidPosition = defaultPositions.find(n => !rows.forall(row => isDefault(row(n))))
        // The rows give no other column.
        .orElse(defaultPositions.headOption.filter(_ => defaultPositions.length == width))
      invalidPosition.foreach { n =>
        throw QueryCompilationErrors.identityColumnDefaultInInsertError(schema(n).name)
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
    // A SELECT list without its items at omitted positions, which are DEFAULTs of one column.
    def keptItems(list: Seq[NamedExpression]): Seq[NamedExpression] =
      list.zip(columnPositions(list)).collect { case (e, n) if !omitted.contains(n) => e }
    val query = i.query match {
      case inlineTable: UnresolvedInlineTable =>
        inlineTable.copy(names = kept(inlineTable.names), rows = inlineTable.rows.map(kept))
      case p: Project => p.copy(projectList = keptItems(p.projectList))
      case a: Aggregate => a.copy(aggregateExpressions = keptItems(a.aggregateExpressions))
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

  /** Whether `e` is a DEFAULT, also one that the rule holds as an [[UnresolvedDefaultColumn]]. */
  private def isDefault(e: Expression): Boolean = e match {
    case u: UnresolvedAttribute => isExplicitDefaultColumn(u)
    case _: UnresolvedDefaultColumn => true
    case _ => false
  }

  /** Whether `e` is or has a DEFAULT, other than in the plan of a subquery expression. */
  private def containsDefault(e: Expression): Boolean = e.exists(isDefault)

  /** Fails if one of `values` has a DEFAULT nested in an expression, as for any other table. */
  private def checkNoNestedDefault(values: Seq[Expression]): Unit = {
    if (values.exists(e => !isDefault(e) && containsDefault(e))) {
      throw QueryCompilationErrors
        .defaultReferencesNotAllowedInComplexExpressionsInInsertValuesList()
    }
  }

  /**
   * The SELECT list of `plan` if it is a [[Project]], or an [[Aggregate]] without grouping, which
   * `GlobalAggregates` makes of a SELECT list with aggregate functions, and its child is resolved.
   */
  private def selectList(plan: LogicalPlan): Option[Seq[NamedExpression]] = plan match {
    case Project(list, child) if child.resolved => Some(list)
    case Aggregate(Nil, list, child, _) if child.resolved => Some(list)
    case _ => None
  }

  /**
   * The SELECT item `e` without its alias, if it has one, and without the [[PipeExpression]] that
   * the parser puts under the alias of an item of a pipe operator, such as `|> SELECT`.
   */
  private def unaliased(e: Expression): Expression = {
    def withoutPipeExpression(child: Expression): Expression = child match {
      case PipeExpression(expression, _, _) => expression
      case _ => child
    }
    e match {
      case Alias(child, _) => withoutPipeExpression(child)
      case UnresolvedAlias(child, _) => withoutPipeExpression(child)
      case MultiAlias(child, _) => withoutPipeExpression(child)
      case _ => e
    }
  }

  /** The generator of the SELECT item `e`, if it is a resolved one. */
  private def resolvedGenerator(e: Expression): Option[Generator] = unaliased(e) match {
    // `GeneratorOuter` is never resolved, so the generator that it wraps is tested instead.
    case GeneratorItem(g, _, _) if g.resolved => Some(g)
    case _ => None
  }

  /**
   * The number of columns that the SELECT item `e` gives once generators are expanded: one for
   * each field of the element schema of a resolved generator, and one for any other item.
   */
  private def columnCount(e: Expression): Int = resolvedGenerator(e).fold(1)(_.elementSchema.length)

  /**
   * The position of the first column that each item of the SELECT list `list` gives once
   * generators are expanded, followed by the number of columns that the list gives.
   */
  private def columnPositions(list: Seq[Expression]): Seq[Int] =
    list.scanLeft(0)(_ + columnCount(_))

  /** Whether `plan` is a node that the SELECT list of a query can be under for this rule. */
  private def isAboveSelectList(plan: LogicalPlan): Boolean = plan match {
    case _: SubqueryAlias | _: GlobalLimit | _: LocalLimit | _: Offset | _: Sort => true
    case _ => false
  }

  /**
   * Whether the SELECT list of the query `plan`, under its sort, limits and subquery aliases, has
   * a DEFAULT and may still change the columns that it gives, as one of its items, without its
   * alias and the [[PipeExpression]] of a pipe operator, may still turn out to be a generator on a
   * later pass of the analyzer:
   * 1. A function call that `ResolveFunctions` can resolve: one that refers to nothing that never
   *    resolves (see `neverResolves`), or, in the list of a [[Project]] that has a resolved
   *    generator, any one, as it may refer to the output of the generator, which it resolves
   *    against once `ExtractGenerator` pulls the generator out of the list. `ExtractGenerator`
   *    does so in the same pass, so the wait ends. In an aggregation, it does not before the other
   *    items are resolved.
   * 2. A function call through the IDENTIFIER clause whose identifier refers to nothing that never
   *    resolves, which `ResolveIdentifierClause` replaces with the call that the identifier names.
   * Any other item gives the same number of columns once it is resolved: `ResolveReferences`
   * expands a `*` before it calls this rule. A call or identifier that refers to something that
   * never resolves, such as an unresolved column other than an optional reference that resolves to
   * NULL, or a parameter marker that no parameterized query can bind, makes the INSERT fail as for
   * any other table. A call over an optional reference that resolves to NULL keeps the INSERT
   * waiting through the fixed point of the "Resolution" batch, until `ResolveOptionalReferences`
   * replaces the reference with NULL and resolves the plan again. While the INSERT waits, the rule
   * holds the DEFAULTs of the list (see `holdDefaults`), and a call over a held DEFAULT never
   * resolves, so it does not keep the INSERT waiting.
   */
  @scala.annotation.tailrec
  private def columnsMayChange(plan: LogicalPlan, hasParameterizedQuery: Boolean): Boolean =
    plan match {
      case _ if isAboveSelectList(plan) =>
        columnsMayChange(plan.children.head, hasParameterizedQuery)
      case _ => selectList(plan).exists { list =>
        lazy val waitsForGeneratorOutput =
          plan.isInstanceOf[Project] && list.exists(resolvedGenerator(_).isDefined)
        def neverResolvesInList(e: Expression): Boolean =
          neverResolves(e, plan, hasParameterizedQuery)
        list.exists(isDefault) && list.exists { e =>
          unaliased(e) match {
            case f: UnresolvedFunction =>
              !f.exists(neverResolvesInList) || waitsForGeneratorOutput
            case w: ExpressionWithUnresolvedIdentifier =>
              !w.identifierExpr.exists(neverResolvesInList)
            case _ => false
          }
        }
      }
    }

  /**
   * Whether `e`, an expression in an item of the SELECT list of `operator`, a [[Project]] or an
   * [[Aggregate]] whose child is resolved, never resolves on a later pass of the analyzer, so that
   * a function call or an IDENTIFIER clause that refers to it never resolves either:
   * 1. A DEFAULT, which only this rule resolves, also one that it holds as an
   *    [[UnresolvedDefaultColumn]].
   * 2. An unresolved column, unless it is an optional reference that `ResolveOptionalReferences`
   *    replaces with NULL after the "Resolution" batch: one whose first name part that matches
   *    nothing in the input of the list is optional, as `OptionalReferences.resolvesToNull`
   *    decides with the input that `ResolveOptionalReferences` matches it against.
   * 3. A parameter marker, unless the plan that `ResolveReferences` analyzes holds a parameterized
   *    query (`hasParameterizedQuery`), the only node with which `BindParameters` binds a marker,
   *    or it is an optional named marker, which `ResolveOptionalReferences` replaces with NULL.
   */
  private def neverResolves(
      e: Expression,
      operator: LogicalPlan,
      hasParameterizedQuery: Boolean): Boolean = e match {
    case _ if isDefault(e) => true
    case u: UnresolvedAttribute =>
      val optionalNamePartIndices = OptionalReferences.optionalNamePartIndices(u)
      lazy val variableResolution =
        new VariableResolution(catalogManager.tempVariableManager, catalogManager)
      optionalNamePartIndices.isEmpty || !OptionalReferences.resolvesToNull(
        nameParts = u.nameParts,
        optionalNamePartIndices = optionalNamePartIndices,
        attributeGroups = optionalReferenceAttributeGroups(operator),
        resolver = conf.resolver,
        isVariableQualifier =
          variableResolution.isVariableQualifier(_, includeScopeLabels = canResolveScopeLabels))
    case p: NamedParameter if OptionalReferences.isOptional(p) => false
    case _: Parameter => !hasParameterizedQuery
    case _ => false
  }

  /**
   * The groups of attributes that `ResolveOptionalReferences` matches an optional reference in the
   * SELECT list of `operator`, a [[Project]] or an [[Aggregate]], against, see its
   * `visibleAttributeGroups`: the output and the metadata output of the children of `operator`,
   * and then the attributes of the outer query of a subquery.
   */
  private def optionalReferenceAttributeGroups(operator: LogicalPlan): Seq[Seq[Attribute]] = {
    def namedAttributes(plan: LogicalPlan): Seq[Attribute] = plan.output ++ plan.metadataOutput
    val outerAttributeGroups = AnalysisContext.get.outerPlan.toSeq
      .flatMap(ColumnResolutionHelper.outerReferenceSources)
      .map(_.children.flatMap(namedAttributes))
    operator.children.flatMap(namedAttributes) +: outerAttributeGroups
  }

  /**
   * Whether a label of a SQL script can qualify a name, as `ResolveOptionalReferences` decides it:
   * not in the query of a view that is read or defined, nor in the body of a persistent SQL
   * function that is called or created.
   */
  private def canResolveScopeLabels: Boolean = {
    val context = AnalysisContext.get
    context.catalogAndNamespace.isEmpty && !context.isViewDefinition &&
      !context.isPersistentSQLFunctionBody
  }

  /**
   * Holds every DEFAULT of the SELECT list that `columnsMayChange` tests in the query `plan`, a
   * bare one and one nested in an expression, other than in the plan of a subquery expression, as
   * an [[UnresolvedDefaultColumn]] with the name, origin and tags of the DEFAULT, which only this
   * rule resolves. While the rule waits, other rules resolve the names of the list on each pass,
   * where a DEFAULT could otherwise bind to a name that appears in the meantime: as a lateral
   * column alias to the alias that `ResolveAliases` gives an earlier unaliased 'default' literal,
   * or to a column named `default` that `ExtractGenerator` adds below the list. Returns `plan`
   * itself if it has no DEFAULT left to hold, so that the analyzer reaches its fixed point.
   */
  private def holdDefaults(plan: LogicalPlan): LogicalPlan = {
    def hold(list: Seq[NamedExpression]): Seq[NamedExpression] = list.map { item =>
      item.transformUpWithPruning(_.containsPattern(UNRESOLVED_ATTRIBUTE)) {
        case u: UnresolvedAttribute if isExplicitDefaultColumn(u) =>
          CurrentOrigin.withOrigin(u.origin) {
            val held = UnresolvedDefaultColumn(u.nameParts)
            held.copyTagsFrom(u)
            held
          }
      }.asInstanceOf[NamedExpression]
    }
    val newPlan = CurrentOrigin.withOrigin(plan.origin) {
      plan match {
        case _ if isAboveSelectList(plan) =>
          plan.withNewChildren(Seq(holdDefaults(plan.children.head)))
        case p: Project if selectList(p).isDefined => p.copy(projectList = hold(p.projectList))
        case a: Aggregate if selectList(a).isDefined =>
          a.copy(aggregateExpressions = hold(a.aggregateExpressions))
        case other => other
      }
    }
    if (newPlan.fastEquals(plan)) {
      plan
    } else {
      newPlan.copyTagsFrom(plan)
      newPlan
    }
  }

  /**
   * Returns the expression of the default value of `field`, which fails if it is one of the
   * `identityColumns`, whose values the data source generates. Failing keeps such a DEFAULT from
   * resolving to NULL or to another explicit value, which the data source would store or reject.
   * `spark.sql.legacy.resolveIdentityColumnDefaultToNull` restores the resolution to NULL.
   */
  private def defaultValue(field: StructField, identityColumns: Set[String]): Expression = {
    if (identityColumns.contains(normalizeFieldName(field.name))) {
      throw QueryCompilationErrors.identityColumnDefaultInInsertError(field.name)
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
   * Resolves the DEFAULTs of the SELECT list `list`, whose n-th column is the n-th field of
   * `expectedQuerySchema`, unless the list gives more columns. See `resolveColumnDefault` for the
   * other parameters.
   */
  private def resolveSelectList(
      list: Seq[NamedExpression],
      expectedQuerySchema: Seq[StructField],
      identityColumns: Set[String],
      hasColumnList: Boolean): Seq[NamedExpression] = {
    val positions = if (identityColumns.isEmpty) 0 to list.length else columnPositions(list)
    if (positions.last > expectedQuerySchema.length) {
      list
    } else {
      val identity = identityColumnsFor(
        Seq(positions.last), expectedQuerySchema.length, identityColumns, hasColumnList)
      if (identity.nonEmpty) checkNoNestedDefault(list)
      list.zip(positions).map {
        // A DEFAULT, also one that the rule holds as an `UnresolvedDefaultColumn`.
        case (default, n) if isDefault(default) =>
          Alias(defaultValue(expectedQuerySchema(n), identity), default.name)()
        case (other, _) if containsDefault(other) =>
          throw QueryCompilationErrors
            .defaultReferencesNotAllowedInComplexExpressionsInInsertValuesList()
        case (other, _) => other
      }
    }
  }

  /**
   * Whether the SELECT item `e` may give several columns once it is resolved: a star, a
   * multi-alias, or a generator, a function call or a call through the IDENTIFIER clause without
   * an alias of its own, as such a call may turn out to be a generator, also under the
   * [[PipeExpression]] of a pipe operator. An item with an alias of one name gives one column.
   */
  private def mayGiveSeveralColumns(e: Expression): Boolean = e match {
    case UnresolvedAlias(child, _) => mayGiveSeveralColumns(child)
    case PipeExpression(child, _, _) => mayGiveSeveralColumns(child)
    // `GeneratorOuter` is a `Generator`.
    case _: MultiAlias | _: Star | _: Generator | _: UnresolvedFunction |
        _: ExpressionWithUnresolvedIdentifier => true
    case _ => false
  }

  /**
   * Returns the identity columns with which to resolve a VALUES list below the SELECT list or the
   * aggregation `plan`, and the field of `expectedQuerySchema` that every DEFAULT of the VALUES
   * list stands for. A single unqualified `*` keeps the positions of the values and the
   * `valuesColumn` of a list above it. Any other list decides which column each value gives, so a
   * DEFAULT there may give any column that the list writes:
   * 1. The list whose items are the columns of the INSERT (`isInsertList`) writes as many columns
   *    as it has items if none of its items may give several columns (see
   *    `mayGiveSeveralColumns`): the first ones of `expectedQuerySchema`, or all of them if the
   *    list is wider, as Spark passes all its values to a table that accepts any schema. Every
   *    DEFAULT stands for the first identity column among them, and without one, the VALUES list is
   *    resolved as for any other table. So it is if the INSERT has a column list of another width,
   *    as the INSERT then fails with INSERT_COLUMN_ARITY_MISMATCH.
   * 2. Otherwise, the list may write any column, or it is under another SELECT list, which decides
   *    which column each of its values gives, so every DEFAULT stands for the first identity column
   *    of `expectedQuerySchema`. A list above passes no identity columns down if it writes none.
   */
  private def valuesColumnUnder(
      plan: LogicalPlan,
      expectedQuerySchema: Seq[StructField],
      identityColumns: Set[String],
      hasColumnList: Boolean,
      isInsertList: Boolean,
      valuesColumn: Option[StructField]): (Set[String], Option[StructField]) = {
    def firstIdentityColumn(fields: Seq[StructField]): Option[StructField] =
      fields.find(f => identityColumns.contains(normalizeFieldName(f.name)))
    val items = plan match {
      case p: Project => p.projectList
      case a: Aggregate => a.aggregateExpressions
    }
    plan match {
      case Project(Seq(UnresolvedStar(None)), _) => (identityColumns, valuesColumn)
      case _ if !isInsertList || items.exists(mayGiveSeveralColumns) =>
        (identityColumns, firstIdentityColumn(expectedQuerySchema))
      case _ if hasColumnList && items.length != expectedQuerySchema.length => (Set.empty, None)
      case _ =>
        firstIdentityColumn(expectedQuerySchema.take(items.length)) match {
          case Some(field) => (identityColumns, Some(field))
          case None => (Set.empty, None)
        }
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
   * @param identityColumns the normalized names of the identity columns whose values the data
   *                        source generates, for which a DEFAULT fails here unless the rows fail
   *                        for their shape anyway, or none for any other table. With some, the
   *                        position of a SELECT item is that of the first column it gives once
   *                        generators are expanded, and the list of an [[Aggregate]] without
   *                        grouping counts as a SELECT list.
   * @param hasColumnList whether the expected schema is the column list of an INSERT.
   * @param valuesColumn the field of `expectedQuerySchema` that every DEFAULT of a VALUES list
   *                     under `plan` stands for, if a SELECT list above it decides which column
   *                     each value gives: the first of the `identityColumns` that the list writes,
   *                     or may write, see `valuesColumnUnder`, so that the DEFAULT fails unless
   *                     the rows fail for their shape anyway.
   */
  private def resolveColumnDefault(
      plan: LogicalPlan,
      expectedQuerySchema: Seq[StructField],
      identityColumns: Set[String],
      hasColumnList: Boolean,
      acceptProject: Boolean = true,
      acceptInlineTable: Boolean = true,
      valuesColumn: Option[StructField] = None): LogicalPlan = {
    plan match {
      case _: SubqueryAlias =>
        plan.mapChildren(resolveColumnDefault(_, expectedQuerySchema, identityColumns,
          hasColumnList, acceptProject, acceptInlineTable, valuesColumn))

      case _: GlobalLimit | _: LocalLimit | _: Offset | _: Sort if acceptProject =>
        plan.mapChildren(resolveColumnDefault(
          _, expectedQuerySchema, identityColumns, hasColumnList, acceptInlineTable = false))

      case p: Project if acceptProject && p.child.resolved &&
          p.containsPattern(UNRESOLVED_ATTRIBUTE) =>
        val newProj = p.copy(projectList = resolveSelectList(
          p.projectList, expectedQuerySchema, identityColumns, hasColumnList))
        newProj.copyTagsFrom(p)
        newProj

      case a @ Aggregate(Nil, aggregates, child, _) if identityColumns.nonEmpty &&
          acceptProject && child.resolved && a.containsPattern(UNRESOLVED_ATTRIBUTE) =>
        val newAgg = a.copy(aggregateExpressions = resolveSelectList(
          aggregates, expectedQuerySchema, identityColumns, hasColumnList))
        newAgg.copyTagsFrom(a)
        newAgg

      case _: Project | _: Aggregate if acceptInlineTable =>
        // A SELECT list other than a single `*`, or an aggregation, decides which column each value
        // of a VALUES list below it gives, so there a DEFAULT may give any column that it writes.
        val (identity, column) = valuesColumnUnder(plan, expectedQuerySchema, identityColumns,
          hasColumnList, isInsertList = acceptProject, valuesColumn)
        plan.mapChildren(resolveColumnDefault(_, expectedQuerySchema, identity,
          hasColumnList, acceptProject = false, valuesColumn = column))

      case inlineTable: UnresolvedInlineTable if acceptInlineTable &&
          inlineTable.containsPattern(UNRESOLVED_ATTRIBUTE) &&
          inlineTable.rows.forall(exprs => exprs.length <= expectedQuerySchema.length) =>
        // Under a SELECT list that gives the columns, the width of the column list does not apply.
        val identity = identityColumnsFor(inlineTable.rows.map(_.length),
          expectedQuerySchema.length, identityColumns, hasColumnList && valuesColumn.isEmpty)
        if (identity.nonEmpty) checkNoNestedDefault(inlineTable.rows.flatten)
        val newRows = inlineTable.rows.map { exprs =>
          exprs.zipWithIndex.map {
            case (default, i) if isDefault(default) =>
              defaultValue(
                valuesColumn.filter(_ => identity.nonEmpty).getOrElse(expectedQuerySchema(i)),
                identity)
            case (other, _) if containsDefault(other) =>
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
   * DEFAULT of these columns. None with `spark.sql.legacy.resolveIdentityColumnDefaultToNull`.
   */
  private[analysis] def generatedIdentityColumns(table: LogicalPlan): Seq[String] = table match {
    case r: DataSourceV2Relation if r.skipSchemaResolution &&
        !SQLConf.get.getConf(SQLConf.LEGACY_RESOLVE_IDENTITY_COLUMN_DEFAULT_TO_NULL) =>
      r.table.columns().toSeq.filter(_.identityColumnSpec() != null).map(_.name())
    case _ => Nil
  }
}

/**
 * A DEFAULT of a SELECT list that [[ResolveColumnDefaultInCommandInputQuery]] waits on for an item
 * that may still turn out to be a generator, which only that rule resolves, as the DEFAULT that it
 * stands for, once the wait ends. Meanwhile, the rules that resolve names resolve only an
 * [[UnresolvedAttribute]], so they leave this alone: column resolution, lateral column aliases,
 * outer references, variables and optional references. So a DEFAULT cannot bind to a lateral
 * column alias named `default` that `ResolveAliases` gives an earlier item, or to a column named
 * `default` that `ExtractGenerator` adds below the list.
 *
 * It has the name, the SQL text and the string of the DEFAULT, and the rule gives it the origin
 * and the tags of the DEFAULT, so that an INSERT that never resolves fails in `CheckAnalysis`
 * with UNRESOLVED_COLUMN for the DEFAULT, with the same suggestions and query context. Its tree
 * pattern is UNRESOLVED_ATTRIBUTE: the rules that resolve names prune their traversals with it
 * and then match [[UnresolvedAttribute]] alone, and the rule finds its DEFAULTs with it.
 */
private[analysis] case class UnresolvedDefaultColumn(nameParts: Seq[String])
  extends Attribute with Unevaluable {

  override def name: String = UnresolvedAttribute(nameParts).name
  override def sql: String = UnresolvedAttribute(nameParts).sql
  override def toString: String = UnresolvedAttribute(nameParts).toString

  override def exprId: ExprId = throw new UnresolvedException("exprId")
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override def qualifier: Seq[String] = throw new UnresolvedException("qualifier")
  override lazy val resolved = false

  override def newInstance(): UnresolvedDefaultColumn = this
  override def withNullability(newNullability: Boolean): UnresolvedDefaultColumn = this
  override def withQualifier(newQualifier: Seq[String]): UnresolvedDefaultColumn = this
  override def withName(newName: String): UnresolvedDefaultColumn = copy(nameParts = Seq(newName))
  override def withMetadata(newMetadata: Metadata): UnresolvedDefaultColumn = this
  override def withExprId(newExprId: ExprId): UnresolvedDefaultColumn = this
  override def withDataType(newType: DataType): UnresolvedDefaultColumn = this
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_ATTRIBUTE)
}
