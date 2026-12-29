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

package org.apache.spark.sql.catalyst.analysis.resolver

import java.util.{ArrayDeque, ArrayList, HashMap, HashSet, LinkedHashMap}

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.spark.SparkException
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.analysis.{
  ExpandStarParameters,
  LiteralFunctionResolution,
  OptionalReferences,
  Resolver => NameComparator,
  Star,
  UnresolvedAttribute,
  UnresolvedStarBase,
  VariableResolution
}
import org.apache.spark.sql.catalyst.catalog.TempVariableManager
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeSeq,
  AttributeSet,
  Expression,
  ExprId,
  ExtractValue,
  NamedExpression,
  OuterReference
}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  CollectMetrics,
  LateralJoin,
  LogicalPlan,
  Project
}
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{Metadata, MetadataBuilder}

/**
 * The [[NameScope]] is used to control the resolution of names (table, column, alias identifiers).
 * It's a part of the [[Resolver]]'s state, and is used to manage the output of SQL query/DataFrame
 * program operators.
 *
 * The [[NameScope]] output is immutable. If it's necessary to update the output,
 * [[NameScopeStack]] methods are used ([[overwriteCurrent]] or [[pushScope]]). The
 * [[NameScope]] is always used through the [[NameScopeStack]].
 *
 * The resolution of identifiers is case-insensitive.
 *
 * Name resolution priority is as follows:
 *
 *  1. Resolution of local references:
 *    - column reference
 *    - parameterless function reference
 *    - struct field or map key reference
 *  2. Resolution of lateral column aliases (if enabled).
 *  3. In the context of [[Aggregate]]: resolution of names in grouping expressions list referencing
 *     aliases in aggregate expressions.
 *  4. Resolution of outer references.
 *  5. Resolution of temporary and scripting variables.
 *
 *  Following examples showcase the priority of name resolution:
 *
 *  {{{ SELECT 1 AS col1, col1 FROM VALUES (2) }}}
 *
 * Because column resolution has a higher priority than LCA resolution, the result will be [1, 2]
 * and not [1, 1].
 *
 * {{{
 * CREATE TABLE t AS SELECT col1 as current_date FROM VALUES (2);
 *
 * SELECT
 *  1 AS current_timestamp,
 *  current_timestamp,
 *  current_date
 * FROM
 *  foo;
 * }}}
 *
 * Result of the previous SELECT will be: [1, 2025-02-13T07:55:26.206+00:00, 2]. As can be seen,
 * because of resolution precedence, current_date is resolved as a table column, but
 * current_timestamp is resolved as a function without parenthesis instead of a lateral column
 * reference.
 *
 * Approximate tree of [[NameScope]] manipulations is shown in the following example:
 *
 * {{{
 * CREATE TABLE IF NOT EXISTS t1 (col1 INT, col2 INT, col3 STRING);
 *
 * SELECT
 *   col1, col2 as alias1
 * FROM
 *   (SELECT * FROM VALUES (1, 2))
 *   UNION
 *   (SELECT t2.col1, t2.col2 FROM (SELECT col1, col2 FROM t1) AS t2)
 * ;
 * }}}
 *
 * ->
 *
 * {{{
 * unionAttributes = pushScope {
 *   lhsOutput = pushScope {
 *     expandedStar = pushScope {
 *       scopes.overwriteCurrent(localRelation.output)
 *       scope.expandStar(star)
 *     }
 *     scopes.overwriteCurrent(expandedStar)
 *     scope.output
 *   }
 *   rhsOutput = pushScope {
 *     subqueryAttributes = pushScope {
 *       scopes.overwriteCurrent(t1.output)
 *       scopes.overwriteCurrent(prependQualifier(scope.output, "t2"))
 *       [scope.matchMultiPartName("t2", "col1"), scope.matchMultiPartName("t2", "col2")]
 *     }
 *     scopes.overwriteCurrent(subqueryAttributes)
 *     scope.output
 *   }
 *   scopes.overwriteCurrent(coerce(lhsOutput, rhsOutput))
 *   [scope.matchMultiPartName("col1"), alias(scope.matchMultiPartName("col2"), "alias1")]
 * }
 * scopes.overwriteCurrent(unionAttributes)
 * }}}
 *
 * @param planLogger [[PlanLogger]] used to log name resolution events.
 * @param output These are the attributes visible for lookups in the current scope.
 *   These may be:
 *   - Transformed outputs of lower scopes (e.g. type-coerced outputs of [[Union]]'s children).
 *   - Output of a current operator that is being resolved (leaf nodes like [[Relations]]).
 * @param hiddenOutput Attributes that are not directly visible in the scope, but available for
 *   lookup in case the resolved attribute is not found in `output`.
 * @param scopeType Indicates the type of this scope. See [[NameScopeType]] for details.
 * @param availableAliases User specified aliases that are present in this [[NameScope]].
 * @param unaggregatedAccessOnlyIds ExprIds of Expand-output grouping attributes. When
 *   `canReferenceAggregatedAccessOnlyAttributes` is true (inside aggregate expressions),
 *   these IDs are excluded from candidates so the pre-Expand original is resolved instead.
 *   Outside aggregate expressions these attributes remain accessible normally.
 * @param qualifiedAccessOnlyOutputIds ExprIds of qualified access only attributes from
 *   `hiddenOutput` that the operator outputs, even though `output` omits them. For example, a
 *   NATURAL or USING join that is not the top-level operator appends its hidden keys to its
 *   [[Project]]. A [[Project]] or an [[Aggregate]] above that join keeps these keys only in
 *   `hiddenOutput`, so they are not in its set. This set must never be mutated, because
 *   [[overwrite]] shares it between scopes.
 * @param queryBlockScope [[QueryBlockScope]] of the enclosing query block. Holds the resolved
 *  [[Aggregate]] context (including aggregate-list aliases) that HAVING and ORDER BY of the same
 *  query block consume. Multiple [[NameScope]]s within a single query block
 *  share the same [[QueryBlockScope]].
 * @param planIdTargetRegistry Resolved DataFrame plan-id targets visible from this scope.
 * @param lcaRegistryOverride When set, the new scope reuses this
 *  [[LateralColumnAliasRegistry]] instead of building a fresh one. `overwrite` passes the
 *  current registry so lateral-column-alias state survives within a query block; `None` (the
 *  default) builds a fresh registry from conf.
 * @param topAggregateExpressionsByAliasNameOverride When set, the new scope reuses this map of
 *  aggregate-list aliases instead of building a fresh one. `overwrite` passes the current map so
 *  group-by-alias resolution survives an output overwrite within a query block; `None` (the
 *  default) builds a fresh map.
 */
class NameScope(
    val queryBlockScope: QueryBlockScope,
    val output: Seq[Attribute] = Seq.empty,
    val hiddenOutput: Seq[Attribute] = Seq.empty,
    val scopeType: NameScopeType = NameScopeType.Intermediate,
    val availableAliases: HashMap[ExprId, Alias] = new HashMap[ExprId, Alias],
    val unaggregatedAccessOnlyIds: HashSet[ExprId] = new HashSet[ExprId],
    val qualifiedAccessOnlyOutputIds: HashSet[ExprId] = new HashSet[ExprId],
    val planIdTargetRegistry: PlanIdTargetRegistry = new PlanIdTargetRegistry,
    planLogger: PlanLogger = new PlanLogger,
    lcaRegistryOverride: Option[LateralColumnAliasRegistry] = None,
    topAggregateExpressionsByAliasNameOverride: Option[IdentifierMap[ArrayList[Alias]]] = None
) extends SQLConfHelper {

  /**
   * Whether hidden output can be used for name resolution in this scope. When `false`, only main
   * output and metadata columns from hidden output are considered during resolution.
   */
  private var canResolveNameByHiddenOutput: Boolean = false

  /**
   * Whether hidden output should be preferred over main output during name resolution.
   * When `true`, hidden output candidates are tried before main output candidates; when `false`,
   * main output is tried first.
   */
  private var shouldPreferHiddenOutput: Boolean = false

  /**
   * Case-insensitive map of alias names to aliases present in this [[NameScope]].
   */
  private val availableAliasesNameLookup = new IdentifierMap[Alias]
  availableAliases.values.asScala.foreach { alias =>
    availableAliasesNameLookup.put(alias.name, alias)
  }

  /**
   * This is an internal class used to store resolved multipart name, with correct precedence as
   * specified by [[NameScope]] class doc.
   */
  private case class ResolvedMultipartName(
      candidates: Seq[Expression],
      referencedAttribute: Option[Attribute],
      aliasMetadata: Option[Metadata] = None)

  /**
   * [[nameComparator]] is a function that is used to compare two identifiers. Its implementation
   * depends on the "spark.sql.caseSensitive" configuration - whether to respect case sensitivity
   * or not.
   */
  private val nameComparator: NameComparator = conf.resolver

  /**
   * Returns a map of [[ExprId]] to [[Attribute]] from `output`. See [[getAttributeById]] for
   * more details.
   */
  private val outputById: HashMap[ExprId, Attribute] = createAttributeIds(output)

  /**
   * Create [[AttributeSeq]] for name resolution in `resolveMultipartName` and `expandStar`.
   * This sequence contains all the available attributes from `output` and `hiddenOutput` and is
   * used to match multipart names. Main output attributes can be unconditionally referenced, and
   * that's why we strip all access qualifiers. Hidden output attributes can be referenced based on
   * the access qualifiers set in the code that created that [[NameScope]] - for example, join
   * condition keys from the right side of NATURAL and USING joins are accessed using subquery or
   * table qualifiers.
   */
  private val attributesForResolution = new AttributeSeq(
    output.map(_.markAsAllowAnyAccess()) ++
    hiddenOutput.filter(attribute => !outputById.containsKey(attribute.exprId))
  )

  /**
   * [[attributesByName]] is used to look up attributes by one-part name from the operator's output.
   * This is a lazy val, since in most of the cases [[ExpressionResolver]] doesn't need it and
   * accesses a generic [[attributesForResolution]] in [[resolveMultipartName]].
   */
  private lazy val attributesByName = createAttributesByName(output)

  /**
   * Returns a map of [[ExprId]] to [[Attribute]] from `hiddenOutput`.
   */
  private lazy val hiddenAttributesById: HashMap[ExprId, Attribute] =
    createAttributeIds(hiddenOutput)

  lazy val lcaRegistry: LateralColumnAliasRegistry =
    lcaRegistryOverride.getOrElse {
      if (conf.getConf(SQLConf.LATERAL_COLUMN_ALIAS_IMPLICIT_ENABLED)) {
        new LateralColumnAliasRegistryImpl
      } else {
        new LateralColumnAliasProhibitedRegistry
      }
    }

  /**
   * All aliased aggregate expressions from an [[Aggregate]] that is currently being resolved.
   * Used in [[resolveMultipartName]] to resolve names in grouping expressions list referencing
   * aggregate expressions.
   */
  private lazy val topAggregateExpressionsByAliasName: IdentifierMap[ArrayList[Alias]] =
    topAggregateExpressionsByAliasNameOverride.getOrElse(new IdentifierMap[ArrayList[Alias]])

  /**
   * Mark this scope for HAVING clause resolution.
   *
   * Sets `canResolveNameByHiddenOutput` to `true` and `shouldPreferHiddenOutput` to `true`,
   * allowing resolution to use hidden output attributes and preferring them over main output.
   */
  def markScopeForHaving(): Unit = {
    canResolveNameByHiddenOutput = true
    shouldPreferHiddenOutput = true
  }

  /**
   * Mark this scope for ORDER BY (Sort) clause resolution.
   *
   * Sets `canResolveNameByHiddenOutput` to `true` and `shouldPreferHiddenOutput` to `false`,
   * allowing resolution to use hidden output attributes but preferring main output (SELECT list
   * aliases) over hidden output (table columns). This also resets any prior [[markScopeForHaving]]
   * marking when Sort sits above a HAVING clause.
   */
  def markScopeForSort(): Unit = {
    canResolveNameByHiddenOutput = true
    shouldPreferHiddenOutput = false
  }

  /**
   * Mark this scope for hidden output resolution without preferring hidden output over main
   * output. Used by [[Filter]] and [[RepartitionByExpression]] where attributes from hidden output
   * need to be resolvable but main output (SELECT list aliases) takes precedence.
   *
   * For example in the following case `col1` from the `filter` clause should be resolvable:
   *
   * {{{
   *   sql("SELECT col1, col2 FROM VALUES(1, 2)").select("col2").filter($"col1" > 1)
   * }}}
   *
   * In this case, even though `col1` is not in the main output, we should resolve it from the
   * hidden one.
   *
   * Also resets [[shouldPreferHiddenOutput]]: [[overwrite]] copies the marks forward, so a
   * [[Filter]] or [[RepartitionByExpression]] above a HAVING clause would otherwise inherit its
   * preference for hidden output over the SELECT list aliases.
   */
  def markScopeForHiddenOutputResolution(): Unit = {
    canResolveNameByHiddenOutput = true
    shouldPreferHiddenOutput = false
  }

  /**
   * Returns new [[NameScope]] which preserves all the immutable [[NameScope]] properties but
   * overwrites `output`, `hiddenOutput`, `availableAliases`, `unaggregatedAccessOnlyIds` and
   * `qualifiedAccessOnlyOutputIds` if provided. The
   * [[QueryBlockScope]] is preserved so that query-block-scoped state ([[Aggregate]]
   * context, aggregate-list aliases) is shared across [[NameScope]]s of the same query block. The
   * `lcaRegistry` is carried over for the same reason: an overwrite produces a new scope for the
   * same query block with updated outputs, so the lateral-column-alias state collected during
   * expression resolution must survive it (e.g. grouping analytics inserts an [[Expand]] below the
   * [[Aggregate]] and overwrites the output before the lateral aliases are resolved).
   * `topAggregateExpressionsByAliasName` is carried over for the same reason: it is populated
   * while resolving the aggregate expressions and read while resolving the grouping expressions,
   * and an overwrite can happen in between, so dropping it would make SELECT-list aliases
   * invisible to group-by-alias resolution. The `canResolveNameByHiddenOutput` and
   * `shouldPreferHiddenOutput` flags are propagated from the current scope.
   */
  def overwrite(
      output: Option[Seq[Attribute]] = None,
      hiddenOutput: Option[Seq[Attribute]] = None,
      availableAliases: Option[HashMap[ExprId, Alias]] = None,
      unaggregatedAccessOnlyIds: Option[HashSet[ExprId]] = None,
      qualifiedAccessOnlyOutputIds: Option[HashSet[ExprId]] = None,
      planIdTargetRegistry: Option[PlanIdTargetRegistry] = None): NameScope = {
    val newScope = new NameScope(
      output = output.getOrElse(this.output),
      hiddenOutput = hiddenOutput.getOrElse(this.hiddenOutput),
      scopeType = scopeType,
      availableAliases = availableAliases.getOrElse(this.availableAliases),
      queryBlockScope = queryBlockScope,
      unaggregatedAccessOnlyIds =
        unaggregatedAccessOnlyIds.getOrElse(this.unaggregatedAccessOnlyIds),
      qualifiedAccessOnlyOutputIds =
        qualifiedAccessOnlyOutputIds.getOrElse(this.qualifiedAccessOnlyOutputIds),
      planIdTargetRegistry = planIdTargetRegistry.getOrElse(this.planIdTargetRegistry),
      planLogger = planLogger,
      lcaRegistryOverride = Some(lcaRegistry),
      topAggregateExpressionsByAliasNameOverride = Some(topAggregateExpressionsByAliasName)
    )
    newScope.canResolveNameByHiddenOutput = this.canResolveNameByHiddenOutput
    newScope.shouldPreferHiddenOutput = this.shouldPreferHiddenOutput
    newScope
  }

  /**
   * Given referenced attributes, returns all attributes that are referenced and missing from
   * current output, but can be found in hidden output. Non-qualified-access-only metadata columns
   * are excluded - they are handled separately by [[InsertsMetadataColumns]].
   */
  def resolveMissingAttributesByHiddenOutput(
      referencedAttributes: HashMap[ExprId, Attribute]): Seq[Attribute] = {
    val distinctMissingAttributes = new LinkedHashMap[ExprId, Attribute]
    hiddenOutput.foreach(
      attribute =>
        if (referencedAttributes.containsKey(attribute.exprId) &&
          !outputById.containsKey(attribute.exprId) &&
          !distinctMissingAttributes.containsKey(attribute.exprId) &&
          !(attribute.isMetadataCol && !attribute.qualifiedAccessOnly)) {
          distinctMissingAttributes.put(attribute.exprId, attribute)
        }
    )
    distinctMissingAttributes.asScala.values.toSeq
  }

  /**
   * Returns hidden attributes that a project list may legitimately restore. Project expressions
   * may access qualified hidden columns, but cannot resurrect regular attributes removed by an
   * earlier projection. The qualified `r.col1` reference below should resolve even though the
   * `USING` join hides the right key:
   *
   * {{{
   * SELECT r.col1
   * FROM t AS l JOIN t AS r USING (col1);
   * }}}
   *
   * However, `projected.select(df("col2"))` below should not resolve because the earlier project
   * removed `col2` from its output:
   *
   * {{{
   * val df = sql("SELECT 1 AS col1, 2 AS col2")
   * val projected = df.select("col1")
   * projected.select(df("col2"))
   * }}}
   */
  def resolveMissingAttributesByHiddenOutputForProjectList(
      referencedAttributes: HashMap[ExprId, Attribute]): Seq[Attribute] = {
    resolveMissingAttributesByHiddenOutput(referencedAttributes).filter(_.qualifiedAccessOnly)
  }

  /**
   * Add a top level alias to the map so it can be used when resolving a grouping expression. We
   * store [[Alias]]es with a same name in a list related to it as the order of the definition of
   * the aliases in the aggregate expressions list is important (first one should be used for
   * resolution in group by alias case). Example:
   *
   * {{{ SELECT col1 as a, col2 AS a FROM values('a', 'b') GROUP BY col2, a; }}}
   *
   * `a` from the grouping expressions should be resolved as `col1` (as it comes before `col2 AS a`
   * in the aggregate expressions list). Plan looks like:
   *
   * Aggregate [col2#2, col1#1], [col1#1 AS a#3, col2#2 AS a#4]
   * +- LocalRelation [col1#1, col2#2]
   */
  def addTopAggregateExpression(aliasedAggregateExpression: Alias): Unit = {
    topAggregateExpressionsByAliasName
      .computeIfAbsent(aliasedAggregateExpression.name, _ => new ArrayList[Alias])
      .add(aliasedAggregateExpression)
  }

  /**
   * Returns all the top-level aliases from [[Aggregate]] corresponding to this [[NameScope]]
   * collected while resolving aggregate expressions. Used to resolve group by alias.
   */
  def getTopAggregateExpressionAliases: Seq[Alias] =
    topAggregateExpressionsByAliasName.values.asScala.toSeq.flatMap(_.asScala)

  /**
   * Returns attribute with `expressionId` if `output` contains it. This is used to preserve
   * nullability for resolved [[AttributeReference]].
   */
  def getAttributeById(expressionId: ExprId): Option[Attribute] =
    Option(outputById.get(expressionId))

  /**
   * Returns attribute with `expressionId` if `hiddenOutput` contains it.
   */
  def getHiddenAttributeById(expressionId: ExprId): Option[Attribute] =
    Option(hiddenAttributesById.get(expressionId))

  /**
   * Returns whether the operator outputs the attribute with `expressionId`, either in `output` or
   * in `qualifiedAccessOnlyOutputIds`.
   */
  def isOperatorOutput(expressionId: ExprId): Boolean =
    outputById.containsKey(expressionId) || qualifiedAccessOnlyOutputIds.contains(expressionId)

  /**
   * Returns the attributes from `hiddenOutput` whose ids are in `qualifiedAccessOnlyOutputIds`, in
   * `hiddenOutput` order.
   */
  def qualifiedAccessOnlyOutput: Seq[Attribute] =
    if (qualifiedAccessOnlyOutputIds.isEmpty) {
      Seq.empty
    } else {
      hiddenOutput.filter(attribute => qualifiedAccessOnlyOutputIds.contains(attribute.exprId))
    }

  /**
   * Return all the explicitly outputted expression IDs. Hidden or metadata output are not included.
   */
  def getOutputIds: Set[ExprId] = {
    output.map(_.exprId).toSet
  }

  /**
   * Registers an [[Alias]] that is present in this [[NameScope]].
   */
  def registerAlias(alias: Alias): Unit = {
    availableAliases.put(alias.exprId, alias)
    availableAliasesNameLookup.put(alias.name, alias)
  }

  /**
   * Clears the set of available aliases.
   */
  def clearAvailableAliases(): Unit = {
    availableAliases.clear()
    availableAliasesNameLookup.clear()
  }

  /**
   * Returns true if an [[Alias]] with given name exists in current [[NameScope]].
   */
  def hasAvailableAliasWithName(aliasName: String): Boolean =
    availableAliasesNameLookup.contains(aliasName)

  /**
   * Expand the [[Star]]. The expected use case for this method is star expansion inside
   * [[Project]].
   *
   * Star without a target:
   *
   * {{{
   * -- Here the star will be expanded to [a, b, c].
   * SELECT * FROM VALUES (1, 2, 3) AS t(a, b, c);
   * }}}
   *
   * Star with a multipart name target:
   *
   * {{{
   * USE CATALOG catalog1;
   * USE DATABASE database1;
   *
   * CREATE TABLE IF NOT EXISTS table1 (col1 INT, col2 INT);
   *
   * -- Here the star will be expanded to [col1, col2].
   * SELECT catalog1.database1.table1.* FROM catalog1.database1.table1;
   * }}}
   *
   * Star with a struct target:
   *
   * {{{
   * -- Here the star will be expanded to [field1, field2].
   * SELECT d.* FROM VALUES (named_struct('field1', 1, 'field2', 2)) AS t(d);
   * }}}
   *
   * Star as an argument to a function:
   *
   * {{{
   * -- Here the star will be expanded to [col1, col2, col3] and those would be passed as
   * -- arguments to `concat_ws`.
   * SELECT concat_ws('', *) AS result FROM VALUES (1, 2, 3);
   * }}}
   *
   * Also, see [[Star.expandStar]] for more details.
   */
  def expandStar(unresolvedStar: Star): Seq[NamedExpression] = {
    unresolvedStar.expandStar(
      ExpandStarParameters(
        childOperatorOutput = output,
        childOperatorMetadataOutput = hiddenOutput,
        resolve = (nameParts, comparator) => resolveNameInStarExpansion(nameParts, comparator),
        suggestedAttributes = output,
        resolver = nameComparator,
        cleanupNestedAliasesDuringStructExpansion = true
      )
    )
  }

  /**
   * Checks whether the given [[Star]] can be resolved in this scope without performing the actual
   * expansion. This is used to decide whether to attempt outer scope expansion: if the star can
   * be resolved in the current scope, there is no need to probe outer scopes.
   *
   * For targeted stars (e.g. `t1.*`), this checks whether the target is resolvable as either a
   * table qualifier or a struct name. Untargeted stars and other [[Star]] subtypes always resolve
   * in the current scope (untargeted stars expand to the full output, and other subtypes like
   * [[UnresolvedRegex]] are handled directly by [[expandStar]]).
   */
  def canExpandStarFromCurrentScope(star: Star): Boolean = {
    star match {
      case starBase: UnresolvedStarBase if starBase.target.isDefined =>
        isStarQualifiedByTable(starBase) ||
          resolveNameInStarExpansion(starBase.target.get, nameComparator).isDefined
      case _ => true
    }
  }

  /**
   * Returns true if star has target and it's a table (not struct). E.g. `path.to.table.*`
   */
  def isStarQualifiedByTable(unresolvedStar: UnresolvedStarBase): Boolean = {
    unresolvedStar.isQualifiedByTable(
      childOperatorOutput = output,
      resolver = nameComparator
    )
  }

  /**
   * Find attributes in this [[NameScope]] that match a provided one-part `name`.
   *
   * This method is simpler and more lightweight than [[resolveMultipartName]], because here we
   * just return all the attributes matched by the one-part `name`. This is only suitable
   * for situations where name _resolution_ is not required (e.g. accessing struct fields
   * from the lower operator's output).
   *
   * For example, this method is used to look up attributes to match a specific [[View]] schema.
   * See [[ExpressionResolver.resolveGetViewColumnByNameAndOrdinal]] for more info on view column
   * lookup.
   *
   * We are relying on a simple [[IdentifierMap]] to perform that work, since we just need to match
   * one-part name from the lower operator's output here.
   */
  def findAttributesByName(name: String): Seq[Attribute] = {
    attributesByName.get(name) match {
      case Some(attributes) => attributes.toSeq
      case None => Seq.empty
    }
  }

  /**
   * Resolve multipart name into a [[NameTarget]]. [[NameTarget]]'s `candidates` may contain
   * simple [[AttributeReference]]s if it's a column or alias, or [[ExtractValue]] expressions if
   * it's a struct field, map value or array value. The `aliasName` will optionally be set to the
   * proposed alias name for the value extracted from a struct, map or array.
   *
   * Example that demonstrates those major use-cases:
   *
   * {{{
   * CREATE TABLE IF NOT EXISTS t (
   *   col1 INT,
   *   col2 STRUCT<field: INT>,
   *   col3 STRUCT<struct: STRUCT<field: INT>>,
   *   col4 MAP<STRING: INT>,
   *   col5 STRING
   * );
   *
   * -- For the SELECT below the top Project list will be resolved using this method like this:
   * -- AttributeReference(col1),
   * -- AttributeReference(a),
   * -- GetStructField(col2, field),
   * -- GetStructField(GetStructField(col3, struct), field),
   * -- GetMapValue(col4, key)
   * SELECT
   *   col1, a, col2.field, col3.struct.field, col4.key
   * FROM
   *   (SELECT *, col5 AS a FROM t);
   * }}}
   *
   * Since there can be several expressions that matched the same multipart name, this method may
   * return a [[NameTarget]] with the following `candidates`:
   * - 0 values: No matched expressions
   * - 1 value: Unique expression matched
   * - 1+ values: Ambiguity, several expressions matched
   *
   * Some examples of ambiguity:
   *
   * {{{
   * CREATE TABLE IF NOT EXISTS t1 (c1 INT, c2 INT);
   * CREATE TABLE IF NOT EXISTS t2 (c2 INT, c3 INT);
   *
   * -- Identically named columns from different tables.
   * -- This will fail with AMBIGUOUS_REFERENCE error.
   * SELECT c2 FROM t1, t2;
   * }}}
   *
   * {{{
   * CREATE TABLE IF NOT EXISTS foo (c1 INT);
   * CREATE TABLE IF NOT EXISTS bar (foo STRUCT<c1: INT>);
   *
   * -- Ambiguity between a column in a table and a field in a struct.
   * -- This will succeed, and column will win over the struct field.
   * SELECT foo.c1 FROM foo, bar;
   * }}}
   *
   * The candidates are deduplicated by expression ID (not by attribute name!):
   *
   * {{{
   * CREATE TABLE IF NOT EXISTS t1 (col1 STRING);
   *
   * -- No ambiguity here, since we are selecting the same column (same expression ID).
   * SELECT col1 FROM (SELECT col1, col1 FROM t);
   * }}}
   *
   * The case of the `multipartName` takes precedence over the original name case, so the candidates
   * will have names that are case-identical to the `multipartName`:
   *
   * {{{
   * CREATE TABLE IF NOT EXISTS t1 (col1 STRING);
   *
   * -- The output schema of this query is [COL1], despite the fact that the column is in
   * -- lower-case.
   * SELECT COL1 FROM t;
   * }}}
   *
   * Name resolution can be done using the hidden output for certain operators (e.g [[Sort]],
   * [[Filter]], [[RepartitionByExpression]]). This is indicated by the scope-level
   * [[canResolveNameByHiddenOutput]] flag, set via [[markScopeForHaving]], [[markScopeForSort]],
   * or directly by the corresponding operator resolver.
   * Example:
   *
   * {{{
   * -- Project's output = [`col1`]; Project's hidden output = [`col1`, `col2`]
   * SELECT col1 FROM VALUES(1, 2) ORDER BY col2;
   * }}}
   *
   * When resolving [[Sort]], [[SortOrder]] expressions should first be attempted to be resolved
   * by table columns in project list and only then by aliases from the project list.
   * For example, in the following query:
   *
   * {{{ SELECT 1 AS col1, col1 FROM VALUES(1) ORDER BY col1 }}}
   *
   * Even though there is ambiguity with the name `col1`, the [[SortOrder]] expression should be
   * resolved as a table column from the project list and not throw [[AMBIGUOUS_REFERENCE]].
   *
   * The names in [[Aggregate.groupingExpressions]] can reference
   * [[Aggregate.aggregateExpressions]] aliases. `parameters.canReferenceAggregateExpressionAliases`
   * will be true when we are resolving the grouping expressions. This is called "GROUP BY alias".
   * Example:
   *
   * {{{ SELECT col1 + col2 AS a FROM VALUES (1, 2) GROUP BY a; }}}
   *
   * GROUP BY alias can only resolve one-part names. Nested field extraction is not supported in
   * that case:
   *
   * {{{
   * -- `a.f1` won't be resolved here
   * SELECT col1 AS a FROM VALUES (NAMED_STRUCT('f1', 1)) GROUP BY a.f1;
   * }}}
   *
   * In case we are resolving names in expression trees from HAVING or ORDER BY on top of
   * [[Aggregate]], we are able to resolve hidden attributes only if those are present in grouping
   * expressions, or if the reference itself is under an [[AggregateExpression]]. In the latter
   * case `canReferenceAggregatedAccessOnlyAttributes` will be true, and all the attributes from
   * `hiddenOutput` will be used instead of the former case where we don't use attributes marked as
   * `aggregatedAccessOnly`. Consider the following example:
   *
   * {{{
   * -- This succeeds, because `col2` is in the grouping expressions.
   * SELECT COUNT(col1) FROM t1 GROUP BY col1, col2 ORDER BY col2;
   *
   * -- This fails, because `col2` is not in the grouping expressions.
   * SELECT COUNT(col1) FROM t1 GROUP BY col1 ORDER BY col2;
   *
   * -- This succeeds, despite the fact that `col2` is not in the grouping expressions.
   * -- Such references are allowed under an aggregate expression (MAX).
   * SELECT COUNT(col1) FROM t1 GROUP BY col1 ORDER BY MAX(col2);
   * }}}
   *
   * Spark is being smart about name resolution and prioritizes candidates from output levels that
   * can actually be resolved, even though that output level might not be the first choice.
   * For example, ORDER BY clause prefers attributes from SELECT list (namely, aliases) over table
   * columns from below. However, if attributes on the SELECT level have name ambiguity or other
   * issues, Spark will try to resolve the name using the table columns from below. Examples:
   *
   * {{{
   * CREATE TABLE t1 (col1 INT);
   * CREATE TABLE t2 (col1 STRUCT<field: INT>);
   *
   * -- Main output is ambiguous, so col1 from t1 is used for sorting.
   * SELECT 1 AS col1, 2 AS col1 FROM t1 ORDER BY col1;
   *
   * -- col1 from main output does not have `field`, so struct field of col1 from t2 is used for
   * -- sorting.
   * SELECT 1 AS col1 FROM t2 ORDER BY col1.field;
   * }}}
   *
   * This is achieved using candidate prioritization mechanism in [[pickSuitableCandidates]].
   *
   * We are relying on the [[AttributeSeq]] to perform name resolution, since it requires complex
   * resolution logic involving nested field extraction and multipart name matching. See
   * [[AttributeSeq.resolve]] for more details.
   */
  def resolveMultipartName(
      multipartName: Seq[String],
      parameters: NameResolutionParameters = NameResolutionParameters()): NameTarget = {
    val resolvedMultipartName: ResolvedMultipartName =
      tryResolveMultipartNameByOutput(
        multipartName = multipartName,
        nameComparator = nameComparator,
        canResolveNameByHiddenOutput = canResolveNameByHiddenOutput,
        shouldPreferHiddenOutput = shouldPreferHiddenOutput,
        canReferenceAggregatedAccessOnlyAttributes =
          parameters.canReferenceAggregatedAccessOnlyAttributes,
        extractValueExtractionKey = parameters.extractValueExtractionKey
      ).orElse(tryResolveMissingOptionalFieldByOutput(multipartName, parameters))
        .orElse(tryResolveMultipartNameAsLiteralFunction(multipartName))
        .orElse(
          tryResolveMultipartNameAsLateralColumnReference(
            multipartName,
            parameters.canLaterallyReferenceColumn,
            parameters.optionalNamePartIndices
          )
        )
        .orElse(
          tryResolveAttributeAsGroupByAlias(
            multipartName,
            parameters.canReferenceAggregateExpressionAliases
          )
        )
        .getOrElse(ResolvedMultipartName(candidates = Seq.empty, referencedAttribute = None))

    resolvedMultipartName.candidates match {
      case Seq(Alias(child, aliasName)) =>
        NameTarget(
          candidates = Seq(child),
          aliasName = Some(aliasName),
          aliasMetadata = resolvedMultipartName.aliasMetadata,
          lateralAttributeReference = resolvedMultipartName.referencedAttribute,
          output = output
        )
      case other =>
        NameTarget(
          candidates = other,
          lateralAttributeReference = resolvedMultipartName.referencedAttribute,
          output = output
        )
    }
  }

  /**
   * Returns the attributes that [[resolveMultipartName]] matches multipart names against,
   * regardless of whether they can be referenced in the current clause, in the groups that
   * [[tryResolveMultipartNameByOutput]] tries one after the other: the main output, the metadata
   * columns, and the hidden output if this scope is marked for hidden output resolution (like in
   * [[resolveMultipartName]], see [[canResolveNameByHiddenOutput]]). For example, used to find the
   * first name part of an optional reference such as `t.col?` that does not resolve, see
   * `OptionalReferences.firstUnmatchedNamePartIndex`.
   */
  def attributeGroupsForNameMatching(): Seq[Seq[Attribute]] = {
    val attributes = attributesForResolution.attrs
    val hiddenAttributes = if (canResolveNameByHiddenOutput) {
      getHiddenOutputCandidates(attributes, canReferenceAggregatedAccessOnlyAttributes = true)
    } else {
      Seq.empty
    }
    Seq(getMainOutputCandidates(attributes), getMetadataOutputCandidates(attributes),
      hiddenAttributes)
  }

  /**
   * The scope of the [[Aggregate]] of the query block that the operator whose output this scope
   * is hides, if any: a SELECT DISTINCT over the [[Aggregate]], or the [[Project]] that the
   * analysis of a HAVING or a filter with an aggregate function missing from the [[Aggregate]]
   * builds over it (`ColumnResolutionHelper.AGGREGATE_FILTER_PROJECT`). Such an operator hides
   * the input columns of the [[Aggregate]], but a [[Sort]] or a [[Filter]] above it on the same
   * aggregation must still keep an ungrouped or ambiguous input column from resolving to an outer
   * column or a variable (see [[isUnresolvableAggregateInputReference]]). It is kept with the
   * input columns of the [[Aggregate]] (see [[getHiddenAggregateInput]]). [[overwrite]] does not
   * carry them over.
   */
  private var hiddenAggregateScope: Option[NameScope] = None

  /** The output of the child of the [[Aggregate]] of [[getHiddenAggregateScope]]. */
  private var hiddenAggregateInput: Option[AttributeSet] = None

  def getHiddenAggregateScope: Option[NameScope] = hiddenAggregateScope

  def getHiddenAggregateInput: Option[AttributeSet] = hiddenAggregateInput

  def setHiddenAggregateScope(scope: NameScope, aggregate: Aggregate): Unit = {
    hiddenAggregateScope = Some(scope)
    hiddenAggregateInput = Some(aggregate.child.outputSet)
  }

  /**
   * Whether [[multipartName]], which [[resolveMultipartName]] could not resolve, names an input
   * column of the [[Aggregate]] of this scope that HAVING or ORDER BY cannot reference: one that is
   * neither grouped nor under an aggregate function, or one that is ambiguous among these input
   * columns. Such a name must stay unresolved rather than resolve to an outer column or a variable.
   * The caller checks that the name is in a clause where this applies
   * ([[NameResolutionParameters.inAggregateInputOwningClause]]). `aggregateInput` is the output of
   * the child of that [[Aggregate]], if it is known: the hidden output can also hold columns that
   * a [[Project]] below the [[Aggregate]], such as a DataFrame `select`, dropped, which are not
   * input columns of the [[Aggregate]], as in the fixed-point Analyzer.
   */
  def isUnresolvableAggregateInputReference(
      multipartName: Seq[String],
      parameters: NameResolutionParameters,
      aggregateInput: Option[AttributeSet]): Boolean = {
    val hiddenCandidates =
      getCandidatesForResolution(multipartName, canReferenceAggregatedAccessOnlyAttributes = true)
        ._1
        .filter(attribute => !outputById.containsKey(attribute.exprId))
        .filter(attribute => aggregateInput.forall(_.contains(attribute)))
    val isUngrouped = !parameters.canReferenceAggregatedAccessOnlyAttributes &&
      hiddenCandidates.exists(_.aggregatedAccessOnly)
    val isAmbiguous = hiddenCandidates.map(_.exprId).distinct.size > 1
    isUngrouped || isAmbiguous
  }

  /**
   * Try resolve [[multipartName]] using attributes from a relevant operator output. This algorithm
   * splits candidates from [[attributesForResolution]] into several groups and picks the best match
   * ensuring that there's no choice ambiguity.
   *
   * Detailed flow:
   * 1. Match the given [[multipartName]] using
   *   [[attributesForResolution.getCandidatesForResolution]] and get a subset of candidates for
   *   that name.
   * 2. If nested fields were inferred during the name matching process, we are dealing with
   *   struct/map/array field/element extraction. Further narrow down those attributes that are
   *   suitable for field extraction using [[ExtractValue.isExtractable]]. For grouping analytics,
   *   Expand-output grouping attributes in [[unaggregatedAccessOnlyIds]] are also excluded inside
   *   aggregate expressions so the pre-Expand originals resolve instead. We can safely do both
   *   right away, because nested fields cannot be applied to non-recursive data types and
   *   unaggregated-access-only attributes never appear in metadata output.
   * 3. Triage the candidates into several groups: main output, metadata output and hidden output.
   *   Main output is the topmost output of a relevant operator (actual SELECT list).
   *   Metadata output is a special qualified-access only output which originates from
   *   [[NaturalJoin]] or [[UsingJoin]] and can only be accessed by a qualified multipart name. If
   *   we have it, it means that [[attributesForResolution.getCandidatesForResolution]] inferred a
   *   qualified attribute name. Hidden output is only used if [[canResolveNameByHiddenOutput]] is
   *   specified (in ORDER BY and HAVING clauses). These attributes can sometimes be accessed from
   *   below in relation to the relevant operator - the attributes are not explicitly mentioned in
   *   a SELECT clause, but SQL language rules still allow referencing them. Not all hidden
   *   attributes can be referenced if we are dealing with an [[Aggregate]] - only those that are
   *   part of grouping expressions, or if we are resolving a name under an aggregate function (if
   *   [[canReferenceAggregatedAccessOnlyAttributes]] is specified).
   * 4. Infer the right resolution priority depending on [[canResolveNameByHiddenOutput]] and
   *   [[shouldPreferHiddenOutput]] flag values. These flags are set depending on the operator
   *   in which context we are currently resolving the [[multipartName]]. For example, ORDER BY
   *   clause prefers attributes from SELECT list over lower attributes from the table, but HAVING
   *   clause has the opposite rules.
   * 5. Pick the best suitable candidates using [[pickSuitableCandidates]]. We prioritize candidates
   *   that have exactly 1 match for the [[multipartName]], because other options would fail.
   *   If there was a single match, we return [[ResolvedMultipartName]] with that attribute, and
   *   multipart name resolution process succeeds. If none of the options are suitable, we fall
   *   back to the main output and either return [[ResolvedMultipartName]] with multiple candidates
   *   from that main output to throw a descriptive [[AMBIGUOUS_REFERENCE]] error later or return
   *   [[None]] to continue the name resolution process using other sources.
   *
   * This algorithm is incomplete and completely covers just the SQL scenarios. DataFrame
   * programs can prioritize several layers of [[Project]] outputs if several nested
   * `.select(...)` calls have conflicting attributes.
   */
  private def tryResolveMultipartNameByOutput(
      multipartName: Seq[String],
      nameComparator: NameComparator,
      canResolveNameByHiddenOutput: Boolean,
      shouldPreferHiddenOutput: Boolean,
      canReferenceAggregatedAccessOnlyAttributes: Boolean,
      extractValueExtractionKey: Option[Expression]): Option[ResolvedMultipartName] = {
    val (candidates, nestedFields) =
      getCandidatesForResolution(multipartName, canReferenceAggregatedAccessOnlyAttributes)

    val mainOutputCandidates = getMainOutputCandidates(candidates)
    val metadataOutputCandidates = getMetadataOutputCandidates(candidates)

    val resolutionOrder = if (canResolveNameByHiddenOutput) {
      val hiddenOutputCandidates =
        getHiddenOutputCandidates(candidates, canReferenceAggregatedAccessOnlyAttributes)

      if (shouldPreferHiddenOutput) {
        Seq(
          CandidatesForResolution(hiddenOutputCandidates, OutputType.Hidden),
          CandidatesForResolution(mainOutputCandidates, OutputType.Main),
          CandidatesForResolution(metadataOutputCandidates, OutputType.Metadata)
        )
      } else {
        Seq(
          CandidatesForResolution(mainOutputCandidates, OutputType.Main),
          CandidatesForResolution(metadataOutputCandidates, OutputType.Metadata),
          CandidatesForResolution(hiddenOutputCandidates, OutputType.Hidden)
        )
      }
    } else {
      Seq(
        CandidatesForResolution(mainOutputCandidates, OutputType.Main),
        CandidatesForResolution(metadataOutputCandidates, OutputType.Metadata)
      )
    }

    val suitableCandidates = pickSuitableCandidates(
      resolutionOrder = resolutionOrder,
      fallbackCandidates = CandidatesForResolution(mainOutputCandidates, OutputType.Main),
      nestedFields = nestedFields,
      extractValueExtractionKey = extractValueExtractionKey
    )

    val resolvedCandidates = attributesForResolution.resolveCandidates(
      multipartName,
      nameComparator,
      suitableCandidates.attributes,
      nestedFields
    )

    if (resolvedCandidates.nonEmpty) {
      planLogger.logNameResolutionEvent(
        multipartName,
        resolvedCandidates,
        s"From ${suitableCandidates.outputType} output"
      )

      Some(
        ResolvedMultipartName(
          candidates = resolvedCandidates,
          referencedAttribute = None
        )
      )
    } else {
      None
    }
  }

  /**
   * Resolves the optional name `multipartName` that [[tryResolveMultipartNameByOutput]] could not
   * resolve, if it matches columns of the output and none of them has the nested fields of the
   * name, outside of ORDER BY. The result is NULL if the field that the only matching column does
   * not have is optional, and all the matching columns, for the ambiguity error, if there are
   * several. This mirrors the fixed-point analyzer, for which the error of the same name without
   * `?` is final in that case. In ORDER BY, which falls back from the SELECT list to the columns
   * of the FROM clause, the method returns None.
   *
   * {{{
   *   -- `t.addr` has no field `zip`, so `addr.zip?` is NULL instead of the field of the alias.
   *   SELECT named_struct('zip', '1') AS addr, addr.zip? FROM t;
   * }}}
   */
  private def tryResolveMissingOptionalFieldByOutput(
      multipartName: Seq[String],
      parameters: NameResolutionParameters): Option[ResolvedMultipartName] = {
    if (parameters.optionalNamePartIndices.isEmpty || parameters.resolvingSortOrder) {
      None
    } else {
      val (candidates, nestedFields) =
        attributesForResolution.getCandidatesForResolution(multipartName, nameComparator)
      val outputCandidates = Seq(
        getMainOutputCandidates(candidates),
        getMetadataOutputCandidates(candidates)
      ).find(_.nonEmpty).getOrElse(Seq.empty)
      val resolvedCandidates = if (nestedFields.isEmpty || outputCandidates.isEmpty) {
        Seq.empty
      } else {
        try {
          attributesForResolution.resolveCandidates(
            multipartName,
            nameComparator,
            outputCandidates,
            nestedFields,
            parameters.optionalNamePartIndices
          )
        } catch {
          // The name does not resolve to a field of these columns, e.g. because a field that a
          // column does not have is not optional. Like for a name without `?`, the other ways to
          // resolve the name are tried next.
          case _: AnalysisException => Seq.empty
        }
      }
      if (resolvedCandidates.nonEmpty) {
        Some(ResolvedMultipartName(candidates = resolvedCandidates, referencedAttribute = None))
      } else {
        None
      }
    }
  }

  private def getCandidatesForResolution(
      multipartName: Seq[String],
      canReferenceAggregatedAccessOnlyAttributes: Boolean): (Seq[Attribute], Seq[String]) = {
    val (candidates, nestedFields) =
      attributesForResolution.getCandidatesForResolution(multipartName, nameComparator)

    val extractableCandidates = if (nestedFields.nonEmpty) {
      candidates.filter { attribute =>
        ExtractValue.isExtractable(
          attribute = attribute,
          nestedFields = nestedFields,
          resolver = nameComparator
        )
      }
    } else {
      candidates
    }

    val filteredCandidates = if (canReferenceAggregatedAccessOnlyAttributes) {
      extractableCandidates.filter { attribute =>
        !unaggregatedAccessOnlyIds.contains(attribute.exprId)
      }
    } else {
      extractableCandidates
    }

    (filteredCandidates, nestedFields)
  }

  private def getMainOutputCandidates(candidates: Seq[Attribute]): Seq[Attribute] = {
    candidates.filter { attribute =>
      outputById.containsKey(attribute.exprId)
    }
  }

  private def getMetadataOutputCandidates(candidates: Seq[Attribute]): Seq[Attribute] = {
    candidates.filter { element =>
      !outputById.containsKey(element.exprId) &&
      (element.qualifiedAccessOnly || element.isMetadataCol)
    }
  }

  private def getHiddenOutputCandidates(
      candidates: Seq[Attribute],
      canReferenceAggregatedAccessOnlyAttributes: Boolean): Seq[Attribute] = {
    candidates.filter { attribute =>
      !availableAliases.containsKey(attribute.exprId) &&
      (canReferenceAggregatedAccessOnlyAttributes || !attribute.aggregatedAccessOnly)
    }
  }

  private def pickSuitableCandidates(
      resolutionOrder: Seq[CandidatesForResolution],
      fallbackCandidates: CandidatesForResolution,
      nestedFields: Seq[String],
      extractValueExtractionKey: Option[Expression]): CandidatesForResolution = {
    resolutionOrder
      .collectFirst {
        case candidates
            if canPickFromAttributes(
              attributes = candidates.attributes,
              extractValueExtractionKey = extractValueExtractionKey,
              nestedFields = nestedFields
            ) =>
          candidates
      }
      .getOrElse(fallbackCandidates)
  }

  /**
   * Returns true if an attribute can be picked from the given `attributes` sequence. An attribute
   * can be picked if both these conditions are met:
   *  - there's exactly one candidate attribute in the sequence;
   *  - if we are currently resolving `UnresolvedExtractValue`, the candidate attribute must be of
   *    extractable type;
   */
  private def canPickFromAttributes(
      attributes: Seq[Attribute],
      extractValueExtractionKey: Option[Expression],
      nestedFields: Seq[String]): Boolean = {
    attributes.size == 1 && (
      extractValueExtractionKey.isEmpty ||
      ExtractValue.isExtractable(
        attribute = attributes.head,
        nestedFields = nestedFields,
        extractorKey = extractValueExtractionKey,
        resolver = nameComparator
      )
    )
  }

  private def tryResolveMultipartNameAsLiteralFunction(
      multipartName: Seq[String]): Option[ResolvedMultipartName] = {
    val literalFunction = LiteralFunctionResolution.resolve(multipartName).toSeq
    if (literalFunction.nonEmpty) {
      planLogger.logNameResolutionEvent(
        multipartName,
        literalFunction,
        "As literal function"
      )

      Some(ResolvedMultipartName(candidates = literalFunction, referencedAttribute = None))
    } else {
      None
    }
  }

  private def tryResolveMultipartNameAsLateralColumnReference(
      multipartName: Seq[String],
      canLaterallyReferenceColumn: Boolean,
      optionalNamePartIndices: Set[Int]): Option[ResolvedMultipartName] = {
    val (candidatesForLca, nestedFields, referencedAttribute) =
      if (canLaterallyReferenceColumn) {
        getLcaCandidates(multipartName)
      } else {
        (Seq.empty, Seq.empty, None)
      }

    val resolvedCandidatesForLca = attributesForResolution.resolveCandidates(
      multipartName,
      nameComparator,
      candidatesForLca,
      nestedFields,
      optionalNamePartIndices
    )
    if (resolvedCandidatesForLca.nonEmpty) {
      planLogger.logNameResolutionEvent(
        multipartName,
        resolvedCandidatesForLca,
        "As LCA"
      )

      Some(
        ResolvedMultipartName(
          candidates = resolvedCandidatesForLca,
          referencedAttribute = referencedAttribute
        )
      )
    } else {
      None
    }
  }

  private def tryResolveAttributeAsGroupByAlias(
      multipartName: Seq[String],
      canReferenceAggregateExpressionAliases: Boolean): Option[ResolvedMultipartName] = {
    if (canReferenceAggregateExpressionAliases && multipartName.size == 1) {
      topAggregateExpressionsByAliasName.get(multipartName.head) match {
        case None =>
          None
        case Some(aliasList) =>
          val alias = aliasList.get(0)
          val candidates = Seq(alias.child)

          planLogger.logNameResolutionEvent(
            multipartName,
            candidates,
            "As grouping expression alias"
          )

          Some(
            ResolvedMultipartName(
              candidates = candidates,
              referencedAttribute = None,
              aliasMetadata = Some(alias.metadata)
            )
          )
      }
    } else {
      None
    }
  }

  /**
   * If a candidate was not found from output attributes, returns the candidate from lateral
   * columns. Here we do [[AttributeSeq.fromNormalOutput]] because a struct field can also be
   * laterally referenced and we need to properly resolve [[GetStructField]] node.
   */
  private def getLcaCandidates(
      multipartName: Seq[String]): (Seq[Attribute], Seq[String], Option[Attribute]) = {
    val referencedAttribute = lcaRegistry.getAttribute(multipartName.head)
    if (referencedAttribute.isDefined) {
      val attributesForResolution = AttributeSeq.fromNormalOutput(Seq(referencedAttribute.get))
      val (newCandidates, nestedFields) =
        attributesForResolution.getCandidatesForResolution(multipartName, nameComparator)
      (newCandidates, nestedFields, Some(referencedAttribute.get))
    } else {
      (Seq.empty, Seq.empty, None)
    }
  }

  private def createAttributesByName(
      attributes: Seq[Attribute]): IdentifierMap[mutable.ArrayBuffer[Attribute]] = {
    val result = new IdentifierMap[mutable.ArrayBuffer[Attribute]]
    for (attribute <- attributes) {
      result.get(attribute.name) match {
        case Some(attributesForThisName) =>
          attributesForThisName += attribute
        case None =>
          val attributesForThisName = new mutable.ArrayBuffer[Attribute]
          attributesForThisName += attribute

          result += (attribute.name, attributesForThisName)
      }
    }

    result
  }

  private def createAttributeIds(attributes: Seq[Attribute]): HashMap[ExprId, Attribute] = {
    val result = new HashMap[ExprId, Attribute](attributes.size)
    for (attribute <- attributes) {
      result.put(attribute.exprId, attribute)
    }

    result
  }

  /**
   * Resolves a struct star target against visible output first, then eligible metadata output.
   * This prevents metadata from making a visible struct with the same name ambiguous.
   */
  private def resolveNameInStarExpansion(
      nameParts: Seq[String],
      nameComparator: NameComparator): Option[NamedExpression] = {
    val attributesForResolution = AttributeSeq.fromNormalOutput(output)
    attributesForResolution.resolve(nameParts, nameComparator).orElse {
      val metadataAttributesForResolution =
        new AttributeSeq(getMetadataOutputCandidates(hiddenOutput))
      metadataAttributesForResolution.resolve(nameParts, nameComparator)
    }
  }
}

/**
 * The [[NameScopeStack]] is a stack of [[NameScope]]s managed by the [[Resolver]]. Usually the
 * current scope is used for name resolution, but in case of correlated subqueries we can lookup
 * names in the parent scopes. Low-level scope creation is managed internally, and only high-level
 * api like [[pushScope]] and [[popScope]] is available to the resolvers. Freshly-created
 * [[NameScopeStack]] contains an empty root [[NameScope]], which in the context of [[Resolver]]
 * corresponds to the query output.
 */
class NameScopeStack(
    tempVariableManager: TempVariableManager,
    catalogManager: CatalogManager,
    subqueryRegistry: SubqueryRegistry,
    queryBlockScopes: QueryBlockScopeStack,
    planLogger: PlanLogger = new PlanLogger)
    extends SQLConfHelper {
  private val stack = new ArrayDeque[NameScope]
  stack.push(new NameScope(queryBlockScope = queryBlockScopes.current, planLogger = planLogger))

  private val variableResolution = new VariableResolution(tempVariableManager, catalogManager)

  /**
   * Get the current scope, which is a default choice for name resolution.
   */
  def current: NameScope = {
    stack.peek()
  }

  /**
   * Completely overwrite the current scope state with operator `output`, `hiddenOutput`,
   * `availableAliases` and `qualifiedAccessOnlyOutputIds`. If `hiddenOutput`, `availableAliases`
   * or `qualifiedAccessOnlyOutputIds` are not provided, preserve the previous values.
   * Additionally, update nullabilities of attributes in hidden output from new output, so that if
   * attribute was nullable in either old hidden output or new output, it must stay nullable in new
   * hidden output as well.
   *
   * Query-block-scoped state ([[Aggregate]] context, aggregate-list aliases) is held
   * separately by [[QueryBlockScope]] and is not affected by this call.
   *
   * This method is called by the [[Resolver]] when we've calculated the output of an operator that
   * is being resolved. The new output is calculated based on the outputs of operator's children.
   *
   * Example for [[SubqueryAlias]], here we rewrite the current [[NameScope]]'s attributes to
   * prepend subquery qualifier to their names:
   *
   * {{{
   * val qualifier = sa.identifier.qualifier :+ sa.alias
   * scopes.overwriteCurrent(scope.output.map(attribute => attribute.withQualifier(qualifier)))
   * }}}
   *
   * Trivially, we would call this method for every operator in the query plan,
   * however some operators just propagate the output of their children without any changes, so
   * we can omit this call for them (e.g. [[Filter]]).
   *
   * This method should be preferred over [[pushScope]].
   */
  def overwriteCurrent(
      output: Option[Seq[Attribute]] = None,
      hiddenOutput: Option[Seq[Attribute]] = None,
      availableAliases: Option[HashMap[ExprId, Alias]] = None,
      planIdTargetRegistry: Option[PlanIdTargetRegistry] = None,
      qualifiedAccessOnlyOutputIds: Option[HashSet[ExprId]] = None): Unit = {
    val hiddenOutputWithUpdatedNullabilities = updateHiddenOutputProperties(
      output.getOrElse(stack.peek().output),
      hiddenOutput.getOrElse(stack.peek().hiddenOutput)
    )

    val newScope = stack.pop.overwrite(
      output = output,
      hiddenOutput = Some(hiddenOutputWithUpdatedNullabilities),
      availableAliases = availableAliases,
      qualifiedAccessOnlyOutputIds = qualifiedAccessOnlyOutputIds,
      planIdTargetRegistry = planIdTargetRegistry
    )

    stack.push(newScope)
  }

  /**
   * Overwrites `output` of the current [[NameScope]] entry and:
   *  1. Extends hidden output with the provided output. For attributes that appear in both hidden
   *  output and the provided output, the output version takes precedence. This ensures that the
   *  hidden output carries the most up-to-date attribute properties from the current operator.
   *  This is done because resolution of arguments can be done through certain operators by hidden
   *  output. This use case is specific to Dataframe programs. Example:
   *
   *  {{{
   *  val df = (1 to 100).map { i => (i, i % 10, i % 2 == 0) }.toDF("a", "b", "c")
   *  df.select($"a", $"b").filter($"c")
   *  }}}
   *
   *  Unresolved tree would be:
   *
   *  Filter 'c
   *    +- 'Project ['a, 'b]
   *      +- Project [_1 AS a, _2 AS b, _3 AS c]
   *        +- LocalRelation [_1, _2, _3]
   *
   *  As it can be seen in the example above, `c` from the [[Filter]] condition should be resolved
   *  using the `hiddenOutput` (because its child output doesn't contain `c`). That's why in hidden
   *  output we have to have both hidden output from the previous scope and the provided output.
   *  This is done for [[Project]] and [[Aggregate]] operators.
   *
   *  2. updates properties of attributes in hidden output. This includes nullabilities and access
   *  modes. See [[updateHiddenOutputProperties]] for more details.
   *
   *  When `stripMetadataFromHiddenOutput` is `true`, non-qualified-access-only metadata columns
   *  (`isMetadataCol && !qualifiedAccessOnly`) are removed from hidden output before extending.
   *  A regular `GROUP BY` retains its metadata grouping attributes so a query such as
   *  `SELECT _metadata.*, COUNT(*) FROM t GROUP BY ALL ORDER BY _metadata.file_name` can resolve
   *  the sort above the [[Aggregate]]. Grouping analytics instead use grouping attributes produced
   *  by [[Expand]] with different expression IDs, so their original metadata attributes are not
   *  retained here. This is used by operators that redefine their output schema (e.g.
   *  [[Aggregate]], [[Pivot]]) where propagating raw metadata columns would be incorrect.
   *
   *  `qualifiedAccessOnlyOutputIds` is cleared, because the previous output stays only in hidden
   *  output, unless `retainQualifiedAccessOnlyOutput` is `true`. Operators that output all
   *  attributes of their child (e.g. [[BinBy]]) set it.
   *
   *  Query-block-scoped state ([[Aggregate]] context, aggregate-list aliases) is held
   *  separately by [[QueryBlockScope]] and is not affected by this call.
   *
   * @param output The new output attributes for the current scope.
   * @param groupingModifier Controls how hidden output attributes are tagged for access control
   *   above an [[Aggregate]]. See [[GroupingModifier]] for details.
   */
  def overwriteOutputAndExtendHiddenOutput(
      output: Seq[Attribute],
      groupingModifier: GroupingModifier = GroupingModifier.NoGrouping,
      stripMetadataFromHiddenOutput: Boolean = false,
      retainQualifiedAccessOnlyOutput: Boolean = false): Unit = {
    val prevScope = stack.pop

    val outputLookup = new HashMap[ExprId, Attribute](output.size)
    output.foreach { attribute =>
      outputLookup.put(attribute.exprId, attribute)
    }

    val regularGroupingAttributeIds = groupingModifier match {
      case GroupingModifier.GroupBy(attributeIds) => Some(attributeIds)
      case _ => None
    }

    val hiddenOutputWithStrippedMetadata = if (stripMetadataFromHiddenOutput) {
      prevScope.hiddenOutput.filter(attribute =>
        !attribute.isMetadataCol ||
        attribute.qualifiedAccessOnly ||
        regularGroupingAttributeIds.exists(_.contains(attribute.exprId))
      )
    } else {
      prevScope.hiddenOutput
    }

    val refreshedHiddenOutput = hiddenOutputWithStrippedMetadata.map { attribute =>
      outputLookup.get(attribute.exprId) match {
        case null => attribute
        case outputAttribute => outputAttribute
      }
    }

    val hiddenOutputWithUpdatedProperties: Seq[Attribute] = updateHiddenOutputProperties(
      output = output,
      hiddenOutput = refreshedHiddenOutput,
      groupingModifier = groupingModifier
    )

    val resultHiddenOutput = hiddenOutputWithUpdatedProperties ++ output.filter { attribute =>
        prevScope.getHiddenAttributeById(attribute.exprId).isEmpty
      }

    val newUnaggregatedAccessOnlyIds = groupingModifier match {
      case GroupingModifier.GroupingAnalytics(attributeIds) =>
        val result = new HashSet[ExprId](attributeIds.size)
        result.addAll(attributeIds)
        Some(result)
      case _ =>
        None
    }

    val newScope = prevScope.overwrite(
      output = Some(output),
      hiddenOutput = Some(resultHiddenOutput),
      unaggregatedAccessOnlyIds = newUnaggregatedAccessOnlyIds,
      qualifiedAccessOnlyOutputIds = if (retainQualifiedAccessOnlyOutput) {
        None
      } else {
        Some(new HashSet[ExprId])
      }
    )

    stack.push(newScope)
  }

  /**
   * Push a fresh scope to the stack.
   *
   * This method is called by the [[Resolver]] before recursing into the operator's child
   * resolution _only_ in cases where a fresh scope is required.
   *
   * For example, [[Project]] or [[Aggregate]] introduce their own scopes semantically, so that a
   * lower resolution can lookup correlated names:
   *
   * {{{
   * CREATE TABLE IF NOT EXISTS t1 (col1 INT, col2 STRING);
   * CREATE TABLE IF NOT EXISTS t2 (col1 INT, col2 STRING);
   *
   * -- Here we need a scope for the upper [[Project]], and a separate scope for the correlated
   * -- subquery, because its [[Filter]] need to lookup `t1.col1` from the upper scope.
   * -- Those scopes have to be independent to avoid polluting each other's attributes.
   * SELECT col1, (SELECT col2 FROM t2 WHERE t2.col1 == t1.col1 LIMIT 1) FROM t1;
   * }}}
   *
   * Also, we need separate scopes for the operators with multiple children, so that the next
   * child's resolution wouldn't try to work with the data from it's sibling's scope, to avoid
   * all kinds of undefined behavior:
   *
   * {{{
   * pushScope()
   * val resolvedLeftChild = try {
   *    resolve(unresolvedExcept.left)
   * } finally {
   *    popScope()
   * }
   *
   * // Right child should not see the left child's resolution data to avoid subtle bugs, so we
   * // create a fresh scope here.
   *
   * pushScope()
   * val resolvedRightChild = try {
   *    resolve(unresolvedExcept.right)
   * } finally {
   *    popScope()
   * }
   * }}}
   *
   * @param scopeType Indicates the type of this scope. See [[NameScopeType]] for details.
   */
  def pushScope(scopeType: NameScopeType = NameScopeType.Intermediate): Unit = {
    stack.push(
      new NameScope(
        scopeType = scopeType,
        queryBlockScope = queryBlockScopes.current,
        planLogger = planLogger
      )
    )
  }

  /**
   * After finishing the resolution after [[pushScope]], the caller needs to call [[popScope]] to
   * clear the stack. We propagate `hiddenOutput`, `availableAliases` upwards because of name
   * resolution by overwriting their current values with the popped ones, together with
   * `qualifiedAccessOnlyOutputIds` that describe `hiddenOutput`. This is only done for
   * [[NameScopeType.Intermediate]] scopes, which represent operators within the same query block
   * (e.g., nested [[Project]] inside [[Filter]]) whose accumulated resolution state must be
   * visible to subsequent sibling operators. [[NameScopeType.SubqueryRoot]] and
   * [[NameScopeType.Opaque]] scopes do not propagate any state to the parent because they
   * represent independent query blocks whose internal state should not leak out.
   */
  def popScope(): Unit = {
    val childScope = stack.pop()
    if (!stack.isEmpty && childScope.scopeType == NameScopeType.Intermediate) {
      val currentScope = stack.pop()
      stack.push(
        currentScope.overwrite(
          hiddenOutput = Some(childScope.hiddenOutput),
          availableAliases = Some(childScope.availableAliases),
          qualifiedAccessOnlyOutputIds = Some(childScope.qualifiedAccessOnlyOutputIds),
          planIdTargetRegistry = Some(childScope.planIdTargetRegistry)
        )
      )
    }
  }

  /**
   * Move existing plan-id targets through the current operator and register the operator's tag.
   *
   * The plan id is read from `unresolvedOperator` because it is the authoritative carrier of
   * [[LogicalPlan.PLAN_ID_TAG]]. Some operators (e.g. NATURAL/USING joins) resolve into a new node
   * that already carries its own tag, and `copyTagsFrom` will not overwrite it, so the resolved
   * node may not have the plan id even though the unresolved one does.
   */
  def updatePlanIdTargetsForCurrentOperator(unresolvedOperator: LogicalPlan): Unit = {
    val registry = current.planIdTargetRegistry
    val planId = unresolvedOperator.getTagValue(LogicalPlan.PLAN_ID_TAG)
    if (!registry.isEmpty || planId.isDefined) {
      val planIdHiddenOutput = sideChannelHiddenColumns(
        output = current.output,
        hiddenOutput = current.hiddenOutput
      )
      registry.advanceThroughOperator(
        output = current.output,
        hiddenOutput = planIdHiddenOutput
      )
      planId.foreach { id =>
        registry.register(
          planId = id,
          output = current.output,
          hiddenOutput = planIdHiddenOutput
        )
      }
    }
  }

  /**
   * Resolve multipart name into a [[NameTarget]]. The order is as follows:
   * - Try current scope. See [[NameScope.resolveMultipartName]] for more details.
   * - Try the closest outer scope. Only one level of correlation is supported.
   * - Try to resolve `multipartName` as a session (temporary or scripting) variable. See
   *   [[VariableResolution.resolveMultipartName]] for more details.
   *
   * {{{
   * -- 'a' is a simple lookup from the current scope.
   * SELECT a FROM (SELECT col1 AS a FROM VALUES (1));
   * }}}
   *
   * {{{
   * -- `a` in `(SELECT a + 1)` will be wrapped in [[OuterReference]].
   * SELECT a, (SELECT a + 1) AS b FROM (SELECT col1 AS a FROM VALUES (1));
   * }}}
   *
   * The ambiguity between local and outer references is resolved in favour of current:
   * {{{
   * -- There's no correlation here, subquery references its column from the current scope.
   * -- This returns [1, 2].
   * SELECT col1, (SELECT col1 FROM VALUES (2)) AS b FROM VALUES (1)
   * }}}
   *
   * Correlations beyond one level are not supported:
   * {{{
   * -- 3 levels, fails with `UNRESOLVED_COLUMN`.
   * SELECT (
   *   SELECT (
   *     SELECT t1.col1 FROM VALUES (3) AS t3
   *   ) FROM VALUES (2) AS t2
   * ) FROM VALUES (1) AS t1;
   * }}}
   *
   * Correlated references are accessible from lower subquery operators:
   * {{{
   * -- Returns [1, 1]
   *  SELECT
   *   col1, (SELECT * FROM (SELECT t1.col1 FROM VALUES (2) AS t2))
   * FROM
   *   VALUES (1) AS t1;
   * }}}
   *
   * We cannot reference LCA or aggregate expression by alias in the outer scope:
   * {{{
   * -- These examples fail with `UNRESOLVED_COLUMN`.
   * -- LCA in outer scope.
   * SELECT col1 AS a, (SELECT a + 1) AS b FROM VALUES (1);
   * -- Aliased aggregate expression in outer scope.
   * SELECT col1 AS a FROM VALUES (1) GROUP BY a, (SELECT a + 1);
   * }}}
   *
   * Only [[Attribute]]s are wrapped in [[OuterReference]]:
   * {{{
   * -- The subquery's [[Project]] list will contain outer(col1#0).f1.f2.
   * SELECT
   *   col1, (SELECT col1.f1.f2 + 1) AS b
   * FROM
   *   VALUES (named_struct('f1', named_struct('f2', 1)));
   * }}}
   *
   * Examples of session variable resolution:
   * {{{
   * DECLARE a = 1;
   *
   * -- Resolves to variable `a`, returns 2.
   * SELECT a + 1;
   *
   * -- Variables are looked up the last in the resolution order.
   * -- Returns 10, because `a` is resolved as a column from the current scope.
   * SELECT a FROM VALUES (10) t(a);
   * -- Returns 1 row, because `a` is resolved as a column from the outer scope.
   * SELECT * FROM VALUES (10, 10) t(a, b) WHERE b IN (SELECT a);
   * }}}
   */
  def resolveMultipartName(
      multipartName: Seq[String],
      parameters: NameResolutionParameters = NameResolutionParameters()): NameTarget = {
    tryResolvePlanIdTaggedName(parameters).getOrElse {
      val nameTargetFromCurrentScope = current.resolveMultipartName(multipartName, parameters)

      if (nameTargetFromCurrentScope.candidates.nonEmpty) {
        nameTargetFromCurrentScope
      } else {
        // The ownership check comes first, because resolving the name from the outer scope or as
        // a variable can fail, e.g. on a field of a variable that is not a struct. A name that
        // the check finds is not missing either, so an optional reference to it does not resolve
        // to NULL.
        if (isUnresolvableAggregateInputReference(multipartName, parameters)) {
          nameTargetFromCurrentScope
        } else {
          resolveMultipartNameFromOuterScopeOrAsVariable(multipartName, parameters).getOrElse {
            tryResolveOptionalReferenceAsNull(multipartName, parameters)
              .getOrElse(nameTargetFromCurrentScope)
          }
        }
      }
    }
  }

  /**
   * Resolves `multipartName`, which the current scope could not resolve, from the outer scope or
   * else as a variable. See [[resolveMultipartName]] for more details.
   */
  private def resolveMultipartNameFromOuterScopeOrAsVariable(
      multipartName: Seq[String],
      parameters: NameResolutionParameters): Option[NameTarget] = {
    val nameTargetFromOuterScope = resolveMultipartNameFromOuterScope(
      multipartName = multipartName,
      parameters = NameResolutionParameters(
        canResolveNameByHiddenOutput = parameters.canResolveNameByHiddenOutputInSubquery,
        canReferenceAggregatedAccessOnlyAttributes =
          parameters.canReferenceAggregatedAccessOnlyAttributes
      )
    )

    if (nameTargetFromOuterScope.candidates.nonEmpty) {
      Some(nameTargetFromOuterScope)
    } else {
      val nameTargetFromVariableResolution = resolveMultipartNameAsVariable(
        multipartName = multipartName,
        parameters = NameResolutionParameters(
          restrictTempVariableResolutionToReferredNames =
            parameters.restrictTempVariableResolutionToReferredNames,
          resolvingExecuteImmediate = parameters.resolvingExecuteImmediate,
          referredTempVariableNames = parameters.referredTempVariableNames,
          optionalNamePartIndices = parameters.optionalNamePartIndices
        )
      )

      Some(nameTargetFromVariableResolution).filter(_.candidates.nonEmpty)
    }
  }

  /**
   * Whether `multipartName` must stay unresolved instead of resolving from an outer scope or as a
   * variable (see [[NameScope.isUnresolvableAggregateInputReference]]). Above a SELECT DISTINCT or
   * the [[Project]] of a HAVING with an aggregate function missing from the [[Aggregate]], the
   * input columns of the [[Aggregate]] are in the scope below that operator
   * ([[NameScope.getHiddenAggregateScope]]).
   */
  private def isUnresolvableAggregateInputReference(
      multipartName: Seq[String],
      parameters: NameResolutionParameters): Boolean = {
    !conf.getConf(SQLConf.LEGACY_RESOLVE_UNGROUPED_COLUMN_AS_OUTER_REFERENCE_OR_VARIABLE) &&
      parameters.inAggregateInputOwningClause() && {
        val (scope, aggregateInput) = current.getHiddenAggregateScope match {
          case Some(hiddenScope) => (hiddenScope, current.getHiddenAggregateInput)
          case None =>
            (current, current.queryBlockScope.getBaseAggregate.map(_.child.outputSet))
        }
        scope.isUnresolvableAggregateInputReference(multipartName, parameters, aggregateInput)
      }
  }

  /**
   * Expand a [[Star]] expression. The resolution strategy is:
   *   1. If the current scope can resolve the star ([[NameScope.canExpandStarFromCurrentScope]]),
   *      expand it there.
   *   2. Otherwise, try to expand from the nearest outer scope ([[expandStarFromOuterScope]]),
   *      wrapping results in [[OuterReference]].
   *   3. If neither succeeds, fall back to [[NameScope.expandStar]] on the current scope solely
   *      to throw the appropriate error with the correct context (e.g. available column names).
   */
  def expandStar(star: Star): Seq[NamedExpression] = {
    if (current.canExpandStarFromCurrentScope(star)) {
      current.expandStar(star)
    } else {
      val fromOuterScope = expandStarFromOuterScope(star)
      if (fromOuterScope.nonEmpty) {
        fromOuterScope
      } else {
        current.expandStar(star)
      }
    }
  }

  /**
   * Resolve a DataFrame plan-id-tagged [[UnresolvedAttribute]] against the current scope's
   * [[PlanIdTargetRegistry]].
   *
   * Returns `None` -- falling through to the normal name-resolution path -- when there is no
   * plan-id-tagged attribute to resolve, or when the plan id matched a target but the column did
   * not resolve there (`MatchedWithoutCandidate`). The fall-through lets a `Sort`/`Filter` above
   * recover the reference from the hidden output, while a bare projection still fails it. Throws
   * `CANNOT_RESOLVE_DATAFRAME_COLUMN` when no target matches the plan id.
   */
  private def tryResolvePlanIdTaggedName(
      parameters: NameResolutionParameters): Option[NameTarget] = {
    parameters.planIdTaggedAttribute match {
      case Some(unresolvedAttribute) =>
        unresolvedAttribute.getTagValue(LogicalPlan.PLAN_ID_TAG) match {
          case Some(planId) =>
            resolveAgainstPlanIdRegistry(unresolvedAttribute, planId)
          case None =>
            None
        }
      case None =>
        None
    }
  }

  /**
   * Resolve `unresolvedAttribute` against the scope's [[PlanIdTargetRegistry]] for `planId`.
   *
   * A `MatchedWithoutCandidate` -- the plan id matched a target but the column was dropped or
   * shadowed above the tagged node -- returns `None` so the reference falls through to normal name
   * resolution (which lets a `Sort`/`Filter` recover it from the hidden output, while a bare
   * projection still fails it).
   */
  private def resolveAgainstPlanIdRegistry(
      unresolvedAttribute: UnresolvedAttribute,
      planId: Long): Option[NameTarget] = {
    current.planIdTargetRegistry.resolve(unresolvedAttribute, planId, conf.resolver) match {
      case PlanIdResolutionResult.Resolved(nameTarget) =>
        Some(nameTarget)
      case PlanIdResolutionResult.NoTarget =>
        throw QueryCompilationErrors.cannotResolveDataFrameColumn(unresolvedAttribute)
      case PlanIdResolutionResult.MatchedWithoutCandidate =>
        None
    }
  }

  /**
   * Returns the `hiddenOutput` columns that a plan-id-tagged reference can resolve against: the
   * metadata and qualified-access-only side-channel columns (e.g. a natural/USING join key).
   * Columns already in `output`, and regular columns kept in `hiddenOutput` only for `Sort`/
   * `Filter` missing-attribute recovery, are excluded.
   *
   * {{{
   * val df1 = spark.range(2).withColumn("x", $"id" + 1)
   * val df2 = df1.select($"id")
   * df2.sort(df1("x"))   // resolves: `x` dropped from df2's output, but the Sort recovers it
   * df2.select(df1("x")) // fails: a bare projection cannot recover the dropped `x`
   * }}}
   */
  private def sideChannelHiddenColumns(
      output: Seq[Attribute],
      hiddenOutput: Seq[Attribute]): Seq[Attribute] = {
    val outputExprIds = new HashSet[ExprId](output.size)
    output.foreach(attribute => outputExprIds.add(attribute.exprId))
    hiddenOutput.filter { attribute =>
      !outputExprIds.contains(attribute.exprId) &&
      (attribute.isMetadataCol || attribute.qualifiedAccessOnly)
    }
  }

  /**
   * Try to resolve `multipartName` from the outer scope in case we are in a subquery. See
   * [[resolveMultipartName]] for more details.
   */
  private def resolveMultipartNameFromOuterScope(
      multipartName: Seq[String],
      parameters: NameResolutionParameters
  ): NameTarget = {
    var nameTargetFromOuterScope: Option[NameTarget] = None
    var outerScopeLevel = 0

    outerScopes.foreach { outer =>
      if (nameTargetFromOuterScope.isEmpty) {
        outerScopeLevel += 1
        val nameTarget = outer.resolveMultipartName(multipartName, parameters)

        if (nameTarget.candidates.nonEmpty) {
          val candidatesWrappedInOuterReferences = nameTarget.candidates.map { candidate =>
            wrapCandidateInOuterReference(
              candidate = candidate,
              outerScope = outer,
              subqueryScope = subqueryRegistry.currentScope,
              outerScopeLevel = outerScopeLevel
            )
          }
          nameTargetFromOuterScope = Some(
            nameTarget
              .copy(isOuterReference = true, candidates = candidatesWrappedInOuterReferences)
          )
        }
      }
    }
    nameTargetFromOuterScope.getOrElse(NameTarget(candidates = Seq.empty))
  }

  /**
   * Resolves the optional reference `multipartName` that no resolution source could resolve to a
   * static NULL of type VOID, aliased with its last name part, if its first name part that matches
   * no attribute of the current and outer scopes is optional. See
   * [[OptionalReferences.firstUnmatchedNamePartIndex]].
   *
   * {{{
   *   -- `t` has no column `name`:
   *   SELECT t.name? FROM t;
   *   -- Project [null AS name#1]
   * }}}
   */
  private def tryResolveOptionalReferenceAsNull(
      multipartName: Seq[String],
      parameters: NameResolutionParameters): Option[NameTarget] = {
    if (parameters.optionalNamePartIndices.isEmpty) {
      None
    } else {
      val attributeGroups = current.attributeGroupsForNameMatching() ++
        outerScopes.flatMap(_.attributeGroupsForNameMatching())
      if (OptionalReferences.resolvesToNull(
          nameParts = multipartName,
          optionalNamePartIndices = parameters.optionalNamePartIndices,
          attributeGroups = attributeGroups,
          resolver = conf.resolver,
          isVariableQualifier = variableResolution.isVariableQualifier(
            _,
            includeScopeLabels = !parameters.restrictTempVariableResolutionToReferredNames)
        )) {
        Some(
          NameTarget(
            candidates = Seq(OptionalReferences.nullReference()),
            aliasName = Some(multipartName.last),
            output = current.output
          )
        )
      } else {
        None
      }
    }
  }

  /**
   * Try to resolve `multipartName` as a session (temporary or scripting) variable. See
   * [[VariableResolution.resolveMultipartName]] for more details.
   *
   * The variable gets aliased to the last part of the `multipartName`:
   * - One-part name is referenced as is
   * - A variable with a catalog and/or database prefix gets aliased to the actual variable name
   * - A variable with a field extractor gets aliased to the rightmost field
   */
  private def resolveMultipartNameAsVariable(
      multipartName: Seq[String],
      parameters: NameResolutionParameters
  ): NameTarget = {
    variableResolution.resolveMultipartName(
      nameParts = multipartName,
      resolvingView = parameters.restrictTempVariableResolutionToReferredNames,
      referredTempVariableNames = parameters.referredTempVariableNames,
      optionalNamePartIndices = parameters.optionalNamePartIndices
    ) match {
      case Some(variable) =>
        NameTarget(candidates = Seq(variable), aliasName = Some(multipartName.last))
      case None =>
        NameTarget(candidates = Seq.empty)
    }
  }

  /**
   * Expand a [[Star]] expression from the outer scope of a subquery. This is needed for queries
   * like:
   *
   * {{{
   * SELECT (SELECT t1.* FROM VALUES(2) AS t2(col1) LIMIT 1) FROM VALUES(1) AS t1(col1)
   * }}}
   *
   * Where `t1.*` inside the scalar subquery references the outer query's relation `t1`.
   *
   * The method checks the nearest outer scope and, if it can resolve the star, wraps the
   * resulting attributes in [[OuterReference]]. To match the fixed-point analyzer's behavior,
   * only the nearest outer scope is checked, and star expansion is only attempted when the
   * outer operator hosting the subquery is [[Project]], [[Aggregate]], [[CollectMetrics]], or
   * [[LateralJoin]] (see [[SubqueryScope.parentOperator]]).
   *
   * The expanded [[OuterReference]]s are returned bare. Aliasing (to give each a fresh ExprId in
   * the subquery's scope) is owned by the result slot, where `aliasOuterReferenceIfNeeded` only
   * aliases stars that are top-level project/aggregate outputs; stars nested inside an expression
   * (e.g. `COALESCE(t1.*)`) keep bare [[OuterReference]]s.
   *
   * @return expanded attributes wrapped in [[OuterReference]] (or [[Alias]] for struct field
   *         expansion), or empty sequence if the nearest outer scope cannot resolve the star.
   */
  private def expandStarFromOuterScope(star: Star): Seq[NamedExpression] = {
    (star, subqueryRegistry.currentScope.parentOperator) match {
      case (
            starBase: UnresolvedStarBase,
            Some(_: Project | _: Aggregate | _: CollectMetrics | _: LateralJoin)
          ) if starBase.target.isDefined =>
        outerScopes.headOption match {
          case Some(outerScope) if outerScope.canExpandStarFromCurrentScope(star) =>
            outerScope.expandStar(star).map { namedExpression =>
              wrapCandidateInOuterReference(
                candidate = namedExpression,
                outerScope = outerScope,
                subqueryScope = subqueryRegistry.currentScope,
                outerScopeLevel = 1
              ) match {
                case named: NamedExpression =>
                  named
                case other =>
                  throw SparkException.internalError(
                    s"Expected NamedExpression from outer star expansion, got " +
                    s"${other.getClass.getSimpleName}"
                  )
              }
            }
          case _ => Seq.empty
        }
      case _ => Seq.empty
    }
  }

  /**
   * Find the nearest outer scope and return it if we are in a subquery. Only one level of
   * correlation is supported, so at most one scope is returned.
   *
   * [[NameScopeType.Opaque]] scopes act as opaque boundaries - the traversal stops when hitting
   * one because the scope body (e.g., a view, UDF, or procedure) should be resolved in isolation
   * from the enclosing query context. This prevents outer references from leaking in.
   */
  private def outerScopes: mutable.ArrayBuffer[NameScope] = {
    val buffer = mutable.ArrayBuffer.empty[NameScope]
    val iter = stack.iterator
    var hitOpaqueScope = false
    while (iter.hasNext && !hitOpaqueScope && buffer.isEmpty) {
      val scope = iter.next
      scope.scopeType match {
        case NameScopeType.Opaque =>
          hitOpaqueScope = true
        case NameScopeType.SubqueryRoot if iter.hasNext =>
          buffer += iter.next
        case _ =>
      }
    }
    buffer
  }

  /**
   * Wrap candidate in [[OuterReference]]. If the root is not an [[Attribute]], but an
   * [[ExtractValue]] (struct/map/array field reference) or an [[Alias]] (from struct star
   * expansion) we find the actual [[Attribute]] and wrap it in [[OuterReference]]. In case
   * found [[Attribute]] is aliased in the outer scope, we replace it with an [[Attribute]]
   * created from the [[Alias]]. Record the `outerScopeLevel` within the current
   * [[SubqueryScope]] for the [[OuterReference]].
   */
  private def wrapCandidateInOuterReference(
      candidate: Expression,
      outerScope: NameScope,
      subqueryScope: SubqueryScope,
      outerScopeLevel: Int
  ): Expression = {
    candidate match {
      case extractValue: ExtractValue =>
        extractValue.transformUp {
          case attribute: Attribute =>
            val outerReference =
              tryReplaceOuterReferenceAttributeWithAlias(attribute, outerScope)
            subqueryScope.addOuterReferenceScopeLevel(outerReference.exprId, outerScopeLevel)
            outerReference
          case other => other
        }
      case alias: Alias =>
        val wrappedChild = wrapCandidateInOuterReference(
          candidate = alias.child,
          outerScope = outerScope,
          subqueryScope = subqueryScope,
          outerScopeLevel = outerScopeLevel
        )
        alias.withNewChildren(Seq(wrappedChild))
      case attribute: Attribute =>
        val outerReference =
          tryReplaceOuterReferenceAttributeWithAlias(attribute, outerScope)
        subqueryScope.addOuterReferenceScopeLevel(outerReference.exprId, outerScopeLevel)
        outerReference
      case other => other
    }
  }

  /**
   * Try to replace an [[Attribute]] with an [[Attribute]] created out of the [[Alias]] from the
   * outer scope. For example:
   *
   * {{{ SELECT col1 AS alias FROM VALUES('a') GROUP BY col1 HAVING (SELECT col1 = 'a'); }}}
   *
   * Plan should be:
   *
   * {{{
   * Filter cast(scalar-subquery#2 [alias#1] as boolean)
   *    +- Project [(outer(alias#1) = a) AS (outer(col1) = a)#3]
   *       +- OneRowRelation
   * +- Aggregate [col1#0], [col1#0 AS alias#1]
   *    +- LocalRelation [col1#0]
   * }}}
   *
   * As it can be seen, we replace `outer(col1)` with `outer(alias)` but keep the original
   * [[Attribute]] in the name (to be compatible with the fixed-point implementation).
   *
   * When the attribute is replaced, we also store the original attribute's name in
   * [[OuterReference.SINGLE_PASS_OUTER_AGGREGATE_ALIAS_NAME_OVERRIDE]]. If this [[OuterReference]]
   * surfaces as a top-level subquery output and gets aliased (see
   * `ExpressionResolver.aliasOuterReferenceIfNeeded`), the alias takes the original attribute's
   * name rather than the replacement's. Fixed-point names that alias before
   * [[UpdateOuterReferences]] rewrites the reference, so it sees the original name; this keeps
   * both analyzers in sync. For example,
   * `SELECT col1 AS a FROM v GROUP BY col1 HAVING col1 IN (SELECT v.col1 ...)` yields
   * `outer(a#x) AS col1#x` in both analyzers.
   */
  private def tryReplaceOuterReferenceAttributeWithAlias(
      attribute: Attribute,
      outerScope: NameScope): OuterReference = {
    val aggregateListAlias = outerScope.queryBlockScope.getAggregateListAliases
      .collectFirst {
        case alias if alias.child.semanticEquals(attribute) => alias
      }

    val outerReference =
      OuterReference(aggregateListAlias.map(_.toAttribute).getOrElse(attribute))
    outerReference.setTagValue(
      OuterReference.SINGLE_PASS_SQL_STRING_OVERRIDE,
      toPrettySQL(OuterReference(attribute))
    )
    if (aggregateListAlias.isDefined) {
      outerReference.setTagValue(
        OuterReference.SINGLE_PASS_OUTER_AGGREGATE_ALIAS_NAME_OVERRIDE,
        toPrettySQL(attribute)
      )
    }

    outerReference
  }

  /**
   * Update attribute properties when overwriting the current outputs.
   *
   * 1. When the scope gets the new output, we need to refresh nullabilities in its `hiddenOutput`.
   * If an attribute is nullable in either old hidden output or new output, it must remain nullable
   * in new hidden output as well.
   *
   * 2. If we are updating the hidden output on top of an [[Aggregate]], HAVING and ORDER BY clauses
   * may later reference either attributes from grouping expressions, or any other attributes
   * under the condition that they are referenced under [[AggregateExpression]]. We mark those
   * attributes as [[AGGREGATED_ACCESS_ONLY]] to reference them in [[resolveMultipartName]] only
   * if `canReferenceAggregatedAccessOnlyAttributes` is set to `true`.
   * Attributes from grouping expressions lose their access metadata (e.g.
   * [[QUALIFIED_ACCESS_ONLY]]) - grouping expression attributes can be simply referenced given
   * that the relevant expression tree is canonically equal to the grouping expression tree.
   */
  private def updateHiddenOutputProperties(
      output: Seq[Attribute],
      hiddenOutput: Seq[Attribute],
      groupingModifier: GroupingModifier = GroupingModifier.NoGrouping): Seq[Attribute] = {
    val outputLookup = new HashMap[ExprId, Attribute](output.size)
    output.foreach(attribute => outputLookup.put(attribute.exprId, attribute))

    hiddenOutput.map { attribute =>
      val attributeWithUpdatedNullability = if (outputLookup.containsKey(attribute.exprId)) {
        attribute.withNullability(attribute.nullable || outputLookup.get(attribute.exprId).nullable)
      } else {
        attribute
      }

      groupingModifier match {
        case GroupingModifier.GroupBy(attributeIds) =>
          if (attributeIds.contains(attribute.exprId)) {
            attributeWithUpdatedNullability.markAsAllowAnyAccess()
          } else {
            attributeWithUpdatedNullability.markAsAggregatedAccessOnly()
          }
        case GroupingModifier.GroupingAnalytics(attributeIds) =>
          if (attributeIds.contains(attribute.exprId)) {
            attributeWithUpdatedNullability.markAsAllowAnyAccess()
          } else {
            stripIsDuplicateMetadata(attributeWithUpdatedNullability.markAsAggregatedAccessOnly())
          }
        case GroupingModifier.NoGrouping =>
          attributeWithUpdatedNullability
      }
    }
  }

  /**
   * Strips `__is_duplicate` metadata so the attribute survives `AttributeSeq` candidate pruning
   * when it is the sole pre-Expand representative for a grouping column.
   */
  private def stripIsDuplicateMetadata(attribute: Attribute): Attribute = {
    if (attribute.metadata.contains("__is_duplicate")) {
      attribute.withMetadata(
        new MetadataBuilder()
          .withMetadata(attribute.metadata)
          .remove("__is_duplicate")
          .build()
      )
    } else {
      attribute
    }
  }
}
