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

import java.util.HashMap

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.spark.SparkException
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.QueryPlanningTracker
import org.apache.spark.sql.catalyst.analysis.{
  withPosition,
  AnalysisContext,
  AnalysisErrorAt,
  CleanupAliases,
  FunctionResolution,
  MultiInstanceRelation,
  PullOutNondeterministic,
  RelationCache,
  RelationResolution,
  ResolvedInlineTable,
  UnresolvedHaving,
  UnresolvedInlineTable,
  UnresolvedRelation,
  UnresolvedSubqueryColumnAliases,
  ValidateSubqueryExpression
}
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeSet,
  EliminateResolvedPipeSetInputs,
  Expression,
  ExprId,
  PipeSetBoundary,
  PipeSetInput
}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.util.{EvaluateUnresolvedInlineTable, MetadataColumnHelper}
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryErrorsBase}

/**
 * The Resolver implements a single-pass bottom-up analysis algorithm in the Catalyst.
 *
 * The functions here generally traverse the [[LogicalPlan]] nodes recursively,
 * constructing and returning the resolved [[LogicalPlan]] nodes bottom-up.
 * This is the primary entry point for implementing SQL and DataFrame plan analysis,
 * wherein the [[resolve]] method accepts a fully unresolved [[LogicalPlan]] and returns
 * a fully resolved [[LogicalPlan]] in response with all data types and attribute
 * reference ID assigned for valid requests. This resolver also takes responsibility
 * to detect any errors in the initial SQL query or DataFrame and return appropriate
 * error messages including precise parse locations wherever possible.
 *
 * The Resolver is a one-shot object per each SQL/DataFrame logical plan, the calling code must
 * re-create it for every new analysis run.
 *
 * @param catalogManager [[CatalogManager]] for relation and identifier resolution.
 * @param extensions A list of [[ResolverExtension]]s that will be used to resolve external
 *   operators.
 * @param metadataResolverExtensions A list of [[ResolverExtension]]s that will be used to resolve
 *   relation operators in [[MetadataResolver]].
 * @param externalRelationResolution An optional [[RelationResolution]] with to override the default
 *   one. The default is constructed using [[Resolver.createRelationResolution]].
 * @param hintResolutionRules Single-pass hint resolution rules, applied before relation metadata
 *   is resolved. This constructor defaults the list to an empty sequence. [[HybridAnalyzer]]
 *   passes [[Analyzer.singlePassHintResolutionRules]], which defaults to the fixed-point
 *   Analyzer's `injectHintResolutionRule` sequence and may be overridden with a different list.
 *   See [[HintResolutionRunner]].
 */
class Resolver(
    catalogManager: CatalogManager,
    sharedRelationCache: RelationCache = RelationCache.empty,
    override val extensions: Seq[ResolverExtension] = Seq.empty,
    metadataResolverExtensions: Seq[ResolverExtension] = Seq.empty,
    externalRelationResolution: Option[RelationResolution] = None,
    extendedRewriteRules: Seq[Rule[LogicalPlan]] = Seq.empty,
    tracker: Option[QueryPlanningTracker] = None,
    hintResolutionRules: Seq[Rule[LogicalPlan]] = Seq.empty)
    extends LogicalPlanResolver
    with ResolverMetricTracker
    with DelegatesResolutionToExtensions
    with QueryErrorsBase
    with RetainsOriginalJoinOutput {
  private val planLogger = new PlanLogger
  private val subqueryRegistry = new SubqueryRegistry
  private val scopes = new NameScopeStack(
    tempVariableManager = catalogManager.tempVariableManager,
    catalogManager = catalogManager,
    subqueryRegistry = subqueryRegistry,
    planLogger = planLogger
  )
  private val cteRegistry = new CteRegistry
  private val identifierAndCteSubstitutor = new IdentifierAndCteSubstitutor
  private val hintResolutionRunner = new HintResolutionRunner(hintResolutionRules)
  private val operatorResolutionContextStack = new OperatorResolutionContextStack
  private val relationResolution = externalRelationResolution.getOrElse {
    Resolver.createRelationResolution(catalogManager, sharedRelationCache)
  }
  private val functionResolution = new FunctionResolution(catalogManager, relationResolution)
  private val expressionResolver = new ExpressionResolver(this, functionResolution, planLogger)
  private val aggregateResolver = new AggregateResolver(this, expressionResolver)
  private val expressionIdAssigner = expressionResolver.getExpressionIdAssigner
  private val autoGeneratedAliasProvider = expressionResolver.getAutoGeneratedAliasProvider
  private val projectResolver = new ProjectResolver(this, expressionResolver)
  private val viewResolver = new ViewResolver(resolver = this, catalogManager = catalogManager)
  private val setOperationLikeResolver =
    new SetOperationLikeResolver(this, expressionResolver)
  private val filterResolver = new FilterResolver(this, expressionResolver)
  private val sortResolver = new SortResolver(this, expressionResolver)
  private val joinResolver = new JoinResolver(this, expressionResolver)
  private val asOfJoinResolver = new AsOfJoinResolver(this, expressionResolver)
  private val havingResolver = new HavingResolver(this, expressionResolver)

  /**
   * Sequence of post-resolution rules that should be applied on the result of single-pass
   * resolution.
   */
  private val planRewriteRules: Seq[Rule[LogicalPlan]] = Seq(
    PruneMetadataColumns,
    CleanupAliases,
    PullOutNondeterministic
  )

  /**
   * `planRewriter` is used to rewrite the plan and the subqueries inside by applying
   * `planRewriteRules`.
   */
  private val planRewriter = new PlanRewriter(
    planRewriteRules,
    extendedRewriteRules :+ EliminateResolvedPipeSetInputs)

  /**
   * [[relationMetadataProvider]] is used to resolve metadata for relations. It's initialized with
   * the default implementation [[MetadataResolver]] here and is called in
   * [[lookupMetadataAndResolve]] on the unresolved logical plan to visit it (both operators and
   * expressions) to resolve the metadata and populate its internal state. It's later queried by
   * [[resolveRelation]] to get the plan with resolved metadata (for example, a [[View]] or an
   * [[UnresolvedCatalogRelation]]) based on the [[UnresolvedRelation]].
   *
   * If the [[AnalyzerBridgeState]] is provided, we reset the this provider to the
   * [[BridgedRelationMetadataProvider]] and later stick to it forever without resorting to the
   * actual blocking metadata resolution.
   */
  private var relationMetadataProvider: RelationMetadataProvider = new MetadataResolver(
    catalogManager,
    relationResolution,
    metadataResolverExtensions
  )

  /**
   * Get [[NameScopeStack]] bound to the used [[Resolver]].
   */
  def getNameScopes: NameScopeStack = scopes

  /**
   * Get [[OperatorResolutionContextStack]].
   */
  def getOperatorResolutionContextStack: OperatorResolutionContextStack =
    operatorResolutionContextStack

  /**
   * Get the [[CteRegistry]] which is a single instance per query resolution.
   */
  def getCteRegistry: CteRegistry = cteRegistry

  /**
   * Get the [[SubqueryRegistry]] which is a single instance per query resolution.
   */
  def getSubqueryRegistry: SubqueryRegistry = subqueryRegistry

  /**
   * Get the [[ViewResolver]] bound to the used [[Resolver]].
   */
  def getViewResolver: ViewResolver = viewResolver

  /**
   * This method is a top-level analysis entry point:
   * 1. Substitute IDENTIFIERs and CTEs in the `unresolvedPlan` using
   *    [[IdentifierAndCteSubstitutor]];
   * 2. Apply the injected hint resolution rules using [[HintResolutionRunner]]. Those rules run
   *    before the metadata lookup, because the fixed-point analyzer completes its "Hints" batch
   *    before resolving relations, and because they have to be able to rewrite an
   *    [[UnresolvedRelation]] before its metadata (and, for path-based relations, its file
   *    listing) is resolved;
   * 3. Resolve the metadata for the plan using [[MetadataResolver]]. When
   *    [[ANALYZER_SINGLE_PASS_RESOLVER_RELATION_BRIDGING_ENABLED]] is enabled, we need to
   *    re-instantiate the [[RelationMetadataProvider]] as [[View]] resolution context might have
   *    changed in the meantime;
   * 4. Resolve the plan using [[resolve]].
   * 5. Rewrites the plan using rules configured in the [[planRewriter]]. The plan rewrite is
   *    necessary in order to either fully resolve the plan or stay compatible with the fixed-point
   *    analyzer.
   *    Rewriting is done in `lookupMetadataAndResolve` so rules are applied after the main
   *    resolution both on the main plan and on the views. This is important so we apply these
   *    rules using proper configs that were stored in the [[View]] during its creation. Otherwise,
   *    rewrite rules that depend on config values may transform the plan incorrectly if we use
   *    the wrong config value (i.e. the current session config instead of the one stored in the
   *    view descriptor).
   *
   * This method is called for the top-level query and each unresolved [[View]].
   */
  def lookupMetadataAndResolve(
      unresolvedPlan: LogicalPlan,
      analyzerBridgeState: Option[AnalyzerBridgeState] = None): LogicalPlan = {
    recordProfile("lookupMetadataAndResolve") {
      planLogger.logPlanResolutionEvent(unresolvedPlan, "IDENTIFIER and CTE substitution")

      val planAfterSubstitution = identifierAndCteSubstitutor.substitutePlan(unresolvedPlan)

      planLogger.logPlanResolutionEvent(planAfterSubstitution, "Hint resolution")

      val planAfterHintResolution =
        hintResolutionRunner.resolveWithSubqueries(planAfterSubstitution)

      planLogger.logPlanResolutionEvent(planAfterHintResolution, "Metadata lookup")

      relationMetadataProvider = analyzerBridgeState match {
        case Some(analyzerBridgeState) =>
          new BridgedRelationMetadataProvider(
            catalogManager,
            relationResolution,
            analyzerBridgeState,
            viewResolver
          )
        case None =>
          relationMetadataProvider
      }

      relationMetadataProvider.resolve(planAfterHintResolution)

      planLogger.logPlanResolutionEvent(planAfterHintResolution, "Main resolution")

      planAfterHintResolution.setTagValue(ResolverTag.TOP_LEVEL_OPERATOR, ())

      val resolvedPlan =
        recordProfile("resolve") {
          resolve(planAfterHintResolution)
        }
      val resolvedPlanWithOriginalJoinOutput = retainOriginalJoinOutputAtBoundary(
        plan = resolvedPlan,
        outputExpressions = scopes.current.output
      )

      recordProfile("rewrite") {
        planRewriter.rewriteWithSubqueries(resolvedPlanWithOriginalJoinOutput)
      }
    }
  }

  /**
   * This method takes an unresolved [[LogicalPlan]] and chooses the right `resolve*` method using
   * pattern matching on the `unresolvedPlan` type. This pattern matching enumerates all the
   * operator node types that are supported by the single-pass analysis.
   *
   * When developers introduce a new unresolved node type to the Catalyst, they should implement
   * a corresponding `resolve*` method in the [[Resolver]] and add it to this pattern match
   * list.
   *
   * [[resolve]] will be called recursively during the unresolved plan traversal eventually
   * producing a fully resolved plan or a descriptive error message.
   */
  override def resolve(unresolvedPlan: LogicalPlan): LogicalPlan = {
    val previousOrigin = CurrentOrigin.get
    CurrentOrigin.set(unresolvedPlan.origin)

    operatorResolutionContextStack.push(unresolvedPlan)

    try {
      planLogger.logPlanResolutionEvent(unresolvedPlan, "Unresolved plan")

      val resolvedPlan =
        unresolvedPlan match {
          case unresolvedJoin: Join =>
            joinResolver.resolve(unresolvedJoin)
          case unresolvedAsOfJoin: AsOfJoin =>
            asOfJoinResolver.resolve(unresolvedAsOfJoin)
          case unresolvedWith: UnresolvedWith =>
            resolveWith(unresolvedWith)
          case withCte: WithCTE =>
            handleResolvedWithCte(withCte)
          case unresolvedProject: Project =>
            projectResolver.resolve(unresolvedProject)
          case unresolvedPipeSetInput: PipeSetInput =>
            resolvePipeSetInput(unresolvedPipeSetInput)
          case unresolvedPipeSetBoundary: PipeSetBoundary =>
            resolvePipeSetBoundary(unresolvedPipeSetBoundary)
          case unresolvedAggregate: Aggregate =>
            aggregateResolver.resolve(unresolvedAggregate)
          case unresolvedFilter: Filter =>
            filterResolver.resolve(unresolvedFilter)
          case unresolvedHaving: UnresolvedHaving =>
            havingResolver.resolve(unresolvedHaving)
          case unresolvedSubqueryColumnAliases: UnresolvedSubqueryColumnAliases =>
            resolveSubqueryColumnAliases(unresolvedSubqueryColumnAliases)
          case unresolvedSubqueryAlias: SubqueryAlias =>
            resolveSubqueryAlias(unresolvedSubqueryAlias)
          case unresolvedView: View =>
            viewResolver.resolve(unresolvedView)
          case unresolvedGlobalLimit: GlobalLimit =>
            resolveGlobalLimit(unresolvedGlobalLimit)
          case unresolvedLocalLimit: LocalLimit =>
            resolveLocalLimit(unresolvedLocalLimit)
          case unresolvedOffset: Offset =>
            resolveOffset(unresolvedOffset)
          case unresolvedTail: Tail =>
            resolveTail(unresolvedTail)
          case unresolvedDistinct: Distinct =>
            resolveDistinct(unresolvedDistinct)
          case unresolvedRelation: UnresolvedRelation =>
            resolveRelation(unresolvedRelation)
          case unresolvedCteRelationRef: UnresolvedCteRelationRef =>
            resolveCteRelationRef(unresolvedCteRelationRef)
          case cteRelationDef: CTERelationDef =>
            handleResolvedCteRelationDef(cteRelationDef)
          case cteRelationRef: CTERelationRef =>
            handleLeafOperator(cteRelationRef)
          case unresolvedInlineTable: UnresolvedInlineTable =>
            resolveInlineTable(unresolvedInlineTable)
          case unresolvedSetOperationLike @ (_: Union | _: SetOperation) =>
            setOperationLikeResolver.resolve(unresolvedSetOperationLike)
          case unresolvedSort: Sort =>
            sortResolver.resolve(unresolvedSort)
          // See the reason why we have to match both [[LocalRelation]] and [[ResolvedInlineTable]]
          // in the [[resolveInlineTable]] scaladoc
          case resolvedInlineTable: ResolvedInlineTable =>
            handleLeafOperator(resolvedInlineTable)
          case localRelation: LocalRelation =>
            handleLeafOperator(localRelation)
          case unresolvedOneRowRelation: OneRowRelation =>
            handleLeafOperator(unresolvedOneRowRelation)
          case unresolvedRange: Range =>
            handleLeafOperator(unresolvedRange)
          case hiveTableRelation: HiveTableRelation =>
            handleLeafOperator(hiveTableRelation)
          case supervisingCommand: SupervisingCommand =>
            resolveSupervisingCommand(supervisingCommand)
          case repartition: Repartition =>
            resolveRepartition(repartition)
          case sample: Sample =>
            resolveSample(sample)
          case _ =>
            tryDelegateResolutionToExtension(unresolvedPlan).getOrElse {
              handleUnmatchedOperator(unresolvedPlan)
            }
        }

      withPosition(unresolvedPlan) {
        validateResolvedOperatorGenerically(resolvedPlan)
      }

      planLogger.logPlanResolution(unresolvedPlan, resolvedPlan)

      resolvedPlan.copyTagsFrom(unresolvedPlan)

      resolvedPlan
    } finally {
      operatorResolutionContextStack.pop()
      CurrentOrigin.set(previousOrigin)
    }
  }

  /**
   * Resolves the input marker of a pipe SET assignment and exposes its original qualified row as
   * hidden output. The visible output remains unchanged so unqualified references continue to see
   * the values produced by earlier assignments.
   */
  private def resolvePipeSetInput(unresolvedPipeSetInput: PipeSetInput): LogicalPlan = {
    val resolvedPipeSetInput =
      unresolvedPipeSetInput.copy(child = resolve(unresolvedPipeSetInput.child))
    val hiddenOutput = mergePipeSetInputMetadataOutput(
      scopes.current.hiddenOutput,
      resolvedPipeSetInput.metadataOutput
    )
    scopes.overwriteCurrent(hiddenOutput = Some(hiddenOutput))
    resolvedPipeSetInput
  }

  /**
   * Merges the metadata output of a resolved [[PipeSetInput]] into the scope's hidden output.
   * Each hidden attribute takes the next unused metadata entry with its expression ID, preferring
   * one with the same pipe SET retained mark, and the unused metadata entries follow in their
   * order. The preference matters for a hidden USING join key that a projection re-exposed: the
   * metadata output has it both as part of the retained input row and as the hidden key, and the
   * scope's hidden key must stay the hidden key, as in the fixed-point analyzer.
   */
  private def mergePipeSetInputMetadataOutput(
      hiddenOutput: Seq[Attribute],
      metadataOutput: Seq[Attribute]): Seq[Attribute] = {
    val metadata = metadataOutput.toIndexedSeq
    val unusedIndices = mutable.HashMap.empty[(ExprId, Boolean), mutable.Queue[Int]]
    metadata.zipWithIndex.foreach {
      case (attribute, index) =>
        unusedIndices
          .getOrElseUpdate((attribute.exprId, attribute.pipeSetRetained), mutable.Queue.empty[Int])
          .enqueue(index)
    }
    val used = Array.fill(metadata.length)(false)
    def takeUnused(exprId: ExprId, pipeSetRetained: Boolean): Option[Attribute] =
      unusedIndices.get((exprId, pipeSetRetained)).filter(_.nonEmpty).map { indices =>
        val index = indices.dequeue()
        used(index) = true
        metadata(index)
      }
    // Materialized so that the bookkeeping completes before the unused entries are collected.
    val mergedHiddenOutput = hiddenOutput.toIndexedSeq.map { attribute =>
      takeUnused(attribute.exprId, attribute.pipeSetRetained)
        .orElse(takeUnused(attribute.exprId, !attribute.pipeSetRetained))
        .getOrElse(attribute)
    }
    mergedHiddenOutput ++ metadata.zipWithIndex.collect {
      case (attribute, index) if !used(index) => attribute
    }
  }

  /**
   * Resolves the boundary that hides the columns pipe SET retained from the operators above a
   * parsed SQL query. In the scope's hidden output it keeps a retained attribute only when the
   * boundary's metadata output still has an attribute with its expression ID, such as a metadata
   * column or a hidden USING join key that a projection below the SET re-exposed, and then in that
   * form. Other hidden attributes, such as the hidden keys of a USING or NATURAL join below the
   * SET, are kept as they are. Like a [[SubqueryAlias]], it trims its child to the scope output,
   * so the other retained columns that a non-top-level SET projection appended do not leak above
   * it; the appended columns of the kept attributes stay, and [[PruneMetadataColumns]] removes
   * those that nothing above references.
   */
  private def resolvePipeSetBoundary(unresolvedPipeSetBoundary: PipeSetBoundary): LogicalPlan = {
    val resolvedChild = resolve(unresolvedPipeSetBoundary.child)

    val metadataOutputByExprId = PipeSetBoundary(resolvedChild).metadataOutput
      .map(attribute => attribute.exprId -> attribute)
      .toMap
    val keptRetainedExprIds = new java.util.HashSet[ExprId]
    val keptOtherExprIds = new java.util.HashSet[ExprId]
    // Materialized so that the bookkeeping completes before the kept appended output reads it.
    val hiddenOutput = scopes.current.hiddenOutput.toIndexedSeq.flatMap { attribute =>
      if (attribute.pipeSetRetained) {
        // A retained row can repeat an attribute; keep at most one entry for it.
        metadataOutputByExprId.get(attribute.exprId).filter { _ =>
          keptRetainedExprIds.add(attribute.exprId)
        }
      } else {
        keptOtherExprIds.add(attribute.exprId)
        Some(attribute)
      }
    }

    // A non-top-level SET projection appends the retained row and the hidden join keys that its
    // input carries, as qualified-access-only columns.
    val scopeOutputExprIds = scopes.current.output.map(_.exprId).toSet
    val keptAppendedOutput = resolvedChild.output.filter { attribute =>
      !scopeOutputExprIds.contains(attribute.exprId) &&
      (keptRetainedExprIds.contains(attribute.exprId) ||
        (attribute.qualifiedAccessOnly && !attribute.pipeSetRetained &&
          keptOtherExprIds.contains(attribute.exprId)))
    }
    val resolvedChildWithScopeOutput = retainOriginalJoinOutputAtBoundary(
      plan = resolvedChild,
      outputExpressions = scopes.current.output ++ keptAppendedOutput
    )
    scopes.overwriteCurrent(hiddenOutput = Some(hiddenOutput))

    unresolvedPipeSetBoundary.copy(child = resolvedChildWithScopeOutput)
  }

  /**
   * [[UnresolvedWith]] contains a list of unresolved CTE definitions, which are represented by
   * (name, subquery) pairs, and an actual child query. First we resolve the CTE definitions
   * strictly in their declaration order, so they become available for other lower definitions
   * (lower both in this WITH clause list and in the plan tree) and for the [[UnresolvedWith]] child
   * query. After that, we resolve the child query. Optionally, if this is a root [[CteScope]],
   * we return a [[WithCTE]] operator with all the resolved [[CTERelationDef]]s merged together
   * from this scope and child scopes. Otherwise, we return the resolved child query so that
   * the resolved [[CTERelationDefs]] propagate up and will be merged together later.
   *
   * See [[CteScope]] scaladoc for all the details on how CTEs are resolved.
   */
  private def resolveWith(unresolvedWith: UnresolvedWith): LogicalPlan = {
    for (cteRelation <- unresolvedWith.cteRelations) {
      expressionIdAssigner.pushMapping()
      scopes.pushScope()
      cteRegistry.pushScope()

      val resolvedCtePlan = try {
        val plan = resolve(cteRelation.plan)
        retainOriginalJoinOutputAtBoundary(
          plan = plan,
          outputExpressions = scopes.current.output
        )
      } finally {
        cteRegistry.popScope()
        scopes.popScope()
        expressionIdAssigner.popMapping()
      }

      cteRegistry.currentScope.registerCte(
        cteRelation.name,
        CTERelationDef(resolvedCtePlan, materialized = cteRelation.materialized))
    }

    cteRegistry.pushScope()

    val resolvedChild = try {
      resolve(unresolvedWith.child)
    } finally {
      cteRegistry.popScope()
    }

    cteRegistry.currentScope.tryPutWithCTE(
      unresolvedOperator = unresolvedWith,
      resolvedOperator = resolvedChild
    )
  }

  /**
   * We may meet resolved [[WithCTE]] while traversing partially resolved trees in DataFrame
   * programs. In that case we simply recurse into the CTE definitions and the main plan under
   * new scopes and mappings.
   */
  private def handleResolvedWithCte(withCte: WithCTE): LogicalPlan = {
    val resolvedCteDefs = withCte.cteDefs.map { cteDef =>
      expressionIdAssigner.pushMapping()
      scopes.pushScope()
      cteRegistry.pushScope()

      try {
        resolve(cteDef).asInstanceOf[CTERelationDef]
      } finally {
        cteRegistry.popScope()
        scopes.popScope()
        expressionIdAssigner.popMapping()
      }
    }

    val resolvedPlan = resolve(withCte.plan)

    WithCTE(plan = resolvedPlan, cteDefs = resolvedCteDefs)
  }

  /**
   * [[UnresolvedSubqueryColumnAliases]] creates a [[Project]] on top of a [[SubqueryAlias]] with
   * the specified attribute aliases. Example:
   *
   * {{{
   * -- The output schema is [a: INT, b: INT]
   * SELECT t.a, t.b FROM VALUES (1, 2) t (a, b);
   * }}}
   */
  private def resolveSubqueryColumnAliases(
      unresolvedSubqueryColumnAliases: UnresolvedSubqueryColumnAliases): LogicalPlan = {
    val resolvedChild = resolve(unresolvedSubqueryColumnAliases.child)

    if (unresolvedSubqueryColumnAliases.outputColumnNames.size != scopes.current.output.size) {
      throw QueryCompilationErrors.aliasNumberNotMatchColumnNumberError(
        unresolvedSubqueryColumnAliases.outputColumnNames.size,
        scopes.current.output.size,
        unresolvedSubqueryColumnAliases
      )
    }

    val projectList =
      scopes.current.output.zip(unresolvedSubqueryColumnAliases.outputColumnNames).map {
        case (attr, columnName) =>
          autoGeneratedAliasProvider.newAlias(child = attr, name = Some(columnName))
      }

    scopes.overwriteCurrent(output = Some(projectList.map(_.toAttribute)))

    Project(projectList = projectList, child = resolvedChild)
  }

  /**
   * [[SubqueryAlias]] has a single child and an identifier. We need to resolve the child and update
   * the scope with the output, since upper expressions can reference [[SubqueryAlias]]es output by
   * its identifier.
   *
   * Hidden output is reset when [[SubqueryAlias]] is reached during tree traversal. This has to be
   * done because upper SQL projection (or DataFrame) cannot look down into the previous
   * [[SubqueryAlias]]'s hidden output.
   * Examples (both will throw `UNRESOLVED_COLUMN` exception):
   *
   *  1. SQL
   *  {{{
   *  -- `hiddenOutput` and `availableAliases` will be reset at [[SubqueryAlias]]. Therefore both
   *  -- `output` and `hiddenOutput` will be [`col2`]. Because of that, `UNRESOLVED_COLUMN` is
   *  -- thrown when resolving `col1`
   *  SELECT col1 FROM (SELECT col2 FROM VALUES (1, 2));
   *  }}}
   *
   *  2. DataFrame
   *  {{{ spark.sql("SELECT * FROM VALUES (1, 2)").select("col1").as("q1").select("col2"); }}}
   */
  private def resolveSubqueryAlias(unresolvedSubqueryAlias: SubqueryAlias): LogicalPlan = {
    val resolvedChild = resolve(unresolvedSubqueryAlias.child)
    val resolvedChildWithOriginalOutput = retainOriginalJoinOutputAtBoundary(
      plan = resolvedChild,
      outputExpressions = scopes.current.output
    )
    val resolvedSubqueryAlias =
      unresolvedSubqueryAlias.copy(child = resolvedChildWithOriginalOutput)

    val qualifier = resolvedSubqueryAlias.identifier.qualifier :+ resolvedSubqueryAlias.alias
    val output = scopes.current.output.map(attribute => attribute.withQualifier(qualifier))
    scopes.overwriteCurrent(
      output = Some(output),
      hiddenOutput = Some(output),
      availableAliases = Some(new HashMap[ExprId, Alias])
    )

    resolvedSubqueryAlias
  }

  /**
   * Resolve [[GlobalLimit]]. We have to resolve its child and resolve and validate its limit
   * expression.
   */
  private def resolveGlobalLimit(unresolvedGlobalLimit: GlobalLimit): LogicalPlan = {
    val resolvedChild = resolve(unresolvedGlobalLimit.child)

    val resolvedLimitExpr = expressionResolver.resolveLimitLikeExpression(
      unresolvedGlobalLimit.limitExpr,
      unresolvedGlobalLimit.copy(child = resolvedChild)
    )

    GlobalLimit(resolvedLimitExpr, resolvedChild)
  }

  /**
   * Resolve [[LocalLimit]]. We have to resolve its child and resolve and validate its limit
   * expression.
   */
  private def resolveLocalLimit(unresolvedLocalLimit: LocalLimit): LogicalPlan = {
    val resolvedChild = resolve(unresolvedLocalLimit.child)

    val resolvedLimitExpr = expressionResolver.resolveLimitLikeExpression(
      unresolvedLocalLimit.limitExpr,
      unresolvedLocalLimit.copy(child = resolvedChild)
    )

    LocalLimit(resolvedLimitExpr, resolvedChild)
  }

  /**
   * Resolve [[Offset]]. We have to resolve its child and resolve and validate its offset
   * expression.
   */
  private def resolveOffset(unresolvedOffset: Offset): LogicalPlan = {
    val resolvedChild = resolve(unresolvedOffset.child)

    val resolvedOffsetExpr = expressionResolver.resolveLimitLikeExpression(
      unresolvedOffset.offsetExpr,
      unresolvedOffset.copy(child = resolvedChild)
    )

    Offset(resolvedOffsetExpr, resolvedChild)
  }

  /**
   * Resolve [[Tail]]. We have to resolve its child and resolve and validate its limit
   * expression.
   */
  private def resolveTail(unresolvedTail: Tail): LogicalPlan = {
    val resolvedChild = resolve(unresolvedTail.child)

    val resolvedTailExpr = expressionResolver.resolveLimitLikeExpression(
      unresolvedTail.limitExpr,
      unresolvedTail.copy(child = resolvedChild)
    )

    Tail(resolvedTailExpr, resolvedChild)
  }

  /**
   * [[Distinct]] operator doesn't require any special resolution.
   * We validate results of the resolution using the [[OperatorWithUncomparableTypeValidator]]
   * ([[MapType]], [[VariantType]] and [[FileType]] are not supported under [[Distinct]] operator).
   *
   * `hiddenOutput` and `availableAliases` are reset when [[Distinct]] is reached during tree
   * traversal.
   */
  private def resolveDistinct(unresolvedDistinct: Distinct): LogicalPlan = {
    val resolvedDistinct = unresolvedDistinct.copy(child = resolve(unresolvedDistinct.child))

    OperatorWithUncomparableTypeValidator.validate(resolvedDistinct, scopes.current.output)

    scopes.overwriteCurrent(
      hiddenOutput = Some(scopes.current.output),
      availableAliases = Some(new HashMap[ExprId, Alias])
    )
    resolvedDistinct
  }
  /**
   * [[UnresolvedRelation]] was previously looked up by the [[MetadataResolver]] and now we need to:
   * - Get the specific relation with metadata from `relationsWithResolvedMetadata`, like
   *   [[UnresolvedCatalogRelation]], or throw an error if it wasn't found
   * - Resolve it further, usually using extensions, like [[DataSourceResolver]]
   */
  private def resolveRelation(unresolvedRelation: UnresolvedRelation): LogicalPlan = {
    viewResolver.withSourceUnresolvedRelation(unresolvedRelation) {
      val maybeResolvedRelation =
        relationMetadataProvider.getRelationWithResolvedMetadata(unresolvedRelation)

      val resolvedRelation = maybeResolvedRelation match {
        case Some(relationsWithResolvedMetadata) =>
          planLogger.logPlanResolutionEvent(
            relationsWithResolvedMetadata,
            "Relation metadata retrieved"
          )

          relationsWithResolvedMetadata
        case None =>
          val multipartId = unresolvedRelation.multipartIdentifier
          val catalogPath = {
            val ctx = AnalysisContext.get.catalogAndNamespace
            if (ctx.nonEmpty) ctx
            else (catalogManager.currentCatalog.name() +: catalogManager.currentNamespace).toSeq
          }
          val searchPath = catalogManager
            .sqlResolutionPathEntries(catalogPath.head, catalogPath.tail.toSeq)
            .map(toSQLId)
          unresolvedRelation.tableNotFound(multipartId, searchPath)
      }

      resolve(resolvedRelation)
    }
  }

  /**
   * Resolve the [[UnresolvedCteRelationRef]] which was previously introduced by the
   * [[IdentifierAndCteSubstitutor]].
   */
  private def resolveCteRelationRef(
      unresolvedCteRelationRef: UnresolvedCteRelationRef): LogicalPlan = {
    val cteRelationRef = cteRegistry.resolveCteName(unresolvedCteRelationRef.name) match {
      case Some(cteRelationDef) =>
        planLogger.logPlanResolutionEvent(cteRelationDef, "CTE definition resolved")

        createCteRelationRef(
          name = unresolvedCteRelationRef.name,
          cteRelationDef = cteRelationDef
        )
      case None =>
        unresolvedCteRelationRef.tableNotFound(Seq(unresolvedCteRelationRef.name))
    }

    resolve(cteRelationRef)
  }

  /**
   * We may meet resolved [[CTERelationRef]] while traversing partially resolved trees in DataFrame
   * programs. In that case we simply recurse into the child plan.
   */
  private def handleResolvedCteRelationDef(cteRelationDef: CTERelationDef): LogicalPlan = {
    val resolvedChild = resolve(cteRelationDef.child)
    val resolvedChildWithOriginalOutput = retainOriginalJoinOutputAtBoundary(
      plan = resolvedChild,
      outputExpressions = scopes.current.output
    )
    cteRelationDef.copy(child = resolvedChildWithOriginalOutput)
  }

  /**
   * [[UnresolvedInlineTable]] resolution requires all the rows to be resolved first. After that we
   * use [[EvaluateUnresolvedInlineTable]] and try to evaluate the row expressions if possible to
   * get [[LocalRelation]] right away. Sometimes it's not possible because of expressions like
   * `current_date()` which are evaluated in the optimizer (SPARK-46380).
   *
   * Note: By default if all the inline table expressions can be evaluated eagerly, the parser
   * would produce a [[LocalRelation]] and the analysis would just skip this step and go straight
   * to `resolveLocalRelation` (SPARK-48967, SPARK-49269).
   *
   * Inline tables with expressions that are evaluated when the query runs, such as `rand()`,
   * become an [[Expand]], which only the fixed-point Analyzer supports.
   */
  private def resolveInlineTable(unresolvedInlineTable: UnresolvedInlineTable): LogicalPlan = {
    val withResolvedExpressions = UnresolvedInlineTable(
      unresolvedInlineTable.names,
      unresolvedInlineTable.rows.map(row => {
        row.map(unresolvedElement => {
          expressionResolver
            .resolveExpressionTreeInOperator(unresolvedElement, unresolvedInlineTable)
        })
      })
    )

    val resolvedRelation = EvaluateUnresolvedInlineTable
      .evaluateUnresolvedInlineTable(withResolvedExpressions)

    resolvedRelation match {
      case _: Expand =>
        throw new ExplicitlyUnsupportedResolverFeature(
          "VALUES lists with expressions that are evaluated when the query runs")
      case _ =>
    }

    resolve(resolvedRelation)
  }

  private def tryDelegateResolutionToExtension(
      unresolvedOperator: LogicalPlan): Option[LogicalPlan] = {
    val resolutionResult = runExtensions(unresolvedOperator)
    resolutionResult.map { operator =>
      operator match {
        case leafOperator: LeafNode => handleLeafOperator(leafOperator)
        case other => other
      }
    }
  }

  private def runExtensions(unresolvedOperator: LogicalPlan): Option[LogicalPlan] = {
    recordProfile("runExtensions") {
      super.tryDelegateResolutionToExtension(unresolvedOperator, this)
    }
  }

  /**
   * Leaf operators introduce original attributes to this operator subtree and need to be handled in
   * a special way:
   *  - Initialize [[ExpressionIdAssigner]] mapping for this operator branch and reassign
   *    `leafOperator`'s output attribute IDs. We don't reassign expression IDs in the leftmost
   *    branch, see [[ExpressionIdAssigner]] class doc for more details.
   *    [[CTERelationRef]]'s output can always be reassigned.
   *  - Overwrite the current [[NameScope]] with remapped output attributes (both
   *    [[NameScope.output]] and [[NameScope.hiddenOutput]] are updated). It's OK to call
   *    `output` on a [[LeafNode]], because it's not recursive (this call fits the single-pass
   *    framework).
   */
  private def handleLeafOperator(leafOperator: LeafNode): LogicalPlan = {
    val leafOperatorWithAssignedExpressionIds = leafOperator match {
      case leafOperator if expressionIdAssigner.shouldPreserveLeafOperatorIds(leafOperator) =>
        expressionIdAssigner.createMappingForLeafOperator(newOperator = leafOperator)

        leafOperator

      case originalLeafOperator =>
        val newLeafOperator = originalLeafOperator match {

          /**
           * [[InMemoryRelation.statsOfPlanToCache]] is mutable and does not get copied during
           * [[transformExpressionsUp]]. The easiest way to correctly copy it is via
           * [[newInstance]] call.
           *
           * We match [[MultiInstanceRelation]] to avoid a cyclic import between [[catalyst]] and
           * [[execution]].
           */
          case originalRelation: MultiInstanceRelation =>
            originalRelation.newInstance().asInstanceOf[LeafNode]

          case _ =>
            AnalysisHelper
              .allowInvokingTransformsInAnalyzer {
                leafOperator.transformExpressions {
                  case attribute: Attribute => attribute.newInstance()
                }
              }
              .asInstanceOf[LeafNode]
        }

        expressionIdAssigner.createMappingForLeafOperator(
          newOperator = newLeafOperator,
          oldOperator = Some(originalLeafOperator)
        )

        newLeafOperator
    }

    val output = leafOperatorWithAssignedExpressionIds.output
    scopes.overwriteCurrent(output = Some(output), hiddenOutput = Some(output))

    leafOperatorWithAssignedExpressionIds
  }

  /**
   * [[SupervisingCommand]] is an [[ExplainCommand]] or [[DescribeQueryCommand]] that doesn't
   * require any resolution.
   */
  private def resolveSupervisingCommand(supervisingCommand: SupervisingCommand): LogicalPlan = {
    supervisingCommand
  }

  /**
   * Resolve [[Repartition]] operator. Its resolution doesn't require any specific logic (besides
   * child resolution).
   */
  private def resolveRepartition(repartition: Repartition): LogicalPlan = {
    repartition.copy(child = resolve(repartition.child))
  }

  /**
   * Resolve [[Sample]] operator. Its resolution doesn't require any specific logic (besides
   * child resolution).
   */
  private def resolveSample(sample: Sample): LogicalPlan = {
    sample.copy(child = resolve(sample.child))
  }

  private def createCteRelationRef(name: String, cteRelationDef: CTERelationDef): LogicalPlan = {
    SubqueryAlias(
      identifier = name,
      child = CTERelationRef(
        cteId = cteRelationDef.id,
        _resolved = true,
        output = cteRelationDef.output,
        isStreaming = cteRelationDef.isStreaming,
        recursive = false,
        maxRows = cteRelationDef.maxRows
      )
    )
  }

  /**
   * Check if the unresolved operator is explicitly unsupported and throw
   * [[ExplicitlyUnsupportedResolverFeature]] in that case. Otherwise, throw
   * [[QueryCompilationErrors.unsupportedSinglePassAnalyzerFeature]].
   */
  private def handleUnmatchedOperator(unresolvedOperator: LogicalPlan): Nothing = {
    if (ExplicitlyUnsupportedResolverFeature.OPERATORS.contains(
        unresolvedOperator.getClass.getName
      )) {
      throw new ExplicitlyUnsupportedResolverFeature(
        s"unsupported operator: ${unresolvedOperator.getClass.getName}"
      )
    }
    throw QueryCompilationErrors
      .unsupportedSinglePassAnalyzerFeature(
        s"${unresolvedOperator.getClass} operator resolution"
      )
      .withPosition(unresolvedOperator.origin)
  }

  private def validateResolvedOperatorGenerically(resolvedOperator: LogicalPlan): Unit = {
    validateOperatorResolution(resolvedOperator)

    operatorResolutionContextStack.current.baseOperator match {
      case Some(baseOperator) =>
        validateOperatorResolution(baseOperator)
        validateInvalidExpressions(baseOperator)
      case None =>
        validateInvalidExpressions(resolvedOperator)
    }
  }

  private def validateOperatorResolution(operator: LogicalPlan): Unit = {
    if (!operator.resolved) {
      throwSinglePassFailedToResolveOperator(operator)
    }

    if (operator.children.nonEmpty) {
      val missingInput = operator.missingInput
      if (missingInput.nonEmpty) {
        Resolver.throwMissingAttributesError(operator, missingInput)
      }
    }
  }

  private def validateInvalidExpressions(operator: LogicalPlan): Unit = {
    val invalidExpressions = expressionResolver.getLastInvalidExpressionsInTheContextOfOperator
    if (invalidExpressions.nonEmpty) {
      throwUnsupportedExprForOperator(operator, invalidExpressions)
    }

    val subqueryExpressions =
      operatorResolutionContextStack.current.subqueryExpressionsToValidate.asScala.toSeq
    for (subqueryExpression <- subqueryExpressions) {
      // The fixed-point analyzer validates a subquery after inlining its CTEs, while here they are
      // not inlined yet, so validation looks through the references to them.
      // TODO: The fixed-point analyzer keeps an unreferenced CTE with its original body, so it
      // validates a subquery inside that body without looking through. Here it is not known yet
      // whether the CTE whose body is being resolved is referenced, so for such subqueries the
      // two analyzers can disagree.
      ValidateSubqueryExpression(
        plan = operator,
        expr = subqueryExpression,
        lookThroughCteReferences = true
      )
    }
  }

  private def throwSinglePassFailedToResolveOperator(operator: LogicalPlan): Nothing =
    throw SparkException.internalError(
      msg = s"Failed to resolve operator in single-pass: $operator",
      context = operator.origin.getQueryContext,
      summary = operator.origin.context.summary()
    )

  private[resolver] def throwUnsupportedExprForOperator(
      operator: LogicalPlan,
      invalidExpressions: Seq[Expression]): Nothing = {
    throw new AnalysisException(
      errorClass = "UNSUPPORTED_EXPR_FOR_OPERATOR",
      messageParameters = Map(
        "operator" -> operator.nodeName,
        "invalidExprSqls" -> makeCommaSeparatedExpressionString(invalidExpressions)
      )
    )
  }

  private def makeCommaSeparatedExpressionString(expressions: Seq[Expression]): String = {
    expressions.map(toSQLExpr).mkString(", ")
  }
}

object Resolver {

  /**
   * Fails with `MISSING_ATTRIBUTES` because `operator` references attributes its child does not
   * produce.
   */
  def throwMissingAttributesError(
      operator: LogicalPlan,
      missingInput: AttributeSet): Nothing = {
    val inputAttributesByName = new IdentifierMap[Attribute]
    for (attribute <- operator.inputSet) {
      inputAttributesByName.put(attribute.name, attribute)
    }

    val attributesWithSameName = missingInput.filter { missingAttribute =>
      inputAttributesByName.contains(missingAttribute.name)
    }.toSeq

    throw QueryCompilationErrors.missingAttributesError(
      operator = operator,
      missingInput = missingInput.toSeq,
      input = operator.inputSet.toSeq,
      attributesWithSameName = attributesWithSameName
    )
  }

  /**
   * Create a new instance of the [[RelationResolution]].
   */
  def createRelationResolution(
      catalogManager: CatalogManager,
      sharedRelationCache: RelationCache = RelationCache.empty): RelationResolution = {
    new RelationResolution(catalogManager, sharedRelationCache)
  }
}
