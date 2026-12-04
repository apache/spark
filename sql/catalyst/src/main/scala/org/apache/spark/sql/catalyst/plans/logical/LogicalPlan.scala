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

package org.apache.spark.sql.catalyst.plans.logical

import scala.collection.mutable

import org.apache.spark.SparkUnsupportedOperationException
import org.apache.spark.internal.Logging
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.{AliasAwareQueryOutputOrdering, QueryPlan}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.LogicalPlanStats
import org.apache.spark.sql.catalyst.trees.{BinaryLike, LeafLike, TreeNodeTag, UnaryLike}
import org.apache.spark.sql.catalyst.trees.TreePattern.{CTE_REUSE, LOGICAL_QUERY_STAGE, TreePattern}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.MetadataColumnHelper
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, StructType}


abstract class LogicalPlan
  extends QueryPlan[LogicalPlan]
  with AnalysisHelper
  with LogicalPlanStats
  with LogicalPlanDistinctKeys
  with QueryPlanConstraints
  with Logging {

  /**
   * Metadata fields that can be projected from this node.
   * Should be overridden if the plan does not propagate its children's output.
   */
  def metadataOutput: Seq[Attribute] = children.flatMap(_.metadataOutput)

  /**
   * Searches for a metadata attribute by its logical name.
   *
   * The search works in spite of conflicts with column names in the data schema.
   */
  def getMetadataAttributeByNameOpt(name: String): Option[AttributeReference] = {
    // NOTE: An already-referenced column might appear in `output` instead of `metadataOutput`.
    (metadataOutput ++ output).collectFirst {
      case MetadataAttributeWithLogicalName(attr, logicalName)
          if conf.resolver(name, logicalName) => attr
    }
  }

  /**
   * Returns the metadata attribute having the specified logical name.
   *
   * Throws [[AnalysisException]] if no such metadata attribute exists.
   */
  def getMetadataAttributeByName(name: String): AttributeReference = {
    getMetadataAttributeByNameOpt(name).getOrElse {
      val availableMetadataColumns = (metadataOutput ++ output).collect {
        case MetadataAttributeWithLogicalName(_, logicalName) => logicalName
      }
      throw QueryCompilationErrors.unresolvedAttributeError(
        "UNRESOLVED_COLUMN", name, availableMetadataColumns.distinct, origin)
    }
  }

  /** Returns true if this subtree has data from a streaming data source. */
  def isStreaming: Boolean = _isStreaming
  private[this] lazy val _isStreaming = children.exists(_.isStreaming)

  /**
   * Whether this node is a stateful operator -- i.e. one that becomes an operator
   * that leverage state store to maintain state across microbatches.
   */
  def isStateful: Boolean = false

  /** Whether this plan or any of its descendants is a stateful operator ([[isStateful]]). */
  def containsStatefulOperator: Boolean = _containsStatefulOperator
  private[this] lazy val _containsStatefulOperator =
    isStateful || children.exists(_.containsStatefulOperator)

  override def verboseStringWithSuffix(maxFields: Int): String = {
    super.verboseString(maxFields) + statsCache.map(", " + _.toString).getOrElse("")
  }

  /**
   * Returns the maximum number of rows that this plan may compute.
   *
   * Any operator that a Limit can be pushed passed should override this function (e.g., Union).
   * Any operator that can push through a Limit should override this function (e.g., Project).
   */
  def maxRows: Option[Long] = None

  /**
   * Returns the maximum number of rows this plan may compute on each partition.
   */
  def maxRowsPerPartition: Option[Long] = maxRows

  /**
   * Returns true if this expression and all its children have been resolved to a specific schema
   * and false if it still contains any unresolved placeholders. Implementations of LogicalPlan
   * can override this (e.g.
   * [[org.apache.spark.sql.catalyst.analysis.UnresolvedRelation UnresolvedRelation]]
   * should return `false`).
   */
  lazy val resolved: Boolean = expressions.forall(_.resolved) && childrenResolved

  override protected def statePrefix = {
    if (!resolved) {
      "'"
    } else {
      val prefixFromSuper = super.statePrefix
      // Ancestor class could mark something on the prefix, including 'invalid'. Add a marker for
      // `streaming` only when there is no marker from ancestor class.
      if (prefixFromSuper.isEmpty && isStreaming) {
        "~"
      } else {
        prefixFromSuper
      }
    }
  }

  /**
   * Returns true if all its children of this query plan have been resolved.
   */
  def childrenResolved: Boolean = children.forall(_.resolved)

  /**
   * Resolves a given schema to concrete [[Attribute]] references in this query plan. This function
   * should only be called on analyzed plans since it will throw [[AnalysisException]] for
   * unresolved [[Attribute]]s.
   */
  def resolve(schema: StructType, resolver: Resolver): Seq[Attribute] = {
    schema.map { field =>
      resolve(field.name :: Nil, resolver).map {
        case a: AttributeReference =>
          // Keep the metadata in given schema.
          a.withMetadata(field.metadata)
        case _ => throw QueryExecutionErrors.resolveCannotHandleNestedSchema(this)
      }.getOrElse {
        throw QueryCompilationErrors.cannotResolveAttributeError(
          field.name, output.map(_.name).mkString(", "))
      }
    }
  }

  /**
   * Returns the visible output, `visibleAttributes`, together with the input columns that a SQL
   * pipe SET retained in `metadataOutput` (see [[PipeSetInput]]) and that the visible output
   * does not contain. Multi-part names resolve against this sequence first, so a qualified
   * reference to a retained column takes precedence over a struct field of a visible column.
   * Other qualified-access-only metadata, such as the hidden keys of a USING or NATURAL join,
   * stays in the fallback tier. Without retained columns, `visibleAttributes` itself is returned.
   */
  private def outputWithPipeSetRetained(
      visibleAttributes: AttributeSeq,
      metadataOutput: Seq[Attribute]): AttributeSeq = {
    val retained = metadataOutput.filter(_.pipeSetRetained)
    if (retained.isEmpty) {
      visibleAttributes
    } else {
      val outputSet = AttributeSet(visibleAttributes.attrs)
      new AttributeSeq(visibleAttributes.attrs ++ retained.filterNot(outputSet.contains))
    }
  }

  /**
   * Resolves `nameParts` in the following tiers:
   *  - A single-part name resolves against `visibleAttributes` first. Metadata output is only
   *    evaluated when the visible output does not resolve it.
   *  - A multi-part name resolves against `visibleAndRetainedAttributes` first. When its
   *    candidates include both visible columns and columns a pipe SET retained, the visible ones
   *    win, as in the single-pass resolver.
   *  - Otherwise the name resolves against `metadataAttributes`.
   */
  private def resolveInTiers(
      nameParts: Seq[String],
      resolver: Resolver,
      optionalNamePartIndices: Set[Int],
      visibleAttributes: AttributeSeq,
      visibleAndRetainedAttributes: => AttributeSeq,
      metadataAttributes: => AttributeSeq): Option[NamedExpression] = {
    val firstTier = if (nameParts.length > 1) {
      resolvePreferringVisible(
        visibleAndRetainedAttributes, nameParts, resolver, optionalNamePartIndices)
    } else {
      visibleAttributes.resolve(nameParts, resolver, optionalNamePartIndices)
    }
    firstTier.orElse(metadataAttributes.resolve(nameParts, resolver, optionalNamePartIndices))
  }

  private def resolvePreferringVisible(
      attributes: AttributeSeq,
      nameParts: Seq[String],
      resolver: Resolver,
      optionalNamePartIndices: Set[Int]): Option[NamedExpression] = {
    val (candidates, nestedFields) = attributes.getCandidatesForResolution(nameParts, resolver)
    // The pipe SET retained marker is still present here; `resolveCandidates` removes it.
    val (retainedCandidates, visibleCandidates) = candidates.partition(_.pipeSetRetained)
    val preferredCandidates = if (retainedCandidates.nonEmpty && visibleCandidates.nonEmpty) {
      visibleCandidates
    } else {
      candidates
    }
    attributes.resolveCandidates(
      nameParts, resolver, preferredCandidates, nestedFields, optionalNamePartIndices) match {
      case Seq() => None
      case Seq(a) => Some(a)
      case ambiguousReferences =>
        throw QueryCompilationErrors.ambiguousReferenceError(
          UnresolvedAttribute(nameParts).name,
          ambiguousReferences.map(_.toAttribute))
    }
  }

  private[this] lazy val childMetadataOutput = children.flatMap(_.metadataOutput)

  private[this] lazy val childAttributes = AttributeSeq.fromNormalOutput(children.flatMap(_.output))

  private[this] lazy val childAttributesWithPipeSetRetained =
    outputWithPipeSetRetained(childAttributes, childMetadataOutput)

  private[this] lazy val childMetadataAttributes = AttributeSeq(childMetadataOutput)

  private[this] lazy val outputAttributes = AttributeSeq.fromNormalOutput(output)

  private[this] lazy val outputAttributesWithPipeSetRetained =
    outputWithPipeSetRetained(outputAttributes, metadataOutput)

  private[this] lazy val outputMetadataAttributes = AttributeSeq(metadataOutput)

  /**
   * Optionally resolves the given strings to a [[NamedExpression]] using the input from all child
   * nodes of this LogicalPlan. The attribute is expressed as
   * string in the following form: `[scope].AttributeName.[nested].[fields]...`.
   */
  def resolveChildren(
      nameParts: Seq[String],
      resolver: Resolver): Option[NamedExpression] =
    resolveChildren(nameParts, resolver, optionalNamePartIndices = Set.empty[Int])

  /**
   * Same as `resolveChildren(nameParts, resolver)`, where `optionalNamePartIndices` are the indices
   * of the name parts of `nameParts` that are optional references.
   */
  def resolveChildren(
      nameParts: Seq[String],
      resolver: Resolver,
      optionalNamePartIndices: Set[Int]): Option[NamedExpression] =
    resolveInTiers(
      nameParts,
      resolver,
      optionalNamePartIndices,
      childAttributes,
      childAttributesWithPipeSetRetained,
      childMetadataAttributes)

  /**
   * Optionally resolves the given strings to a [[NamedExpression]] based on the output of this
   * LogicalPlan. The attribute is expressed as string in the following form:
   * `[scope].AttributeName.[nested].[fields]...`.
   */
  def resolve(
      nameParts: Seq[String],
      resolver: Resolver): Option[NamedExpression] =
    resolve(nameParts, resolver, optionalNamePartIndices = Set.empty[Int])

  /**
   * Same as `resolve(nameParts, resolver)`, where `optionalNamePartIndices` are the indices of the
   * name parts of `nameParts` that are optional references.
   */
  def resolve(
      nameParts: Seq[String],
      resolver: Resolver,
      optionalNamePartIndices: Set[Int]): Option[NamedExpression] =
    resolveInTiers(
      nameParts,
      resolver,
      optionalNamePartIndices,
      outputAttributes,
      outputAttributesWithPipeSetRetained,
      outputMetadataAttributes)

  /**
   * Given an attribute name, split it to name parts by dot, but
   * don't split the name parts quoted by backticks, for example,
   * `ab.cd`.`efg` should be split into two parts "ab.cd" and "efg".
   */
  def resolveQuoted(
      name: String,
      resolver: Resolver): Option[NamedExpression] = {
    resolve(UnresolvedAttribute.parseAttributeName(name), resolver)
  }

  /**
   * Refreshes (or invalidates) any metadata/data cached in the plan recursively.
   */
  def refresh(): Unit = children.foreach(_.refresh())

  /**
   * Returns true iff `other`'s output is semantically the same, i.e.:
   *  - it contains the same number of `Attribute`s;
   *  - references are the same;
   *  - the order is equal too.
   */
  def sameOutput(other: LogicalPlan): Boolean = {
    val thisOutput = this.output
    val otherOutput = other.output
    thisOutput.length == otherOutput.length && thisOutput.zip(otherOutput).forall {
      case (a1, a2) => a1.semanticEquals(a2)
    }
  }
}

object LogicalPlan {
  // A dedicated tag for Spark Connect.
  // If an expression (only support UnresolvedAttribute for now) was attached by this tag,
  // the analyzer will:
  //    1, extract the plan id;
  //    2, top-down traverse the query plan to find the node that was attached by the same tag.
  //    and fails the whole analysis if can not find it;
  //    3, resolve this expression with the matching node. If any error occurs, analyzer fallbacks
  //    to the old code path.
  private[spark] val PLAN_ID_TAG = TreeNodeTag[Long]("plan_id")
  private[spark] val IS_METADATA_COL = TreeNodeTag[Unit]("is_metadata_col")
}

/**
 * A logical plan node with no children.
 */
trait LeafNode extends LogicalPlan with LeafLike[LogicalPlan] {
  override def producedAttributes: AttributeSet = outputSet

  /** Leaf nodes that can survive analysis must define their own statistics. */
  def computeStats(): Statistics =
    throw new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_3114")
}

/**
 * A single observation of a fully materialized leaf's current cache generation.
 */
private[sql] case class MaterializedLeafMetadata(
    rowCount: BigInt,
    sizeInBytes: BigInt,
    isOutputRepeatable: Boolean,
    isDurable: Boolean) {
  def statsAvailable: Boolean = isOutputRepeatable && isDurable
}

/**
 * A leaf node that exposes materialization metadata used by
 * [[org.apache.spark.sql.catalyst.optimizer.InjectRuntimeFilter]] to determine whether its output
 * can be scanned again safely and profitably to build a runtime filter.
 */
private[sql] trait MaterializedLeafNode extends LeafNode {
  /** A complete, generation-consistent snapshot, if the leaf is fully materialized. */
  def materializedMetadata: Option[MaterializedLeafMetadata]

  /** Cheap prerequisite for reading potentially usable materialization metadata. */
  def mayHaveUsableMaterializedStats: Boolean

  /**
   * Whether the current materialized output has complete, accurate statistics and durable storage
   * for another scan. This excludes memory-only storage levels, whose blocks may be discarded
   * under memory pressure and recomputed.
   */
  def statsAvailable: Boolean =
    mayHaveUsableMaterializedStats && materializedMetadata.exists(_.statsAvailable)

  /** Whether scanning the materialized output again returns the same rows. */
  def isOutputRepeatable: Boolean = materializedMetadata.exists(_.isOutputRepeatable)

  /** Whether the original plan contains a predicate that is likely to be selective. */
  def hasSelectivePredicate: Boolean
}

/**
 * A abstract class for LogicalQueryStage that is visible in logical rewrites.
 */
abstract class LogicalQueryStage extends LeafNode {
  override protected val nodePatterns: Seq[TreePattern] = Seq(LOGICAL_QUERY_STAGE)

  /**
   * Returns the logical plan that is included in this query stage
   */
  def logicalPlan: LogicalPlan

  /**
   * Returns the physical plan.
   */
  def physicalPlan: QueryPlan[_]

  /**
   * Return true if the physical stage is materialized
   */
  def isMaterialized: Boolean

  /**
   * Return true if the physical plan corresponds directly to a stage
   */
  def isDirectStage: Boolean
}

/**
 * A logical plan node with single child.
 */
trait UnaryNode extends LogicalPlan with UnaryLike[LogicalPlan] {
  /**
   * Generates all valid constraints including an set of aliased constraints by replacing the
   * original constraint expressions with the corresponding alias
   */
  protected def getAllValidConstraints(projectList: Seq[NamedExpression]): ExpressionSet = {
    var allConstraints = child.constraints
    projectList.foreach {
      case a @ Alias(l: Literal, _) =>
        allConstraints += EqualNullSafe(a.toAttribute, l)
      case a @ Alias(e, _) if e.deterministic =>
        // For every alias in `projectList`, replace the reference in constraints by its attribute.
        allConstraints ++= allConstraints.map(_ transform {
          case expr: Expression if expr.semanticEquals(e) =>
            a.toAttribute
        })
        allConstraints += EqualNullSafe(e, a.toAttribute)
      case _ => // Don't change.
    }

    allConstraints
  }

  override protected lazy val validConstraints: ExpressionSet = child.constraints
}

/**
 * A logical plan node with a left and right child.
 */
trait BinaryNode extends LogicalPlan with BinaryLike[LogicalPlan]

trait OrderPreservingUnaryNode extends UnaryNode
  with AliasAwareQueryOutputOrdering[LogicalPlan] {
  override protected def outputExpressions: Seq[NamedExpression] = child.output
  override protected def orderingExpressions: Seq[SortOrder] = child.outputOrdering
}

object LogicalPlanIntegrity {

  def canGetOutputAttrs(p: LogicalPlan): Boolean = {
    p.resolved && !p.expressions.exists { e =>
      e.exists {
        // We cannot call `output` in plans with a `ScalarSubquery` expr having no column,
        // so, we filter out them in advance.
        case s: ScalarSubquery => s.plan.schema.fields.isEmpty
        case _ => false
      }
    }
  }

  /**
   * Since some logical plans (e.g., `Union`) can build `AttributeReference`s in their `output`,
   * this method checks if the same `ExprId` refers to attributes having the same data type
   * in plan output. Returns the error message if the check does not pass.
   */
  def hasUniqueExprIdsForOutput(plan: LogicalPlan): Option[String] = {
    // SPARK-48771: rewritten using mutable collections to improve this function's performance and
    // avoid unnecessary traversals of the query plan.
    val exprIds = mutable.HashMap.empty[ExprId, mutable.HashSet[DataType]]
    val ignoredExprIds = mutable.HashSet.empty[ExprId]

    plan.foreach {
      // NOTE: `Union` currently reuses input `ExprId`s for output references, but we cannot
      // simply modify the code for assigning new `ExprId`s in `Union#output` because
      // the modification will make breaking changes (See SPARK-32741(#29585)).
      // So, this check just ignores the `exprId`s of `Union` output.
      case u: Union if u.resolved =>
        u.output.foreach(ignoredExprIds += _.exprId)
      case p if canGetOutputAttrs(p) =>
        p.output.foreach { a =>
          // NOTE: we still need to filter resolved expressions here because the output of
          // some resolved logical plans can have unresolved references,
          // e.g., outer references in `ExistenceJoin`.
          if (a.resolved) {
            val prevTypes = exprIds.getOrElseUpdate(a.exprId, mutable.HashSet.empty[DataType])
            prevTypes += a.dataType.asNullable
          }
        }
      case _ =>
    }

    exprIds.collectFirst {
      case (exprId, types) if types.size > 1 && !ignoredExprIds.contains(exprId) =>
        s"Multiple attributes have the same expression ID ${exprId.id} but different data types: " +
          types.map(_.sql).mkString(", ") + ". The plan tree:\n" + plan.treeString
    }
  }

  /**
   * This method checks if reference `ExprId`s are not reused when assigning a new `ExprId`.
   * For example, it returns false if plan transformers create an alias having the same `ExprId`
   * with one of reference attributes, e.g., `a#1 + 1 AS a#1`. Returns the error message if the
   * check does not pass.
   */
  def checkIfSameExprIdNotReused(plan: LogicalPlan): Option[String] = {
    plan.collectFirst { case p if p.resolved =>
      p.expressions.collectFirst {
        // Even if a plan is resolved, `a.references` can return unresolved references,
        // e.g., in `Grouping`/`GroupingID`, so we need to filter out them and
        // check if the same `exprId` in `Alias` does not exist among reference `exprId`s.
        case a: Alias if a.references.filter(_.resolved).map(_.exprId).exists(_ == a.exprId) =>
          "An alias reuses the same expression ID as previously present in an attribute, " +
            s"which is invalid: ${a.sql}. The plan tree:\n" + plan.treeString
      }
    }.flatten
  }

  /**
   * This method checks if the same `ExprId` refers to an unique attribute in a plan tree.
   * Some plan transformers (e.g., `RemoveNoopOperators`) rewrite logical
   * plans based on this assumption. Returns the error message if the check does not pass.
   */
  def validateExprIdUniqueness(plan: LogicalPlan): Option[String] = {
    LogicalPlanIntegrity.checkIfSameExprIdNotReused(plan).orElse(
      LogicalPlanIntegrity.hasUniqueExprIdsForOutput(plan))
  }

  /**
   * This method validates there are no dangling attribute references.
   * Returns an error message if the check does not pass, or None if it does pass.
   */
  def validateNoDanglingReferences(plan: LogicalPlan): Option[String] = {
    plan.collectFirst {
      // DML commands and multi instance relations (like InMemoryRelation caches)
      // have different output semantics than typical queries.
      case _: Command => None
      case _: MultiInstanceRelation => None
      case n if canGetOutputAttrs(n) =>
        if (n.missingInput.nonEmpty) {
          Some(s"Aliases ${ n.missingInput.mkString(", ")} are dangling " +
            s"in the references for plan:\n ${n.treeString}")
        } else {
          None
        }
    }.flatten
  }

  /**
   * Validate that the aggregation expressions in Aggregate plans are valid.
   * Returns an error message if the check fails, or None if it succeeds.
   */
  def validateAggregateExpressions(plan: LogicalPlan): Option[String] = {
    plan.collectFirst {
      case a: Aggregate =>
        try {
          ExprUtils.assertValidAggregation(a)
          None
        } catch {
          case e: AnalysisException =>
            Some(s"Aggregate: ${a.toString} is not a valid aggregate expression: " +
            s"${e.getSimpleMessage}")
        }
    }.flatten
  }

  def validateSchemaOutput(previousPlan: LogicalPlan, currentPlan: LogicalPlan): Option[String] = {
    if (!DataTypeUtils.equalsIgnoreNullability(previousPlan.schema, currentPlan.schema)) {
      Some(s"The plan output schema has changed from ${previousPlan.schema.sql} to " +
        currentPlan.schema.sql + s". The previous plan: ${previousPlan.treeString}\nThe new " +
        "plan:\n" + currentPlan.treeString)
    } else {
      None
    }
  }

  /**
   * This method validates that no operator references one of its child's output attributes with a
   * narrower nullability than the child produces -- declaring the attribute non-nullable while the
   * child produces it as nullable. Such a mismatch (for example, an outer-join-widened column that
   * a synthesized operator references with its original non-nullable metadata) is a latent
   * plan-integrity defect: the rows are unchanged, so result-equivalence reasoning and
   * `validateSchemaOutput` (which compares types `asNullable`) both miss it, yet a later
   * optimization that trusts the non-nullable declaration may drop a null check and produce wrong
   * results. Declaring a reference *wider* (nullable over a non-nullable child) is safe and is not
   * flagged. References whose `ExprId` is not produced by any child (e.g. outer references) are
   * ignored.
   *
   * Scope limitations:
   *  - Only top-level `AttributeReference.nullable` is compared. Nested nullability (struct
   *    fields, array elements, map values) is not validated, so a child producing
   *    `struct<a: long /* nullable */>` referenced as `struct<a: long /* non-null */>` keeps the
   *    same top-level `nullable` and passes. This mirrors `validateSchemaOutput`, which compares
   *    types `asNullable`.
   *  - The check is strictly local: it compares a parent operator against its immediate children
   *    over `p.expressions`. A narrowing introduced at a pure pass-through boundary (an operator
   *    that narrows an attribute it only forwards via `output`, without re-referencing it in
   *    `expressions`) is not flagged at that node, and the parent then treats the already-narrowed
   *    value as the child's truth. The targeted SPARK-56395 shape is caught because the synthesized
   *    references appear in `expressions`.
   *  - Subquery plans are not reached by `plan.collect` (they live inside expressions, not as
   *    children), so narrowing inside a subquery is not validated.
   *
   * The check is disabled unless `spark.sql.planChangeValidation.nullability` is set, because not
   * all rules maintain precise nullability today; it is intended to be enabled by targeted suites.
   * Returns the error message if the check does not pass, or None otherwise.
   */
  def validateNullability(plan: LogicalPlan): Option[String] = {
    if (!SQLConf.get.getConf(SQLConf.PLAN_CHANGE_VALIDATION_NULLABILITY)) {
      return None
    }
    plan.collect {
      case p if p.childrenResolved =>
        val childNullable = p.children.flatMap(_.output).groupBy(_.exprId).map {
          // If multiple child attributes share an ExprId, treat the column as nullable if any is.
          case (exprId, attrs) => exprId -> attrs.exists(_.nullable)
        }
        p.expressions.flatMap(_.collect {
          case ref: AttributeReference
              if !ref.nullable && childNullable.getOrElse(ref.exprId, false) =>
            s"${p.nodeName} references ${ref.name}#${ref.exprId.id} as non-nullable but its " +
              "child produces it as nullable"
        })
    }.flatten.headOption.map { mismatch =>
      "The plan declares an attribute non-nullable while its child produces it as nullable, " +
        s"which is a plan-integrity defect: $mismatch. The plan:\n${plan.treeString}"
    }
  }

  /**
   * Validate the structural integrity of an optimized plan.
   * For example, we can check after the execution of each rule that each plan:
   * - is still resolved
   * - only host special expressions in supported operators
   * - has globally-unique attribute IDs
   * - has the same result schema as the previous plan
   * - has no dangling attribute references
   * - has valid aggregate expressions
   * - references each child output attribute with consistent (or wider) nullability
   *   (only when `spark.sql.planChangeValidation.nullability` is enabled)
   * If `lightweight` is true, we only run the first check above.
   *
   * Note that these checks run only during plan-change validation around the optimizer, so defects
   * introduced during analysis (rather than optimization) are not caught here.
   */
  def validateOptimizedPlan(
      previousPlan: LogicalPlan,
      currentPlan: LogicalPlan,
      lightweight: Boolean): Option[String] = {
    // Lightweight validation logic. If `lightweight` is true, we only run this validation.
    if (lightweight) {
      val validation = if (previousPlan.resolved && !currentPlan.resolved) {
        Some("The plan was previously resolved and now became unresolved.")
      } else {
        None
      }
      return validation
    }

    // Full validation logic.
    var validation = if (!currentPlan.resolved) {
      Some("The plan becomes unresolved: " + currentPlan.treeString + "\nThe previous plan: " +
        previousPlan.treeString)
    } else if (currentPlan.exists(PlanHelper.specialExpressionsInUnsupportedOperator(_).nonEmpty)) {
      Some("Special expressions are placed in the wrong plan: " + currentPlan.treeString)
    } else {
      None
    }
    validation = validation
      .orElse(LogicalPlanIntegrity.validateExprIdUniqueness(currentPlan))
      .orElse(LogicalPlanIntegrity.validateSchemaOutput(previousPlan, currentPlan))
      .orElse(LogicalPlanIntegrity.validateNoDanglingReferences(currentPlan))
      .orElse(LogicalPlanIntegrity.validateAggregateExpressions(currentPlan))
      .orElse(LogicalPlanIntegrity.validateNullability(currentPlan))
      .orElse(LogicalPlanIntegrity.validateCTEReuseRelations(currentPlan))
      .map(err => s"${err}\nPrevious schema:${previousPlan.output.mkString(", ")}" +
        s"\nPrevious plan: ${previousPlan.treeString}")
    validation
  }

  /**
   * Validates that [[CTEReuseRelation]] nodes sharing a `cteId` have semantically equivalent shared
   * subplans (the same canonicalized form), descending into nested `sharedSubplan`s so nested
   * same-id reuse relations are checked too.
   *
   * Returns an error message if the check fails, or None if it succeeds.
   */
  def validateCTEReuseRelations(plan: LogicalPlan): Option[String] = {
    if (!plan.containsPattern(CTE_REUSE)) {
      None
    } else {
      // CTEReuseRelation is a leaf whose sharedSubplan is metadata (not a child), so
      // collectWithSubqueries stops at it. Descend into sharedSubplan explicitly so nested
      // same-id reuse relations are validated too, not just the top-level ones.
      val cteReuses = mutable.ArrayBuffer.empty[CTEReuseRelation]
      def collectDeep(p: LogicalPlan): Unit = p.foreachWithSubqueries {
        case r: CTEReuseRelation =>
          cteReuses += r
          collectDeep(r.sharedSubplan)
        case _ =>
      }
      collectDeep(plan)
      if (cteReuses.isEmpty) {
        None
      } else {
        // Check: same cteId must have same canonicalized sharedSubplan.
        val grouped = cteReuses.groupBy(_.cteId)
        grouped.collectFirst {
          case (id, group) if group.map(_.sharedSubplan.canonicalized).distinct.size > 1 =>
            val canonicals = group.map(_.sharedSubplan.canonicalized).distinct
            s"CTEReuseRelation nodes with cteId=$id have " +
              s"${canonicals.size} distinct canonical forms, expected 1.\n" +
              s"Full plan:\n${plan.treeString}"
        }
      }
    }
  }
}

/**
 * A logical plan node that can generate metadata columns
 */
trait ExposesMetadataColumns extends LogicalPlan {
  protected def metadataOutputWithOutConflicts(
      metadataOutput: Seq[AttributeReference],
      renameOnConflict: Boolean = true): Seq[AttributeReference] = {
    // If `metadataColFromOutput` is not empty that means `AddMetadataColumns` merged
    // metadata output into output. We should still return an available metadata output
    // so that the rule `ResolveReferences` can resolve metadata column correctly.
    val metadataColFromOutput = output.filter(_.isMetadataCol)
    if (metadataColFromOutput.isEmpty) {
      val resolve = conf.resolver
      val outputNames = outputSet.map(_.name)

      def isOutputColumn(colName: String): Boolean = outputNames.exists(resolve(colName, _))

      @scala.annotation.tailrec
      def makeUnique(name: String): String =
        if (isOutputColumn(name)) makeUnique(s"_$name") else name

      // If allowed to, resolve any name conflicts between metadata and output columns by renaming
      // the conflicting metadata columns; otherwise, suppress them.
      metadataOutput.collect {
        case attr if !isOutputColumn(attr.name) => attr
        case attr if renameOnConflict => attr.withName(makeUnique(attr.name))
      }
    } else {
      metadataColFromOutput.asInstanceOf[Seq[AttributeReference]]
    }
  }

  def withMetadataColumns(): LogicalPlan
}
