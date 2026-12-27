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

import scala.collection.immutable.VectorMap
import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions.{Alias, ArrayTransform, Attribute, AttributeSet, BoundReference, CommonExpressionRef, CreateNamedStruct, CreateObjectValue, Expression, GetStructField, If, IsNull, KnownNotNull, KnownVariantCanonicalized, LambdaFunction, Literal, NamedExpression, NamedLambdaVariable, TransformValues, With}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, CollectSet, CollectUnion, HyperLogLogPlusPlus, Mode, PandasMode}
import org.apache.spark.sql.catalyst.expressions.variant.CanonicalizeVariant
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Expand, LogicalPlan, Project, UnionBase}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{AGGREGATE, AGGREGATE_EXPRESSION}
import org.apache.spark.sql.types.{ArrayType, MapType, Metadata, SqlObjectType, StructLike, VariantType}
import org.apache.spark.util.ArrayImplicits.SparkArrayOps

/**
 * Adds [[CanonicalizeVariant]] to the Variant values that an aggregation compares, ensuring
 * logically equal Variants have identical bytes before aggregation. These are grouping
 * expressions, distinct aggregate arguments and the arguments of the aggregate functions that
 * compare their inputs internally:
 *
 * SELECT variant_column, COUNT(*) FROM TABLE GROUP BY variant_column =>
 * SELECT _groupingvariantcanonicalization AS variant_column, COUNT(*) FROM (
 *   SELECT canonicalize_variant(variant_column) AS _groupingvariantcanonicalization FROM TABLE
 * ) GROUP BY _groupingvariantcanonicalization
 *
 * SELECT COUNT(DISTINCT variant_column) FROM TABLE =>
 * SELECT COUNT(DISTINCT _distinctvariantcanonicalization) FROM (
 *   SELECT canonicalize_variant(variant_column) AS _distinctvariantcanonicalization FROM TABLE
 * )
 *
 * SELECT collect_set(variant_column) FROM TABLE =>
 * SELECT collect_set(canonicalize_variant(variant_column)) FROM TABLE
 *
 * This rule runs after [[PullOutGroupingExpressions]], so the grouping keys a query writes are
 * attributes, but rules such as decorrelation add aggregates that group by other expressions. A
 * grouping expression that produces a Variant is canonicalized whatever its shape. Any other
 * grouping expression is left as it is, also where it reads a canonicalized key.
 *
 * Distinct arguments are canonicalized here instead of in [[RewriteDistinctAggregates]] because
 * a single distinct group without a filter bypasses that rule and is handled by the physical
 * planner. Filtered distinct aggregates and plans with several distinct groups have already been
 * rewritten by that rule when this one runs, so their arguments arrive here as grouping keys. A
 * constant argument is left alone: it needs no canonicalization, and the planner ignores it
 * when it forms the distinct group.
 *
 * The aggregate functions that compare their inputs are collect_set, collect_union, mode,
 * pandas mode and approx_count_distinct, as aggregates and as window functions. Their argument
 * is canonicalized in place, so it stays inside the FILTER of the function and a row that the
 * FILTER excludes is not canonicalized. For that the rule has to run after
 * [[RewriteDistinctAggregates]] as well: that rule moves the arguments of the aggregates next to
 * a filtered or a second DISTINCT aggregate into an Expand, which evaluates them for every row,
 * and leaves each FILTER in the Aggregate above it. A constant argument is left as it is
 * written: it has one value for every row, and its canonicalization would be evaluated while
 * planning, also for an aggregate that reads no row. collect_union is the exception, because it
 * compares the elements of each array with each other, so the elements of a constant array are
 * canonicalized as well.
 *
 * The aggregate keeps its output attributes: a canonicalized key is aliased back under its
 * original expression ID, so references outside the rewritten tree, such as subquery join
 * conditions, stay valid. Any other aggregate function that is not DISTINCT, such as
 * collect_list, reads each row's original value, also over a grouping key, and every FILTER
 * stays as it is written.
 */
object InsertVariantCanonicalizationInAggregate extends Rule[LogicalPlan] {
  import InsertVariantCanonicalization._

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.insertVariantCanonicalizationEnabled) {
      return plan
    }
    // Each operator is rewritten after the operators below it: first its keys, then the arguments
    // of its aggregate functions. Running keys first keeps every DISTINCT aggregate on the same
    // canonicalized attribute, so a comparing DISTINCT aggregate does not split a single distinct
    // group into two. An argument that reads a key canonicalized here or by an Aggregate below is
    // then known to be canonical, and is not canonicalized a second time.
    plan.transformUpWithPruning(_.containsAnyPattern(AGGREGATE, AGGREGATE_EXPRESSION)) {
      case node => canonicalizeComparedArguments(canonicalizeKeys(node))
    }
  }

  /**
   * Canonicalizes, in place, the arguments of the aggregate functions of `node` that compare
   * their inputs.
   */
  private def canonicalizeComparedArguments(node: LogicalPlan): LogicalPlan = {
    lazy val known = AttributeSet(node.children.flatMap(canonicalizedOutputAttributes(_).toSeq))
    def canonicalize(argument: Expression): Expression = {
      if (variantTypeExistsRecursively(argument)) {
        canonicalizeVariantsRecursively(argument, known)
      } else {
        argument
      }
    }
    node.transformExpressionsUpWithPruning(_.containsPattern(AGGREGATE_EXPRESSION)) {
      case ae: AggregateExpression =>
        val function = ae.aggregateFunction
        val canonical = function match {
          case _: CollectUnion => function.mapChildren(canonicalize)
          case _: CollectSet | _: Mode | _: PandasMode | _: HyperLogLogPlusPlus =>
            function.mapChildren {
              case constant if constant.foldable => constant
              case argument => canonicalize(argument)
            }
          case _ => function
        }
        if (canonical eq function) {
          ae
        } else {
          // Canonicalizing a foldable array for collect_union wraps it in ArrayTransform, which
          // is not foldable. Keeping DISTINCT set would create a new distinct group after
          // RewriteDistinctAggregates has already run. CollectUnion deduplicates into a set, so
          // DISTINCT on a constant array is a no-op.
          val clearDistinct = ae.isDistinct && function.children.forall(_.foldable)
          ae.copy(
            aggregateFunction = canonical.asInstanceOf[AggregateFunction],
            isDistinct = ae.isDistinct && !clearDistinct)
        }
    }
  }

  /**
   * Canonicalizes the grouping keys and the distinct arguments of an Aggregate, in a projection
   * below it. Any other operator is returned as it is.
   */
  private def canonicalizeKeys(node: LogicalPlan): LogicalPlan = node match {
    case agg @ Aggregate(groupingExprs, aggregateExpressions, child, hint)
        if (groupingExprs ++ distinctAggregateChildren(aggregateExpressions))
          .exists(variantTypeExistsRecursively) =>
      val known = canonicalizedOutputAttributes(child)
      val groupingAliases = canonicalizeExpressions(
        groupingExprs, "_groupingvariantcanonicalization", known)
      val distinctAliases = canonicalizeExpressions(
        distinctAggregateChildren(aggregateExpressions),
        "_distinctvariantcanonicalization",
        known,
        reusableAliases = groupingAliases)
      if (groupingAliases.isEmpty && distinctAliases.isEmpty) {
        agg
      } else {
        val groupingKeys = groupingExprs.map(_.canonicalized).toSet
        val newGroupingKeys = groupingExprs.map { expr =>
          groupingAliases.get(expr.canonicalized).map(_.toAttribute).getOrElse(expr)
        }
        val newAggregateExprs = aggregateExpressions.map {
          case named if groupingAliases.contains(named.canonicalized) =>
            Alias(groupingAliases(named.canonicalized).toAttribute, named.name)(
              exprId = named.exprId,
              qualifier = named.qualifier,
              explicitMetadata = Some(named.metadata))
          case other =>
            replaceAggregateReferences(other, groupingKeys, groupingAliases, distinctAliases)
              .asInstanceOf[NamedExpression]
        }
        // The projection passes on only the child columns the new Aggregate still reads, so
        // no column pruning has to follow this rule.
        val references = AttributeSet.fromAttributeSets(
          (newGroupingKeys ++ newAggregateExprs).map(_.references))
        val newChild = Project(
          child.output.filter(references.contains) ++
            (groupingAliases ++ distinctAliases).values,
          child)
        Aggregate(newGroupingKeys, newAggregateExprs, newChild, hint)
      }
    case _ => node
  }

  private def distinctAggregateChildren(
      aggregateExpressions: Seq[NamedExpression]): Seq[Expression] = {
    aggregateExpressions.flatMap(_.collect {
      case ae: AggregateExpression if ae.isDistinct => ae.aggregateFunction.children
    }).flatten
  }

  private def replaceAggregateReferences(
      expression: Expression,
      groupingKeys: Set[Expression],
      groupingAliases: Map[Expression, NamedExpression],
      distinctAliases: Map[Expression, NamedExpression]): Expression = expression match {
    // Only DISTINCT arguments are replaced by the canonical columns projected below. The other
    // aggregate functions and every FILTER keep reading the values as they are written: the
    // functions that compare their inputs have canonicalized their own arguments in place.
    case ae: AggregateExpression if ae.isDistinct =>
      val arguments = ae.aggregateFunction.children.map { argument =>
        distinctAliases.get(argument.canonicalized).map(_.toAttribute).getOrElse(argument)
      }
      ae.copy(aggregateFunction = ae.aggregateFunction.withNewChildren(arguments)
        .asInstanceOf[AggregateFunction])
    case ae: AggregateExpression => ae
    case other =>
      val key = other.canonicalized
      groupingAliases.get(key).map(_.toAttribute).getOrElse {
        // A grouping expression without an alias is still grouped by as written, so an output
        // that repeats it stays as written too, even if it reads a canonicalized key.
        if (groupingKeys.contains(key)) {
          other
        } else {
          other.mapChildren(
            replaceAggregateReferences(_, groupingKeys, groupingAliases, distinctAliases))
        }
      }
  }

  /**
   * Aliases the canonical form of each expression that needs one. The result is keyed by the
   * `canonicalized` form of the expression, so semantically equal expressions share an alias.
   */
  private def canonicalizeExpressions(
      expressions: Seq[Expression],
      aliasName: String,
      known: AttributeSet,
      reusableAliases: Map[Expression, NamedExpression] = Map.empty)
    : VectorMap[Expression, NamedExpression] = {
    val aliases = new mutable.LinkedHashMap[Expression, NamedExpression]
    // A constant has a single value, so it needs no canonicalization.
    expressions.filterNot(_.foldable).foreach { expr =>
      val canonical = canonicalizeVariantsRecursively(expr, known)
      if (expr.ne(canonical)) {
        val metadata = expr match {
          case named: NamedExpression => Some(named.metadata)
          case _ => None
        }
        val key = expr.canonicalized
        aliases.getOrElseUpdate(
          key,
          reusableAliases.getOrElse(key, Alias(canonical, aliasName)(explicitMetadata = metadata)))
      }
    }
    VectorMap.from(aliases)
  }
}

/** Helpers shared by the rules that insert [[CanonicalizeVariant]]. */
private[optimizer] object InsertVariantCanonicalization {

  /**
   * Returns true if the data type of `expr` contains a Variant. An unresolved attribute has no
   * data type yet and counts as having none.
   */
  def variantTypeExistsRecursively(expr: Expression): Boolean = expr match {
    case attribute: Attribute if !attribute.resolved => false
    case _ => expr.dataType.existsRecursively(_ == VariantType)
  }

  /**
   * Returns true if the Variants that `expr` produces are known to be canonical: `expr` is a
   * canonicalization these rules inserted, an attribute in `known`, a pass-through of one of
   * them, or a null literal.
   */
  def isCanonicalized(
      expr: Expression,
      known: AttributeSet = AttributeSet.empty): Boolean = expr match {
    case _: CanonicalizeVariant | _: KnownVariantCanonicalized => true
    case a: Attribute => known.contains(a)
    case a: Alias => isCanonicalized(a.child, known)
    case KnownNotNull(child) => isCanonicalized(child, known)
    case GetStructField(child, _, _) => isCanonicalized(child, known)
    case Literal(null, _) => true
    case _ => false
  }

  /**
   * Returns the output attributes of `plan` whose Variants are already canonical. Aliases and
   * pass-through columns are followed through Project, Aggregate, Expand and unions. The output
   * of a union is canonical only if the column is canonical in every input.
   */
  def canonicalizedOutputAttributes(plan: LogicalPlan): AttributeSet = {
    if (!plan.output.exists(a => a.resolved && variantTypeExistsRecursively(a))) {
      return AttributeSet.empty
    }
    plan match {
      case e: Expand =>
        val known = canonicalizedOutputAttributes(e.child)
        AttributeSet(e.output.zipWithIndex.collect {
          case (attribute, index) if e.projections.forall { projection =>
              isCanonicalized(projection(index), known)
            } => attribute
        })
      case u: UnionBase =>
        val outputAndKnownPerChild = u.children.map { child =>
          (child.output.toIndexedSeq, canonicalizedOutputAttributes(child))
        }
        AttributeSet(u.output.zipWithIndex.collect {
          case (attribute, index) if outputAndKnownPerChild.forall { case (output, known) =>
              known.contains(output(index))
            } => attribute
        })
      case _ =>
        val known = AttributeSet(plan.children.flatMap(canonicalizedOutputAttributes(_).toSeq))
        val expressions = plan match {
          case p: Project => p.projectList
          case a: Aggregate => a.aggregateExpressions
          case _ => plan.output
        }
        AttributeSet(expressions.filter(isCanonicalized(_, known))
          .map(_.toAttribute).filter(_.resolved))
    }
  }

  /**
   * Returns `expr` with every Variant it produces canonicalized, without changing its data type
   * or the rows on which it is evaluated. Variants nested in struct, array and map values are
   * canonicalized as well. Returns `expr` itself when nothing has to change.
   */
  def canonicalizeVariantsRecursively(
      expr: Expression,
      known: AttributeSet = AttributeSet.empty): Expression = {
    if (!variantTypeExistsRecursively(expr) || isCanonicalized(expr, known)) {
      return expr
    }
    expr.dataType match {
      case VariantType => CanonicalizeVariant(expr)

      case StructLike(fields) =>
        def rebuild(input: Expression): Expression = {
          val struct = CreateNamedStruct(fields.zipWithIndex.flatMap { case (field, i) =>
            val extracted = GetStructField(input, i, Some(field.name))
            // The fields are read only in the non-null branch. Retain their declared nullability.
            val fieldInput = if (!field.nullable && input.nullable) {
              KnownNotNull(extracted)
            } else {
              extracted
            }
            val canonical = canonicalizeVariantsRecursively(fieldInput)
            val value = if (field.metadata != Metadata.empty) {
              Alias(canonical, field.name)(explicitMetadata = Some(field.metadata))
            } else {
              canonical
            }
            Seq(Literal(field.name), value)
          }.toImmutableArraySeq)
          val value = expr.dataType match {
            case o: SqlObjectType => CreateObjectValue(struct, o)
            case _ => struct
          }
          if (input.nullable) If(IsNull(input), Literal(null, expr.dataType), value) else value
        }
        val canonical = if (canRepeat(expr)) {
          rebuild(expr)
        } else {
          // The rebuild reads its input once per field. Evaluate a complex input only once.
          With(expr) { inputs => rebuild(inputs.head) }
        }
        KnownVariantCanonicalized(canonical)

      case ArrayType(elementType, containsNull) =>
        val element = NamedLambdaVariable("x", elementType, containsNull)
        KnownVariantCanonicalized(ArrayTransform(expr,
          LambdaFunction(canonicalizeVariantsRecursively(element), Seq(element))))

      case MapType(keyType, valueType, valueContainsNull)
          if valueType.existsRecursively(_ == VariantType) =>
        val key = NamedLambdaVariable("key", keyType, nullable = false)
        val value = NamedLambdaVariable("value", valueType, valueContainsNull)
        KnownVariantCanonicalized(TransformValues(expr,
          LambdaFunction(canonicalizeVariantsRecursively(value), Seq(key, value))))

      case _ => expr
    }
  }

  /** Returns true if `expr` is cheap enough to be evaluated once per struct field. */
  private def canRepeat(expr: Expression): Boolean = expr match {
    case _: Attribute | _: BoundReference | _: Literal | _: NamedLambdaVariable |
        _: CommonExpressionRef => true
    case GetStructField(child, _, _) => canRepeat(child)
    case KnownNotNull(child) => canRepeat(child)
    case _ => false
  }
}
