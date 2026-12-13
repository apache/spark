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

package org.apache.spark.sql.execution.streaming.runtime

import org.apache.spark.sql.catalyst.analysis.StreamingJoinHelper
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, AttributeSet, EqualNullSafe, EqualTo, Expression, ExprId}
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationRef, EventTimeWatermark, Filter, Join, LogicalPlan, Project, SubqueryAlias, Union, View, WithCTE}

/**
 * Decides whether a new streaming query keeps one stream-stream left semi join per streaming union
 * input, as PushDownLeftSemiAntiJoin plans it with
 * `spark.sql.optimizer.canPushStatefulJoinThroughStreamingUnion`, instead of one join over the
 * union.
 *
 * Both plans evict the state of an input by its first watermarked column, with a cutoff solved
 * over all of its columns, see StreamingSymmetricHashJoinHelper.getStateWatermarkPredicates. One
 * join over the union evicts every input by the first input's watermarked column, as the union's
 * columns carry only its watermark, while one join per input evicts each input by its own. A join
 * keeps every match of an input that it evicts by a column that the condition bounds, or does not
 * evict, and can lose matches when it evicts by another column.
 *
 * One join per input also changes how the join evicts its other side. A join evicts that side by
 * its first watermarked column, at a cutoff solved over all of its columns with the join's left
 * columns that carry a watermark: for one join over the union, the first input's, and for one
 * join per input, each input's own. An input watermarked on the first input's column gets the
 * cutoff of one join over the union. A join over an input watermarked on another column can lose
 * rows of the other side that later rows of that input match, when it evicts that side at a
 * cutoff that the condition gives only for another of that side's columns.
 *
 * The conf applies to every left semi join over a streaming union in the query, so one join per
 * input is kept only when it evicts an input of such a join correctly where the single join does
 * not, and, for every such join, evicts no input by another column that the condition does not
 * bound, stops evicting no input that the single join evicts correctly, fails no input for having
 * two event-time columns, and, for no input watermarked on another column than the first input,
 * evicts the other side at a cutoff that the condition gives only for another of that side's
 * columns. Any plan that this cannot follow keeps one join over the union.
 */
private[runtime] object StreamingLeftSemiJoinUnionPushdown {

  private sealed trait Comparison
  /** One join per input keeps the matches of an input that one join over the union can lose. */
  private case object Better extends Comparison
  /** Both plans evict every input alike, or both correctly. */
  private case object Same extends Comparison
  /** One join per input can lose matches that one join over the union keeps, or it is unknown. */
  private case object Worse extends Comparison

  /** Whether a new query with the analyzed `plan` should keep one left semi join per input. */
  def keepsOneJoinPerInput(plan: LogicalPlan): Boolean = {
    val cteDefinitions: Map[Long, LogicalPlan] = plan.collect {
      case w: WithCTE => w.cteDefs.map(d => d.id -> d.child)
    }.flatten.toMap
    val comparisons = plan.collect {
      case join @ Join(left, right, LeftSemi, _, _) if left.isStreaming && right.isStreaming =>
        compare(join, cteDefinitions)
    }
    comparisons.contains(Better) && !comparisons.contains(Worse)
  }

  private def compare(join: Join, cteDefinitions: Map[Long, LogicalPlan]): Comparison = {
    val otherInput = AttributeSet(join.right.output)
    val otherWatermarked =
      join.right.output.find(_.metadata.contains(EventTimeWatermark.delayKey))

    // Maps the join's left columns, and the columns of the union once it is reached, to the
    // columns of the output of the plan that a pushed-down join would read. The walk only passes
    // projections that rename columns, so they map to attributes or literals.
    type Columns = Map[ExprId, Expression]
    def substitute(columns: Columns, from: Seq[Attribute], to: Seq[Expression]): Columns = {
      val replacement = from.map(_.exprId).zip(to).toMap
      columns.map { case (id, e) =>
        id -> e.transform {
          case a: Attribute if replacement.contains(a.exprId) => replacement(a.exprId)
        }
      }
    }
    // PushDownLeftSemiAntiJoin pushes a left semi join with a condition below a projection only
    // when every alias in it is an attribute or a literal. A join over an input stays above any
    // other projection, and evicts that input at the projection's output.
    def renames(project: Project): Boolean = project.projectList.forall {
      case alias @ Alias(child, _) => alias.deterministic && child.children.isEmpty
      case other => other.deterministic
    }
    def throughProject(columns: Columns, project: Project): Columns =
      substitute(columns, project.output, project.projectList.map {
        case Alias(child, _) => child
        case other => other
      })
    def readsStreamingUnion(plan: LogicalPlan, seen: Set[Long]): Boolean = plan.exists {
      case u: Union => u.isStreaming
      case r: CTERelationRef if !seen.contains(r.cteId) =>
        cteDefinitions.get(r.cteId).exists(readsStreamingUnion(_, seen + r.cteId))
      case _ => false
    }

    // Follows `plan` through the operators that the join is pushed through on its way to a
    // streaming union, calling `atUnion` at such a union and `atOther` at any other operator.
    def follow[T](plan: LogicalPlan, columns: Columns, seen: Set[Long])(
        atUnion: (Union, Columns, Set[Long]) => T,
        atOther: (LogicalPlan, Columns, Set[Long]) => T,
        unknown: => T): T = plan match {
      case u: Union if u.isStreaming => atUnion(u, columns, seen)
      case p: Project if renames(p) =>
        follow(p.child, throughProject(columns, p), seen)(atUnion, atOther, unknown)
      case f: Filter if f.condition.deterministic =>
        follow(f.child, columns, seen)(atUnion, atOther, unknown)
      case s: SubqueryAlias => follow(s.child, columns, seen)(atUnion, atOther, unknown)
      case v: View => follow(v.child, columns, seen)(atUnion, atOther, unknown)
      case r: CTERelationRef => cteDefinitions.get(r.cteId) match {
        case Some(definition) if !seen.contains(r.cteId) =>
          follow(definition, substitute(columns, r.output, definition.output), seen + r.cteId)(
            atUnion, atOther, unknown)
        case _ => unknown
      }
      case other => atOther(other, columns, seen)
    }

    // The inputs of the union, through nested unions, each with the columns over its output.
    // None when an input is an operator that the join could be pushed through further to
    // another union.
    def inputs(union: Union, columns: Columns, seen: Set[Long])
        : Option[Seq[(LogicalPlan, Columns)]] = {
      val perInput = union.children.map { child =>
        follow(child, substitute(columns, union.output, child.output), seen)(
          atUnion = (u, c, s) => inputs(u, c, s),
          atOther = (input, c, s) =>
            if (!input.isInstanceOf[EventTimeWatermark] && readsStreamingUnion(input, s)) None
            else Some(Seq(input -> c)),
          unknown = None)
      }
      if (perInput.forall(_.isDefined)) Some(perInput.flatten.flatten) else None
    }

    def conjuncts(e: Expression): Seq[Expression] = e match {
      case And(l, r) => conjuncts(l) ++ conjuncts(r)
      case other => Seq(other)
    }
    def watermarked(e: Expression): Boolean =
      e.references.exists(_.metadata.contains(EventTimeWatermark.delayKey))

    // Right(Some(column)) for the column by which a join over `input` evicts it, Right(None) when
    // that join does not evict it, and Left when the join is one that this does not compare: one
    // whose equality keys have a watermark, which evicts by the key, or an input with two
    // event-time columns.
    def eviction(input: LogicalPlan, condition: Option[Expression])
        : Either[Unit, Option[Attribute]] = {
      val inputColumns = AttributeSet(input.output)
      val keyWatermark = condition.toSeq.flatMap(conjuncts).exists {
        case EqualTo(l, r) => watermarked(l) || watermarked(r)
        case EqualNullSafe(l, r) => watermarked(l) || watermarked(r)
        case _ => false
      }
      val eventTimes = input.output.filter(_.metadata.contains(EventTimeWatermark.delayKey))
      if (keyWatermark || eventTimes.map(_.exprId).distinct.size > 1) {
        Left(())
      } else {
        Right(eventTimes.headOption.filter { _ =>
          StreamingJoinHelper.getStateValueWatermark(
            inputColumns, otherInput, condition, Some(0L)).isDefined
        })
      }
    }
    // Whether a join over `input` would evict its other side at a cutoff that the condition gives
    // only for another of that side's columns: the join evicts that side by its first watermarked
    // column, at a cutoff solved over all of its columns, see
    // StreamingSymmetricHashJoinHelper.getStateWatermarkPredicates.
    def evictsOtherSideByAnotherColumn(input: LogicalPlan, condition: Option[Expression])
        : Boolean = otherWatermarked.exists { column =>
      val inputColumns = AttributeSet(input.output)
      StreamingJoinHelper.getStateValueWatermark(
        otherInput, inputColumns, condition, Some(0L)).isDefined &&
        StreamingJoinHelper.getStateValueWatermark(
          AttributeSet(Seq(column)), inputColumns, condition, Some(0L)).isEmpty
    }
    def boundsColumn(column: Attribute, condition: Option[Expression]): Boolean =
      StreamingJoinHelper.getStateValueWatermark(
        AttributeSet(Seq(column)), otherInput, condition, Some(0L)).isDefined
    // Whether `input` has its watermark on the union's `column`, through the input's `columns`.
    def onColumn(input: LogicalPlan, columns: Columns, column: Attribute): Boolean =
      columns.get(column.exprId).exists {
        case a: Attribute =>
          input.output.exists(o => o.exprId == a.exprId &&
            o.metadata.contains(EventTimeWatermark.delayKey))
        case _ => false
      }
    def conditionOver(columns: Columns): Option[Expression] = join.condition.map(_.transform {
      case a: Attribute if columns.contains(a.exprId) => columns(a.exprId)
    })

    val joinColumns: Columns = join.left.output.map(a => a.exprId -> (a: Expression)).toMap
    follow(join.left, joinColumns, Set.empty)(
      atUnion = (union, columns, seen) => {
        val unionCondition = conditionOver(columns)
        val withUnionColumns = columns ++ union.output.map(a => a.exprId -> (a: Expression))
        (eviction(union, unionCondition), inputs(union, withUnionColumns, seen)) match {
          case (Right(single), Some(perInput)) =>
            val singleCorrect = single.forall(boundsColumn(_, unionCondition))
            val unionWatermarked =
              union.output.find(_.metadata.contains(EventTimeWatermark.delayKey))
            val comparisons = perInput.map { case (input, inputColumns) =>
              val inputCondition = conditionOver(inputColumns)
              eviction(input, inputCondition) match {
                case Left(_) => Worse
                case Right(_) if !unionWatermarked.exists(onColumn(input, inputColumns, _)) &&
                    evictsOtherSideByAnotherColumn(input, inputCondition) =>
                  // The input is not watermarked on the first input's column, and its own join
                  // would lose rows of the other side that its later rows match.
                  Worse
                case Right(own) =>
                  val sameColumn = (single, own) match {
                    case (Some(s), Some(o)) => inputColumns.get(s.exprId).exists {
                      case a: Attribute => a.exprId == o.exprId
                      case _ => false
                    }
                    case (None, None) => true
                    case _ => false
                  }
                  if (sameColumn) {
                    Same
                  } else if (singleCorrect) {
                    // One join per input that does not evict an input that one join over the
                    // union evicts correctly keeps its rows in state without limit.
                    val noWorse = own.exists(boundsColumn(_, inputCondition)) ||
                      (own.isEmpty && single.isEmpty)
                    if (noWorse) Same else Worse
                  } else if (own.forall(boundsColumn(_, inputCondition))) {
                    Better
                  } else {
                    Worse
                  }
              }
            }
            if (comparisons.contains(Worse)) Worse
            else if (comparisons.contains(Better)) Better
            else Same
          case _ => Worse
        }
      },
      // When a streaming union lies below this operator, the join may be pushed through the
      // operator to that union, which this does not compare, so it counts as worse; otherwise the
      // conf has nothing to push here.
      atOther = (other, _, seen) => if (readsStreamingUnion(other, seen)) Worse else Same,
      unknown = Worse)
  }
}
