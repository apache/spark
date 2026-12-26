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

import org.apache.spark.sql.catalyst.expressions.{
  Alias, AttributeReference, Expression, Generator, NamedExpression, PrettyAttribute,
  SessionWindow, TimeWindow, WindowTime}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.trees.TreePattern.{SESSION_WINDOW, TIME_WINDOW, WINDOW_TIME}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.types.{MetadataBuilder, StructType}

/**
 * Maps a time column to multiple time windows using the Expand operator. Since it's non-trivial to
 * figure out how many windows a time column can map to, we over-estimate the number of windows and
 * filter out the rows where the time column is not inside the time window.
 */
object TimeWindowing extends Rule[LogicalPlan] {

  /**
   * Generates the logical plan for generating window ranges on a timestamp column. Without
   * knowing what the timestamp value is, it's non-trivial to figure out deterministically how many
   * window ranges a timestamp will map to given all possible combinations of a window duration,
   * slide duration and start time (offset). Therefore, we express and over-estimate the number of
   * windows there may be, and filter the valid windows. We use last Project operator to group
   * the window columns into a struct so they can be accessed as `window.start` and `window.end`.
   *
   * The windows are calculated as below:
   * maxNumOverlapping <- ceil(windowDuration / slideDuration)
   * for (i <- 0 until maxNumOverlapping)
   *   remainder <- (timestamp - startTime) % slideDuration
   *   lastStart <- timestamp - ((remainder < 0) ? remainder + slideDuration : remainder)
   *   windowStart <- lastStart - i * slideDuration
   *   windowEnd <- windowStart + windowDuration
   *   return windowStart, windowEnd
   *
   * This behaves as follows for the given parameters for the time: 12:05. The valid windows are
   * marked with a +, and invalid ones are marked with a x. The invalid ones are filtered using the
   * Filter operator.
   * window: 12m, slide: 5m, start: 0m :: window: 12m, slide: 5m, start: 2m
   *     11:55 - 12:07 +                      11:52 - 12:04 x
   *     12:00 - 12:12 +                      11:57 - 12:09 +
   *     12:05 - 12:17 +                      12:02 - 12:14 +
   *
   * @param plan The logical plan
   * @return the logical plan that will generate the time windows using the Expand operator, with
   *         the Filter operator for correctness and Project for usability.
   */
  def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsUpWithPruning(
    _.containsPattern(TIME_WINDOW), ruleId) {
    case p: LogicalPlan if p.children.size == 1 =>
      val child = p.children.head
      val windowExpressions =
        p.expressions.flatMap(_.collect { case t: TimeWindow => t }).toSet

      val numWindowExpr = p.expressions.flatMap(_.collect {
        case s: SessionWindow => s
        case t: TimeWindow => t
      }).toSet.size

      // Only support a single window expression for now
      if (numWindowExpr == 1 && windowExpressions.nonEmpty &&
        windowExpressions.head.timeColumn.resolved &&
        windowExpressions.head.checkInputDataTypes().isSuccess) {

        val window = windowExpressions.head

        // time window is provided as time column of window function, replace it with WindowTime
        if (StructType.acceptsType(window.timeColumn.dataType)) {
          p.transformExpressions {
            case t: TimeWindow => t.copy(timeColumn = WindowTime(window.timeColumn))
          }
        } else {
          val (windowAttr, newChild) =
            TimeWindowResolution.buildTimeWindowRewrite(window, child)

          val replacedPlan = p.transformExpressions {
            case _: TimeWindow => windowAttr
          }
          replacedPlan.withNewChildren(newChild :: Nil)
        }
      } else if (numWindowExpr > 1) {
        throw QueryCompilationErrors.multiTimeWindowExpressionsNotSupportedError(p)
      } else {
        p // Return unchanged. Analyzer will throw exception later
      }
  }
}

/** Maps a time column to a session window. */
object SessionWindowing extends Rule[LogicalPlan] {

  /**
   * Generates the logical plan for generating session window on a timestamp column.
   * Each session window is initially defined as [timestamp, timestamp + gap).
   *
   * This also adds a marker to the session column so that downstream can easily find the column
   * on session window.
   */
  def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsUpWithPruning(
    _.containsPattern(SESSION_WINDOW), ruleId) {
    case p: LogicalPlan if p.children.size == 1 =>
      val child = p.children.head
      val sessionExpressions =
        p.expressions.flatMap(_.collect { case s: SessionWindow => s }).toSet

      val numWindowExpr = p.expressions.flatMap(_.collect {
        case s: SessionWindow => s
        case t: TimeWindow => t
      }).toSet.size

      // Only support a single session expression for now
      if (numWindowExpr == 1 && sessionExpressions.nonEmpty &&
        sessionExpressions.head.timeColumn.resolved &&
        sessionExpressions.head.checkInputDataTypes().isSuccess) {

        val session = sessionExpressions.head

        if (StructType.acceptsType(session.timeColumn.dataType)) {
          p.transformExpressions {
            case t: SessionWindow => t.copy(timeColumn = WindowTime(session.timeColumn))
          }
        } else {
          val (sessionAttr, newChild) =
            TimeWindowResolution.buildSessionWindowRewrite(session, child)

          val replacedPlan = p.transformExpressions {
            case _: SessionWindow => sessionAttr
          }
          replacedPlan.withNewChildren(newChild :: Nil)
        }
      } else if (numWindowExpr > 1) {
        throw QueryCompilationErrors.multiTimeWindowExpressionsNotSupportedError(p)
      } else {
        p // Return unchanged. Analyzer will throw exception later
      }
  }
}

/**
 * Resolves the window_time expression which extracts the correct window time from the
 * window column generated as the output of the window aggregating operators. The
 * window column is of type struct { start: TimestampType, end: TimestampType }.
 * The correct representative event time of a window is ``window.end - 1``.
 */
object ResolveWindowTime extends Rule[LogicalPlan] {

  // Original window_time(...) SQL, tagged on the inlined extraction so the
  // output name can be derived after the surrounding expression resolves.
  private[analysis] val WINDOW_TIME_NAME_TAG = TreeNodeTag[String]("windowTimeName")

  /** Replaces tagged inlined extractions with their window_time(...) name for naming. */
  private[analysis] def prettyWindowTimeExpression(expr: Expression): Expression =
    expr.transformDown {
      case e if e.getTagValue(WINDOW_TIME_NAME_TAG).isDefined =>
        PrettyAttribute(e.getTagValue(WINDOW_TIME_NAME_TAG).get, e.dataType)
    }
  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsUpWithPruning(
    _.containsPattern(WINDOW_TIME), ruleId) {
    case p: LogicalPlan if p.children.size == 1 =>
      val child = p.children.head
      val windowTimeExpressions =
        p.expressions.flatMap(_.collect { case w: WindowTime => w }).toSet

      val allWindowTimeExprsResolved = windowTimeExpressions.forall { w =>
        w.windowColumn.resolved && w.checkInputDataTypes().isSuccess
      }

      if (windowTimeExpressions.nonEmpty && allWindowTimeExprsResolved) {
        p match {
          case aggregate: Aggregate =>
            // Extract inline so the result stays a function of the grouping attribute,
            // like `window.end`; projecting it below the aggregate hides that and the
            // bare select fails with MISSING_AGGREGATION. Aggregate function inputs
            // still evaluate per input row (SPARK-63096 covers session boundaries).
            // A WindowTime in the grouping expressions, or nested in a
            // TimeWindow/SessionWindow (chained aggregation), keeps the projection
            // path: watermark metadata is only read from an Attribute, so inlining
            // a grouping key or an outer window's time column would drop the
            // watermark delay and break streaming append mode / state eviction.
            windowTimeExpressions.foreach { w =>
              TimeWindowResolution.windowTimeMetadata(w, p)
            }
            def extract(w: WindowTime) =
              TimeWindowResolution.windowTimeExtractionExpression(w)
            // Chained aggregation reaches here as an unresolved window()/session_window()
            // call: it only resolves to TimeWindow/SessionWindow once the WindowTime
            // inside it has been replaced by the projected attribute.
            def isWindowFunction(u: UnresolvedFunction): Boolean =
              u.nameParts.lastOption.exists { name =>
                name.equalsIgnoreCase("window") || name.equalsIgnoreCase("session_window")
              }
            val nestedWindowTimes =
              aggregate.groupingExpressions.flatMap { expr =>
                expr.collect { case w: WindowTime => w }
              }.toSet ++
                (aggregate.groupingExpressions ++ aggregate.aggregateExpressions).flatMap { expr =>
                  expr.collect {
                    case t: TimeWindow => t.timeColumn
                    case s: SessionWindow => s.timeColumn
                    case u: UnresolvedFunction if isWindowFunction(u) =>
                      u.arguments.headOption.getOrElse(u)
                  }.flatMap(_.collect { case w: WindowTime => w })
                }
            val (nestedToAttr, newChild) = if (nestedWindowTimes.nonEmpty) {
              TimeWindowResolution.buildWindowTimeRewrite(nestedWindowTimes, child, p)
            } else {
              (Map.empty[WindowTime, AttributeReference],
                child)
            }
            def replaceNested(expr: Expression) =
              expr.transform { case w: WindowTime if nestedToAttr.contains(w) =>
                nestedToAttr(w)
              }
            // transformDown so a TimeWindow/SessionWindow is rewritten before the
            // WindowTime nested in its time column can be inlined.
            def rewrite(expr: Expression): Expression = expr.transformDown {
              case t: TimeWindow => t.copy(timeColumn = replaceNested(t.timeColumn))
              case s: SessionWindow => s.copy(timeColumn = replaceNested(s.timeColumn))
              case u: UnresolvedFunction if isWindowFunction(u) =>
                u.copy(arguments = u.arguments.map(replaceNested))
              case w: WindowTime if nestedToAttr.contains(w) => nestedToAttr(w)
              case w: WindowTime => extract(w)
            }
            val groupingExpressions = aggregate.groupingExpressions.map(rewrite)
            val aggregateExpressions = aggregate.aggregateExpressions.map {
              case alias @ Alias(w: WindowTime, name) if nestedToAttr.contains(w) =>
                val newAlias = Alias(nestedToAttr(w), name)(
                  exprId = alias.exprId,
                  qualifier = alias.qualifier,
                  explicitMetadata = alias.explicitMetadata,
                  nonInheritableMetadataKeys = alias.nonInheritableMetadataKeys)
                newAlias.copyTagsFrom(alias)
                newAlias
              case alias @ Alias(w: WindowTime, name) =>
                val metadata = alias.explicitMetadata.getOrElse {
                  val builder = new MetadataBuilder()
                    .withMetadata(TimeWindowResolution.windowTimeMetadata(w, p))
                  alias.nonInheritableMetadataKeys.foreach(builder.remove)
                  builder.build()
                }
                val newAlias = Alias(extract(w), name)(
                  exprId = alias.exprId,
                  qualifier = alias.qualifier,
                  explicitMetadata = Some(metadata),
                  nonInheritableMetadataKeys = alias.nonInheritableMetadataKeys)
                newAlias.copyTagsFrom(alias)
                newAlias
              case UnresolvedAlias(w: WindowTime, _) if nestedToAttr.contains(w) =>
                Alias(nestedToAttr(w), w.sql)()
              case UnresolvedAlias(w: WindowTime, _) =>
                Alias(extract(w), w.sql)(
                  explicitMetadata = Some(TimeWindowResolution.windowTimeMetadata(w, p)))
              case UnresolvedAlias(child: Generator, _)
                  if child.exists(_.isInstanceOf[WindowTime]) =>
                // Match AliasResolution: generators get MultiAlias, not a single
                // name derived from the expression, e.g. explode(...) outputs col.
                MultiAlias(rewrite(child), Nil)
              case UnresolvedAlias(child, aliasFunc)
                  if !child.isInstanceOf[NamedExpression] &&
                    child.exists(_.isInstanceOf[WindowTime]) =>
                // Tag each inlined extraction with its window_time(...) SQL and
                // derive the output name in aliasFunc, which ResolveAliases
                // applies to the resolved expression. Naming from the unresolved
                // expression would keep the typed function case and drop
                // DISTINCT/FILTER, and naming after inlining would name the
                // column after the extraction, e.g. min(precisetimestamp...).
                // ResolveAliases also applies its own rules before aliasFunc:
                // a generator that only resolves once WindowTime is rewritten
                // (explode(array(window_time(window)))) gets MultiAlias and
                // outputs col, not a single alias with the captured name.
                val extractionNames = child.collect { case w: WindowTime =>
                  extract(w) -> w.sql
                }.toMap
                val rewritten = rewrite(child).transformDown {
                  case e if extractionNames.contains(e) =>
                    e.setTagValue(WINDOW_TIME_NAME_TAG, extractionNames(e))
                    e
                }
                aliasFunc match {
                  case Some(func) =>
                    UnresolvedAlias(rewritten,
                      Some(resolved => func.apply(prettyWindowTimeExpression(resolved))))
                  case None =>
                    // AliasResolution's default branch names it from the tagged
                    // extraction and keeps the auto-generated alias marker.
                    UnresolvedAlias(rewritten, None)
                }
              case expr: NamedExpression =>
                rewrite(expr).asInstanceOf[NamedExpression]
            }
            val newAggregate = aggregate.copy(
              groupingExpressions = groupingExpressions,
              aggregateExpressions = aggregateExpressions,
              child = newChild)
            newAggregate.copyTagsFrom(aggregate)
            newAggregate
          case _ =>
            val (windowTimeToAttr, newChild) =
              TimeWindowResolution.buildWindowTimeRewrite(windowTimeExpressions, child, p)

            val replacedPlan = p.transformExpressions {
              case w: WindowTime => windowTimeToAttr(w)
            }
            replacedPlan.withNewChildren(newChild :: Nil)
        }
      } else {
        p // Return unchanged. Analyzer will throw exception later
      }
  }
}
