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
package org.apache.spark.sql.execution.fileref

import java.util.Locale

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.fileref.{CopyFileBase, CreateFile, FileCreatingExpression}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.physical.RangePartitioning
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{COPY_FILE, CREATE_FILE, LOAD_FILE_CONTENT}
import org.apache.spark.sql.errors.{QueryErrorsBase, QueryExecutionErrors}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec

/** Moves a file write after range partitioning when its inputs can be evaluated before it. */
object LiftFileWritesAboveRange extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsAnyPattern(CREATE_FILE, COPY_FILE)) return plan

    // A top-K plan evaluates its input and projection differently from a range shuffle.
    def visit(node: LogicalPlan, underLimit: Boolean): LogicalPlan = {
      val limit = node.isInstanceOf[GlobalLimit] || node.isInstanceOf[LocalLimit] ||
        node.isInstanceOf[Offset] || node.isInstanceOf[Tail]
      val carryLimit = limit || (underLimit && node.isInstanceOf[Project])
      val updated = node.mapChildren(visit(_, carryLimit))
      updated match {
        case s: Sort if s.global && !underLimit =>
          lift(s.child, s.order, (child: LogicalPlan) => s.copy(child = child)).getOrElse(s)
        case r: RepartitionByExpression if r.partitionExpressions.nonEmpty &&
            r.partitionExpressions.forall(_.isInstanceOf[SortOrder]) =>
          lift(r.child, r.partitionExpressions, (child: LogicalPlan) => r.copy(child = child))
            .getOrElse(r)
        case r: RebalancePartitions if r.partitionExpressions.nonEmpty &&
            r.partitionExpressions.forall(_.isInstanceOf[SortOrder]) =>
          lift(r.child, r.partitionExpressions, (child: LogicalPlan) => r.copy(child = child))
            .getOrElse(r)
        case other => other
      }
    }
    visit(plan, underLimit = false)
  }

  private def lift(
      input: LogicalPlan,
      keys: Seq[Expression],
      repartition: LogicalPlan => LogicalPlan): Option[LogicalPlan] = {
    val projects = ArrayBuffer.empty[Project]
    var base = input
    while (base.isInstanceOf[Project]) {
      val project = base.asInstanceOf[Project]
      projects += project
      base = project.child
    }
    // Keep file reads in their original order relative to writes.
    if (projects.exists(_.projectList.exists(_.containsPattern(LOAD_FILE_CONTENT)))) return None
    val writers = projects.flatMap(_.projectList.flatMap(_.collect {
      case w: FileCreatingExpression => w
    }))
    if (writers.size != 1) return None
    val writer = writers.head
    if (!writer.isInstanceOf[CreateFile] && !writer.isInstanceOf[CopyFileBase]) return None
    // Conditional evaluation and nested writes need a different split. Leave them to the guard.
    val writerAlias = projects.flatMap(_.projectList).collectFirst {
      case a: Alias if a.child eq writer => a
    }
    if (writerAlias.isEmpty) return None

    // A bad mode fails before CREATE_FILE evaluates its content type. Do not move that argument
    // ahead of mode validation unless the mode is known to be valid.
    val mode = writer.children(2)
    val validMode = mode match {
      case l: Literal => l.value == null || Set("error", "overwrite", "skip")
        .contains(l.value.toString.toLowerCase(Locale.ROOT))
      case _ => false
    }
    if (!validMode) return None

    var lower = base
    var writerOutput = AttributeSet.empty
    var upperProjects = Vector.empty[Seq[NamedExpression]]
    val neededArguments = ArrayBuffer.empty[Attribute]
    for (project <- projects.reverseIterator) {
      val independent = project.projectList.filterNot { e =>
        e.references.exists(writerOutput.contains) ||
          e.exists(_.isInstanceOf[FileCreatingExpression])
      }
      val hasWriter = project.projectList.exists(_ eq writerAlias.get)
      val dependent = project.projectList.filterNot { e =>
        (e eq writerAlias.get) || independent.exists(_.exprId == e.exprId)
      }
      // Do not move another stateful or throwing computation across a write.
      if ((hasWriter || writerOutput.nonEmpty) &&
          independent.exists(e => !e.deterministic || e.throwable)) {
        return None
      }
      if (dependent.exists(e => !e.deterministic || e.throwable)) return None
      val retained = lower.output.filterNot(a => independent.exists(_.exprId == a.exprId))
      lower = Project(retained ++ independent, lower)

      if (project.projectList.exists(_ eq writerAlias.get)) {
        if (!writer.children.forall(_.references.subsetOf(lower.outputSet)) ||
            writer.children.exists(_.exists(_.isInstanceOf[FileCreatingExpression]))) {
          return None
        }
        // The first argument is evaluated once; the rest retain the writer's null guards.
        val first = Alias(writer.children.head, "_file_write_arg")()
        lower = Project(lower.output :+ first, lower)
        neededArguments += first.toAttribute
        val firstIsNull = IsNull(first.toAttribute)
        var destination: Option[Attribute] = None
        writer.children.tail.zipWithIndex.foreach { case (arg, index) =>
          val skip = if (index == 0) firstIsNull else {
            Or(firstIsNull, IsNull(destination.get))
          }
          val alias = Alias(If(skip, Literal.create(null, arg.dataType), arg), "_file_write_arg")()
          lower = Project(lower.output :+ alias, lower)
          neededArguments += alias.toAttribute
          if (index == 0) destination = Some(alias.toAttribute)
        }
      }
      val expressions = project.projectList.map { expression =>
        if (expression eq writerAlias.get) {
          val a = expression.asInstanceOf[Alias]
          a.withNewChildren(Seq(writer.withNewChildren(neededArguments.toSeq)))
            .asInstanceOf[NamedExpression]
        } else if (independent.exists(_.exprId == expression.exprId)) {
          expression.toAttribute
        } else {
          expression
        }
      }
      writerOutput ++= AttributeSet(project.projectList.filterNot { e =>
        independent.exists(_.exprId == e.exprId)
      }.map(_.toAttribute))
      upperProjects :+= expressions
    }
    if (!keys.forall(k => k.deterministic && k.references.subsetOf(lower.outputSet))) return None
    var upper = repartition(lower)
    upperProjects.zipWithIndex.foreach { case (expressions, index) =>
      val pass = if (index == upperProjects.size - 1) Nil else {
        upper.output.filterNot(a => expressions.exists(_.exprId == a.exprId))
      }
      upper = Project(expressions ++ pass, upper)
    }
    Some(upper)
  }
}

/** Rejects file writes that a range exchange would run in both sampling and shuffling. */
object CheckFileWritesBelowRange extends Rule[SparkPlan] with QueryErrorsBase {
  override def apply(plan: SparkPlan): SparkPlan = {
    if (plan.containsAnyPattern(CREATE_FILE, COPY_FILE)) {
      plan.foreach {
        case exchange: ShuffleExchangeExec =>
          exchange.outputPartitioning match {
            case p: RangePartitioning if p.numPartitions > 1 =>
              exchange.child.foreach { node =>
                node.expressions.foreach(_.foreach {
                  case writer: FileCreatingExpression =>
                    throw QueryExecutionErrors.fileCreatingExpressionRangeInputError(
                      toSQLId(writer.prettyName), writer.origin)
                  case _ =>
                })
              }
            case _ =>
          }
        case _ =>
      }
    }
    plan
  }
}
