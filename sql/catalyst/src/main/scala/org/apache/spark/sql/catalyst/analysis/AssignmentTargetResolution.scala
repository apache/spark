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

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, CreateNamedStruct, Expression, ExtractValue, GetArrayStructFields, GetStructField, Inline, Literal, NamedExpression, VariableReference}
import org.apache.spark.sql.catalyst.expressions.aggregate.CollectList
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Assignment, Generate, Limit, LogicalPlan, OneRowRelation, Project}
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, Origin, TreeNodeTag}
import org.apache.spark.sql.catalyst.util.{quoteNameParts, StringUtils}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns.{containsExplicitDefaultColumn, isExplicitDefaultColumn}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, IntegerType, StructType}
import org.apache.spark.util.ArrayImplicits._

/**
 * Resolves and checks the targets of assignments in `SET VARIABLE`, `UPDATE` and `MERGE`, which
 * can name a part of a column or variable.
 *
 * A resolved target is the expression that reads the same part: a column or variable, or a chain
 * of [[GetStructField]] over one. Map values and array elements are not supported yet.
 *
 * The errors are raised in this order: a target that cannot be resolved; then a value that the
 * target does not accept, which is `DEFAULT` for a part and `UNSET` for anything except a map key;
 * then two targets of which one is, or contains, the other. Within each step, the first target in
 * written order is reported. A name in a value that cannot be resolved is reported before the
 * last step, but its order relative to the second step is not defined.
 */
object AssignmentTargetResolution extends SQLConfHelper {

  // The target as the user wrote it, for error messages. It is set on an `Assignment`, because its
  // key can be an attribute that the plan shares, and on the resolved part of a variable.
  private val WRITTEN_TARGET = TreeNodeTag[String]("written_assignment_target")

  // Marks a value in `SET VAR target = value, ...`.
  private val ASSIGNED_VALUE = TreeNodeTag[Unit]("assigned_value")

  def enabled: Boolean = conf.getConf(SQLConf.ASSIGNMENT_TARGETS_ENABLED)

  /** Returns true if a resolved target is a part of a column or variable. */
  def isPart(target: Expression): Boolean = target.isInstanceOf[GetStructField]

  // ---------------------------------------------------------------------------
  // UPDATE and MERGE
  // ---------------------------------------------------------------------------

  /**
   * Resolves the key of an assignment in `UPDATE` or `MERGE`. Returns the assignment unchanged if
   * the column is not found.
   *
   * @param resolveName resolves the identifiers before the first subscript against the target
   *                    table.
   */
  def resolveKey(
      assignment: Assignment,
      withSchemaEvolution: Boolean = false)(
      resolveName: Expression => Expression): Assignment = {
    val key = assignment.key
    val (name, steps, written) = key match {
      case target: UnresolvedAssignmentTarget =>
        if (withSchemaEvolution) {
          throw QueryCompilationErrors.unsupportedAssignmentTargetError(
            target.sql, target.origin, withSchemaEvolution)
        }
        val name = CurrentOrigin.withOrigin(target.origin) {
          UnresolvedAttribute(target.nameParts)
        }
        (name, target.steps, target.sql)
      case name: UnresolvedAttribute => (name, Nil, quoteNameParts(name.nameParts))
      case _ => return assignment
    }

    // The name can also resolve to a function such as `current_date`, which is not a column.
    val (root, numFields) = rootAndNumSteps(resolveName(name))
    root match {
      case column: Attribute if column.resolved =>
        val fields = name.nameParts.takeRight(numFields).map(AssignmentNameStep(_))
        val newAssignment = assignment.copy(key = resolveSteps(
          column, fields ++ steps, written, key.origin, withSchemaEvolution))
        newAssignment.copyTagsFrom(assignment)
        newAssignment.setTagValue(WRITTEN_TARGET, written)
        newAssignment
      case _ =>
        assignment
    }
  }

  @scala.annotation.tailrec
  private def rootAndNumSteps(target: Expression, numSteps: Int = 0): (Expression, Int) =
    target match {
      case e: ExtractValue => rootAndNumSteps(e.child, numSteps + 1)
      case root => (root, numSteps)
    }

  /** Fails because the column of `key` is not found in `columns`. */
  def failColumnNotFound(key: Expression, columns: Seq[Attribute]): Nothing = {
    val nameParts = key match {
      case target: UnresolvedAssignmentTarget => target.nameParts
      case name: UnresolvedAttribute => name.nameParts
      case other => throw SparkException.internalError("Unexpected key of an assignment: " + other)
    }
    val name = UnresolvedAttribute(nameParts).sql
    val candidates = StringUtils.orderSuggestedIdentifiersBySimilarity(
      name, columns.map(column => column.qualifier :+ column.name))
    throw QueryCompilationErrors.unresolvedAttributeError(
      "UNRESOLVED_COLUMN", name, candidates, key.origin)
  }

  /**
   * Checks that the target of a resolved key accepts the assigned value if the value is a keyword.
   *
   * @param value the value after an attempt to resolve it, so a column that is named `default` is
   *              not taken for the keyword.
   * @param invalidDefaultPlacement the error for `DEFAULT` inside of an expression.
   */
  def checkAssignedKeyword(
      assignment: Assignment,
      value: Expression,
      invalidDefaultPlacement: => Throwable): Unit = value match {
    case _: UnsetAssignmentValue =>
      throw QueryCompilationErrors.invalidUnsetAssignmentTargetError(
        written(assignment), value.origin)
    case _ if !isPart(assignment.key) || !conf.enableDefaultColumns =>
      // `ResolveDefaultColumns` handles the keyword DEFAULT for whole columns.
    case u: UnresolvedAttribute if isExplicitDefaultColumn(u) =>
      throw QueryCompilationErrors.invalidDefaultAssignmentTargetError(
        written(assignment), u.origin)
    case other if containsExplicitDefaultColumn(other) =>
      throw invalidDefaultPlacement
    case _ =>
  }

  /** Checks that no target is, or contains, another one. Ignores keys that are not resolved. */
  def checkOverlappingKeys(assignments: Seq[Assignment]): Unit = {
    checkOverlaps(assignments.filter(_.key.resolved).map(a => a.key -> written(a)))
  }

  private def written(assignment: Assignment): String =
    assignment.getTagValue(WRITTEN_TARGET).getOrElse(assignment.key.sql)

  // ---------------------------------------------------------------------------
  // SET VARIABLE
  // ---------------------------------------------------------------------------

  /**
   * Marks a value in `SET VAR target = value, ...`, which is the name of a variable or field, or
   * the alias that the parser adds to another expression. The values are computed before the first
   * assignment, so in `SET VAR a = 1, b = a` the second value is the old value of the variable `a`,
   * and not a lateral reference to the first value. When a name is resolved, the mark is copied to
   * the alias that is added then.
   */
  def markAssignedValue(value: NamedExpression): Unit = value.setTagValue(ASSIGNED_VALUE, ())

  def isAssignedValue(value: Expression): Boolean = value.containsTag(ASSIGNED_VALUE)

  /** Resolves a target of `SET VARIABLE`. The name of a variable takes the longest match. */
  def resolveVariableTarget(
      target: Expression,
      variableResolution: VariableResolution): Expression = {
    val (nameParts, steps, written) = target match {
      case u: UnresolvedAttribute => (u.nameParts, Nil, quoteNameParts(u.nameParts))
      case t: UnresolvedAssignmentTarget => (t.nameParts, t.steps, t.sql)
      case v: VariableReference => return v.copy(canFold = false)
      case other => throw SparkException.internalError(
        "Unexpected target variable expression in SetVariable: " + other)
    }

    variableResolution.lookupVariableAndFields(nameParts) match {
      case Some((variable, fields)) =>
        val path = fields.map(AssignmentNameStep(_)) ++ steps
        val root = variable.copy(canFold = false)
        if (path.isEmpty) {
          root
        } else {
          val part = resolveSteps(root, path, written, target.origin)
          part.setTagValue(WRITTEN_TARGET, written)
          part
        }
      case None =>
        throw QueryCompilationErrors.unresolvedVariableError(
          nameParts, variableResolution.searchPathEntriesForError, target.origin)
    }
  }

  /**
   * Checks the keywords that are assigned in `SET VAR target = value, ...`. The query form of `SET`
   * has no `UNSET`, and its `DEFAULT` is checked where it is replaced.
   */
  def checkAssignedKeywords(targets: Seq[Expression], source: LogicalPlan): Unit = source match {
    case Project(values, OneRowRelation()) if values.exists(isUnset) =>
      targets.zip(values).foreach {
        case (target, Alias(value: UnsetAssignmentValue, _)) =>
          throw QueryCompilationErrors.invalidUnsetAssignmentTargetError(
            writtenVariable(target), value.origin)
        case (target, u: UnresolvedAttribute) if isPart(target) && isExplicitDefaultColumn(u) =>
          throw QueryCompilationErrors.invalidDefaultAssignmentTargetError(
            writtenVariable(target), u.origin)
        case _ =>
      }
    case _ =>
  }

  private def isUnset(value: Expression): Boolean = value match {
    case Alias(_: UnsetAssignmentValue, _) => true
    case _ => false
  }

  /** The resolved target of `SET VARIABLE` as the user wrote it. */
  def writtenVariable(target: Expression): String = target match {
    case v: VariableReference => quoteNameParts(v.originalNameParts)
    case part => part.getTagValue(WRITTEN_TARGET).getOrElse(part.sql)
  }

  /** The name of the variable of a resolved target, and the names of the fields that follow. */
  def variableAndFieldNames(target: Expression): Seq[String] = target match {
    case v: VariableReference => Seq(v.identifier.name)
    case g: GetStructField => variableAndFieldNames(g.child) :+ g.childSchema(g.ordinal).name
    case other => throw SparkException.internalError("Unexpected target of SET VAR: " + other)
  }

  /** Checks that no target is, or contains, another one. */
  def checkOverlappingVariables(targets: Seq[Expression]): Unit = {
    checkOverlaps(targets.map(target => target -> writtenVariable(target)))
  }

  /**
   * Rewrites assignments to parts of variables to assignments to whole variables. For a variable
   * `s` of type `STRUCT<a INT, b INT>`, `SET VAR s.b = 5` becomes
   * `SET VAR s = named_struct('a', s.a, 'b', 5)`.
   *
   * If the source has no rows, its columns are NULL as they are for whole variables, so that the
   * other parts of the variables are kept.
   *
   * @param targets the resolved targets, which do not overlap.
   * @param source the resolved query. It has one column in `columns` for each target, which has the
   *               type of the target already.
   * @return the variables, and the query with a column for each of them.
   */
  def rewritePartsToVariables(
      targets: Seq[Expression],
      source: LogicalPlan,
      columns: Seq[Attribute],
      newAlias: (Expression, String) => Alias)
    : (Seq[VariableReference], LogicalPlan, Seq[Attribute]) = {
    val (nonEmptySource, values) = if (hasOneRow(source)) {
      (source, columns)
    } else {
      withRowIfEmpty(source, columns, newAlias)
    }
    val assigned = targets.zip(values).map { case (target, value) =>
      val (root, path) = rootAndPath(target)
      AssignedPart(root.asInstanceOf[VariableReference], path, value)
    }
    val variables = assigned.map(_.variable).distinctBy(_.identifier)
    val newColumns: Seq[NamedExpression] = variables.map { variable =>
      assigned.filter(_.variable.identifier == variable.identifier) match {
        case Seq(AssignedPart(_, Nil, value)) => value
        case parts =>
          val values = parts.map(part => part.path -> part.value)
          // This reads the current value, so it can be folded, unlike the target itself.
          val currentValue = variable.copy(canFold = true)
          newAlias(rebuildStruct(currentValue, values), variable.identifier.name)
      }
    }
    (variables, Project(newColumns, nonEmptySource), newColumns.map(_.toAttribute))
  }

  private case class AssignedPart(
      variable: VariableReference, path: List[Int], value: Attribute)

  private def rebuildStruct(
      struct: Expression,
      parts: Seq[(List[Int], Expression)]): Expression = {
    val partsByField = parts.groupMap(_._1.head) { case (path, value) => path.tail -> value }
    val fields = struct.dataType.asInstanceOf[StructType].fields
    CreateNamedStruct(fields.toImmutableArraySeq.zipWithIndex.flatMap { case (field, ordinal) =>
      val current = GetStructField(struct, ordinal, Some(field.name))
      val value = partsByField.get(ordinal) match {
        case None => current
        case Some(Seq((Nil, value))) => value
        case Some(nested) => rebuildStruct(current, nested)
      }
      Seq(Literal(field.name), value)
    })
  }

  // The source of `SET VAR target = value, ...`, unless a value is a generator.
  @scala.annotation.tailrec
  private def hasOneRow(source: LogicalPlan): Boolean = source match {
    case Project(_, child) => hasOneRow(child)
    case _ => source.isInstanceOf[OneRowRelation]
  }

  /**
   * Returns a plan with the rows of `query`, or with one row of NULLs if it has none. It keeps at
   * most two rows, which is enough to detect that there is more than one. This is not an outer join
   * with [[OneRowRelation]], because that fails if `spark.sql.crossJoin.enabled` is false.
   */
  private def withRowIfEmpty(
      query: LogicalPlan,
      columns: Seq[Attribute],
      newAlias: (Expression, String) => Alias): (LogicalPlan, Seq[Attribute]) = {
    val row = CreateNamedStruct(columns.zipWithIndex.flatMap { case (column, i) =>
      Seq(Literal(s"_$i"), column)
    })
    val rows = newAlias(new CollectList(row).toAggregateExpression(), "rows")
    val newColumns = columns.map { column =>
      AttributeReference(column.name, column.dataType, nullable = true)()
    }
    val plan = Generate(
      generator = Inline(rows.toAttribute),
      unrequiredChildIndex = Seq(0),
      outer = true,
      qualifier = None,
      generatorOutput = newColumns,
      child = Aggregate(Nil, Seq(rows), Limit(Literal(2, IntegerType), query)))
    (plan, newColumns)
  }

  // ---------------------------------------------------------------------------
  // All statements
  // ---------------------------------------------------------------------------

  private def resolveSteps(
      base: Expression,
      steps: Seq[AssignmentPathStep],
      written: String,
      origin: Origin,
      withSchemaEvolution: Boolean = false): Expression = CurrentOrigin.withOrigin(origin) {
    steps.foldLeft(base) { (base, step) =>
      val subscript = step match {
        case AssignmentNameStep(name) => Literal(name)
        case AssignmentSubscriptStep(child, _) => child
      }
      // This raises the errors of reading the same part.
      val part = ExtractValue(base, subscript, conf.resolver)
      (part, base.dataType, step) match {
        case (_: GetStructField, _: StructType, _) =>
          part
        // `arr.f` reads the field `f` of all elements, and cannot be assigned.
        case (_: GetArrayStructFields, _, _) | (_, _: ArrayType, _: AssignmentNameStep) =>
          throw QueryCompilationErrors.literalTypeUnsupportedForSourceTypeError(
            subscript.toString, base)
        // This includes the fields of other types that Spark stores like a struct.
        case _ =>
          throw QueryCompilationErrors.unsupportedAssignmentTargetError(
            written, origin, withSchemaEvolution)
      }
    }
  }

  /** Splits a resolved target into the column or variable and the ordinals of the fields. */
  private def rootAndPath(target: Expression): (Expression, List[Int]) = {
    @scala.annotation.tailrec
    def split(target: Expression, path: List[Int]): (Expression, List[Int]) = target match {
      case GetStructField(child, ordinal, _) => split(child, ordinal :: path)
      case root => (root, path)
    }
    split(target, Nil)
  }

  /** Reports the first pair of targets (i, j), i < j, of which one is, or contains, the other. */
  private def checkOverlaps(targets: Seq[(Expression, String)]): Unit = {
    val entries = targets.zipWithIndex.map { case ((target, written), position) =>
      val (root, path) = rootAndPath(target)
      val rootId = root match {
        case a: Attribute => a.exprId
        // The names in an identifier are normalized.
        case v: VariableReference => v.identifier
        case other => other.canonicalized
      }
      (rootId, path, written, position)
    }
    val entriesByRoot = entries.groupBy(_._1)
    entries.foreach { case (rootId, path1, written1, position1) =>
      entriesByRoot(rootId).foreach { case (_, path2, written2, position2) =>
        if (position1 < position2) {
          if (path1 == path2) {
            throw QueryCompilationErrors.duplicateAssignmentsError(s"$written1, $written2")
          } else if (path1.startsWith(path2) || path2.startsWith(path1)) {
            throw QueryCompilationErrors.overlappingAssignmentsError(written1, written2)
          }
        }
      }
    }
  }
}
