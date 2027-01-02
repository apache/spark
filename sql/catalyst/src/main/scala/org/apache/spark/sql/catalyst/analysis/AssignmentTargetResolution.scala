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
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, CreateNamedStruct, Expression, ExtractValue, GetArrayStructFields, GetStructField, Inline, LambdaFunction, Literal, NamedExpression, VariableReference}
import org.apache.spark.sql.catalyst.expressions.aggregate.CollectList
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Assignment, Generate, Limit, LogicalPlan, OneRowRelation, Project}
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, TreeNodeTag}
import org.apache.spark.sql.catalyst.util.{quoteNameParts, StringUtils}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns.{containsExplicitDefaultColumn, isExplicitDefaultColumn}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, IntegerType, NullType, StructType}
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
 * written order is reported.
 *
 * A name in a value that cannot be resolved is reported before the last step, except in a lambda
 * function, in a subquery or in `identifier()`. Its order relative to the other steps is not
 * defined.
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

  /** A key that is not resolved: the identifiers before the first subscript, and the rest. */
  private case class WrittenKey(name: UnresolvedAttribute, steps: Seq[AssignmentPathStep]) {
    def sql: String = quoteNameParts(name.nameParts) + steps.map(_.sql).mkString
  }

  private def writtenKey(key: Expression): Option[WrittenKey] = key match {
    case name: UnresolvedAttribute => Some(WrittenKey(name, Nil))
    case target: UnresolvedAssignmentTarget =>
      val name = CurrentOrigin.withOrigin(target.origin)(UnresolvedAttribute(target.nameParts))
      Some(WrittenKey(name, target.steps))
    // The DataFrame API parses a key as an expression.
    case UnresolvedExtractValue(child, subscript) =>
      writtenKey(child).map { parent =>
        parent.copy(steps = parent.steps :+ AssignmentSubscriptStep(subscript, subscript.sql))
      }
    case _ => None
  }

  /**
   * Resolves the key of an assignment in `UPDATE` or `MERGE`. Returns the assignment unchanged if
   * the column is not found. Then the key must not be resolved in another way, because the name of
   * the column can also be the name of a function, such as `user`.
   *
   * @param resolveName resolves an expression against the target table.
   */
  def resolveKey(
      assignment: Assignment,
      withSchemaEvolution: Boolean = false)(
      resolveName: Expression => Expression): Assignment = {
    val key = assignment.key
    if (withSchemaEvolution && key.isInstanceOf[UnresolvedAssignmentTarget]) {
      throw QueryCompilationErrors.unsupportedAssignmentTargetError(
        key.sql, key.origin, withSchemaEvolution)
    }

    def withKey(newKey: Expression): Assignment = {
      val newAssignment = assignment.copy(key = newKey)
      newAssignment.copyTagsFrom(assignment)
      newAssignment
    }

    writtenKey(key) match {
      case Some(written) =>
        resolveColumn(written.name, resolveName).map { case (column, fields) =>
          val newAssignment = withKey(resolveSteps(
            column, fields ++ written.steps, written.sql, key, withSchemaEvolution))
          newAssignment.setTagValue(WRITTEN_TARGET, written.sql)
          newAssignment
        }.getOrElse(assignment)
      case None if key.resolved => assignment
      // Only the DataFrame API has such keys. They are rejected when the assignments are aligned.
      case None => withKey(resolveName(key))
    }
  }

  /** Returns the column that a name starts with, and the fields that follow. */
  private def resolveColumn(
      name: UnresolvedAttribute,
      resolveName: Expression => Expression): Option[(Attribute, Seq[AssignmentPathStep])] = {
    @scala.annotation.tailrec
    def rootAndNumFields(e: Expression, numFields: Int): (Expression, Int) = e match {
      case alias: Alias => rootAndNumFields(alias.child, numFields)
      case extract: ExtractValue => rootAndNumFields(extract.child, numFields + 1)
      case root => (root, numFields)
    }
    rootAndNumFields(resolveName(name), 0) match {
      case (column: Attribute, numFields) if column.resolved =>
        Some(column -> name.nameParts.takeRight(numFields).map(AssignmentNameStep(_)))
      // A field of a VOID column is read as NULL.
      case (Literal(null, NullType), _) if name.nameParts.length > 1 =>
        val parent = CurrentOrigin.withOrigin(name.origin) {
          UnresolvedAttribute(name.nameParts.init)
        }
        parent.copyTagsFrom(name)
        resolveColumn(parent, resolveName).map { case (column, fields) =>
          column -> (fields :+ AssignmentNameStep(name.nameParts.last))
        }
      case _ => None
    }
  }

  /** Fails if [[resolveKey]] did not find the column of `key` in `columns`. */
  def checkColumnFound(key: Expression, columns: Seq[Attribute]): Unit = {
    if (!key.resolved) {
      writtenKey(key).foreach { written =>
        val name = written.name.sql
        val candidates = StringUtils.orderSuggestedIdentifiersBySimilarity(
          name, columns.map(column => column.qualifier :+ column.name))
        throw QueryCompilationErrors.unresolvedAttributeError(
          "UNRESOLVED_COLUMN", name, candidates, key.origin)
      }
    }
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

  /**
   * Checks that no target is, or contains, another one. Ignores keys that are not resolved. Does
   * nothing if a name in a value is not resolved: either it is resolved later and this is called
   * again, or `CheckAnalysis` reports it.
   */
  def checkOverlappingKeys(assignments: Seq[Assignment]): Unit = {
    if (!assignments.exists(assignment => hasUnresolvedName(assignment.value))) {
      checkOverlaps(assignments.filter(_.key.resolved).map(a => a.key -> written(a)))
    }
  }

  // Other rules resolve the names in lambda functions, so this would not be called again.
  private def hasUnresolvedName(value: Expression): Boolean = value match {
    case _: UnresolvedAttribute => true
    case _: LambdaFunction => false
    case other => other.children.exists(hasUnresolvedName)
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
          val part = resolveSteps(root, path, written, target)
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
        case (_, value) if containsExplicitDefaultColumn(value) && !isExplicitDefault(value) =>
          throw QueryCompilationErrors
            .defaultReferencesNotAllowedInComplexExpressionsInInsertValuesList()
        case _ =>
      }
    case _ =>
  }

  private def isExplicitDefault(value: Expression): Boolean = value match {
    case u: UnresolvedAttribute => isExplicitDefaultColumn(u)
    case _ => false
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
      target: Expression,
      withSchemaEvolution: Boolean = false): Expression = withPosition(target) {
    steps.foldLeft(base) { (base, step) =>
      val subscript = step match {
        case AssignmentNameStep(name) => Literal(name)
        case AssignmentSubscriptStep(child, _) => child
      }
      // This raises the errors of reading the same part.
      val part = CurrentOrigin.withOrigin(target.origin) {
        ExtractValue(base, subscript, conf.resolver)
      }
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
            written, target.origin, withSchemaEvolution)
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
