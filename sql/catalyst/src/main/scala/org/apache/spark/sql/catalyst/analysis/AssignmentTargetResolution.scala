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

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.{Alias, AssignPaths, Attribute, AttributeReference, Cast, CreateNamedStruct, Expression, ExtractValue, GetStructField, Inline, LambdaFunction, Literal, NamedExpression, PlanExpression, VariableReference}
import org.apache.spark.sql.catalyst.expressions.aggregate.CollectList
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Assignment, Generate, Limit, LogicalPlan, OneRowRelation, Project}
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, TreeNodeTag}
import org.apache.spark.sql.catalyst.util.{quoteNameParts, StringUtils}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns.{containsExplicitDefaultColumn, isExplicitDefaultColumn}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, IntegerType, MapType, NullType, StringType, StructType}

/**
 * Resolves and checks the targets of assignments in `SET VARIABLE`, `UPDATE` and `MERGE`, which
 * can name a part of a column or variable.
 *
 * A resolved target is a column or variable, or a chain of [[GetStructField]],
 * [[AssignedMapValue]] and [[AssignedArrayElement]] over one. The chain is built when the column or
 * variable is found, so its subscripts can still be unresolved.
 *
 * The errors are raised in this order: a target that cannot be resolved; then a value that the
 * target does not accept, which is `DEFAULT` for a part and `UNSET` for anything except a map key;
 * then the errors of [[AssignedPath.resolve]], which include two targets of which one is, or
 * contains, the other. Within each step, the first target in written order is reported.
 *
 * A name in a value that cannot be resolved is reported before the last step. In `UPDATE` and
 * `MERGE`, this does not apply to a name in a lambda function, in a subquery or in `identifier()`.
 * The order of such an error relative to the other steps is not defined.
 */
object AssignmentTargetResolution extends SQLConfHelper {

  // The target as the user wrote it, for error messages. It is set on an `Assignment`, because its
  // key can be an attribute that the plan shares, and on the resolved part of a variable.
  private val WRITTEN_TARGET = TreeNodeTag[String]("written_assignment_target")

  // Marks a value in `SET VAR target = value, ...`.
  private val ASSIGNED_VALUE = TreeNodeTag[Unit]("assigned_value")

  def enabled: Boolean = conf.getConf(SQLConf.ASSIGNMENT_TARGETS_ENABLED)

  /** Returns true if a resolved target is a part of a column or variable. */
  def isPart(target: Expression): Boolean =
    target.isInstanceOf[GetStructField] || target.isInstanceOf[AssignedSubscript]

  /** Returns true if the column of a key is found. Its subscripts can still be unresolved. */
  def isFound(key: Expression): Boolean = key.resolved || isPart(key)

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
   * @param resolveSubscript resolves an expression in the scope of the assigned values, or to a
   *                         variable.
   */
  def resolveKey(
      assignment: Assignment,
      withSchemaEvolution: Boolean = false)(
      resolveName: Expression => Expression)(
      resolveSubscript: Expression => Expression): Assignment = {
    val key = assignment.key
    key match {
      case target: UnresolvedAssignmentTarget if withSchemaEvolution && target.steps.nonEmpty =>
        throw QueryCompilationErrors.unsupportedAssignmentTargetError(
          key.sql, key.origin, withSchemaEvolution)
      case _ =>
    }

    def withKey(newKey: Expression): Assignment = {
      val newAssignment = assignment.copy(key = newKey)
      newAssignment.copyTagsFrom(assignment)
      newAssignment
    }

    writtenKey(key) match {
      case Some(written) =>
        resolveColumn(written.name, resolveName).map { case (column, fields) =>
          val newKey = resolveSteps(
            column, fields ++ written.steps, written.sql, key, withSchemaEvolution)
          val newAssignment = withKey(resolveSubscripts(newKey, resolveSubscript))
          newAssignment.setTagValue(WRITTEN_TARGET, written.sql)
          newAssignment
        }.getOrElse(assignment)
      case None if key.resolved => assignment
      case None if isPart(key) => withKey(resolveSubscripts(key, resolveSubscript))
      // Only the DataFrame API has such keys. They are rejected when the assignments are aligned.
      case None => withKey(resolveName(key))
    }
  }

  private def resolveSubscripts(target: Expression, resolve: Expression => Expression) =
    AssignedPath.mapSubscripts(target) { subscript =>
      if (subscript.resolved) {
        subscript
      } else {
        resolve(subscript) match {
          // The alias of a name that is resolved to a variable.
          case Alias(child, _) => child
          case other => other
        }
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
   * Checks that the target of a resolved key accepts the assigned value if the value is a keyword,
   * and that it has no subquery.
   *
   * @param value the value after an attempt to resolve it, so a column that is named `default` is
   *              not taken for the keyword.
   * @param invalidDefaultPlacement the error for `DEFAULT` inside of an expression.
   */
  def checkAssignedKeyword(
      assignment: Assignment,
      value: Expression,
      invalidDefaultPlacement: => Throwable): Unit = {
    checkKeywordValue(assignment, value, invalidDefaultPlacement)
    checkNoSubquery(assignment.key, written(assignment))
  }

  private def checkKeywordValue(
      assignment: Assignment,
      value: Expression,
      invalidDefaultPlacement: => Throwable): Unit = value match {
    case _: UnsetAssignmentValue =>
      if (!assignment.key.isInstanceOf[AssignedMapValue]) {
        throw QueryCompilationErrors.invalidUnsetAssignmentTargetError(
          written(assignment), value.origin)
      }
    case _ if !isPart(assignment.key) || !conf.enableDefaultColumns =>
      // `ResolveDefaultColumns` handles the keyword DEFAULT for whole columns.
    case u: UnresolvedAttribute if isExplicitDefaultColumn(u) =>
      throw QueryCompilationErrors.invalidDefaultAssignmentTargetError(
        written(assignment), u.origin)
    case other if containsExplicitDefaultColumn(other) =>
      throw invalidDefaultPlacement
    case _ =>
  }

  private def checkNoSubquery(target: Expression, written: String): Unit = {
    AssignedPath.mapSubscripts(target) { subscript =>
      subscript.find(_.isInstanceOf[PlanExpression[_]]).foreach { subquery =>
        throw QueryCompilationErrors.subqueryInAssignmentTargetError(written, subquery.origin)
      }
      subscript
    }
  }

  /** Replaces the assignment of `UNSET` to a map value, so that the assignment can be resolved. */
  def replaceUnset(assignment: Assignment): Assignment = (assignment.key, assignment.value) match {
    case (key: AssignedMapValue, _: UnsetAssignmentValue) =>
      val newAssignment = Assignment(removed(key), Literal(null, key.dataType))
      newAssignment.copyTagsFrom(assignment)
      newAssignment
    case _ => assignment
  }

  private def removed(key: AssignedMapValue): AssignedMapValue = {
    val newKey = key.copy(isRemoved = true)
    newKey.copyTagsFrom(key)
    newKey
  }

  /**
   * Checks that no target is, or contains, another one. Ignores keys that are not resolved. Does
   * nothing if a name in a value is not resolved: either it is resolved later and this is called
   * again, or `CheckAnalysis` reports it. If a key has a subscript, [[assignToColumns]] does this
   * check, because it needs the value of the subscript.
   */
  def checkOverlappingKeys(assignments: Seq[Assignment]): Unit = {
    if (!assignments.exists { assignment =>
        hasUnresolvedName(assignment.value) || AssignedPath.hasSubscript(assignment.key)
      }) {
      AssignedPath.resolve(assignments.filter(_.key.resolved).map(a => a.key -> written(a))) {
        (key, _, _) => key
      }
    }
  }

  /**
   * Rewrites the assignments to parts of columns to one assignment of [[AssignPaths]] to each of
   * these columns. Returns the other assignments unchanged.
   *
   * @param assignments the resolved assignments of one action.
   * @param rawType returns the type of a column with CHAR and VARCHAR.
   * @param cast casts a value to a column, which stands for a part, and reports errors.
   */
  def assignToColumns(
      assignments: Seq[Assignment],
      rawType: Attribute => DataType,
      cast: (Expression, Attribute, Seq[String], String => Unit) => Expression)
    : Seq[Assignment] = {
    if (!enabled || !assignments.exists(assignment => isPart(assignment.key))) {
      return assignments
    }
    val errors = mutable.ArrayBuffer.empty[String]
    def castTo(
        value: Expression, dataType: DataType, nullable: Boolean, path: Seq[String]): Expression =
      cast(value, AttributeReference(path.last, dataType, nullable)(), path, errors += _)
    def checkErrors(): Unit = if (errors.nonEmpty) {
      throw QueryCompilationErrors.invalidRowLevelOperationAssignments(assignments, errors.toSeq)
    }

    // The same targets over columns with their raw types.
    val rawKeys = assignments.map { assignment =>
      assignment.key.transformUp {
        case column: AttributeReference if column.semanticEquals(
            AssignedPath.root(assignment.key)) => column.withDataType(rawType(column))
      }
    }
    val paths = AssignedPath.resolve(rawKeys.zip(assignments.map(written))) {
      (key, keyType, mapPath) =>
        // `AssignPaths` checks that the key is not NULL.
        val newKey = castTo(key, keyType, nullable = true, mapPath :+ "key")
        checkErrors()
        newKey
    }
    val parts = assignments.zip(rawKeys).zip(paths).collect {
      case ((assignment, rawKey), path) if path.steps.nonEmpty =>
        val value = if (path.isRemoved) {
          assignment.value
        } else {
          castTo(assignment.value, rawKey.dataType, rawKey match {
            case field: GetStructField => field.childSchema(field.ordinal).nullable
            case value: AssignedMapValue =>
              value.child.dataType.asInstanceOf[MapType].valueContainsNull
            case element: AssignedArrayElement =>
              element.child.dataType.asInstanceOf[ArrayType].containsNull
          }, AssignedPath.names(rawKey))
        }
        (AssignedPath.root(assignment.key), path, value)
    }
    checkErrors()
    val columns = parts.map(_._1).distinctBy(_.canonicalized)
    assignments.filterNot(assignment => isPart(assignment.key)) ++ columns.map { column =>
      val columnParts = parts.collect {
        case (c, path, value) if c.semanticEquals(column) => path -> value
      }
      Assignment(column, assignPaths(column, columnParts))
    }
  }

  private def assignPaths(
      container: Expression, parts: Seq[(AssignedPath, Expression)]): AssignPaths = {
    AssignPaths(
      container,
      parts.map { case (path, value) => path.steps -> Option.when(!path.isRemoved)(value) },
      AssignedPath.names(container))
  }

  // Other rules resolve the names in lambda functions, so this would not be called again.
  private def hasUnresolvedName(value: Expression): Boolean = value match {
    case _: UnresolvedAttribute => true
    case _: LambdaFunction => false
    case other => other.children.exists(hasUnresolvedName)
  }

  private[analysis] def written(assignment: Assignment): String =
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

  /**
   * Resolves a target of `SET VARIABLE`. The name of a variable takes the longest match.
   *
   * @param resolveSubscript resolves an expression that can refer to variables only.
   */
  def resolveVariableTarget(
      target: Expression,
      variableResolution: VariableResolution)(
      resolveSubscript: Expression => Expression): Expression = {
    val (nameParts, steps, written) = target match {
      case u: UnresolvedAttribute => (u.nameParts, Nil, quoteNameParts(u.nameParts))
      case t: UnresolvedAssignmentTarget => (t.nameParts, t.steps, t.sql)
      case v: VariableReference => return v.copy(canFold = false)
      case part if isPart(part) => return resolveSubscripts(part, resolveSubscript)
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
          val part = resolveSubscripts(
            resolveSteps(root, path, written, target), resolveSubscript)
          part.setTagValue(WRITTEN_TARGET, written)
          part
        }
      case None =>
        throw QueryCompilationErrors.unresolvedVariableError(
          nameParts, variableResolution.searchPathEntriesForError, target.origin)
    }
  }

  /**
   * Checks the keywords that are assigned in `SET VAR target = value, ...`, and that the targets
   * have no subqueries. Replaces the assignment of `UNSET` to a map value, so that the source can
   * be resolved. The query form of `SET` has no `UNSET`, and its `DEFAULT` is checked where it is
   * replaced.
   *
   * @param isDefaultVariable whether `default` is the name of a variable. This is only needed if
   *                          the names in the source are not resolved yet.
   */
  def resolveAssignedKeywords(
      targets: Seq[Expression],
      source: LogicalPlan,
      isDefaultVariable: => Boolean = false): (Seq[Expression], LogicalPlan) = {
    // A value with an aggregate function can turn the project into an aggregate before this.
    val values = source match {
      case project: Project => project.projectList
      case aggregate: Aggregate => aggregate.aggregateExpressions
      case _ => Nil
    }
    val hasUnset = values.exists(isUnset)
    targets.zipWithIndex.foreach { case (target, i) =>
      if (hasUnset) checkKeywordValue(target, values(i), isDefaultVariable)
      checkNoSubquery(target, writtenVariable(target))
    }
    if (hasUnset) {
      val (newTargets, newValues) = targets.zip(values).map {
        case (key: AssignedMapValue, alias @ Alias(_: UnsetAssignmentValue, _)) =>
          val value = alias.withNewChildren(Seq(Literal(null, key.dataType)))
          (removed(key), value.asInstanceOf[NamedExpression])
        case other => other
      }.unzip
      val newSource = source match {
        case project: Project => project.copy(projectList = newValues)
        case aggregate: Aggregate => aggregate.copy(aggregateExpressions = newValues)
      }
      newSource.copyTagsFrom(source)
      (newTargets, newSource)
    } else {
      (targets, source)
    }
  }

  private def checkKeywordValue(
      target: Expression,
      value: Expression,
      isDefaultVariable: => Boolean): Unit = value match {
    case Alias(unset: UnsetAssignmentValue, _) =>
      if (!target.isInstanceOf[AssignedMapValue]) {
        throw QueryCompilationErrors.invalidUnsetAssignmentTargetError(
          writtenVariable(target), unset.origin)
      }
    case u: UnresolvedAttribute if isExplicitDefaultColumn(u) =>
      if (isPart(target) && !isDefaultVariable) {
        throw QueryCompilationErrors.invalidDefaultAssignmentTargetError(
          writtenVariable(target), u.origin)
      }
    case _ if containsExplicitDefaultColumn(value) && !isDefaultVariable =>
      throw QueryCompilationErrors
        .defaultReferencesNotAllowedInComplexExpressionsInInsertValuesList()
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

  /** Checks the resolved targets, and casts their subscripts. */
  def resolveVariablePaths(targets: Seq[Expression]): Seq[AssignedPath] = {
    AssignedPath.resolve(targets.map(target => target -> writtenVariable(target))) {
      (key, keyType, _) =>
        val cast = Cast(key, keyType, Option(conf.sessionLocalTimeZone), ansiEnabled = true)
        Cast.tagAssignment(cast, Cast.BY_VARIABLE_ASSIGNMENT, conf)
        cast.checkInputDataTypes() match {
          case mismatch: DataTypeMismatch => key.dataTypeMismatch(cast, mismatch)
          case _ => cast
        }
    }
  }

  /**
   * Rewrites assignments to parts of variables to assignments to whole variables. For a variable
   * `s` of type `STRUCT<a INT, b INT>`, `SET VAR s.b = 5` becomes
   * `SET VAR s = assign_paths(s, .b := 5)`.
   *
   * If the source has no rows, its columns are NULL as they are for whole variables, so that the
   * other parts of the variables are kept.
   *
   * @param paths the targets, from [[resolveVariablePaths]].
   * @param source the resolved query. It has one column in `columns` for each target, which has the
   *               type of the target already.
   * @return the variables, and the query with a column for each of them.
   */
  def rewritePartsToVariables(
      paths: Seq[AssignedPath],
      source: LogicalPlan,
      columns: Seq[Attribute],
      newAlias: (Expression, String) => Alias)
    : (Seq[VariableReference], LogicalPlan, Seq[Attribute]) = {
    val (nonEmptySource, values) = if (hasOneRow(source)) {
      (source, columns)
    } else {
      withRowIfEmpty(source, columns, newAlias)
    }
    def variable(path: AssignedPath): VariableReference = path.root.asInstanceOf[VariableReference]
    val assigned = paths.zip(values)
    val variables = paths.map(variable).distinctBy(_.identifier)
    val newColumns: Seq[NamedExpression] = variables.map { v =>
      assigned.filter { case (path, _) => variable(path).identifier == v.identifier } match {
        case Seq((path, value)) if path.steps.isEmpty => value
        case parts =>
          // This reads the current value, so it can be folded, unlike the target itself.
          newAlias(assignPaths(v.copy(canFold = true), parts), v.identifier.name)
      }
    }
    (variables, Project(newColumns, nonEmptySource), newColumns.map(_.toAttribute))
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
    def extract(base: Expression, subscript: Expression): Expression =
      CurrentOrigin.withOrigin(target.origin) {
        ExtractValue(base, subscript, conf.resolver)
      }

    // How the user wrote each container: the target without the steps that follow.
    val containers = steps.scanRight(0)(_.sql.length + _).map(written.dropRight(_))
    steps.zip(containers).foldLeft(base) { case (base, (step, container)) =>
      val (subscript, text) = step match {
        case AssignmentNameStep(name) => (Literal(name), Literal(name).sql)
        case AssignmentSubscriptStep(child, text) => (child, text)
      }
      def invalidField: Throwable = QueryCompilationErrors.literalTypeUnsupportedForSourceTypeError(
        subscript.toString, base)

      (base.dataType, step, subscript) match {
        case (_: MapType | _: ArrayType, _, _) if withSchemaEvolution =>
          throw QueryCompilationErrors.unsupportedAssignmentTargetError(
            written, target.origin, withSchemaEvolution)
        case (MapType(_: StringType, _, _), _, _) | (_: MapType, _: AssignmentSubscriptStep, _) =>
          AssignedMapValue(base, subscript, text)
        // `arr.f` and `arr['f']` read the field `f` of all elements, and cannot be assigned.
        case (_: MapType, _, _) | (_: ArrayType, _: AssignmentNameStep, _) |
            (ArrayType(_: StructType, _), _, Literal(_, _: StringType)) =>
          // If there is no such field, this raises the error of reading it.
          extract(base, subscript)
          throw invalidField
        case (_: ArrayType, _, _) =>
          AssignedArrayElement(base, subscript, text, container)
        case _ =>
          // This raises the errors of reading the same part.
          (extract(base, subscript), base.dataType) match {
            case (field: GetStructField, _: StructType) => field
            // This includes the fields of other types that Spark stores like a struct.
            case _ =>
              throw QueryCompilationErrors.unsupportedAssignmentTargetError(
                written, target.origin, withSchemaEvolution)
          }
      }
    }
  }
}
