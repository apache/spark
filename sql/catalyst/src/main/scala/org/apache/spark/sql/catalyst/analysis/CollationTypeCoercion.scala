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

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.analysis.CollationStrength.{Default, Explicit, Implicit, Indeterminate}
import org.apache.spark.sql.catalyst.analysis.TypeCoercion.haveSameType
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.variant.VariantGet
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.TypeUtils.toSQLExpr
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.types.{
  ArrayType, DataType, IndeterminateStringType, MapType, NullType, SqlObjectType, StringHelper,
  StringType, StructField, StructLike, StructType
}
import org.apache.spark.sql.util.SchemaUtils

/**
 * Type coercion helper that matches against expressions in order to apply collation type coercion.
 */
object CollationTypeCoercion extends SQLConfHelper {

  private val COLLATION_CONTEXT_TAG = new TreeNodeTag[DataType]("collationContext")

  private def hasCollationContextTag(expr: Expression): Boolean = {
    expr.containsTag(COLLATION_CONTEXT_TAG)
  }

  /**
   * Removes the collation context cached on each node of `expr`, so that the next collation type
   * coercion finds the context of each node again.
   */
  private[analysis] def removeCollationContexts(expr: Expression): Unit = {
    expr.foreach(_.unsetTagValue(COLLATION_CONTEXT_TAG))
  }

  def apply(expression: Expression): Expression = expression match {
    case expr if shouldFailWithIndeterminateCollation(expr) =>
      expr.failAnalysis(
        errorClass = "INDETERMINATE_COLLATION_IN_EXPRESSION",
        messageParameters = Map("expr" -> toSQLExpr(expr)))

    case caseWhenExpr: CaseWhen if !haveSameType(caseWhenExpr.inputTypesForMerging) =>
      val outputStringType = findLeastCommonStringType(
        caseWhenExpr.branches.map(_._2) ++ caseWhenExpr.elseValue)
      outputStringType match {
        case Some(st) =>
          val newBranches = caseWhenExpr.branches.map { case (condition, value) =>
            (condition, changeType(value, st))
          }
          val newElseValue =
            caseWhenExpr.elseValue.map(e => changeType(e, st))
          CaseWhen(newBranches, newElseValue)

        case _ =>
          caseWhenExpr
      }

    case mapCreate: CreateMap if mapCreate.children.size % 2 == 0 =>
      // We only take in mapCreate if it has even number of children, as otherwise it should fail
      // with wrong number of arguments
      val newKeys = collateToSingleType(mapCreate, mapCreate.keys)
      val newValues = collateToSingleType(mapCreate, mapCreate.values)
      mapCreate.withNewChildren(newKeys.zip(newValues).flatMap(pair => Seq(pair._1, pair._2)))

    case namedStruct: CreateNamedStruct =>
      // since each child is separate we should not coerce them at all
      namedStruct

    case sqlObj: CreateSqlObject =>
      // since each child is separate we should not coerce them at all
      sqlObj

    case getMap @ GetMapValue(child, key) if getMap.keyType != key.dataType =>
      key match {
        case Literal(_, _: StringType) =>
          GetMapValue(child,
            Cast(key, getMap.keyType, timeZoneId = Some(conf.sessionLocalTimeZone)))
        case _ =>
          getMap
      }

    case otherExpr @ (_: In | _: InSubquery | _: CreateArray | _: ArrayJoin | _: Concat |
        _: Greatest | _: Least | _: Coalesce | _: ArrayContains | _: ArrayExcept | _: ConcatWs |
        _: Mask | _: StringReplace | _: StringTranslate | _: StringTrim | _: StringTrimLeft |
        _: StringTrimRight | _: ArrayAppend | _: ArrayIntersect | _: ArrayPosition |
        _: ArrayRemove | _: ArrayUnion | _: ArraysOverlap | _: Contains | _: EndsWith |
        _: EqualNullSafe | _: EqualTo | _: FindInSet | _: GreaterThan | _: GreaterThanOrEqual |
        _: LessThan | _: LessThanOrEqual | _: StartsWith | _: StringInstr | _: ToNumber |
        _: TryToNumber | _: StringToMap | _: Levenshtein  | _: StringSplitSQL | _: SplitPart |
        _: Lag | _: Lead | _: RegExpReplace | _: StringRPad | _: StringLPad | _: Overlay |
        _: Elt | _: SubstringIndex | _: StringLocate | _: If | _: StringInstrWithOccurrence) =>
      val newChildren = collateToSingleType(otherExpr, otherExpr.children)
      otherExpr.withNewChildren(newChildren)

    case other => other
  }

  /**
   * Returns true if the given data type contains a string, with or without collation context.
   */
  private def hasStringType(dt: DataType): Boolean = dt.existsRecursively {
    case _: StringType | _: StringTypeWithContext => true
    case _ => false
  }

  /**
   * Changes the data type of the expression to the given `newType`.
   *
   * Literal and Cast: wrap in a new Cast when the CHAR/VARCHAR constraint
   * changes so truncation, overflow, and padding stay on the original node.
   * Collation-only changes retarget with `copy(dataType)` and copy
   * `USER_SPECIFIED_CAST` (truncation), `FUNCTION_CAST`, which marks a type-name function cast
   * such as `string(f)` as user-written, and `FileCastCoercion.ORIGINAL_CHILD`, which names the
   * cast. Do not copy all tags: a stale
   * `COLLATION_CONTEXT_TAG` would reuse the pre-LCT collation. That keeps
   * a non-string Cast child non-string and therefore Default strength.
   */
  private def changeType(expr: Expression, newType: DataType): Expression = {
    mergeTypes(expr.dataType, newType) match {
      case Some(newDataType) if newDataType != expr.dataType =>
        assert(!newDataType.existsRecursively(_.isInstanceOf[StringTypeWithContext]))

        if (objectTypeChanged(expr.dataType, newDataType)) {
          expr match {
            case _: Literal =>
            case cast: Cast if cast.child.dataType == NullType =>
            case subquery: SubqueryExpression => return changeTypeInSubquery(subquery, newType)
            case _ =>
              return Cast.toCommonType(expr, newDataType, Some(conf.sessionLocalTimeZone))
          }
        }

        expr match {
          case lit: Literal if stringConstraintChanged(lit.dataType, newDataType) =>
            Cast(lit, newDataType, timeZoneId = Some(conf.sessionLocalTimeZone))
          case lit: Literal => lit.copy(dataType = newDataType)
          case cast: Cast if stringConstraintChanged(cast.dataType, newDataType) =>
            Cast(cast, newDataType, timeZoneId = Some(conf.sessionLocalTimeZone))
          case cast: Cast =>
            // copyUserCastTags keeps the user-written marks (and OBJECT case sensitivity);
            // FUNCTION_CAST and the file cast's original child are kept here.
            val retargeted = Cast.copyUserCastTags(cast, cast.copy(dataType = newDataType))
            if (cast.containsTag(Cast.FUNCTION_CAST)) {
              retargeted.setTagValue(Cast.FUNCTION_CAST, ())
            }
            cast.getTagValue(FileCastCoercion.ORIGINAL_CHILD).foreach {
              retargeted.setTagValue(FileCastCoercion.ORIGINAL_CHILD, _)
            }
            retargeted
          case subquery: SubqueryExpression =>
            changeTypeInSubquery(subquery, newType)

          case _ => Cast(expr, newDataType, timeZoneId = Some(conf.sessionLocalTimeZone))
        }

      case _ =>
        expr
    }
  }

  /**
   * True when `from` and `to` differ inside an OBJECT type at any depth of nesting. A cast without
   * a tag does not convert between such types, so collation coercion wraps an operand whose type
   * changes, a user CAST included, in a cast from [[Cast.toCommonType]]. A literal and a cast of
   * NULL change their type as for other types, and a subquery has its output changed.
   */
  private def objectTypeChanged(from: DataType, to: DataType): Boolean = (from, to) match {
    case (f: SqlObjectType, t: SqlObjectType) => f != t
    case (ArrayType(fe, _), ArrayType(te, _)) => objectTypeChanged(fe, te)
    case (MapType(fk, fv, _), MapType(tk, tv, _)) =>
      objectTypeChanged(fk, tk) || objectTypeChanged(fv, tv)
    case (StructType(ff), StructType(tf)) if ff.length == tf.length =>
      ff.zip(tf).exists { case (l, r) => objectTypeChanged(l.dataType, r.dataType) }
    case _ => false
  }

  /**
   * True when CHAR/VARCHAR length (or nested length) differs between `from` and `to`.
   * Collation-only differences are not a constraint change.
   */
  private def stringConstraintChanged(from: DataType, to: DataType): Boolean = {
    (from, to) match {
      case (f: StringType, t: StringType) => f.constraint != t.constraint
      case (ArrayType(fe, _), ArrayType(te, _)) => stringConstraintChanged(fe, te)
      case (MapType(fk, fv, _), MapType(tk, tv, _)) =>
        stringConstraintChanged(fk, tk) || stringConstraintChanged(fv, tv)
      case (fs: StructType, ts: StructType) if fs.length == ts.length =>
        fs.fields.indices.exists { i =>
          stringConstraintChanged(fs.fields(i).dataType, ts.fields(i).dataType)
        }
      case _ => false
    }
  }

  /**
   * Changes the data type of the expression in the subquery to the given `newType`.
   * Currently only supports subqueries with [[Project]] and [[Aggregate]] plan.
   */
  private def changeTypeInSubquery(
      subqueryExpression: SubqueryExpression,
      newType: DataType): SubqueryExpression = {

    def transformNamedExpressions(ex: NamedExpression): NamedExpression = {
      changeType(ex, newType) match {
        case named: NamedExpression => named
        case other => Alias(other, ex.name)()
      }
    }

    val newPlan = subqueryExpression.plan match {
      case project: Project =>
        val newProjectList = project.projectList.map(transformNamedExpressions)
        project.copy(projectList = newProjectList)

      case agg: Aggregate =>
        val newAggregateExpressions = agg.aggregateExpressions.map(transformNamedExpressions)
        agg.copy(aggregateExpressions = newAggregateExpressions)

      case other => other
    }

    subqueryExpression.withNewPlan(newPlan)
  }

  /**
   * If possible, returns the new data type from `inType` by applying
   * the collation of `castType`.
   */
  private def mergeTypes(inType: DataType, castType: DataType): Option[DataType] = {
    val outType = mergeStructurally(inType, castType) {
      case (_: StringType, right: StringTypeWithContext) =>
        right.stringType
    }

    outType
  }

  /**
   * Merges two data types structurally according to the given base case. `allowNonString` enables
   * the fallback, and `keepNonString` limits it to fields and map components. Arrays inherit their
   * enclosing position, so a root array does not independently enable the fallback.
   */
  private def mergeStructurally(
      leftType: DataType,
      rightType: DataType,
      allowNonString: Boolean = true,
      keepNonString: Boolean = false)
      (baseCase: PartialFunction[(DataType, DataType), DataType]): Option[DataType] = {
    (leftType, rightType) match {
      case _ if baseCase.isDefinedAt((leftType, rightType)) =>
        Option(baseCase(leftType, rightType))

      case _ if leftType == rightType =>
        Some(leftType)

      case (ArrayType(leftElemType, nullable), ArrayType(rightElemType, _)) =>
        mergeStructurally(leftElemType, rightElemType, allowNonString, keepNonString)(baseCase)
          .map(ArrayType(_, nullable))

      case (MapType(leftKey, leftValue, nullable), MapType(rightKey, rightValue, _)) =>
        for {
          newKeyType <-
            mergeStructurally(leftKey, rightKey, allowNonString, allowNonString)(baseCase)
          newValueType <-
            mergeStructurally(leftValue, rightValue, allowNonString, allowNonString)(baseCase)
        } yield MapType(newKeyType, newValueType, nullable)

      case (ArrayType(elementType, nullable), right) =>
        mergeStructurally(elementType, right, allowNonString, keepNonString)(baseCase)
          .map(ArrayType(_, nullable))

      case (left, ArrayType(elementType, _)) =>
        mergeStructurally(left, elementType, allowNonString, keepNonString)(baseCase)

      case (StructType(leftFields), StructType(rightFields)) =>
        mergeStructFields(leftFields, rightFields, allowNonString)(baseCase).map(StructType(_))

      case (SqlObjectType(leftFields), SqlObjectType(rightFields)) =>
        mergeStructFields(leftFields, rightFields, allowNonString)(baseCase).map(SqlObjectType(_))

      // Collation coercion only resolves string types. Keep non-string field, key and value types
      // as they are and leave their type coercion to the rules for the containing expression.
      // TODO: Merge field, key or value pairs in which only one side holds a string, such as STRING
      // against INT or NULL. Until then, operands with such a pair get no common collation and are
      // left as they are to the type coercion of the containing expression.
      case _ if keepNonString && !hasStringType(leftType) && !hasStringType(rightType) =>
        Some(leftType)
      case _ => None
    }
  }

  private def mergeStructFields(
      leftFields: Array[StructField],
      rightFields: Array[StructField],
      allowNonString: Boolean)(
      baseCase: PartialFunction[(DataType, DataType), DataType]): Option[Array[StructField]] = {
    if (leftFields.length != rightFields.length) {
      return None
    }
    val newFields = leftFields.zip(rightFields).map {
      case (leftField, rightField) =>
        val newType = mergeStructurally(
          leftField.dataType, rightField.dataType, allowNonString, allowNonString)(baseCase)
        if (newType.isEmpty) {
          return None
        }
        leftField.copy(dataType = newType.get)
    }
    Some(newFields)
  }

  /**
   * Collates input expressions to a single collation.
   */
  def collateToSingleType(expression: Expression, children: Seq[Expression]): Seq[Expression] = {
    val stringExpressions = children.filter(e => hasStringType(e.dataType))
    val lctOpt = findLeastCommonStringType(stringExpressions)

    lctOpt match {
      case Some(lct) =>
        checkIndeterminateCollation(expression, lct)

        children.map {
          case e if hasStringType(e.dataType) =>
            changeType(e, lct)

          case e => e
        }
      case _ =>
        children
    }
  }

  /**
   * Tries to find the least common StringType among the given expressions.
   */
  private def findLeastCommonStringType(expressions: Seq[Expression]): Option[DataType] = {
    if (!expressions.exists(e => SchemaUtils.hasNonUTF8BinaryCollation(e.dataType))) {
      // if there are no collated types we don't need to do anything
      return None
    }

    def findWinner(allowNonString: Boolean): Option[DataType] = {
      expressions.foldLeft(findCollationContext(expressions.head)) {
        case (Some(left), right) =>
          findCollationContext(right).flatMap(mergeWinner(left, _, allowNonString))
        case (None, _) => None
      }
    }

    findWinner(allowNonString = false).orElse {
      findWinner(allowNonString = true).filter { target =>
        // If no collation would change, let ordinary type coercion widen with one cast.
        !expressions.forall(expr => sameCollations(expr.dataType, target))
      }
    }
  }

  /** Checks the string positions that mergeTypes would retarget, without rebuilding the type. */
  private def sameCollations(
      left: DataType,
      right: DataType,
      keepNonString: Boolean = false): Boolean = (left, right) match {
    case (l: StringType, r: StringTypeWithContext) => l.collationId == r.stringType.collationId
    case _ if left == right => true
    case (ArrayType(l, _), ArrayType(r, _)) => sameCollations(l, r, keepNonString)
    case (MapType(lk, lv, _), MapType(rk, rv, _)) =>
      sameCollations(lk, rk, true) && sameCollations(lv, rv, true)
    case (ArrayType(l, _), r) => sameCollations(l, r, keepNonString)
    case (l, ArrayType(r, _)) => sameCollations(l, r, keepNonString)
    case (StructType(l), StructType(r)) => sameFieldCollations(l, r)
    case (SqlObjectType(l), SqlObjectType(r)) => sameFieldCollations(l, r)
    case _ => keepNonString && !hasStringType(left) && !hasStringType(right)
  }

  private def sameFieldCollations(left: Array[StructField], right: Array[StructField]): Boolean = {
    if (left.length != right.length) return false
    var i = 0
    while (i < left.length) {
      if (!sameCollations(left(i).dataType, right(i).dataType, true)) return false
      i += 1
    }
    true
  }

  /**
   * Tries to find the data type with the collation context for the given expression.
   * If found, it will also set the [[COLLATION_CONTEXT_TAG]] on the expression,
   * so that the context can be reused later.
   */
  private def findCollationContext(expr: Expression): Option[DataType] = {
    val contextOpt = expr match {

      case _ if collationStrengthBaseCases.isDefinedAt(expr) =>
        collationStrengthBaseCases(expr)

      case getStruct: GetStructField =>
        val childContext = findCollationContext(getStruct.child)
        childContext match {
          case Some(StructLike(fields)) =>
            Some(fields(getStruct.ordinal).dataType)
          case _ => None
        }

      case getMapValue: GetMapValue =>
        findCollationContext(getMapValue.child) match {
          case Some(MapType(_, valueType, _)) =>
            mergeWinner(getMapValue.dataType, valueType)
          case _ =>
            None
        }

      case elementAt: ElementAt =>
        findCollationContext(elementAt.left) match {
          case Some(MapType(_, valueType, _)) =>
            mergeWinner(elementAt.dataType, valueType)
          case Some(ArrayType(elementType, _)) =>
            mergeWinner(elementAt.dataType, elementType)
          case _ =>
            None
        }

      case struct: CreateNamedStruct =>
        val childrenContexts = struct.valExprs.map(findCollationContext)
        if (childrenContexts.isEmpty) {
          return None
        }
        val newFields = struct.dataType.fields.zip(childrenContexts).map {
          case (field, Some(context)) =>
            field.copy(dataType = context)
          case (field, None) => field
        }
        Some(StructType(newFields))

      case sqlObj: CreateSqlObject =>
        val valExprs = sqlObj.children.grouped(2).collect { case Seq(_, v) => v }.toSeq
        val childrenContexts = valExprs.map(findCollationContext)
        if (childrenContexts.isEmpty) {
          return None
        }
        val newFields = sqlObj.dataType.fields.zip(childrenContexts).map {
          case (field, Some(context)) =>
            field.copy(dataType = context)
          case (field, None) => field
        }
        Some(SqlObjectType(newFields))

      case map: CreateMap =>
        val keyContexts = map.keys.flatMap(findCollationContext)
        val valueContexts = map.values.flatMap(findCollationContext)
        if (keyContexts.length + valueContexts.length != map.children.length) {
          return None
        }

        val keyContextWinner = mergeWinners(map.dataType.keyType, keyContexts)
        val valueContextWinner = mergeWinners(map.dataType.valueType, valueContexts)
        if (keyContextWinner.isEmpty || valueContextWinner.isEmpty) {
          return None
        }
        Some(MapType(keyContextWinner.get, valueContextWinner.get))

      case _ =>
        val childContexts = expr.children.flatMap(findCollationContext)
        mergeWinners(expr.dataType, childContexts)
    }

    contextOpt.foreach(expr.setTagValue(COLLATION_CONTEXT_TAG, _))
    contextOpt
  }

  /**
   * Base cases for determining the strength of the collation.
   */
  private def collationStrengthBaseCases: PartialFunction[Expression, Option[DataType]] = {
    case expr if hasCollationContextTag(expr) =>
      Some(expr.getTagValue(COLLATION_CONTEXT_TAG).get)

    // WindowSpecDefinition and WindowFrame store metadata information so we don't need
    // to check them. `partitionSpec` will be iterated separately.
    case _: WindowSpecDefinition | _: WindowFrame =>
      None

    // if `expr` doesn't have a string in its dataType then it doesn't
    // have the collation context either
    case expr if !expr.dataType.existsRecursively(_.isInstanceOf[StringType]) =>
      None

    case collate: Collate =>
      Some(addContextToStringType(collate.dataType, Explicit))

    case cast: Cast =>
      val userCast = cast.containsTag(Cast.USER_SPECIFIED_CAST) ||
        cast.containsTag(Cast.RECOLORED_USER_CAST) || cast.containsTag(Cast.FUNCTION_CAST)
      val castStrength = if (hasStringType(cast.child.dataType)) Implicit else Default
      val preservedContext = if (!userCast) {
        // Preserve the strength of each unchanged string, even if another field changed.
        findCollationContext(cast.child).map { childContext =>
          castCollationContext(cast.dataType, cast.child.dataType, childContext, castStrength)
        }
      } else {
        None
      }
      preservedContext.orElse(Some(addContextToStringType(cast.dataType, castStrength)))

    // An explicitly collated target or RETURNING type (even UTF8_BINARY), not the arguments,
    // decides the collation, like a column of that type.
    case e @ (_: VariantGet | _: JsonValue | _: JsonQuery | _: JsonArray | _: JsonObjectExpr)
        if DataTypeUtils.hasNonDefaultStringCharOrVarcharType(e.dataType) =>
      Some(addContextToStringType(e.dataType, Implicit))

    case expr @ (_: NamedExpression | _: SubqueryExpression | _: VariableReference) =>
      Some(addContextToStringType(expr.dataType, Implicit))

    case f: SQLFunctionExpression =>
      Some(addContextToStringType(f.dataType, Implicit))

    case lit: Literal =>
      Some(addContextToStringType(lit.dataType, Default))

    // if it does have a string type but none of its children do
    // then the collation context strength is default
    case expr if !expr.children.exists(_.dataType.existsRecursively(_.isInstanceOf[StringType])) =>
      Some(addContextToStringType(expr.dataType, Default))
  }

  /** Retains child strength at unchanged string positions in an analyzer-added cast. */
  private def castCollationContext(
      target: DataType,
      source: DataType,
      context: DataType,
      strength: CollationStrength): DataType = (target, source, context) match {
    case (t: StringType, s: StringType, c: StringTypeWithContext) if t == s => c
    case (ArrayType(t, nullable), ArrayType(s, _), ArrayType(c, _)) =>
      ArrayType(castCollationContext(t, s, c, strength), nullable)
    case (MapType(tk, tv, nullable), MapType(sk, sv, _), MapType(ck, cv, _)) =>
      MapType(castCollationContext(tk, sk, ck, strength),
        castCollationContext(tv, sv, cv, strength), nullable)
    case (StructType(tf), StructType(sf), StructType(cf))
        if tf.length == sf.length && tf.length == cf.length =>
      StructType(castFieldContexts(tf, sf, cf, strength))
    case (SqlObjectType(tf), SqlObjectType(sf), SqlObjectType(cf))
        if tf.length == sf.length && tf.length == cf.length =>
      SqlObjectType(castFieldContexts(tf, sf, cf, strength))
    case _ => addContextToStringType(target, strength)
  }

  private def castFieldContexts(
      target: Array[StructField],
      source: Array[StructField],
      context: Array[StructField],
      strength: CollationStrength): Array[StructField] = {
    target.indices.map { i =>
      target(i).copy(dataType = castCollationContext(
        target(i).dataType, source(i).dataType, context(i).dataType, strength))
    }.toArray
  }

  /**
   * Adds collation context to the given string type so we can know its strength.
   */
  private def addContextToStringType(dt: DataType, strength: CollationStrength): DataType = {
    dt.transformRecursively {
      case st: StringType => StringTypeWithContext(st, strength)
    }
  }

  /**
   * Merges multiple data types structurally according to strength of the collations into the
   * data type of the `start`.
   *
   * If any of the data types cannot be merged, it returns None.
   */
  private def mergeWinners(start: DataType, rest: Seq[DataType]): Option[DataType] = {
    rest.foldLeft(Option(start)) {
      case (Some(acc), childContext) =>
        mergeWinner(acc, childContext)
      case (None, _) =>
        None
    }
  }

  /**
   * Merges two data types structurally according to strength of the collations.
   */
  private def mergeWinner(
      left: DataType,
      right: DataType,
      allowNonString: Boolean = true): Option[DataType] = {
    mergeStructurally(left, right, allowNonString) {
      case (left: StringTypeWithContext, right: StringTypeWithContext) =>
        getWinningStringType(left, right)

      case (_: StringType, right: StringTypeWithContext) =>
        right
    }
  }

  /**
   * Resolves collation strength independently of CHAR/VARCHAR length.
   *
   * Runs whenever first-class CHAR/VARCHAR are enabled (`standardSemantics` or
   * `preserveCharVarcharTypeInfo`).
   *
   * Same collation: string-family LCT `max(n, m)` with the stronger strength.
   * Different collations, equal strength: mismatch (error if Explicit, else
   * indeterminate). Different collations, unequal strength: the stronger
   * operand wins in full, including its length.
   */
  private def getWinningStringType(
      left: StringTypeWithContext,
      right: StringTypeWithContext): StringTypeWithContext = {
    def handleMismatch(): StringTypeWithContext = {
      if (left.strength == Explicit) {
        throw QueryCompilationErrors.explicitCollationMismatchError(
          Seq(left.stringType, right.stringType))
      } else {
        StringTypeWithContext(IndeterminateStringType, Indeterminate)
      }
    }

    val winner =
      if (left.strength.priority <= right.strength.priority) left else right

    StringHelper.tightestCommonString(left.stringType, right.stringType) match {
      case Some(lct) => StringTypeWithContext(lct, winner.strength)
      case None if left.strength.priority == right.strength.priority => handleMismatch()
      case None => winner
    }
  }

  /**
   * Throws an analysis exception if the new data type has indeterminate collation,
   * and the expression is not allowed to have inputs with indeterminate collations.
   */
  private def checkIndeterminateCollation(expression: Expression, newDataType: DataType): Unit = {
    if (shouldFailWithIndeterminateCollation(expression, newDataType)) {
      expression.failAnalysis(
        errorClass = "INDETERMINATE_COLLATION_IN_EXPRESSION",
        messageParameters = Map("expr" -> toSQLExpr(expression)))
    }
  }

  /**
   * Returns whether the given expression has indeterminate collation in case it isn't allowed
   * to have inputs with indeterminate collations, and thus should fail.
   */
  private def shouldFailWithIndeterminateCollation(expression: Expression): Boolean = {
    def getDataTypeSafe(e: Expression): DataType = try {
      e.dataType
    } catch {
      case _: Throwable => NullType
    }

    // Most expressions can contain indeterminate collation, so check the expression before
    // typing its children. Some children have no data type and throw an internal error when
    // asked for one, such as the WithField, DropField and UpdateNestedField operations of an
    // UpdateFields.
    !canContainIndeterminateCollation(expression) &&
      expression.children.exists(child => hasIndeterminateCollation(getDataTypeSafe(child)))
  }

  /**
   * Returns whether the given expression should fail with indeterminate collation if it is cast
   * to the given data type.
   */
  private def shouldFailWithIndeterminateCollation(
      expression: Expression,
      dataType: DataType): Boolean = {
    !canContainIndeterminateCollation(expression) && hasIndeterminateCollation(dataType)
  }

  /**
   * Returns whether the given data type has indeterminate collation.
   */
  private def hasIndeterminateCollation(dataType: DataType): Boolean = {
    dataType.existsRecursively {
      case IndeterminateStringType | StringTypeWithContext(_, Indeterminate) => true
      case _ => false
    }
  }

  /**
   * Returns whether the given expression can contain indeterminate collation.
   */
  private def canContainIndeterminateCollation(expr: Expression): Boolean = expr match {
    // This is not an exhaustive list, and it's fine to miss some expressions. The only difference
    // is that those will fail at runtime once we try to fetch the collator/comparison fn.
    case _: BinaryComparison | _: StringPredicate | _: Upper | _: Lower | _: InitCap |
         _: FindInSet | _: StringInstr | _: StringReplace | _: StringLocate | _: SubstringIndex |
         _: StringTrim | _: StringTrimLeft | _: StringTrimRight | _: StringTranslate |
         _: StringSplitSQL | _: In | _: InSubquery | _: StringInstrWithOccurrence => false
    case _ => true
  }

  /**
   * Pre-tags [[CommonExpressionRef]]s in [[With]] expressions with the collation context of their
   * definitions. This must be called before the bottom-up expression transformation, because that
   * transformation processes inner expressions (like [[EqualTo]]) before reaching the [[With]]
   * node. Without the enclosing [[With]], we have no context for what the refs point to, so we
   * cannot correctly determine their collation strength.
   */
  private[analysis] def preTagCommonExpressionRefs(plan: LogicalPlan): LogicalPlan = {
    plan.resolveExpressionsDown {
      case withExpression: With =>
        preTagCommonExpressionRefs(withExpression)
        withExpression
    }
  }

  /**
   * Pre-tags the [[CommonExpressionRef]]s of a single [[With]] expression with the collation
   * context of their definitions. The single-pass resolver calls this before resolving the
   * [[With]] child, for the same reason [[preTagCommonExpressionRefs]] runs before the bottom-up
   * transformation in the fixed-point Analyzer.
   */
  private[analysis] def preTagCommonExpressionRefs(withExpression: With): Unit = {
    withExpression.child.foreach {
      case ref: CommonExpressionRef =>
        withExpression.defs.find(d => d.id == ref.id && d.child.resolved)
          .foreach { definition =>
            findCollationContext(definition.child).foreach { context =>
              ref.setTagValue(COLLATION_CONTEXT_TAG, context)
            }
          }
      case _ =>
    }
  }
}

/**
 * Represents the strength of collation used for determining precedence in collation resolution.
 */
private sealed trait CollationStrength {
  val priority: Int
}

  private object CollationStrength {
  case object Explicit extends CollationStrength {
    override val priority: Int = 0
  }
  case object Indeterminate extends CollationStrength {
    override val priority: Int = 1
  }
  case object Implicit extends CollationStrength {
    override val priority: Int = 2
  }
  case object Default extends CollationStrength {
    override val priority: Int = 3
  }
}

/**
 * Encapsulates the context for collation, including data type and strength.
 *
 * @param stringType StringType.
 * @param strength The strength level of the collation, which determines its precedence.
 */
private case class StringTypeWithContext(stringType: StringType, strength: CollationStrength)
  extends DataType {

  override def defaultSize: Int = stringType.defaultSize

  override private[spark] def asNullable: DataType = this
}
