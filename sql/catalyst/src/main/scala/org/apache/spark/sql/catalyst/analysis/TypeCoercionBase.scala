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

import scala.annotation.tailrec
import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  CaseWhen,
  Cast,
  Concat,
  Elt,
  Expression,
  MapZipWith,
  Stack,
  WindowSpecDefinition
}
import org.apache.spark.sql.catalyst.plans.logical.{
  AddColumns,
  AlterColumns,
  Call,
  CreateTable,
  Except,
  Intersect,
  LogicalPlan,
  Project,
  ReplaceTable,
  SetOperation,
  SetOperationLike,
  Union,
  UnionBase,
  UnionLoop,
  Unpivot
}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.CurrentOrigin.withOrigin
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, ResolveDefaultColumns}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.MultipartIdentifierHelper
import org.apache.spark.sql.connector.catalog.procedures.ProcedureParameter
import org.apache.spark.sql.errors.DataTypeErrors.cannotMergeIncompatibleDataTypesError
import org.apache.spark.sql.types.{DataType, Metadata, NullType, StringHelper, StringType, StructType}

abstract class TypeCoercionBase extends TypeCoercionHelper {

  /**
   * Type coercion rule that combines multiple type coercion rules and applies them in a single tree
   * traversal.
   */
  class CombinedTypeCoercionRule(rules: Seq[TypeCoercionRule]) extends TypeCoercionRule {
    override def transform: PartialFunction[Expression, Expression] = {
      val transforms = rules.map(_.transform)
      Function.unlift { e: Expression =>
        val result = transforms.foldLeft(e) {
          case (current, transform) => transform.applyOrElse(current, identity[Expression])
        }
        if (result ne e) {
          Some(result)
        } else {
          None
        }
      }
    }
  }

  /**
   * A type coercion rule that implicitly casts procedure arguments to expected types.
   */
  object ProcedureArgumentCoercion extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = plan resolveOperators {
      case c @ Call(procedure: BoundProcedureReference, args, _, _) if c.resolved =>
        val sqlProcedure = procedure.isInstanceOf[ResolvedBoundSQLProcedure]
        val coercedArgs = args.zip(procedure.parameters).map { case (arg, param) =>
          if (sqlProcedure && param.mode() == ProcedureParameter.Mode.OUT) {
            // The argument of an OUT parameter is a variable that is written, not an input.
            arg
          } else {
            implicitCast(arg, param.dataType()).orElse {
              if (sqlProcedure) adoptParameterCollation(arg, param.dataType()) else None
            }.getOrElse(arg)
          }
        }
        c.copy(args = coercedArgs)
    }

    // The parameter of a SQL procedure has one declared string type, and the body sees that type
    // whatever the collation of the caller or of the argument, even an explicit one, as for the
    // arguments of a SQL function. An argument that is not a string is left to implicitCast.
    private def adoptParameterCollation(arg: Expression, expected: DataType): Option[Expression] = {
      (arg.dataType, expected) match {
        case (_: StringType, st: StringType) if st.getClass == classOf[StringType] =>
          // A default string type is made explicit, otherwise the default collation of the
          // statement that calls the procedure would give the cast its own collation.
          Some(Cast(arg, DataTypeUtils.replaceNonCollatedTypesWithExplicitUTF8Binary(st)))
        case (_: StringType, st: StringType) if !StringHelper.isPlainString(st) =>
          // A CHAR or VARCHAR parameter keeps its declared length and padding: the argument takes
          // the collation of the parameter and is checked like a value written to a column.
          val checked = CharVarcharUtils.stringLengthCheck(
            Cast(arg, StringHelper.plainStringType(st)), st)
          Some(if (checked.dataType == st) checked else Cast(checked, st))
        case _ => None
      }
    }
  }

  /**
   * A type coercion rule that implicitly casts default value expression in DDL statements
   * to expected types.
   */
  object DefaultValueExpressionCoercion extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = plan resolveOperators {
      case createTable @ CreateTable(_, cols, _, _, _, _, _) if createTable.resolved &&
        cols.exists(_.defaultValue.isDefined) =>
        val newCols = cols.map { c =>
          c.copy(defaultValue = c.defaultValue.map(d =>
            d.copy(child = ResolveDefaultColumns.coerceDefaultValue(
              d.child,
              c.dataType,
              "CREATE TABLE",
              c.name,
              d.originalSQL))))
        }
        createTable.copy(columns = newCols)

      case replaceTable @ ReplaceTable(_, cols, _, _, _, _, _) if replaceTable.resolved &&
        cols.exists(_.defaultValue.isDefined) =>
        val newCols = cols.map { c =>
          c.copy(defaultValue = c.defaultValue.map(d =>
            d.copy(child = ResolveDefaultColumns.coerceDefaultValue(
              d.child,
              c.dataType,
              "REPLACE TABLE",
              c.name,
              d.originalSQL))))
        }
        replaceTable.copy(columns = newCols)

      case addColumns @ AddColumns(_, cols) if addColumns.resolved &&
        cols.exists(_.default.isDefined) =>
        val newCols = cols.map { c =>
          c.copy(default = c.default.map(d =>
            d.copy(child = ResolveDefaultColumns.coerceDefaultValue(
              d.child,
              c.dataType,
              "ALTER TABLE ADD COLUMNS",
              c.colName,
              d.originalSQL))))
        }
        addColumns.copy(columnsToAdd = newCols)

      case alterColumns @ AlterColumns(_, specs, _) if alterColumns.resolved &&
        specs.exists(_.newDefaultExpression.isDefined) =>
        val newSpecs = specs.map { c =>
          val dataType = c.column.asInstanceOf[ResolvedFieldName].field.dataType
          c.copy(newDefaultExpression = c.newDefaultExpression.map(d =>
            d.copy(child = ResolveDefaultColumns.coerceDefaultValue(
              d.child,
              dataType,
              "ALTER TABLE ALTER COLUMN",
              c.column.name.quoted,
              d.originalSQL))))
        }
        alterColumns.copy(specs = newSpecs)
    }
  }

  /**
   * Widens the data types of the [[Unpivot]] values.
   */
  object UnpivotCoercion extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = plan resolveOperators {
      case up: Unpivot if up.canBeCoercioned && !up.valuesTypeCoercioned => UnpivotTypeCoercion(up)
    }
  }

  /**
   * Widens the data types of the children of Union/Except/Intersect.
   * 1. When ANSI mode is off:
   *  Loosely based on rules from "Hadoop: The Definitive Guide" 2nd edition, by Tom White
   *
   *  The implicit conversion rules can be summarized as follows:
   *     - Any integral numeric type can be implicitly converted to a wider type.
   *     - All the integral numeric types, FLOAT, and (perhaps surprisingly) STRING can be
   *       implicitly converted to DOUBLE.
   *     - TINYINT, SMALLINT, and INT can all be converted to FLOAT.
   *     - BOOLEAN types cannot be converted to any other type.
   *     - Any integral numeric type can be implicitly converted to decimal type.
   *     - two different decimal types will be converted into a wider decimal type for both of them.
   *     - decimal type will be converted into double if there float or double together with it.
   *
   *  All types when UNION-ed with strings will be promoted to
   *  strings. Other string conversions are handled by PromoteStrings.
   *
   *  Widening types might result in loss of precision in the following cases:
   *   - IntegerType to FloatType
   *   - LongType to FloatType
   *   - LongType to DoubleType
   *   - DecimalType to Double
   *
   * 2. When ANSI mode is on:
   *  The implicit conversion is determined by the closest common data type from the precedent
   *  lists from left and right child. See the comments of Object `AnsiTypeCoercion` for details.
   */
  object WidenSetOperationTypes extends Rule[LogicalPlan] {

    override def apply(plan: LogicalPlan): LogicalPlan = {
      plan resolveOperatorsUpWithNewOutput {
        case s @ Except(left, right, isAll)
            if s.childrenResolved &&
            left.output.length == right.output.length && needsCoercion(s) =>
          val newChildren: Seq[LogicalPlan] = withOrigin(s.origin) {
            buildNewChildrenWithWiderTypes(s)
          }
          if (newChildren.isEmpty) {
            s -> Nil
          } else {
            assert(newChildren.length == 2)
            // If a column is twice in the output, only one of the new columns can replace it.
            val attrMapping = left.output.zip(newChildren.head.output).distinctBy(_._1.exprId)
            Except(newChildren.head, newChildren.last, isAll) -> attrMapping
          }

        case s @ Intersect(left, right, isAll)
            if s.childrenResolved &&
            left.output.length == right.output.length && needsCoercion(s) =>
          val newChildren: Seq[LogicalPlan] = withOrigin(s.origin) {
            buildNewChildrenWithWiderTypes(s)
          }
          if (newChildren.isEmpty) {
            s -> Nil
          } else {
            assert(newChildren.length == 2)
            // If a column is twice in the output, only one of the new columns can replace it.
            val attrMapping = left.output.zip(newChildren.head.output).distinctBy(_._1.exprId)
            Intersect(newChildren.head, newChildren.last, isAll) -> attrMapping
          }

        case s: Union
            if s.childrenResolved && !s.byName &&
            s.children.forall(_.output.length == s.children.head.output.length) &&
            needsCoercion(s) =>
          val newChildren: Seq[LogicalPlan] = withOrigin(s.origin) {
            buildNewChildrenWithWiderTypes(s, isUnion = true)
          }
          if (newChildren.isEmpty) {
            s -> Nil
          } else {
            val attrMapping = s.children.head.output.zip(newChildren.head.output)
            s.copy(children = newChildren) -> attrMapping
          }

        case s: UnionLoop
            if s.childrenResolved && s.anchor.output.length == s.recursion.output.length
              && needsCoercion(s) =>
          // If the anchor data type is wider than the recursion data type, we cast the recursion
          // type to match the anchor type.
          // On the other hand, we cannot cast the anchor type into a wider recursion type, as at
          // this point the UnionLoopRefs inside the recursion are already resolved with the
          // narrower anchor type. Only the anchor's columns that contain an OBJECT can become
          // nullable, in all their nested values, as they are nullable in the UnionLoopRefs.
          val columns = s.anchor.output.zip(s.recursion.output).zip(columnsToCoerce(s))
          val targetTypes = columns.map {
            case ((anchor, attr), true) =>
              val widerType = if (hasObject(anchor.dataType)) {
                findWiderUnionColumnType(anchor.dataType, attr.dataType)
              } else {
                // The common type takes the field names of the first type.
                findWiderTypeForTwo(attr.dataType, anchor.dataType)
              }
              if (!widerType.exists(isRecursiveCteType(_, anchor.dataType))) {
                throw cannotMergeIncompatibleDataTypesError(anchor.dataType, attr.dataType)
              }
              widerType
            case _ => None
          }
          s.copy(
            anchor = widenTypes(s.anchor, targetTypes, isUnion = true),
            recursion = widenTypes(s.recursion, targetTypes, isUnion = true)) -> Nil
      }
    }

    private def needsCoercion(plan: SetOperationLike): Boolean =
      !plan.resolved || (plan.hasObjectColumn && columnsToCoerce(plan).contains(true))

    /**
     * For each column, whether it is cast to the common type of the children. If the types of all
     * columns are compatible, columns that need no cast stay as they are when an OBJECT needs one.
     */
    private def columnsToCoerce(plan: LogicalPlan): Seq[Boolean] = {
      val columns = plan.children.map(_.output.map(_.dataType)).transpose
      val casts = columns.map { types =>
        hasObject(types.head) && types.tail.exists(Union.needsNullabilityCast(types.head, _))
      }
      // An operator with duplicate columns is not resolved, but can have compatible types.
      def areTypesCompatible(left: DataType, right: DataType): Boolean = plan match {
        case _: UnionBase => Union.areTypesCompatible(left, right)
        case _ => SetOperation.areTypesCompatible(left, right)
      }
      if (casts.contains(true) &&
          columns.forall(types => types.tail.forall(areTypesCompatible(types.head, _)))) {
        casts
      } else {
        casts.map(_ => !plan.resolved)
      }
    }

    /**
     * Like `findWiderTypeForTwo`, but for a UNION, which also accepts STRUCTs with different field
     * names if `left` contains an OBJECT and nothing but nullability has to be widened. It uses the
     * names of the first one.
     */
    private[analysis] def findWiderUnionColumnType(
        left: DataType,
        right: DataType): Option[DataType] = {
      findWiderTypeForTwo(left, right).orElse {
        Option.when(hasObject(left) && Union.areTypesCompatible(left, right)) {
          StructType.unionLikeMerge(left, right)
        }
      }
    }

    /**
     * Whether a column of a recursive CTE can have the type `widerType`. This is only the type of
     * the anchor, except that every nested value of a column that contains an OBJECT can become
     * nullable.
     */
    private[analysis] def isRecursiveCteType(widerType: DataType, anchorType: DataType): Boolean =
      widerType == anchorType ||
        (hasObject(anchorType) && Union.areTypesCompatible(widerType, anchorType))

    /**
     * The metadata to keep on the cast of a column. A cast of a column with an OBJECT that changes
     * only what `Union.areTypesCompatible` ignores, which is nullability, the names of STRUCT
     * fields and the metadata of fields, keeps all metadata. Any other cast, such as the one of a
     * STRUCT column that differs only in nullability when another column needs a wider type, keeps
     * what `Union.coercionCastMetadata` returns for a UNION or the union of a recursive CTE, and
     * no metadata for INTERSECT and EXCEPT.
     */
    private[analysis] def castMetadata(
        column: Attribute,
        dataType: DataType,
        isUnion: Boolean): Option[Metadata] = {
      if (hasObject(dataType) && Union.areTypesCompatible(column.dataType, dataType)) {
        Some(column.metadata)
      } else if (isUnion) {
        Union.coercionCastMetadata(column, dataType)
      } else {
        None
      }
    }

    /** Build new children with the widest types for each attribute among all the children */
    private def buildNewChildrenWithWiderTypes(
        plan: LogicalPlan,
        isUnion: Boolean = false): Seq[LogicalPlan] = {
      val children = plan.children
      require(children.forall(_.output.length == children.head.output.length))

      // Get a sequence of data types, each of which is the widest type of this specific attribute
      // in all the children
      val targetTypes: Seq[Option[DataType]] =
        getWidestTypes(children, attrIndex = 0, mutable.Queue[Option[DataType]](), isUnion)
          .zip(columnsToCoerce(plan)).map { case (dt, coerce) => dt.filter(_ => coerce) }

      if (targetTypes.exists(_.isDefined)) {
        // Add an extra Project if the targetTypes are different from the original types.
        children.map(widenTypes(_, targetTypes, isUnion))
      } else {
        Nil
      }
    }

    /** Get the widest type for each attribute in all the children */
    @tailrec private def getWidestTypes(
        children: Seq[LogicalPlan],
        attrIndex: Int,
        castedTypes: mutable.Queue[Option[DataType]],
        isUnion: Boolean): Seq[Option[DataType]] = {
      // Return the result after the widen data types have been found for all the children
      if (attrIndex >= children.head.output.length) return castedTypes.toSeq

      // For the attrIndex-th attribute, find the widest type
      val types = children.map(_.output(attrIndex).dataType)
      val widenTypeOpt = if (isUnion && types.exists(hasObject)) {
        types.foldLeft[Option[DataType]](Some(NullType)) { (widened, dataType) =>
          widened.flatMap(findWiderUnionColumnType(_, dataType))
        }
      } else {
        findWiderCommonType(types)
      }
      castedTypes.enqueue(widenTypeOpt)
      getWidestTypes(children, attrIndex + 1, castedTypes, isUnion)
    }

    /**
     * Given a plan, add an extra project on top to widen some columns' data types. For a union,
     * a cast that changes only nullability keeps the column's declared CHAR/VARCHAR type, see
     * Union.coercionCastMetadata. INTERSECT and EXCEPT take their output from the first child
     * only, so their casts keep no metadata, except for a cast of a column with an OBJECT that
     * changes only nullability, see castMetadata.
     */
    private def widenTypes(
        plan: LogicalPlan,
        targetTypes: Seq[Option[DataType]],
        isUnion: Boolean): LogicalPlan = {
      var changed = false
      val casted = plan.output.zip(targetTypes).map {
        // The metadata of an OBJECT attribute can differ between equal types.
        case (e, Some(dt))
            if hasObject(dt) && DataType.equalsIgnoreFieldMetadata(e.dataType, dt) => e
        case (e, Some(dt)) if e.dataType != dt =>
          changed = true
          Alias(Cast.toCommonType(e, dt, Some(conf.sessionLocalTimeZone)), e.name)(
            explicitMetadata = castMetadata(e, dt, isUnion))
        case (e, _) => e
      }
      if (changed) {
        Project(casted, plan)
      } else {
        plan
      }
    }
  }

  /**
   * Handles type coercion for both IN expression with subquery and IN
   * expressions without subquery.
   * 1. In the first case, find the common type by comparing the left hand side (LHS)
   *    expression types against corresponding right hand side (RHS) expression derived
   *    from the subquery expression's plan output. Inject appropriate casts in the
   *    LHS and RHS side of IN expression.
   *
   * 2. In the second case, convert the value and in list expressions to the
   *    common operator type by looking at all the argument types and finding
   *    the closest one that all the arguments can be cast to. When no common
   *    operator type is found the original expression will be returned and an
   *    Analysis Exception will be raised at the type checking phase.
   */
  object InConversion extends TypeCoercionRule {
    override val transform: PartialFunction[Expression, Expression] = {
      // Skip nodes who's children have not been resolved yet.
      case e if !e.childrenResolved => e
      case withChildrenResolved => InTypeCoercion(withChildrenResolved)
    }
  }

  /**
   * This ensure that the types for various functions are as expected.
   */
  object FunctionArgumentConversion extends TypeCoercionRule {

    override val transform: PartialFunction[Expression, Expression] = {
      // Skip nodes who's children have not been resolved yet.
      case e if !e.childrenResolved => e
      case withChildrenResolved => FunctionArgumentTypeCoercion(withChildrenResolved)
    }
  }

  /**
   * Hive only performs integral division with the DIV operator. The arguments to / are always
   * converted to fractional types.
   */
  object Division extends TypeCoercionRule {
    override val transform: PartialFunction[Expression, Expression] = {
      // Skip nodes who has not been resolved yet,
      // as this is an extra rule which should be applied at last.
      case e if !e.childrenResolved => e
      case withChildrenResolved => DivisionTypeCoercion(withChildrenResolved)
    }
  }

  /**
   * The DIV operator always returns long-type value.
   * This rule cast the integral inputs to long type, to avoid overflow during calculation.
   */
  object IntegralDivision extends TypeCoercionRule {
    override val transform: PartialFunction[Expression, Expression] = {
      case e if !e.childrenResolved => e
      case withChildrenResolved => IntegralDivisionTypeCoercion(withChildrenResolved)
    }
  }

  /**
   * Coerces the type of different branches of a CASE WHEN statement to a common type.
   */
  object CaseWhenCoercion extends TypeCoercionRule {
    override val transform: PartialFunction[Expression, Expression] = {
      case c: CaseWhen if !c.childrenResolved => c
      case withChildrenResolved => CaseWhenTypeCoercion(withChildrenResolved)
    }
  }

  /**
   * Coerces the type of different branches of If statement to a common type.
   */
  object IfCoercion extends TypeCoercionRule {
    override val transform: PartialFunction[Expression, Expression] = {
      case e if !e.childrenResolved => e
      case withChildrenResolved => IfTypeCoercion(withChildrenResolved)
    }
  }

  /**
   * Coerces NullTypes in the Stack expression to the column types of the corresponding positions.
   */
  object StackCoercion extends TypeCoercionRule {
    override val transform: PartialFunction[Expression, Expression] = {
      case s: Stack if !s.childrenResolved => s
      case withChildrenResolved => StackTypeCoercion(withChildrenResolved)
    }
  }

  /**
   * Coerces the types of [[Concat]] children to expected ones.
   *
   * If `spark.sql.function.concatBinaryAsString` is false and all children types are binary,
   * the expected types are binary. Otherwise, the expected ones are strings.
   */
  object ConcatCoercion extends TypeCoercionRule {

    override val transform: PartialFunction[Expression, Expression] = {
      case c: Concat if !c.childrenResolved => c
      case withChildrenResolved => ConcatTypeCoercion(withChildrenResolved)
    }
  }

  /**
   * Coerces key types of two different [[MapType]] arguments of the [[MapZipWith]] expression
   * to a common type.
   */
  object MapZipWithCoercion extends TypeCoercionRule {
    override val transform: PartialFunction[Expression, Expression] = {
      case m: MapZipWith if m.arguments.exists(a => !a.resolved) => m
      case withArgumentsResolved => MapZipWithTypeCoercion(withArgumentsResolved)
    }
  }

  /**
   * Coerces the types of [[Elt]] children to expected ones.
   *
   * If `spark.sql.function.eltOutputAsString` is false and all children types are binary,
   * the expected types are binary. Otherwise, the expected ones are strings.
   */
  object EltCoercion extends TypeCoercionRule {

    override val transform: PartialFunction[Expression, Expression] = {
      // Skip nodes if unresolved or not enough children
      case c: Elt if !c.childrenResolved => c
      case withChildrenResolved => EltTypeCoercion(withChildrenResolved)
    }
  }

  /**
   * Casts types according to the expected input types for [[Expression]]s.
   */
  object ImplicitTypeCasts extends TypeCoercionRule {
    override val transform: PartialFunction[Expression, Expression] = {
      // Skip nodes who's children have not been resolved yet.
      case e if !e.childrenResolved => e
      case withChildrenResolved => ImplicitTypeCoercion(withChildrenResolved)
    }
  }

  /**
   * Cast WindowFrame boundaries to the type they operate upon.
   */
  object WindowFrameCoercion extends TypeCoercionRule {
    override val transform: PartialFunction[Expression, Expression] = {
      case s @ WindowSpecDefinition(_, Seq(order), _) if !order.resolved => s
      case withOrderResolved => WindowFrameTypeCoercion(withOrderResolved)
    }
  }

  /**
   * A special rule to support string literal as the second argument of date_add/date_sub functions,
   * to keep backward compatibility as a temporary workaround.
   * TODO(SPARK-28589): implement ANSI type type coercion and handle string literals.
   */
  object StringLiteralCoercion extends TypeCoercionRule {
    override val transform: PartialFunction[Expression, Expression] = {
      // Skip nodes who's children have not been resolved yet.
      case e if !e.childrenResolved => e
      case withChildrenResolved => StringLiteralTypeCoercion(withChildrenResolved)
    }
  }
}
