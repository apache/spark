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

package org.apache.spark.sql.catalyst.expressions

import java.util.Locale

import scala.collection.immutable.HashMap

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.types._

object SchemaPruning extends SQLConfHelper {
  /**
   * Prunes the nested schema by the requested fields. For example, if the schema is:
   * `id int, s struct<a:int, b:int>`, and given requested field "s.a", the inner field "b"
   * is pruned in the returned schema: `id int, s struct<a:int>`.
   * Note that:
   *   1. The schema field ordering at original schema is still preserved in pruned schema.
   *   2. The top-level fields are not pruned here.
   */
  def pruneSchema(
      schema: StructType,
      requestedRootFields: Seq[RootField]): StructType = {
    val resolver = conf.resolver
    // Merge the requested root fields into a single schema. Note the ordering of the fields
    // in the resulting schema may differ from their ordering in the logical relation's
    // original schema
    val mergedSchema = requestedRootFields
      .map { root: RootField => StructType(Array(root.field)) }
      .reduceLeft(_ merge _)
    // Match by the exact name first. Fall back to the resolver only for a requested field that
    // no field of the schema has the exact name of, as the schema may have fields whose names
    // differ only by case.
    val mergedByName = firstByName(mergedSchema)
    val schemaNames = schema.fieldNames.toSet
    val mergedDataSchema = StructType(schema.map { d =>
      mergedByName.get(d.name).orElse {
        mergedSchema.find(m => resolver(m.name, d.name) && !schemaNames.contains(m.name))
      }.getOrElse(d)
    })
    // Sort the fields of mergedDataSchema according to their order in dataSchema,
    // recursively. This makes mergedDataSchema a pruned schema of dataSchema
    sortLeftFieldsByRight(mergedDataSchema, schema).asInstanceOf[StructType]
  }

  // Maps each exact field name to the first field with that name.
  private def firstByName(struct: StructType): Map[String, StructField] =
    struct.fields.reverseIterator.map(f => f.name -> f).toMap

  /**
   * Sorts the fields and descendant fields of structs in left according to their order in
   * right. This function assumes that the fields of left are a subset of the fields of
   * right, recursively. That is, left is a "subschema" of right, ignoring order of
   * fields.
   */
  private def sortLeftFieldsByRight(left: DataType, right: DataType): DataType =
    (left, right) match {
      case _ if left == right => left
      case (ArrayType(leftElementType, containsNull), ArrayType(rightElementType, _)) =>
        ArrayType(
          sortLeftFieldsByRight(leftElementType, rightElementType),
          containsNull)
      case (MapType(leftKeyType, leftValueType, containsNull),
          MapType(rightKeyType, rightValueType, _)) =>
        MapType(
          sortLeftFieldsByRight(leftKeyType, rightKeyType),
          sortLeftFieldsByRight(leftValueType, rightValueType),
          containsNull)
      case (leftStruct: StructType, rightStruct: StructType) =>
        val formatFieldName: String => String =
          if (conf.caseSensitiveAnalysis) identity else _.toLowerCase(Locale.ROOT)

        val leftStructHashMap =
          HashMap(leftStruct.map(f => formatFieldName(f.name)).zip(leftStruct): _*)
        val leftStructByName = firstByName(leftStruct)
        val rightFieldNames = rightStruct.fieldNames.toSet
        val sortedLeftFields = rightStruct.fieldNames.flatMap { fieldName =>
          // Prefer the exact name. A field of left whose name is the exact name of another field
          // of right is not a match for this one.
          val leftFieldOpt = leftStructByName.get(fieldName).orElse {
            leftStructHashMap.get(formatFieldName(fieldName))
              .filterNot(f => rightFieldNames.contains(f.name))
          }
          if (leftFieldOpt.isDefined) {
            val resolvedLeftStruct = leftFieldOpt.get
            val leftFieldType = resolvedLeftStruct.dataType
            val rightFieldType = rightStruct(fieldName).dataType
            val sortedLeftFieldType = sortLeftFieldsByRight(leftFieldType, rightFieldType)
            Some(StructField(fieldName, sortedLeftFieldType, nullable = resolvedLeftStruct.nullable,
              metadata = resolvedLeftStruct.metadata))
          } else {
            None
          }
        }
        StructType(sortedLeftFields)
      // A FILE is not pruned: keep the FileType of the relation, with its mode.
      case (_, rightFileType: FileType) => rightFileType
      case _ => left
    }

  /**
   * Returns the set of fields from projection and filtering predicates that the query plan needs.
   */
  def identifyRootFields(
      projects: Seq[NamedExpression],
      filters: Seq[Expression],
      extraRootFields: Seq[RootField] = Nil): Seq[RootField] = {
    val projectionRootFields = projects.flatMap(getRootFields)
    val filterRootFields = filters.flatMap(getRootFields) ++ extraRootFields

    // Kind of expressions don't need to access any fields of a root fields, e.g., `IsNotNull`.
    // For them, if there are any nested fields accessed in the query, we don't need to add root
    // field access of above expressions.
    // For example, for a query `SELECT name.first FROM contacts WHERE name IS NOT NULL`,
    // we don't need to read nested fields of `name` struct other than `first` field.
    val (rootFields, optRootFields) = (projectionRootFields ++ filterRootFields)
      .distinct.partition(!_.prunedIfAnyChildAccessed)

    optRootFields.filter { opt =>
      !rootFields.exists { root =>
        root.field.name == opt.field.name && {
          // Checking if current optional root field can be pruned.
          // For each required root field, we merge it with the optional root field:
          // 1. If this optional root field has nested fields and any nested field of it is used
          //    in the query, the merged field type must equal to the optional root field type.
          //    We can prune this optional root field. For example, for optional root field
          //    `struct<name:struct<middle:string,last:string>>`, if its field
          //    `struct<name:struct<last:string>>` is used, we don't need to add this optional
          //    root field.
          // 2. If this optional root field has no nested fields, the merged field type equals
          //    to the optional root field only if they are the same. If they are, we can prune
          //    this optional root field too.
          val rootFieldType = StructType(Array(root.field))
          val optFieldType = StructType(Array(opt.field))
          val merged = optFieldType.merge(rootFieldType)
          DataTypeUtils.sameType(merged, optFieldType)
        }
      }
    } ++ rootFields
  }

  /**
   * Gets the root field that the array `input` of an `explode` or `posexplode` needs, when the
   * generator's element output `element` is only read by `exprs` through nested field accesses.
   * For example, for `explode(items) AS item` read as `item.a` and `item.b`, with
   * `items: array<struct<a, b, c>>`, it returns `items: array<struct<a, b>>`.
   *
   * `elementFields` are fields of the element read by other means, e.g. as the input of a
   * generator above this one, named like the element.
   *
   * If nothing of the element is read, only the array sizes are needed, so a single smallest
   * field is kept, as in [[org.apache.spark.sql.catalyst.optimizer.GenerateOptimization]], but
   * an atomic one first, as for the sizes read through generators.
   *
   * If the element is used whole, `input` is needed whole, e.g. `items.parts` for
   * `explode(items.parts)`, which still narrows `items` to `parts`.
   *
   * `input` must be expressed over the scan's output, or over the element of a generator below
   * it. Returns None if `input` is not an access path [[SelectedField]] can narrow, or if it goes
   * through map keys: narrowing keys can make distinct keys equal, and a reader that builds the
   * map then keeps only one of them.
   */
  def getGeneratorInputRootField(
      input: Expression,
      element: Attribute,
      exprs: Seq[Expression],
      elementFields: Seq[StructField] = Nil): Option[RootField] = input.dataType match {
    case _ if input.exists(_.isInstanceOf[MapKeys]) => None
    case ArrayType(elementType, containsNull) =>
      // Rename the element, and every other attribute too, so that the element's fields can be
      // told apart by name from other columns and generator outputs.
      val name = s"${element.name}#${element.exprId.id}"
      val renamed = exprs.map(_.transform {
        case a: Attribute if a.exprId == element.exprId => a.withName(name)
        case a: Attribute => a.withName(s"${a.name}#${a.exprId.id}")
      })
      val fields = identifyRootFields(Nil, renamed,
        elementFields.map(f => RootField(f.copy(name = name), derivedFromAtt = false)))
        .filter(_.field.name == name)
      val prunedElementType = (fields, elementType) match {
        // not read: only the array sizes are needed
        case (Seq(), StructType(structFields)) if structFields.length > 1 =>
          val atomic = structFields.filter(_.dataType.isInstanceOf[AtomicType])
          StructType(Array((if (atomic.nonEmpty) atomic else structFields)
            .minBy(_.dataType.defaultSize)))
        case (Seq(), _) => elementType
        // used whole: the input is needed whole, which still narrows what it is extracted from
        case _ if fields.exists(_.derivedFromAtt) => elementType
        case _ => keepMapKeys(
          pruneSchema(StructType(Array(StructField(name, elementType))), fields).head.dataType,
          elementType)
      }
      SelectedField.withDataType(input, ArrayType(prunedElementType, containsNull))
        .map(RootField(_, derivedFromAtt = false))
    case _ => None
  }

  /**
   * Restores the original key type of every map in `pruned`, a narrowed `original`. Narrowing a
   * map key can make distinct keys equal, and a reader that builds the map then keeps only one.
   */
  def keepMapKeys(pruned: DataType, original: DataType): DataType = (pruned, original) match {
    case (p: StructType, o: StructType) =>
      val resolver = conf.resolver
      StructType(p.fields.map { field =>
        o.fields.find(f => resolver(f.name, field.name))
          .map(f => field.copy(dataType = keepMapKeys(field.dataType, f.dataType)))
          .getOrElse(field)
      })
    case (ArrayType(p, containsNull), ArrayType(o, _)) =>
      ArrayType(keepMapKeys(p, o), containsNull)
    case (MapType(_, p, valueContainsNull), MapType(keyType, o, _)) =>
      MapType(keyType, keepMapKeys(p, o), valueContainsNull)
    case _ => pruned
  }

  /**
   * Gets the root fields read inside a generator's array `input` itself, e.g. by the predicate of
   * `filter(items, x -> ...)` or the comparator of `array_sort(items)`, which
   * [[getGeneratorInputRootField]] passes through without accounting for.
   */
  def getGeneratorInputLambdaRootFields(input: Expression): Seq[RootField] =
    getArrayReturningHigherOrderFunctionRootFields(input)

  /**
   * Gets the root (aka top-level, no-parent) [[StructField]]s for the given [[Expression]].
   * When expr is an [[Attribute]], construct a field around it and indicate that that
   * field was derived from an attribute.
   */
  private[catalyst] def getRootFields(expr: Expression): Seq[RootField] = {
    expr match {
      case ArrayTransform(argument, lambda: LambdaFunction) =>
        getArrayHigherOrderFunctionRootFields(expr, argument, lambda)
      case ArrayExists(argument, lambda: LambdaFunction, _) =>
        getArrayHigherOrderFunctionRootFields(expr, argument, lambda)
      case ArrayForAll(argument, lambda: LambdaFunction) =>
        getArrayHigherOrderFunctionRootFields(expr, argument, lambda)
      case ArrayAggregate(argument, zero, merge: LambdaFunction, finish) =>
        getArrayHigherOrderFunctionRootFields(
          expr, argument, merge, elementVariableIndex = 1, otherInputs = Seq(zero, finish))
      case att: Attribute =>
        RootField(StructField(att.name, att.dataType, att.nullable, att.metadata),
          derivedFromAtt = true) :: Nil
      case SelectedField(field) =>
        RootField(field, derivedFromAtt = false) +:
          getArrayReturningHigherOrderFunctionRootFields(expr)
      // Root field accesses by `IsNotNull` and `IsNull` are special cases as the expressions
      // don't actually use any nested fields. These root field accesses might be excluded later
      // if there are any nested fields accesses in the query plan.
      case IsNotNull(SelectedField(field)) =>
        RootField(field, derivedFromAtt = false, prunedIfAnyChildAccessed = true) +:
          getArrayReturningHigherOrderFunctionRootFields(expr)
      case IsNull(SelectedField(field)) =>
        RootField(field, derivedFromAtt = false, prunedIfAnyChildAccessed = true) +:
          getArrayReturningHigherOrderFunctionRootFields(expr)
      case IsNotNull(_: Attribute) | IsNull(_: Attribute) =>
        expr.children.flatMap(getRootFields).map(_.copy(prunedIfAnyChildAccessed = true))
      case s: SubqueryExpression =>
        // use subquery references that only include outer attrs and
        // ignore join conditions as those may include attributes from other tables
        s.references.toSeq.flatMap(getRootFields)
      case _ =>
        expr.children.flatMap(getRootFields)
    }
  }

  private def getArrayHigherOrderFunctionRootFields(
      expr: Expression,
      argument: Expression,
      lambda: LambdaFunction,
      elementVariableIndex: Int = 0,
      otherInputs: Seq[Expression] = Seq.empty): Seq[RootField] = {
    // Field accesses through the lambda variable are not directly rooted at the input
    // attribute. Convert them into a projected type for the array argument so that
    // physical nested column pruning can see them.
    val nestedRootFields = lambda.arguments.lift(elementVariableIndex).collect {
      case elementVar: NamedLambdaVariable =>
        getArrayHigherOrderFunctionRootField(argument, lambda.function, elementVar)
    }.flatten.toSeq.map(field => RootField(field, derivedFromAtt = false))
    if (nestedRootFields.nonEmpty) {
      nestedRootFields ++ getRootFields(lambda.function) ++
        otherInputs.flatMap(getRootFields) ++
        getArrayReturningHigherOrderFunctionRootFields(argument)
    } else {
      expr.children.flatMap(getRootFields)
    }
  }

  private def getArrayHigherOrderFunctionRootField(
      argument: Expression,
      function: Expression,
      elementVar: NamedLambdaVariable): Option[StructField] = {
    argument.dataType match {
      case ArrayType(_: StructType, containsNull) =>
        val selectedFields = collectLambdaVariableFields(function, elementVar)
        if (selectedFields.exists(_.nonEmpty)) {
          val mergedElementSchema = selectedFields
            .get
            .map(field => StructType(Array(field)))
            .reduceLeft(_ merge _)
          SelectedField.withDataType(
            argument,
            ArrayType(mergedElementSchema, containsNull))
        } else {
          None
        }
      case _ => None
    }
  }

  private def getArrayReturningHigherOrderFunctionRootFields(expr: Expression): Seq[RootField] = {
    expr match {
      case ArrayFilter(argument, lambda: LambdaFunction) =>
        getArrayReturningHigherOrderFunctionRootFields(argument, lambda, numElementVariables = 1)
      case ArraySort(argument, lambda: LambdaFunction, allowNullComparisonResult)
          if !allowNullComparisonResult && lambda.function.nullable =>
        // The strict null-comparator error includes the compared values, so pruning their
        // element fields would change the observable error parameters.
        getRootFields(argument) ++ getRootFields(lambda.function)
      case ArraySort(argument, lambda: LambdaFunction, _) =>
        getArrayReturningHigherOrderFunctionRootFields(argument, lambda, numElementVariables = 2)
      case _ =>
        expr.children.flatMap(getArrayReturningHigherOrderFunctionRootFields)
    }
  }

  private def getArrayReturningHigherOrderFunctionRootFields(
      argument: Expression,
      lambda: LambdaFunction,
      numElementVariables: Int): Seq[RootField] = {
    val nestedRootFields = argument.dataType match {
      case ArrayType(_: StructType, containsNull) =>
        val elementVariables = lambda.arguments.take(numElementVariables).collect {
          case elementVar: NamedLambdaVariable => elementVar
        }
        val selectedFields = elementVariables.map(collectLambdaVariableFields(lambda.function, _))
        if (elementVariables.length == numElementVariables && selectedFields.forall(_.isDefined)) {
          val fields = selectedFields.flatten.flatten
          if (fields.nonEmpty) {
            val mergedElementSchema = fields
              .map(field => StructType(Array(field)))
              .reduceLeft(_ merge _)
            SelectedField.withDataType(
              argument,
              ArrayType(mergedElementSchema, containsNull)).toSeq match {
              case Seq() => getRootFields(argument).map(_.field)
              case fields => fields
            }
          } else {
            Seq.empty
          }
        } else {
          getRootFields(argument).map(_.field)
        }
      case _ =>
        getRootFields(argument).map(_.field)
    }
    nestedRootFields.map(field => RootField(field, derivedFromAtt = false)) ++
      getRootFields(lambda.function) ++
      getArrayReturningHigherOrderFunctionRootFields(argument)
  }

  /**
   * Collects statically identifiable nested fields read from `elementVar`.
   *
   * `Some(Seq.empty)` means this subtree does not reference the element variable, and
   * `Some(fields)` means every reference can be satisfied by the listed nested fields. `None`
   * means the full element is required somewhere (for example, `x => struct(x.a, x)`), so it is
   * not safe to prune the element struct.
   *
   * Bound lambda references are matched by exprId because they may be instantiated separately.
   *
   * Currently only `GetStructField` chains rooted at `elementVar` are collected; array or map
   * traversal within the lambda conservatively requires the full element. Keep this set of
   * supported paths in sync with `ProjectionOverLambdaVariable` in `ProjectionOverSchema`.
   */
  private def collectLambdaVariableFields(
      expr: Expression,
      elementVar: NamedLambdaVariable): Option[Seq[StructField]] = {
    expr match {
      case LambdaVariableField(field, variable) if variable.exprId == elementVar.exprId =>
        Some(field :: Nil)
      case IsNotNull(variable: NamedLambdaVariable) if variable.exprId == elementVar.exprId =>
        Some(Seq.empty)
      case IsNull(variable: NamedLambdaVariable) if variable.exprId == elementVar.exprId =>
        Some(Seq.empty)
      case variable: NamedLambdaVariable if variable.exprId == elementVar.exprId =>
        None
      case _ =>
        expr.children.foldLeft(Option(Seq.empty[StructField])) {
          case (Some(fields), child) =>
            collectLambdaVariableFields(child, elementVar).map(fields ++ _)
          case (None, _) => None
        }
    }
  }

  /**
   * Converts a field access rooted at the lambda element into the single nested
   * [[StructField]] shape needed by the input array schema. For example,
   * `x.company.address` becomes `company: struct<address: ...>`.
   */
  private object LambdaVariableField {
    def unapply(expr: Expression): Option[(StructField, NamedLambdaVariable)] = {
      def selectField(
          expression: Expression,
          dataTypeOpt: Option[DataType]): Option[(StructField, NamedLambdaVariable)] =
        expression match {
        case variable: NamedLambdaVariable =>
          dataTypeOpt.collect {
            case schema: StructType if schema.length == 1 =>
              schema.head -> variable
          }
        // A FILE or OBJECT is not pruned to the fields that are read: request the whole type,
        // as `SelectedField` does.
        case getStructField: GetStructField
            if getStructField.child.dataType.isInstanceOf[FileType] ||
              getStructField.child.dataType.isInstanceOf[SqlObjectType] =>
          selectField(getStructField.child, Some(getStructField.child.dataType))
        case getStructField: GetStructField =>
          val field = getStructField.childSchema(getStructField.ordinal)
          val newField = field.copy(dataType = dataTypeOpt.getOrElse(field.dataType))
          selectField(getStructField.child, Some(StructType(Array(newField))))
        case _ => None
      }

      selectField(expr, None)
    }
  }

  /**
   * This represents a "root" schema field (aka top-level, no-parent). `field` is the
   * `StructField` for field name and datatype. `derivedFromAtt` indicates whether it
   * was derived from an attribute or had a proper child. `prunedIfAnyChildAccessed` means
   * whether this root field can be pruned if any of child field is used in the query.
   */
  case class RootField(field: StructField, derivedFromAtt: Boolean,
    prunedIfAnyChildAccessed: Boolean = false)
}
